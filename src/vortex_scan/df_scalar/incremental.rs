// Licensed under the Apache License, Version 2.0.

//! Schedule callback inputs, and keep nullable-dictionary reduction lazy.

use vortex::array::aggregate_fn::fns::max::Max;
use vortex::array::aggregate_fn::fns::min_max::MinMax;
use vortex::array::aggregate_fn::{AggregateFnRef, AggregateFnVTableExt, NumericalAggregateOpts};
use vortex::array::arrays::ScalarFnArray;
use vortex::array::matcher::Matcher;
use vortex::array::stats::{Precision, Stat, StatsProviderExt};
use vortex::array::validity::Validity;

use super::*;

#[derive(Debug)]
struct DictionaryOrColumnar;
impl Matcher for DictionaryOrColumnar {
    type Match<'a> = &'a ArrayRef;
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        (array.is::<Dict>() || array.is::<crate::arrow_ready::ColumnarOrVariant>()).then_some(array)
    }
}

pub(super) fn bypass(options: &Options, len: usize) -> Option<ArrayRef> {
    options
        .all_true_batches
        .as_ref()
        .filter(|count| count.load(Ordering::Relaxed) >= 3)
        .map(|_| {
            ConstantArray::new(Scalar::bool(true, options.dtype.nullability()), len).into_array()
        })
}

pub(super) fn execute_step(
    options: &Options,
    args: &dyn ExecutionArgs,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ScalarFnExecutionResult> {
    if let Some(result) = bypass(options, args.row_count()) {
        return Ok(ScalarFnExecutionResult::done(result));
    }
    let inputs = (0..options.input_dtypes.len())
        .map(|i| args.get(i))
        .collect::<VortexResult<Vec<_>>>()?;
    if let Some(result) = dictionary(options, &inputs, args.row_count())? {
        return Ok(ScalarFnExecutionResult::done(result));
    }
    for (i, input) in inputs.iter().enumerate() {
        if !input.is::<DictionaryOrColumnar>() {
            return Ok(ScalarFnExecutionResult::execute_input::<DictionaryOrColumnar>(i));
        }
    }
    // Ineligible dictionaries still need ordinary row-domain evaluation. Request those inputs
    // only after the table-reduction opportunity has been considered.
    for (i, input) in inputs.iter().enumerate() {
        if !input.is::<crate::arrow_ready::ColumnarOrVariant>() {
            return Ok(ScalarFnExecutionResult::execute_input::<
                crate::arrow_ready::ColumnarOrVariant,
            >(i));
        }
    }
    if let Some(index) = inputs.iter().enumerate().position(|(i, input)| {
        !crate::arrow_ready::is_ready_for(input, Some(options.schema.field(i)))
    }) {
        let mut prepared = inputs;
        prepared[index] = crate::arrow_ready::prepare_for(
            prepared[index].clone(),
            Some(options.schema.field(index)),
        )?;
        return call(options, prepared).map(ScalarFnExecutionResult::done);
    }
    evaluate(options, inputs, args.row_count(), ctx).map(ScalarFnExecutionResult::done)
}

fn eligible<'a>(
    options: &Options,
    inputs: &'a [ArrayRef],
    len: usize,
) -> Option<(usize, vortex::array::ArrayView<'a, Dict>)> {
    let (index, dictionary) = inputs
        .iter()
        .enumerate()
        .find_map(|(i, a)| a.as_opt::<Dict>().map(|d| (i, d)))?;
    if len == 0
        || dictionary.values().len() >= len
        || (!options.infallible && !dictionary.has_all_values_referenced())
        || inputs
            .iter()
            .enumerate()
            .any(|(other, a)| other != index && !a.is::<Constant>())
        || !dictionary.codes().dtype().is_nullable()
    {
        return None;
    }
    Some((index, dictionary))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CodeDomain {
    AllNull,
    AllValid,
    HasPresent,
}

/// Metadata only: reducing a callback must not compute or canonicalize its code validity.
pub(super) fn cached_domain(array: &ArrayRef, infallible: bool) -> Option<CodeDomain> {
    if *array.dtype() != DType::Bool(Nullability::NonNullable) {
        return None;
    }
    if array.is_empty() {
        return Some(CodeDomain::AllValid);
    }
    if let Precision::Exact(count) = array.statistics().get_as::<usize>(Stat::Sum) {
        return Some(if count == 0 {
            CodeDomain::AllNull
        } else if count == array.len() {
            CodeDomain::AllValid
        } else {
            CodeDomain::HasPresent
        });
    }
    let min = array.statistics().get_as::<bool>(Stat::Min);
    let max = array.statistics().get_as::<bool>(Stat::Max);
    match (min, max) {
        (_, Precision::Exact(false)) => Some(CodeDomain::AllNull),
        (Precision::Exact(true), _) => Some(CodeDomain::AllValid),
        (Precision::Exact(false), Precision::Exact(true)) => Some(CodeDomain::HasPresent),
        (_, Precision::Exact(true)) if infallible => Some(CodeDomain::HasPresent),
        _ => array
            .as_constant()
            .and_then(|value| value.as_bool().value())
            .map(|present| {
                if present {
                    CodeDomain::AllValid
                } else {
                    CodeDomain::AllNull
                }
            }),
    }
}

fn ready_domain(validity: &Validity, len: usize, infallible: bool) -> Option<CodeDomain> {
    if len == 0 {
        return Some(CodeDomain::AllValid);
    }
    match validity {
        Validity::NonNullable | Validity::AllValid => Some(CodeDomain::AllValid),
        Validity::AllInvalid => Some(CodeDomain::AllNull),
        Validity::Array(array) => cached_domain(array, infallible),
    }
}

/// Request the ordinary native extrema needed by the callback domain guard.
/// The outer executor owns aggregate dispatch, execution, fallback and cache publication.
pub(super) fn domain_proof(infallible: bool) -> AggregateFnRef {
    if infallible {
        Max.bind(NumericalAggregateOpts::default())
    } else {
        MinMax.bind(NumericalAggregateOpts::default())
    }
}

pub(super) fn dictionary(
    options: &Options,
    inputs: &[ArrayRef],
    len: usize,
) -> VortexResult<Option<ArrayRef>> {
    let Some((index, dictionary)) = eligible(options, inputs, len) else {
        return Ok(None);
    };
    let validity = dictionary.codes().validity()?;
    let Some(domain) = ready_domain(&validity, len, options.infallible) else {
        let mut children = inputs.to_vec();
        children.push(validity.to_array(len));
        return ScalarFnArray::try_new(PreparedDictionary.bind(options.clone()), children)
            .map(IntoArray::into_array)
            .map(Some);
    };
    build_dictionary(options, inputs, len, index, domain).map(Some)
}

fn call(options: &Options, inputs: Vec<ArrayRef>) -> VortexResult<ArrayRef> {
    ScalarFnArray::try_new(DFScalarFn.bind(options.clone()), inputs).map(IntoArray::into_array)
}

fn build_dictionary(
    options: &Options,
    inputs: &[ArrayRef],
    len: usize,
    index: usize,
    domain: CodeDomain,
) -> VortexResult<ArrayRef> {
    let dictionary = inputs[index].as_::<Dict>();
    let all_null = domain == CodeDomain::AllNull;
    let has_null = domain != CodeDomain::AllValid;
    let values_len = dictionary.values().len();
    let rows = if all_null {
        1
    } else {
        values_len + usize::from(has_null)
    };
    let mut reduced = Vec::with_capacity(inputs.len());
    for (child, input) in inputs.iter().enumerate() {
        if child != index {
            reduced.push(
                ConstantArray::new(input.as_::<Constant>().scalar().clone(), rows).into_array(),
            );
        } else if all_null {
            reduced.push(
                ConstantArray::new(Scalar::null(input.dtype().as_nullable()), 1).into_array(),
            );
        } else if !has_null {
            reduced.push(dictionary.values().clone());
        } else {
            let dtype = dictionary.values().dtype().as_nullable();
            reduced.push(
                ChunkedArray::try_new(
                    [
                        dictionary.values().cast(dtype.clone())?,
                        ConstantArray::new(Scalar::null(dtype.clone()), 1).into_array(),
                    ],
                    dtype,
                )?
                .into_array(),
            );
        }
    }
    // The reduced callback and its input concatenation remain lazy. DF runs only after the
    // scheduler prepares this small table, rather than inside the original callback step.
    let values = call(options, reduced)?;
    let codes = if all_null {
        ConstantArray::new(0u8, len).into_array()
    } else if !has_null {
        dictionary
            .codes()
            .cast(dictionary.codes().dtype().as_nonnullable())?
    } else {
        let sentinel = u64::try_from(values_len)?;
        let old = dictionary.codes().dtype().as_ptype().to_unsigned();
        let ptype = old.max_unsigned_ptype(PType::min_unsigned_ptype_for_value(sentinel));
        let dtype = DType::Primitive(ptype, Nullability::NonNullable);
        dictionary
            .codes()
            .cast(dtype.as_nullable())?
            .fill_null(Scalar::from(sentinel).cast(&dtype)?)?
    };
    DictArray::try_new(codes, values).map(IntoArray::into_array)
}

#[derive(Clone)]
struct PreparedDictionary;
impl ScalarFnVTable for PreparedDictionary {
    type Options = Options;
    fn id(&self) -> ScalarFnId {
        ScalarFnId::new_static("coldfusion.datafusion_dict_validity")
    }
    fn arity(&self, o: &Options) -> Arity {
        Arity::Exact(o.input_dtypes.len() + 1)
    }
    fn child_name(&self, o: &Options, i: usize) -> ChildName {
        if i == o.input_dtypes.len() {
            "code_validity".into()
        } else {
            DFScalarFn.child_name(o, i)
        }
    }
    fn return_dtype(&self, o: &Options, inputs: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(
            inputs.len() == o.input_dtypes.len() + 1
                && inputs.last() == Some(&DType::Bool(Nullability::NonNullable)),
            "dictionary preparation requires nonnullable code validity"
        );
        DFScalarFn.return_dtype(o, &inputs[..o.input_dtypes.len()])
    }
    fn execute(
        &self,
        _: &Options,
        _: &dyn ExecutionArgs,
        _: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        vortex_panic!("dictionary preparation uses incremental execute_step")
    }
    fn execute_step(
        &self,
        options: &Options,
        args: &dyn ExecutionArgs,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        if let Some(result) = bypass(options, args.row_count()) {
            return Ok(ScalarFnExecutionResult::done(result));
        }
        let count = options.input_dtypes.len();
        let inputs = (0..count)
            .map(|i| args.get(i))
            .collect::<VortexResult<Vec<_>>>()?;
        let Some((index, _)) = eligible(options, &inputs, args.row_count()) else {
            return call(options, inputs).map(ScalarFnExecutionResult::done);
        };
        let validity = args.get(count)?;
        let Some(domain) = cached_domain(&validity, options.infallible) else {
            return Ok(ScalarFnExecutionResult::aggregate_input(
                count,
                domain_proof(options.infallible),
            ));
        };
        build_dictionary(options, &inputs, args.row_count(), index, domain)
            .map(ScalarFnExecutionResult::done)
    }
    fn is_infallible(&self, options: &Options) -> bool {
        options.infallible
    }
}

#[cfg(test)]
mod proof_tests;

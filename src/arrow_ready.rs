// Licensed under the Apache License, Version 2.0.

//! Scheduler-visible preparation of Arrow-dependent validity and nested array children.
//! Arrow export is a terminal buffer/type conversion after this preparation, rather than
//! an implicit second executor hidden inside a DataFusion callback.

use datafusion::arrow::datatypes::Field;
#[cfg(test)]
use vortex::array::IntoArray;
#[cfg(test)]
use vortex::array::arrays::ScalarFnArray;
use vortex::array::matcher::Matcher;
use vortex::array::{AnyColumnar, ArrayRef, ExecutionCtx};
use vortex::dtype::DType;
#[cfg(test)]
use vortex::error::vortex_panic;
use vortex::error::{VortexExpect, VortexResult};
#[cfg(test)]
use vortex::scalar_fn::{
    Arity, ChildName, ExecutionArgs, ScalarFnExecutionResult, ScalarFnId, ScalarFnVTable,
    ScalarFnVTableExt,
};

mod containers;
mod continuation;
mod node;

/// Metadata inspection only. The explicit target matters for native ListView export's
/// different List/ListView trimming policies. Opaque extension plugins remain terminal hooks.
pub(crate) fn is_ready(array: &ArrayRef) -> bool {
    is_ready_for(array, None)
}

pub(crate) fn is_ready_for(array: &ArrayRef, target: Option<&Field>) -> bool {
    if matches!(array.dtype(), DType::Struct(..)) {
        if !array.is::<AnyColumnar>() {
            return false;
        }
        let fields = target.and_then(|field| match field.data_type() {
            datafusion::arrow::datatypes::DataType::Struct(fields) => Some(fields),
            _ => None,
        });
        return array.slots().iter().enumerate().all(|(index, child)| {
            child.as_ref().is_none_or(|child| {
                let target = fields
                    .and_then(|fields| fields.get(index))
                    .map(|field| field.as_ref());
                is_ready_for(child, target)
            })
        });
    }
    // Scalar callback columns do not need an owned Field or its metadata. Keep their
    // readiness check as cheap as before; target ownership is needed only by a new plan.
    if !matches!(
        array.dtype(),
        DType::Struct(..)
            | DType::List(..)
            | DType::FixedSizeList(..)
            | DType::Map(..)
            | DType::Variant(_)
    ) {
        return is_ready_target(array, &Target::default());
    }
    is_ready_target(array, &Target::field(target))
}

fn is_ready_target(array: &ArrayRef, target: &Target) -> bool {
    if array.is::<vortex::array::arrays::Constant>()
        && matches!(
            array.dtype(),
            DType::List(..) | DType::FixedSizeList(..) | DType::Map(..)
        )
    {
        return false;
    }
    if array.dtype().is_variant() && !containers::is_direct_variant_storage(array) {
        return false;
    }
    if !PreparationInput::matches(array) {
        return false;
    }
    let inspect = match array.dtype() {
        DType::Null
        | DType::Bool(_)
        | DType::Primitive(..)
        | DType::Decimal(..)
        | DType::Utf8(_)
        | DType::Binary(_)
        | DType::Struct(..)
        | DType::List(..)
        | DType::FixedSizeList(..)
        | DType::Map(..) => true,
        DType::Variant(_) => containers::inspect_variant(array),
        DType::Extension(extension) => {
            use vortex::dtype::extension::Matcher as ExtensionMatcher;
            vortex::extension::datetime::AnyTemporal::try_match(extension).is_some()
        }
        _ => false,
    };
    if !inspect {
        return true;
    }
    if !containers::layout_ready(array, target) {
        return false;
    }
    array.slots().iter().enumerate().all(|(index, child)| {
        child.as_ref().is_none_or(|child| {
            let target = containers::child_target(array, target, index);
            is_ready_target(child, &target)
        })
    })
}

pub(crate) struct ColumnarOrVariant;
impl Matcher for ColumnarOrVariant {
    type Match<'a> = &'a ArrayRef;
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        use vortex::array::arrays::{Chunked, Constant, Masked};
        (array.is::<AnyColumnar>()
            || (array.dtype().is_variant()
                && (containers::is_direct_variant_storage(array)
                    || array.is::<Chunked>()
                    || array.is::<Masked>()
                    || array.is::<Constant>())))
        .then_some(array)
    }
}

struct Ready;
struct PreparationInput;
impl Matcher for PreparationInput {
    type Match<'a> = &'a ArrayRef;
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        (array.is::<AnyColumnar>()
            || array.is::<vortex::array::arrays::List>()
            || containers::is_direct_variant_storage(array))
        .then_some(array)
    }
}
impl Matcher for Ready {
    type Match<'a> = &'a ArrayRef;
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        // This goal only recognizes completed physical dependencies. The preparation root
        // owns the actual target policy (e.g. LargeList uses i64, not inferred i32 offsets).
        representation_ready(array).then_some(array)
    }
}

fn representation_ready(array: &ArrayRef) -> bool {
    if array.dtype().is_variant() && !containers::is_direct_variant_storage(array) {
        return false;
    }
    if !PreparationInput::matches(array) {
        return false;
    }
    if array.is::<vortex::array::arrays::Constant>()
        && matches!(
            array.dtype(),
            DType::List(..) | DType::FixedSizeList(..) | DType::Map(..)
        )
    {
        return false;
    }
    let inspect = match array.dtype() {
        DType::Null
        | DType::Bool(_)
        | DType::Primitive(..)
        | DType::Decimal(..)
        | DType::Utf8(_)
        | DType::Binary(_)
        | DType::Struct(..)
        | DType::List(..)
        | DType::FixedSizeList(..)
        | DType::Map(..) => true,
        DType::Variant(_) => containers::inspect_variant(array),
        DType::Extension(extension) => {
            use vortex::dtype::extension::Matcher as ExtensionMatcher;
            vortex::extension::datetime::AnyTemporal::try_match(extension).is_some()
        }
        _ => false,
    };
    !inspect || array.slots().iter().flatten().all(representation_ready)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Target {
    field: Option<Field>,
    force_list: bool,
}
impl Target {
    fn field(field: Option<&Field>) -> Self {
        Self {
            field: field.cloned(),
            force_list: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Stage {
    Root(Target),
    Metadata,
    VariantStorage(Target),
}

impl std::fmt::Display for Stage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

#[cfg(test)]
#[derive(Clone)]
struct Prepare;

pub(crate) fn prepare(array: ArrayRef) -> VortexResult<ArrayRef> {
    prepare_for(array, None)
}

pub(crate) fn prepare_for(array: ArrayRef, target: Option<&Field>) -> VortexResult<ArrayRef> {
    prepare_target(array, Target::field(target))
}

fn prepare_target(array: ArrayRef, target: Target) -> VortexResult<ArrayRef> {
    if is_ready_target(&array, &target) {
        return Ok(array);
    }
    node::new(array, Stage::Root(target))
}

#[cfg(test)]
impl ScalarFnVTable for Prepare {
    type Options = Stage;
    fn id(&self) -> ScalarFnId {
        ScalarFnId::new_static("coldfusion.prepare_arrow")
    }
    fn arity(&self, stage: &Stage) -> Arity {
        let _ = stage;
        Arity::Exact(1)
    }
    fn child_name(&self, _: &Stage, index: usize) -> ChildName {
        if index == 0 {
            "input".into()
        } else {
            "pending_child".into()
        }
    }
    fn return_dtype(&self, _: &Stage, inputs: &[DType]) -> VortexResult<DType> {
        Ok(inputs[0].clone())
    }
    fn execute(
        &self,
        _: &Stage,
        _: &dyn ExecutionArgs,
        _: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        vortex_panic!("Arrow preparation uses scheduler execute_step")
    }
    fn execute_step(
        &self,
        stage: &Stage,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        Ok(match advance(stage, args.get(0)?, ctx)? {
            Step::Done(array) => ScalarFnExecutionResult::done(array),
            Step::Storage => ScalarFnExecutionResult::execute_input::<
                vortex::encodings::parquet_variant::ParquetVariant,
            >(0),
            Step::Primitive => {
                ScalarFnExecutionResult::execute_input::<vortex::array::arrays::Primitive>(0)
            }
            Step::Canonical => {
                ScalarFnExecutionResult::execute_input::<vortex::array::AnyCanonical>(0)
            }
            Step::Input => ScalarFnExecutionResult::execute_input::<PreparationInput>(0),
            Step::ListView => {
                ScalarFnExecutionResult::execute_input::<vortex::array::arrays::ListView>(0)
            }
        })
    }
}

enum Step {
    Done(ArrayRef),
    Storage,
    Primitive,
    Canonical,
    Input,
    ListView,
}

fn advance(stage: &Stage, input: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Step> {
    if let Stage::VariantStorage(target) = stage {
        use vortex::encodings::parquet_variant::ParquetVariant;
        if !input.is::<ParquetVariant>() {
            return Ok(Step::Storage);
        }
        return prepare_target(input, target.clone()).map(Step::Done);
    }
    if input.dtype().is_variant() && !containers::is_direct_variant_storage(&input) {
        let Stage::Root(target) = stage else {
            unreachable!()
        };
        let storage = vortex::encodings::parquet_variant::prepare_variant_for_arrow(input)?;
        return node::new(storage, Stage::VariantStorage(target.clone())).map(Step::Done);
    }
    if matches!(stage, Stage::Metadata) {
        if !input.is::<vortex::array::arrays::Primitive>() {
            return Ok(Step::Primitive);
        }
        return Ok(Step::Done(input));
    }
    if input.is::<vortex::array::arrays::Constant>()
        && matches!(
            input.dtype(),
            DType::List(..) | DType::FixedSizeList(..) | DType::Map(..)
        )
    {
        return Ok(Step::Canonical);
    }
    if !PreparationInput::matches(&input) {
        return Ok(Step::Input);
    }
    let Stage::Root(target) = stage else {
        unreachable!()
    };
    if input.is::<vortex::array::arrays::List>() && !containers::list_target(&input, target) {
        return Ok(Step::ListView);
    }
    if is_ready_target(&input, target) {
        return Ok(Step::Done(input));
    }
    // Container metadata is prepared before exposing its element child. This is the
    // scheduler-visible counterpart of native Arrow export's visible-domain selection.
    if let Some(index) = containers::pending_metadata(&input) {
        let child = input.slots()[index]
            .as_ref()
            .vortex_expect("container metadata");
        let child = if child.dtype().is_int() {
            node::new(child.clone(), Stage::Metadata)?
        } else {
            prepare(child.clone())?
        };
        return continuation::pending(input, index, child, target.clone()).map(Step::Done);
    }
    containers::prepare_statistics(&input, ctx)?;
    if let Some(rebuilt) = containers::normalize(&input, target)? {
        return prepare_target(rebuilt, target.clone()).map(Step::Done);
    }
    if let Some((index, child)) = input
        .slots()
        .iter()
        .enumerate()
        .filter_map(|(i, child)| child.as_ref().map(|child| (i, child)))
        .find(|(index, child)| {
            let field = containers::child_target(&input, target, *index);
            !is_ready_target(child, &field)
        })
    {
        let child_target = containers::child_target(&input, target, index);
        let child = prepare_target(child.clone(), child_target)?;
        return continuation::pending(input, index, child, target.clone()).map(Step::Done);
    }
    Ok(Step::Done(input))
}

#[cfg(test)]
mod container_tests;

#[cfg(test)]
mod tests {
    use vortex::VortexSessionDefault;
    use vortex::array::VortexSessionExecute;
    use vortex::array::arrays::{BoolArray, PrimitiveArray, StructArray};
    use vortex::array::builtins::ArrayBuiltins;
    use vortex::array::validity::Validity;
    use vortex::arrow::ExecuteArrowExt;
    use vortex::buffer::Buffer;
    use vortex::session::VortexSession;

    use super::*;

    #[test]
    fn canonical_payload_with_lazy_validity_is_prepared_by_scheduler() {
        let session = VortexSession::default();
        let validity = BoolArray::from_iter([false, true, false])
            .into_array()
            .not()
            .unwrap();
        let input = PrimitiveArray::new(
            Buffer::from_iter([10i32, 20, 30]),
            Validity::Array(validity),
        )
        .into_array();
        assert!(input.is::<AnyColumnar>());
        assert!(!is_ready(&input));
        let mut ctx = session.create_execution_ctx();
        let ready = prepare(input)
            .unwrap()
            .execute_until::<Ready>(&mut ctx)
            .unwrap();
        assert!(is_ready(&ready));
        let arrow = ready.execute_arrow(None, &mut ctx).unwrap();
        let values = arrow
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [
            Some(10),
            None,
            Some(30)
        ]);
    }

    #[test]
    fn canonical_struct_exposes_lazy_nested_children_to_scheduler() {
        let session = VortexSession::default();
        let child = BoolArray::from_iter([true, false, true])
            .into_array()
            .not()
            .unwrap();
        let input = StructArray::try_new(["b"].into(), [child], 3, Validity::NonNullable)
            .unwrap()
            .into_array();
        assert!(input.is::<AnyColumnar>());
        assert!(!is_ready(&input));
        let mut ctx = session.create_execution_ctx();
        let ready = prepare(input)
            .unwrap()
            .execute_until::<Ready>(&mut ctx)
            .unwrap();
        assert!(is_ready(&ready));
        let arrow = ready.execute_arrow(None, &mut ctx).unwrap();
        let values = arrow
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StructArray>()
            .unwrap();
        let bools = values
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .unwrap();
        assert_eq!(bools.iter().collect::<Vec<_>>(), [
            Some(false),
            Some(true),
            Some(false)
        ]);
    }

    #[test]
    fn temporal_storage_validity_is_prepared_without_changing_arrow_type() {
        use vortex::array::arrays::ExtensionArray;
        use vortex::dtype::Nullability;
        use vortex::extension::datetime::{Date, TimeUnit};
        let session = VortexSession::default();
        let validity = BoolArray::from_iter([false, true, false])
            .into_array()
            .not()
            .unwrap();
        let storage =
            PrimitiveArray::new(Buffer::from_iter([1i32, 2, 3]), Validity::Array(validity))
                .into_array();
        let input = ExtensionArray::new(
            Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
            storage,
        )
        .into_array();
        assert!(!is_ready(&input));
        let mut ctx = session.create_execution_ctx();
        let ready = prepare(input)
            .unwrap()
            .execute_until::<Ready>(&mut ctx)
            .unwrap();
        let arrow = ready.execute_arrow(None, &mut ctx).unwrap();
        let days = arrow
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Date32Array>()
            .unwrap();
        assert_eq!(days.iter().collect::<Vec<_>>(), [Some(1), None, Some(3)]);
    }

    #[test]
    fn native_list_export_keeps_invisible_fallible_elements_unexecuted() {
        use std::sync::Arc;

        use datafusion::arrow::array::Array;
        use vortex::array::arrays::ListArray;
        use vortex::dtype::{Nullability, PType};
        let session = VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let elements = PrimitiveArray::from_iter([5i64, 1000])
            .into_array()
            .cast(DType::Primitive(PType::I8, Nullability::NonNullable))
            .unwrap();
        let offsets = PrimitiveArray::from_iter([0u32, 1, 1]).into_array();
        let list = ListArray::try_new(
            elements,
            offsets,
            Validity::from_iter([true, false]),
            &mut ctx,
        )
        .unwrap()
        .into_array();
        let prepared = prepare(list)
            .unwrap()
            .execute_until::<Ready>(&mut ctx)
            .unwrap();
        let field = Field::new(
            "list",
            datafusion::arrow::datatypes::DataType::List(Arc::new(Field::new(
                "item",
                datafusion::arrow::datatypes::DataType::Int8,
                false,
            ))),
            true,
        );
        let arrow = prepared.execute_arrow(Some(&field), &mut ctx).unwrap();
        let lists = arrow
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .unwrap();
        assert_eq!(lists.len(), 2);
        assert!(!lists.is_null(0));
        assert!(lists.is_null(1));
        let value = lists.value(0);
        assert_eq!(
            value
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int8Array>()
                .unwrap()
                .value(0),
            5
        );
        assert_eq!(value.len(), 1);
    }
}

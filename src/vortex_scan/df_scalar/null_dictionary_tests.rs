use std::sync::Arc;

use datafusion::arrow::array::{Array, Decimal128Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, Column, IsNullExpr, Literal};
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::{BoolArray, PrimitiveArray, ScalarFnArray};
use vortex::array::validity::Validity;
use vortex::buffer::{BitBuffer, Buffer};
use vortex::session::VortexSession;

use super::*;

fn options(
    session: &VortexSession,
    expression: Arc<dyn PhysicalExpr>,
    input: DataType,
    infallible: bool,
) -> Options {
    let schema = Arc::new(Schema::new(vec![Field::new("value", input, true)]));
    let output = expression.return_field(&schema).unwrap();
    Options {
        dtype: session.arrow().from_arrow_field(&output).unwrap(),
        input_dtypes: vec![session.arrow().from_arrow_field(schema.field(0)).unwrap()],
        expression,
        schema,
        output,
        infallible,
        mode: Mode::Exact,
        all_true_batches: None,
    }
}
fn value() -> Arc<dyn PhysicalExpr> {
    Arc::new(Column::new("value", 0))
}
fn integer(value: Option<i64>) -> Arc<dyn PhysicalExpr> {
    Arc::new(Literal::new(ScalarValue::Int64(value)))
}
fn null_sensitive() -> Arc<dyn PhysicalExpr> {
    Arc::new(
        CaseExpr::try_new(
            None,
            vec![
                (Arc::new(IsNullExpr::new(value())), integer(Some(99))),
                (
                    Arc::new(BinaryExpr::new(value(), Operator::Eq, integer(Some(1)))),
                    integer(None),
                ),
            ],
            Some(value()),
        )
        .unwrap(),
    )
}
fn dictionary(values: Vec<i64>, codes: Vec<u8>, valid: Vec<bool>) -> ArrayRef {
    let values = PrimitiveArray::new(Buffer::from(values), Validity::AllValid).into_array();
    let codes = PrimitiveArray::new(Buffer::from(codes), Validity::from(BitBuffer::from(valid)))
        .into_array();
    DictArray::try_new(codes, values).unwrap().into_array()
}
fn apply(options: Options, input: ArrayRef) -> ArrayRef {
    ScalarFnArray::try_new(DFScalarFn.bind(options), vec![input])
        .unwrap()
        .into_array()
}

#[test]
fn null_codes_are_a_separate_value_from_null_expression_results() {
    let session = VortexSession::default();
    let input = dictionary(
        vec![1, 2],
        vec![0, 0, 1, 0, 1],
        vec![true, false, true, true, false],
    );
    let expression = apply(
        options(&session, null_sensitive(), DataType::Int64, true),
        input,
    );
    let mut ctx = session.create_execution_ctx();
    let result = expression.execute_until::<Dict>(&mut ctx).unwrap();
    assert_eq!(result.as_::<Dict>().values().len(), 3);
    assert!(!result.as_::<Dict>().codes().dtype().is_nullable());
    let actual = result
        .execute_arrow(Some(&Field::new("result", DataType::Int64, true)), &mut ctx)
        .unwrap();
    assert_eq!(
        actual.to_data(),
        Int64Array::from(vec![None, Some(99), Some(2), None, Some(99)]).to_data()
    );
}

#[test]
fn a_full_u8_dictionary_widens_for_the_null_entry() {
    let session = VortexSession::default();
    let mut valid = vec![true; 1024];
    valid[0] = false;
    let input = dictionary(
        (0..256).collect(),
        (0u8..=255).cycle().take(1024).collect(),
        valid,
    );
    let expression = apply(
        options(&session, null_sensitive(), DataType::Int64, true),
        input,
    );
    let mut ctx = session.create_execution_ctx();
    let result = expression.execute_until::<Dict>(&mut ctx).unwrap();
    assert_eq!(result.as_::<Dict>().values().len(), 257);
    assert_eq!(
        result.as_::<Dict>().codes().dtype(),
        &DType::Primitive(PType::U16, Nullability::NonNullable)
    );
    let actual = result.execute::<PrimitiveArray>(&mut ctx).unwrap();
    assert_eq!(actual.as_slice::<i64>()[0], 99);
    assert_eq!(actual.as_slice::<i64>()[255], 255);
}

#[test]
fn all_null_codes_do_not_execute_unused_failing_values() {
    let session = VortexSession::default();
    let values = PrimitiveArray::new(Buffer::from(vec![1000i64]), Validity::AllValid)
        .into_array()
        .cast(DType::Primitive(PType::I8, Nullability::Nullable))
        .unwrap();
    let codes = PrimitiveArray::new(Buffer::from(vec![0u8; 4]), Validity::AllInvalid).into_array();
    let input = DictArray::try_new(codes, values).unwrap().into_array();
    let expression = apply(
        options(
            &session,
            Arc::new(IsNullExpr::new(value())),
            DataType::Int8,
            true,
        ),
        input,
    );
    let actual = expression
        .execute::<BoolArray>(&mut session.create_execution_ctx())
        .unwrap();
    assert_eq!(actual.to_bit_buffer().true_count(), 4);
}

#[test]
fn all_valid_codes_do_not_evaluate_an_unused_null_branch() {
    let session = VortexSession::default();
    let expression: Arc<dyn PhysicalExpr> = Arc::new(
        CaseExpr::try_new(
            None,
            vec![(
                Arc::new(IsNullExpr::new(value())),
                Arc::new(BinaryExpr::new(
                    integer(Some(1)),
                    Operator::Divide,
                    integer(Some(0)),
                )),
            )],
            Some(value()),
        )
        .unwrap(),
    );
    let input = dictionary(vec![1, 2], vec![0, 1, 0, 1], vec![true; 4]);
    // Marking both values referenced permits this fallible function to run on its value table.
    let dict = DictArray::try_new(
        input.as_::<Dict>().codes().clone(),
        input.as_::<Dict>().values().clone(),
    )
    .unwrap();
    let input = unsafe { dict.set_all_values_referenced(true) }.into_array();
    let options = options(&session, expression, DataType::Int64, false);
    let mut ctx = session.create_execution_ctx();
    let actual = evaluate_dictionary(&options, &[input], 4, &mut ctx)
        .unwrap()
        .unwrap()
        .execute::<PrimitiveArray>(&mut ctx)
        .unwrap();
    assert_eq!(actual.as_slice::<i64>(), &[1, 2, 1, 2]);
}

#[test]
fn fallible_expressions_do_not_evaluate_unreferenced_dictionary_entries() {
    let session = VortexSession::default();
    let expression: Arc<dyn PhysicalExpr> =
        Arc::new(BinaryExpr::new(integer(Some(1)), Operator::Divide, value()));
    let input = dictionary(vec![0, 1], vec![1, 0, 1, 1], vec![true, false, true, true]);
    let actual = apply(options(&session, expression, DataType::Int64, false), input)
        .execute_arrow(
            Some(&Field::new("result", DataType::Int64, true)),
            &mut session.create_execution_ctx(),
        )
        .unwrap();
    assert_eq!(
        actual.to_data(),
        Int64Array::from(vec![Some(1), None, Some(1), Some(1)]).to_data()
    );
}

#[test]
fn unused_failing_input_values_keep_the_original_error_domain() {
    let session = VortexSession::default();
    let values = PrimitiveArray::new(Buffer::from(vec![1000i64, 7]), Validity::AllValid)
        .into_array()
        .cast(DType::Primitive(PType::I8, Nullability::Nullable))
        .unwrap();
    let codes = PrimitiveArray::new(
        Buffer::from(vec![1u8, 0, 1, 1]),
        Validity::from(BitBuffer::from(vec![true, false, true, true])),
    )
    .into_array();
    let input = DictArray::try_new(codes, values).unwrap().into_array();
    let options = options(
        &session,
        Arc::new(IsNullExpr::new(value())),
        DataType::Int8,
        true,
    );
    let reference = evaluate(
        &options,
        vec![input.clone()],
        4,
        &mut session.create_execution_ctx(),
    );
    let actual = apply(options, input).execute::<BoolArray>(&mut session.create_execution_ctx());
    assert_eq!(actual.is_err(), reference.is_err());
    if let (Ok(actual), Ok(reference)) = (actual, reference) {
        let reference = reference
            .execute::<BoolArray>(&mut session.create_execution_ctx())
            .unwrap();
        assert_eq!(actual.to_bit_buffer(), reference.to_bit_buffer());
    }
}

#[test]
fn payloads_under_null_codes_are_not_interpreted_as_indices() {
    let session = VortexSession::default();
    let values = PrimitiveArray::new(Buffer::from(vec![1i64, 2]), Validity::AllValid).into_array();
    let codes = PrimitiveArray::new(
        Buffer::from(vec![0i8, -1, 1, 0]),
        Validity::from(BitBuffer::from(vec![true, false, true, true])),
    )
    .into_array();
    let input = DictArray::try_new(codes, values).unwrap().into_array();
    let actual = apply(
        options(&session, null_sensitive(), DataType::Int64, true),
        input,
    )
    .execute_arrow(
        Some(&Field::new("result", DataType::Int64, true)),
        &mut session.create_execution_ctx(),
    )
    .unwrap();
    assert_eq!(
        actual.to_data(),
        Int64Array::from(vec![None, Some(99), Some(2), None]).to_data()
    );
}

#[test]
fn constant_siblings_are_resized_to_the_dictionary_batch() {
    let session = VortexSession::default();
    let schema = Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, true),
        Field::new("fallback", DataType::Int64, false),
    ]));
    let expression: Arc<dyn PhysicalExpr> = Arc::new(
        CaseExpr::try_new(
            None,
            vec![(
                Arc::new(IsNullExpr::new(value())),
                Arc::new(Column::new("fallback", 1)),
            )],
            Some(value()),
        )
        .unwrap(),
    );
    let output = expression.return_field(&schema).unwrap();
    let options = Options {
        dtype: session.arrow().from_arrow_field(&output).unwrap(),
        input_dtypes: schema
            .fields()
            .iter()
            .map(|f| session.arrow().from_arrow_field(f).unwrap())
            .collect(),
        expression,
        schema,
        output,
        infallible: true,
        mode: Mode::Exact,
        all_true_batches: None,
    };
    let input = dictionary(
        vec![1, 2],
        vec![0, 0, 1, 0, 1],
        vec![true, false, true, true, false],
    );
    let mut ctx = session.create_execution_ctx();
    let result = evaluate_dictionary(
        &options,
        &[input, ConstantArray::new(7i64, 5).into_array()],
        5,
        &mut ctx,
    )
    .unwrap()
    .unwrap();
    let result = result.execute_until::<Dict>(&mut ctx).unwrap();
    assert_eq!(result.as_::<Dict>().values().len(), 3);
    let actual = result.execute::<PrimitiveArray>(&mut ctx).unwrap();
    assert_eq!(actual.as_slice::<i64>(), &[1, 7, 2, 1, 7]);
}

#[test]
fn nullable_decimal_dictionary_values_keep_precision_and_scale() {
    let session = VortexSession::default();
    let field = Field::new("value", DataType::Decimal128(15, 2), true);
    let arrow = Decimal128Array::from(vec![12345i128, 67890])
        .with_precision_and_scale(15, 2)
        .unwrap();
    let values = session
        .arrow()
        .from_arrow_array(Arc::new(arrow), &field)
        .unwrap();
    let codes = PrimitiveArray::new(
        Buffer::from(vec![0u8, 0, 1, 0]),
        Validity::from(BitBuffer::from(vec![true, false, true, true])),
    )
    .into_array();
    let input = DictArray::try_new(codes, values).unwrap().into_array();
    let result = apply(
        options(
            &session,
            Arc::new(IsNullExpr::new(value())),
            DataType::Decimal128(15, 2),
            true,
        ),
        input,
    )
    .execute::<BoolArray>(&mut session.create_execution_ctx())
    .unwrap();
    assert_eq!(
        result.to_bit_buffer(),
        BitBuffer::from(vec![false, true, false, false])
    );
}

#[test]
fn dictionary_step_defers_a_failing_df_evaluation() {
    use vortex::array::arrays::ScalarFn;
    use vortex::array::{ExecutionStep, VTable};

    let session = VortexSession::default();
    let input = dictionary(vec![0, 1], vec![0, 1, 0, 1], vec![true, true, true, false]);
    let dict = DictArray::try_new(
        input.as_::<Dict>().codes().clone(),
        input.as_::<Dict>().values().clone(),
    )
    .unwrap();
    let input = unsafe { dict.set_all_values_referenced(true) }.into_array();
    let expression: Arc<dyn PhysicalExpr> =
        Arc::new(BinaryExpr::new(integer(Some(1)), Operator::Divide, value()));
    let expression = apply(options(&session, expression, DataType::Int64, false), input);
    let mut ctx = session.create_execution_ctx();
    let (next, step) = ScalarFn::execute(expression.downcast::<ScalarFn>(), &mut ctx)
        .unwrap()
        .into_parts();
    assert!(matches!(step, ExecutionStep::Done));
    // Requesting and fulfilling the native proof must not execute the fallible DF table.
    let (pending, step) = ScalarFn::execute(next.downcast::<ScalarFn>(), &mut ctx)
        .unwrap()
        .into_parts();
    assert!(matches!(step, ExecutionStep::AggregateSlot(1, _)));
    let resumed = pending.execute::<ArrayRef>(&mut ctx).unwrap();
    let (next, step) = ScalarFn::execute(resumed.downcast::<ScalarFn>(), &mut ctx)
        .unwrap()
        .into_parts();
    assert!(matches!(step, ExecutionStep::Done));
    assert!(next.is::<Dict>());
    assert!(next.as_::<Dict>().values().is::<ScalarFn>());
    assert_eq!(next.as_::<Dict>().values().len(), 3);
    assert!(next.execute::<PrimitiveArray>(&mut ctx).is_err());
}

#[test]
fn dictionary_step_schedules_lazy_code_validity() {
    use vortex::array::arrays::ScalarFn;
    use vortex::array::{ExecutionStep, VTable};

    let session = VortexSession::default();
    let validity = BoolArray::new(
        BitBuffer::from(vec![false, true, false, false]),
        Validity::NonNullable,
    )
    .into_array()
    .not()
    .unwrap();
    let codes = PrimitiveArray::new(Buffer::from(vec![0u8, 0, 1, 0]), Validity::Array(validity))
        .into_array();
    let values = PrimitiveArray::new(Buffer::from(vec![1i64, 2]), Validity::AllValid).into_array();
    let input = DictArray::try_new(codes, values).unwrap().into_array();
    let expression = apply(
        options(&session, null_sensitive(), DataType::Int64, true),
        input,
    );
    let mut ctx = session.create_execution_ctx();
    let (prepared, step) = ScalarFn::execute(expression.downcast::<ScalarFn>(), &mut ctx)
        .unwrap()
        .into_parts();
    assert!(matches!(step, ExecutionStep::Done));
    assert!(prepared.is::<ScalarFn>());
    assert_eq!(prepared.slots().len(), 2);
    let (_, step) = ScalarFn::execute(prepared.clone().downcast::<ScalarFn>(), &mut ctx)
        .unwrap()
        .into_parts();
    assert!(matches!(step, ExecutionStep::AggregateSlot(1, _)));
    let actual = prepared
        .execute_arrow(Some(&Field::new("result", DataType::Int64, true)), &mut ctx)
        .unwrap();
    assert_eq!(
        actual.to_data(),
        Int64Array::from(vec![None, Some(99), Some(2), None]).to_data()
    );
}

#[test]
fn callback_step_requests_a_late_dictionary_before_row_canonicalization() {
    use vortex::array::arrays::ScalarFn;
    use vortex::array::{ExecutionStep, VTable};
    use vortex::mask::Mask;

    let session = VortexSession::default();
    let input = dictionary(
        vec![1, 2],
        vec![0, 0, 1, 0, 1, 0],
        vec![true, false, true, true, false, true],
    )
    .filter(Mask::from_indices(6, [0, 2, 3, 5]))
    .unwrap();
    let expression = apply(
        options(&session, null_sensitive(), DataType::Int64, true),
        input,
    );
    let mut ctx = session.create_execution_ctx();
    let (_, step) = ScalarFn::execute(expression.clone().downcast::<ScalarFn>(), &mut ctx)
        .unwrap()
        .into_parts();
    assert!(matches!(step, ExecutionStep::ExecuteSlot(0, _)));
    let reduced = expression.execute_until::<Dict>(&mut ctx).unwrap();
    assert!(reduced.is::<Dict>());
    assert_eq!(reduced.as_::<Dict>().values().len(), 2);
    let actual = reduced
        .execute_arrow(Some(&Field::new("result", DataType::Int64, true)), &mut ctx)
        .unwrap();
    assert_eq!(
        actual.to_data(),
        Int64Array::from(vec![None, Some(2), None, None]).to_data()
    );
}

#[test]
fn dictionary_preparation_uses_exact_counts_without_executing_lazy_validity() {
    use vortex::array::arrays::ScalarFn;
    use vortex::array::stats::{Precision, Stat};
    let session = VortexSession::default();
    for valid in [
        vec![true, false, true, true, false],
        vec![true; 5],
        vec![false; 5],
    ] {
        let count = valid.iter().filter(|&&v| v).count();
        let lazy = BoolArray::new(
            BitBuffer::from(valid.iter().map(|v| !v).collect::<Vec<_>>()),
            Validity::NonNullable,
        )
        .into_array()
        .not()
        .unwrap();
        assert!(lazy.is::<ScalarFn>());
        lazy.statistics()
            .set(Stat::Sum, Precision::exact(count as u64));
        let codes = PrimitiveArray::new(Buffer::from(vec![0u8, 0, 1, 0, 1]), Validity::Array(lazy))
            .into_array();
        let input = DictArray::try_new(codes, PrimitiveArray::from_iter([1i64, 2]).into_array())
            .unwrap()
            .into_array();
        let output = evaluate_dictionary(
            &options(&session, null_sensitive(), DataType::Int64, true),
            &[input],
            5,
            &mut session.create_execution_ctx(),
        )
        .unwrap()
        .unwrap();
        // The old bitmap-only readiness check returned PreparedDictionary here instead.
        assert!(output.is::<Dict>());
        let expected = if count == 0 {
            vec![Some(99)]
        } else if count == 5 {
            vec![None, Some(2)]
        } else {
            vec![None, Some(2), Some(99)]
        };
        assert_eq!(output.as_::<Dict>().values().len(), expected.len());
        let actual = output
            .as_::<Dict>()
            .values()
            .clone()
            .execute_arrow(
                Some(&Field::new("result", DataType::Int64, true)),
                &mut session.create_execution_ctx(),
            )
            .unwrap();
        assert_eq!(actual.to_data(), Int64Array::from(expected).to_data());
    }
}

// Licensed under the Apache License, Version 2.0.

use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field};
use vortex::VortexSessionDefault;
use vortex::array::aggregate_fn::{AggregateFnRef, AggregateFnVTable};
use vortex::array::aggregate_fn::kernels::DynAggregateKernel;
use vortex::array::aggregate_fn::session::AggregateFnSessionExt;
use vortex::array::arrays::{Bool, BoolArray, PrimitiveArray, ScalarFn};
use vortex::array::{ExecutionStep, VTable, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::session::VortexSession;

use super::*;

// Enter through the real DF callback and its PreparedDictionary, not a second test consumer.
fn callback_request(
    session: &VortexSession,
    validity: &ArrayRef,
    ctx: &mut ExecutionCtx,
) -> ArrayRef {
    let codes = PrimitiveArray::new(
        Buffer::from(
            (0..validity.len())
                .map(|i| (i % 2) as u8)
                .collect::<Vec<_>>(),
        ),
        Validity::Array(validity.clone()),
    )
    .into_array();
    let input = DictArray::try_new(codes, PrimitiveArray::from_iter([10i64, 20]).into_array())
        .unwrap()
        .into_array();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));
    let expression: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
    let output = expression.return_field(&schema).unwrap();
    let options = Options {
        dtype: session.arrow().from_arrow_field(&output).unwrap(),
        input_dtypes: vec![session.arrow().from_arrow_field(schema.field(0)).unwrap()],
        expression,
        schema,
        output,
        infallible: true,
        mode: Mode::Exact,
        all_true_batches: None,
    };
    let callback = ScalarFnArray::try_new(DFScalarFn.bind(options), [input])
        .unwrap()
        .into_array();
    let (prepared, step) = ScalarFn::execute(callback.downcast::<ScalarFn>(), ctx)
        .unwrap()
        .into_parts();
    assert!(matches!(step, ExecutionStep::Done));
    let (parent, step) = ScalarFn::execute(prepared.downcast::<ScalarFn>(), ctx)
        .unwrap()
        .into_parts();
    let ExecutionStep::AggregateSlot(index, aggregate) = step else {
        panic!("callback must request its native aggregate without executing validity");
    };
    assert_eq!(index, 1);
    assert!(aggregate.is::<Max>());
    assert!(ArrayRef::ptr_eq(
        parent.slots()[1].as_ref().unwrap(),
        validity
    ));
    parent
}

fn assert_values(result: ArrayRef, ctx: &mut ExecutionCtx) {
    let actual = result
        .execute_arrow(Some(&Field::new("result", DataType::Int64, true)), ctx)
        .unwrap();
    assert_eq!(
        actual.to_data(),
        Int64Array::from(vec![None, Some(20), None, Some(20), Some(10)]).to_data()
    );
}

#[derive(Debug)]
struct MaxKernel {
    calls: AtomicUsize,
    wrong_type: bool,
}
impl DynAggregateKernel for MaxKernel {
    fn aggregate(
        &self,
        aggregate: &AggregateFnRef,
        array: &ArrayRef,
        _: &mut ExecutionCtx,
    ) -> VortexResult<Option<Scalar>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.wrong_type {
            return Ok(Some(Scalar::from(7u32)));
        }
        Ok(Some(Scalar::bool(
            true,
            aggregate.state_dtype(array.dtype()).unwrap().nullability(),
        )))
    }
}

#[test]
fn callback_requests_native_max_and_reuses_original_validity_cache() {
    static KERNEL: MaxKernel = MaxKernel {
        calls: AtomicUsize::new(0),
        wrong_type: false,
    };
    let session = VortexSession::default();
    session
        .aggregate_fns()
        .register_aggregate_kernel(Bool.id(), Some(Max.id()), &KERNEL);
    let validity = BoolArray::from_iter([false, true, false, true, true]).into_array();
    let mut ctx = session.create_execution_ctx();
    let parent = callback_request(&session, &validity, &mut ctx);
    assert_eq!(KERNEL.calls.load(Ordering::Relaxed), 0);
    assert_eq!(cached_domain(&validity, true), None);
    let resumed = parent.execute::<ArrayRef>(&mut ctx).unwrap();
    assert!(ArrayRef::ptr_eq(
        resumed.slots()[1].as_ref().unwrap(),
        &validity
    ));
    assert_eq!(KERNEL.calls.load(Ordering::Relaxed), 1);
    assert_eq!(cached_domain(&validity, true), Some(CodeDomain::HasPresent));
    assert!(matches!(
        validity.statistics().get_as::<usize>(Stat::Sum),
        Precision::Absent
    ));
    assert_values(resumed, &mut ctx);
    assert_eq!(KERNEL.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn callback_aggregate_decline_uses_native_fallback_and_preserves_values() {
    #[derive(Debug)]
    struct Decline;
    impl DynAggregateKernel for Decline {
        fn aggregate(
            &self,
            _: &AggregateFnRef,
            _: &ArrayRef,
            _: &mut ExecutionCtx,
        ) -> VortexResult<Option<Scalar>> {
            Ok(None)
        }
    }
    let session = VortexSession::default();
    session
        .aggregate_fns()
        .register_aggregate_kernel(Bool.id(), Some(Max.id()), &Decline);
    let validity = BoolArray::from_iter([false, true, false, true, true]).into_array();
    let mut ctx = session.create_execution_ctx();
    let parent = callback_request(&session, &validity, &mut ctx);
    let resumed = parent.execute::<ArrayRef>(&mut ctx).unwrap();
    assert_eq!(cached_domain(&validity, true), Some(CodeDomain::HasPresent));
    assert_values(resumed, &mut ctx);
}

#[test]
fn callback_native_kernel_error_does_not_publish_a_proof() {
    static WRONG: MaxKernel = MaxKernel {
        calls: AtomicUsize::new(0),
        wrong_type: true,
    };
    let session = VortexSession::default();
    session
        .aggregate_fns()
        .register_aggregate_kernel(Bool.id(), Some(Max.id()), &WRONG);
    let validity = BoolArray::from_iter([false, true, false, true, true]).into_array();
    let mut ctx = session.create_execution_ctx();
    let parent = callback_request(&session, &validity, &mut ctx);
    assert!(parent.execute::<ArrayRef>(&mut ctx).is_err());
    assert!(matches!(
        validity.statistics().get_as::<bool>(Stat::Max),
        Precision::Absent
    ));
}

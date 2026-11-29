// Licensed under the Apache License, Version 2.0.

use super::*;
use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::{DataType, Field};
use std::sync::atomic::AtomicUsize;
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::variant::VariantArraySlotsExt;
use vortex::array::arrays::{ScalarFnArray, Struct, Variant, VariantArray};
use vortex::array::matcher::Matcher;
use vortex::encodings::parquet_variant::{JsonToVariant, JsonToVariantOptions, ShreddingSpec};
use vortex::functions::variant_get::VariantPath;
use vortex::scalar_fn::{ScalarFnExecutionStep, VecExecutionArgs};
use vortex::session::VortexSession;

static OBJECT_STEPS: AtomicUsize = AtomicUsize::new(0);
#[derive(Clone)]
struct ObserveObject;
impl ScalarFnVTable for ObserveObject {
    type Options = usize;
    fn id(&self) -> ScalarFnId {
        ScalarFnId::new_static("coldfusion.test_callback_variant_object")
    }
    fn arity(&self, _: &usize) -> Arity {
        Arity::Exact(1)
    }
    fn child_name(&self, _: &usize, _: usize) -> ChildName {
        "object".into()
    }
    fn return_dtype(&self, _: &usize, inputs: &[DType]) -> VortexResult<DType> {
        Ok(inputs[0].clone())
    }
    fn execute(
        &self,
        _: &usize,
        _: &dyn ExecutionArgs,
        _: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        panic!("test uses scheduler steps")
    }
    fn execute_step(
        &self,
        _: &usize,
        args: &dyn ExecutionArgs,
        _: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        if !args.input_matches(0, Struct::matches)? {
            return Ok(ScalarFnExecutionResult::execute_input::<Struct>(0));
        }
        OBJECT_STEPS.fetch_add(1, Ordering::Relaxed);
        Ok(ScalarFnExecutionResult::done(args.get(0)?))
    }
}

#[test]
fn callback_preserves_variant_storage_preparation_as_scheduler_work() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let json_field = Field::new("json", DataType::Utf8, false)
        .with_metadata([("ARROW:extension:name".to_string(), "arrow.json".to_string())]);
    let json = session
        .arrow()
        .from_arrow_array(
            Arc::new(StringArray::from(vec!["{\"a\":1}", "{\"a\":2}"])),
            &json_field,
        )
        .unwrap();
    let spec = ShreddingSpec::try_new([(
        VariantPath::field("a"),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )])
    .unwrap();
    let parsed = ScalarFnArray::try_new(
        JsonToVariant.bind(JsonToVariantOptions::new(spec)),
        vec![json],
    )
    .unwrap()
    .into_array()
    .execute::<vortex::array::Canonical>(&mut ctx)
    .unwrap()
    .into_array();
    let parsed = parsed.as_::<Variant>();
    let observed = ScalarFnArray::try_new(
        ObserveObject.bind(0),
        vec![parsed.shredded().unwrap().clone()],
    )
    .unwrap()
    .into_array();
    let source = VariantArray::try_new(parsed.core_storage().clone(), Some(observed))
        .unwrap()
        .into_array();
    let field = session
        .arrow()
        .to_arrow_field("value", source.dtype())
        .unwrap();
    let schema = Arc::new(Schema::new(vec![field.clone()]));
    let output = Arc::new(field.clone());
    let options = Options {
        expression: Arc::new(Column::new("value", 0)),
        schema,
        output,
        dtype: source.dtype().clone(),
        input_dtypes: vec![source.dtype().clone()],
        infallible: true,
        mode: Mode::Exact,
        all_true_batches: None,
    };
    let expected = source
        .clone()
        .execute_arrow(Some(&field), &mut session.create_execution_ctx())
        .unwrap();
    OBJECT_STEPS.store(0, Ordering::Relaxed);
    let args = VecExecutionArgs::new(vec![source], 2);
    let step = DFScalarFn.execute_step(&options, &args, &mut ctx).unwrap();
    assert_eq!(OBJECT_STEPS.load(Ordering::Relaxed), 0);
    let ScalarFnExecutionStep::Done(plan) = step.into_step() else {
        panic!("scheduler-visible callback preparation")
    };
    let result = plan
        .execute::<vortex::array::Canonical>(&mut ctx)
        .unwrap()
        .into_array();
    assert!(OBJECT_STEPS.load(Ordering::Relaxed) > 0);
    let actual = result.execute_arrow(Some(&field), &mut ctx).unwrap();
    assert_eq!(actual.to_data(), expected.to_data());
}

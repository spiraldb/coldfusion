// Licensed under the Apache License, Version 2.0.

use super::*;
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{DataType, Field};
use std::sync::Arc;
use vortex::VortexSessionDefault;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::listview::ListViewArraySlotsExt;
use vortex::array::arrays::{ListViewArray, MapArray, PrimitiveArray, StructArray};
use vortex::array::builtins::ArrayBuiltins;
use vortex::array::validity::Validity;
use vortex::arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex::dtype::{MapDType, Nullability, PType};
use vortex::mask::Mask;
use vortex::session::VortexSession;

fn list_field(view: bool) -> Field {
    let element = Arc::new(Field::new("item", DataType::Int8, false));
    Field::new(
        "lists",
        if view {
            DataType::ListView(element)
        } else {
            DataType::List(element)
        },
        true,
    )
}

fn fallible_elements(values: impl IntoIterator<Item = i64>) -> ArrayRef {
    PrimitiveArray::from_iter(values)
        .into_array()
        .cast(DType::Primitive(PType::I8, Nullability::NonNullable))
        .unwrap()
}

fn matches_native(input: ArrayRef, target: &Field) -> Option<datafusion::arrow::array::ArrayRef> {
    let session = VortexSession::default();
    let expected = input
        .clone()
        .execute_arrow(Some(target), &mut session.create_execution_ctx());
    let mut ctx = session.create_execution_ctx();
    let actual = prepare_for(input, Some(target))
        .and_then(|input| input.execute_until::<Ready>(&mut ctx))
        .and_then(|ready| {
            assert!(is_ready_for(&ready, Some(target)));
            ready.execute_arrow(Some(target), &mut ctx)
        });
    match (expected, actual) {
        (Ok(expected), Ok(actual)) => {
            assert_eq!(expected.to_data(), actual.to_data());
            Some(actual)
        }
        (Err(_), Err(_)) => None,
        (expected, actual) => panic!("native/prepared outcome differs: {expected:?} / {actual:?}"),
    }
}

#[test]
fn list_target_preserves_sliced_filtered_values_and_native_fallible_take_domain() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    for excluded_fails in [false, true] {
        let outside = if excluded_fails { 1000 } else { 10 };
        let source = ListViewArray::try_new(
            fallible_elements([outside, 5, 6, outside]),
            PrimitiveArray::from_iter([0u32, 1, 2, 3]).into_array(),
            PrimitiveArray::from_iter([1u32; 4]).into_array(),
            Validity::from_iter([true, true, true, false]),
            &mut ctx,
        )
        .unwrap()
        .into_array();
        let selected = source
            .slice(1..4)
            .unwrap()
            .filter(Mask::from_iter([true, true, false]))
            .unwrap();
        let actual = matches_native(selected, &list_field(false));
        if excluded_fails {
            // Pinned native rebuilding uses Take, which can execute the Cast backing domain.
            assert!(actual.is_none());
            continue;
        }
        let actual = actual.unwrap();
        let lists = actual
            .as_any()
            .downcast_ref::<datafusion::arrow::array::ListArray>()
            .unwrap();
        assert_eq!(lists.len(), 2);
        let values = lists
            .values()
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int8Array>()
            .unwrap();
        assert_eq!(values.values(), &[5, 6]);
    }
}

#[test]
fn list_and_listview_keep_native_distinct_visible_domains() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let mut values = vec![7i64; 100];
    values[0] = 1000;
    // The single unused leading element is below native ListView's 5% trim threshold.
    let source = unsafe {
        ListViewArray::try_new(
            fallible_elements(values),
            PrimitiveArray::from_iter([1u32, 50]).into_array(),
            PrimitiveArray::from_iter([49u32, 50]).into_array(),
            Validity::from_iter([true, false]),
            &mut ctx,
        )
        .unwrap()
        .with_zero_copy_to_list(true)
    }
    .into_array();
    assert!(matches_native(source.clone(), &list_field(true)).is_none());
    let actual = matches_native(source, &list_field(false)).unwrap();
    let lists = actual
        .as_any()
        .downcast_ref::<datafusion::arrow::array::ListArray>()
        .unwrap();
    assert_eq!(lists.null_count(), 1);
    assert_eq!(lists.values().len(), 99);
}

#[test]
fn sparse_listview_rebuild_preserves_null_rows_and_native_fallible_take_domain() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    for excluded_fails in [false, true] {
        let mut values = vec![if excluded_fails { 1000i64 } else { 7 }; 100];
        values[21] = 5;
        let source = ListViewArray::try_new(
            fallible_elements(values),
            PrimitiveArray::from_iter([21u32, 89]).into_array(),
            PrimitiveArray::from_iter([1u32, 1]).into_array(),
            Validity::from_iter([true, false]),
            &mut ctx,
        )
        .unwrap()
        .into_array();
        let actual = matches_native(source, &list_field(true));
        if excluded_fails {
            assert!(actual.is_none());
        } else {
            assert_eq!(actual.unwrap().null_count(), 1);
        }
    }
}

#[test]
fn map_preparation_trims_entries_before_fallible_key_execution() {
    let keys = fallible_elements([1000, 5, 7, 1000]);
    let values =
        PrimitiveArray::from_option_iter([Some(10i32), Some(20), None, Some(40)]).into_array();
    let entries = StructArray::try_new(
        ["key", "value"].into(),
        [keys, values],
        4,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let entries = unsafe {
        ListViewArray::new_unchecked(
            entries,
            PrimitiveArray::from_iter([1u32, 2]).into_array(),
            PrimitiveArray::from_iter([1u32, 1]).into_array(),
            Validity::from_iter([true, false]),
        )
        .with_zero_copy_to_list(true)
    };
    let map = MapArray::try_new(
        MapDType::try_new(
            DType::Primitive(PType::I8, Nullability::NonNullable),
            DType::Primitive(PType::I32, Nullability::Nullable),
            false,
        )
        .unwrap(),
        entries,
    )
    .unwrap()
    .into_array();
    let fields = vec![
        Arc::new(Field::new("key", DataType::Int8, false)),
        Arc::new(Field::new("value", DataType::Int32, true)),
    ]
    .into();
    let target = Field::new(
        "maps",
        DataType::Map(
            Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            false,
        ),
        true,
    );
    let actual = matches_native(map, &target).unwrap();
    assert_eq!(actual.len(), 2);
    assert_eq!(actual.null_count(), 1);
}

#[test]
fn container_step_returns_lazy_selected_child_without_running_it() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use vortex::scalar_fn::{ScalarFnExecutionStep, VecExecutionArgs};
    static METADATA_STEPS: AtomicUsize = AtomicUsize::new(0);
    #[derive(Clone)]
    struct ObservedPositions;
    impl ScalarFnVTable for ObservedPositions {
        type Options = usize;
        fn id(&self) -> ScalarFnId {
            ScalarFnId::new_static("coldfusion.test_observed_container_positions")
        }
        fn arity(&self, _: &usize) -> Arity {
            Arity::Exact(1)
        }
        fn child_name(&self, _: &usize, _: usize) -> ChildName {
            "input".into()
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
            panic!("test operation uses scheduler steps")
        }
        fn execute_step(
            &self,
            _: &usize,
            args: &dyn ExecutionArgs,
            _: &mut ExecutionCtx,
        ) -> VortexResult<ScalarFnExecutionResult> {
            if !args.input_matches(0, vortex::array::arrays::Primitive::matches)? {
                return Ok(ScalarFnExecutionResult::execute_input::<
                    vortex::array::arrays::Primitive,
                >(0));
            }
            METADATA_STEPS.fetch_add(1, Ordering::Relaxed);
            Ok(ScalarFnExecutionResult::done(args.get(0)?))
        }
    }
    METADATA_STEPS.store(0, Ordering::Relaxed);
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let offsets = ScalarFnArray::try_new(
        ObservedPositions.bind(0),
        vec![PrimitiveArray::from_iter([1i32]).into_array()],
    )
    .unwrap()
    .into_array();
    let source = unsafe {
        ListViewArray::try_new(
            fallible_elements([1000, 5, 1000]),
            offsets,
            PrimitiveArray::from_iter([1i32]).into_array(),
            Validity::NonNullable,
            &mut ctx,
        )
        .unwrap()
        .with_zero_copy_to_list(true)
    }
    .into_array();
    // The safe constructor validated metadata; retain the original lazy offset slot and
    // count only the subsequent preparation step.
    METADATA_STEPS.store(0, Ordering::Relaxed);
    let args = VecExecutionArgs::new(vec![source], 1);
    let result = Prepare
        .execute_step(
            &Stage::Root(Target::field(Some(&list_field(false)))),
            &args,
            &mut ctx,
        )
        .unwrap();
    assert_eq!(METADATA_STEPS.load(Ordering::Relaxed), 0);
    let ScalarFnExecutionStep::Done(next) = result.into_step() else {
        panic!("expected a lazy plan step")
    };
    assert!(!is_ready_for(&next, Some(&list_field(false))));
    // Complete the returned plan separately: the observed metadata dependency must now run.
    // The fallible value child must still be restricted to the selected value 5.
    let ready = next.execute_until::<Ready>(&mut ctx).unwrap();
    assert!(METADATA_STEPS.load(Ordering::Relaxed) > 0);
    let view = ready.as_::<vortex::array::arrays::ListView>();
    assert_eq!(view.elements().len(), 1);
    assert_eq!(
        view.elements()
            .as_::<vortex::array::arrays::Primitive>()
            .as_slice::<i8>(),
        &[5]
    );
}

#[test]
fn unshredded_variant_storage_children_are_scheduled_before_native_export() {
    use vortex::array::arrays::VariantArray;
    use vortex::array::arrays::variant::VariantArraySlotsExt;
    use vortex::encodings::parquet_variant::{
        JsonToVariant, JsonToVariantOptions, ParquetVariant, ParquetVariantArraySlotsExt,
    };
    use vortex::scalar_fn::ScalarFnVTableExt;
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let json = json_input(&session, &["1", "null", "{\"a\":2}"]);
    let parsed = ScalarFnArray::try_new(
        JsonToVariant.bind(JsonToVariantOptions::unshredded()),
        vec![json],
    )
    .unwrap()
    .into_array();
    let parsed = parsed
        .execute::<vortex::array::Canonical>(&mut ctx)
        .unwrap()
        .into_array();
    let canonical = parsed.as_::<vortex::array::arrays::Variant>();
    let storage = canonical.core_storage().as_::<ParquetVariant>();
    let selection = Mask::from_iter([true, false, true]);
    let storage = ParquetVariant::try_new(
        Validity::from_iter([true, false]),
        storage.metadata().filter(selection.clone()).unwrap(),
        storage
            .value()
            .map(|value| value.filter(selection).unwrap()),
        None,
    )
    .unwrap()
    .into_array();
    let input = VariantArray::try_new(storage, None).unwrap().into_array();
    assert!(!is_ready(&input));
    let expected = input.clone().execute_arrow(None, &mut ctx).unwrap();
    let ready = prepare(input)
        .unwrap()
        .execute_until::<Ready>(&mut ctx)
        .unwrap();
    assert!(is_ready(&ready));
    let actual = ready.execute_arrow(None, &mut ctx).unwrap();
    assert_eq!(actual.to_data(), expected.to_data());
    assert_eq!(actual.null_count(), 1);
}

fn json_input(session: &VortexSession, values: &[&str]) -> ArrayRef {
    let field =
        Field::new("json", DataType::Utf8, false).with_metadata(std::collections::HashMap::from([
            ("ARROW:extension:name".into(), "arrow.json".into()),
        ]));
    session
        .arrow()
        .from_arrow_array(
            Arc::new(datafusion::arrow::array::StringArray::from(values.to_vec())),
            &field,
        )
        .unwrap()
}

#[test]
fn shredded_chunked_and_masked_variant_work_is_scheduled_before_terminal_export() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use vortex::array::arrays::variant::VariantArraySlotsExt;
    use vortex::array::arrays::{Struct, VariantArray};
    use vortex::encodings::parquet_variant::{JsonToVariant, JsonToVariantOptions, ShreddingSpec};
    use vortex::functions::variant_get::VariantPath;
    static SHREDDED_STEPS: AtomicUsize = AtomicUsize::new(0);
    #[derive(Clone)]
    struct ObserveStruct;
    impl ScalarFnVTable for ObserveStruct {
        type Options = usize;
        fn id(&self) -> ScalarFnId {
            ScalarFnId::new_static("coldfusion.test_observed_shredded_struct")
        }
        fn arity(&self, _: &usize) -> Arity {
            Arity::Exact(1)
        }
        fn child_name(&self, _: &usize, _: usize) -> ChildName {
            "input".into()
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
            panic!("test operation uses scheduler steps")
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
            SHREDDED_STEPS.fetch_add(1, Ordering::Relaxed);
            Ok(ScalarFnExecutionResult::done(args.get(0)?))
        }
    }
    SHREDDED_STEPS.store(0, Ordering::Relaxed);
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let spec = ShreddingSpec::try_new([(
        VariantPath::field("a"),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )])
    .unwrap();
    let parsed = ScalarFnArray::try_new(
        JsonToVariant.bind(JsonToVariantOptions::new(spec)),
        vec![json_input(&session, &["{\"a\":1}", "{\"a\":2}"])],
    )
    .unwrap()
    .into_array()
    .execute::<vortex::array::Canonical>(&mut ctx)
    .unwrap()
    .into_array();
    let parsed = parsed.as_::<vortex::array::arrays::Variant>();
    let shredded = ScalarFnArray::try_new(
        ObserveStruct.bind(0),
        vec![parsed.shredded().unwrap().clone()],
    )
    .unwrap()
    .into_array();
    let input = VariantArray::try_new(parsed.core_storage().clone(), Some(shredded))
        .unwrap()
        .into_array();
    use vortex::array::arrays::{ChunkedArray, MaskedArray};
    use vortex::scalar_fn::{ScalarFnExecutionStep, VecExecutionArgs};
    SHREDDED_STEPS.store(0, Ordering::Relaxed);
    let args = VecExecutionArgs::new(vec![input.clone()], input.len());
    let step = Prepare
        .execute_step(&Stage::Root(Target::default()), &args, &mut ctx)
        .unwrap();
    assert_eq!(
        SHREDDED_STEPS.load(Ordering::Relaxed),
        0,
        "one CF execute step must only return scheduler-visible storage work"
    );
    let ScalarFnExecutionStep::Done(plan) = step.into_step() else {
        panic!("lazy storage plan")
    };
    assert!(!is_ready(&plan));
    // Use fresh contexts for native equivalence, then reset the event before preparation.
    let mut masked_ctx = session.create_execution_ctx();
    let masked = MaskedArray::try_new(
        input.clone(),
        Validity::from_iter([true, false]),
        &mut masked_ctx,
    )
    .unwrap()
    .into_array();
    let chunked = ChunkedArray::try_new(
        vec![input.slice(0..1).unwrap(), input.clone()],
        input.dtype().clone(),
    )
    .unwrap()
    .into_array();
    for source in [input.clone(), masked, chunked, input.slice(1..2).unwrap()] {
        let inferred = session
            .arrow()
            .to_arrow_field("variant", source.dtype())
            .unwrap();
        use vortex::encodings::parquet_variant::{
            ParquetVariant, ParquetVariantArrayExt, prepare_variant_for_arrow,
        };
        let storage = prepare_variant_for_arrow(source.clone())
            .unwrap()
            .execute_until::<ParquetVariant>(&mut session.create_execution_ctx())
            .unwrap();
        let typed_arrow = storage
            .as_::<ParquetVariant>()
            .to_arrow(
                &vortex::arrow::ArrowExportOptions::default(),
                &mut session.create_execution_ctx(),
            )
            .unwrap();
        let exact_storage = Field::new(
            "variant",
            typed_arrow.inner().data_type().clone(),
            source.dtype().is_nullable(),
        )
        .with_metadata(inferred.metadata().clone());
        for target in [None, Some(&inferred), Some(&exact_storage)] {
            let expected = source
                .clone()
                .execute_arrow(target, &mut session.create_execution_ctx())
                .unwrap_or_else(|error| {
                    panic!(
                        "native source {} target {target:?}: {error}",
                        source.encoding_id()
                    )
                });
            SHREDDED_STEPS.store(0, Ordering::Relaxed);
            let mut ctx = session.create_execution_ctx();
            let ready = prepare_for(source.clone(), target)
                .unwrap()
                .execute_until::<Ready>(&mut ctx)
                .unwrap();
            assert!(is_ready_for(&ready, target));
            let prepared_steps = SHREDDED_STEPS.load(Ordering::Relaxed);
            assert!(
                prepared_steps > 0,
                "opaque shredded dependency must be scheduler work"
            );
            let actual = ready.execute_arrow(target, &mut ctx).unwrap();
            assert_eq!(
                SHREDDED_STEPS.load(Ordering::Relaxed),
                prepared_steps,
                "terminal export must not execute the original opaque child"
            );
            assert_eq!(actual.to_data(), expected.to_data());
        }
    }
}

#[test]
fn repeated_list_scalar_is_materialized_by_scheduler_with_nested_nulls() {
    use vortex::array::arrays::ConstantArray;
    use vortex::scalar::Scalar;
    let item = DType::Primitive(PType::I8, Nullability::Nullable);
    let scalar = Scalar::list(
        Arc::new(item.clone()),
        vec![
            Scalar::primitive(5i8, Nullability::Nullable),
            Scalar::null(item),
        ],
        Nullability::Nullable,
    );
    let input = ConstantArray::new(scalar, 3).into_array();
    assert!(!is_ready_for(&input, None));
    let target = Field::new(
        "lists",
        DataType::List(Arc::new(Field::new("item", DataType::Int8, true))),
        true,
    );
    let actual = matches_native(input, &target).unwrap();
    assert_eq!(actual.len(), 3);
}

#[test]
fn large_list_targets_terminate_with_their_requested_offset_width() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let source = unsafe {
        ListViewArray::try_new(
            fallible_elements([1000, 5, 6, 1000]),
            PrimitiveArray::from_iter([1u64, 2]).into_array(),
            PrimitiveArray::from_iter([1u64, 1]).into_array(),
            Validity::AllValid,
            &mut ctx,
        )
        .unwrap()
        .with_zero_copy_to_list(true)
    }
    .into_array();
    for dtype in [
        DataType::LargeList(Arc::new(Field::new("item", DataType::Int8, false))),
        DataType::LargeListView(Arc::new(Field::new("item", DataType::Int8, false))),
    ] {
        let target = Field::new("lists", dtype, true);
        assert!(matches_native(source.clone(), &target).is_some());
    }
}

#[test]
fn large_list_rebuild_preserves_order_overlap_and_nulls_with_run_indices() {
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let source = ListViewArray::try_new(
        fallible_elements((0..600).map(|i| i % 100)),
        PrimitiveArray::from_iter([0u32, 300, 100]).into_array(),
        PrimitiveArray::from_iter([150u32; 3]).into_array(),
        Validity::from_iter([true, true, false]),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    let actual = matches_native(source, &list_field(false)).unwrap();
    let lists = actual
        .as_any()
        .downcast_ref::<datafusion::arrow::array::ListArray>()
        .unwrap();
    assert_eq!(lists.len(), 3);
    assert_eq!(lists.values().len(), 300);
    assert_eq!(lists.null_count(), 1);
}

#[test]
fn inferred_list_export_uses_native_list_policy_before_child_execution() {
    use vortex::array::arrays::ListArray;
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let mut values = vec![7i64; 100];
    values[0] = 1000;
    let view = unsafe {
        ListViewArray::try_new(
            fallible_elements(values.clone()),
            PrimitiveArray::from_iter([1u64]).into_array(),
            PrimitiveArray::from_iter([99u64]).into_array(),
            Validity::AllValid,
            &mut ctx,
        )
        .unwrap()
        .with_zero_copy_to_list(true)
    }
    .into_array();
    let list = ListArray::try_new(
        fallible_elements([1000, 5, 1000]),
        PrimitiveArray::from_iter([1u64, 2]).into_array(),
        Validity::NonNullable,
        &mut ctx,
    )
    .unwrap()
    .into_array();
    for input in [view, list] {
        let expected = input.clone().execute_arrow(None, &mut ctx).unwrap();
        let ready = prepare(input)
            .unwrap()
            .execute_until::<Ready>(&mut ctx)
            .unwrap();
        let actual = ready.execute_arrow(None, &mut ctx).unwrap();
        assert_eq!(actual.to_data(), expected.to_data());
    }
    let list = ListArray::try_new(
        fallible_elements(values),
        PrimitiveArray::from_iter([1u32, 100]).into_array(),
        Validity::AllValid,
        &mut ctx,
    )
    .unwrap()
    .into_array();
    // Native List-to-ListView canonicalization itself trims this source; preserve it.
    assert!(matches_native(list, &list_field(true)).is_some());
}

#[test]
fn sliced_nullable_fixed_size_list_schedules_its_lazy_element_domain() {
    use vortex::array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
    use vortex::array::arrays::{BoolArray, FixedSizeList, FixedSizeListArray};
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let validity = BoolArray::from_iter([false, false, true, false])
        .into_array()
        .not()
        .unwrap();
    let source = FixedSizeListArray::try_new(
        fallible_elements([1000, 1000, 5, 6, 7, 8, 1000, 1000]),
        2,
        Validity::Array(validity),
        4,
    )
    .unwrap()
    .into_array();
    let selected = source.slice(1..3).unwrap();
    let target = Field::new(
        "pairs",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int8, false)), 2),
        true,
    );
    assert!(!is_ready_for(&selected, Some(&target)));
    let ready = prepare_for(selected.clone(), Some(&target))
        .unwrap()
        .execute_until::<Ready>(&mut ctx)
        .unwrap();
    let fixed = ready.as_::<FixedSizeList>();
    assert_eq!(fixed.len(), 2);
    assert_eq!(fixed.elements().len(), 4);
    assert_eq!(
        fixed
            .elements()
            .as_::<vortex::array::arrays::Primitive>()
            .as_slice::<i8>(),
        &[5, 6, 7, 8]
    );
    let actual = matches_native(selected, &target).unwrap();
    assert_eq!(actual.len(), 2);
    assert_eq!(actual.null_count(), 1);
}

#[test]
fn list_size_planning_reuses_a_truthful_native_sum_statistic() {
    use vortex::array::stats::{Precision, Stat, StatsProvider, StatsProviderExt};
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    for unsigned in [false, true] {
        let sizes = if unsigned {
            PrimitiveArray::from_iter([1u32, 2]).into_array()
        } else {
            PrimitiveArray::from_iter([1i32, 2]).into_array()
        };
        let source = ListViewArray::try_new(
            PrimitiveArray::from_iter([1i8, 2, 3, 4, 5, 6]).into_array(),
            PrimitiveArray::from_iter([0i32, 3]).into_array(),
            sizes.clone(),
            Validity::AllValid,
            &mut ctx,
        )
        .unwrap()
        .into_array();
        let target = list_field(true);
        assert!(!is_ready_for(&source, Some(&target)));
        assert!(
            sizes.statistics().get(Stat::Sum).as_exact().is_none(),
            "readiness must not compute statistics"
        );
        assert!(containers::prepare_statistics(&source, &mut ctx).unwrap());
        let Precision::Exact(sum) = sizes.statistics().get(Stat::Sum) else {
            panic!("native Sum must be cached");
        };
        assert_eq!(sum.dtype(), &Stat::Sum.dtype(sizes.dtype()).unwrap());
        assert_eq!(sum.as_primitive().as_::<u64>(), Some(3));
        assert!(
            !containers::prepare_statistics(&source, &mut ctx).unwrap(),
            "second planning pass must reuse standard Sum"
        );
        let target = Target::field(Some(&target));
        let _ = containers::layout_ready(&source, &target);
        let _ = containers::normalize(&source, &target).unwrap();
        assert_eq!(
            sizes.statistics().get_as::<u64>(Stat::Sum),
            Precision::Exact(3)
        );
        assert!(!containers::prepare_statistics(&source, &mut ctx).unwrap());
    }
}

#[test]
#[cfg(target_pointer_width = "64")]
fn list_size_sum_overflow_matches_native_density_rejection() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use vortex::array::arrays::listview::ListViewArrayExt;
    use vortex::array::arrays::{ConstantArray, ListView};
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    // Valid virtual views overlap one enormous constant child; no element payload is allocated
    // or executed. Native signed Sum cannot represent the total and density rejects its NULL.
    let source = ListViewArray::try_new(
        ConstantArray::new(0i8, i64::MAX as usize).into_array(),
        PrimitiveArray::from_iter([0i64, 0]).into_array(),
        PrimitiveArray::from_iter([i64::MAX, 1]).into_array(),
        Validity::NonNullable,
        &mut ctx,
    )
    .unwrap()
    .into_array();
    let native = catch_unwind(AssertUnwindSafe(|| {
        source.as_::<ListView>().upper_bound_density(&mut ctx)
    }));
    let prepared = catch_unwind(AssertUnwindSafe(|| {
        containers::prepare_statistics(&source, &mut ctx)
    }));
    assert!(native.is_err());
    assert!(prepared.is_err());
}

#[test]
fn sliced_shredded_variant_preserves_visible_fallible_values_and_nulls() {
    use vortex::array::arrays::{ConstantArray, VariantArray};
    use vortex::scalar::Scalar;
    let core = ConstantArray::new(
        Scalar::variant(Scalar::null(DType::Null)).into_nullable(),
        3,
    )
    .into_array();
    let typed = PrimitiveArray::from_option_iter([Some(1000i64), Some(5), None])
        .into_array()
        .cast(DType::Primitive(PType::I8, Nullability::Nullable))
        .unwrap();
    let source = VariantArray::try_new(core, Some(typed))
        .unwrap()
        .into_array()
        .slice(1..3)
        .unwrap();
    let session = VortexSession::default();
    let target = session
        .arrow()
        .to_arrow_field("variant", source.dtype())
        .unwrap();
    let actual = matches_native(source, &target).unwrap();
    assert_eq!(actual.len(), 2);
}

#[test]
fn shredded_variant_list_elements_trim_before_fallible_execution() {
    use vortex::array::arrays::{ConstantArray, ListArray, VariantArray};
    use vortex::scalar::Scalar;
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let list = ListArray::try_new(
        fallible_elements([1000, 5, 6, 1000]),
        PrimitiveArray::from_iter([1i32, 2, 2, 3]).into_array(),
        Validity::from_iter([true, false, true]),
        &mut ctx,
    )
    .unwrap()
    .into_array();
    let shredded = StructArray::try_new(["items"].into(), [list], 3, Validity::NonNullable)
        .unwrap()
        .into_array();
    let core = ConstantArray::new(Scalar::variant(Scalar::null(DType::Null)), 3).into_array();
    let source = VariantArray::try_new(core, Some(shredded))
        .unwrap()
        .into_array();
    let target = session
        .arrow()
        .to_arrow_field("variant", source.dtype())
        .unwrap();
    let actual = matches_native(source, &target).unwrap();
    assert_eq!(actual.len(), 3);
}

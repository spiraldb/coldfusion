// Licensed under the Apache License, Version 2.0.

use std::hash::{Hash, Hasher};

use vortex::array::buffer::BufferHandle;
use vortex::array::validity::Validity;
use vortex::array::vtable::{OperationsVTable, VTable, ValidityVTable, with_empty_buffers};
use vortex::array::{
    Array, ArrayEq, ArrayHash, ArrayParts, ArrayRef, ArrayView, EqMode, ExecutionCtx,
    ExecutionResult, IntoArray,
};
use vortex::dtype::DType;
use vortex::error::{VortexExpect, VortexResult, vortex_ensure, vortex_panic};
use vortex::scalar::Scalar;
use vortex::session::registry::CachedId;

use super::{PreparationInput, Stage, Step, advance};

impl ArrayEq for Stage {
    fn array_eq(&self, other: &Self, _: EqMode) -> bool {
        self == other
    }
}
impl ArrayHash for Stage {
    fn array_hash<H: Hasher>(&self, state: &mut H, _: EqMode) {
        self.hash(state);
    }
}
#[derive(Clone, Debug)]
struct Node;

pub(super) fn new(input: ArrayRef, stage: Stage) -> VortexResult<ArrayRef> {
    let dtype = input.dtype().clone();
    let len = input.len();
    Array::try_from_parts(ArrayParts::new(
        Node,
        dtype,
        len,
        stage,
        [Some(input)].into_iter().collect(),
    ))
    .map(IntoArray::into_array)
}
fn input(array: ArrayView<'_, Node>) -> &ArrayRef {
    array.slots()[0]
        .as_ref()
        .vortex_expect("Arrow preparation input")
}
impl VTable for Node {
    type TypedArrayData = Stage;
    type OperationsVTable = Self;
    type ValidityVTable = Self;
    fn id(&self) -> vortex::array::ArrayId {
        static ID: CachedId = CachedId::new("coldfusion.prepare_arrow_plan");
        *ID
    }
    fn validate(
        &self,
        _: &Stage,
        dtype: &DType,
        len: usize,
        slots: &[Option<ArrayRef>],
    ) -> VortexResult<()> {
        vortex_ensure!(slots.len() == 1, "Arrow preparation has one input");
        let input = slots[0].as_ref().vortex_expect("Arrow preparation input");
        vortex_ensure!(
            input.dtype() == dtype && input.len() == len,
            "Arrow preparation preserves shape"
        );
        Ok(())
    }
    fn nbuffers(_: ArrayView<'_, Self>) -> usize {
        0
    }
    fn buffer(_: ArrayView<'_, Self>, _: usize) -> BufferHandle {
        vortex_panic!("preparation has no buffers")
    }
    fn buffer_name(_: ArrayView<'_, Self>, _: usize) -> Option<String> {
        None
    }
    fn with_buffers(
        &self,
        array: ArrayView<'_, Self>,
        buffers: &[BufferHandle],
    ) -> VortexResult<ArrayParts<Self>> {
        with_empty_buffers(self, array, buffers)
    }
    fn slot_name(_: ArrayView<'_, Self>, _: usize) -> String {
        "input".into()
    }
    fn execute(array: Array<Self>, ctx: &mut ExecutionCtx) -> VortexResult<ExecutionResult> {
        Ok(
            match advance(array.data(), input(array.as_view()).clone(), ctx)? {
                Step::Done(next) => ExecutionResult::done(next),
                Step::Storage => ExecutionResult::execute_slot::<
                    vortex::encodings::parquet_variant::ParquetVariant,
                >(array, 0),
                Step::Primitive => {
                    ExecutionResult::execute_slot::<vortex::array::arrays::Primitive>(array, 0)
                }
                Step::Canonical => {
                    ExecutionResult::execute_slot::<vortex::array::AnyCanonical>(array, 0)
                }
                Step::Input => ExecutionResult::execute_slot::<PreparationInput>(array, 0),
                Step::ListView => {
                    ExecutionResult::execute_slot::<vortex::array::arrays::ListView>(array, 0)
                }
            },
        )
    }
}
impl OperationsVTable<Node> for Node {
    type ProbeState = ();
    fn scalar_at(
        array: ArrayView<'_, Node>,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Scalar> {
        input(array).execute_scalar(index, ctx)
    }
}
impl ValidityVTable<Node> for Node {
    fn validity(array: ArrayView<'_, Node>) -> VortexResult<Validity> {
        input(array).validity()
    }
}

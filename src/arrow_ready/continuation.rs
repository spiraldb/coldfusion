// Licensed under the Apache License, Version 2.0.

//! A native array continuation permits a container's non-row-aligned child domain.
//! ScalarFnArray deliberately requires row-aligned inputs; list elements and offsets are not.

use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};

use vortex::array::buffer::BufferHandle;
use vortex::array::matcher::Matcher;
use vortex::array::validity::Validity;
use vortex::array::vtable::{OperationsVTable, VTable, ValidityVTable, with_empty_buffers};
use vortex::array::{
    Array, ArrayEq, ArrayHash, ArrayParts, ArrayRef, ArraySlots, ArrayView, EqMode, ExecutionCtx,
    ExecutionResult, IntoArray,
};
use vortex::dtype::DType;
use vortex::error::{VortexExpect, VortexResult, vortex_ensure, vortex_panic};
use vortex::scalar::Scalar;
use vortex::session::registry::CachedId;

use super::{Ready, Target, prepare_target};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PendingData {
    index: usize,
    target: Target,
}
impl Display for PendingData {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "prepare Arrow child {}", self.index)
    }
}
impl ArrayEq for PendingData {
    fn array_eq(&self, other: &Self, _: EqMode) -> bool {
        self == other
    }
}
impl ArrayHash for PendingData {
    fn array_hash<H: Hasher>(&self, state: &mut H, _: EqMode) {
        self.hash(state);
    }
}
#[derive(Clone, Debug)]
struct Pending;

pub(super) fn pending(
    parent: ArrayRef,
    index: usize,
    child: ArrayRef,
    target: Target,
) -> VortexResult<ArrayRef> {
    let dtype = parent.dtype().clone();
    let len = parent.len();
    let slots: ArraySlots = [Some(parent), Some(child)].into_iter().collect();
    Array::try_from_parts(ArrayParts::new(
        Pending,
        dtype,
        len,
        PendingData { index, target },
        slots,
    ))
    .map(IntoArray::into_array)
}

fn parent(array: ArrayView<'_, Pending>) -> &ArrayRef {
    array.slots()[0]
        .as_ref()
        .vortex_expect("Arrow continuation parent")
}
fn child(array: ArrayView<'_, Pending>) -> &ArrayRef {
    array.slots()[1]
        .as_ref()
        .vortex_expect("Arrow continuation child")
}
impl VTable for Pending {
    type TypedArrayData = PendingData;
    type OperationsVTable = Self;
    type ValidityVTable = Self;
    fn id(&self) -> vortex::array::ArrayId {
        static ID: CachedId = CachedId::new("coldfusion.prepare_arrow_child");
        *ID
    }
    fn validate(
        &self,
        data: &PendingData,
        dtype: &DType,
        len: usize,
        slots: &[Option<ArrayRef>],
    ) -> VortexResult<()> {
        vortex_ensure!(slots.len() == 2, "Arrow continuation slots");
        let parent = slots[0].as_ref().vortex_expect("Arrow continuation parent");
        let child = slots[1].as_ref().vortex_expect("Arrow continuation child");
        vortex_ensure!(
            parent.dtype() == dtype && parent.len() == len,
            "Arrow continuation parent shape"
        );
        let original = parent
            .slots()
            .get(data.index)
            .and_then(Option::as_ref)
            .vortex_expect("Arrow continuation source slot");
        vortex_ensure!(
            original.dtype() == child.dtype() && original.len() == child.len(),
            "Arrow continuation preserves child shape"
        );
        Ok(())
    }
    fn nbuffers(_: ArrayView<'_, Self>) -> usize {
        0
    }
    fn buffer(_: ArrayView<'_, Self>, _: usize) -> BufferHandle {
        vortex_panic!("Arrow continuation has no buffers")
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
    fn slot_name(_: ArrayView<'_, Self>, index: usize) -> String {
        if index == 0 {
            "parent".into()
        } else {
            "pending_child".into()
        }
    }
    fn execute(array: Array<Self>, _: &mut ExecutionCtx) -> VortexResult<ExecutionResult> {
        if !Ready::matches(child(array.as_view())) {
            return Ok(ExecutionResult::execute_slot::<Ready>(array, 1));
        }
        let child = child(array.as_view()).clone();
        let data = array.data();
        // SAFETY: only the exact source child has been prepared, preserving its values,
        // dtype and logical length. A container's original offsets/shape remain valid.
        let rebuilt = unsafe {
            parent(array.as_view())
                .clone()
                .with_slot(data.index, child)?
        };
        prepare_target(rebuilt, data.target.clone()).map(ExecutionResult::done)
    }
}
impl OperationsVTable<Pending> for Pending {
    type ProbeState = ();
    fn scalar_at(
        array: ArrayView<'_, Pending>,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Scalar> {
        parent(array).execute_scalar(index, ctx)
    }
}
impl ValidityVTable<Pending> for Pending {
    fn validity(array: ArrayView<'_, Pending>) -> VortexResult<Validity> {
        parent(array).validity()
    }
}

// Licensed under the Apache License, Version 2.0.

//! The dependency plan used by the pinned native List/ListView/Map exporters.
//! Only already-prepared metadata is inspected here; element operations remain lazy arrays.

use datafusion::arrow::datatypes::{DataType, Field};
use vortex::array::aggregate_fn::fns::sum::Sum;
use vortex::array::aggregate_fn::{AggregateDTypes, AggregateFnVTable, NumericalAggregateOpts};
use vortex::array::arrays::bool::BoolArrayExt;
use vortex::array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex::array::arrays::listview::{
    DEFAULT_REBUILD_DENSITY_THRESHOLD, DEFAULT_TRIM_ELEMENTS_THRESHOLD, ListViewArraySlotsExt,
};
use vortex::array::arrays::{
    Bool, ConstantArray, List, ListArray, ListView, ListViewArray, PiecewiseSequenceArray,
    Primitive,
};
use vortex::array::builtins::ArrayBuiltins;
use vortex::array::stats::{Precision, Stat, StatsProviderExt};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, Canonical, Columnar, ExecutionCtx, IntoArray};
use vortex::buffer::{Buffer, BufferMut};
use vortex::dtype::{DType, Nullability, PType};
use vortex::error::{VortexExpect, VortexResult};
use vortex::scalar::NumericOperator;

use super::Target;
use vortex::array::arrays::Variant;
use vortex::encodings::parquet_variant::ParquetVariant;

pub(super) fn is_direct_variant_storage(array: &ArrayRef) -> bool {
    array.is::<ParquetVariant>()
}

pub(super) fn inspect_variant(array: &ArrayRef) -> bool {
    is_direct_variant_storage(array)
}

pub(super) fn child_target(array: &ArrayRef, target: &Target, index: usize) -> Target {
    let field = if array.is::<Variant>() && index == 0 {
        target.field.clone()
    } else if array.is::<ParquetVariant>() {
        let name = match index {
            1 => Some("metadata"),
            2 => Some("value"),
            3 => Some("typed_value"),
            _ => None,
        };
        match (name, target.field.as_ref().map(Field::data_type)) {
            (Some(name), Some(DataType::Struct(fields))) => fields
                .iter()
                .find(|field| field.name() == name)
                .map(|field| field.as_ref().clone()),
            _ => None,
        }
    } else {
        match (
            array.dtype(),
            target.field.as_ref().map(Field::data_type),
            index,
        ) {
            (DType::Struct(..), Some(DataType::Struct(fields)), i) => {
                fields.get(i).map(|field| field.as_ref().clone())
            }
            (
                DType::List(..) | DType::FixedSizeList(..),
                Some(
                    DataType::List(field)
                    | DataType::LargeList(field)
                    | DataType::ListView(field)
                    | DataType::LargeListView(field)
                    | DataType::FixedSizeList(field, _),
                ),
                0,
            ) => Some(field.as_ref().clone()),
            (DType::Map(..), Some(DataType::Map(field, _)), 0) => Some(Field::new(
                "",
                DataType::List(field.clone()),
                array.dtype().is_nullable(),
            )),
            _ => None,
        }
    };
    Target {
        field,
        force_list: matches!(array.dtype(), DType::Map(..)) && index == 0,
    }
}

pub(super) fn pending_metadata(array: &ArrayRef) -> Option<usize> {
    let indices: &[usize] = if array.is::<ListView>() {
        &[1, 2, 3]
    } else if array.is::<List>() {
        &[1, 2]
    } else {
        return None;
    };
    indices.iter().copied().find(|index| {
        array
            .slots()
            .get(*index)
            .and_then(Option::as_ref)
            .is_some_and(|child| {
                if child.dtype().is_int() {
                    !child.is::<Primitive>()
                } else {
                    !super::is_ready(child)
                }
            })
    })
}

// The same generic checked conversion covers both signed and all unsigned integer widths.
#[allow(clippy::unnecessary_fallible_conversions)]
fn position(array: &ArrayRef, index: usize) -> usize {
    let array = array.as_::<Primitive>();
    vortex::array::match_each_integer_ptype!(array.ptype(), |T| {
        usize::try_from(array.as_slice::<T>()[index])
            .vortex_expect("validated container coordinate")
    })
}

fn present(validity: &Validity, index: usize) -> bool {
    match validity {
        Validity::NonNullable | Validity::AllValid => true,
        Validity::AllInvalid => false,
        Validity::Array(array) => array
            .as_constant()
            .and_then(|scalar| scalar.as_bool().value())
            .unwrap_or_else(|| array.as_::<Bool>().bit_buffer_view().value(index)),
    }
}

pub(super) fn list_target(_array: &ArrayRef, target: &Target) -> bool {
    target.force_list
        || target.field.as_ref().is_none_or(|field| {
            !matches!(
                field.data_type(),
                DataType::ListView(_) | DataType::LargeListView(_)
            )
        })
}

fn coordinate_type(array: &ArrayRef, target: &Target) -> PType {
    match target.field.as_ref().map(Field::data_type) {
        Some(DataType::LargeList(_) | DataType::LargeListView(_)) => PType::I64,
        Some(DataType::List(_) | DataType::ListView(_)) => PType::I32,
        _ if array.is::<List>() => {
            if matches!(
                array.as_::<List>().offsets().dtype().as_ptype(),
                PType::I64 | PType::U64
            ) {
                PType::I64
            } else {
                PType::I32
            }
        }
        _ => PType::I32,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    Keep,
    Trim(usize, usize),
    Rebuild,
}

fn layout(array: &ArrayRef, target: &Target) -> Layout {
    if let Some(array) = array.as_opt::<List>() {
        let start = position(array.offsets(), 0);
        let end = position(array.offsets(), array.len());
        return if start == 0 && end == array.elements().len() {
            Layout::Keep
        } else {
            Layout::Trim(start, end)
        };
    }
    let Some(view) = array.as_opt::<ListView>() else {
        return Layout::Keep;
    };
    if view.is_zero_copy_to_list() {
        // Native ListView export deliberately leaves empty zctl storage unchanged.
        if view.is_empty() {
            return Layout::Keep;
        }
        let start = position(view.offsets(), 0);
        let end = position(view.offsets(), view.len() - 1) + position(view.sizes(), view.len() - 1);
        let n = view.elements().len();
        let trim = list_target(array, target)
            || (n != 0 && (n - (end - start)) as f32 / n as f32 > DEFAULT_TRIM_ELEMENTS_THRESHOLD);
        return if trim && (start != 0 || end != n) {
            Layout::Trim(start, end)
        } else {
            Layout::Keep
        };
    }
    let n = view.elements().len();
    let sum = cached_size_sum(view.sizes()).vortex_expect("prepared list sizes Sum");
    let density = if n == 0 {
        1.0
    } else {
        (sum as f32 / n as f32).min(1.0)
    };
    if list_target(array, target) || density < DEFAULT_REBUILD_DENSITY_THRESHOLD {
        Layout::Rebuild
    } else {
        Layout::Keep
    }
}

pub(super) fn layout_ready(array: &ArrayRef, target: &Target) -> bool {
    if !(array.is::<List>() || array.is::<ListView>()) {
        return true;
    }
    if array.is::<List>() && !list_target(array, target) {
        return false;
    }
    if pending_metadata(array).is_some() {
        return false;
    }
    if let Some(view) = array.as_opt::<ListView>()
        && !view.is_zero_copy_to_list()
        && cached_size_sum(view.sizes()).is_none()
    {
        return false;
    }
    if layout(array, target) != Layout::Keep {
        return false;
    }
    let ptype = coordinate_type(array, target);
    let desired = DType::Primitive(ptype, Nullability::NonNullable);
    if let Some(list) = array.as_opt::<List>() {
        return list.offsets().dtype() == &desired;
    }
    let view = array.as_::<ListView>();
    view.offsets().dtype() == &desired && view.sizes().dtype() == &desired
}

fn cast_coordinates(array: ArrayRef, ptype: PType) -> VortexResult<ArrayRef> {
    array.cast(DType::Primitive(ptype, Nullability::NonNullable))
}

fn cached_size_sum(sizes: &ArrayRef) -> Option<u64> {
    match sizes.statistics().get_as::<u64>(Stat::Sum) {
        Precision::Exact(sum) => Some(sum),
        _ => None,
    }
}

/// Calculate a demanded native size statistic once, after the scheduler exposes metadata.
/// Calling the vtable directly on a nonnullable Primitive header avoids the accumulator's
/// recursive fallback. Native Sum owns its integer widening/overflow behavior.
pub(super) fn prepare_statistics(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<bool> {
    let Some(view) = array.as_opt::<ListView>() else {
        return Ok(false);
    };
    if view.is_zero_copy_to_list() || cached_size_sum(view.sizes()).is_some() {
        return Ok(false);
    }
    let Some(sizes) = view.sizes().as_opt::<Primitive>() else {
        return Ok(false);
    };
    let options = NumericalAggregateOpts::skip_nans();
    let dtypes = AggregateDTypes::try_new(&Sum, &options, sizes.dtype().clone())?;
    let args = dtypes.args(&options);
    let mut partial = Sum.empty_partial(args)?;
    let header = Columnar::Canonical(Canonical::Primitive(sizes.into_owned()));
    Sum.accumulate(args, &mut partial, &header, ctx)?;
    let result = Sum.finalize_scalar(args, &partial)?;
    // As in native upper_bound_density, an overflowed NULL Sum cannot provide a density.
    // Do not cache a fabricated zero or an inexact/saturated total.
    let value = result
        .into_value()
        .vortex_expect("list sizes sum must not overflow");
    view.sizes()
        .statistics()
        .set(Stat::Sum, Precision::Exact(value));
    Ok(true)
}

pub(super) fn normalize(array: &ArrayRef, target: &Target) -> VortexResult<Option<ArrayRef>> {
    if !(array.is::<List>() || array.is::<ListView>()) {
        return Ok(None);
    }
    let shape = layout(array, target);
    let ptype = coordinate_type(array, target);
    if let Some(list) = array.as_opt::<List>() {
        let elements = match shape {
            Layout::Trim(start, end) => list.elements().slice(start..end)?,
            _ => list.elements().clone(),
        };
        let offsets = if let Layout::Trim(start, _) = shape {
            // The source's validated sorted offsets remain sorted and in bounds after rebasing.
            let scalar = vortex::scalar::Scalar::from(start as u64).cast(list.offsets().dtype())?;
            list.offsets().clone().numeric(
                ConstantArray::new(scalar, list.offsets().len()).into_array(),
                NumericOperator::Sub,
            )?
        } else {
            list.offsets().clone()
        };
        let offsets = cast_coordinates(offsets, ptype)?;
        if shape == Layout::Keep && ArrayRef::ptr_eq(&offsets, list.offsets()) {
            return Ok(None);
        }
        // SAFETY: this only trims the original referenced interval and subtracts its start;
        // the checked integer cast preserves all coordinates and validity has the same length.
        return Ok(Some(
            unsafe { ListArray::new_unchecked(elements, offsets, list.list_validity()) }
                .into_array(),
        ));
    }
    let view = array.as_::<ListView>();
    let validity = view.validity()?;
    let (elements, offsets, sizes, zctl) = match shape {
        Layout::Keep => (
            view.elements().clone(),
            view.offsets().clone(),
            view.sizes().clone(),
            view.is_zero_copy_to_list(),
        ),
        Layout::Trim(start, end) => {
            // The same metadata-only trim as native export, without its scalar executor calls.
            let scalar = vortex::scalar::Scalar::from(start as u64).cast(view.offsets().dtype())?;
            let offsets = view.offsets().clone().numeric(
                ConstantArray::new(scalar, view.len()).into_array(),
                NumericOperator::Sub,
            )?;
            (
                view.elements().slice(start..end)?,
                offsets,
                view.sizes().clone(),
                view.is_zero_copy_to_list(),
            )
        }
        Layout::Rebuild => {
            // Match the native rebuild's index representation choice: some element kernels
            // have different Take support for flat versus contiguous-run indices.
            let declared_total =
                cached_size_sum(view.sizes()).vortex_expect("prepared list sizes Sum");
            let flat_take = view.is_empty() || declared_total / (view.len() as u64) < 128;
            let mut offsets = Vec::<u64>::with_capacity(view.len());
            let mut sizes = Vec::<u64>::with_capacity(view.len());
            let mut starts = Vec::<u64>::new();
            let mut lengths = Vec::<u64>::new();
            let mut total = 0usize;
            for row in 0..view.len() {
                offsets.push(total as u64);
                let size = if present(&validity, row) {
                    position(view.sizes(), row)
                } else {
                    0
                };
                sizes.push(size as u64);
                if size != 0 {
                    let start = position(view.offsets(), row) as u64;
                    // Coalesce adjacent selected lists, preserving duplicates and order.
                    if let (Some(previous), Some(length)) = (starts.last(), lengths.last_mut())
                        && *previous + *length == start
                    {
                        *length += size as u64;
                    } else {
                        starts.push(start);
                        lengths.push(size as u64);
                    }
                    total = total
                        .checked_add(size)
                        .vortex_expect("container output length fits usize");
                }
            }
            let elements = if total == 0 {
                view.elements().slice(0..0)?
            } else {
                let indices = if flat_take {
                    let mut indices = BufferMut::<u64>::with_capacity(total);
                    for (&start, &length) in starts.iter().zip(&lengths) {
                        indices.extend(start..start + length);
                    }
                    indices.into_array()
                } else {
                    let n = starts.len();
                    // SAFETY: every positive run is a validated original view, adjacent runs
                    // merge only when contiguous, multiplier one preserves order, and total
                    // is the sum of lengths. No source element value is inspected here.
                    unsafe {
                        PiecewiseSequenceArray::new_unchecked(
                            Buffer::from(starts).into_array(),
                            Buffer::from(lengths).into_array(),
                            ConstantArray::new(1u64, n).into_array(),
                            total,
                        )
                    }
                    .into_array()
                };
                view.elements().take(indices)?
            };
            (
                elements,
                Buffer::from(offsets).into_array(),
                Buffer::from(sizes).into_array(),
                true,
            )
        }
    };
    let new_offsets = cast_coordinates(offsets, ptype)?;
    let new_sizes = cast_coordinates(sizes, ptype)?;
    if shape == Layout::Keep
        && ArrayRef::ptr_eq(&new_offsets, view.offsets())
        && ArrayRef::ptr_eq(&new_sizes, view.sizes())
    {
        return Ok(None);
    }
    // SAFETY: trim preserves every offset+size relation; rebuild constructs sequential runs
    // over exactly the selected element sequence. Checked casts retain the integer values,
    // and the existing validity remains length-matched. Zctl is retained or established only
    // by the sequential rebuild, including its empty output.
    Ok(Some(
        unsafe {
            ListViewArray::new_unchecked(elements, new_offsets, new_sizes, validity)
                .with_zero_copy_to_list(zctl)
        }
        .into_array(),
    ))
}

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::Result;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, InListExpr, NegativeExpr};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::joins::HashTableLookupExpr;
use vortex::expr::Expression;
use vortex::scalar_fn::builtin::operators::BooleanOperator;
use vortex::session::VortexSession;
use vortex_datafusion::convert::{
    DefaultExpressionConverter, ExpressionConverter, ProcessedProjection,
};

use super::df_scalar::{Mode, native_infallible};

#[derive(Clone)]
pub(super) struct ScanExpressionConverter {
    native: Arc<DefaultExpressionConverter>,
    pub(super) session: VortexSession,
    native_or_membership_dynamic_hints: bool,
}
impl ScanExpressionConverter {
    pub(super) fn new(session: VortexSession) -> Self {
        Self {
            native: Arc::new(DefaultExpressionConverter::new(session.clone())),
            session,
            native_or_membership_dynamic_hints: false,
        }
    }
    #[cfg(test)]
    pub(super) fn with_native_or_membership_dynamic_hints(mut self) -> Self {
        self.native_or_membership_dynamic_hints = true;
        self
    }
    pub(super) fn restricts_dynamic_hints(&self) -> bool {
        self.native_or_membership_dynamic_hints
    }
    #[cfg(test)]
    pub(super) fn native(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        self.native_with(expr, schema, &mut NativeCandidates::default())
    }
    pub(super) fn native_with(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
        candidates: &mut NativeCandidates,
    ) -> Result<Option<Expression>> {
        if candidates.allows(expr, schema)? {
            self.native.try_convert(expr, schema)
        } else {
            Ok(None)
        }
    }
    pub(super) fn lower(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
        mode: Mode,
    ) -> Result<Option<Expression>> {
        use datafusion::physical_expr::DynamicFilterTracking;
        use datafusion::physical_expr_common::physical_expr::is_volatile;
        if is_volatile(expr) || contains_async(expr) {
            return Ok(None);
        }
        if DynamicFilterTracking::classify(expr).contains_dynamic_filter() {
            // A join's live predicate is an advisory hint. An exact projection must
            // stay in DF: its future snapshots may be volatile or unrepresentable.
            if mode == Mode::Exact || expr.data_type(schema)? != DataType::Boolean {
                return Ok(None);
            }
            return super::dynamic::lower(self, expr.clone(), schema, mode).map(Some);
        }
        if mode == Mode::Hint && expr.data_type(schema)? != DataType::Boolean {
            return Ok(None);
        }
        self.lower_static(expr, schema, mode, &mut NativeCandidates::default())
    }
    // The outer entry already checked volatility/async/dynamic state for the tree.
    // Reuse one eligibility/proof memo while splitting a Boolean snapshot.
    fn lower_static(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
        mode: Mode,
        candidates: &mut NativeCandidates,
    ) -> Result<Option<Expression>> {
        if let Some(native) = self.native_with(expr, schema, candidates)?
            && (mode == Mode::Exact || native_infallible(&native))
        {
            return Ok(Some(native));
        }
        // Advisory predicates may only retain extra rows. AND/OR are monotone,
        // so conservative children remain conservative together. Exposing native
        // bounds here lets Vortex prune before evaluating opaque membership.
        // NOT and conditional branches must remain inside one DF callback.
        if mode == Mode::Hint
            && let Some(binary) = expr.downcast_ref::<BinaryExpr>()
            && matches!(binary.op(), Operator::And | Operator::Or)
        {
            let left = self
                .lower_static(binary.left(), schema, mode, candidates)?
                .unwrap_or_else(|| vortex::expr::lit(true));
            let right = self
                .lower_static(binary.right(), schema, mode, candidates)?
                .unwrap_or_else(|| vortex::expr::lit(true));
            let operator = if *binary.op() == Operator::And {
                BooleanOperator::And
            } else {
                BooleanOperator::Or
            };
            return Ok(Some(vortex::expr::binary(operator, left, right)));
        }
        // Keep direct membership in DF's evaluator; other opaque hints may retain extra rows.
        if mode == Mode::Hint
            && self.native_or_membership_dynamic_hints
            && !expr.is::<HashTableLookupExpr>()
        {
            return Ok(None);
        }
        super::df_scalar::lower(self, expr, schema, mode, candidates)
    }
}
impl ExpressionConverter for ScanExpressionConverter {
    fn try_convert(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        self.lower(expr, schema, Mode::Exact)
    }
    fn try_convert_dynamic(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        self.lower(expr, schema, Mode::Hint)
    }
}

/// Deleted rows must not encounter errors in filters evaluated before row selection.
pub(super) struct DeleteSafeConverter(pub(super) ScanExpressionConverter);

impl ExpressionConverter for DeleteSafeConverter {
    fn try_convert(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        Ok(self.0.try_convert(expr, schema)?.filter(native_infallible))
    }

    fn try_convert_dynamic(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        self.0.try_convert_dynamic(expr, schema)
    }

    fn split_projection(
        &self,
        projection: ProjectionExprs,
        input_schema: &Schema,
        output_schema: &Schema,
    ) -> Result<ProcessedProjection> {
        // Projection evaluation already applies the final selection first.
        self.0
            .split_projection(projection, input_schema, output_schema)
    }
}

fn contains_async(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.is::<datafusion::physical_expr::async_scalar_function::AsyncFuncExpr>()
        || expr.children().into_iter().any(contains_async)
}

/// Negative native eligibility is memoized per lowering, not per query/session.
/// Positive entries are only candidates: the shared Vortex converter remains authoritative.
/// This prevents retrying an unsupported subtree under every enclosing NOT/concat/etc.
#[derive(Default)]
pub(super) struct NativeCandidates {
    allowed: HashMap<usize, bool>,
    infallible: HashMap<usize, bool>,
}
impl NativeCandidates {
    fn infallible(&mut self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
        let key = Arc::as_ptr(expr) as *const () as usize;
        if let Some(proof) = self.infallible.get(&key) {
            return *proof;
        }
        let proof = super::properties::infallible_node(expr, schema)
            && expr
                .children()
                .into_iter()
                .all(|child| self.infallible(child, schema));
        self.infallible.insert(key, proof);
        proof
    }
    fn allows(&mut self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<bool> {
        use datafusion::physical_expr::expressions::{
            CaseExpr, Column, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr,
        };
        let key = Arc::as_ptr(expr) as *const () as usize;
        if let Some(allowed) = self.allowed.get(&key) {
            return Ok(*allowed);
        }
        let shape = if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            matches!(
                binary.op(),
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::And
                    | Operator::Or
                    | Operator::Plus
                    | Operator::Minus
                    | Operator::Multiply
                    | Operator::Divide
            ) && (!matches!(binary.op(), Operator::And | Operator::Or)
                || self.infallible(expr, schema))
        } else if let Some(list) = expr.downcast_ref::<InListExpr>() {
            list.list().iter().all(|item| item.is::<Literal>())
                && self.infallible(list.expr(), schema)
        } else if let Some(case) = expr.downcast_ref::<CaseExpr>() {
            case.expr().is_none()
        } else if expr.is::<ScalarFunctionExpr>() {
            true
        } else {
            expr.is::<Column>()
                || expr.is::<Literal>()
                || expr.is::<CastExpr>()
                || expr.is::<NotExpr>()
                || expr.is::<IsNullExpr>()
                || expr.is::<IsNotNullExpr>()
                || expr.is::<LikeExpr>()
        };
        let mut allowed = shape;
        if allowed {
            for child in expr.children() {
                if !self.allows(child, schema)? {
                    allowed = false;
                    break;
                }
            }
        }
        if allowed {
            allowed = compatible(expr, schema)?;
        }
        self.allowed.insert(key, allowed);
        Ok(allowed)
    }
}

fn compatible(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<bool> {
    // Vortex distinguishes signed zeros in comparisons; DataFusion considers them equal.
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && matches!(
            binary.op(),
            Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        )
        && (floating_type(&binary.left().data_type(schema)?)
            || floating_type(&binary.right().data_type(schema)?))
    {
        return Ok(false);
    }
    if let Some(in_list) = expr.downcast_ref::<InListExpr>()
        && floating_type(&in_list.expr().data_type(schema)?)
    {
        return Ok(false);
    }
    // Vortex checks integer overflow, while DataFusion's array arithmetic wraps. Decimal
    // add/subtract/multiply are checked in both engines; permit the unclamped same-type subset.
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>()
        && matches!(
            binary.op(),
            Operator::Plus
                | Operator::Minus
                | Operator::Multiply
                | Operator::Divide
                | Operator::Modulo
                | Operator::IntegerDivide
        )
        && !matches!(
            expr.data_type(schema)?,
            DataType::Float32 | DataType::Float64
        )
        && !compatible_decimal_arithmetic(binary, schema)?
    {
        return Ok(false);
    }
    if expr.is::<NegativeExpr>()
        && !matches!(
            expr.data_type(schema)?,
            DataType::Float32 | DataType::Float64
        )
    {
        return Ok(false);
    }
    // DataFusion extracts a struct child without applying its parent's validity.
    if let Some(function) = expr.downcast_ref::<ScalarFunctionExpr>()
        && ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(function).is_some()
    {
        return Ok(false);
    }
    // Cast compatibility belongs to the shared Vortex converter, including supported
    // lossy conversions. Keep no second cast allowlist here.
    Ok(true)
}

fn floating_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, values) => floating_type(values),
        data_type => data_type.is_floating(),
    }
}

fn compatible_decimal_arithmetic(binary: &BinaryExpr, schema: &Schema) -> Result<bool> {
    let left = binary.left().data_type(schema)?;
    let DataType::Decimal128(precision, scale) = left else {
        return Ok(false);
    };
    if binary.right().data_type(schema)? != left
        || precision == 0
        || precision > 38
        || scale < 0
        || scale > precision as i8
    {
        return Ok(false);
    }
    // Valid p-digit operands fit these results without rescaling or rounding. Requiring the
    // full derived precision avoids Arrow's Decimal128 precision clamp at 38, where Vortex's
    // wider decimal precision and its logical bounds can have different behavior.
    let (result_precision, result_scale) = match binary.op() {
        Operator::Plus | Operator::Minus => (precision + 1, scale),
        Operator::Multiply => (2 * precision + 1, 2 * scale),
        _ => return Ok(false),
    };
    Ok(result_precision <= 38
        && result_scale <= 38
        && binary.data_type(schema)? == DataType::Decimal128(result_precision, result_scale))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Field;
    use datafusion::common::ScalarValue;
    use datafusion::physical_expr::expressions::{Column, Literal};
    use vortex::VortexSessionDefault;
    use vortex::expr::ArrayExprExt;

    use super::*;

    #[test]
    fn native_numeric_casts_match_datafusion_at_boundaries() {
        use datafusion::arrow::array::{
            ArrayRef, BooleanArray, Int64Array, UInt32Array, UInt64Array,
        };
        use datafusion::arrow::record_batch::RecordBatch;
        use vortex::array::VortexSessionExecute;
        use vortex::arrow::{ArrowSessionExt, ExecuteArrowExt};

        let batch = RecordBatch::try_from_iter(vec![
            (
                "signed",
                Arc::new(Int64Array::from(vec![
                    Some(i64::MIN),
                    Some(i64::MAX),
                    Some((1 << 53) + 1),
                    Some(-(1 << 53) - 1),
                    None,
                ])) as ArrayRef,
            ),
            (
                "unsigned",
                Arc::new(UInt64Array::from(vec![
                    Some(u64::MAX),
                    Some(0),
                    Some((1 << 53) + 1),
                    Some(u64::MAX - 1),
                    None,
                ])) as ArrayRef,
            ),
            (
                "narrow",
                Arc::new(UInt32Array::from(vec![
                    Some(u32::MAX),
                    Some(0),
                    Some(1),
                    Some(1 << 31),
                    None,
                ])) as ArrayRef,
            ),
            (
                "flag",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(false),
                    Some(true),
                    None,
                ])) as ArrayRef,
            ),
        ])
        .unwrap();
        let session = VortexSession::default();
        let converter = ScanExpressionConverter::new(session.clone());
        for (name, target) in [
            ("signed", DataType::Float64),
            ("unsigned", DataType::Float64),
            ("narrow", DataType::Float64),
            ("flag", DataType::Float64),
            ("narrow", DataType::Int64),
        ] {
            let column = Arc::new(Column::new(name, batch.schema().index_of(name).unwrap()));
            let cast: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(column, target, None));
            let native = converter
                .native(&cast, &batch.schema())
                .unwrap()
                .expect("shared converter supports this native cast");
            let input = session
                .arrow()
                .from_arrow_record_batch(batch.clone(), &batch.schema())
                .unwrap();
            let actual = input
                .apply(&native)
                .unwrap()
                .execute_arrow(
                    Some(&cast.return_field(&batch.schema()).unwrap()),
                    &mut session.create_execution_ctx(),
                )
                .unwrap();
            let expected = cast
                .evaluate(&batch)
                .unwrap()
                .into_array(batch.num_rows())
                .unwrap();
            assert_eq!(&actual, &expected, "{cast}");
        }
        // Native support is deliberately delegated to the shared converter, which
        // still declines casts that need different failure or decimal semantics.
        let signed = Arc::new(Column::new("signed", 0));
        let narrowing: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(signed, DataType::Int8, None));
        assert!(
            converter
                .native(&narrowing, &batch.schema())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn literal_membership_conjunction_keeps_native_pruning() {
        let schema = Schema::new(vec![Field::new("value", DataType::Int32, false)]);
        let value: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
        let literal = |value| {
            Arc::new(Literal::new(ScalarValue::Int32(Some(value)))) as Arc<dyn PhysicalExpr>
        };
        let membership: Arc<dyn PhysicalExpr> = Arc::new(
            InListExpr::try_new(value.clone(), vec![literal(1), literal(3)], false, &schema)
                .unwrap(),
        );
        let bound: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(value, Operator::GtEq, literal(1)));
        let predicate: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(bound, Operator::And, membership));
        let converter = ScanExpressionConverter::new(VortexSession::default());
        assert!(converter.native(&predicate, &schema).unwrap().is_some());
    }

    #[test]
    fn integer_overflow_uses_datafusion_arithmetic() {
        let schema = Schema::new(vec![Field::new("value", DataType::Int64, false)]);
        let value: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
        let maximum: Arc<dyn PhysicalExpr> =
            Arc::new(Literal::new(ScalarValue::Int64(Some(i64::MAX))));
        let arithmetic: Arc<dyn PhysicalExpr> =
            Arc::new(BinaryExpr::new(value, Operator::Plus, maximum));
        let converter = ScanExpressionConverter::new(VortexSession::default());
        assert!(converter.native(&arithmetic, &schema).unwrap().is_none());
    }

    #[test]
    fn decimal_arithmetic_pushdown_requires_matching_unclamped_types() {
        let converter = ScanExpressionConverter::new(VortexSession::default());
        for (operator, left, right, expected) in [
            (
                Operator::Plus,
                DataType::Decimal128(37, 2),
                DataType::Decimal128(37, 2),
                true,
            ),
            (
                Operator::Minus,
                DataType::Decimal128(37, 2),
                DataType::Decimal128(37, 2),
                true,
            ),
            (
                Operator::Multiply,
                DataType::Decimal128(18, 2),
                DataType::Decimal128(18, 2),
                true,
            ),
            (
                Operator::Multiply,
                DataType::Decimal128(15, 2),
                DataType::Decimal128(15, 2),
                true,
            ),
            (
                Operator::Plus,
                DataType::Decimal128(37, 37),
                DataType::Decimal128(37, 37),
                true,
            ),
            (
                Operator::Multiply,
                DataType::Decimal128(18, 18),
                DataType::Decimal128(18, 18),
                true,
            ),
            (
                Operator::Plus,
                DataType::Decimal128(38, 2),
                DataType::Decimal128(38, 2),
                false,
            ),
            (
                Operator::Multiply,
                DataType::Decimal128(19, 2),
                DataType::Decimal128(19, 2),
                false,
            ),
            (
                Operator::Multiply,
                DataType::Decimal128(18, 2),
                DataType::Decimal128(17, 2),
                false,
            ),
            (
                Operator::Plus,
                DataType::Decimal128(18, 2),
                DataType::Decimal128(18, 3),
                false,
            ),
            (
                Operator::Multiply,
                DataType::Decimal128(15, -1),
                DataType::Decimal128(15, -1),
                false,
            ),
            (
                Operator::Divide,
                DataType::Decimal128(18, 2),
                DataType::Decimal128(18, 2),
                false,
            ),
        ] {
            let schema = Schema::new(vec![
                Field::new("a", left, true),
                Field::new("b", right, true),
            ]);
            let arithmetic: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                operator,
                Arc::new(Column::new("b", 1)),
            ));
            assert_eq!(
                converter.native(&arithmetic, &schema).unwrap().is_some(),
                expected,
                "{arithmetic} with {schema:?}",
            );
        }
    }

    #[test]
    fn decimal_negation_and_precision_or_scale_casts_stay_in_datafusion() {
        let schema = Schema::new(vec![Field::new("value", DataType::Decimal128(18, 2), true)]);
        let value: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
        let converter = ScanExpressionConverter::new(VortexSession::default());
        let negative: Arc<dyn PhysicalExpr> = Arc::new(NegativeExpr::new(value.clone()));
        assert!(converter.native(&negative, &schema).unwrap().is_none());
        for target in [
            DataType::Decimal128(19, 2),
            DataType::Decimal128(18, 1),
            DataType::Decimal128(19, 3),
        ] {
            let cast: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(value.clone(), target, None));
            assert!(converter.native(&cast, &schema).unwrap().is_none());
        }
    }

    #[test]
    fn floating_predicates_stay_in_datafusion_while_arithmetic_can_push_down() {
        let schema = Schema::new(vec![Field::new("value", DataType::Float64, true)]);
        let value: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 0));
        let zero: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Float64(Some(0.0))));
        let converter = ScanExpressionConverter::new(VortexSession::default());
        for operator in [
            Operator::Eq,
            Operator::NotEq,
            Operator::Lt,
            Operator::LtEq,
            Operator::Gt,
            Operator::GtEq,
        ] {
            let predicate: Arc<dyn PhysicalExpr> =
                Arc::new(BinaryExpr::new(value.clone(), operator, zero.clone()));
            assert!(converter.native(&predicate, &schema).unwrap().is_none());
        }
        for negated in [false, true] {
            let predicate: Arc<dyn PhysicalExpr> = Arc::new(
                InListExpr::try_new(value.clone(), vec![zero.clone()], negated, &schema).unwrap(),
            );
            assert!(converter.native(&predicate, &schema).unwrap().is_none());
        }
        for operator in [Operator::Plus, Operator::Divide] {
            let arithmetic: Arc<dyn PhysicalExpr> =
                Arc::new(BinaryExpr::new(value.clone(), operator, zero.clone()));
            assert!(converter.native(&arithmetic, &schema).unwrap().is_some());
        }
    }
}

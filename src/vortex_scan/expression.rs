// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Recursive conversion from DataFusion expressions to Vortex expressions.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Result, exec_datafusion_err};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::BinaryExpr;
use datafusion::physical_expr::utils::collect_columns;
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::DType;
use vortex::expr::{Expression, lit};
use vortex::session::VortexSession;
use vortex_datafusion::convert::{ConvertibleCtx, default_convert_recursive};

use super::convert::compatible;
use super::df_scalar::{Mode, lower as lower_df, native_infallible};
use super::properties::infallible;

#[derive(Clone, Copy)]
pub(super) struct Converter<'a> {
    session: &'a VortexSession,
    mode: Mode,
    fallback: bool,
    infallible_region: bool,
}

impl<'a> Converter<'a> {
    pub(super) fn new(session: &'a VortexSession, mode: Mode) -> Self {
        Self {
            session,
            mode,
            fallback: true,
            infallible_region: false,
        }
    }

    #[cfg(test)]
    pub(super) fn without_fallback(mut self) -> Self {
        self.fallback = false;
        self
    }

    pub(super) fn try_convert(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        let mut indices = Vec::new();
        for column in collect_columns(expr) {
            let field = schema.fields().get(column.index()).ok_or_else(|| {
                exec_datafusion_err!(
                    "Column {}@{} is out of bounds",
                    column.name(),
                    column.index()
                )
            })?;
            if field.name() != column.name() {
                return Err(exec_datafusion_err!(
                    "Column {}@{} refers to field {}",
                    column.name(),
                    column.index(),
                    field.name()
                ));
            }
            // Vortex expressions and callbacks use field names as identifiers.
            if schema.index_of(field.name()).ok() != Some(column.index()) {
                return Ok(None);
            }
            indices.push(column.index());
        }
        indices.sort_unstable();
        indices.dedup();
        let ctx = ConvertibleCtx::new(schema, self.session);
        let Ok(input_dtype) = ctx
            .session
            .arrow()
            .from_arrow_schema(&schema.project(&indices)?)
        else {
            return Ok(None);
        };
        let Some(converted) = self.convert_node(expr, &ctx, None)? else {
            return Ok(None);
        };
        // The default `return_field` formats the expression to get the field name.
        // For a Boolean result, the type and nullability are sufficient.
        let expected = if expr.data_type(schema)? == DataType::Boolean {
            DType::Bool(expr.nullable(schema)?.into())
        } else {
            let Some(dtype) = ctx.arrow_dtype(expr.return_field(schema)?.as_ref())? else {
                return Ok(None);
            };
            dtype
        };
        Ok(converted
            .return_dtype(&input_dtype)
            .is_ok_and(|actual| actual.eq_ignore_nullability(&expected))
            .then_some(converted))
    }

    fn convert_node(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        ctx: &ConvertibleCtx<'_>,
        type_hint: Option<&Field>,
    ) -> Result<Option<Expression>> {
        let monotone = expr
            .downcast_ref::<BinaryExpr>()
            .is_some_and(|binary| matches!(binary.op(), Operator::And | Operator::Or));
        let advisory_children = monotone && self.mode == Mode::Hint;
        // DataFusion can skip the right operand of AND or OR.
        // Exact conversion does one infallibility test of the full Boolean expression.
        let short_circuit_safe = !monotone
            || advisory_children
            || self.infallible_region
            || infallible(expr, ctx.schema);
        if short_circuit_safe && compatible(expr, ctx.schema)? {
            let child_converter = Self {
                mode: if advisory_children {
                    Mode::Hint
                } else {
                    Mode::Exact
                },
                infallible_region: self.infallible_region || (monotone && !advisory_children),
                ..*self
            };
            let native = default_convert_recursive(expr, ctx, type_hint, |child, ctx, hint| {
                let converted = child_converter.convert_node(child, ctx, hint)?;
                // A `true` operand for an unsupported hint can only add rows to the result.
                Ok(converted.or_else(|| advisory_children.then(|| lit(true))))
            })?;
            if let Some(native) = native
                && (self.mode == Mode::Exact || advisory_children || native_infallible(&native))
            {
                return Ok(Some(native));
            }
        }

        // A DataFusion callback reads a batch. It cannot read the parameters of a Vortex lambda.
        if !self.fallback || ctx.scope.is_some() {
            return Ok(None);
        }
        let exact = Self {
            mode: Mode::Exact,
            ..*self
        };
        lower_df(ctx.session, expr, ctx.schema, self.mode, |child| {
            exact.convert_node(child, ctx, None)
        })
    }
}

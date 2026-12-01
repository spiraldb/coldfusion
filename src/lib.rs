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

//! Read-only access to Iceberg tables from DataFusion.

mod arrow;
mod predicate;
mod reader;

mod vortex_scan;

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::stats::Precision;
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::ExecutionPlan;
/// The Iceberg API for the types that this crate accepts.
pub use iceberg;
use iceberg::Runtime;
use iceberg::table::Table;
use reader::FileCache;
use tokio::sync::OnceCell;

use crate::arrow::schema_to_arrow_schema;

/// A DataFusion table for one Iceberg snapshot.
#[derive(Debug)]
pub struct IcebergTableProvider {
    table: Table,
    schema: SchemaRef,
    file_cache: OnceCell<FileCache>,
    reader_runtime: Option<Runtime>,
    exact_filter_pushdown: bool,
    exact_filter_columns: HashSet<String>,
}

fn view_typed_schema(schema: &Schema) -> Schema {
    let fields: Fields = schema
        .fields()
        .iter()
        .map(|field| Arc::new(view_typed_field(field)))
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn view_typed_field(field: &Field) -> Field {
    let data_type = match field.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| Arc::new(view_typed_field(field)))
                .collect(),
        ),
        DataType::List(field) => DataType::List(Arc::new(view_typed_field(field))),
        DataType::LargeList(field) => DataType::LargeList(Arc::new(view_typed_field(field))),
        other => other.clone(),
    };
    field.clone().with_data_type(data_type)
}

impl IcebergTableProvider {
    /// Makes a provider from the schema and snapshot in the metadata of `table`.
    ///
    /// To use a different schema or snapshot, load the table again.
    /// Then, make a new provider.
    pub fn try_new(table: Table) -> Result<Self> {
        // A correct Iceberg file contains each required field that has no initial default.
        // The field ID stays the same after a rename.
        let exact_filter_columns = if table
            .metadata()
            .partition_specs_iter()
            .all(|spec| spec.fields().is_empty())
        {
            table
                .metadata()
                .current_schema()
                .as_struct()
                .fields()
                .iter()
                .filter(|field| {
                    table.metadata().schemas_iter().all(|schema| {
                        schema
                            .as_struct()
                            .field_by_id(field.id)
                            .is_some_and(|historical| {
                                historical.required && historical.initial_default.is_none()
                            })
                    })
                })
                .map(|field| field.name.clone())
                .collect()
        } else {
            HashSet::new()
        };
        let schema = schema_to_arrow_schema(table.metadata().current_schema()).map_err(external)?;
        let schema = Arc::new(view_typed_schema(&schema));
        Ok(Self {
            table,
            schema,
            file_cache: OnceCell::new(),
            reader_runtime: Runtime::try_current().ok(),
            exact_filter_pushdown: true,
            exact_filter_columns,
        })
    }

    /// Sets the exact filter pushdown option. The default is `true`.
    ///
    /// When this option is `false`, DataFusion keeps the residual filter.
    ///
    /// When this option is `true`, DataFusion can remove its residual filter for a
    /// supported predicate. Each field must be top-level and required in each schema.
    /// Each field must have no initial default in each schema. The Iceberg files
    /// and their mappings by field ID or name must be correct.
    ///
    /// If a partition spec has fields, DataFusion keeps the residual filter.
    /// The reader can get partition values from metadata.
    pub fn with_exact_filter_pushdown(mut self, enabled: bool) -> Self {
        self.exact_filter_pushdown = enabled;
        self
    }
}

fn external(error: iceberg::Error) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

#[async_trait]
impl TableProvider for IcebergTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(indices) => Arc::new(self.schema.project(indices)?),
            None => self.schema.clone(),
        };
        let mut builder = self
            .table
            .scan()
            .select(schema.fields().iter().map(|f| f.name()));
        if let Some(predicate) = filters
            .iter()
            .filter_map(|expr| predicate::predicate(expr, self.table.metadata().current_schema()))
            .reduce(|a, b| a.and(b))
        {
            builder = builder.with_filter(predicate);
        }
        let scan = builder.build().map_err(external)?;
        let tasks = futures::TryStreamExt::try_collect::<Vec<_>>(
            scan.plan_files().await.map_err(external)?,
        )
        .await
        .map_err(external)?;
        vortex_scan::scan(self, &tasks, filters, projection, state).await
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|expr| {
                if self.exact_filter_pushdown
                    && expr
                        .column_refs()
                        .iter()
                        .all(|column| self.exact_filter_columns.contains(column.name.as_str()))
                    && predicate::exact_predicate(expr, self.table.metadata().current_schema())
                        .is_some()
                {
                    TableProviderFilterPushDown::Exact
                } else if predicate::predicate(expr, self.table.metadata().current_schema())
                    .is_some()
                {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    fn statistics(&self) -> Option<Statistics> {
        let snapshot = self.table.metadata().current_snapshot()?;
        let summary = &snapshot.summary().additional_properties;
        let mut statistics = Statistics::new_unknown(&self.schema);
        statistics.num_rows = summary
            .get("total-records")
            .and_then(|value| value.parse().ok())
            .map_or(Precision::Absent, Precision::Inexact);

        Some(statistics)
    }
}

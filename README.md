# ColdFusion

ColdFusion is a read-only Iceberg table provider for DataFusion 56. A table can
contain Parquet files, Vortex files, or a mixture of the two formats. Iceberg
selects the data and delete files for the snapshot. ColdFusion reads the files
through Vortex layouts.

## Register a table

1. Add the dependencies to your `Cargo.toml` file.

   ```toml
   [dependencies]
   coldfusion = { git = "https://github.com/spiraldb/coldfusion", branch = "main" }
   datafusion = { version = "=56.0.0", default-features = false, features = ["sql"] }
   ```

2. Use `coldfusion::iceberg` to get an Iceberg table.
3. Make the provider on a Tokio runtime with I/O and timers enabled.
4. Register the provider with DataFusion.

   ```rust,no_run
   use std::sync::Arc;

   use coldfusion::{IcebergTableProvider, iceberg::table::Table};
   use datafusion::common::Result;
   use datafusion::prelude::{SessionConfig, SessionContext};

   fn register(table: Table) -> Result<SessionContext> {
       let context = SessionContext::new_with_config(
           SessionConfig::new().with_target_partitions(14),
       );
       context.register_table("events", Arc::new(IcebergTableProvider::try_new(table)?))?;
       Ok(context)
   }
   ```

5. Keep the runtime active until DataFusion completes the scans.

## Scan behavior

### Partitions

ColdFusion uses the session target, with the row-group count as a maximum for
Parquet-only scans. If that number is less than two, ColdFusion uses two
output partitions. DataFusion can repartition the output for subsequent
operations.

For Vortex files, the split planner uses the projection and filter to merge
small row ranges or divide large ranges. Some partitions can be empty.
DataFusion sorts and limits the output after the scan to keep the scan parallel.

### Schema and deletes

ColdFusion identifies fields by Iceberg field ID. It supplies initial defaults
and values for identity partitions. It uses position and equality deletes to
remove rows. An equality key can refer to a field in a previous schema.

The provider can read only unencrypted files. Delete files must use Parquet
or Vortex.

The Arrow output uses view types for strings and binary values. This includes
values in structs and variable-length lists. The view types let DataFusion use
the buffers directly.

### Filters and projections

Iceberg uses supported static predicates on primitive fields to prune manifests.
The Parquet reader uses available statistics to prune row groups and pages.
Page pruning is always enabled. The reader can filter rows without a page index.

The same converter makes Vortex expressions from filters and projections for
Parquet and Vortex scans. A Vortex expression can use a DataFusion callback for
a part that Vortex cannot evaluate directly. ColdFusion keeps conditional
branches together if evaluation of each branch can change the result.

These expressions stay in DataFusion.

- Volatile or asynchronous expressions.
- Projections with dynamic filters. A filter update can add an expression
  that Vortex cannot evaluate.
- Callbacks that give Arrow results without a compatible Vortex type.
- Callbacks that give decimal results. A callback can use a decimal as an
  intermediate value. Vortex can evaluate supported decimal operations directly.

The scan can evaluate a filter before it selects the rows. Thus, when a scan
has deletes, ColdFusion moves only filters that it identifies as infallible
into the scan. Projections use the selected rows.

The scan can use a dynamic join filter as a hint. The join evaluates the full
predicate. If DataFusion gives an error during hint evaluation, the callback
keeps all rows. A callback for an exact expression gives the DataFusion error.

A hint callback stops filtering when its count of nonempty batches that keep
all rows is three. A batch that removes rows resets the count. A filter update
starts a new count.

For exact filter pushdown, see the API documentation for
[`with_exact_filter_pushdown`](src/lib.rs).

### Caches and statistics

The provider shares bounded caches for file metadata and file data across
queries. An expression cache is local to its scan. Files in the same scan share
the decoded delete keys.

Scans give Vortex execution metrics. The I/O counters give totals across queries.
There is no per-query `bytes_scanned` metric.

ColdFusion opens each selected file to plan the work and get the field bounds.
For top-level Iceberg `int` and `long` fields, it uses footer bounds as estimates
that include all possible values. This also applies after a rename or type
promotion. If a file has no bounds for a field, ColdFusion gives no bounds for
that field. It gives no distinct counts or null counts. DataFusion can use the
bounds to select the join order and the build side of each join.

## Dependencies

[`Cargo.toml`](Cargo.toml) gives the Git revisions for Iceberg, Vortex, and
[`vortex-parquet`](https://github.com/spiraldb/vortex-parquet). The Vortex core
and the Vortex adapter for DataFusion use the same revision. ColdFusion builds
without local Cargo patches.

Iceberg uses a different release of Vortex internally. ColdFusion passes Arrow
schemas from Iceberg to DataFusion through the Arrow C Data Interface.
`vortex-parquet` uses Arrow for nested types that its Vortex layouts do not
support.

The source for the Iceberg and DataFusion integration is in ColdFusion. The source
for the Parquet layouts is in `vortex-parquet`.

## Validation

Run the checks in [the CI workflow](.github/workflows/ci.yml).

## Benchmarks

Measure the time for each format with the same data and queries. Compare each
query result with its reference result. Keep generated benchmark files out of
Git. Store the files in a local directory that Git ignores or in CI artifact
storage.

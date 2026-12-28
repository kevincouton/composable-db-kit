//! Embedded DataFusion context and deterministic Int64 fixture table.

use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;
use tracing::info;

/// Default fixture row count (1M rows, three Int64 columns).
pub const DEFAULT_ROWS: usize = 1_000_000;
/// Default table name used by presets and SQL queries.
pub const DEFAULT_TABLE: &str = "events";

/// Build a `SessionContext` with a `MemTable` fixture of `rows` Int64 triples.
///
/// Columns: `id` (0..rows), `grp` (id % 10000), `val` ((id * 31) % 10007).
/// Partitions receive contiguous id ranges so union row counts are exact.
pub fn build_context_with_fixture(
    table: &str,
    rows: usize,
    partitions: usize,
) -> Result<SessionContext> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let part_count = partitions.max(1);
    let mut parts = Vec::with_capacity(part_count);
    for p in 0..part_count {
        let start = (rows * p / part_count) as i64;
        let end = (rows * (p + 1) / part_count) as i64;
        let ids = Int64Array::from_iter_values(start..end);
        let grps = Int64Array::from_iter_values((start..end).map(|i| i % 10_000));
        let vals = Int64Array::from_iter_values((start..end).map(|i| (i * 31) % 10_007));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(ids), Arc::new(grps), Arc::new(vals)],
        )
        .context("building fixture RecordBatch")?;
        parts.push(vec![batch]);
    }
    let table_provider = MemTable::try_new(schema, parts).context("creating MemTable")?;
    let config = SessionConfig::new().with_target_partitions(part_count);
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table(table, Arc::new(table_provider))
        .with_context(|| format!("registering MemTable {table}"))?;
    info!(
        table,
        rows,
        partitions = part_count,
        "in-memory fixture registered"
    );
    Ok(ctx)
}

/// SQL text for a named benchmark workload.
pub fn preset_query(preset: &str) -> Option<&'static str> {
    match preset {
        "tiny" => Some("SELECT id, grp, val FROM events WHERE id < 10 ORDER BY id"),
        "lookup" => Some("SELECT id, val FROM events WHERE id = 42"),
        "medium" => Some("SELECT id, grp, val FROM events WHERE id < 100000"),
        "large" => Some("SELECT id, grp, val FROM events"),
        "large_agg" => Some(
            "SELECT grp, SUM(val) AS total_val, COUNT(*) AS n FROM events GROUP BY grp ORDER BY grp",
        ),
        _ => None,
    }
}

/// Expected result row count for a named workload on a fixture of `rows` rows.
pub fn expected_rows(preset: &str, rows: usize) -> Option<usize> {
    match preset {
        "tiny" => Some(rows.min(10)),
        "lookup" => Some(if rows > 42 { 1 } else { 0 }),
        "medium" => Some(rows.min(100_000)),
        "large" => Some(rows),
        "large_agg" => Some(rows.min(10_000)),
        _ => None,
    }
}

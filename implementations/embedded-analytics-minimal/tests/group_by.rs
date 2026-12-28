//! Integration test: build a 100k-row Parquet fixture in a temp dir, register
//! it, run a GROUP BY, and assert exact per-category counts.
//!
//! Network-free and deterministic: category = i % 6 over 100_000 rows, so
//! expected counts are fixed integers computed below.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
// The fixture writer uses the standalone arrow 56 dev-dep; the query-result
// assertions use datafusion's re-exported arrow (54.x for datafusion 46) —
// the two are different crates in the dependency graph and must not mix.
use arrow::array::{Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::array::{Int64Array as DfInt64Array, StringArray as DfStringArray};
use datafusion::arrow::datatypes::DataType as DfDataType;
use embedded_analytics_minimal::Analytics;
use parquet::arrow::ArrowWriter;

const ROWS: usize = 100_000;
const CATEGORIES: [&str; 6] = ["cat-0", "cat-1", "cat-2", "cat-3", "cat-4", "cat-5"];

fn events_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("qty", DataType::Int32, false),
    ]))
}

/// Write `ROWS` deterministic events to `path`: `category = i % 6`.
fn write_fixture(path: &Path) -> Result<()> {
    let file = File::create(path).with_context(|| format!("creating {}", path.display()))?;
    let mut writer = ArrowWriter::try_new(file, events_schema(), None)?;

    let ids: Vec<i64> = (0..ROWS as i64).collect();
    let categories: Vec<&str> = (0..ROWS)
        .map(|i| CATEGORIES[i % CATEGORIES.len()])
        .collect();
    let values: Vec<f64> = (0..ROWS).map(|i| (i % 1_000) as f64 * 0.5).collect();
    let qtys: Vec<i32> = (0..ROWS).map(|i| (i % 37) as i32).collect();

    let batch = RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(categories)),
            Arc::new(Float64Array::from(values)),
            Arc::new(Int32Array::from(qtys)),
        ],
    )?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

/// Expected GROUP BY counts for `category = i % 6` over ROWS rows.
fn expected_counts() -> Vec<(&'static str, u64)> {
    CATEGORIES
        .iter()
        .enumerate()
        .map(|(c, name)| {
            let n = (ROWS - c + CATEGORIES.len() - 1) / CATEGORIES.len();
            (*name, n as u64)
        })
        .collect()
}

#[tokio::test]
async fn group_by_category_counts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("events.parquet");
    write_fixture(&path)?;

    let analytics = Analytics::new();
    analytics
        .register_parquet("events", path.to_str().context("non-utf8 temp path")?)
        .await?;

    let batches = analytics
        .sql(
            "SELECT category, COUNT(*) AS n \
             FROM events GROUP BY category ORDER BY category",
        )
        .await?;

    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), CATEGORIES.len());

    let counts = batch
        .column(1)
        .as_any()
        .downcast_ref::<DfInt64Array>()
        .expect("COUNT(*) should be Int64");

    // GROUP BY on Utf8 comes back dictionary-encoded (or Utf8View, depending on
    // DataFusion's string normalization); cast the result column to plain Utf8
    // in the test so the assertion compares plain strings.
    let cats = datafusion::arrow::compute::cast(batch.column(0).as_ref(), &DfDataType::Utf8)?;
    let cats = cats
        .as_any()
        .downcast_ref::<DfStringArray>()
        .expect("explicit cast to Utf8 must yield StringArray");

    let expected = expected_counts();
    for (i, &(name, n)) in expected.iter().enumerate() {
        assert_eq!(cats.value(i), name, "category order mismatch");
        assert_eq!(counts.value(i) as u64, n, "{name} count mismatch");
    }
    let total: u64 = (0..batch.num_rows()).map(|i| counts.value(i) as u64).sum();
    assert_eq!(total, ROWS as u64, "per-category counts must sum to ROWS");

    Ok(())
}

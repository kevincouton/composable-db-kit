//! Synthetic event generator for the hot buffer.
//!
//! Modeled on lakehouse-sql-node's datagen.rs, smaller: fully deterministic
//! (pure arithmetic — no RNG), so integration tests can assert exact totals.
//! `id` is the single source of every column's value; batches are sliced at
//! `BATCH_SIZE` rows.

use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::array::{
    Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};

pub const CATEGORIES: [&str; 6] = ["cat-0", "cat-1", "cat-2", "cat-3", "cat-4", "cat-5"];

pub const BATCH_SIZE: usize = 8192;

/// Epoch millis base for the `ts` column.
pub const TS_BASE: i64 = 1_700_000_000_000;

/// Utf8View (not Utf8): the cold Parquet reader emits string views by default
/// in DataFusion 46, and `UnionExec` requires field-type equality across
/// children — so the canonical schema declares Utf8View and the hot side
/// matches it.
pub fn events_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false), // epoch millis
        Field::new("user_id", DataType::Utf8View, false),
        Field::new("category", DataType::Utf8View, false),
        Field::new("value", DataType::Float64, false),
        Field::new("qty", DataType::Int32, false),
    ]))
}

/// Deterministic pseudo-random spread in [0, 1000) derived from `id`
/// (Weyl sequence — decorrelates adjacent ids without an RNG).
fn value_of(id: i64) -> f64 {
    ((id.wrapping_mul(2_654_435_761) % 10_000).unsigned_abs() as f64) / 10.0
}

/// Generate `rows` events with ids `[start_id, start_id + rows)` as RecordBatches.
///
/// Deterministic per (start_id, rows): the same call always produces the same
/// bytes, which is what lets tests assert exact aggregates across flushes.
pub fn generate_batches(start_id: i64, rows: usize) -> Result<Vec<RecordBatch>> {
    let schema = events_schema();
    let mut batches = Vec::with_capacity(rows.div_ceil(BATCH_SIZE));
    let mut id = start_id;
    let mut remaining = rows;
    while remaining > 0 {
        let n = remaining.min(BATCH_SIZE);
        let ids: Vec<i64> = (0..n as i64).map(|i| id + i).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(Int64Array::from(
                    ids.iter()
                        .map(|i| TS_BASE + i % 86_400_000)
                        .collect::<Vec<_>>(),
                )),
                Arc::new(StringViewArray::from(
                    ids.iter()
                        .map(|i| format!("user-{}", i % 100_000))
                        .collect::<Vec<_>>(),
                )),
                Arc::new(StringViewArray::from(
                    ids.iter()
                        .map(|i| CATEGORIES[(*i as usize) % CATEGORIES.len()])
                        .collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(
                    ids.iter().map(|i| value_of(*i)).collect::<Vec<_>>(),
                )),
                Arc::new(Int32Array::from(
                    ids.iter()
                        .map(|i| (*i % 100 + 1) as i32)
                        .collect::<Vec<_>>(),
                )),
            ],
        )?;
        batches.push(batch);
        id += n as i64;
        remaining -= n;
    }
    Ok(batches)
}

//! Flush seam: turn a decoded fjall snapshot into one Parquet file in the
//! OLAP mirror directory.
//!
//! The Parquet schema is fixed (see [`row_schema`]); string columns are
//! written as `Utf8`. DataFusion 46's Parquet reader emits `Utf8View`
//! (StringViewArray) for them, so consumers asserting on string columns must
//! canonicalize with `arrow::compute::cast(col, &DataType::Utf8)` — numeric
//! columns cross the seam unchanged.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use tracing::instrument;

use crate::Row;

/// Parquet schema of the OLAP mirror: one file per flush, all files share it.
pub fn row_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
        Field::new("category", DataType::Utf8, false),
    ]))
}

/// Build the single RecordBatch holding the whole snapshot. Columnar build:
/// one array per field over the decoded rows.
fn build_batch(rows: &[(String, Row)]) -> Result<RecordBatch> {
    let keys = StringArray::from_iter_values(rows.iter().map(|(k, _)| k.as_str()));
    let seqs = Int64Array::from_iter_values(rows.iter().map(|(_, r)| r.seq));
    let qtys = Int64Array::from_iter_values(rows.iter().map(|(_, r)| r.qty));
    let prices = Float64Array::from_iter_values(rows.iter().map(|(_, r)| r.price));
    let categories = StringArray::from_iter_values(rows.iter().map(|(_, r)| r.category.as_str()));
    RecordBatch::try_new(
        row_schema(),
        vec![
            Arc::new(keys),
            Arc::new(seqs),
            Arc::new(qtys),
            Arc::new(prices),
            Arc::new(categories),
        ],
    )
    .context("building parquet batch")
}

/// Write one time-stamped Parquet file into `olap_dir` holding `rows`.
/// Returns the flush metadata (path, row count, file size).
///
/// An empty snapshot still writes a valid (0-row) file: the mirror stays
/// readable and the registration schema stays stable.
#[instrument(skip(olap_dir, rows), fields(rows = rows.len()))]
pub fn write_flush(olap_dir: &Path, rows: &[(String, Row)]) -> Result<crate::FlushInfo> {
    let path: PathBuf = olap_dir.join(format!("olap-{}.parquet", file_stamp()));
    let file = File::create(&path).with_context(|| format!("creating {}", path.display()))?;
    let schema = row_schema();
    let mut writer = ArrowWriter::try_new(file, schema, None)
        .with_context(|| format!("creating parquet writer for {}", path.display()))?;
    if !rows.is_empty() {
        let batch = build_batch(rows)?;
        writer
            .write(&batch)
            .with_context(|| format!("writing batch to {}", path.display()))?;
    }
    writer
        .close()
        .with_context(|| format!("closing parquet writer for {}", path.display()))?;
    let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
    Ok(crate::FlushInfo {
        path,
        rows: rows.len(),
        bytes,
    })
}

/// Time-stamp for flush file names: nanoseconds since epoch (collision-safe
/// at flush cadences this kit operates on).
fn file_stamp() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

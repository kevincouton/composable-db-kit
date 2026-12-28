//! Synthetic event generator: writes Parquet files locally covering every Arrow
//! type the wire endpoint knows how to encode, so `psql` can be pointed at the
//! result without any external data.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{
    BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, RecordBatch, StringBuilder,
    TimestampMillisecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use parquet::arrow::ArrowWriter;
use tracing::{info, instrument};

pub const CATEGORIES: [&str; 6] = ["cat-0", "cat-1", "cat-2", "cat-3", "cat-4", "cat-5"];

/// One column per supported wire type: Int64, Int32, Float64, Utf8, Boolean,
/// Timestamp(millis). Anything the endpoint can encode, in one table.
pub fn events_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("category", DataType::Utf8, false),
        Field::new("user_id", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("qty", DataType::Int32, false),
        Field::new("active", DataType::Boolean, false),
    ]))
}

/// Epoch millis for 2024-01-01T00:00:00Z.
pub const BASE_TS_MILLIS: i64 = 1_704_067_200_000;

/// Generate `rows` events split across `files` Parquet files in `out_dir`.
/// Deterministic (fixed seed) so tests and demos are reproducible.
///
/// Returns the paths of the written files.
#[instrument(skip(out_dir))]
pub async fn generate(rows: usize, files: usize, out_dir: &Path) -> Result<Vec<PathBuf>> {
    assert!(files > 0, "files must be > 0");
    std::fs::create_dir_all(out_dir)?;
    let schema = events_schema();
    let mut paths = Vec::new();
    let mut next_id: i64 = 0;

    let rows_per_file = rows / files;

    for f in 0..files {
        let path = out_dir.join(format!("events_{f:03}.parquet"));
        let file = File::create(&path).with_context(|| format!("creating {}", path.display()))?;
        let mut writer = ArrowWriter::try_new(file, schema.clone(), None)?;

        // One 10k-row block per category round-robin: category statistics stay
        // clustered per row group, so predicate pushdown remains visible.
        let block_rows = 10_000usize.min(rows_per_file.max(1));
        let mut written = 0usize;
        let mut block = f % CATEGORIES.len();
        while written < rows_per_file {
            let n = block_rows.min(rows_per_file - written);
            let category = CATEGORIES[block % CATEGORIES.len()];

            let mut id_b = Int64Builder::new();
            let mut ts_b = TimestampMillisecondBuilder::new();
            let mut cat_b = StringBuilder::new();
            let mut user_b = StringBuilder::new();
            let mut val_b = Float64Builder::new();
            let mut qty_b = Int32Builder::new();
            let mut act_b = BooleanBuilder::new();

            for _ in 0..n {
                id_b.append_value(next_id);
                next_id += 1;
                ts_b.append_value(BASE_TS_MILLIS + next_id % 86_400_000);
                cat_b.append_value(category);
                user_b.append_value(format!("user-{}", next_id % 1_000));
                val_b.append_value(((next_id % 10_000) as f64) / 10.0);
                qty_b.append_value(((next_id % 100) + 1) as i32);
                act_b.append_value(next_id % 2 == 0);
            }

            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(id_b.finish()),
                    Arc::new(ts_b.finish()),
                    Arc::new(cat_b.finish()),
                    Arc::new(user_b.finish()),
                    Arc::new(val_b.finish()),
                    Arc::new(qty_b.finish()),
                    Arc::new(act_b.finish()),
                ],
            )?;
            writer.write(&batch)?;
            written += n;
            block += 1;
        }
        writer.close()?;
        info!(file = %path.display(), rows = rows_per_file, "parquet file written");
        paths.push(path);
    }
    Ok(paths)
}

//! Original clustered reference event generator (local Parquet, optional S3 upload).

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use arrow::array::{Float64Builder, Int32Builder, Int64Builder, RecordBatch, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use tracing::{info, instrument};

use crate::engine::StoreConfig;

/// Six category labels used by the reference clustered generator.
pub const CATEGORIES: [&str; 6] = ["cat-0", "cat-1", "cat-2", "cat-3", "cat-4", "cat-5"];

/// Arrow schema of the reference `events` dataset (`ts` is Int64 epoch milliseconds).
pub fn events_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("user_id", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("qty", DataType::Int32, false),
    ]))
}

/// Generate clustered reference-style events into `rows` rows across `files` Parquet files.
///
/// Rows are written in category blocks so Parquet min/max statistics enable row-group pruning.
/// When `upload` is provided, also PUT each file to `s3://<bucket>/events/`.
#[instrument(skip(out_dir, upload))]
pub async fn generate(
    rows: usize,
    files: usize,
    out_dir: &Path,
    upload: Option<&StoreConfig>,
) -> Result<Vec<PathBuf>> {
    if files == 0 || rows == 0 {
        bail!("files and rows must both be greater than zero");
    }
    std::fs::create_dir_all(out_dir)?;
    let schema = events_schema();
    let mut rng = SmallRng::seed_from_u64(42);
    let mut paths = Vec::new();
    let mut next_id: i64 = 0;

    let base_rows = rows / files;
    let extra_rows = rows % files;

    for f in 0..files {
        let target_rows = base_rows + usize::from(f < extra_rows);
        let path = out_dir.join(format!("events_{f:03}.parquet"));
        let file = File::create(&path).with_context(|| format!("creating {}", path.display()))?;
        let mut writer = ArrowWriter::try_new(file, schema.clone(), None)?;

        let mut written = 0usize;
        let mut block = f % CATEGORIES.len();
        let block_rows = (target_rows / CATEGORIES.len()).max(1);
        while written < target_rows {
            let n = block_rows.min(target_rows - written);
            let category = CATEGORIES[block % CATEGORIES.len()];

            let mut id_b = Int64Builder::new();
            let mut ts_b = Int64Builder::new();
            let mut user_b = StringBuilder::new();
            let mut cat_b = StringBuilder::new();
            let mut val_b = Float64Builder::new();
            let mut qty_b = Int32Builder::new();

            for _ in 0..n {
                id_b.append_value(next_id);
                next_id += 1;
                ts_b.append_value(1_700_000_000_000i64 + next_id % 86_400_000);
                user_b.append_value(format!("user-{}", rng.gen_range(0..100_000)));
                cat_b.append_value(category);
                val_b.append_value(rng.gen::<f64>().powi(3) * 1000.0);
                qty_b.append_value(rng.gen_range(1..=100));
            }

            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(id_b.finish()),
                    Arc::new(ts_b.finish()),
                    Arc::new(user_b.finish()),
                    Arc::new(cat_b.finish()),
                    Arc::new(val_b.finish()),
                    Arc::new(qty_b.finish()),
                ],
            )?;
            writer.write(&batch)?;
            written += n;
            block += 1;
        }
        writer.close()?;
        info!(file = %path.display(), rows = target_rows, "parquet file written");
        paths.push(path);
    }

    if let Some(cfg) = upload {
        let store = cfg.object_store()?;
        for path in &paths {
            let bytes = tokio::fs::read(path).await?;
            let size = bytes.len() as u64;
            let name = path
                .file_name()
                .context("generated parquet path has no file name")?;
            let key = object_store::path::Path::from(format!("events/{}", name.to_string_lossy()));
            store.put(&key, bytes.into()).await?;
            info!(key = %key, size, "uploaded to object store");
        }
    }
    Ok(paths)
}

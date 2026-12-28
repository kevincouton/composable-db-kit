//! Engine seam: one `HybridEngine` owning the SessionContext, the hot buffer,
//! and the cold Parquet directory. CLI and tests both drive the engine — the
//! CLI is a thin shell over these four operations.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use parquet::arrow::ArrowWriter;
use tracing::{info, instrument};

use crate::datagen;
use crate::hybrid::{register_hybrid, HotBuffer};

/// Default SQL table name exposed by the engine.
pub const TABLE_NAME: &str = "events";

/// Handle over the hybrid table: hot buffer + cold dir + DataFusion context.
/// (`Debug` is manual — `SessionContext` does not implement it.)
pub struct HybridEngine {
    pub ctx: SessionContext,
    pub hot: Arc<HotBuffer>,
    pub data_dir: PathBuf,
    next_id: std::sync::Mutex<i64>,
}

impl HybridEngine {
    /// Open (or initialize) the database rooted at `data_dir`.
    ///
    /// The cold directory is created if missing. The hot buffer always starts
    /// empty — it is volatile by design (see README "freshness dial").
    #[instrument(skip(data_dir), fields(data_dir = %data_dir.display()))]
    pub async fn open(data_dir: &Path) -> Result<Arc<Self>> {
        std::fs::create_dir_all(data_dir)
            .with_context(|| format!("creating data dir {}", data_dir.display()))?;
        let schema = datagen::events_schema();
        let hot = Arc::new(HotBuffer::new(Arc::clone(&schema)));
        let ctx = SessionContext::new();
        register_hybrid(&ctx, TABLE_NAME, schema, Arc::clone(&hot), data_dir).await?;
        info!(data_dir = %data_dir.display(), "hybrid engine open");
        Ok(Arc::new(Self {
            ctx,
            hot,
            data_dir: data_dir.to_path_buf(),
            next_id: std::sync::Mutex::new(0),
        }))
    }

    /// Ingest `rows` synthetic events into the hot buffer. Returns rows appended.
    #[instrument(skip(self), fields(rows))]
    pub async fn ingest(&self, rows: usize) -> Result<usize> {
        let start_id = {
            let mut guard = self.next_id.lock().unwrap();
            let id = *guard;
            *guard += rows as i64;
            id
        };
        let batches = datagen::generate_batches(start_id, rows)?;
        let mut appended = 0;
        for batch in batches {
            appended += batch.num_rows();
            self.hot.append(batch).await?;
        }
        info!(rows = appended, "ingested into hot buffer");
        Ok(appended)
    }

    /// Flush the hot buffer to a new time-stamped Parquet file in the cold dir.
    /// Returns `Some((path, rows))` when data was written, `None` when the
    /// buffer was empty.
    #[instrument(skip(self))]
    pub async fn flush(&self) -> Result<Option<(PathBuf, usize)>> {
        let batches = self.hot.take().await;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if batches.is_empty() {
            info!("flush: hot buffer empty, nothing to write");
            return Ok(None);
        }
        let path = self
            .data_dir
            .join(format!("events-{}.parquet", new_file_stamp()));
        let file = File::create(&path).with_context(|| format!("creating {}", path.display()))?;
        let mut writer = ArrowWriter::try_new(file, batches[0].schema(), None)?;
        for batch in &batches {
            writer.write(batch)?;
        }
        writer.close()?;
        info!(file = %path.display(), rows, "flushed hot buffer to Parquet");
        Ok(Some((path, rows)))
    }

    /// Run a SQL statement and return (batches, wall time). Timing includes planning.
    #[instrument(skip(self), fields(sql = %sql))]
    pub async fn query(&self, sql: &str) -> Result<(Vec<RecordBatch>, Duration)> {
        let start = Instant::now();
        let df = self.ctx.sql(sql).await?;
        let batches = df.collect().await?;
        let elapsed = start.elapsed();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        info!(rows, ?elapsed, "query complete");
        Ok((batches, elapsed))
    }

    /// Snapshot of the two tiers: hot row count and cold file inventory.
    #[instrument(skip(self))]
    pub async fn status(&self) -> Status {
        let hot_rows = self.hot.row_count().await;
        let cold_files: Vec<(PathBuf, u64)> = std::fs::read_dir(&self.data_dir)
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .map(|e| e.path())
                    .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
                    .map(|p| {
                        let size = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                        (p, size)
                    })
                    .collect()
            })
            .unwrap_or_default();
        let cold_bytes: u64 = cold_files.iter().map(|(_, s)| s).sum();
        Status {
            hot_rows,
            cold_files: cold_files.len(),
            cold_bytes,
        }
    }
}

/// Point-in-time view of both tiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    pub hot_rows: usize,
    pub cold_files: usize,
    pub cold_bytes: u64,
}

/// Time-stamp for flush file names: nanoseconds since epoch (collision-safe at
/// flush cadences this kit operates on).
fn new_file_stamp() -> i64 {
    chrono::Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis() * 1_000_000)
}

/// Schema of the `events` table, exposed for tests and tooling.
pub fn events_schema() -> SchemaRef {
    datagen::events_schema()
}

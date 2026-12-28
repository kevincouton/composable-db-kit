//! Embedded analytics, minimal: SQL over local Parquet files from inside your
//! application. Three method calls total — [`Analytics::new`],
//! [`Analytics::register_parquet`], [`Analytics::sql`] — and you have a
//! DuckDB-shaped query engine in-process.
//!
//! Deliberately absent (see README): no server, no wire protocol, no object
//! store, no tracing/OTel. This crate is the proof that the embedded taste
//! fits in one screen of code.

use anyhow::Result;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::file_format::options::ParquetReadOptions;
use datafusion::prelude::SessionContext;

/// In-process SQL analytics over local files.
///
/// Thin wrapper over a DataFusion [`SessionContext`]. One instance per
/// application is enough; it is cheap to create and `Send + Sync`, so it can
/// be shared across tasks with `Arc`.
pub struct Analytics {
    ctx: SessionContext,
}

impl Analytics {
    /// Create an empty in-memory analytics context.
    pub fn new() -> Self {
        Self {
            ctx: SessionContext::new(),
        }
    }

    /// Register a local Parquet file (or directory of Parquet files) as `name`,
    /// queryable from SQL.
    ///
    /// No `object_store` dependency: paths are plain local filesystem paths.
    pub async fn register_parquet(&self, name: &str, path: &str) -> Result<()> {
        self.ctx
            .register_parquet(name, path, ParquetReadOptions::default())
            .await?;
        Ok(())
    }

    /// Run a SQL query and collect all result batches.
    pub async fn sql(&self, query: &str) -> Result<Vec<RecordBatch>> {
        Ok(self.ctx.sql(query).await?.collect().await?)
    }

    /// Expose the inner [`SessionContext`] for the cases where the thin API is
    /// not enough (registering CSV/JSON, DataFrame API, custom configs).
    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }
}

impl Default for Analytics {
    fn default() -> Self {
        Self::new()
    }
}

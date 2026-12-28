//! The DataFusion-backed query engine behind the shell.
//!
//! Cribbed from `embedded-analytics-minimal`: a thin, documented wrapper over
//! a DataFusion [`SessionContext`]. The one hard-won lesson baked in here
//! (QUALITY.md rule 2): string columns are never plain `Utf8` — Parquet scans
//! emit `Utf8View` and `GROUP BY` keys come back dictionary-encoded — so
//! [`Engine::table_names`] canonicalizes with `arrow::compute::cast` before
//! reading string values.

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::file_format::options::{CsvReadOptions, ParquetReadOptions};
use datafusion::prelude::SessionContext;
use tracing::instrument;

/// In-process SQL engine over local files.
///
/// Thin wrapper over a DataFusion [`SessionContext`]. Cheap to create and
/// `Send + Sync`, so one instance can be shared across tasks with `Arc`.
pub struct Engine {
    ctx: SessionContext,
}

impl Engine {
    /// Create an empty in-memory engine.
    pub fn new() -> Self {
        Self {
            ctx: SessionContext::new(),
        }
    }

    /// Register a local Parquet file (or directory of Parquet files) as
    /// `name`, queryable from SQL.
    #[instrument(skip(self), fields(table = name, path = %path))]
    pub async fn register_parquet(&self, name: &str, path: &str) -> Result<()> {
        self.ctx
            .register_parquet(name, path, ParquetReadOptions::default())
            .await?;
        Ok(())
    }

    /// Register a local CSV file (or directory of CSV files) as `name`,
    /// queryable from SQL. The header row is used for column names.
    #[instrument(skip(self), fields(table = name, path = %path))]
    pub async fn register_csv(&self, name: &str, path: &str) -> Result<()> {
        self.ctx
            .register_csv(name, path, CsvReadOptions::default())
            .await?;
        Ok(())
    }

    /// Run one SQL statement and collect all result batches.
    #[instrument(skip(self, query), fields(sql = %query))]
    pub async fn sql(&self, query: &str) -> Result<Vec<RecordBatch>> {
        Ok(self.ctx.sql(query).await?.collect().await?)
    }

    /// Names of user-registered tables, sorted.
    ///
    /// Read straight from the default catalog's `public` schema — no SQL
    /// round-trip, so no string-column canonicalization is needed here
    /// (table names from the catalog are already plain `String`s).
    #[instrument(skip(self))]
    pub async fn table_names(&self) -> Result<Vec<String>> {
        let catalog = self
            .ctx
            .catalog("datafusion")
            .context("default 'datafusion' catalog is missing")?;
        let mut names = catalog
            .schema("public")
            .map(|schema| schema.table_names())
            .unwrap_or_default();
        names.sort();
        Ok(names)
    }

    /// Expose the inner [`SessionContext`] for cases where the thin API is
    /// not enough (DataFrame API, custom configs, more formats).
    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

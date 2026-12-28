//! Engine seam: one `SessionContext` with format-selectable table registration.
//!
//! Parquet and Avro OCF both plug into `ListingTable` by swapping `FileFormat`
//! (`ParquetFormat` vs DF46's `AvroFormat`). Arrow IPC files plug in through the
//! custom [`IpcTableProvider`] on the same `TableProvider` seam.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;
use clap::ValueEnum;
use datafusion::datasource::file_format::avro::AvroFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::context::SessionContext;
use datafusion::prelude::SessionConfig;
use serde::{Deserialize, Serialize};
use tracing::info;

use crate::ipc::IpcTableProvider;

/// Physical storage format backing a registered table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum TableFormat {
    /// Columnar Parquet container (`.parquet`).
    Parquet,
    /// Row-oriented Avro object container file (`.avro`).
    Avro,
    /// Arrow IPC file format (`.arrow`).
    Ipc,
}

impl fmt::Display for TableFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Parquet => "parquet",
            Self::Avro => "avro",
            Self::Ipc => "ipc",
        };
        f.write_str(s)
    }
}

impl FromStr for TableFormat {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "parquet" => Ok(Self::Parquet),
            "avro" => Ok(Self::Avro),
            "ipc" | "arrow" => Ok(Self::Ipc),
            other => anyhow::bail!("unknown storage format '{other}' (expected parquet|avro|ipc)"),
        }
    }
}

/// Default target partition count (host parallelism, minimum 1).
pub fn default_target_partitions() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
}

/// Configuration for a SQL session and one registered table.
#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// Table name visible to SQL queries.
    pub table: String,
    /// Local directory containing the format's files.
    pub location: String,
    /// Storage format of `location`.
    pub format: TableFormat,
    /// DataFusion target partitions.
    pub target_partitions: usize,
}

impl EngineConfig {
    /// Create a config with host-default parallelism.
    pub fn new(table: impl Into<String>, location: impl Into<String>, format: TableFormat) -> Self {
        Self {
            table: table.into(),
            location: location.into(),
            format,
            target_partitions: default_target_partitions(),
        }
    }
}

/// Build a `SessionContext` with the configured target partitions.
pub fn build_context(target_partitions: usize) -> SessionContext {
    let session = SessionConfig::new().with_target_partitions(target_partitions.max(1));
    SessionContext::new_with_config(session)
}

/// Register a directory of Parquet, Avro OCF, or Arrow IPC files as a SQL table.
pub async fn register_table(
    ctx: &SessionContext,
    name: &str,
    location: &str,
    format: TableFormat,
) -> Result<()> {
    match format {
        TableFormat::Parquet | TableFormat::Avro => {
            let file_format: Arc<dyn FileFormat> = match format {
                TableFormat::Parquet => Arc::new(ParquetFormat::default()),
                TableFormat::Avro => Arc::new(AvroFormat),
                TableFormat::Ipc => unreachable!("handled above"),
            };
            let options = ListingOptions::new(file_format);
            let config = ListingTableConfig::new(ListingTableUrl::parse(location)?)
                .with_listing_options(options);
            let config = config
                .infer_schema(&ctx.state())
                .await
                .with_context(|| format!("inferring {format} schema for '{location}'"))?;
            let table = ListingTable::try_new(config)?;
            ctx.register_table(name, Arc::new(table))
                .with_context(|| format!("registering {format} table '{name}'"))?;
        }
        TableFormat::Ipc => {
            let table = IpcTableProvider::try_new(location)
                .with_context(|| format!("opening IPC table at '{location}'"))?;
            ctx.register_table(name, Arc::new(table))
                .with_context(|| format!("registering ipc table '{name}'"))?;
        }
    }
    info!(table = name, location = location, format = %format, "table registered");
    Ok(())
}

/// Run a SQL query and return (batches, wall time including planning).
pub async fn run_query(ctx: &SessionContext, sql: &str) -> Result<(Vec<RecordBatch>, Duration)> {
    let start = Instant::now();
    let df = ctx.sql(sql).await?;
    let batches = df.collect().await?;
    Ok((batches, start.elapsed()))
}

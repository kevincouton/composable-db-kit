//! Engine seam: one shared `SessionContext` (memory pool + target partitions) and
//! listing tables over local disk or S3-compatible storage, in **Parquet or
//! Avro** (`--table-format`, the same TableProvider seam — the datafusion `avro`
//! feature enables `AvroFormat` in `ListingOptions`).
//!
//! Kit knobs (docs/interfaces-and-connection-layers.md §5.3):
//!   * `target_partitions` — = physical cores for scans; raise for I/O-bound S3.
//!   * `GreedyMemoryPool` — kit docs advise capping the pool at ~half RAM so
//!     queries spill instead of OOM-killing the box; the *code* default is a
//!     conservative 1 GiB so the node never surprises a shared machine. Size it
//!     up with `--memory-pool-bytes` / `AVRO_OVER_HTTP_MEMORY_POOL_BYTES`.
//!   * Session strategy — ONE shared `SessionContext` for all requests;
//!     per-request contexts would lose cached planning state.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::file_format::avro::AvroFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::context::SessionContext;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionConfig;
use object_store::aws::AmazonS3Builder;
use object_store::ObjectStore;
use tracing::{info, instrument};
use url::Url;

/// Conservative memory-pool default (1 GiB). Production guidance: ~half RAM.
pub const DEFAULT_MEMORY_POOL_BYTES: usize = 1 << 30;

/// Physical file format backing the exposed table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TableFormat {
    /// Directory/prefix of `.parquet` files (default).
    #[default]
    Parquet,
    /// Directory/prefix of `.avro` object container files.
    Avro,
}

/// Connection + identity for the S3-compatible store (MinIO, AWS S3, Garage...).
/// Only consulted when `--location` is an `s3://` URL.
#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
}

impl StoreConfig {
    /// Build from standard AWS-style environment variables (works with MinIO too).
    pub fn from_env() -> Self {
        Self {
            endpoint: std::env::var("S3_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:9000".into()),
            bucket: std::env::var("S3_BUCKET").unwrap_or_else(|_| "lake".into()),
            region: std::env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
            access_key: std::env::var("AWS_ACCESS_KEY_ID").ok(),
            secret_key: std::env::var("AWS_SECRET_ACCESS_KEY").ok(),
        }
    }

    /// Build the object_store handle. Anything implementing the `ObjectStore`
    /// trait plugs in here — local disk, MinIO, S3, GCS...
    pub fn object_store(&self) -> Result<Arc<dyn ObjectStore>> {
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(&self.bucket)
            .with_region(&self.region)
            .with_endpoint(&self.endpoint)
            // MinIO and other on-prem S3-compatible stores are http by default.
            .with_allow_http(true);
        if let (Some(k), Some(s)) = (&self.access_key, &self.secret_key) {
            builder = builder.with_access_key_id(k).with_secret_access_key(s);
        }
        let store = builder
            .build()
            .context("building S3 object_store client (check S3_ENDPOINT / credentials)")?;
        Ok(Arc::new(store))
    }
}

/// Everything the shared `SessionContext` needs: the table to expose and the
/// execution-pool knobs from the kit docs.
#[derive(Clone, Debug)]
pub struct EngineConfig {
    pub table: String,
    /// Local directory or `s3://<bucket>/<prefix>`.
    pub location: String,
    pub format: TableFormat,
    pub target_partitions: usize,
    pub memory_pool_bytes: usize,
}

impl EngineConfig {
    pub fn new(table: impl Into<String>, location: impl Into<String>) -> Self {
        let target_partitions = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        Self {
            table: table.into(),
            location: location.into(),
            format: TableFormat::Parquet,
            target_partitions,
            memory_pool_bytes: DEFAULT_MEMORY_POOL_BYTES,
        }
    }
}

/// One shared context: `target_partitions` + `GreedyMemoryPool`, plus an
/// object_store registration when the location is `s3://`.
#[instrument(skip(cfg))]
pub async fn build_context(cfg: &EngineConfig) -> Result<SessionContext> {
    let session = SessionConfig::new().with_target_partitions(cfg.target_partitions);
    // Kit docs (§5.3): GreedyMemoryPool caps aggregate query memory so a query
    // aborts instead of OOM-killing the box. Lives on the RuntimeEnv.
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(cfg.memory_pool_bytes)))
        .build()?;
    let ctx = SessionContext::new_with_config_rt(session, Arc::new(runtime));

    if let Ok(url) = Url::parse(&cfg.location) {
        if url.scheme() == "s3" {
            let bucket = url.host_str().with_context(|| {
                format!(
                    "s3 location must be s3://<bucket>/<prefix>, got '{}'",
                    cfg.location
                )
            })?;
            let mut store_cfg = StoreConfig::from_env();
            store_cfg.bucket = bucket.to_string();
            let store = store_cfg.object_store()?;
            let base = Url::parse(&format!("s3://{bucket}/"))?;
            // DataFusion 46 returns the *previous* store for this URL (None on
            // first registration) — not a Result. Registration cannot fail.
            let previous = ctx.runtime_env().register_object_store(&base, store);
            if previous.is_some() {
                tracing::warn!(%base, "replaced an already-registered object_store");
            }
            info!(bucket, endpoint = %store_cfg.endpoint, "object_store registered");
        }
    }
    Ok(ctx)
}

/// Expose a file prefix (file, directory, or `s3://` prefix) as a SQL table,
/// in Parquet or Avro — the same `ListingTable` seam, only the `FileFormat`
/// in `ListingOptions` changes.
#[instrument(skip(ctx))]
pub async fn register_table(
    ctx: &SessionContext,
    name: &str,
    location: &str,
    format: TableFormat,
) -> Result<()> {
    let file_format: Arc<dyn FileFormat> = match format {
        TableFormat::Parquet => Arc::new(ParquetFormat::default()),
        TableFormat::Avro => Arc::new(AvroFormat),
    };
    let table_path = ListingTableConfig::new(ListingTableUrl::parse(location)?)
        .with_listing_options(ListingOptions::new(file_format));
    let config = table_path
        .infer_schema(&ctx.state())
        .await
        .with_context(|| format!("inferring schema for '{location}'"))?;
    let table = ListingTable::try_new(config)?;
    ctx.register_table(name, Arc::new(table))
        .with_context(|| format!("registering {format:?} table '{name}' at '{location}'"))?;
    info!(
        table = name,
        location = location,
        format = ?format,
        "table registered"
    );
    Ok(())
}

/// Back-compat helper: register a Parquet prefix as a SQL table.
pub async fn register_parquet(ctx: &SessionContext, name: &str, location: &str) -> Result<()> {
    register_table(ctx, name, location, TableFormat::Parquet).await
}

/// Run a SQL statement and return (batches, wall time). Timing includes planning.
#[instrument(skip(ctx), fields(sql = %sql))]
pub async fn run_query(ctx: &SessionContext, sql: &str) -> Result<(Vec<RecordBatch>, Duration)> {
    let start = Instant::now();
    let df = ctx.sql(sql).await?;
    let batches = df.collect().await?;
    let elapsed = start.elapsed();
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    info!(rows, ?elapsed, "query complete");
    Ok((batches, elapsed))
}

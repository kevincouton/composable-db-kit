//! Engine seam: SessionContext + registered `object_store` + Parquet listing tables.
//!
//! Identical seam chain to lakehouse-sql-node — this endpoint adds a wire protocol,
//! it does not change how queries are planned or where bytes live.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::context::SessionContext;
use object_store::aws::AmazonS3Builder;
use object_store::ObjectStore;
use tracing::{info, instrument};
use url::Url;

/// Connection + identity for the S3-compatible store (MinIO, AWS S3, Garage...).
/// Only consulted when a table location is an `s3://` URL.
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

    /// Build the object_store handle. Seam: anything implementing the
    /// `ObjectStore` trait plugs in here — local disk, MinIO, S3, GCS...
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

    pub fn base_url(&self) -> Result<Url> {
        Ok(Url::parse(&format!("s3://{}/", self.bucket))?)
    }
}

/// Seam 2+4: a fresh SessionContext. When any table location is an `s3://` URL,
/// the S3-compatible store (from env) is registered under `s3://<bucket>/`.
///
/// DataFusion 46's `register_object_store` returns the *previous* store for the
/// URL (None on first registration) — not a Result. Registration cannot fail.
#[instrument(skip(locations))]
pub async fn build_context(locations: &[String]) -> Result<SessionContext> {
    let ctx = SessionContext::new();
    if locations.iter().any(|l| l.starts_with("s3://")) {
        let cfg = StoreConfig::from_env();
        let store = cfg.object_store()?;
        let url = cfg.base_url()?;
        let previous = ctx.runtime_env().register_object_store(&url, store);
        if previous.is_some() {
            tracing::warn!(%url, "replaced an already-registered object_store");
        }
        info!(bucket = %cfg.bucket, endpoint = %cfg.endpoint, "object_store registered");
    }
    Ok(ctx)
}

/// Seam 3: expose a Parquet prefix (file, local directory, or `s3://` prefix)
/// as a SQL table.
#[instrument(skip(ctx))]
pub async fn register_parquet(ctx: &SessionContext, name: &str, location: &str) -> Result<()> {
    let table_path = ListingTableConfig::new(ListingTableUrl::parse(location)?)
        .with_listing_options(ListingOptions::new(Arc::new(ParquetFormat::default())));
    let config = table_path
        .infer_schema(&ctx.state())
        .await
        .with_context(|| format!("inferring schema for '{location}'"))?;
    let table = ListingTable::try_new(config)?;
    ctx.register_table(name, Arc::new(table))
        .with_context(|| format!("registering parquet table '{name}' at '{location}'"))?;
    info!(
        table = name,
        location = location,
        "parquet table registered"
    );
    Ok(())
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

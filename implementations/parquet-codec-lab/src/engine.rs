//! Engine seam: `SessionContext` + Parquet listing tables, plus canonical result rows.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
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

/// Connection and identity settings for an S3-compatible store.
#[derive(Clone, Debug)]
pub struct StoreConfig {
    /// S3 endpoint URL, such as `http://127.0.0.1:9000` for MinIO.
    pub endpoint: String,
    /// Bucket name.
    pub bucket: String,
    /// Region name reported to the S3 client.
    pub region: String,
    /// Optional access key ID; falls back to SDK environment when omitted.
    pub access_key: Option<String>,
    /// Optional secret access key.
    pub secret_key: Option<String>,
}

impl StoreConfig {
    /// Build settings from standard `S3_*` and `AWS_*` environment variables.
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

    /// Build an `object_store` client for this S3-compatible endpoint.
    pub fn object_store(&self) -> Result<Arc<dyn ObjectStore>> {
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(&self.bucket)
            .with_region(&self.region)
            .with_endpoint(&self.endpoint)
            .with_allow_http(true);
        if let (Some(k), Some(s)) = (&self.access_key, &self.secret_key) {
            builder = builder.with_access_key_id(k).with_secret_access_key(s);
        }
        let store = builder.build().context("building S3 object_store client")?;
        Ok(Arc::new(store))
    }

    /// Build the `s3://<bucket>/` root URL used for object-store registration.
    pub fn base_url(&self) -> Result<Url> {
        Ok(Url::parse(&format!("s3://{}/", self.bucket))?)
    }
}

/// Build a fresh `SessionContext` with the configured S3 object store registered.
#[instrument(skip(cfg))]
pub async fn build_context(cfg: &StoreConfig) -> Result<SessionContext> {
    let ctx = SessionContext::new();
    let store = cfg.object_store()?;
    let url = cfg.base_url()?;
    // DataFusion 46 returns the previous store (Option), not a Result.
    let previous = ctx.runtime_env().register_object_store(&url, store);
    if previous.is_some() {
        tracing::warn!(%url, "replaced an already-registered object_store");
    }
    info!(bucket = %cfg.bucket, endpoint = %cfg.endpoint, "object_store registered");
    Ok(ctx)
}

/// Register a local or object-store Parquet path/directory as a SQL table.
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

/// Run a SQL statement and return the collected batches plus planning+execution wall time.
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

/// Convert batches to sorted, string-canonicalized rows for order-independent exact equality.
///
/// `cast` to `Utf8` canonicalizes DataFusion's `Utf8View` strings and dictionary-encoded
/// GROUP BY keys to plain `StringArray` values (QUALITY.md rule 2).
pub fn canonical_rows(batches: &[RecordBatch]) -> Result<Vec<Vec<String>>> {
    let mut rows = Vec::new();
    for batch in batches {
        let mut string_cols = Vec::with_capacity(batch.num_columns());
        for col in batch.columns() {
            string_cols.push(cast(col, &DataType::Utf8)?);
        }
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(string_cols.len());
            for col in &string_cols {
                let arr = col
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("casting column to StringArray failed")?;
                if arr.is_null(row) {
                    values.push(String::from("<NULL>"));
                } else {
                    values.push(arr.value(row).to_owned());
                }
            }
            rows.push(values);
        }
    }
    rows.sort();
    Ok(rows)
}

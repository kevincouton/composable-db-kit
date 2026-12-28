//! Per-source TableProviders: the heterogeneity proof of the archetype.
//!
//! Two source kinds, no external services required:
//!
//! 1. **Parquet files** via DataFusion's built-in `ListingTable` (local dir,
//!    file, or `s3://` prefix if an object store is registered).
//! 2. **`JsonApiTableProvider`**: a hand-rolled `TableProvider` whose `scan()`
//!    materializes rows from an [`ApiClient`] — a stand-in for an HTTP-JSON
//!    source. A production client would wrap reqwest; the trait keeps tests
//!    network-free (a fake serves a baked payload).

use std::any::Any;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::error::Result as DfResult;
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::ExecutionPlan;
use tracing::info;

/// Stand-in for an HTTP-JSON source. `fetch` returns the parsed JSON payload
/// the "API" would have returned — an array of flat objects. Implementations
/// must be cheap and reliable; tests use a fake, production would wrap reqwest
/// behind exactly this trait.
#[async_trait]
pub trait ApiClient: Send + Sync {
    async fn fetch(&self) -> Result<serde_json::Value>;
}

/// `ApiClient` backed by a JSON file on disk — the demo/CLI way to stand up an
/// "API source" without any network. Shape of a real client, zero plumbing.
pub struct JsonFileApiClient {
    path: std::path::PathBuf,
}

impl JsonFileApiClient {
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

#[async_trait]
impl ApiClient for JsonFileApiClient {
    async fn fetch(&self) -> Result<serde_json::Value> {
        let text = tokio::fs::read_to_string(&self.path)
            .await
            .with_context(|| format!("reading API payload {}", self.path.display()))?;
        Ok(serde_json::from_str(&text)
            .with_context(|| format!("parsing API payload {}", self.path.display()))?)
    }
}

/// A `TableProvider` over an [`ApiClient`]. The schema is declared upfront
/// (like a schema registry contract with the API); `scan()` fetches the
/// payload and converts it to RecordBatches in memory.
///
/// Pushdown honesty: `supports_filters_pushdown` keeps the default (no
/// pushdown) — DataFusion applies filters above the scan. A real remote source
/// would implement exact pushdown of equality/range predicates here; the trait
/// seam is the point, not the optimization.
pub struct JsonApiTableProvider {
    schema: SchemaRef,
    client: Arc<dyn ApiClient>,
    /// Identifies the "endpoint" in logs; the provider itself holds no URL.
    endpoint: String,
}

impl std::fmt::Debug for JsonApiTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonApiTableProvider")
            .field("schema", &self.schema)
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

impl JsonApiTableProvider {
    pub fn new(schema: Schema, client: Arc<dyn ApiClient>, endpoint: impl Into<String>) -> Self {
        Self {
            schema: Arc::new(schema),
            client,
            endpoint: endpoint.into(),
        }
    }
}

fn json_rows(
    value: &serde_json::Value,
) -> Result<Vec<&serde_json::Map<String, serde_json::Value>>> {
    value
        .as_array()
        .with_context(|| "API payload must be a JSON array of objects")?
        .iter()
        .map(|row| {
            row.as_object()
                .with_context(|| "API payload rows must be JSON objects")
        })
        .collect()
}

fn json_cell_to_string(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

/// Convert the payload into one RecordBatch against `schema`. Columns not
/// present in a row are NULL; unknown payload fields are ignored — the schema
/// is the contract.
fn batch_from_json(
    schema: &Schema,
    rows: &[&serde_json::Map<String, serde_json::Value>],
) -> Result<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name();
        match field.data_type() {
            DataType::Int64 => {
                let values: Vec<Option<i64>> = rows
                    .iter()
                    .map(|row| row.get(name).and_then(|c| c.as_i64()))
                    .collect();
                columns.push(Arc::new(Int64Array::from(values)));
            }
            DataType::Float64 => {
                let values: Vec<Option<f64>> = rows
                    .iter()
                    .map(|row| row.get(name).and_then(|c| c.as_f64()))
                    .collect();
                columns.push(Arc::new(Float64Array::from(values)));
            }
            DataType::Utf8 => {
                let values: Vec<Option<String>> = rows
                    .iter()
                    .map(|row| row.get(name).and_then(json_cell_to_string))
                    .collect();
                columns.push(Arc::new(StringArray::from(values)));
            }
            other => anyhow::bail!(
                "JsonApiTableProvider: unsupported schema column type {other} for column '{name}' \
                 (supported: Int64, Float64, Utf8)"
            ),
        }
    }
    Ok(RecordBatch::try_new(Arc::new(schema.clone()), columns)?)
}

#[async_trait]
impl TableProvider for JsonApiTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let payload = self.client.fetch().await.map_err(|e| {
            datafusion::error::DataFusionError::Execution(format!(
                "API source '{}' fetch failed: {e:#}",
                self.endpoint
            ))
        })?;
        let rows = json_rows(&payload).map_err(|e| {
            datafusion::error::DataFusionError::Execution(format!(
                "API source '{}' returned malformed payload: {e:#}",
                self.endpoint
            ))
        })?;
        let batch = batch_from_json(&self.schema, &rows).map_err(|e| {
            datafusion::error::DataFusionError::Execution(format!(
                "API source '{}' payload conversion failed: {e:#}",
                self.endpoint
            ))
        })?;
        info!(
            endpoint = %self.endpoint,
            rows = batch.num_rows(),
            "API source materialized"
        );
        // One partition: API results are produced monolithically. DF46's facade
        // does not re-export MemoryExec; MemTable is the public in-memory plan
        // source (its TableProvider::scan hands back the MemoryExec).
        let table = MemTable::try_new(self.schema.clone(), vec![vec![batch]])?;
        table.scan(_state, projection, &[], _limit).await
    }
}

/// Register a Parquet source (local dir/file or `s3://` prefix) as a SQL table.
pub async fn register_parquet(ctx: &SessionContext, name: &str, location: &str) -> Result<()> {
    let config = ListingTableConfig::new(ListingTableUrl::parse(location)?)
        .with_listing_options(ListingOptions::new(Arc::new(ParquetFormat::default())));
    let config = config
        .infer_schema(&ctx.state())
        .await
        .with_context(|| format!("inferring schema for '{location}'"))?;
    let table = ListingTable::try_new(config)?;
    ctx.register_table(name, Arc::new(table))
        .with_context(|| format!("registering parquet table '{name}'"))?;
    info!(table = name, %location, "parquet source registered");
    Ok(())
}

/// Register an API source: schema is declared by the caller (the API contract).
pub fn register_api_source(
    ctx: &SessionContext,
    name: &str,
    schema: Schema,
    client: Arc<dyn ApiClient>,
    endpoint: impl Into<String>,
) -> Result<()> {
    ctx.register_table(
        name,
        Arc::new(JsonApiTableProvider::new(schema, client, endpoint)),
    )
    .with_context(|| format!("registering API table '{name}'"))?;
    info!(table = name, "API source registered");
    Ok(())
}

/// Convenience schema used by the demo/tests for the tenants "API".
pub fn tenants_api_schema() -> Schema {
    Schema::new(vec![
        Field::new("tenant_id", DataType::Utf8, false),
        Field::new("tenant_name", DataType::Utf8, false),
        Field::new("plan", DataType::Utf8, false),
    ])
}

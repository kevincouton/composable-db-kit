//! ai-vector-db: a minimal vector-search database on the DataFusion 46 stack.
//!
//! Store embedding vectors with an opaque payload, get top-k nearest
//! neighbors back — either through the Rust API ([`VectorEngine::search`])
//! or through SQL ([`VectorEngine::sql`]):
//!
//! ```sql
//! SELECT id, distance(vec, [0.1, 0.2, 0.3]) AS d
//! FROM items
//! ORDER BY d
//! LIMIT 10;
//! ```
//!
//! Architecture, one seam per module:
//!
//! - [`store`]: the storage seam — today [`store::InMemoryStore`] (arrow
//!   `FixedSizeList<Float32>` columns, optional IPC persistence). The
//!   `lance`-backed swap lives behind the same [`store::VectorStore`] trait.
//! - [`udf`]: the SQL face — `l2_distance(vec, [..])` (alias `distance`)
//!   implemented as a DataFusion 46 scalar UDF.
//! - [`VectorEngine`] (this file): ties store + UDF + `SessionContext`
//!   together; the table is exposed as a DataFusion `MemTable` snapshot.
//!
//! Deliberately absent (see README): no approximate index (brute force
//! only), no ANN, no vectorized SIMD distance kernels, no wire protocol.

use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::ScalarUDF;
use datafusion::prelude::SessionContext;

pub mod observability;
pub mod store;
pub mod udf;

use store::{make_batch, InMemoryStore, Neighbor, VectorStore};

/// Default table name exposed to SQL.
pub const DEFAULT_TABLE: &str = "items";

/// The vector database engine: one store, one DataFusion context.
///
/// `S` is the storage seam — construct with [`VectorEngine::in_memory`] or
/// bring your own [`VectorStore`] implementation via [`VectorEngine::new`].
pub struct VectorEngine<S: VectorStore = InMemoryStore> {
    store: Arc<S>,
    ctx: SessionContext,
    table: String,
}

impl VectorEngine<InMemoryStore> {
    /// Create an empty in-memory engine for `dim`-dimensional vectors.
    pub fn in_memory(dim: usize) -> Result<Self> {
        Self::new(Arc::new(InMemoryStore::new(dim)), DEFAULT_TABLE)
    }
}

impl<S: VectorStore> VectorEngine<S> {
    /// Build an engine around an existing store, register the distance UDF
    /// (plus its `distance` alias) and expose the current snapshot as `table`.
    pub fn new(store: Arc<S>, table: &str) -> Result<Self> {
        let ctx = SessionContext::new();
        let distance = ScalarUDF::from(udf::L2DistanceUdf::new()).with_aliases(["distance"]);
        ctx.register_udf(distance);
        let engine = Self {
            store,
            ctx,
            table: table.to_string(),
        };
        engine.refresh_table()?;
        Ok(engine)
    }

    /// The storage seam underneath this engine.
    pub fn store(&self) -> &Arc<S> {
        &self.store
    }

    /// The DataFusion context (escape hatch: DataFrame API, extra tables).
    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }

    /// Name of the SQL table backing this engine.
    pub fn table_name(&self) -> &str {
        &self.table
    }

    /// Insert vectors; re-publishes the SQL table snapshot afterwards.
    #[tracing::instrument(skip_all, fields(rows = ids.len(), table = %self.table))]
    pub async fn insert(
        &self,
        ids: &[&str],
        vectors: &[Vec<f32>],
        payloads: &[Option<String>],
    ) -> Result<usize> {
        let batch = make_batch(&self.store.schema(), ids, vectors, payloads)?;
        let rows = batch.num_rows();
        self.store.insert(batch)?;
        self.refresh_table()?;
        tracing::info!(%rows, table = %self.table, "inserted vectors");
        Ok(rows)
    }

    /// Brute-force top-k nearest neighbors of `query` (squared L2, ascending).
    #[tracing::instrument(skip_all, fields(k, dim = query.len()))]
    pub fn search(&self, query: &[f32], k: usize) -> Result<Vec<Neighbor>> {
        let start = std::time::Instant::now();
        let hits = self.store.top_k(query, k)?;
        tracing::info!(
            k,
            returned = hits.len(),
            elapsed_ms = start.elapsed().as_millis() as u64,
            "top-k search"
        );
        Ok(hits)
    }

    /// Run a SQL query against the engine (table name from
    /// [`Self::table_name`]; distance function `l2_distance` / `distance`).
    #[tracing::instrument(skip_all, fields(%query))]
    pub async fn sql(&self, query: &str) -> Result<Vec<RecordBatch>> {
        Ok(self.ctx.sql(query).await?.collect().await?)
    }

    /// Publish the store snapshot to DataFusion as a `MemTable`.
    fn refresh_table(&self) -> Result<()> {
        let batch = if self.store.is_empty() {
            RecordBatch::new_empty(self.store.schema())
        } else {
            self.store.snapshot()?
        };
        let table = MemTable::try_new(self.store.schema(), vec![vec![batch]])?;
        // DF46's `register_table` errors when the name already exists
        // ("The table items already exists") — drop the previous snapshot first.
        let _ = self.ctx.deregister_table(&self.table)?;
        self.ctx
            .register_table(&self.table, Arc::new(table))
            .map(|_| ())
            .map_err(anyhow::Error::msg)
    }
}

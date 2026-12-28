//! The hybrid table: one `TableProvider` over a hot in-memory buffer and a
//! cold Parquet directory (DolphinDB-style flush loop, DataFusion edition).
//!
//! Query path (the archetype's core seam):
//!
//! ```text
//! SQL -> DataFusion planner -> HybridTableProvider::scan(projection, filters, limit)
//!      -> hot:  MemTable (rebuilt from current batches)  [+ FilterExec per pushed filter]
//!      -> cold: ListingTable over data-dir/*.parquet     [projection/filters/limit pushed]
//!      -> UnionExec(hot, cold)                           -> one RecordBatch stream
//! ```
//!
//! Correctness note: `datafusion::datasource::MemTable::scan` ignores its
//! `filters` argument, so this provider claims `Exact` filter pushdown and
//! applies pushed filters itself — `FilterExec` on the hot child, direct
//! pushdown on the cold `ListingTable` child. Claiming pushdown without the
//! `FilterExec` wrap would silently return unfiltered hot rows.

use std::any::Any;
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DFSchema;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::context::SessionContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use tokio::sync::RwLock;
use tracing::{debug, instrument};

/// In-memory write buffer: the "hot" tier.
///
/// Simplest robust shape per the archetype notes — `Vec<RecordBatch>` + schema
/// behind a `tokio::sync::RwLock`. A fresh `MemTable` is built from the current
/// batches on every scan; at this scale (micro-batches) the clone is cheap and
/// correctness is trivial. Batches are immutable once appended.
#[derive(Debug)]
pub struct HotBuffer {
    schema: SchemaRef,
    inner: RwLock<Vec<RecordBatch>>,
}

impl HotBuffer {
    pub fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            inner: RwLock::new(Vec::new()),
        }
    }

    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Append one batch. The batch schema must match the buffer schema.
    pub async fn append(&self, batch: RecordBatch) -> Result<()> {
        anyhow::ensure!(
            batch.schema() == self.schema,
            "batch schema does not match hot buffer schema"
        );
        self.inner.write().await.push(batch);
        Ok(())
    }

    /// Current row count (cheap scan of batch lengths).
    pub async fn row_count(&self) -> usize {
        self.inner
            .read()
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    /// Snapshot of the buffered batches.
    pub async fn batches(&self) -> Vec<RecordBatch> {
        self.inner.read().await.clone()
    }

    /// Drain the buffer (flush path). Returns the taken batches.
    pub async fn take(&self) -> Vec<RecordBatch> {
        std::mem::take(&mut *self.inner.write().await)
    }
}

/// `TableProvider` unifying the hot buffer and the cold Parquet directory.
#[derive(Debug)]
pub struct HybridTableProvider {
    schema: SchemaRef,
    hot: Arc<HotBuffer>,
    cold_dir: PathBuf,
}

impl HybridTableProvider {
    pub fn new(schema: SchemaRef, hot: Arc<HotBuffer>, cold_dir: PathBuf) -> Self {
        Self {
            schema,
            hot,
            cold_dir,
        }
    }

    /// True when the cold directory currently holds at least one Parquet file.
    /// `ListingTable::infer_schema` hard-errors on an empty directory, so the
    /// cold child is omitted from the union until the first flush.
    fn cold_has_files(&self) -> bool {
        std::fs::read_dir(&self.cold_dir)
            .map(|mut rd| {
                rd.by_ref().any(|e| {
                    e.ok()
                        .is_some_and(|e| e.path().extension().is_some_and(|x| x == "parquet"))
                })
            })
            .unwrap_or(false)
    }

    /// Build a fresh cold-side scan. The `ListingTable` is re-created per scan
    /// so newly flushed files are visible. `scan_proj` must already contain
    /// every column referenced by `filters` (see `scan`): a Parquet scan given
    /// a projection that excludes predicate columns silently drops the
    /// residual predicate in DataFusion 46 (row-group pruning still uses it,
    /// which is why this is easy to miss). So the pushed filters are passed
    /// down for pruning AND re-applied with a `FilterExec` wrap — exact twice,
    /// wrong zero times.
    async fn cold_scan(
        &self,
        state: &dyn Session,
        scan_proj: &[usize],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let dir = self
            .cold_dir
            .to_str()
            .with_context(|| format!("cold dir is not valid UTF-8: {:?}", self.cold_dir))?;
        let config = ListingTableConfig::new(ListingTableUrl::parse(dir)?)
            .with_listing_options(ListingOptions::new(Arc::new(ParquetFormat::default())));
        let config = config
            .infer_schema(state)
            .await
            .with_context(|| format!("inferring cold schema from '{dir}'"))?;
        let table = ListingTable::try_new(config)?;
        let mut plan = table
            .scan(state, Some(&scan_proj.to_vec()), filters, limit)
            .await?;
        if !filters.is_empty() {
            plan = apply_filters(plan, state, &self.schema, scan_proj, filters)?;
        }
        Ok(plan)
    }

    /// Build the hot-side scan: a `MemTable` snapshot over the current batches,
    /// with pushed filters applied via `FilterExec` (MemTable ignores filters).
    /// `scan_proj` must already contain every column referenced by `filters`.
    async fn hot_scan(
        &self,
        state: &dyn Session,
        scan_proj: &[usize],
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let batches = self.hot.batches().await;
        let mem = MemTable::try_new(Arc::clone(&self.schema), vec![batches])?;
        let mut plan = mem
            .scan(state, Some(&scan_proj.to_vec()), &[], limit)
            .await?;
        if !filters.is_empty() {
            plan = apply_filters(plan, state, &self.schema, scan_proj, filters)?;
        }
        Ok(plan)
    }

    /// Merge the requested projection with the columns referenced by pushed
    /// filters, returning (effective projection, optional trim-back projection).
    /// DataFusion may legally ask for a projection that excludes filter-only
    /// columns (e.g. `SELECT COUNT(*) WHERE category = 'x'` -> projection `[]`),
    /// but both children need those columns materialized to evaluate the
    /// predicate — and the scan's output must still be exactly `projection`.
    fn merge_projection(
        &self,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
    ) -> Result<(Vec<usize>, Option<Vec<usize>>)> {
        let full: Vec<usize> = (0..self.schema.fields().len()).collect();
        match projection {
            None => Ok((full, None)),
            Some(p) => {
                let mut needed = p.clone();
                for filter in filters {
                    for col in filter.column_refs() {
                        let idx = self.schema.index_of(col.name()).with_context(|| {
                            format!("filter references unknown column '{}'", col.name())
                        })?;
                        if !needed.contains(&idx) {
                            needed.push(idx);
                        }
                    }
                }
                let trim = (needed != *p).then(|| p.clone());
                Ok((needed, trim))
            }
        }
    }

    /// Trim the union output back down to the originally requested projection.
    /// Column resolution is by name (field names are unique in this schema).
    fn trim_plan(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        trim: &[usize],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_schema = plan.schema();
        let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = trim
            .iter()
            .map(|&i| {
                let field = self.schema.field(i);
                let col = PhysicalColumn::new_with_schema(field.name(), &input_schema)?;
                Ok::<_, anyhow::Error>((
                    Arc::new(col) as Arc<dyn PhysicalExpr>,
                    field.name().clone(),
                ))
            })
            .collect::<Result<_>>()?;
        Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
    }
}

/// Wrap `plan` with one `FilterExec` per pushed predicate. `scan_proj` is the
/// child's output projection and must contain every column the predicates
/// reference; predicate physical exprs are compiled against that projected
/// schema.
fn apply_filters(
    mut plan: Arc<dyn ExecutionPlan>,
    state: &dyn Session,
    schema: &SchemaRef,
    scan_proj: &[usize],
    filters: &[Expr],
) -> Result<Arc<dyn ExecutionPlan>> {
    let scan_schema = Arc::new(schema.project(scan_proj)?);
    let df_schema = DFSchema::try_from(scan_schema.as_ref().clone())?;
    for filter in filters {
        let predicate = state.create_physical_expr(filter.clone(), &df_schema)?;
        plan = Arc::new(FilterExec::try_new(predicate, plan)?);
    }
    Ok(plan)
}

#[async_trait]
impl TableProvider for HybridTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// Filters are applied exactly (FilterExec on hot, pushdown on cold), so
    /// claim Exact pushdown and take responsibility for the predicates here.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    #[instrument(skip(self, state), fields(projection = ?projection, filters = filters.len(), limit))]
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        // Both children must materialize filter-referenced columns, but the
        // plan's output must still be exactly `projection`.
        let (eff_proj, trim) = self
            .merge_projection(projection, filters)
            .map_err(|e| DataFusionError::Plan(format!("projection merge failed: {e:#}")))?;

        let hot = self
            .hot_scan(state, &eff_proj, filters, limit)
            .await
            .map_err(|e| DataFusionError::Execution(format!("hot scan failed: {e:#}")))?;

        // DataFusion 46: `UnionExec::new(Vec<Arc<dyn ExecutionPlan>>)` — infallible —
        // but its invariants require >= 2 inputs, so a cold-empty table serves
        // the hot plan directly instead of a 1-child union.
        let mut plan = if self.cold_has_files() {
            let cold = self
                .cold_scan(state, &eff_proj, filters, limit)
                .await
                .map_err(|e| DataFusionError::Execution(format!("cold scan failed: {e:#}")))?;
            Arc::new(UnionExec::new(vec![hot, cold])) as Arc<dyn ExecutionPlan>
        } else {
            debug!(cold_dir = %self.cold_dir.display(), "cold tier empty: hot-only scan");
            hot
        };

        if let Some(trim) = trim {
            plan = self.trim_plan(plan, &trim).map_err(|e| {
                DataFusionError::Execution(format!("projection trim failed: {e:#}"))
            })?;
        }
        Ok(plan)
    }
}

/// Register a `HybridTableProvider` under `name` on `ctx`.
pub async fn register_hybrid(
    ctx: &SessionContext,
    name: &str,
    schema: SchemaRef,
    hot: Arc<HotBuffer>,
    cold_dir: &Path,
) -> Result<Arc<HybridTableProvider>> {
    let provider = Arc::new(HybridTableProvider::new(
        schema,
        hot,
        cold_dir.to_path_buf(),
    ));
    ctx.register_table(name, provider.clone() as Arc<dyn TableProvider>)
        .with_context(|| format!("registering hybrid table '{name}'"))?;
    Ok(provider)
}

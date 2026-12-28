//! Minimal Arrow IPC file-format [`TableProvider`] for DataFusion 46.
//!
//! DataFusion 46 has no built-in `IpcFormat` listing format. This provider scans a
//! directory of `.arrow` IPC files and delegates projection pushdown to
//! `arrow::ipc::reader::FileReader::try_new(reader, projection)`, so projected
//! columnar scans only read the selected column buffers from disk (OS page cache
//! warm after the first warmup run). Each execution re-opens and re-reads the
//! files: nothing is cached in process memory between queries.

use std::any::Any;
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::FileReader;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::error::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::memory::MemoryStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};

/// Table provider over a directory of Arrow IPC `.arrow` files.
#[derive(Debug)]
pub struct IpcTableProvider {
    files: Vec<PathBuf>,
    schema: SchemaRef,
}

impl IpcTableProvider {
    /// Build a provider by discovering sorted `*.arrow` files in `dir` and reading
    /// the schema footer of the first file.
    pub fn try_new(dir: impl AsRef<Path>) -> anyhow::Result<Self> {
        let dir = dir.as_ref();
        let mut files = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.is_file() && path.extension().is_some_and(|e| e == "arrow") {
                files.push(path);
            }
        }
        files.sort();
        let first = files
            .first()
            .ok_or_else(|| anyhow::anyhow!("no .arrow files found in {}", dir.display()))?;
        let reader = File::open(first)?;
        let file_reader = FileReader::try_new(reader, None)?;
        let schema = file_reader.schema();
        Ok(Self { files, schema })
    }
}

#[async_trait]
impl TableProvider for IpcTableProvider {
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
        let projected_schema = match projection {
            Some(cols) => Arc::new(self.schema.project(cols)?),
            None => self.schema.clone(),
        };
        let properties = PlanProperties::new(
            EquivalenceProperties::new(projected_schema.clone()),
            Partitioning::UnknownPartitioning(self.files.len().max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Arc::new(IpcScanExec {
            files: self.files.clone(),
            schema: projected_schema,
            projection: projection.cloned(),
            properties,
        }))
    }
}

#[derive(Debug)]
struct IpcScanExec {
    files: Vec<PathBuf>,
    schema: SchemaRef,
    projection: Option<Vec<usize>>,
    properties: PlanProperties,
}

impl DisplayAs for IpcScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "IpcScanExec(files={}, projection={:?})",
            self.files.len(),
            self.projection
        )
    }
}

impl ExecutionPlan for IpcScanExec {
    fn name(&self) -> &str {
        "IpcScanExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(datafusion::error::DataFusionError::Internal(
                "IpcScanExec is a leaf plan and takes no children".into(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let partition_count = self.properties.output_partitioning().partition_count();
        let mut batches = Vec::new();
        for (idx, path) in self.files.iter().enumerate() {
            if idx % partition_count != partition {
                continue;
            }
            let file = File::open(path)?;
            let reader = FileReader::try_new(file, self.projection.clone())?;
            for batch in reader {
                batches.push(batch?);
            }
        }
        Ok(Box::pin(MemoryStream::try_new(
            batches,
            self.schema.clone(),
            None,
        )?))
    }
}

//! Storage seam: one `VectorStore` trait, one shipped implementation.
//!
//! Shipped: [`InMemoryStore`] — vectors live in arrow `FixedSizeList<Float32>`
//! columns in process memory, optionally persisted as an arrow IPC file so the
//! CLI can reload them. Swap path (see README): a `lance`-backed store behind
//! the same trait once a lance release ships against arrow 54 / datafusion 46.
//!
//! The store knows nothing about SQL or UDFs — it answers two questions:
//! "here is a batch of vectors" and "give me the k nearest to this query".

use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};
use arrow::array::{Array, ArrayRef, FixedSizeListArray, Float32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::FileWriter;

/// Name of the id column.
pub const ID_COLUMN: &str = "id";
/// Name of the vector column.
pub const VEC_COLUMN: &str = "vec";
/// Name of the payload column.
pub const PAYLOAD_COLUMN: &str = "payload";

/// Build the store schema for a fixed embedding dimension.
pub fn vector_schema(dim: usize) -> SchemaRef {
    let vec_field = Field::new_list_field(DataType::Float32, false);
    Arc::new(Schema::new(vec![
        Field::new(ID_COLUMN, DataType::Utf8, false),
        Field::new(
            VEC_COLUMN,
            DataType::FixedSizeList(Arc::new(vec_field), dim as i32),
            false,
        ),
        Field::new(PAYLOAD_COLUMN, DataType::Utf8, true),
    ]))
}

/// One nearest-neighbor hit, returned by [`VectorStore::top_k`].
#[derive(Debug, Clone, PartialEq)]
pub struct Neighbor {
    /// Stable caller-supplied identifier of the stored vector.
    pub id: String,
    /// Squared L2 distance from the query to this vector.
    pub distance: f32,
    /// Opaque payload carried alongside the vector (JSON by convention).
    pub payload: Option<String>,
}

/// The storage seam. Implementations own layout and retrieval; the engine
/// (lib.rs) and the UDF (udf.rs) only speak this trait + arrow batches.
pub trait VectorStore: Send + Sync {
    /// Schema of batches this store accepts and returns.
    fn schema(&self) -> SchemaRef;
    /// Number of stored vectors.
    fn len(&self) -> usize;
    /// Whether the store is empty.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Insert a batch matching [`Self::schema`].
    fn insert(&self, batch: RecordBatch) -> Result<()>;
    /// Current snapshot as a single batch (concatenated across appends).
    fn snapshot(&self) -> Result<RecordBatch>;
    /// Brute-force top-k by squared L2 distance, ascending.
    fn top_k(&self, query: &[f32], k: usize) -> Result<Vec<Neighbor>>;
}

/// In-process arrow store: appended `RecordBatch`es behind a `Mutex`,
/// optionally persisted to disk as arrow IPC via [`Self::save_ipc`] /
/// [`Self::load_ipc`].
pub struct InMemoryStore {
    schema: SchemaRef,
    batches: Mutex<Vec<RecordBatch>>,
}

impl InMemoryStore {
    /// Create an empty store for vectors of `dim` dimensions.
    pub fn new(dim: usize) -> Self {
        Self {
            schema: vector_schema(dim),
            batches: Mutex::new(Vec::new()),
        }
    }

    /// Embedding dimension of this store.
    pub fn dim(&self) -> usize {
        match self.schema.field_with_name(VEC_COLUMN).unwrap().data_type() {
            DataType::FixedSizeList(_, dim) => *dim as usize,
            _ => unreachable!("vector column is always FixedSizeList"),
        }
    }

    /// Validate that a batch matches this store's schema exactly.
    fn validate(&self, batch: &RecordBatch) -> Result<()> {
        if batch.schema() != self.schema {
            bail!(
                "batch schema does not match store schema (dim {} expected)",
                self.dim()
            );
        }
        if batch.num_rows() == 0 {
            bail!("refusing to insert an empty batch");
        }
        Ok(())
    }

    /// Persist all vectors as an arrow IPC file (one RecordBatch stream).
    pub fn save_ipc(&self, path: &Path) -> Result<()> {
        let batch = self.snapshot()?;
        let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
        let mut writer = FileWriter::try_new(file, &self.schema)?;
        writer.write(&batch)?;
        writer.finish()?;
        Ok(())
    }

    /// Load vectors previously written by [`Self::save_ipc`].
    pub fn load_ipc(path: &Path) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
        let mut reader = FileReader::try_new(file, None)?;
        let schema = reader.schema();
        let dim = match schema.field_with_name(VEC_COLUMN)?.data_type() {
            DataType::FixedSizeList(_, dim) => *dim as usize,
            other => bail!("{} column is not FixedSizeList: {other}", VEC_COLUMN),
        };
        let mut batches = Vec::new();
        for batch in &mut reader {
            batches.push(batch?);
        }
        let store = Self {
            schema: vector_schema(dim),
            batches: Mutex::new(batches),
        };
        Ok(store)
    }
}

impl VectorStore for InMemoryStore {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn len(&self) -> usize {
        self.batches
            .lock()
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    fn insert(&self, batch: RecordBatch) -> Result<()> {
        self.validate(&batch)?;
        self.batches.lock().unwrap().push(batch);
        Ok(())
    }

    fn snapshot(&self) -> Result<RecordBatch> {
        let batches = self.batches.lock().unwrap();
        Ok(arrow::compute::concat_batches(
            &self.schema,
            batches.iter(),
        )?)
    }

    fn top_k(&self, query: &[f32], k: usize) -> Result<Vec<Neighbor>> {
        if k == 0 {
            return Ok(Vec::new());
        }
        if query.len() != self.dim() {
            bail!(
                "query has dim {} but store has dim {}",
                query.len(),
                self.dim()
            );
        }
        let batches = self.batches.lock().unwrap();
        let mut scored: Vec<(f32, usize, usize)> = Vec::new();
        for (bi, batch) in batches.iter().enumerate() {
            let vecs = batch
                .column_by_name(VEC_COLUMN)
                .unwrap()
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap();
            for row in 0..vecs.len() {
                let values = vecs.value(row);
                let v = values.as_any().downcast_ref::<Float32Array>().unwrap();
                let mut dist = 0.0f32;
                for (q, x) in query.iter().zip(v.values().iter()) {
                    let d = q - x;
                    dist += d * d;
                }
                scored.push((dist, bi, row));
            }
        }
        scored.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        scored.truncate(k);
        scored
            .into_iter()
            .map(|(distance, bi, row)| {
                let batch = &batches[bi];
                let id = batch
                    .column_by_name(ID_COLUMN)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(row)
                    .to_string();
                let payload = batch
                    .column_by_name(PAYLOAD_COLUMN)
                    .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                    .and_then(|a| (!a.is_null(row)).then(|| a.value(row).to_string()));
                Ok(Neighbor {
                    id,
                    distance,
                    payload,
                })
            })
            .collect()
    }
}

/// Build one validated batch for a store from plain vectors.
///
/// `payloads` entries become the opaque payload column; `None` becomes a
/// SQL NULL.
pub fn make_batch(
    store_schema: &SchemaRef,
    ids: &[&str],
    vectors: &[Vec<f32>],
    payloads: &[Option<String>],
) -> Result<RecordBatch> {
    if ids.len() != vectors.len() || ids.len() != payloads.len() {
        bail!("ids, vectors and payloads must have the same length");
    }
    let dim = match store_schema.field_with_name(VEC_COLUMN)?.data_type() {
        DataType::FixedSizeList(_, dim) => *dim as usize,
        other => bail!("{} column is not FixedSizeList: {other}", VEC_COLUMN),
    };
    let mut flat = Vec::with_capacity(vectors.len() * dim);
    for v in vectors {
        if v.len() != dim {
            bail!("vector has dim {} but store has dim {}", v.len(), dim);
        }
        flat.extend_from_slice(v);
    }
    let vec_values: ArrayRef = Arc::new(Float32Array::from(flat));
    let vec_field = Field::new_list_field(DataType::Float32, false);
    let vec_array = Arc::new(FixedSizeListArray::new(
        Arc::new(vec_field),
        dim as i32,
        vec_values,
        None,
    ));
    let ids: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
    let payloads: ArrayRef = Arc::new(StringArray::from(payloads.to_vec()));
    Ok(RecordBatch::try_new(
        store_schema.clone(),
        vec![ids, vec_array, payloads],
    )?)
}

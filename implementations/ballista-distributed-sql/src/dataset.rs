//! Deterministic Parquet dataset generation for repeatable distributed SQL benchmarks.

use std::fs::File;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use arrow::array::{ArrayRef, Int64Array, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

/// Regions used for deterministic low-cardinality grouping.
pub const REGIONS: [&str; 8] = [
    "af-south",
    "ap-east",
    "ap-south",
    "eu-central",
    "eu-west",
    "sa-east",
    "us-east",
    "us-west",
];

/// Number of distinct category labels (`cat00` .. `cat15`).
pub const CATEGORIES: usize = 16;

/// Specification for generating a multi-file Parquet dataset.
#[derive(Debug, Clone)]
pub struct DatasetSpec {
    /// Directory that receives `part-XXXX.parquet` files.
    pub dir: PathBuf,
    /// Number of Parquet shards to write.
    pub files: usize,
    /// Number of rows per Parquet shard.
    pub rows_per_file: u64,
}

/// Summary of a generated dataset on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatasetStats {
    /// Total number of rows written across all shards.
    pub total_rows: u64,
    /// Total compressed Parquet bytes on disk.
    pub total_bytes: u64,
}

/// Arrow schema of the `events` table.
pub fn events_schema() -> SchemaRef {
    Schema::new(vec![
        Field::new("region", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("amount_cents", DataType::Int64, false),
        Field::new("quantity", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ])
    .into()
}

fn category_label(index: usize) -> String {
    format!("cat{index:02}")
}

/// Builds one batch of deterministic rows for shard `shard` starting at `offset`.
pub fn build_batch(schema: SchemaRef, shard: usize, offset: u64, len: usize) -> RecordBatch {
    let mut regions = StringBuilder::with_capacity(len, len * 8);
    let mut categories = StringBuilder::with_capacity(len, len * 5);
    let mut tags = StringBuilder::with_capacity(len, len * 12);
    let mut amounts = Vec::with_capacity(len);
    let mut quantities = Vec::with_capacity(len);

    for row in 0..len {
        let i = offset + row as u64;
        let mix = i
            .wrapping_mul(2_654_435_761)
            .wrapping_add((shard as u64) * 97_531);
        let region_idx = (mix % REGIONS.len() as u64) as usize;
        let cat_idx = ((mix / 16) % CATEGORIES as u64) as usize;
        let tag_idx = (mix / 256) % 512;

        regions.append_value(REGIONS[region_idx]);
        categories.append_value(category_label(cat_idx));
        tags.append_value(format!("payload-{tag_idx:04}-end"));
        amounts.push((mix % 100_000) as i64);
        quantities.push(((i + shard as u64 * 13) % 50) as i64);
    }

    let columns: Vec<ArrayRef> = vec![
        std::sync::Arc::new(regions.finish()),
        std::sync::Arc::new(categories.finish()),
        std::sync::Arc::new(Int64Array::from(amounts)),
        std::sync::Arc::new(Int64Array::from(quantities)),
        std::sync::Arc::new(tags.finish()),
    ];
    RecordBatch::try_new(schema, columns).expect("dataset columns match schema")
}

/// Writes deterministic Snappy-compressed Parquet shards and returns size statistics.
pub fn write_dataset(spec: &DatasetSpec) -> Result<DatasetStats> {
    std::fs::create_dir_all(&spec.dir)
        .with_context(|| format!("creating dataset dir {}", spec.dir.display()))?;
    let schema = events_schema();
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_max_row_group_size(65_536)
        .build();

    let mut total_bytes = 0_u64;
    for shard in 0..spec.files {
        let path: PathBuf = spec.dir.join(format!("part-{shard:04}.parquet"));
        let file = File::create(&path)
            .with_context(|| format!("creating Parquet shard {}", path.display()))?;
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props.clone()))?;
        let mut written = 0_u64;
        while written < spec.rows_per_file {
            let len = (spec.rows_per_file - written).min(65_536) as usize;
            let batch = build_batch(schema.clone(), shard, written, len);
            writer.write(&batch)?;
            written += len as u64;
        }
        writer.close()?;
        total_bytes += std::fs::metadata(&path)?.len();
    }

    Ok(DatasetStats {
        total_rows: (spec.files as u64) * spec.rows_per_file,
        total_bytes,
    })
}

/// Lists Parquet shard paths in a dataset directory (for diagnostics and tests).
pub fn parquet_files(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "parquet") {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

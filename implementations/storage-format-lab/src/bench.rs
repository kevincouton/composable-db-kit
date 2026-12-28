//! Conversion pipeline + timed query runners for the storage format shootout.
//!
//! One slice of source rows is materialized once through DataFusion, normalized
//! (`Utf8View`/`LargeUtf8`/`Dictionary` -> `Utf8` via `cast`), and written into
//! identically sized multi-file directories for every format/codec variant.
//! Every variant runs `warmups` unmeasured runs then `runs` measured runs per
//! SQL workload; medians (plus min/max) and on-disk byte sizes are returned.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use tracing::info;

use crate::avro_write::{normalized_arrow_type, write_avro_file};
use crate::engine::{build_context, register_table, run_query, TableFormat};

/// One canonical SQL workload in the shootout.
#[derive(Clone, Debug, Serialize)]
pub struct WorkloadSpec {
    /// Stable workload identifier used in JSON and table headers.
    pub id: &'static str,
    /// SQL executed against table `events` (or configured table name).
    pub sql_template: &'static str,
    /// Human explanation of what layout behavior it exercises.
    pub description: &'static str,
}

/// The four canonical workloads: projected numeric scan, group-by aggregation,
/// filtered multi-column aggregation, and wide multi-column scan.
pub const WORKLOADS: &[WorkloadSpec] = &[
    WorkloadSpec {
        id: "projected_sum",
        sql_template: "SELECT SUM(value) FROM {table}",
        description: "Projected single numeric column aggregate (SELECT SUM(value))",
    },
    WorkloadSpec {
        id: "group_by_category",
        sql_template: "SELECT category, COUNT(qty) AS n, SUM(value) AS s FROM {table} GROUP BY category ORDER BY category",
        description: "Multi-column aggregation with string GROUP BY key (category + qty + value)",
    },
    WorkloadSpec {
        id: "filtered_agg",
        sql_template: "SELECT category, SUM(value) AS s, COUNT(qty) AS n FROM {table} WHERE value > 500.0 GROUP BY category ORDER BY category",
        description: "Filter on numeric value + GROUP BY category (predicate not pushed into IPC scan)",
    },
    WorkloadSpec {
        id: "wide_scan",
        sql_template: "SELECT id, ts, value, qty FROM {table}",
        description: "Full-column scan returning four numeric columns (2M rows decoded and collected)",
    },
];

/// Parameters controlling conversion and timing.
#[derive(Clone, Debug)]
pub struct BenchConfig {
    /// Directory of source Parquet files (reference dataset).
    pub source_dir: PathBuf,
    /// Root directory under which `<format>-<codec>` subdirectories are written.
    pub work_dir: PathBuf,
    /// Formats to benchmark.
    pub formats: Vec<TableFormat>,
    /// Requested codecs (`snappy`, `zstd`, `none`/`uncompressed`, `deflate`, `null`).
    pub codecs: Vec<String>,
    /// Maximum rows to take from the source dataset (`0` = all rows).
    pub max_rows: usize,
    /// Number of files written per variant directory.
    pub files: usize,
    /// Measured repetitions per query (median reported).
    pub runs: usize,
    /// Unmeasured warmup repetitions per query.
    pub warmups: usize,
    /// SQL table name used inside queries.
    pub table: String,
    /// DataFusion target partitions.
    pub target_partitions: usize,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            source_dir: PathBuf::from("../lakehouse-sql-node/data"),
            work_dir: PathBuf::from("target/storage-format-lab"),
            formats: vec![TableFormat::Parquet, TableFormat::Avro, TableFormat::Ipc],
            codecs: vec![
                "snappy".into(),
                "zstd".into(),
                "none".into(),
                "deflate".into(),
            ],
            max_rows: 2_000_000,
            files: 4,
            runs: 5,
            warmups: 1,
            table: "events".into(),
            target_partitions: crate::engine::default_target_partitions(),
        }
    }
}

/// One format+codec variant to materialize and measure.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct VariantSpec {
    /// Storage format.
    pub format: TableFormat,
    /// Canonical codec label for that format (`snappy`, `zstd`, `none`, `null`, `deflate`).
    pub codec: String,
}

impl VariantSpec {
    /// Human-readable label, e.g. `parquet:snappy`.
    pub fn label(&self) -> String {
        format!("{}:{}", self.format, self.codec)
    }

    /// Subdirectory name under the bench work dir, e.g. `parquet-snappy`.
    pub fn dir_name(&self) -> String {
        format!("{}-{}", self.format, self.codec)
    }
}

/// Expand `--formats` and `--codecs` into concrete variants.
///
/// - Parquet accepts `snappy`, `zstd`, `none` (`uncompressed` alias). Falls back to
///   `snappy` if the requested codec list contains no Parquet codec.
/// - Avro always includes `null` (uncompressed baseline) plus requested `deflate`
///   and `snappy` codecs (`none`/`uncompressed` are aliases of `null`).
/// - IPC has no compression codec in this lab and produces one `none` variant.
pub fn expand_variants(formats: &[TableFormat], codecs: &[String]) -> Result<Vec<VariantSpec>> {
    let mut out = Vec::new();
    let lower: Vec<String> = codecs
        .iter()
        .map(|c| c.trim().to_ascii_lowercase())
        .filter(|c| !c.is_empty())
        .collect();
    for format in formats {
        match format {
            TableFormat::Parquet => {
                let mut pq_codecs: Vec<String> = Vec::new();
                for c in &lower {
                    let canon = match c.as_str() {
                        "snappy" => Some("snappy"),
                        "zstd" | "zstandard" => Some("zstd"),
                        "none" | "uncompressed" => Some("none"),
                        _ => None,
                    };
                    if let Some(canon) = canon {
                        if !pq_codecs.iter().any(|existing| existing == canon) {
                            pq_codecs.push(canon.to_string());
                        }
                    }
                }
                if pq_codecs.is_empty() {
                    pq_codecs.push("snappy".to_string());
                }
                for codec in pq_codecs {
                    out.push(VariantSpec {
                        format: *format,
                        codec,
                    });
                }
            }
            TableFormat::Avro => {
                let mut av_codecs = vec!["null".to_string()];
                for c in &lower {
                    // `--codecs` is shared across formats: ignore codecs Avro OCF
                    // does not support in this lab (e.g. zstd for Parquet).
                    let canon = match c.as_str() {
                        "null" | "none" | "uncompressed" => "null",
                        "deflate" => "deflate",
                        "snappy" => "snappy",
                        _ => continue,
                    };
                    if !av_codecs.iter().any(|existing| existing == canon) {
                        av_codecs.push(canon.to_string());
                    }
                }
                for codec in av_codecs {
                    out.push(VariantSpec {
                        format: *format,
                        codec,
                    });
                }
            }
            TableFormat::Ipc => out.push(VariantSpec {
                format: *format,
                codec: "none".to_string(),
            }),
        }
    }
    Ok(out)
}

/// Statistics and timings for one measured query on one variant.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueryBenchResult {
    /// Workload id (see [`WORKLOADS`]).
    pub id: String,
    /// SQL executed.
    pub sql: String,
    /// Median wall time (ms) across measured runs.
    pub median_ms: f64,
    /// Minimum wall time (ms).
    pub min_ms: f64,
    /// Maximum wall time (ms).
    pub max_ms: f64,
    /// Number of measured runs.
    pub runs: usize,
    /// Result rows returned.
    pub result_rows: usize,
}

/// Bench output for one materialized format+codec variant.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VariantBenchResult {
    /// Format name (`parquet`, `avro`, `ipc`).
    pub format: TableFormat,
    /// Canonical codec label.
    pub codec: String,
    /// Combined label like `parquet:snappy`.
    pub label: String,
    /// Directory containing the generated files.
    pub dir: PathBuf,
    /// Number of data files written.
    pub file_count: usize,
    /// Rows written into this variant.
    pub rows: usize,
    /// Total data-file bytes on disk.
    pub size_bytes: u64,
    /// Total size in MiB (2^20 bytes).
    pub size_mib: f64,
    /// Conversion/write wall time in seconds (informational).
    pub write_secs: f64,
    /// Ratio `size_bytes / baseline_bytes`.
    pub size_ratio_vs_baseline: f64,
    /// Per-workload timing results.
    pub queries: Vec<QueryBenchResult>,
}

/// Full benchmark report returned by [`run_benchmark`] and serialized by `--json`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BenchReport {
    /// Source directory read.
    pub source_dir: PathBuf,
    /// Exact number of source rows converted into every variant.
    pub rows: usize,
    /// Total rows available in the source listing before `max_rows` limiting.
    pub source_total_rows: usize,
    /// Files per variant directory.
    pub files_per_variant: usize,
    /// Measured runs per workload.
    pub runs: usize,
    /// Warmup runs per workload before measurement.
    pub warmups: usize,
    /// DataFusion target partitions.
    pub target_partitions: usize,
    /// Label of the size-ratio baseline variant.
    pub size_baseline_label: String,
    /// Size in bytes of the baseline variant.
    pub size_baseline_bytes: u64,
    /// Workload SQL definitions.
    pub workloads: Vec<WorkloadJsonSpec>,
    /// One result per format+codec variant.
    pub results: Vec<VariantBenchResult>,
}

/// Serializable workload description.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkloadJsonSpec {
    /// Workload id.
    pub id: String,
    /// SQL with the table name substituted.
    pub sql: String,
    /// Workload description.
    pub description: String,
}

fn median(values: &[f64]) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = sorted.len();
    if n == 0 {
        return 0.0;
    }
    if n % 2 == 1 {
        sorted[n / 2]
    } else {
        (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0
    }
}

/// Normalize Arrow string representations (`Utf8View`, `LargeUtf8`,
/// `Dictionary<_, Utf8>`) to plain `Utf8` via `arrow::compute::cast`.
pub fn normalize_batch_strings(batch: &RecordBatch) -> Result<RecordBatch> {
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (i, field) in batch.schema().fields().iter().enumerate() {
        let target = normalized_arrow_type(field.data_type())?;
        let col = batch.column(i);
        let norm = if col.data_type() == &target {
            col.clone()
        } else {
            cast(col, &target)?
        };
        fields.push(Field::new(field.name(), target, field.is_nullable()));
        columns.push(norm);
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

/// Concatenate normalized batches into a single schema-consistent vector split
/// into `n_files` roughly equal row chunks.
fn chunk_batches(batches: &[RecordBatch], n_files: usize) -> Result<Vec<Vec<RecordBatch>>> {
    let non_empty: Vec<&RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).collect();
    let total: usize = non_empty.iter().map(|b| b.num_rows()).sum();
    if total == 0 {
        bail!("source slice contained 0 rows");
    }
    let target_per_file = total.div_ceil(n_files.max(1)).max(1);
    let mut chunks: Vec<Vec<RecordBatch>> = Vec::new();
    let mut current: Vec<RecordBatch> = Vec::new();
    let mut current_rows = 0usize;

    for batch in non_empty {
        let mut offset = 0usize;
        while offset < batch.num_rows() {
            if current_rows >= target_per_file {
                chunks.push(std::mem::take(&mut current));
                current_rows = 0;
            }
            let want = (target_per_file - current_rows).min(batch.num_rows() - offset);
            current.push(batch.slice(offset, want));
            current_rows += want;
            offset += want;
        }
    }
    if current_rows > 0 {
        chunks.push(current);
    }
    Ok(chunks)
}

fn parquet_compression(codec: &str) -> Result<Compression> {
    match codec {
        "none" => Ok(Compression::UNCOMPRESSED),
        "snappy" => Ok(Compression::SNAPPY),
        "zstd" => Ok(Compression::ZSTD(ZstdLevel::try_new(3)?)),
        other => bail!("unsupported Parquet codec '{other}' (expected snappy|zstd|none)"),
    }
}

/// Materialize `batches` into `dir` for `variant`, returning (rows, file_count, bytes).
pub fn write_variant_files(
    dir: &Path,
    variant: &VariantSpec,
    batches: &[RecordBatch],
    n_files: usize,
) -> Result<(usize, usize, u64)> {
    if dir.exists() {
        std::fs::remove_dir_all(dir)
            .with_context(|| format!("cleaning old variant dir {}", dir.display()))?;
    }
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let normalized: Vec<RecordBatch> = batches
        .iter()
        .map(normalize_batch_strings)
        .collect::<Result<_>>()?;
    let schema = normalized
        .first()
        .map(|b| b.schema())
        .context("no batches to write")?;
    let chunks = chunk_batches(&normalized, n_files)?;
    let mut total_rows = 0usize;

    match variant.format {
        TableFormat::Parquet => {
            let props = WriterProperties::builder()
                .set_compression(parquet_compression(&variant.codec)?)
                .build();
            for (idx, chunk) in chunks.iter().enumerate() {
                let path = dir.join(format!("part-{idx:04}.parquet"));
                let file = std::fs::File::create(&path)?;
                let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props.clone()))?;
                for b in chunk {
                    writer.write(b)?;
                    total_rows += b.num_rows();
                }
                writer.close()?;
            }
        }
        TableFormat::Avro => {
            for (idx, chunk) in chunks.iter().enumerate() {
                let path = dir.join(format!("part-{idx:04}.avro"));
                total_rows += write_avro_file(&path, chunk, &variant.codec)?;
            }
        }
        TableFormat::Ipc => {
            for (idx, chunk) in chunks.iter().enumerate() {
                let path = dir.join(format!("part-{idx:04}.arrow"));
                let file = std::fs::File::create(&path)?;
                let mut writer = FileWriter::try_new(file, schema.as_ref())?;
                for b in chunk {
                    writer.write(b)?;
                    total_rows += b.num_rows();
                }
                writer.finish()?;
            }
        }
    }

    let mut file_count = 0usize;
    let mut size_bytes = 0u64;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            file_count += 1;
            size_bytes += entry.metadata()?.len();
        }
    }
    Ok((total_rows, file_count, size_bytes))
}

/// Read the source Parquet dataset through DataFusion and materialize up to
/// `max_rows` rows (0 = all), normalized to plain `Utf8` strings.
pub async fn load_source_slice(
    source_dir: &Path,
    max_rows: usize,
    target_partitions: usize,
) -> Result<(Vec<RecordBatch>, usize)> {
    let ctx = build_context(target_partitions);
    let loc = source_dir
        .to_str()
        .with_context(|| format!("non-UTF8 source path {}", source_dir.display()))?;
    register_table(&ctx, "source_events", loc, TableFormat::Parquet).await?;
    let count_sql = "SELECT COUNT(id) AS n FROM source_events";
    // COUNT(id) avoids DF46's Avro COUNT(*) quirk and works uniformly on Parquet.
    let (cnt_batches, _) = run_query(&ctx, count_sql).await?;
    let total_available = cnt_batches
        .iter()
        .map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .map(|a| a.value(0))
                .unwrap_or(0)
        })
        .sum::<i64>()
        .max(0) as usize;

    let sql = if max_rows > 0 {
        format!("SELECT * FROM source_events LIMIT {max_rows}")
    } else {
        "SELECT * FROM source_events".to_string()
    };
    let (batches, _) = run_query(&ctx, &sql).await?;
    let norm = batches
        .iter()
        .filter(|b| b.num_rows() > 0)
        .map(normalize_batch_strings)
        .collect::<Result<Vec<_>>>()?;
    Ok((norm, total_available))
}

#[derive(Debug, PartialEq)]
enum CellValue {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
}

impl CellValue {
    fn approx_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Int(a), Self::Float(b)) | (Self::Float(b), Self::Int(a)) => {
                ((*a as f64) - *b).abs() <= 1e-9 * (*b).abs().max(1.0)
            }
            (Self::Float(a), Self::Float(b)) => {
                (*a - *b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
            }
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Str(a), Self::Str(b)) => a == b,
            _ => false,
        }
    }
}

/// Extract result cells, canonicalizing string-like arrays through `cast` to
/// `DataType::Utf8` (handles `Utf8View` and `Dictionary(Int32, Utf8)` keys).
fn canonical_cells(batches: &[RecordBatch]) -> Result<Vec<Vec<CellValue>>> {
    let mut out = Vec::new();
    for batch in batches {
        let cols: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|c| {
                Ok(match c.data_type() {
                    DataType::Utf8 => c.clone(),
                    DataType::Utf8View | DataType::LargeUtf8 | DataType::Dictionary(_, _) => {
                        cast(c, &DataType::Utf8)?
                    }
                    _ => c.clone(),
                })
            })
            .collect::<Result<_>>()?;
        for r in 0..batch.num_rows() {
            let mut row = Vec::with_capacity(cols.len());
            for col in &cols {
                if col.is_null(r) {
                    row.push(CellValue::Null);
                    continue;
                }
                let cell = match col.data_type() {
                    DataType::Int64 => CellValue::Int(
                        col.as_any()
                            .downcast_ref::<Int64Array>()
                            .context("Int64 downcast")?
                            .value(r),
                    ),
                    DataType::Int32 => CellValue::Int(
                        col.as_any()
                            .downcast_ref::<Int32Array>()
                            .context("Int32 downcast")?
                            .value(r) as i64,
                    ),
                    DataType::Float64 => CellValue::Float(
                        col.as_any()
                            .downcast_ref::<Float64Array>()
                            .context("Float64 downcast")?
                            .value(r),
                    ),
                    DataType::Boolean => CellValue::Bool(
                        col.as_any()
                            .downcast_ref::<BooleanArray>()
                            .context("Boolean downcast")?
                            .value(r),
                    ),
                    DataType::Utf8 => CellValue::Str(
                        col.as_any()
                            .downcast_ref::<StringArray>()
                            .context("Utf8 downcast")?
                            .value(r)
                            .to_string(),
                    ),
                    other => CellValue::Str(
                        arrow::util::display::array_value_to_string(col.as_ref(), r)
                            .with_context(|| format!("displaying {other} cell"))?,
                    ),
                };
                row.push(cell);
            }
            out.push(row);
        }
    }
    Ok(out)
}

/// Run the full conversion + N-run benchmark across all requested variants.
pub async fn run_benchmark(cfg: &BenchConfig) -> Result<BenchReport> {
    if cfg.runs == 0 {
        bail!("runs must be >= 1");
    }
    if cfg.files == 0 {
        bail!("files must be >= 1");
    }
    let variants = expand_variants(&cfg.formats, &cfg.codecs)?;
    std::fs::create_dir_all(&cfg.work_dir)?;

    info!(source = %cfg.source_dir.display(), max_rows = cfg.max_rows, "loading source slice once");
    let (source_batches, source_total_rows) =
        load_source_slice(&cfg.source_dir, cfg.max_rows, cfg.target_partitions).await?;
    let slice_rows: usize = source_batches.iter().map(|b| b.num_rows()).sum();
    info!(slice_rows, source_total_rows, "source slice materialized");

    let workload_sqls: Vec<(WorkloadSpec, String)> = WORKLOADS
        .iter()
        .map(|w| (w.clone(), w.sql_template.replace("{table}", &cfg.table)))
        .collect();

    // First materialize all variants so baseline size is known before building results.
    let mut materialized: Vec<(VariantSpec, PathBuf, usize, usize, u64, f64)> = Vec::new();
    for variant in &variants {
        let dir = cfg.work_dir.join(variant.dir_name());
        let start = Instant::now();
        let (rows, file_count, size_bytes) =
            write_variant_files(&dir, variant, &source_batches, cfg.files)?;
        let write_secs = start.elapsed().as_secs_f64();
        anyhow::ensure!(
            rows == slice_rows,
            "variant {} wrote {rows} rows, expected {slice_rows}",
            variant.label()
        );
        info!(
            variant = %variant.label(),
            size_bytes,
            write_secs,
            "wrote variant files"
        );
        materialized.push((
            variant.clone(),
            dir,
            rows,
            file_count,
            size_bytes,
            write_secs,
        ));
    }

    // Baseline preference: uncompressed Parquet -> uncompressed Avro -> IPC -> first.
    let pick_baseline = |label: &str| materialized.iter().find(|m| m.0.label() == label);
    let baseline = pick_baseline("parquet:none")
        .or_else(|| pick_baseline("avro:null"))
        .or_else(|| pick_baseline("ipc:none"))
        .unwrap_or(&materialized[0]);
    let baseline_label = baseline.0.label();
    let baseline_bytes = baseline.4;

    let mut results = Vec::new();
    let mut reference_results: Option<Vec<(String, Vec<Vec<CellValue>>)>> = None;

    for (variant, dir, rows, file_count, size_bytes, write_secs) in materialized {
        let ctx = build_context(cfg.target_partitions);
        let loc = dir
            .to_str()
            .context("non-UTF8 variant directory path")?
            .to_string();
        register_table(&ctx, &cfg.table, &loc, variant.format).await?;

        let mut query_results = Vec::new();
        let mut small_results: Vec<(String, Vec<Vec<CellValue>>)> = Vec::new();
        for (spec, sql) in &workload_sqls {
            for _ in 0..cfg.warmups {
                run_query(&ctx, sql)
                    .await
                    .with_context(|| format!("{} warmup on {}", spec.id, variant.label()))?;
            }
            let mut times_ms = Vec::with_capacity(cfg.runs);
            let mut last_batches = Vec::new();
            for _ in 0..cfg.runs {
                let (batches, elapsed) = run_query(&ctx, sql)
                    .await
                    .with_context(|| format!("{} timed run on {}", spec.id, variant.label()))?;
                times_ms.push(elapsed.as_secs_f64() * 1000.0);
                last_batches = batches;
            }
            let result_rows: usize = last_batches.iter().map(|b| b.num_rows()).sum();
            let min_ms = times_ms.iter().cloned().fold(f64::INFINITY, f64::min);
            let max_ms = times_ms.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
            let med = median(&times_ms);

            // Cross-format exact/numeric-tolerance verification on aggregate outputs.
            if result_rows <= 10_000 {
                let cells = canonical_cells(&last_batches)?;
                small_results.push((spec.id.to_string(), cells));
            }

            info!(
                variant = %variant.label(),
                query = spec.id,
                median_ms = med,
                result_rows,
                "measured workload"
            );
            query_results.push(QueryBenchResult {
                id: spec.id.to_string(),
                sql: sql.clone(),
                median_ms: med,
                min_ms,
                max_ms,
                runs: cfg.runs,
                result_rows,
            });
        }

        match &reference_results {
            None => reference_results = Some(small_results),
            Some(reference) => {
                for (id, cells) in &small_results {
                    let ref_cells = reference
                        .iter()
                        .find(|(rid, _)| rid == id)
                        .map(|(_, r)| r)
                        .context("missing reference workload result")?;
                    anyhow::ensure!(
                        ref_cells.len() == cells.len()
                            && ref_cells
                                .iter()
                                .zip(cells.iter())
                                .all(|(a, b)| a.len() == b.len()
                                    && a.iter().zip(b.iter()).all(|(x, y)| x.approx_eq(y))),
                        "cross-format result mismatch for workload '{id}' on {}: got {:?}, expected {:?}",
                        variant.label(),
                        &cells[..cells.len().min(3)],
                        &ref_cells[..ref_cells.len().min(3)]
                    );
                }
            }
        }

        results.push(VariantBenchResult {
            format: variant.format,
            codec: variant.codec.clone(),
            label: variant.label(),
            dir,
            file_count,
            rows,
            size_bytes,
            size_mib: size_bytes as f64 / (1024.0 * 1024.0),
            write_secs,
            size_ratio_vs_baseline: size_bytes as f64 / baseline_bytes.max(1) as f64,
            queries: query_results,
        });
    }

    Ok(BenchReport {
        source_dir: cfg.source_dir.clone(),
        rows: slice_rows,
        source_total_rows,
        files_per_variant: cfg.files,
        runs: cfg.runs,
        warmups: cfg.warmups,
        target_partitions: cfg.target_partitions,
        size_baseline_label: baseline_label,
        size_baseline_bytes: baseline_bytes,
        workloads: workload_sqls
            .iter()
            .map(|(spec, sql)| WorkloadJsonSpec {
                id: spec.id.to_string(),
                sql: sql.clone(),
                description: spec.description.to_string(),
            })
            .collect(),
        results,
    })
}

impl BenchReport {
    /// Render a human-readable Markdown report with size and median-latency tables.
    pub fn to_markdown(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "Rows per variant: **{}** (source total available: {}, source: `{}`), files/variant: {}, warmups: {}, measured runs: {}, target_partitions: {}. Sizes and medians below; size ratio baseline is `{}` ({} bytes).\n\n",
            self.rows,
            self.source_total_rows,
            self.source_dir.display(),
            self.files_per_variant,
            self.warmups,
            self.runs,
            self.target_partitions,
            self.size_baseline_label,
            self.size_baseline_bytes
        ));
        out.push_str("### Size on disk\n\n");
        out.push_str("| Variant | Files | Size (MiB) | Ratio vs baseline | Write time (s) |\n|---|---:|---:|---:|---:|\n");
        for r in &self.results {
            out.push_str(&format!(
                "| `{}` | {} | {:.2} | {:.3}x | {:.2} |\n",
                r.label, r.file_count, r.size_mib, r.size_ratio_vs_baseline, r.write_secs
            ));
        }
        out.push_str("\n### Median query latency (ms)\n\n");
        out.push_str("| Variant |");
        for w in &self.workloads {
            out.push_str(&format!(" {} (ms) |", w.id));
        }
        out.push('\n');
        out.push_str("|---|");
        for _ in &self.workloads {
            out.push_str("---:|");
        }
        out.push('\n');
        for r in &self.results {
            out.push_str(&format!("| `{}` |", r.label));
            for w in &self.workloads {
                let ms = r
                    .queries
                    .iter()
                    .find(|q| q.id == w.id)
                    .map(|q| q.median_ms)
                    .unwrap_or(0.0);
                out.push_str(&format!(" {:.2} |", ms));
            }
            out.push('\n');
        }
        out.push_str("\nWorkloads:\n");
        for w in &self.workloads {
            out.push_str(&format!("- `{}` — `{}` ({})\n", w.id, w.sql, w.description));
        }
        out
    }
}

/// Read back file count helper for tests/validation of IPC files.
pub fn count_ipc_batches(dir: &Path) -> Result<usize> {
    let mut count = 0usize;
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "arrow") {
            let reader = FileReader::try_new(std::fs::File::open(path)?, None)?;
            count += reader.count();
        }
    }
    Ok(count)
}

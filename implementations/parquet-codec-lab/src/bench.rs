//! End-to-end compression benchmark: transcode, measure size/write time, and time SQL scans.

use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{bail, Context, Result};
use chrono::Utc;
use datafusion::execution::context::SessionContext;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use tracing::info;

use crate::codec::{self, Codec, ALL_CODECS};
use crate::engine;

/// Default full-scan aggregate workload (reads category and qty across all row groups).
pub const DEFAULT_GROUP_BY_SQL: &str =
    "SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category";

/// Default clustered selective-predicate workload (prunes non-matching category row groups).
pub const DEFAULT_SELECTIVE_SQL: &str =
    "SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'cat-3' GROUP BY category";

/// Configuration for one codec benchmark run.
#[derive(Clone, Debug)]
pub struct BenchOptions {
    /// Input Parquet file or directory containing source Parquet files.
    pub input_dir: PathBuf,
    /// Root directory under which `<codec>/` directories are created and populated.
    pub output_dir: PathBuf,
    /// Human-readable dataset name recorded in reports.
    pub dataset_label: String,
    /// Dataset description (entropy/skew/clustering notes).
    pub dataset_notes: String,
    /// Number of timed repetitions for writes and queries; medians are reported.
    pub repeat: usize,
    /// Number of untimed warmup queries per workload per codec.
    pub warmup_runs: usize,
    /// Optional cap on rows transcoded per file set (prefix subset).
    pub max_rows: Option<usize>,
    /// Codecs to measure; `uncompressed` is automatically included first as ratio baseline.
    pub codecs: Vec<Codec>,
    /// Record batch size used by the Arrow Parquet transcoder.
    pub batch_size: usize,
    /// Maximum rows per output Parquet row group.
    pub max_row_group_size: usize,
    /// SQL for the full-scan group-by workload (table name must be `events`).
    pub group_by_sql: String,
    /// SQL for the selective predicate workload (table name must be `events`).
    pub selective_sql: String,
}

impl Default for BenchOptions {
    fn default() -> Self {
        Self {
            input_dir: PathBuf::from("data"),
            output_dir: PathBuf::from("target/codec-bench"),
            dataset_label: "reference events".to_string(),
            dataset_notes: "reference dataset".to_string(),
            repeat: 5,
            warmup_runs: 1,
            max_rows: None,
            codecs: ALL_CODECS.to_vec(),
            batch_size: 65_536,
            max_row_group_size: 1_000_000,
            group_by_sql: DEFAULT_GROUP_BY_SQL.to_string(),
            selective_sql: DEFAULT_SELECTIVE_SQL.to_string(),
        }
    }
}

/// Machine and run-parameter metadata captured alongside measurements.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EnvironmentInfo {
    /// Logical parallelism available to the process (`available_parallelism`).
    pub available_cores: usize,
    /// CPU model string from `/proc/cpuinfo` when available.
    pub cpu_model: String,
    /// Total host memory in GiB when `/proc/meminfo` is available.
    pub memory_total_gib: f64,
    /// Operating system target triple component (`linux`, etc.).
    pub os: String,
    /// CPU architecture (`x86_64`, `aarch64`, etc.).
    pub arch: String,
    /// 1-minute system load average at report completion (shared host context).
    pub loadavg_1m_at_end: String,
    /// Cargo build profile (`release` or `debug`).
    pub build_profile: String,
}

/// Timing and result evidence for one fixed SQL workload on one codec directory.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkloadMeasurement {
    /// Workload short name (`group_by` or `selective`).
    pub name: String,
    /// Exact SQL executed.
    pub sql: String,
    /// Mean wall time of untimed warmup runs in milliseconds.
    pub warmup_mean_ms: f64,
    /// Individual timed run wall times (planning + execution + collect) in milliseconds.
    pub all_ms: Vec<f64>,
    /// Median of `all_ms` in milliseconds.
    pub median_ms: f64,
    /// Minimum of `all_ms` in milliseconds.
    pub min_ms: f64,
    /// Maximum of `all_ms` in milliseconds.
    pub max_ms: f64,
    /// Number of result rows returned.
    pub rows_returned: usize,
    /// Canonicalized (Utf8-cast, row-sorted) result values for exact-match auditing.
    pub canonical_result: Vec<Vec<String>>,
}

/// Storage, write, and query measurements for one codec.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CodecMeasurement {
    /// Codec identifier.
    pub codec: Codec,
    /// Number of Parquet files in the final codec directory.
    pub files: usize,
    /// Rows transcoded into the codec directory.
    pub rows_written: u64,
    /// Sum of on-disk Parquet file sizes after the final write repetition.
    pub file_size_bytes: u64,
    /// Compression ratio `uncompressed codec file bytes / this codec file bytes`.
    pub compression_ratio: f64,
    /// Sum of uncompressed column-chunk payload bytes from Parquet metadata.
    pub uncompressed_column_bytes: u64,
    /// Individual write wall times in milliseconds (each from an empty codec directory).
    pub write_all_ms: Vec<f64>,
    /// Median write wall time in milliseconds.
    pub write_median_ms: f64,
    /// Minimum write wall time in milliseconds.
    pub write_min_ms: f64,
    /// Maximum write wall time in milliseconds.
    pub write_max_ms: f64,
    /// Full-scan group-by query measurements.
    pub group_by: WorkloadMeasurement,
    /// Selective predicate query measurements.
    pub selective: WorkloadMeasurement,
}

/// Complete benchmark report for one source dataset across codecs.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BenchReport {
    /// UTC timestamp when the report completed.
    pub generated_at_utc: String,
    /// Dataset label.
    pub dataset_label: String,
    /// Dataset notes.
    pub dataset_notes: String,
    /// Input path used for transcoding.
    pub input_dir: String,
    /// Source Parquet file names.
    pub source_files: Vec<String>,
    /// Source on-disk bytes across Parquet files.
    pub source_size_bytes: u64,
    /// Arrow schema description of the input files.
    pub input_schema: String,
    /// Rows written per transcode pass.
    pub rows_per_transcode: u64,
    /// Timed repetition count for writes and queries.
    pub repeat: usize,
    /// Untimed warmup query count per workload.
    pub warmup_runs: usize,
    /// Arrow transcoder batch size.
    pub batch_size: usize,
    /// Maximum output row-group size in rows.
    pub max_row_group_size: usize,
    /// Optional prefix row cap (`None` means all input rows).
    pub max_rows_limit: Option<usize>,
    /// Full-scan SQL text.
    pub group_by_sql: String,
    /// Selective SQL text.
    pub selective_sql: String,
    /// Total bytes of the `uncompressed` codec output files (ratio numerator).
    pub uncompressed_file_size_bytes: u64,
    /// Environment and build metadata.
    pub environment: EnvironmentInfo,
    /// Measurements ordered uncompressed first, then requested codecs.
    pub codecs: Vec<CodecMeasurement>,
}

fn median(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 1 {
        sorted[mid]
    } else {
        (sorted[mid - 1] + sorted[mid]) / 2.0
    }
}

fn range_of(values: &[f64]) -> (f64, f64) {
    if values.is_empty() {
        return (0.0, 0.0);
    }
    let min = values.iter().copied().fold(f64::INFINITY, f64::min);
    let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    (min, max)
}

fn ms_duration(d: std::time::Duration) -> f64 {
    d.as_secs_f64() * 1_000.0
}

fn collect_environment() -> EnvironmentInfo {
    let cpu_model = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|content| {
            content
                .lines()
                .find_map(|line| {
                    line.strip_prefix("model name")
                        .or_else(|| line.strip_prefix("Model"))
                })
                .and_then(|rest| rest.split_once(':'))
                .map(|(_, model)| model.trim().to_string())
        })
        .unwrap_or_else(|| "unknown".to_string());
    let memory_total_gib = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|content| {
            content.lines().find_map(|line| {
                line.strip_prefix("MemTotal:").and_then(|rest| {
                    rest.split_whitespace()
                        .next()
                        .and_then(|kb| kb.parse::<f64>().ok())
                })
            })
        })
        .map(|kb| kb / 1_048_576.0)
        .unwrap_or(0.0);

    EnvironmentInfo {
        available_cores: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1),
        cpu_model,
        memory_total_gib,
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        loadavg_1m_at_end: std::fs::read_to_string("/proc/loadavg")
            .ok()
            .and_then(|s| s.split_whitespace().next().map(str::to_owned))
            .unwrap_or_else(|| "unknown".to_string()),
        build_profile: if cfg!(debug_assertions) {
            "debug".to_string()
        } else {
            "release".to_string()
        },
    }
}

async fn measure_workload(
    ctx: &SessionContext,
    name: &str,
    sql: &str,
    warmup_runs: usize,
    repeat: usize,
) -> Result<WorkloadMeasurement> {
    let mut warmup_times = Vec::with_capacity(warmup_runs);
    for _ in 0..warmup_runs {
        let (_, elapsed) = engine::run_query(ctx, sql).await?;
        warmup_times.push(ms_duration(elapsed));
    }

    let mut all_ms = Vec::with_capacity(repeat);
    let mut reference_rows: Option<Vec<Vec<String>>> = None;
    for run in 0..repeat {
        let (batches, elapsed) = engine::run_query(ctx, sql).await?;
        let rows = engine::canonical_rows(&batches)?;
        if let Some(expected) = &reference_rows {
            if &rows != expected {
                bail!("workload '{name}' returned non-deterministic rows on repetition {run}");
            }
        } else {
            reference_rows = Some(rows);
        }
        all_ms.push(ms_duration(elapsed));
    }

    let canonical_result = reference_rows.unwrap_or_default();
    let (min_ms, max_ms) = range_of(&all_ms);
    let warmup_mean_ms = if warmup_times.is_empty() {
        0.0
    } else {
        warmup_times.iter().sum::<f64>() / warmup_times.len() as f64
    };
    Ok(WorkloadMeasurement {
        name: name.to_string(),
        sql: sql.to_string(),
        warmup_mean_ms,
        median_ms: median(&all_ms),
        all_ms,
        min_ms,
        max_ms,
        rows_returned: canonical_result.len(),
        canonical_result,
    })
}

/// Run the full transcode + size + SQL latency benchmark across the requested codecs.
///
/// `uncompressed` always runs first so compression ratios and exact-result checks have a
/// baseline. Every codec directory is rewritten from scratch on each write repetition, and
/// Parquet footer metadata is inspected to confirm the requested compression codec.
pub async fn run_compress_bench(opts: &BenchOptions) -> Result<BenchReport> {
    if opts.repeat == 0 {
        bail!("repeat must be at least 1");
    }
    if opts.batch_size == 0 || opts.max_row_group_size == 0 {
        bail!("batch_size and max_row_group_size must be greater than zero");
    }
    if opts.max_rows == Some(0) {
        bail!("max_rows must be greater than zero when provided");
    }

    let source_files = codec::list_parquet_files(&opts.input_dir)?;
    let mut source_size_bytes = 0u64;
    for f in &source_files {
        source_size_bytes += fs::metadata(f)?.len();
    }
    let first_builder =
        ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&source_files[0])?)?;
    let input_schema = first_builder
        .schema()
        .fields()
        .iter()
        .map(|field| format!("{}: {:?}", field.name(), field.data_type()))
        .collect::<Vec<_>>()
        .join(", ");

    fs::create_dir_all(&opts.output_dir)?;
    let mut ordered_codecs = vec![Codec::Uncompressed];
    for c in &opts.codecs {
        if *c != Codec::Uncompressed && !ordered_codecs.contains(c) {
            ordered_codecs.push(*c);
        }
    }

    let mut measurements = Vec::new();
    let mut baseline_group: Option<Vec<Vec<String>>> = None;
    let mut baseline_selective: Option<Vec<Vec<String>>> = None;
    let mut uncompressed_file_size_bytes = 0u64;
    let mut rows_per_transcode = 0u64;

    for codec_choice in ordered_codecs {
        info!(codec = %codec_choice, "starting codec measurement");
        let codec_dir = opts.output_dir.join(codec_choice.slug());
        if codec_dir.parent() != Some(opts.output_dir.as_path()) {
            bail!(
                "refusing to write outside output_dir: {}",
                codec_dir.display()
            );
        }

        let mut write_all_ms = Vec::with_capacity(opts.repeat);
        let mut last_rows = 0u64;
        for write_rep in 0..opts.repeat {
            if codec_dir.exists() {
                fs::remove_dir_all(&codec_dir).with_context(|| {
                    format!("cleaning codec dir {} before rewrite", codec_dir.display())
                })?;
            }
            let start = Instant::now();
            fs::create_dir_all(&codec_dir)?;
            let summary = codec::transcode_dataset(
                &opts.input_dir,
                &codec_dir,
                codec_choice,
                opts.max_rows,
                opts.batch_size,
                opts.max_row_group_size,
            )?;
            let elapsed_ms = ms_duration(start.elapsed());
            if summary.files_written == 0 || summary.rows_written == 0 {
                bail!("codec {codec_choice} wrote zero files or rows");
            }
            if write_rep > 0 && summary.rows_written != last_rows {
                bail!(
                    "codec {codec_choice} row count changed across writes: {} vs {}",
                    summary.rows_written,
                    last_rows
                );
            }
            last_rows = summary.rows_written;
            rows_per_transcode = last_rows;
            write_all_ms.push(elapsed_ms);
            info!(
                codec = %codec_choice,
                write_rep,
                ms = format_args!("{elapsed_ms:.1}"),
                rows = last_rows,
                "transcode repetition complete"
            );
        }

        let verified_files = codec::verify_dataset_codec(&codec_dir, codec_choice)?;
        let paths = codec::list_parquet_files(&codec_dir)?;
        let file_size_bytes = codec::parquet_directory_bytes(&codec_dir)?;
        let column_uncomp_bytes = codec::uncompressed_column_bytes(&paths)?;

        // Fresh context per codec; table registration happens before query timing.
        let ctx = SessionContext::new();
        engine::register_parquet(&ctx, "events", &codec_dir.to_string_lossy()).await?;
        let group_by = measure_workload(
            &ctx,
            "group_by",
            &opts.group_by_sql,
            opts.warmup_runs,
            opts.repeat,
        )
        .await?;
        let selective = measure_workload(
            &ctx,
            "selective",
            &opts.selective_sql,
            opts.warmup_runs,
            opts.repeat,
        )
        .await?;

        if codec_choice == Codec::Uncompressed {
            uncompressed_file_size_bytes = file_size_bytes;
            if group_by.rows_returned == 0 {
                bail!("group-by workload returned zero rows on uncompressed baseline");
            }
            baseline_group = Some(group_by.canonical_result.clone());
            baseline_selective = Some(selective.canonical_result.clone());
        } else {
            if baseline_group.as_ref() != Some(&group_by.canonical_result) {
                bail!("group-by exact result mismatch for codec {codec_choice} vs uncompressed");
            }
            if baseline_selective.as_ref() != Some(&selective.canonical_result) {
                bail!(
                    "selective query exact result mismatch for codec {codec_choice} vs uncompressed"
                );
            }
        }

        let (write_min_ms, write_max_ms) = range_of(&write_all_ms);
        measurements.push(CodecMeasurement {
            codec: codec_choice,
            files: verified_files,
            rows_written: last_rows,
            file_size_bytes,
            compression_ratio: uncompressed_file_size_bytes as f64 / file_size_bytes as f64,
            uncompressed_column_bytes: column_uncomp_bytes,
            write_median_ms: median(&write_all_ms),
            write_all_ms,
            write_min_ms,
            write_max_ms,
            group_by,
            selective,
        });
    }

    Ok(BenchReport {
        generated_at_utc: Utc::now().to_rfc3339(),
        dataset_label: opts.dataset_label.clone(),
        dataset_notes: opts.dataset_notes.clone(),
        input_dir: opts.input_dir.display().to_string(),
        source_files: source_files
            .iter()
            .filter_map(|p| p.file_name())
            .map(|n| n.to_string_lossy().into_owned())
            .collect(),
        source_size_bytes,
        input_schema,
        rows_per_transcode,
        repeat: opts.repeat,
        warmup_runs: opts.warmup_runs,
        batch_size: opts.batch_size,
        max_row_group_size: opts.max_row_group_size,
        max_rows_limit: opts.max_rows,
        group_by_sql: opts.group_by_sql.clone(),
        selective_sql: opts.selective_sql.clone(),
        uncompressed_file_size_bytes,
        environment: collect_environment(),
        codecs: measurements,
    })
}

/// Write a benchmark report as pretty JSON (creating parent directories as needed).
pub fn write_json_report(report: &BenchReport, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(report)?;
    fs::write(path, format!("{json}\n"))?;
    Ok(())
}

fn escape_md(text: &str) -> String {
    text.replace('|', "\\|").replace('\n', " ")
}

fn render_table_and_details(report: &BenchReport, out: &mut String) {
    out.push_str("| Codec | Parquet bytes | Size (MiB) | Ratio vs uncompressed | Column uncompressed (MiB) | Write median ms (min–max) | Group-by median ms | Selective median ms |\n");
    out.push_str("|---|---:|---:|---:|---:|---:|---:|---:|\n");
    for m in &report.codecs {
        out.push_str(&format!(
            "| `{}` | {} | {:.2} | {:.3}× | {:.2} | {:.1} ({:.1}–{:.1}) | {:.1} | {:.1} |\n",
            m.codec,
            m.file_size_bytes,
            m.file_size_bytes as f64 / 1_048_576.0,
            m.compression_ratio,
            m.uncompressed_column_bytes as f64 / 1_048_576.0,
            m.write_median_ms,
            m.write_min_ms,
            m.write_max_ms,
            m.group_by.median_ms,
            m.selective.median_ms,
        ));
    }

    out.push_str("\nQuery latency spread and row counts:\n\n");
    out.push_str("| Codec | Group-by ms (min–max, N runs) | Group-by rows | Selective ms (min–max, N runs) | Selective rows |\n");
    out.push_str("|---|---|---:|---|---:|\n");
    for m in &report.codecs {
        out.push_str(&format!(
            "| `{}` | {:.1} ({:.1}–{:.1}) | {} | {:.1} ({:.1}–{:.1}) | {} |\n",
            m.codec,
            m.group_by.median_ms,
            m.group_by.min_ms,
            m.group_by.max_ms,
            m.group_by.rows_returned,
            m.selective.median_ms,
            m.selective.min_ms,
            m.selective.max_ms,
            m.selective.rows_returned,
        ));
    }

    out.push_str("\nExact-match verification: all codecs returned byte-identical canonical rows to the `uncompressed` baseline (strings cast from Utf8View/Dictionary to Utf8, rows sorted). Sample of verified baseline results:\n\n");
    for wl in [&report.codecs[0].group_by, &report.codecs[0].selective] {
        out.push_str(&format!(
            "- `{}` ({} rows total):\n",
            escape_md(&wl.sql),
            wl.rows_returned
        ));
        for row in wl.canonical_result.iter().take(8) {
            out.push_str(&format!("  - `[{}]`\n", escape_md(&row.join("`, `"))));
        }
    }

    out.push_str("\n<details><summary>Raw timed repetitions (milliseconds)</summary>\n\n");
    for m in &report.codecs {
        out.push_str(&format!(
            "- `{}` write: {:?}; group-by: {:?}; selective: {:?}; mean warmup ms: group-by {:.1}, selective {:.1}\n",
            m.codec,
            m.write_all_ms.iter().map(|v| (v * 10.0).round() / 10.0).collect::<Vec<_>>(),
            m.group_by.all_ms.iter().map(|v| (v * 10.0).round() / 10.0).collect::<Vec<_>>(),
            m.selective.all_ms.iter().map(|v| (v * 10.0).round() / 10.0).collect::<Vec<_>>(),
            m.group_by.warmup_mean_ms,
            m.selective.warmup_mean_ms,
        ));
    }
    out.push_str("\n</details>\n");
}

/// Render a markdown report; when `append` is true, render a dataset section for appending.
pub fn render_markdown(report: &BenchReport, append: bool) -> String {
    let mut out = String::new();
    if append {
        out.push_str(&format!(
            "\n---\n\n## Synthetic / additional dataset: {}\n\n",
            escape_md(&report.dataset_label)
        ));
    } else {
        out.push_str("# PERF — Parquet storage & compression laboratory\n\n");
        out.push_str("All numbers below come from live `compress-bench` runs on this machine (generated directly from the run JSON).\n\n");
    }

    out.push_str(&format!(
        "**Dataset:** {}  \n",
        escape_md(&report.dataset_label)
    ));
    out.push_str(&format!(
        "**Description:** {}  \n",
        escape_md(&report.dataset_notes)
    ));
    out.push_str(&format!(
        "**Generated (UTC):** {}  \n",
        report.generated_at_utc
    ));
    out.push_str(&format!(
        "**Input:** `{}` ({} file(s): {}, {:.2} MiB on disk)\n\n",
        escape_md(&report.input_dir),
        report.source_files.len(),
        escape_md(&report.source_files.join(", ")),
        report.source_size_bytes as f64 / 1_048_576.0
    ));
    out.push_str(&format!(
        "**Schema:** `{}`\n\n",
        escape_md(&report.input_schema)
    ));

    if append {
        out.push_str(&format!(
            "Rows per transcode: **{}**{}; timed repetitions **N = {}**, untimed warmups per workload **{}**; machine: {} cores, build profile `{}`.\n\n",
            report.rows_per_transcode,
            report
                .max_rows_limit
                .map(|m| format!(" (prefix subset cap {m})"))
                .unwrap_or_default(),
            report.repeat,
            report.warmup_runs,
            report.environment.available_cores,
            report.environment.build_profile,
        ));
        out.push_str("Fixed workloads:\n");
        out.push_str(&format!(
            "- Group-by: `{}`\n",
            escape_md(&report.group_by_sql)
        ));
        out.push_str(&format!(
            "- Selective: `{}`\n\n",
            escape_md(&report.selective_sql)
        ));
        render_table_and_details(report, &mut out);
        return out;
    }

    let env = &report.environment;
    out.push_str("## Methodology & environment\n\n");
    out.push_str(&format!(
        "- **Machine:** {} logical cores available, CPU `{}`, {:.1} GiB RAM, OS `{}/{}`; binary built in `{}` profile (Arrow 54.3 / Parquet 54.3 / DataFusion 46).\n",
        env.available_cores,
        escape_md(&env.cpu_model),
        env.memory_total_gib,
        escape_md(&env.os),
        escape_md(&env.arch),
        env.build_profile
    ));
    out.push_str(&format!(
        "- **System 1-minute load average at report end:** `{}` (host may run other jobs; check concurrent load when comparing runs).\n",
        escape_md(&env.loadavg_1m_at_end)
    ));
    out.push_str(&format!(
        "- **Rows per transcode pass:** {} across {} files{}; transcoder batch size {}, maximum row-group size {} rows.\n",
        report.rows_per_transcode,
        report.source_files.len(),
        report
            .max_rows_limit
            .map(|m| format!(" (prefix subset capped at `--max-rows {m}`)"))
            .unwrap_or_else(|| " (full input dataset, no row cap)".to_string()),
        report.batch_size,
        report.max_row_group_size
    ));
    out.push_str("- **Write wall time:** measured with `Instant::now()` around creating an empty `<codec>` directory, reading source Parquet through Arrow's reader, encoding/compressing with `ArrowWriter`, and `close()` (footer write + fsync-less file close). Directory is deleted before every repetition. Medians of N timed writes are reported; final repetition's files are retained.\n");
    out.push_str(&format!(
        "- **Query wall time:** fresh DataFusion `SessionContext` per codec with `ListingTable` registered on the retained directory (registration outside timing). Per workload, {} untimed warmup run(s) execute first; then **N = {}** timed runs of `ctx.sql(sql).await?.collect().await?` (includes planning + execution + collect). Medians are reported alongside min–max and all raw repetitions.\n",
        report.warmup_runs, report.repeat
    ));
    out.push_str("- **Cache state:** local disk + OS page cache. Because inputs are read and outputs are rewritten N times before querying and warmups run before timed queries, timings reflect warm page-cache scan/decode/plan/execute cost, not cold-storage fetch cost. No S3/object store is involved.\n");
    out.push_str("- **Compression ratio:** `uncompressed Parquet file size / codec Parquet file size`, where numerator is the total on-disk bytes of the `uncompressed` codec output produced by the same ArrowWriter settings (per prompt definition). Uncompressed column-chunk payload bytes from Parquet metadata are also tabulated. All files' column-chunk codecs are verified against Parquet footer metadata.\n");
    out.push_str("- **Codec setting details:** `lz4_raw` uses `parquet::basic::Compression::LZ4_RAW` (raw LZ4 block format, not deprecated framed/Hadoop `LZ4`); `zstd1` and `zstd9` use `Compression::ZSTD(ZstdLevel::try_new(1/9))`. Parquet file metadata persists only the codec family (`ZSTD`), not the level — zstd9 footers read back as `ZSTD(ZstdLevel(1))`, so footer verification matches codec family while writer properties set the level.\n");
    out.push_str("- **Correctness gate during benchmark:** for each codec and each workload, canonicalized result rows must equal the uncompressed baseline exactly (any difference aborts the run). Same determinism check across timed repetitions within a codec.\n\n");

    out.push_str("## Fixed SQL workloads\n\n");
    out.push_str(&format!(
        "1. Full-scan aggregate (`group_by`): `{}`\n",
        escape_md(&report.group_by_sql)
    ));
    out.push_str(&format!(
        "2. Selective predicate (`selective`): `{}` — on the reference generator data, `category` is clustered into blocks, so row-group min/max statistics prune non-matching row groups.\n\n",
        escape_md(&report.selective_sql)
    ));

    out.push_str(&format!(
        "## Results — {}\n\n",
        escape_md(&report.dataset_label)
    ));
    render_table_and_details(report, &mut out);
    out
}

/// Write a markdown report to `path`, appending a dataset section if `append` is true.
pub fn write_markdown_report(report: &BenchReport, path: &Path, append: bool) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let content = render_markdown(report, append);
    if append && path.exists() {
        let mut file = OpenOptions::new().append(true).open(path)?;
        file.write_all(content.as_bytes())?;
    } else {
        fs::write(path, content)?;
    }
    Ok(())
}

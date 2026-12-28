//! `parquet-codec-lab` CLI: `compress-bench`, `query --codec ...`, and synthetic generation.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use datafusion::execution::context::SessionContext;
use parquet_codec_lab::bench::{self, BenchOptions, DEFAULT_GROUP_BY_SQL, DEFAULT_SELECTIVE_SQL};
use parquet_codec_lab::{codec, datagen, engine, observability, synthetic};

#[derive(Parser)]
#[command(
    name = "parquet-codec-lab",
    about = "Parquet codec laboratory: quantify codec compression, write time, and SQL scan latency on DataFusion"
)]
struct Cli {
    /// Emit JSON tracing logs instead of text logs on stderr.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Re-encode a Parquet dataset into each codec and measure size, write time, and SQL latency.
    CompressBench {
        /// Source Parquet file or directory (default `data`, symlinked to the sibling reference dataset).
        #[arg(long, default_value = "data")]
        input: PathBuf,
        /// Root output directory; codec outputs go under `<output-dir>/<codec>/`.
        #[arg(long, default_value = "target/codec-bench")]
        output_dir: PathBuf,
        /// Markdown report destination (`docs/PERF.md` by default).
        #[arg(long, default_value = "docs/PERF.md")]
        report: PathBuf,
        /// Optional path to also save the raw structured results as JSON.
        #[arg(long)]
        json_out: Option<PathBuf>,
        /// Append a new dataset section to an existing markdown report instead of replacing it.
        #[arg(long)]
        append: bool,
        /// Number of timed repetitions for writes and queries; medians are reported (default N=5).
        #[arg(long, default_value_t = 5)]
        repeat: usize,
        /// Untimed warmup queries per workload before timed runs (default 1).
        #[arg(long, default_value_t = 1)]
        warmup: usize,
        /// Only transcode a prefix of at most this many rows (documented subset).
        #[arg(long)]
        max_rows: Option<usize>,
        /// Comma-separated codecs to test (`uncompressed` is always included first as baseline).
        #[arg(
            long,
            value_delimiter = ',',
            default_value = "uncompressed,snappy,lz4_raw,zstd1,zstd9"
        )]
        codecs: Vec<codec::Codec>,
        /// Generate a synthetic source dataset with this profile instead of reading `--input`.
        #[arg(long)]
        synthetic: Option<synthetic::Profile>,
        /// Row count for `--synthetic` generation.
        #[arg(long, default_value_t = 1_000_000)]
        synthetic_rows: usize,
        /// File count for `--synthetic` generation.
        #[arg(long, default_value_t = 4)]
        synthetic_files: usize,
        /// Deterministic RNG seed for `--synthetic`.
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Full-scan group-by SQL (use table name `events`).
        #[arg(long, default_value = DEFAULT_GROUP_BY_SQL)]
        group_by_sql: String,
        /// Selective predicate SQL (use table name `events`).
        #[arg(long, default_value = DEFAULT_SELECTIVE_SQL)]
        selective_sql: String,
    },
    /// Query a codec-produced Parquet directory, verifying its on-disk codec metadata first.
    Query {
        /// Codec to read: uncompressed | snappy | lz4_raw | zstd1 | zstd9.
        #[arg(long)]
        codec: codec::Codec,
        /// Root directory containing `<codec>/` subdirectories, or a direct codec Parquet directory.
        #[arg(long, default_value = "target/codec-bench")]
        data_dir: PathBuf,
        /// SQL query to execute against the registered table.
        #[arg(long, default_value = DEFAULT_GROUP_BY_SQL)]
        sql: String,
        /// Table name to register the Parquet directory under.
        #[arg(long, default_value = "events")]
        table: String,
        /// Number of timed repetitions after one untimed warmup.
        #[arg(long, default_value_t = 3)]
        repeat: usize,
    },
    /// Generate a synthetic repeating / high-entropy / skewed dataset with a chosen codec.
    GenerateSynthetic {
        /// Distribution profile: repeating | high_entropy | skewed.
        #[arg(long, value_parser = ["repeating", "high_entropy", "skewed"])]
        profile: String,
        /// Total rows to generate.
        #[arg(long, default_value_t = 1_000_000)]
        rows: usize,
        /// Number of Parquet files to write.
        #[arg(long, default_value_t = 4)]
        files: usize,
        /// Destination directory.
        #[arg(long, default_value = "synthetic-data")]
        out_dir: PathBuf,
        /// Compression codec used when writing these files.
        #[arg(long, default_value = "uncompressed")]
        codec: codec::Codec,
        /// Deterministic RNG seed.
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
    /// Generate the original clustered reference-style event dataset locally (never through symlinks).
    Datagen {
        /// Total row count.
        #[arg(long, default_value_t = 6_000_000)]
        rows: usize,
        /// Number of Parquet files.
        #[arg(long, default_value_t = 4)]
        files: usize,
        /// Output directory (refuses symlinked output dirs so sibling data cannot be overwritten).
        #[arg(long, default_value = "local-reference-data")]
        out_dir: PathBuf,
        /// Also upload to S3 (requires S3_* env settings).
        #[arg(long)]
        upload: bool,
    },
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Error: {e:#}");
        std::process::exit(1);
    }
}

fn has_direct_parquet(dir: &Path) -> Result<bool> {
    if !dir.is_dir() {
        return Ok(false);
    }
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_file()
            && path
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("parquet"))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn resolve_codec_dir(data_dir: &Path, codec: codec::Codec) -> Result<PathBuf> {
    let nested = data_dir.join(codec.slug());
    if nested.is_dir() {
        return Ok(nested);
    }
    if has_direct_parquet(data_dir)? {
        return Ok(data_dir.to_path_buf());
    }
    bail!(
        "no codec directory found for '{}' at {} (expected <data-dir>/<codec>/ or a direct Parquet directory)",
        codec,
        data_dir.display()
    )
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    observability::init_tracing(cli.json)?;

    match cli.command {
        Command::CompressBench {
            input,
            output_dir,
            report,
            json_out,
            append,
            repeat,
            warmup,
            max_rows,
            codecs,
            synthetic: synthetic_profile,
            synthetic_rows,
            synthetic_files,
            seed,
            group_by_sql,
            selective_sql,
        } => {
            let (source_dir, label, notes) = if let Some(profile) = synthetic_profile {
                let synth_dir = output_dir.join(format!("source-{}", profile.slug()));
                if synth_dir.parent() != Some(output_dir.as_path()) {
                    bail!("refusing synthetic source path outside output_dir");
                }
                if synth_dir.exists() {
                    std::fs::remove_dir_all(&synth_dir)?;
                }
                let paths = synthetic::generate_synthetic(
                    profile,
                    synthetic_rows,
                    synthetic_files,
                    &synth_dir,
                    codec::Codec::Uncompressed,
                    seed,
                )?;
                println!(
                    "generated synthetic {} source: {} rows in {} files under {}",
                    profile,
                    synthetic_rows,
                    paths.len(),
                    synth_dir.display()
                );
                (
                    synth_dir,
                    format!(
                        "synthetic {} ({} rows, {} files)",
                        profile,
                        synthetic_rows,
                        paths.len()
                    ),
                    profile.description().to_string(),
                )
            } else {
                (
                    input.clone(),
                    format!("Parquet input `{}`", input.display()),
                    "Re-encoded reference/source Parquet files with identical Arrow schema and max row-group size 1,000,000. category is clustered in blocks in the reference dataset, so the selective category predicate benefits from row-group pruning.".to_string(),
                )
            };

            let opts = BenchOptions {
                input_dir: source_dir,
                output_dir: output_dir.clone(),
                dataset_label: label,
                dataset_notes: notes,
                repeat,
                warmup_runs: warmup,
                max_rows,
                codecs,
                batch_size: 65_536,
                max_row_group_size: 1_000_000,
                group_by_sql,
                selective_sql,
            };
            let report_data = bench::run_compress_bench(&opts).await?;
            if let Some(json_path) = &json_out {
                bench::write_json_report(&report_data, json_path)?;
                println!("wrote JSON results: {}", json_path.display());
            }
            bench::write_markdown_report(&report_data, &report, append)?;
            println!(
                "wrote markdown report: {} (append={})",
                report.display(),
                append
            );

            println!("\nCodec summary (N={}, warmups={}):", repeat, warmup);
            for m in &report_data.codecs {
                println!(
                    "  {:<13} size={:>10} B ratio={:.3}x write_med={:.1} ms group_by_med={:.1} ms selective_med={:.1} ms",
                    m.codec.to_string(),
                    m.file_size_bytes,
                    m.compression_ratio,
                    m.write_median_ms,
                    m.group_by.median_ms,
                    m.selective.median_ms
                );
            }
        }
        Command::Query {
            codec: codec_choice,
            data_dir,
            sql,
            table,
            repeat,
        } => {
            if repeat == 0 {
                bail!("--repeat must be at least 1");
            }
            let dir = resolve_codec_dir(&data_dir, codec_choice)?;
            let files = codec::verify_dataset_codec(&dir, codec_choice)?;
            let location = dir
                .canonicalize()
                .with_context(|| format!("canonicalizing {}", dir.display()))?;
            let ctx = SessionContext::new();
            engine::register_parquet(&ctx, &table, &location.to_string_lossy()).await?;

            let (_, warmup_elapsed) = engine::run_query(&ctx, &sql).await?;
            let mut times = Vec::with_capacity(repeat);
            let mut last_batches = Vec::new();
            for i in 0..repeat {
                let (batches, elapsed) = engine::run_query(&ctx, &sql).await?;
                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                println!(
                    "run #{i}: rows={} elapsed={:.2} ms",
                    rows,
                    elapsed.as_secs_f64() * 1_000.0
                );
                times.push(elapsed.as_secs_f64() * 1_000.0);
                last_batches = batches;
            }
            times.sort_by(f64::total_cmp);
            let median = times[times.len() / 2];
            println!(
                "codec={} dir={} verified_files={} warmup={:.2} ms median={:.2} ms repeat={}",
                codec_choice,
                dir.display(),
                files,
                warmup_elapsed.as_secs_f64() * 1_000.0,
                median,
                repeat
            );
            if last_batches.iter().map(|b| b.num_rows()).sum::<usize>() <= 50 {
                datafusion::arrow::util::pretty::print_batches(&last_batches)?;
            }
        }
        Command::GenerateSynthetic {
            profile,
            rows,
            files,
            out_dir,
            codec: codec_choice,
            seed,
        } => {
            let profile: synthetic::Profile = profile.parse()?;
            if out_dir.is_symlink() {
                bail!(
                    "refusing to write synthetic data through symlink {}",
                    out_dir.display()
                );
            }
            let paths =
                synthetic::generate_synthetic(profile, rows, files, &out_dir, codec_choice, seed)?;
            let mut total = 0u64;
            for p in &paths {
                let size = std::fs::metadata(p)?.len();
                total += size;
                println!("  {} ({:.2} MiB)", p.display(), size as f64 / 1_048_576.0);
            }
            println!(
                "wrote {} file(s), {} bytes ({:.2} MiB), profile={}, codec={}",
                paths.len(),
                total,
                total as f64 / 1_048_576.0,
                profile,
                codec_choice
            );
        }
        Command::Datagen {
            rows,
            files,
            out_dir,
            upload,
        } => {
            if out_dir.is_symlink() {
                bail!(
                    "refusing to write datagen through symlink {}",
                    out_dir.display()
                );
            }
            let cfg = engine::StoreConfig::from_env();
            let paths = datagen::generate(rows, files, &out_dir, upload.then_some(&cfg)).await?;
            println!("wrote {} file(s):", paths.len());
            for p in &paths {
                let size = std::fs::metadata(p)?.len();
                println!("  {} ({:.2} MiB)", p.display(), size as f64 / 1_048_576.0);
            }
        }
    }
    Ok(())
}

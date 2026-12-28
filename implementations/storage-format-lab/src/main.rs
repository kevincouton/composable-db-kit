//! CLI entry point for `storage-format-lab`.
//!
//! Subcommands:
//! - `bench`: convert a source Parquet slice into Parquet/Avro/IPC variants and
//!   measure size + median query latency (`--json` for JSON output).
//! - `query`: run one SQL query against a chosen format's directory.

use anyhow::{Context, Result};
use arrow::array::Array;
use arrow::compute::cast;
use arrow::datatypes::DataType;
use clap::{Parser, Subcommand};
use serde_json::{json, Map, Value as JsonValue};
use std::path::PathBuf;
use storage_format_lab::bench::{run_benchmark, BenchConfig};
use storage_format_lab::engine::{
    build_context, default_target_partitions, register_table, run_query, TableFormat,
};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "storage-format-lab",
    about = "Parquet vs Avro OCF vs Arrow IPC format and layout shootout on DataFusion 46"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Convert source Parquet data into formats/codecs and benchmark them.
    Bench {
        /// Source directory of Parquet files (lakehouse-sql-node reference data).
        #[arg(long, default_value = "../lakehouse-sql-node/data")]
        source: PathBuf,
        /// Root output directory for generated `<format>-<codec>` subdirectories.
        #[arg(long, default_value = "target/storage-format-lab")]
        work_dir: PathBuf,
        /// Comma-separated formats to benchmark (parquet,avro,ipc).
        #[arg(long, default_value = "parquet,avro,ipc", value_delimiter = ',')]
        formats: Vec<TableFormat>,
        /// Comma-separated codecs: snappy,zstd,none,deflate (Avro also supports null).
        #[arg(
            long,
            default_value = "snappy,zstd,none,deflate",
            value_delimiter = ','
        )]
        codecs: Vec<String>,
        /// Maximum source rows to convert (0 = all rows in source).
        #[arg(long, default_value_t = 2_000_000)]
        rows: usize,
        /// Number of data files per format directory.
        #[arg(long, default_value_t = 4)]
        files: usize,
        /// Measured runs per query (median reported).
        #[arg(long, default_value_t = 5)]
        runs: usize,
        /// Unmeasured warmup runs per query.
        #[arg(long, default_value_t = 1)]
        warmups: usize,
        /// SQL table name used in bench queries.
        #[arg(long, default_value = "events")]
        table: String,
        /// DataFusion target partitions.
        #[arg(long, default_value_t = default_target_partitions())]
        target_partitions: usize,
        /// Print JSON report instead of Markdown tables.
        #[arg(long, default_value_t = false)]
        json: bool,
        /// Optionally also write the rendered report to this file.
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Run a single SQL query against a registered format directory.
    Query {
        /// Storage format: parquet | avro | ipc.
        #[arg(long, value_enum)]
        format: TableFormat,
        /// Explicit directory containing the format's data files.
        #[arg(long)]
        path: Option<PathBuf>,
        /// Codec label used to locate `<work-dir>/<format>-<codec>` (defaults:
        /// parquet=snappy, avro=null, ipc=none).
        #[arg(long)]
        codec: Option<String>,
        /// Root directory used when `--path` is omitted.
        #[arg(long, default_value = "target/storage-format-lab")]
        work_dir: PathBuf,
        /// SQL table name.
        #[arg(long, default_value = "events")]
        table: String,
        /// SQL query to run.
        #[arg(long)]
        sql: String,
        /// DataFusion target partitions.
        #[arg(long, default_value_t = default_target_partitions())]
        target_partitions: usize,
        /// Print JSON result rows and timing instead of tab-separated text.
        #[arg(long, default_value_t = false)]
        json: bool,
    },
}

fn batch_to_json_rows(batches: &[arrow::record_batch::RecordBatch]) -> Result<Vec<JsonValue>> {
    let mut rows = Vec::new();
    for batch in batches {
        let cols: Vec<_> = batch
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
            .collect::<Result<Vec<_>>>()?;
        for r in 0..batch.num_rows() {
            let mut obj = Map::new();
            for (i, field) in batch.schema().fields().iter().enumerate() {
                let col = &cols[i];
                let v = if col.is_null(r) {
                    JsonValue::Null
                } else {
                    match col.data_type() {
                        DataType::Int64 => {
                            json!(col
                                .as_any()
                                .downcast_ref::<arrow::array::Int64Array>()
                                .context("Int64Array downcast")?
                                .value(r))
                        }
                        DataType::Int32 => {
                            json!(col
                                .as_any()
                                .downcast_ref::<arrow::array::Int32Array>()
                                .context("Int32Array downcast")?
                                .value(r))
                        }
                        DataType::Float64 => {
                            json!(col
                                .as_any()
                                .downcast_ref::<arrow::array::Float64Array>()
                                .context("Float64Array downcast")?
                                .value(r))
                        }
                        DataType::Utf8 => {
                            json!(col
                                .as_any()
                                .downcast_ref::<arrow::array::StringArray>()
                                .context("StringArray downcast")?
                                .value(r))
                        }
                        _ => json!(arrow::util::display::array_value_to_string(
                            col.as_ref(),
                            r
                        )?),
                    }
                };
                obj.insert(field.name().clone(), v);
            }
            rows.push(JsonValue::Object(obj));
        }
    }
    Ok(rows)
}

fn print_tsv(batches: &[arrow::record_batch::RecordBatch]) -> Result<()> {
    for batch in batches {
        for i in 0..batch.num_columns() {
            if i > 0 {
                print!("\t");
            }
            print!("{}", batch.schema().field(i).name());
        }
        println!();
        for r in 0..batch.num_rows() {
            for c in 0..batch.num_columns() {
                if c > 0 {
                    print!("\t");
                }
                let col = batch.column(c);
                if col.is_null(r) {
                    print!("NULL");
                } else {
                    print!(
                        "{}",
                        arrow::util::display::array_value_to_string(col.as_ref(), r)?
                    );
                }
            }
            println!();
        }
    }
    Ok(())
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();

    match cli.command {
        Command::Bench {
            source,
            work_dir,
            formats,
            codecs,
            rows,
            files,
            runs,
            warmups,
            table,
            target_partitions,
            json,
            output,
        } => {
            let cfg = BenchConfig {
                source_dir: source,
                work_dir,
                formats,
                codecs,
                max_rows: rows,
                files,
                runs,
                warmups,
                table,
                target_partitions,
            };
            let report = run_benchmark(&cfg).await?;
            let rendered = if json {
                serde_json::to_string_pretty(&report)?
            } else {
                report.to_markdown()
            };
            if let Some(path) = output {
                std::fs::write(&path, &rendered)
                    .with_context(|| format!("writing report to {}", path.display()))?;
            }
            println!("{rendered}");
        }
        Command::Query {
            format,
            path,
            codec,
            work_dir,
            table,
            sql,
            target_partitions,
            json,
        } => {
            let dir = match path {
                Some(p) => p,
                None => {
                    let default_codec = match format {
                        TableFormat::Parquet => "snappy",
                        TableFormat::Avro => "null",
                        TableFormat::Ipc => "none",
                    };
                    work_dir.join(format!(
                        "{}-{}",
                        format,
                        codec.unwrap_or_else(|| default_codec.to_string())
                    ))
                }
            };
            let ctx = build_context(target_partitions);
            let loc = dir
                .to_str()
                .context("non-UTF8 query data directory")?
                .to_string();
            register_table(&ctx, &table, &loc, format).await?;
            let (batches, elapsed) = run_query(&ctx, &sql).await?;
            let elapsed_ms = elapsed.as_secs_f64() * 1000.0;
            if json {
                let rows = batch_to_json_rows(&batches)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "format": format.to_string(),
                        "dir": dir,
                        "elapsed_ms": elapsed_ms,
                        "row_count": rows.len(),
                        "rows": rows,
                    }))?
                );
            } else {
                println!(
                    "# format={} dir={} elapsed_ms={:.3} result_batches={}",
                    format,
                    dir.display(),
                    elapsed_ms,
                    batches.len()
                );
                print_tsv(&batches)?;
            }
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Error: {e:#}");
        std::process::exit(1);
    }
}

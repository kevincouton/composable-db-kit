//! streaming-hybrid CLI: drive the freshness dial by hand.
//!
//!   streaming-hybrid --data-dir data ingest --rows 100000
//!   streaming-hybrid --data-dir data query --sql "SELECT COUNT(*) FROM events"
//!   streaming-hybrid --data-dir data flush
//!   streaming-hybrid --data-dir data status
//!
//! Note: the hot buffer is in-memory and per-process. Run the full
//! ingest -> query -> flush -> query loop in one process (library API,
//! `cargo test`, or `cargo run --example full_loop`) to see both tiers hot.

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use streaming_hybrid::engine::{HybridEngine, TABLE_NAME};
use streaming_hybrid::observability;

#[derive(Parser)]
#[command(
    name = "streaming-hybrid",
    about = "Hybrid streaming table: hot Arrow batches + cold Parquet, one SQL surface (DataFusion)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,

    /// Cold tier directory (Parquet files land here on flush).
    #[arg(
        long,
        env = "STREAMING_HYBRID_DATA_DIR",
        default_value = "data",
        global = true
    )]
    data_dir: PathBuf,
    /// JSON log lines instead of text.
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Generate N synthetic events and append them to the hot buffer.
    Ingest {
        #[arg(long, default_value_t = 100_000)]
        rows: usize,
    },
    /// Write the hot buffer as a new time-stamped Parquet file into the cold dir.
    Flush,
    /// Run a SQL query against the hybrid `events` table and print results + timing.
    Query {
        /// SQL to execute; the table name is `events`.
        #[arg(long)]
        sql: String,
    },
    /// Print hot row count and cold file inventory.
    Status,
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Error: {e:#}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    observability::init_tracing(cli.json)?;

    let engine = HybridEngine::open(&cli.data_dir).await?;

    match cli.command {
        Command::Ingest { rows } => {
            let appended = engine.ingest(rows).await?;
            println!("ingested {appended} rows into hot buffer (volatile, per-process)");
        }
        Command::Flush => match engine.flush().await? {
            Some((path, rows)) => println!("flushed {rows} rows -> {}", path.display()),
            None => println!("hot buffer empty, nothing to flush"),
        },
        Command::Query { sql } => {
            let (batches, elapsed) = engine.query(&sql).await?;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            println!("[{TABLE_NAME}] rows={rows} elapsed={elapsed:.1?}");
            if rows <= 20 {
                datafusion::arrow::util::pretty::print_batches(&batches)?;
            }
        }
        Command::Status => {
            let s = engine.status().await;
            println!(
                "hot_rows={} cold_files={} cold_bytes={}",
                s.hot_rows, s.cold_files, s.cold_bytes
            );
        }
    }
    Ok(())
}

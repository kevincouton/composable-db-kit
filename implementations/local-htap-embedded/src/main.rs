//! CLI: thin shell over the HTAP engine.
//!
//! ```text
//! local-htap-embedded --data-dir DIR put KEY '{"seq":0,"qty":1,"price":2.5,"category":"a"}'
//! local-htap-embedded --data-dir DIR get KEY
//! local-htap-embedded --data-dir DIR load 100000        # bulk generated upserts
//! local-htap-embedded --data-dir DIR flush              # kv snapshot -> olap parquet
//! local-htap-embedded --data-dir DIR query 'SELECT COUNT(*) FROM htap'
//! local-htap-embedded --data-dir DIR status
//! ```

use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use local_htap_embedded::observability::init_tracing;
use local_htap_embedded::{HtapEngine, Row};

#[derive(Parser)]
#[command(
    name = "local-htap-embedded",
    about = "Embedded HTAP: fjall OLTP + Parquet/DataFusion OLAP"
)]
struct Cli {
    /// Directory holding the KV store (kv/) and OLAP Parquet mirror (olap/).
    #[arg(long, default_value = "./htap-data")]
    data_dir: std::path::PathBuf,
    /// Emit structured JSON logs instead of text.
    #[arg(long)]
    log_json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Insert or update one row (JSON payload) under KEY.
    Put {
        /// Key.
        key: String,
        /// Row payload as JSON: {"seq":0,"qty":1,"price":2.5,"category":"a"}.
        payload: String,
    },
    /// Bulk-load N generated rows through the real write path.
    Load {
        /// Number of rows.
        rows: usize,
    },
    /// Point get by key (served from fjall — read-your-writes).
    Get {
        /// Key.
        key: String,
    },
    /// Flush the KV snapshot to Parquet and register the OLAP mirror.
    Flush,
    /// Run a SQL query over the OLAP mirror (data as of last flush).
    Query {
        /// SQL statement.
        sql: String,
    },
    /// Print store status (kv keys, olap files).
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    init_tracing(cli.log_json)?;
    let engine = HtapEngine::open(&cli.data_dir).await?;
    let code = run(Arc::clone(&engine), cli.command).await?;
    engine.close()?;
    std::process::exit(code);
}

async fn run(engine: Arc<HtapEngine>, command: Command) -> Result<i32> {
    match command {
        Command::Put { key, payload } => {
            let row: Row = serde_json::from_str(&payload).context("payload is not a Row JSON")?;
            engine.put_row(&key, &row)?;
            println!("ok put {key}");
            Ok(0)
        }
        Command::Load { rows } => {
            let started = std::time::Instant::now();
            engine.load_generated(rows)?;
            println!("ok loaded {rows} rows in {:?}", started.elapsed());
            Ok(0)
        }
        Command::Get { key } => match engine.get_row(&key)? {
            Some(row) => {
                println!("{}", serde_json::to_string(&row)?);
                Ok(0)
            }
            None => {
                println!("not found: {key}");
                Ok(1)
            }
        },
        Command::Flush => {
            let info = engine.flush().await?;
            println!(
                "flushed {} rows -> {} ({} bytes)",
                info.rows,
                info.path.display(),
                info.bytes
            );
            Ok(0)
        }
        Command::Query { sql } => {
            let (batches, elapsed) = engine.query(&sql).await?;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            for batch in &batches {
                print_batch(batch)?;
            }
            println!("{rows} rows in {elapsed:?}");
            Ok(0)
        }
        Command::Status => {
            let status = engine.status()?;
            println!("kv_keys={}", status.kv_keys);
            println!("olap_files={}", status.olap_files);
            println!("olap_bytes={}", status.olap_bytes);
            Ok(0)
        }
    }
}

/// Print one batch as simple TSV lines (header + rows). Display-only path —
/// analytics consumers should use the engine API and canonicalize strings
/// (`arrow::compute::cast(col, &DataType::Utf8)`) before asserting.
fn print_batch(batch: &datafusion::arrow::record_batch::RecordBatch) -> Result<()> {
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

    let opts = FormatOptions::default();
    let schema = batch.schema();
    println!(
        "{}",
        schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>()
            .join("\t")
    );
    let formatters: Vec<ArrayFormatter<'_>> = batch
        .columns()
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
        .collect::<Result<_, _>>()?;
    for row in 0..batch.num_rows() {
        let cells: Vec<String> = formatters
            .iter()
            .map(|f| f.value(row).to_string())
            .collect();
        println!("{}", cells.join("\t"));
    }
    Ok(())
}

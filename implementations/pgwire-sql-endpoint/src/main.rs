//! pgwire-sql-endpoint CLI: serve Parquet tables over the Postgres wire protocol,
//! or run a query locally through the same engine path (no wire).
//!
//!   pgwire-sql-endpoint datagen --rows 600000 --files 2 --out-dir data
//!   pgwire-sql-endpoint serve --addr 127.0.0.1:5433 --table events --location data
//!   psql -h 127.0.0.1 -p 5433 -c "SELECT category, COUNT(*) FROM events GROUP BY category"
//!   pgwire-sql-endpoint query --table events --location data --sql "SELECT COUNT(*) FROM events"

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use pgwire_sql_endpoint::engine;
use pgwire_sql_endpoint::{datagen, observability, wire};

#[derive(Parser)]
#[command(
    name = "pgwire-sql-endpoint",
    about = "Postgres wire-protocol endpoint over Parquet tables (DataFusion + pgwire): psql/Metabase/DBeaver connect without a custom driver"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,

    /// JSON log lines instead of text.
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Generate deterministic Parquet event files locally (all supported wire types).
    Datagen {
        #[arg(long, default_value_t = 600_000)]
        rows: usize,
        #[arg(long, default_value_t = 2)]
        files: usize,
        #[arg(long, default_value = "data")]
        out_dir: PathBuf,
    },
    /// Serve registered Parquet tables over the Postgres wire protocol.
    Serve {
        /// Listen address for the pgwire endpoint.
        #[arg(long, default_value = "127.0.0.1:5433")]
        addr: std::net::SocketAddr,
        /// Table name(s) to register (repeatable, paired with --location).
        #[arg(long, required = true)]
        table: Vec<String>,
        /// Parquet location(s): local dir/file or s3:// URL (repeatable, paired with --table).
        #[arg(long, required = true)]
        location: Vec<String>,
    },
    /// Run a SQL query against a registered Parquet source and print results + timing.
    Query {
        /// SQL to execute; the table name must match --table.
        #[arg(long)]
        sql: String,
        /// Table name(s) to register (repeatable, paired with --location).
        #[arg(long, required = true)]
        table: Vec<String>,
        /// Parquet location(s): local dir/file or s3:// URL (repeatable, paired with --table).
        #[arg(long, required = true)]
        location: Vec<String>,
    },
}

/// Register table/location pairs into a fresh context. S3 locations pick up
/// credentials from the environment (S3_ENDPOINT, S3_BUCKET, S3_REGION,
/// AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY).
async fn build_registered(
    table: &[String],
    location: &[String],
) -> Result<datafusion::execution::context::SessionContext> {
    if table.len() != location.len() {
        bail!(
            "--table and --location must be given the same number of times (got {} vs {})",
            table.len(),
            location.len()
        );
    }
    let ctx = engine::build_context(location).await?;
    for (name, loc) in table.iter().zip(location.iter()) {
        engine::register_parquet(&ctx, name, loc).await?;
    }
    Ok(ctx)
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

    match cli.command {
        Command::Datagen {
            rows,
            files,
            out_dir,
        } => {
            let paths = datagen::generate(rows, files, &out_dir).await?;
            println!("wrote {} file(s):", paths.len());
            for p in &paths {
                let size = std::fs::metadata(p)?.len();
                println!("  {} ({:.1} MB)", p.display(), size as f64 / 1e6);
            }
        }
        Command::Serve {
            addr,
            table,
            location,
        } => {
            let ctx = build_registered(&table, &location).await?;
            // Runs forever; Ctrl-C or SIGTERM stops it.
            wire::serve(Arc::new(ctx), addr).await?;
        }
        Command::Query {
            sql,
            table,
            location,
        } => {
            let ctx = build_registered(&table, &location).await?;
            let (batches, elapsed) = engine::run_query(&ctx, &sql).await?;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            println!("rows={rows} elapsed={elapsed:.1?}");
            if rows <= 20 {
                datafusion::arrow::util::pretty::print_batches(&batches)?;
            }
        }
    }
    Ok(())
}

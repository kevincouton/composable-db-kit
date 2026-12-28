//! lakehouse-node CLI: prove the composable seams end to end.
//!
//!   lakehouse-node datagen --rows 6000000 --files 4 --upload
//!   lakehouse-node query --table events --source s3 --sql "SELECT COUNT(*) FROM events"
//!   lakehouse-node query --table events --source both --repeat 3 --sql "..."

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use lakehouse_node::engine::{self, StoreConfig};
use lakehouse_node::{datagen, observability};

#[derive(Parser)]
#[command(
    name = "lakehouse-node",
    about = "Stateless SQL query node over Parquet on S3-compatible storage (DataFusion + object_store)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,

    /// S3-compatible endpoint (MinIO default).
    #[arg(
        long,
        env = "S3_ENDPOINT",
        default_value = "http://127.0.0.1:9000",
        global = true
    )]
    endpoint: String,
    #[arg(long, env = "S3_BUCKET", default_value = "lake", global = true)]
    bucket: String,
    #[arg(long, env = "S3_REGION", default_value = "us-east-1", global = true)]
    region: String,
    #[arg(long, env = "AWS_ACCESS_KEY_ID", global = true)]
    access_key: Option<String>,
    #[arg(long, env = "AWS_SECRET_ACCESS_KEY", global = true)]
    secret_key: Option<String>,
    /// JSON log lines instead of text.
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Generate clustered Parquet event files locally; optionally upload to the store.
    Datagen {
        #[arg(long, default_value_t = 6_000_000)]
        rows: usize,
        #[arg(long, default_value_t = 4)]
        files: usize,
        #[arg(long, default_value = "data")]
        out_dir: PathBuf,
        /// Also PUT files to s3://<bucket>/events/.
        #[arg(long)]
        upload: bool,
    },
    /// Run a SQL query against a registered Parquet source and print results + timing.
    Query {
        /// SQL to execute; the table name must match --table.
        #[arg(long)]
        sql: String,
        #[arg(long, default_value = "events")]
        table: String,
        /// s3 | local | both
        #[arg(long, default_value = "s3")]
        source: String,
        /// Repeat the query N times (warm-run measurement).
        #[arg(long, default_value_t = 1)]
        repeat: usize,
    },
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

    let cfg = StoreConfig {
        endpoint: cli.endpoint,
        bucket: cli.bucket,
        region: cli.region,
        access_key: cli.access_key,
        secret_key: cli.secret_key,
    };

    match cli.command {
        Command::Datagen {
            rows,
            files,
            out_dir,
            upload,
        } => {
            let paths = datagen::generate(rows, files, &out_dir, upload.then_some(&cfg)).await?;
            println!("wrote {} file(s):", paths.len());
            for p in &paths {
                let size = std::fs::metadata(p)?.len();
                println!("  {} ({:.1} MB)", p.display(), size as f64 / 1e6);
            }
        }
        Command::Query {
            sql,
            table,
            source,
            repeat,
        } => {
            let locations: Vec<(&str, String)> = match source.as_str() {
                "s3" => vec![("s3", format!("s3://{}/events/", cfg.bucket))],
                "local" => vec![("local", "data".to_string())],
                "both" => vec![
                    ("s3", format!("s3://{}/events/", cfg.bucket)),
                    ("local", "data".to_string()),
                ],
                other => anyhow::bail!("--source must be s3|local|both, got '{other}'"),
            };

            for (label, location) in locations {
                let ctx = engine::build_context(&cfg).await?;
                engine::register_parquet(&ctx, &table, &location).await?;
                for i in 0..repeat {
                    let (batches, elapsed) = engine::run_query(&ctx, &sql).await?;
                    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                    let coldwarm = if i == 0 { "cold" } else { "warm" };
                    println!(
                        "[{label} {coldwarm} #{i}] rows={rows} elapsed={:.1?}",
                        elapsed
                    );
                    if rows <= 20 {
                        datafusion::arrow::util::pretty::print_batches(&batches)?;
                    }
                }
            }
        }
    }
    Ok(())
}

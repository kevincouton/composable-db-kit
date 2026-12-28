//! avro-over-http CLI: serve an Avro/JSON SQL API, or run a single query directly.
//!
//! ```text
//! avro-over-http serve --addr 127.0.0.1:8182 --table events --location ./data
//! avro-over-http serve --table events --location ./avro-data --table-format avro
//! avro-over-http serve --table events --location s3://lake/events/
//! avro-over-http query --sql "SELECT COUNT(*) FROM events" --location ./data
//! avro-over-http query --sql "SELECT * FROM events" --format avro --location ./data > out.avro
//! ```

use std::time::Duration;

use anyhow::{Context, Result};
use axum::response::IntoResponse;
use clap::{Parser, Subcommand, ValueEnum};
use avro_over_http::engine::{self, EngineConfig, TableFormat};
use avro_over_http::http::{self, AppState};
use avro_over_http::observability;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliTableFormat {
    Parquet,
    Avro,
}

impl From<CliTableFormat> for TableFormat {
    fn from(f: CliTableFormat) -> Self {
        match f {
            CliTableFormat::Parquet => TableFormat::Parquet,
            CliTableFormat::Avro => TableFormat::Avro,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliOutputFormat {
    Json,
    Avro,
}

#[derive(Parser)]
#[command(
    name = "avro-over-http",
    about = "Avro-over-HTTP SQL API over a stateless DataFusion engine (Kafka/schema-registry taste, axum/tower)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,

    /// SQL table name exposed to queries.
    #[arg(
        long,
        env = "AVRO_OVER_HTTP_TABLE",
        default_value = "events",
        global = true
    )]
    table: String,
    /// Local directory or s3://<bucket>/<prefix> backing the table.
    /// (Option instead of clap-required: global args cannot be `required`.)
    #[arg(long, env = "AVRO_OVER_HTTP_LOCATION", global = true)]
    location: Option<String>,
    /// Physical file format of --location: a directory of .parquet or .avro files.
    #[arg(
        long,
        env = "AVRO_OVER_HTTP_TABLE_FORMAT",
        value_enum,
        default_value_t = CliTableFormat::Parquet,
        global = true
    )]
    table_format: CliTableFormat,
    /// Execution partitions for scans (default: physical cores).
    #[arg(long, env = "AVRO_OVER_HTTP_TARGET_PARTITIONS", global = true)]
    target_partitions: Option<usize>,
    /// GreedyMemoryPool cap in bytes. Default 1 GiB is conservative; kit docs
    /// advise ~half RAM for a dedicated node.
    #[arg(long, env = "AVRO_OVER_HTTP_MEMORY_POOL_BYTES", global = true)]
    memory_pool_bytes: Option<usize>,
    /// JSON log lines instead of text.
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum Command {
    /// Run the HTTP server.
    Serve {
        /// Listen address.
        #[arg(long, env = "AVRO_OVER_HTTP_ADDR", default_value = "127.0.0.1:8182")]
        addr: String,
        /// Global in-flight request cap; excess bursts get 503 (load shed).
        #[arg(long, env = "AVRO_OVER_HTTP_MAX_CONCURRENCY", default_value_t = 64)]
        max_concurrency: usize,
        /// Per-request timeout in seconds.
        #[arg(long, env = "AVRO_OVER_HTTP_TIMEOUT_SECS", default_value_t = 30)]
        timeout_secs: u64,
    },
    /// Run one read-only SQL query; print JSON (default) or raw Avro container bytes.
    Query {
        #[arg(long)]
        sql: String,
        #[arg(long)]
        max_rows: Option<usize>,
        /// Output encoding: json (pretty-printed) or avro (raw container bytes to stdout).
        #[arg(long, value_enum, default_value_t = CliOutputFormat::Json)]
        format: CliOutputFormat,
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

    let mut cfg = EngineConfig::new(
        cli.table,
        cli.location.as_deref().context("--location is required")?,
    );
    cfg.format = cli.table_format.into();
    if let Some(p) = cli.target_partitions {
        cfg.target_partitions = p;
    }
    if let Some(b) = cli.memory_pool_bytes {
        cfg.memory_pool_bytes = b;
    }

    let ctx = engine::build_context(&cfg).await?;
    engine::register_table(&ctx, &cfg.table, &cfg.location, cfg.format).await?;

    match cli.command {
        Command::Serve {
            addr,
            max_concurrency,
            timeout_secs,
        } => {
            let state = AppState { ctx };
            let app = http::build_router(state, max_concurrency, Duration::from_secs(timeout_secs));
            let listener = tokio::net::TcpListener::bind(&addr).await?;
            tracing::info!(%addr, %max_concurrency, %timeout_secs, table = %cfg.table, location = %cfg.location, format = ?cfg.format, "avro-over-http listening");
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await?;
        }
        Command::Query {
            sql,
            max_rows,
            format,
        } => match format {
            CliOutputFormat::Json => {
                match http::execute_query(&ctx, &sql, max_rows).await {
                    Ok(resp) => println!("{}", serde_json::to_string_pretty(&resp)?),
                    Err(e) => {
                        let detail = format!("{e:?}");
                        let status = IntoResponse::into_response(e).status();
                        eprintln!("query failed ({status}): {detail}");
                        std::process::exit(1);
                    }
                }
            }
            CliOutputFormat::Avro => {
                // Same read-only gate as the HTTP path, then raw container
                // bytes on stdout — redirect to a file.
                if let Err(e) = http::ensure_read_only(&sql) {
                    let status = IntoResponse::into_response(e).status();
                    anyhow::bail!("read-only gate rejected the query ({status})");
                }
                let (batches, _elapsed) = engine::run_query(&ctx, &sql).await?;
                let bytes = avro_over_http::avro::encode_batches(&batches)?;
                use std::io::Write as _;
                std::io::stdout().write_all(&bytes)?;
            }
        },
    }
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutdown signal received, draining");
}

//! http-json-api CLI: serve a JSON SQL API, or run a single query directly.
//!
//! ```text
//! http-json-api serve --addr 127.0.0.1:8181 --table events --location ./data
//! http-json-api serve --table events --location s3://lake/events/
//! http-json-api query --sql "SELECT COUNT(*) FROM events" --location ./data
//! ```

use std::time::Duration;

use anyhow::{Context, Result};
use axum::response::IntoResponse;
use clap::{Parser, Subcommand};
use http_json_api::engine::{self, EngineConfig};
use http_json_api::http::{self, AppState};
use http_json_api::observability;

#[derive(Parser)]
#[command(
    name = "http-json-api",
    about = "HTTP JSON API over a stateless DataFusion SQL engine on Parquet (axum/tower taste)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,

    /// SQL table name exposed to queries.
    #[arg(
        long,
        env = "HTTP_JSON_API_TABLE",
        default_value = "events",
        global = true
    )]
    table: String,
    /// Local directory or s3://<bucket>/<prefix> backing the table.
    /// (Option instead of clap-required: global args cannot be `required`.)
    #[arg(long, env = "HTTP_JSON_API_LOCATION", global = true)]
    location: Option<String>,
    /// Execution partitions for scans (default: physical cores).
    #[arg(long, env = "HTTP_JSON_API_TARGET_PARTITIONS", global = true)]
    target_partitions: Option<usize>,
    /// GreedyMemoryPool cap in bytes. Default 1 GiB is conservative; kit docs
    /// advise ~half RAM for a dedicated node.
    #[arg(long, env = "HTTP_JSON_API_MEMORY_POOL_BYTES", global = true)]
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
        #[arg(long, env = "HTTP_JSON_API_ADDR", default_value = "127.0.0.1:8181")]
        addr: String,
        /// Global in-flight request cap; excess bursts get 503 (load shed).
        #[arg(long, env = "HTTP_JSON_API_MAX_CONCURRENCY", default_value_t = 64)]
        max_concurrency: usize,
        /// Per-request timeout in seconds.
        #[arg(long, env = "HTTP_JSON_API_TIMEOUT_SECS", default_value_t = 30)]
        timeout_secs: u64,
    },
    /// Run one read-only SQL query and print the same JSON the API would return.
    Query {
        #[arg(long)]
        sql: String,
        #[arg(long)]
        max_rows: Option<usize>,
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
    if let Some(p) = cli.target_partitions {
        cfg.target_partitions = p;
    }
    if let Some(b) = cli.memory_pool_bytes {
        cfg.memory_pool_bytes = b;
    }

    let ctx = engine::build_context(&cfg).await?;
    engine::register_parquet(&ctx, &cfg.table, &cfg.location).await?;

    match cli.command {
        Command::Serve {
            addr,
            max_concurrency,
            timeout_secs,
        } => {
            let state = AppState { ctx };
            let app = http::build_router(state, max_concurrency, Duration::from_secs(timeout_secs));
            let listener = tokio::net::TcpListener::bind(&addr).await?;
            tracing::info!(%addr, %max_concurrency, %timeout_secs, table = %cfg.table, location = %cfg.location, "http-json-api listening");
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await?;
        }
        Command::Query { sql, max_rows } => match http::execute_query(&ctx, &sql, max_rows).await {
            Ok(resp) => println!("{}", serde_json::to_string_pretty(&resp)?),
            Err(e) => {
                let detail = format!("{e:?}");
                let status = IntoResponse::into_response(e).status();
                eprintln!("query failed ({status}): {detail}");
                std::process::exit(1);
            }
        },
    }
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutdown signal received, draining");
}

//! flight-sql-endpoint CLI.
//!
//!   flight-sql-endpoint serve --addr 127.0.0.1:50051 --table events --location ./data/events
//!   flight-sql-endpoint serve --addr 0.0.0.0:50051 --table events --location s3://lake/events/
//!   flight-sql-endpoint query --table events --location ./data/events --sql "SELECT COUNT(*) FROM events"

use anyhow::{Context, Result};
use arrow_flight::flight_service_server::FlightServiceServer;
use clap::{Parser, Subcommand};
use flight_sql_endpoint::engine::{self, StoreConfig};
use flight_sql_endpoint::observability;
use flight_sql_endpoint::server::FlightSqlEndpoint;
use tonic::transport::Server;

#[derive(Parser)]
#[command(
    name = "flight-sql-endpoint",
    about = "Lakehouse SQL node with an Arrow Flight SQL endpoint (DataFusion + object_store + arrow-flight)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,

    /// S3-compatible endpoint (MinIO default); only used for s3:// locations.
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
    /// Serve the Arrow Flight SQL endpoint over gRPC.
    Serve {
        /// Listen address.
        #[arg(long, default_value = "127.0.0.1:50051")]
        addr: String,
        /// Table name to register. Repeat for multiple tables;
        /// --location entries pair up positionally.
        #[arg(long, required = true)]
        table: Vec<String>,
        /// Parquet location (local dir/file or s3:// URL) for the --table at
        /// the same position. Repeat to pair with --table.
        #[arg(long, required = true)]
        location: Vec<String>,
    },
    /// Run a SQL query directly against a registered Parquet source (no wire).
    Query {
        /// SQL to execute; the table name must match --table.
        #[arg(long)]
        sql: String,
        /// Table name to register. Repeat for multiple tables.
        #[arg(long, required = true)]
        table: Vec<String>,
        /// Parquet location (local dir/file or s3:// URL) for the --table at
        /// the same position.
        #[arg(long, required = true)]
        location: Vec<String>,
    },
}

#[tokio::main]
async fn main() {
    if let Err(e) = run().await {
        eprintln!("Error: {e:#}");
        std::process::exit(1);
    }
}

fn store_config(cli: &Cli) -> StoreConfig {
    StoreConfig {
        endpoint: cli.endpoint.clone(),
        bucket: cli.bucket.clone(),
        region: cli.region.clone(),
        access_key: cli.access_key.clone(),
        secret_key: cli.secret_key.clone(),
    }
}

/// Register --table/--location pairs positionally; errors on count mismatch.
async fn register_tables(
    ctx: &datafusion::execution::context::SessionContext,
    tables: &[String],
    locations: &[String],
) -> Result<()> {
    anyhow::ensure!(
        tables.len() == locations.len(),
        "--table ({} entries) and --location ({} entries) must pair up positionally",
        tables.len(),
        locations.len()
    );
    for (name, location) in tables.iter().zip(locations.iter()) {
        engine::register_parquet(ctx, name, location).await?;
    }
    Ok(())
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    observability::init_tracing(cli.json)?;
    let store = store_config(&cli);

    match cli.command {
        Command::Serve {
            addr,
            table,
            location,
        } => {
            let ctx = engine::build_context(&store).await?;
            register_tables(&ctx, &table, &location).await?;
            let service = FlightSqlEndpoint::new(ctx);
            let addr = addr.parse().context("parsing --addr as SocketAddr")?;
            tracing::info!(%addr, tables = ?table, "flight-sql-endpoint listening");
            Server::builder()
                .add_service(FlightServiceServer::new(service))
                .serve(addr)
                .await
                .context("gRPC server error")?;
        }
        Command::Query {
            sql,
            table,
            location,
        } => {
            let ctx = engine::build_context(&store).await?;
            register_tables(&ctx, &table, &location).await?;
            let (rows, elapsed) = engine::run_query(&ctx, &sql).await?;
            println!("{rows} rows in {elapsed:?}");
        }
    }
    Ok(())
}

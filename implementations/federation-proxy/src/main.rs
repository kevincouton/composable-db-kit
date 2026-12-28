//! federation-proxy CLI: serve heterogeneous sources over the Postgres wire
//! protocol with AST-level RLS + audit, or run one query locally (no wire).
//!
//!   federation-proxy serve \
//!     --parquet orders=/data/orders \
//!     --api tenants=/data/tenants.json \
//!     --rls "orders=tenant_id = 'acme'" \
//!     --addr 127.0.0.1:5444
//!   psql -h 127.0.0.1 -p 5444 -c \
//!     "SELECT t.tenant_name, COUNT(*) FROM orders o JOIN tenants t USING (tenant_id) GROUP BY 1"
//!   federation-proxy query --sql "SELECT COUNT(*) FROM orders" \
//!     --parquet orders=/data/orders --rls "orders=tenant_id = 'acme'"

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use federation_proxy::rewrite::RlsPolicy;
use federation_proxy::sources::{self, ApiClient};
use federation_proxy::{engine, observability, wire};

#[derive(Parser)]
#[command(
    name = "federation-proxy",
    about = "SQL federation proxy: one Postgres-wire endpoint over heterogeneous sources (Parquet + JSON API) with AST-level RLS and audit"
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
    /// Serve registered sources over the Postgres wire protocol.
    Serve {
        /// Listen address for the pgwire endpoint.
        #[arg(long, default_value = "127.0.0.1:5444")]
        addr: std::net::SocketAddr,
        /// User name recorded in the audit log (no auth in the reference impl).
        #[arg(long, env = "FEDPROXY_USER", default_value = "proxy_user")]
        user: String,
        /// Parquet sources as name=location (repeatable, or comma-separated via FEDPROXY_PARQUET).
        #[arg(long, env = "FEDPROXY_PARQUET", value_delimiter = ',')]
        parquet: Vec<String>,
        /// API sources as name=/path/to/payload.json (repeatable, or comma-separated via FEDPROXY_API).
        #[arg(long, env = "FEDPROXY_API", value_delimiter = ',')]
        api: Vec<String>,
        /// Row-level security rules as table=predicate (repeatable, or comma-separated via FEDPROXY_RLS).
        #[arg(long, env = "FEDPROXY_RLS", value_delimiter = ',')]
        rls: Vec<String>,
    },
    /// Run one SQL query locally through the same engine path (no wire).
    Query {
        /// SQL to execute.
        #[arg(long)]
        sql: String,
        /// User name recorded in the audit log.
        #[arg(long, env = "FEDPROXY_USER", default_value = "proxy_user")]
        user: String,
        #[arg(long, env = "FEDPROXY_PARQUET", value_delimiter = ',')]
        parquet: Vec<String>,
        #[arg(long, env = "FEDPROXY_API", value_delimiter = ',')]
        api: Vec<String>,
        #[arg(long, env = "FEDPROXY_RLS", value_delimiter = ',')]
        rls: Vec<String>,
    },
}

fn parse_pair(spec: &str, what: &str) -> Result<(String, String)> {
    let (name, value) = spec
        .split_once('=')
        .with_context(|| format!("{what} spec '{spec}' must be name=value"))?;
    if name.is_empty() || value.is_empty() {
        bail!("{what} spec '{spec}' must have non-empty name and value");
    }
    Ok((name.to_owned(), value.to_owned()))
}

/// Register all configured sources into a fresh context.
async fn build_registered(
    parquet: &[String],
    api: &[String],
) -> Result<Arc<datafusion::execution::context::SessionContext>> {
    let ctx = engine::build_context()?;
    for spec in parquet {
        let (name, location) = parse_pair(spec, "--parquet")?;
        sources::register_parquet(&ctx, &name, &location).await?;
    }
    for spec in api {
        let (name, file) = parse_pair(spec, "--api")?;
        let client: Arc<dyn ApiClient> =
            Arc::new(sources::JsonFileApiClient::new(PathBuf::from(&file)));
        let endpoint = format!("file://{file}");
        sources::register_api_source(&ctx, &name, sources::tenants_api_schema(), client, endpoint)?;
    }
    Ok(ctx)
}

fn parse_rls(rls: &[String]) -> Result<Vec<RlsPolicy>> {
    rls.iter()
        .map(|spec| {
            let (table, predicate) = parse_pair(spec, "--rls")?;
            Ok(RlsPolicy::new(table, predicate))
        })
        .collect()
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
        Command::Serve {
            addr,
            user,
            parquet,
            api,
            rls,
        } => {
            let ctx = build_registered(&parquet, &api).await?;
            let policies = Arc::new(parse_rls(&rls)?);
            wire::serve(ctx, policies, user, addr).await?;
        }
        Command::Query {
            sql,
            user,
            parquet,
            api,
            rls,
        } => {
            let ctx = build_registered(&parquet, &api).await?;
            let policies = parse_rls(&rls)?;
            let (batches, outcome, elapsed) = engine::execute(&ctx, &sql, &policies, &user).await?;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            println!(
                "rows={rows} elapsed={elapsed:.1?} tables=[{}] policies=[{}]",
                outcome.tables_touched.join(","),
                outcome.policies_applied.join(",")
            );
            datafusion::arrow::util::pretty::print_batches(&batches)?;
        }
    }
    Ok(())
}

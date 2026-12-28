//! CLI for `transport-protocol-lab`: serve HTTP/1.1, HTTP/2 or HTTP/3, query via any
//! protocol, or run the loopback benchmark suite (`bench`).

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use transport_protocol_lab::client::{count_response_rows, H1Client, H2Client, H3Client};
use transport_protocol_lab::engine::{build_context_with_fixture, DEFAULT_ROWS, DEFAULT_TABLE};
use transport_protocol_lab::query::{QueryFormat, SqlRequest};
use transport_protocol_lab::{bench, http3, server, tls};

#[derive(Parser)]
#[command(
    name = "transport-protocol-lab",
    about = "Transport & connection protocol lab (HTTP/1.1, HTTP/2, HTTP/3 QUIC over DataFusion 46)"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run one protocol server until Ctrl-C.
    Serve {
        /// Protocol: `h1`, `h2` (prior-knowledge cleartext), or `h3` (QUIC).
        #[arg(long, default_value = "h1")]
        protocol: String,
        /// Listen address (TCP for h1/h2, UDP for h3). Use port 0 for ephemeral.
        #[arg(long, default_value = "127.0.0.1:8181")]
        addr: SocketAddr,
        /// Fixture rows in `events` MemTable.
        #[arg(long, default_value_t = DEFAULT_ROWS)]
        rows: usize,
        /// MemTable partitions / target partitions.
        #[arg(long, default_value_t = 4)]
        partitions: usize,
        /// Path to write self-signed DER certificate (h3 only).
        #[arg(long)]
        cert_der_out: Option<PathBuf>,
        /// Path to write self-signed PEM certificate (h3 only, for curl --cacert).
        #[arg(long)]
        cert_pem_out: Option<PathBuf>,
    },
    /// Run one query against a running server using a real socket client.
    Query {
        /// Protocol: `h1`, `h2`, or `h3`.
        #[arg(long, default_value = "h1")]
        protocol: String,
        /// Server address (TCP port for h1/h2, UDP port for h3).
        #[arg(long)]
        addr: SocketAddr,
        /// SQL query to execute.
        #[arg(long)]
        sql: String,
        /// Serialization format: `json` or `arrow`.
        #[arg(long, default_value = "json")]
        format: String,
        /// Use streaming chunked response.
        #[arg(long)]
        stream: bool,
        /// DER certificate file for trusting h3 server (`RootCertStore`).
        #[arg(long)]
        cert_der: Option<PathBuf>,
        /// TLS server name for h3 (must match cert SAN).
        #[arg(long, default_value = "localhost")]
        server_name: String,
        /// Assert exact expected result row count.
        #[arg(long)]
        expect_rows: Option<usize>,
    },
    /// Run loopback benchmark matrix and write JSON report (+ optional PERF.md).
    Bench {
        /// Fixture row count for `events`.
        #[arg(long, default_value_t = DEFAULT_ROWS)]
        rows: usize,
        /// Output JSON report path.
        #[arg(long, default_value = "docs/bench-results.json")]
        out: PathBuf,
        /// Optional Markdown output path (tables generated from this run).
        #[arg(long)]
        perf_md: Option<PathBuf>,
        /// Reduce measured rounds for a fast smoke run.
        #[arg(long)]
        quick: bool,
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
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    match Cli::parse().command {
        Command::Serve {
            protocol,
            addr,
            rows,
            partitions,
            cert_der_out,
            cert_pem_out,
        } => {
            let ctx = build_context_with_fixture(DEFAULT_TABLE, rows, partitions)?;
            match protocol.as_str() {
                "h1" => {
                    let listener = tokio::net::TcpListener::bind(addr).await?;
                    eprintln!("listening http1 on {}", listener.local_addr()?);
                    server::serve_h1(listener, ctx, shutdown_signal()).await?;
                }
                "h2" => {
                    let listener = tokio::net::TcpListener::bind(addr).await?;
                    eprintln!("listening http2 on {}", listener.local_addr()?);
                    server::serve_h2(listener, ctx, shutdown_signal()).await?;
                }
                "h3" => {
                    let (endpoint, tls_mat) = tls::server_endpoint(addr)?;
                    let local = endpoint.local_addr()?;
                    if let Some(p) = cert_der_out {
                        std::fs::write(&p, tls_mat.cert_der.as_ref())?;
                    }
                    if let Some(p) = cert_pem_out {
                        std::fs::write(&p, &tls_mat.cert_pem)?;
                    }
                    eprintln!("listening http3 on {local}");
                    http3::serve_h3(endpoint, ctx, shutdown_signal()).await?;
                }
                other => bail!("unknown protocol '{other}' (expected h1, h2 or h3)"),
            }
        }
        Command::Query {
            protocol,
            addr,
            sql,
            format,
            stream,
            cert_der,
            server_name,
            expect_rows,
        } => {
            if QueryFormat::parse(&format).is_none() {
                bail!("invalid --format '{format}' (use json or arrow)");
            }
            let req = SqlRequest {
                query: sql,
                format: Some(format),
                stream: Some(stream),
                max_rows: None,
            };
            let resp = match protocol.as_str() {
                "h1" => H1Client::connect(addr).await?.post_sql(&req).await?,
                "h2" => H2Client::connect(addr).await?.post_sql(&req).await?,
                "h3" => {
                    let cert_path = cert_der.context("--cert-der is required for h3 query")?;
                    let der = std::fs::read(&cert_path)
                        .with_context(|| format!("reading cert {}", cert_path.display()))?;
                    let cert = quinn::rustls::pki_types::CertificateDer::from(der);
                    let ep =
                        tls::client_endpoint(SocketAddr::from(([127, 0, 0, 1], 0)), &cert, false)?;
                    let client = H3Client::connect(&ep, addr, &server_name).await?;
                    let r = client.post_sql(&req).await?;
                    client.conn.close(0u32.into(), b"done");
                    r
                }
                other => bail!("unknown protocol '{other}'"),
            };
            let rows = count_response_rows(&resp)?;
            if resp.status != 200 {
                bail!(
                    "query failed status {}: {:?}",
                    resp.status,
                    String::from_utf8_lossy(&resp.body)
                );
            }
            if let Some(expected) = expect_rows {
                if rows != expected {
                    bail!("expected {expected} rows, got {rows}");
                }
            }
            let summary = serde_json::json!({
                "status": resp.status,
                "version": format!("{:?}", resp.version),
                "content_type": resp.content_type,
                "row_count": rows,
                "body_bytes": resp.body.len(),
                "ttfb_ms": resp.ttfb_ms,
                "total_ms": resp.total_ms,
            });
            println!("{summary}");
        }
        Command::Bench {
            rows,
            out,
            perf_md,
            quick,
        } => {
            let report = bench::run_bench(rows, quick).await?;
            bench::write_json_report(&report, &out)?;
            if let Some(md_path) = perf_md {
                if let Some(parent) = md_path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(&md_path, bench::render_perf_md(&report))
                    .with_context(|| format!("writing {}", md_path.display()))?;
            }
            println!(
                "bench complete: {} cells, report written to {}",
                report.cells.len(),
                out.display()
            );
            println!(
                "0-RTT server accepted: {}/{}",
                report.handshake.h3_0rtt_server_accepted_count, report.handshake.h3_0rtt_attempts
            );
        }
    }
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

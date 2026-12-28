//! Benchmark runner: connection setup (cold/resumed/0-RTT), concurrency scaling,
//! and JSON vs Arrow IPC payload size matrix over loopback `h1`, `h2` and `h3`.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex};

use crate::client::{count_response_rows, ClientResponse, H1Client, H2Client, H3Client};
use crate::engine::{build_context_with_fixture, expected_rows, preset_query, DEFAULT_TABLE};
use crate::query::{SqlRequest, ARROW_IPC_CONTENT_TYPE};
use crate::{http3, server, tls};

/// Aggregate latency/throughput metrics for one benchmark cell (medians over measured rounds).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BenchCell {
    /// `http1`, `http2`, or `http3`.
    pub protocol: String,
    /// Named workload (`tiny`, `lookup`, `medium`, `large`, `large_agg`).
    pub workload: String,
    /// `json` or `arrow`.
    pub format: String,
    /// Whether incremental streaming body was used.
    pub streaming: bool,
    /// Number of underlying TCP or QUIC connections used.
    pub connections: usize,
    /// Concurrent requests in flight per round.
    pub concurrency: usize,
    /// Number of measured rounds.
    pub iterations: usize,
    /// Number of warmup rounds (excluded from metrics).
    pub warmup_rounds: usize,
    /// Median time to first response byte across measured requests (ms).
    pub ttfb_ms_median: f64,
    /// Median total request time across measured requests (ms).
    pub total_ms_median: f64,
    /// Aggregate throughput: sum(response bytes) / sum(round wall seconds) / 1e6 (MB/s).
    pub throughput_mb_s: f64,
    /// Aggregate row throughput: verified rows / sum(round wall seconds) (rows/s).
    pub rows_per_s: f64,
    /// Response body size in bytes per request.
    pub bytes_per_response: usize,
    /// Verified rows per response.
    pub rows_per_response: usize,
}

/// Connection setup and QUIC resumption / 0-RTT measurements.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HandshakeSummary {
    /// Median fresh TCP connect wall time for HTTP/1.1 (ms).
    pub h1_tcp_connect_ms_median: f64,
    /// Median fresh TCP connect + HTTP/2 prior-knowledge handshake wall time (ms).
    pub h2_prior_knowledge_connect_ms_median: f64,
    /// Median fresh QUIC client endpoint + TLS1.3 handshake wall time (`connect().await`, ms).
    pub h3_cold_handshake_ms_median: f64,
    /// Median resumed-session `connect().await` wall time (session cache warm, no 0-RTT early data, ms).
    pub h3_resumed_connect_ms_median: f64,
    /// Median time from fresh-endpoint `connect()` start to first lookup response completion (ms).
    pub h3_cold_connect_to_response_ms_median: f64,
    /// Median time from resumed `connect()` start (no early data) to first lookup response completion (ms).
    pub h3_resumed_1rtt_connect_to_response_ms_median: f64,
    /// Number of measured 0-RTT attempts.
    pub h3_0rtt_attempts: usize,
    /// Number of attempts where `Connecting::into_0rtt()` succeeded client-side.
    pub h3_0rtt_client_early_data_count: usize,
    /// Number of attempts where server confirmed `ZeroRttAccepted` == true AND returned exact rows.
    pub h3_0rtt_server_accepted_count: usize,
    /// Median connect-to-early-data-lookup-response time (ms) over server-accepted samples (0 if none).
    pub h3_0rtt_connect_to_response_ms_median: f64,
}

/// Full benchmark report written as JSON by the `bench` subcommand.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BenchReport {
    /// Fixture table row count.
    pub fixture_rows: usize,
    /// Wall time to generate and register the MemTable fixture (ms).
    pub fixture_gen_ms: f64,
    /// Arrow IPC MIME type used.
    pub arrow_ipc_content_type: String,
    /// Connection setup and resumption measurements.
    pub handshake: HandshakeSummary,
    /// Per-cell latency and throughput measurements.
    pub cells: Vec<BenchCell>,
}

fn median(values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        values[mid]
    } else {
        (values[mid - 1] + values[mid]) / 2.0
    }
}

#[derive(Clone)]
enum Slot {
    H1(Arc<Mutex<H1Client>>),
    H2(Arc<H2Client>),
    H3(Arc<H3Client>),
}

impl Slot {
    async fn exec(&self, body: Bytes) -> Result<ClientResponse> {
        match self {
            Self::H1(m) => m.lock().await.send_json_body(body).await,
            Self::H2(c) => c.send_json_body(body).await,
            Self::H3(c) => c.send_json_body(body).await,
        }
    }
}

struct CellSpec {
    protocol: String,
    workload: String,
    format: String,
    streaming: bool,
    concurrency: usize,
    iterations: usize,
    warmup_rounds: usize,
}

async fn build_slots(
    spec: &CellSpec,
    addr: std::net::SocketAddr,
    h3_addr: std::net::SocketAddr,
    h3_cert: &quinn::rustls::pki_types::CertificateDer<'static>,
) -> Result<(Vec<Slot>, usize, Option<quinn::Endpoint>)> {
    let conc = spec.concurrency.max(1);
    match spec.protocol.as_str() {
        "http1" => {
            let mut slots = Vec::with_capacity(conc);
            for _ in 0..conc {
                let c = H1Client::connect(addr).await?;
                slots.push(Slot::H1(Arc::new(Mutex::new(c))));
            }
            Ok((slots, conc, None))
        }
        "http2" => {
            // ONE HTTP/2 TCP connection shared by all `conc` concurrent streams.
            let c = Arc::new(H2Client::connect(addr).await?);
            let slots = (0..conc).map(|_| Slot::H2(Arc::clone(&c))).collect();
            Ok((slots, 1, None))
        }
        "http3" => {
            // ONE QUIC connection shared by all `conc` concurrent h3 streams.
            let ep = tls::client_endpoint(
                std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
                h3_cert,
                false,
            )?;
            let c = Arc::new(H3Client::connect(&ep, h3_addr, "localhost").await?);
            let slots = (0..conc).map(|_| Slot::H3(Arc::clone(&c))).collect();
            Ok((slots, 1, Some(ep)))
        }
        other => Err(anyhow!("unknown protocol {other}")),
    }
}

async fn measure_cell(
    spec: CellSpec,
    body: Bytes,
    expected_row_count: usize,
    h1_addr: std::net::SocketAddr,
    h2_addr: std::net::SocketAddr,
    h3_addr: std::net::SocketAddr,
    h3_cert: &quinn::rustls::pki_types::CertificateDer<'static>,
) -> Result<BenchCell> {
    let addr = if spec.protocol == "http2" {
        h2_addr
    } else {
        h1_addr
    };
    let (slots, connections, _h3_ep_keepalive) = build_slots(&spec, addr, h3_addr, h3_cert).await?;
    let _keep_ep = _h3_ep_keepalive;

    for r in 0..spec.warmup_rounds {
        let results = futures::future::join_all(slots.iter().map(|s| s.exec(body.clone()))).await;
        for res in results {
            let resp = res?;
            if resp.status != 200 {
                return Err(anyhow!(
                    "warmup status {} body {:?}",
                    resp.status,
                    String::from_utf8_lossy(&resp.body[..resp.body.len().min(200)])
                ));
            }
            if r == 0 {
                let rows = count_response_rows(&resp)?;
                if rows != expected_row_count {
                    return Err(anyhow!(
                        "row count mismatch for {}: got {rows}, expected {expected_row_count}",
                        spec.workload
                    ));
                }
            }
        }
    }

    let mut ttbf_ms = Vec::with_capacity(spec.iterations * spec.concurrency);
    let mut total_ms = Vec::with_capacity(spec.iterations * spec.concurrency);
    let mut sum_round_wall_s = 0.0;
    let mut sum_bytes = 0usize;
    let mut canonical_len = None;

    for _ in 0..spec.iterations {
        let round_start = Instant::now();
        let results = futures::future::join_all(slots.iter().map(|s| s.exec(body.clone()))).await;
        let round_wall_s = round_start.elapsed().as_secs_f64();
        sum_round_wall_s += round_wall_s;
        for res in results {
            let resp = res?;
            if resp.status != 200 {
                return Err(anyhow!("measured request status {}", resp.status));
            }
            match canonical_len {
                None => {
                    let rows = count_response_rows(&resp)?;
                    if rows != expected_row_count {
                        return Err(anyhow!(
                            "measured row mismatch: {rows} != {expected_row_count}"
                        ));
                    }
                    canonical_len = Some(resp.body.len());
                }
                Some(len) if len == resp.body.len() => {}
                Some(len) => {
                    return Err(anyhow!(
                        "non-deterministic response size {} vs {len}",
                        resp.body.len()
                    ))
                }
            }
            sum_bytes += resp.body.len();
            ttbf_ms.push(resp.ttfb_ms);
            total_ms.push(resp.total_ms);
        }
    }

    let bytes_per_response = canonical_len.unwrap_or(0);
    let throughput_mb_s = if sum_round_wall_s > 0.0 {
        sum_bytes as f64 / sum_round_wall_s / 1_000_000.0
    } else {
        0.0
    };
    let rows_per_s = if sum_round_wall_s > 0.0 {
        (expected_row_count * spec.concurrency * spec.iterations) as f64 / sum_round_wall_s
    } else {
        0.0
    };

    Ok(BenchCell {
        protocol: spec.protocol,
        workload: spec.workload,
        format: spec.format,
        streaming: spec.streaming,
        connections,
        concurrency: spec.concurrency,
        iterations: spec.iterations,
        warmup_rounds: spec.warmup_rounds,
        ttfb_ms_median: median(&mut ttbf_ms),
        total_ms_median: median(&mut total_ms),
        throughput_mb_s,
        rows_per_s,
        bytes_per_response,
        rows_per_response: expected_row_count,
    })
}

async fn measure_handshake(
    h1_addr: std::net::SocketAddr,
    h2_addr: std::net::SocketAddr,
    h3_addr: std::net::SocketAddr,
    cert: &quinn::rustls::pki_types::CertificateDer<'static>,
) -> Result<HandshakeSummary> {
    // HTTP/1.1 fresh TCP connect.
    let mut h1_ms = Vec::new();
    for _ in 0..25 {
        let t0 = Instant::now();
        let s = TcpStream::connect(h1_addr).await?;
        h1_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        drop(s);
    }

    // HTTP/2 fresh TCP connect + prior-knowledge preface handshake.
    let mut h2_ms = Vec::new();
    for _ in 0..25 {
        let t0 = Instant::now();
        let c = H2Client::connect(h2_addr).await?;
        h2_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        drop(c);
    }

    // HTTP/3 cold handshake: brand-new Endpoint + ClientConfig each iteration so no session cache exists.
    let mut h3_cold_ms = Vec::new();
    let mut h3_cold_e2e_ms = Vec::new();
    let lookup_sql = preset_query("lookup").unwrap_or("SELECT 1");
    let lookup_req = SqlRequest {
        query: lookup_sql.to_string(),
        format: Some("json".to_string()),
        stream: Some(false),
        max_rows: None,
    };
    for _ in 0..15 {
        let ep =
            tls::client_endpoint(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), cert, false)?;
        let t0 = Instant::now();
        let conn = ep.connect(h3_addr, "localhost")?.await?;
        h3_cold_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        conn.close(0u32.into(), b"done");
        drop(ep);
    }
    for _ in 0..15 {
        let ep =
            tls::client_endpoint(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), cert, false)?;
        let t0 = Instant::now();
        let conn = ep.connect(h3_addr, "localhost")?.await?;
        let c = H3Client::from_conn(conn).await?;
        let resp = c.post_sql(&lookup_req).await?;
        if resp.status != 200 || count_response_rows(&resp)? != 1 {
            return Err(anyhow!("cold h3 lookup failed"));
        }
        h3_cold_e2e_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        drop(c);
        drop(ep);
    }

    // Shared client endpoint -> rustls ClientSessionCache holds tickets for resumption & 0-RTT.
    let shared_ep =
        tls::client_endpoint(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), cert, true)?;

    // Prime session tickets.
    {
        let warm = H3Client::connect(&shared_ep, h3_addr, "localhost").await?;
        let _ = warm.post_sql(&lookup_req).await?;
        tokio::time::sleep(Duration::from_millis(80)).await;
        warm.conn.close(0u32.into(), b"reconnect");
        drop(warm);
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let mut resumed_ms = Vec::new();
    let mut resumed_e2e_ms = Vec::new();
    for _ in 0..12 {
        let t0 = Instant::now();
        let conn = shared_ep.connect(h3_addr, "localhost")?.await?;
        resumed_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        let client = H3Client::from_conn(conn).await?;
        let r = client.post_sql(&lookup_req).await?;
        if r.status != 200 || count_response_rows(&r)? != 1 {
            return Err(anyhow!("resumed lookup failed"));
        }
        resumed_e2e_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        drop(client);
        // Allow fresh tickets from this connection to arrive for subsequent attempts.
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    // 0-RTT early data attempts. Each attempt is preceded by a fresh ticket-minting connection
    // outside the measured interval, because rustls consumes session tickets on use.
    let mut attempts = 0usize;
    let mut client_early = 0usize;
    let mut server_accepted = 0usize;
    let mut zero_rtt_e2e_ms = Vec::new();
    for _ in 0..12 {
        {
            let mint = H3Client::connect(&shared_ep, h3_addr, "localhost").await?;
            let _ = mint.post_sql(&lookup_req).await?;
            tokio::time::sleep(Duration::from_millis(60)).await;
            mint.conn.close(0u32.into(), b"next");
            drop(mint);
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        attempts += 1;
        let t0 = Instant::now();
        let (mut client, used_early) =
            H3Client::connect_0rtt(&shared_ep, h3_addr, "localhost").await?;
        if used_early {
            client_early += 1;
        }
        let resp = client.post_sql(&lookup_req).await?;
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let accepted = match client.zero_rtt_accepted.take() {
            Some(fut) => fut.await,
            None => false,
        };
        if accepted && resp.status == 200 && count_response_rows(&resp)? == 1 {
            server_accepted += 1;
            zero_rtt_e2e_ms.push(elapsed_ms);
        }
    }

    Ok(HandshakeSummary {
        h1_tcp_connect_ms_median: median(&mut h1_ms),
        h2_prior_knowledge_connect_ms_median: median(&mut h2_ms),
        h3_cold_handshake_ms_median: median(&mut h3_cold_ms),
        h3_resumed_connect_ms_median: median(&mut resumed_ms),
        h3_cold_connect_to_response_ms_median: median(&mut h3_cold_e2e_ms),
        h3_resumed_1rtt_connect_to_response_ms_median: median(&mut resumed_e2e_ms),
        h3_0rtt_attempts: attempts,
        h3_0rtt_client_early_data_count: client_early,
        h3_0rtt_server_accepted_count: server_accepted,
        h3_0rtt_connect_to_response_ms_median: median(&mut zero_rtt_e2e_ms),
    })
}

/// Run the full loopback benchmark matrix and shut down all servers cleanly.
pub async fn run_bench(fixture_rows: usize, quick: bool) -> Result<BenchReport> {
    let t_fixture = Instant::now();
    let ctx = build_context_with_fixture(DEFAULT_TABLE, fixture_rows, 4)?;
    let fixture_gen_ms = t_fixture.elapsed().as_secs_f64() * 1000.0;

    let h1_listener = TcpListener::bind("127.0.0.1:0").await?;
    let h1_addr = h1_listener.local_addr()?;
    let (h1_tx, h1_rx) = oneshot::channel::<()>();
    let h1_ctx = ctx.clone();
    let h1_task = tokio::spawn(async move {
        server::serve_h1(h1_listener, h1_ctx, async move {
            let _ = h1_rx.await;
        })
        .await
    });

    let h2_listener = TcpListener::bind("127.0.0.1:0").await?;
    let h2_addr = h2_listener.local_addr()?;
    let (h2_tx, h2_rx) = oneshot::channel::<()>();
    let h2_ctx = ctx.clone();
    let h2_task = tokio::spawn(async move {
        server::serve_h2(h2_listener, h2_ctx, async move {
            let _ = h2_rx.await;
        })
        .await
    });

    let h3_handle = http3::start_h3_server(ctx).await?;
    let h3_addr = h3_handle.local_addr;

    // Give accept loops one scheduling turn before first connect.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let handshake = measure_handshake(h1_addr, h2_addr, h3_addr, &h3_handle.cert_der).await?;
    let mut cells = Vec::new();

    // 1) Small payloads and concurrency scaling.
    for workload in ["tiny", "lookup"] {
        let sql = preset_query(workload).context("preset exists")?;
        let exp = expected_rows(workload, fixture_rows).context("expected rows")?;
        for concurrency in [1usize, 4, 16] {
            for protocol in ["http1", "http2", "http3"] {
                let req = SqlRequest {
                    query: sql.to_string(),
                    format: Some("json".to_string()),
                    stream: Some(false),
                    max_rows: None,
                };
                let body = Bytes::from(serde_json::to_vec(&req)?);
                let spec = CellSpec {
                    protocol: protocol.to_string(),
                    workload: workload.to_string(),
                    format: "json".to_string(),
                    streaming: false,
                    concurrency,
                    iterations: if quick { 6 } else { 20 },
                    warmup_rounds: 3,
                };
                cells.push(
                    measure_cell(
                        spec,
                        body,
                        exp,
                        h1_addr,
                        h2_addr,
                        h3_addr,
                        &h3_handle.cert_der,
                    )
                    .await?,
                );
            }
        }
    }

    // 2) Payload size & serialization matrix.
    let variants = [
        ("json", false),
        ("json", true),
        ("arrow", false),
        ("arrow", true),
    ];
    for workload in ["medium", "large", "large_agg"] {
        let sql = preset_query(workload).context("preset exists")?;
        let exp = expected_rows(workload, fixture_rows).context("expected rows")?;
        let concurrencies: &[usize] = if workload == "medium" { &[1, 4] } else { &[1] };
        for &concurrency in concurrencies {
            for (format, stream) in variants {
                for protocol in ["http1", "http2", "http3"] {
                    let req = SqlRequest {
                        query: sql.to_string(),
                        format: Some(format.to_string()),
                        stream: Some(stream),
                        max_rows: None,
                    };
                    let body = Bytes::from(serde_json::to_vec(&req)?);
                    let iterations = match (workload, quick) {
                        ("medium", true) => 3,
                        ("medium", false) => 6,
                        (_, true) => 1,
                        (_, false) => 3,
                    };
                    let spec = CellSpec {
                        protocol: protocol.to_string(),
                        workload: workload.to_string(),
                        format: format.to_string(),
                        streaming: stream,
                        concurrency,
                        iterations,
                        warmup_rounds: 1,
                    };
                    cells.push(
                        measure_cell(
                            spec,
                            body,
                            exp,
                            h1_addr,
                            h2_addr,
                            h3_addr,
                            &h3_handle.cert_der,
                        )
                        .await?,
                    );
                }
            }
        }
    }

    // Clean shutdown of all three servers.
    let _ = h1_tx.send(());
    let _ = h2_tx.send(());
    tokio::time::timeout(Duration::from_secs(10), h1_task)
        .await
        .map_err(|_| anyhow!("h1 server shutdown timeout"))???;
    tokio::time::timeout(Duration::from_secs(10), h2_task)
        .await
        .map_err(|_| anyhow!("h2 server shutdown timeout"))???;
    h3_handle.shutdown().await?;

    Ok(BenchReport {
        fixture_rows,
        fixture_gen_ms,
        arrow_ipc_content_type: ARROW_IPC_CONTENT_TYPE.to_string(),
        handshake,
        cells,
    })
}

/// Write JSON report to disk, creating parent directories as needed.
pub fn write_json_report(report: &BenchReport, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(report)?;
    std::fs::write(path, json).with_context(|| format!("writing {}", path.display()))?;
    Ok(())
}

fn fmt_f2(v: f64) -> String {
    format!("{v:.2}")
}

fn fmt_f0(v: f64) -> String {
    format!("{v:.0}")
}

/// Render a Markdown summary (`docs/PERF.md`) from measured results.
pub fn render_perf_md(report: &BenchReport) -> String {
    let h = &report.handshake;
    let mut out = String::new();
    out.push_str("# transport-protocol-lab — Measured Performance\n\n");
    out.push_str(
        "Generated by `cargo run --release -- bench` against loopback `127.0.0.1` servers on \
         ephemeral ports, all sharing one embedded DataFusion 46 `SessionContext` and an in-memory \
         `events` `MemTable` fixture with three `Int64` columns (`id`, `grp`, `val`). \
         Numbers are **medians** over measured rounds after stated warmup; throughput is aggregate \
         `sum(response bytes) / sum(concurrent round wall times)` in decimal MB/s.\n\n",
    );
    let medium_rows = report.fixture_rows.min(100_000);
    let agg_groups = report.fixture_rows.min(10_000);
    let (small_iters, medium_iters, large_iters) = if report
        .cells
        .iter()
        .any(|c| c.workload == "tiny" && c.iterations == 6)
    {
        (6, 3, 1)
    } else {
        (20, 6, 3)
    };
    out.push_str(&format!(
        "- Fixture rows: **{}** (generated + registered in {:.1} ms; no Parquet or network dependency)\n\
         - Payload presets: `tiny` (min(10, rows) rows), `lookup` (`WHERE id = 42`, 1-row point lookup), \
         `medium` (`id < 100000`, {} rows), `large` (full scan of {} rows), `large_agg` (`GROUP BY grp` -> {} groups)\n\
         - Sampling & warmup (per cell): `tiny`/`lookup` = 3 warmup + {} measured rounds; `medium` = 1 warmup + {} measured rounds; \
         `large`/`large_agg` = 1 warmup + {} measured rounds. TTFB/total medians pool all concurrent requests across measured rounds; \
         warmup rounds are excluded from all metrics.\n\
         - Content types: JSON buffered = `application/json`; JSON streaming = `application/x-ndjson` \
         (newline-delimited JSON objects, HTTP chunked on HTTP/1.1); Arrow IPC = \
         `{ARROW_IPC_CONTENT_TYPE}` (Arrow IPC **stream** framing for both buffered and incremental-stream modes)\n\
         - Connections: HTTP/1.1 concurrency uses **N keep-alive connections**; HTTP/2 (h2c prior-knowledge) \
         and HTTP/3 multiplex **C concurrent requests over 1 connection**\n\
         - Loopback caveat: loopback latency omits real network RTT and congestion/loss dynamics; QUIC \
         handshake advantages show up mostly in cold vs resumed/0-RTT comparison here, while multiplexing \
         differences show up in concurrency rows.\n\n",
        report.fixture_rows,
        report.fixture_gen_ms,
        medium_rows,
        report.fixture_rows,
        agg_groups,
        small_iters,
        medium_iters,
        large_iters,
    ));

    out.push_str("## Connection setup, session resumption & 0-RTT\n\n");
    out.push_str("| Metric | What is measured | Median (ms) |\n|---|---|---|\n");
    out.push_str(&format!(
        "| HTTP/1.1 cold TCP connect | Fresh `TcpStream::connect` wall time (n=25) | {} |\n",
        fmt_f2(h.h1_tcp_connect_ms_median)
    ));
    out.push_str(&format!(
        "| HTTP/2 cold connect (prior knowledge) | Fresh `TcpStream::connect` + hyper HTTP/2 client handshake (n=25) | {} |\n",
        fmt_f2(h.h2_prior_knowledge_connect_ms_median)
    ));
    out.push_str(&format!(
        "| HTTP/3 cold QUIC+TLS 1.3 handshake | Brand-new `quinn::Endpoint` (empty ticket cache) -> `connect().await` (n=15) | {} |\n",
        fmt_f2(h.h3_cold_handshake_ms_median)
    ));
    out.push_str(&format!(
        "| HTTP/3 resumed `connect().await` (n=12) | Warm session cache on shared `Endpoint`, normal `.await` (no early data; PSK still completes a 1-RTT handshake flight before `await` resolves) | {} |\n",
        fmt_f2(h.h3_resumed_connect_ms_median)
    ));
    out.push_str(&format!(
        "| HTTP/3 cold connect -> first lookup response | Fresh `Endpoint` through handshake + h3 init + 1-row lookup response (n=15) | {} |\n",
        fmt_f2(h.h3_cold_connect_to_response_ms_median)
    ));
    out.push_str(&format!(
        "| HTTP/3 resumed (1-RTT, no early data) connect -> first lookup response (n=12) | Shared `Endpoint`, `connect().await` + h3 init + 1-row lookup response | {} |\n",
        fmt_f2(h.h3_resumed_1rtt_connect_to_response_ms_median)
    ));
    out.push_str(&format!(
        "| HTTP/3 **0-RTT** connect -> first early-data lookup response | `connect()` + `into_0rtt()` + h3 init + 1-row lookup sent as early data, through completed response (**only samples where server confirmed `ZeroRttAccepted == true` and exact row returned**) | {} |\n\n",
        fmt_f2(h.h3_0rtt_connect_to_response_ms_median)
    ));
    out.push_str(&format!(
        "0-RTT evidence: `into_0rtt()` client-early-data OK in **{}/{}** attempts; server-confirmed \
         `ZeroRttAccepted == true` with exact-row lookup response in **{}/{}** attempts. Each 0-RTT attempt \
         was preceded outside the timed window by a ticket-minting connection (rustls consumes tickets on use).\n\n",
        h.h3_0rtt_client_early_data_count,
        h.h3_0rtt_attempts,
        h.h3_0rtt_server_accepted_count,
        h.h3_0rtt_attempts,
    ));

    out.push_str("## Concurrency scaling: tiny (10 rows) and lookup (1 row), JSON\n\n");
    out.push_str(
        "| Workload | Protocol | Concurrency | Connections | Median TTFB (ms) | Median total (ms) | Throughput (MB/s) | Rows/s |\n\
         |---|---|---:|---:|---:|---:|---:|---:|\n",
    );
    for c in report
        .cells
        .iter()
        .filter(|c| c.workload == "tiny" || c.workload == "lookup")
    {
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {} | {} |\n",
            c.workload,
            c.protocol,
            c.concurrency,
            c.connections,
            fmt_f2(c.ttfb_ms_median),
            fmt_f2(c.total_ms_median),
            fmt_f2(c.throughput_mb_s),
            fmt_f0(c.rows_per_s)
        ));
    }
    out.push('\n');

    for workload in ["medium", "large", "large_agg"] {
        out.push_str(&format!("## Payload `{workload}` — JSON vs Arrow IPC\n\n"));
        out.push_str(
            "| Protocol | Format | Streaming | Concurrency | Connections | Median TTFB (ms) | Median total (ms) | Size/resp (MB) | Throughput (MB/s) | Rows/s |\n\
             |---|---|---|---:|---:|---:|---:|---:|---:|---:|\n",
        );
        for c in report.cells.iter().filter(|c| c.workload == workload) {
            out.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |\n",
                c.protocol,
                c.format,
                c.streaming,
                c.concurrency,
                c.connections,
                fmt_f2(c.ttfb_ms_median),
                fmt_f2(c.total_ms_median),
                fmt_f2(c.bytes_per_response as f64 / 1_000_000.0),
                fmt_f2(c.throughput_mb_s),
                fmt_f0(c.rows_per_s)
            ));
        }
        out.push('\n');
    }

    out.push_str("## Reproduce\n\n```bash\nexport CARGO_BUILD_JOBS=2\ncargo build --release --bin transport-protocol-lab\n./target/release/transport-protocol-lab bench --rows 1000000 --out docs/bench-results.json --perf-md docs/PERF.md\n```\n");
    out.push_str("Note: regenerating with `--perf-md docs/PERF.md` overwrites this file's tables (re-append the live-client proof section if regenerated).\n");
    out
}

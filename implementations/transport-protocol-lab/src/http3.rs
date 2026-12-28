//! HTTP/3 over QUIC server loop (`h3` 0.0.8 + `h3-quinn` 0.0.10 + `quinn` 0.11).

use std::future::Future;
use std::net::SocketAddr;

use anyhow::{anyhow, Context, Result};
use axum::http::{Method, StatusCode};
use bytes::{Buf, Bytes};
use datafusion::execution::context::SessionContext;
use futures::StreamExt;
use h3::server::{RequestResolver, RequestStream};
use quinn::{Endpoint, Incoming, VarInt};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, info};

use crate::http::{run, AppState};
use crate::query::{QueryBody, QueryPayload, SqlRequest, JSON_CONTENT_TYPE};
use crate::tls;

/// Running in-process HTTP/3 server bound to an ephemeral loopback UDP port.
pub struct H3ServerHandle {
    /// UDP local address the server listens on.
    pub local_addr: SocketAddr,
    /// Self-signed DER certificate clients must add to their `RootCertStore`.
    pub cert_der: quinn::rustls::pki_types::CertificateDer<'static>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: JoinHandle<Result<()>>,
}

impl H3ServerHandle {
    /// Gracefully stop the server, closing active QUIC connections and joining tasks.
    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.join
            .await
            .map_err(|e| anyhow!("h3 server task join: {e}"))?
    }
}

/// Bind `127.0.0.1:0` and spawn an HTTP/3 server task for `ctx`.
pub async fn start_h3_server(ctx: SessionContext) -> Result<H3ServerHandle> {
    let (endpoint, tls_mat) = tls::server_endpoint("127.0.0.1:0".parse().expect("valid loopback"))?;
    let local_addr = endpoint.local_addr().context("quinn local_addr")?;
    let (tx, rx) = oneshot::channel::<()>();
    let join = tokio::spawn(serve_h3(endpoint, ctx, async move {
        let _ = rx.await;
    }));
    Ok(H3ServerHandle {
        local_addr,
        cert_der: tls_mat.cert_der,
        shutdown_tx: Some(tx),
        join,
    })
}

/// Serve HTTP/3 over an existing `quinn::Endpoint` until `shutdown` resolves.
///
/// Each QUIC connection gets an `h3` connection driver; each accepted request
/// stream runs in its own task so streams multiplex concurrently on one QUIC
/// connection. The server awaits the TLS handshake; quinn buffers 0-RTT early-data packets
/// and delivers their streams once established (avoiding a 0.5-RTT `open_uni` waker stall
/// observed with non-0-RTT curl clients when calling `into_0rtt()` before handshake completion).
pub async fn serve_h3<F>(endpoint: Endpoint, ctx: SessionContext, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut shutdown = Box::pin(shutdown);
    let mut conn_tasks = JoinSet::new();
    let local = endpoint.local_addr().ok();
    info!(?local, "http/3 server listening");

    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            incoming = endpoint.accept() => {
                match incoming {
                    Some(inc) => {
                        let ctx = ctx.clone();
                        conn_tasks.spawn(async move {
                            if let Err(e) = handle_connection(inc, ctx).await {
                                debug!(error = %e, "h3 connection closed with error");
                            }
                        });
                    }
                    None => break,
                }
            }
        }
    }

    endpoint.close(VarInt::from_u32(0), b"server shutdown");
    conn_tasks.abort_all();
    while conn_tasks.join_next().await.is_some() {}
    Ok(())
}

async fn handle_connection(incoming: Incoming, ctx: SessionContext) -> Result<()> {
    let connecting = incoming
        .accept()
        .map_err(|e| anyhow!("incoming accept failed: {e}"))?;
    let conn = connecting
        .await
        .map_err(|e| anyhow!("quic handshake failed: {e}"))?;

    let h3_quic = h3_quinn::Connection::new(conn.clone());
    let mut h3_conn = h3::server::builder()
        .build::<_, Bytes>(h3_quic)
        .await
        .map_err(|e| anyhow!("h3 server build: {e:?}"))?;
    let mut req_tasks = JoinSet::new();

    loop {
        tokio::select! {
            res = h3_conn.accept() => match res {
                Ok(Some(resolver)) => {
                    let ctx = ctx.clone();
                    req_tasks.spawn(async move {
                        handle_request(resolver, ctx).await;
                    });
                }
                Ok(None) | Err(_) => break,
            },
            Some(_) = req_tasks.join_next(), if !req_tasks.is_empty() => {}
        }
    }

    req_tasks.abort_all();
    while req_tasks.join_next().await.is_some() {}
    Ok(())
}

async fn send_full<S>(
    stream: &mut RequestStream<S, Bytes>,
    status: StatusCode,
    content_type: &str,
    extra_header: Option<(&str, String)>,
    body: Bytes,
) -> Result<()>
where
    S: h3::quic::SendStream<Bytes>,
{
    let mut builder = axum::http::Response::builder()
        .status(status)
        .header("content-type", content_type);
    if let Some((k, v)) = extra_header {
        builder = builder.header(k, v);
    }
    stream
        .send_response(builder.body(()).map_err(|e| anyhow!("resp build: {e}"))?)
        .await
        .map_err(|e| anyhow!("send_response: {e:?}"))?;
    if !body.is_empty() {
        stream
            .send_data(body)
            .await
            .map_err(|e| anyhow!("send_data: {e:?}"))?;
    }
    stream
        .finish()
        .await
        .map_err(|e| anyhow!("finish: {e:?}"))?;
    Ok(())
}

async fn handle_request(
    resolver: RequestResolver<h3_quinn::Connection, Bytes>,
    ctx: SessionContext,
) {
    let Ok((req, mut stream)) = resolver.resolve_request().await else {
        return;
    };
    if req.uri().path() == "/health" {
        let _ = send_full(
            &mut stream,
            StatusCode::OK,
            JSON_CONTENT_TYPE,
            None,
            Bytes::from_static(b"{\"status\":\"ok\"}"),
        )
        .await;
        return;
    }

    let mut raw_body = Vec::new();
    loop {
        match stream.recv_data().await {
            Ok(Some(mut buf)) => {
                if raw_body.len().saturating_add(buf.remaining()) > 16 * 1024 * 1024 {
                    let _ = send_full(
                        &mut stream,
                        StatusCode::PAYLOAD_TOO_LARGE,
                        JSON_CONTENT_TYPE,
                        None,
                        Bytes::from_static(b"{\"error\":\"body too large\"}"),
                    )
                    .await;
                    return;
                }
                let b: Bytes = buf.copy_to_bytes(buf.remaining());
                raw_body.extend_from_slice(&b);
            }
            Ok(None) => break,
            Err(e) => {
                debug!(error = ?e, "h3 request body read failed");
                return;
            }
        }
    }

    let parsed: Result<SqlRequest, String> = match *req.method() {
        Method::GET => parse_get_query(req.uri().query().unwrap_or("")),
        _ => serde_json::from_slice::<SqlRequest>(&raw_body)
            .map_err(|e| format!("invalid JSON body: {e}")),
    };

    let req = match parsed {
        Ok(r) => r,
        Err(msg) => {
            let body = serde_json::json!({"error": msg}).to_string();
            let _ = send_full(
                &mut stream,
                StatusCode::BAD_REQUEST,
                JSON_CONTENT_TYPE,
                None,
                Bytes::from(body),
            )
            .await;
            return;
        }
    };

    match run(&AppState { ctx }, &req).await {
        Ok(payload) => {
            if let Err(e) = send_payload(&mut stream, payload).await {
                debug!(error = %e, "h3 response send failed");
            }
        }
        Err(api_err) => {
            let status = api_err.status;
            let body = serde_json::json!({"error": api_err.message}).to_string();
            let _ = send_full(
                &mut stream,
                status,
                JSON_CONTENT_TYPE,
                None,
                Bytes::from(body),
            )
            .await;
        }
    }
}

async fn send_payload<S>(stream: &mut RequestStream<S, Bytes>, payload: QueryPayload) -> Result<()>
where
    S: h3::quic::SendStream<Bytes>,
{
    let mut builder = axum::http::Response::builder()
        .status(payload.status)
        .header("content-type", &payload.content_type);
    if let Ok(cols) = serde_json::to_string(&payload.columns) {
        builder = builder.header("x-columns", cols);
    }
    stream
        .send_response(builder.body(()).map_err(|e| anyhow!("resp build: {e}"))?)
        .await
        .map_err(|e| anyhow!("send_response: {e:?}"))?;

    match payload.body {
        QueryBody::Full(bytes) => {
            if !bytes.is_empty() {
                stream
                    .send_data(bytes)
                    .await
                    .map_err(|e| anyhow!("send_data: {e:?}"))?;
            }
        }
        QueryBody::Chunks(mut chunks) => {
            while let Some(item) = chunks.next().await {
                match item {
                    Ok(chunk) if chunk.is_empty() => continue,
                    Ok(chunk) => {
                        // Each chunk becomes one h3 send_data call (one or more DATA frames).
                        stream
                            .send_data(chunk)
                            .await
                            .map_err(|e| anyhow!("stream send_data: {e:?}"))?;
                    }
                    Err(e) => {
                        stream.stop_stream(h3::error::Code::H3_INTERNAL_ERROR);
                        return Err(anyhow!("stream body error: {e}"));
                    }
                }
            }
        }
    }
    stream
        .finish()
        .await
        .map_err(|e| anyhow!("stream finish: {e:?}"))?;
    Ok(())
}

fn parse_get_query(q: &str) -> Result<SqlRequest, String> {
    let mut query = None;
    let mut format = None;
    let mut stream = false;
    let mut max_rows = None;
    for pair in q.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match k {
            "query" | "sql" => query = Some(url_decode(v)?),
            "format" => format = Some(url_decode(v)?),
            "stream" => stream = matches!(v, "1" | "true"),
            "max_rows" => {
                max_rows = Some(
                    v.parse::<usize>()
                        .map_err(|e| format!("bad max_rows: {e}"))?,
                )
            }
            _ => {}
        }
    }
    Ok(SqlRequest {
        query: query.ok_or("missing query parameter")?,
        format,
        stream: Some(stream),
        max_rows,
    })
}

fn url_decode(s: &str) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("incomplete percent escape".to_string());
            }
            let hi = hex_val(bytes[i + 1]).ok_or("bad hex digit")?;
            let lo = hex_val(bytes[i + 2]).ok_or("bad hex digit")?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|e| e.to_string())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

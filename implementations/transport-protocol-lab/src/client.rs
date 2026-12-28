//! Minimal loopback clients for HTTP/1.1, HTTP/2 (prior-knowledge) and HTTP/3 (QUIC).
//!
//! Used by integration tests, the `bench` subcommand and the `query` CLI command.
//! Drop implementations close/abort driver tasks so no background tasks survive.

use std::net::SocketAddr;
use std::time::Instant;

use anyhow::{anyhow, Context, Result};
use axum::http::{header, Method, Request, Version};
use bytes::{Buf, Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

use crate::query::{SqlRequest, JSON_CONTENT_TYPE};

/// Timing and body result of one client request.
#[derive(Debug)]
pub struct ClientResponse {
    /// HTTP status code.
    pub status: u16,
    /// HTTP version negotiated on the connection.
    pub version: Version,
    /// `Content-Type` header if present.
    pub content_type: Option<String>,
    /// `x-row-count` header if sent by server.
    pub row_count_header: Option<usize>,
    /// Time to first response DATA byte (or full body if body is empty), in milliseconds.
    pub ttfb_ms: f64,
    /// Total time from request dispatch to end of body, in milliseconds.
    pub total_ms: f64,
    /// Full response body bytes.
    pub body: Bytes,
}

/// HTTP/1.1 keep-alive client wrapping one TCP connection and `http1::SendRequest`.
pub struct H1Client {
    sender: http1::SendRequest<Full<Bytes>>,
    driver: JoinHandle<()>,
}

impl H1Client {
    /// Open a fresh TCP connection and HTTP/1.1 handshake to `addr`.
    pub async fn connect(addr: SocketAddr) -> Result<Self> {
        let stream = TcpStream::connect(addr).await.context("tcp connect h1")?;
        stream.set_nodelay(true)?;
        let (sender, conn) = http1::handshake(TokioIo::new(stream))
            .await
            .context("http1 handshake")?;
        let driver = tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(Self { sender, driver })
    }

    /// Send a SQL query request over the persistent connection.
    pub async fn post_sql(&mut self, req: &SqlRequest) -> Result<ClientResponse> {
        let body = serde_json::to_vec(req)?;
        self.send_json_body(Bytes::from(body)).await
    }

    /// Send raw JSON bytes to `/sql`.
    pub async fn send_json_body(&mut self, body: Bytes) -> Result<ClientResponse> {
        let start = Instant::now();
        self.sender
            .ready()
            .await
            .context("http1 sender not ready")?;
        let request = Request::builder()
            .method(Method::POST)
            .uri("/sql")
            .header(header::CONTENT_TYPE, JSON_CONTENT_TYPE)
            .body(Full::new(body))?;
        let resp = self.sender.send_request(request).await?;
        collect_response(resp, start).await
    }
}

impl Drop for H1Client {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

/// HTTP/2 prior-knowledge client wrapping one `http2::SendRequest` (clones multiplex).
pub struct H2Client {
    sender: http2::SendRequest<Full<Bytes>>,
    driver: JoinHandle<()>,
}

impl H2Client {
    /// Open a TCP connection and perform HTTP/2 prior-knowledge handshake to `addr`.
    pub async fn connect(addr: SocketAddr) -> Result<Self> {
        let stream = TcpStream::connect(addr).await.context("tcp connect h2")?;
        stream.set_nodelay(true)?;
        let (sender, conn) = http2::handshake(TokioExecutor::new(), TokioIo::new(stream)).await?;
        let driver = tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(Self { sender, driver })
    }

    /// Send a SQL query request; clones share the single underlying HTTP/2 connection.
    pub async fn post_sql(&self, req: &SqlRequest) -> Result<ClientResponse> {
        let body = serde_json::to_vec(req)?;
        self.send_json_body(Bytes::from(body)).await
    }

    /// Send raw JSON bytes to `/sql` over a cloned stream sender.
    pub async fn send_json_body(&self, body: Bytes) -> Result<ClientResponse> {
        let start = Instant::now();
        let mut sender = self.sender.clone();
        sender.ready().await.context("http2 sender not ready")?;
        let request = Request::builder()
            .method(Method::POST)
            .uri("/sql")
            .header(header::CONTENT_TYPE, JSON_CONTENT_TYPE)
            .body(Full::new(body))?;
        let resp = sender.send_request(request).await?;
        collect_response(resp, start).await
    }
}

impl Drop for H2Client {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

/// HTTP/3 client session over one QUIC connection (`h3` SendRequest + background driver).
pub struct H3Client {
    /// Underlying QUIC connection handle.
    pub conn: quinn::Connection,
    sender: h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
    driver: JoinHandle<()>,
    /// Future resolving to whether server accepted 0-RTT early data (when opened in 0-RTT).
    pub zero_rtt_accepted: Option<quinn::ZeroRttAccepted>,
}

impl H3Client {
    /// Connect with normal 1-RTT/abbreviated handshake completion (`into_0rtt` not used).
    pub async fn connect(
        endpoint: &quinn::Endpoint,
        addr: SocketAddr,
        server_name: &str,
    ) -> Result<Self> {
        let connecting = endpoint.connect(addr, server_name)?;
        let conn = connecting.await.context("quic handshake")?;
        Self::from_conn(conn).await
    }

    /// Connect using `Connecting::into_0rtt()` when available, otherwise fall back to handshake.
    ///
    /// Returns `(client, into_0rtt_succeeded)`. `client.zero_rtt_accepted` (if Some)
    /// resolves to true once the server confirms early data was accepted.
    pub async fn connect_0rtt(
        endpoint: &quinn::Endpoint,
        addr: SocketAddr,
        server_name: &str,
    ) -> Result<(Self, bool)> {
        let connecting = endpoint.connect(addr, server_name)?;
        match connecting.into_0rtt() {
            Ok((conn, accepted)) => {
                let mut client = Self::from_conn(conn).await?;
                client.zero_rtt_accepted = Some(accepted);
                Ok((client, true))
            }
            Err(c) => {
                let conn = c.await.context("quic fallback handshake")?;
                let client = Self::from_conn(conn).await?;
                Ok((client, false))
            }
        }
    }

    /// Wrap an established `quinn::Connection` in an HTTP/3 session.
    pub async fn from_conn(conn: quinn::Connection) -> Result<Self> {
        let quic = h3_quinn::Connection::new(conn.clone());
        let (mut h3_driver, sender) =
            h3::client::new::<h3_quinn::Connection, h3_quinn::OpenStreams>(quic)
                .await
                .map_err(|e| anyhow!("h3 client init: {e:?}"))?;
        let driver = tokio::spawn(async move {
            let _ = futures::future::poll_fn(|cx| h3_driver.poll_close(cx)).await;
        });
        Ok(Self {
            conn,
            sender,
            driver,
            zero_rtt_accepted: None,
        })
    }

    /// POST a SQL request and read all response DATA frames into memory.
    pub async fn post_sql(&self, req: &SqlRequest) -> Result<ClientResponse> {
        let body = serde_json::to_vec(req)?;
        self.send_json_body(Bytes::from(body)).await
    }

    /// GET a URL path (e.g. `/sql?query=...`) over this HTTP/3 connection.
    pub async fn get(&self, uri: &str) -> Result<ClientResponse> {
        let start = Instant::now();
        let req = axum::http::Request::get(format!("https://localhost{uri}"))
            .body(())
            .map_err(|e| anyhow!("request build: {e}"))?;
        self.run_h3_request(start, req, None).await
    }

    /// POST raw JSON bytes and read the response.
    pub async fn send_json_body(&self, body: Bytes) -> Result<ClientResponse> {
        let start = Instant::now();
        let req = axum::http::Request::post("https://localhost/sql")
            .header(header::CONTENT_TYPE, JSON_CONTENT_TYPE)
            .body(())
            .map_err(|e| anyhow!("request build: {e}"))?;
        self.run_h3_request(start, req, Some(body)).await
    }

    async fn run_h3_request(
        &self,
        start: Instant,
        req: axum::http::Request<()>,
        body: Option<Bytes>,
    ) -> Result<ClientResponse> {
        let mut sender = self.sender.clone();
        let mut stream = sender
            .send_request(req)
            .await
            .map_err(|e| anyhow!("h3 send_request: {e:?}"))?;
        if let Some(body) = body {
            stream
                .send_data(body)
                .await
                .map_err(|e| anyhow!("h3 request send_data: {e:?}"))?;
        }
        stream
            .finish()
            .await
            .map_err(|e| anyhow!("h3 request finish: {e:?}"))?;

        let resp = stream
            .recv_response()
            .await
            .map_err(|e| anyhow!("h3 recv_response: {e:?}"))?;
        let status = resp.status().as_u16();
        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let row_count_header = resp
            .headers()
            .get("x-row-count")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<usize>().ok());

        let mut out = BytesMut::new();
        let mut ttfb_ms = None;
        while let Some(mut buf) = stream
            .recv_data()
            .await
            .map_err(|e| anyhow!("h3 recv_data: {e:?}"))?
        {
            if ttfb_ms.is_none() {
                ttfb_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
            }
            let chunk: Bytes = buf.copy_to_bytes(buf.remaining());
            out.extend_from_slice(&chunk);
        }
        let total_ms = start.elapsed().as_secs_f64() * 1000.0;
        Ok(ClientResponse {
            status,
            version: Version::HTTP_3,
            content_type,
            row_count_header,
            ttfb_ms: ttfb_ms.unwrap_or(total_ms),
            total_ms,
            body: out.freeze(),
        })
    }
}

impl Drop for H3Client {
    fn drop(&mut self) {
        self.conn.close(0u32.into(), b"client closed");
        self.driver.abort();
    }
}

async fn collect_response(
    resp: hyper::Response<hyper::body::Incoming>,
    start: Instant,
) -> Result<ClientResponse> {
    let status = resp.status().as_u16();
    let version = resp.version();
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let row_count_header = resp
        .headers()
        .get("x-row-count")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());

    let mut body = resp.into_body();
    let mut out = BytesMut::new();
    let mut ttfb_ms = None;
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| anyhow!("body frame: {e}"))?;
        if frame.is_data() {
            if ttfb_ms.is_none() {
                ttfb_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
            }
            if let Ok(data) = frame.into_data() {
                out.extend_from_slice(&data);
            }
        }
    }
    let total_ms = start.elapsed().as_secs_f64() * 1000.0;
    Ok(ClientResponse {
        status,
        version,
        content_type,
        row_count_header,
        ttfb_ms: ttfb_ms.unwrap_or(total_ms),
        total_ms,
        body: out.freeze(),
    })
}

/// Count rows of a response body given its content type (for bench and CLI checks).
pub fn count_response_rows(resp: &ClientResponse) -> Result<usize> {
    if let Some(n) = resp.row_count_header {
        return Ok(n);
    }
    let ct = resp.content_type.as_deref().unwrap_or("");
    if ct.starts_with(crate::query::ARROW_IPC_CONTENT_TYPE) {
        let batches =
            crate::query::decode_arrow_ipc(&resp.body).map_err(|e| anyhow!("arrow decode: {e}"))?;
        Ok(batches
            .iter()
            .map(arrow::record_batch::RecordBatch::num_rows)
            .sum())
    } else if ct.starts_with(crate::query::NDJSON_CONTENT_TYPE) {
        Ok(resp.body.iter().filter(|&&b| b == b'\n').count())
    } else {
        let v: serde_json::Value = serde_json::from_slice(&resp.body)?;
        Ok(v.get("row_count").and_then(|x| x.as_u64()).unwrap_or(0) as usize)
    }
}

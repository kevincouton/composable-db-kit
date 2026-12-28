//! Transport & connection protocol laboratory over a shared embedded DataFusion 46 engine.
//!
//! Compares three transports against the same in-memory `SessionContext` and
//! `MemTable` fixture:
//!
//! * **HTTP/1.1** ([`serve_h1`]): keep-alive buffered JSON responses, chunked
//!   NDJSON or Arrow IPC streaming bodies.
//! * **HTTP/2** ([`serve_h2`]): cleartext h2 prior-knowledge (`hyper` HTTP/2
//!   connection builder) with multiplexed concurrent requests over one TCP
//!   connection.
//! * **HTTP/3 / QUIC** ([`serve_h3`], [`start_h3_server`]): `quinn` 0.11 +
//!   `h3` 0.0.8 + `h3-quinn` 0.0.10, self-signed TLS 1.3 (`rcgen` + rustls 0.23),
//!   `RootCertStore`-verified clients, session resumption and 0-RTT early data.
//!
//! Serialization: JSON (`application/json`), newline-delimited JSON stream
//! (`application/x-ndjson`), or Arrow IPC stream
//! (`application/vnd.apache.arrow.stream` — see [`query::ARROW_IPC_CONTENT_TYPE`]).

#![warn(missing_docs)]

pub mod bench;
pub mod client;
pub mod engine;
pub mod http;
pub mod http3;
pub mod query;
pub mod server;
pub mod tls;

pub use http3::{serve_h3, start_h3_server, H3ServerHandle};
pub use server::{serve_h1, serve_h2};

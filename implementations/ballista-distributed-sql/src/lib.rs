//! Multi-process distributed SQL reference built on Apache Ballista and Apache DataFusion.
//!
//! The crate has three roles:
//! - `server` runs standalone Ballista scheduler and executor gRPC/Arrow Flight servers.
//! - `cluster` spawns and supervises a real multi-process cluster on loopback with clean shutdown.
//! - `dataset` and `query` generate deterministic Parquet data and verify that distributed results
//!   match single-node DataFusion results exactly.

#![warn(missing_docs)]

pub mod cluster;
pub mod dataset;
pub mod query;
pub mod server;

//! Storage format and layout shootout over DataFusion 46.
//!
//! Compares three physical storage layouts behind the same SQL engine:
//! - Parquet (columnar container, snappy / zstd / uncompressed)
//! - Avro OCF (row-oriented container, null / deflate / snappy)
//! - Arrow IPC file format (uncompressed in-memory columnar layout on disk)

#![warn(missing_docs)]

pub mod avro_write;
pub mod bench;
pub mod engine;
pub mod ipc;

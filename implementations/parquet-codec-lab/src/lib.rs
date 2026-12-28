//! Parquet codec laboratory: encode once, compare size and SQL query latency across codecs.
//!
//! The crate keeps DataFusion's SQL execution seam (`SessionContext` + `ListingTable`) and
//! changes the Parquet `WriterProperties` compression link, so codec comparisons isolate
//! storage encoding from query-engine changes.

#![warn(missing_docs)]

pub mod bench;
pub mod codec;
pub mod datagen;
pub mod engine;
pub mod observability;
pub mod synthetic;

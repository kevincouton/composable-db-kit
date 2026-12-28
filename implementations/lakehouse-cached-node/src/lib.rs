//! Stateless SQL query node over Parquet on S3-compatible storage.
//!
//! Composable seams (see composable-db-kit docs):
//!   SQL -> sqlparser-rs (inside DataFusion) -> DataFusion planner/executor
//!        -> TableProvider (ListingTable) -> object_store (S3/MinIO) -> results
//!
//! The node is stateless: all bytes live in object storage; all derived state
//! (caches, statistics) is rebuilt per process or kept only in memory.

#![warn(missing_docs)]

pub mod cache;
pub mod datagen;
pub mod engine;
pub mod observability;

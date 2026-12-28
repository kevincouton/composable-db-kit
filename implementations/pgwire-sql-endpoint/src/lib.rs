//! Postgres wire-protocol endpoint over Parquet tables.
//!
//! lakehouse-sql-node + pgwire: the exact same composable seams
//!   SQL -> sqlparser-rs (inside DataFusion) -> DataFusion planner/executor
//!        -> TableProvider (ListingTable) -> object_store (local or S3) -> results
//! with one extra seam on the front:
//!   Postgres wire protocol (pgwire) -> simple-query handler -> the engine above
//!
//! Result: psql, Metabase, DBeaver, and every Postgres driver on the planet can
//! query your Parquet tables without a custom client. The endpoint is read-only
//! and stateless: transactions and the extended query protocol are answered with
//! honest errors instead of fake success.

pub mod datagen;
pub mod engine;
pub mod observability;
pub mod wire;

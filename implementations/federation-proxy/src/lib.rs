//! SQL federation proxy: one SQL endpoint over many heterogeneous sources with
//! AST-level security rewriting, per the `sql-federation-proxy` archetype.
//!
//! Composable seams, in query order:
//!
//! ```text
//! psql/driver
//!   -> pgwire (src/wire.rs)                Postgres wire front; simple queries only
//!   -> sqlparser 0.54 (src/rewrite.rs)     parse -> rewrite AST (RLS) -> re-emit text
//!   -> audit (src/audit.rs)                one tracing INFO event per statement
//!   -> datafusion SessionContext (src/engine.rs)
//!   -> TableProvider per source (src/sources.rs)
//!        - ListingTable over Parquet files (local dir or s3://)
//!        - JsonApiTableProvider over a trait-abstracted HTTP-JSON "API"
//! ```

pub mod audit;
pub mod engine;
pub mod observability;
pub mod rewrite;
pub mod sources;
pub mod wire;

//! HTTP JSON API over a stateless DataFusion SQL engine on Parquet.
//!
//! Web-backend taste of the `lakehouse-sql-node` archetype (see composable-db-kit
//! docs). Composable seams:
//!
//! ```text
//! HTTP clients ──▶ [tower: concurrency cap + load shed + timeout] ──▶ axum handlers
//!     │ one shared SessionContext (GreedyMemoryPool + target_partitions)
//!     ▼
//! SQL → sqlparser AST (read-only gate) → DataFusion planner/executor
//!     → ListingTable → object_store (local disk or S3) → RecordBatch → JSON rows
//! ```
//!
//! The service is stateless: all bytes live in the table location; derived state
//! (caches, statistics) is rebuilt per process or kept only in memory.

pub mod engine;
pub mod http;
pub mod observability;

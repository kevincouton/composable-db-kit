//! Avro-over-HTTP SQL API over a stateless DataFusion engine.
//!
//! Kafka/schema-registry taste of the `lakehouse-sql-node` archetype (see
//! composable-db-kit docs): the same read-only-gated SQL engine as
//! http-json-api, but `POST /sql` can answer with an **Avro object container
//! file** whose writer schema is derived from the Arrow result schema — the
//! lingua franca of schema-registry ecosystems. Composable seams:
//!
//! ```text
//! HTTP clients ──▶ [tower: concurrency cap + load shed + timeout] ──▶ axum handlers
//!     │ one shared SessionContext (GreedyMemoryPool + target_partitions)
//!     ▼
//! SQL → sqlparser AST (read-only gate) → DataFusion planner/executor
//!     → ListingTable (Parquet or Avro files) → object_store → RecordBatch
//!     → JSON rows  OR  → Avro container (writer schema ← Arrow schema)
//! ```
//!
//! The service is stateless: all bytes live in the table location; derived
//! state (caches, statistics) is rebuilt per process or kept only in memory.

pub mod avro;
pub mod engine;
pub mod http;
pub mod observability;

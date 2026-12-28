//! Hybrid streaming table: hot Arrow batches in memory + cold Parquet files,
//! one SQL surface over both.
//!
//! Composable seams (see composable-db-kit docs):
//!   ingest -> datagen (Arrow RecordBatches) -> HotBuffer (in-memory MemTable)
//!   flush  -> HotBuffer drained -> ArrowWriter -> Parquet files in data-dir
//!   query  -> SQL -> DataFusion planner -> HybridTableProvider
//!          -> UnionExec( MemTable scan , ListingTable(Parquet) scan )
//!
//! Archetype: `hybrid-streaming-db` (blueprints/archetypes.json).

pub mod datagen;
pub mod engine;
pub mod hybrid;
pub mod observability;

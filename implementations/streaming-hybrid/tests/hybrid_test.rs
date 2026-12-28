//! Integration tests: the freshness-dial loop over local temp dirs (no network).
//!
//! Covers: hot-only visibility, cold visibility after flush, double-flush file
//! accounting, exact hot+cold aggregates, and projection pushdown correctness.

use datafusion::arrow::array::{Array, Int64Array, StringViewArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use streaming_hybrid::datagen::{generate_batches, CATEGORIES};
use streaming_hybrid::engine::HybridEngine;

/// Run `sql` and return all batches.
async fn query(
    engine: &HybridEngine,
    sql: &str,
) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
    engine.query(sql).await.expect("query").0
}

/// Single-row, single-Int64-column result (e.g. COUNT(*)).
async fn query_i64(engine: &HybridEngine, sql: &str) -> i64 {
    let batches = query(engine, sql).await;
    let col = cast(batches[0].column(0), &DataType::Int64).expect("cast to Int64");
    col.as_any().downcast_ref::<Int64Array>().unwrap().value(0)
}

#[tokio::test]
async fn ingest_then_query_sees_hot_rows_only() {
    let dir = tempfile::tempdir().unwrap();
    let engine = HybridEngine::open(dir.path()).await.unwrap();

    assert_eq!(engine.ingest(10_000).await.unwrap(), 10_000);
    let status = engine.status().await;
    assert_eq!(status.hot_rows, 10_000);
    assert_eq!(status.cold_files, 0, "no flush yet");

    // Cold tier is empty: the provider must serve a hot-only scan.
    assert_eq!(
        query_i64(&engine, "SELECT COUNT(*) FROM events").await,
        10_000
    );
}

#[tokio::test]
async fn flush_moves_rows_to_cold_and_query_sees_both() {
    let dir = tempfile::tempdir().unwrap();
    let engine = HybridEngine::open(dir.path()).await.unwrap();

    engine.ingest(10_000).await.unwrap();
    let (path, rows) = engine.flush().await.unwrap().expect("flush wrote a file");
    assert_eq!(rows, 10_000);
    assert!(path.extension().is_some_and(|e| e == "parquet"));

    let status = engine.status().await;
    assert_eq!(status.hot_rows, 0, "buffer drained");
    assert_eq!(status.cold_files, 1);
    assert!(status.cold_bytes > 0);

    // All rows now cold, none hot.
    assert_eq!(
        query_i64(&engine, "SELECT COUNT(*) FROM events").await,
        10_000
    );
}

#[tokio::test]
async fn flush_twice_tracks_file_count_and_counts() {
    let dir = tempfile::tempdir().unwrap();
    let engine = HybridEngine::open(dir.path()).await.unwrap();

    engine.ingest(5_000).await.unwrap();
    engine.flush().await.unwrap().expect("first flush");
    engine.ingest(3_000).await.unwrap();
    engine.flush().await.unwrap().expect("second flush");

    let status = engine.status().await;
    assert_eq!(status.cold_files, 2, "one Parquet file per flush");
    assert_eq!(status.hot_rows, 0);
    assert_eq!(
        query_i64(&engine, "SELECT COUNT(*) FROM events").await,
        8_000
    );

    // Rows ingested after both flushes are hot-only on top of the cold base.
    engine.ingest(2_000).await.unwrap();
    assert_eq!(
        query_i64(&engine, "SELECT COUNT(*) FROM events").await,
        10_000
    );
}

/// Independent expected value: qty = id % 100 + 1 over ids [start, start+rows).
fn expected_sum_qty(start: i64, rows: i64) -> i64 {
    (0..rows).map(|i| (start + i) % 100 + 1).sum()
}

#[tokio::test]
async fn aggregation_across_hot_and_cold_returns_exact_totals() {
    let dir = tempfile::tempdir().unwrap();
    let engine = HybridEngine::open(dir.path()).await.unwrap();

    // ids [0, 12_000) -> cold; ids [12_000, 15_000) -> hot.
    engine.ingest(12_000).await.unwrap();
    engine.flush().await.unwrap();
    engine.ingest(3_000).await.unwrap();

    let total_rows = query_i64(&engine, "SELECT COUNT(*) FROM events").await;
    assert_eq!(total_rows, 15_000);

    let total_qty = query_i64(&engine, "SELECT SUM(qty) FROM events").await;
    assert_eq!(
        total_qty,
        expected_sum_qty(0, 15_000),
        "hot+cold SUM must equal the closed-form total"
    );

    // GROUP BY category: id % 6 round-robin -> exactly 2_500 rows per category.
    let batches = query(
        &engine,
        "SELECT category, COUNT(*) AS c, SUM(qty) AS s \
         FROM events GROUP BY category ORDER BY category",
    )
    .await;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 6);

    let mut seen = Vec::new();
    for batch in &batches {
        // DataFusion dictionary-encodes string group keys; cast back for assertions.
        let cats = cast(batch.column(0), &DataType::Utf8View).expect("cast category");
        let cats = cats.as_any().downcast_ref::<StringViewArray>().unwrap();
        let cs = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            seen.push((cats.value(i).to_string(), cs.value(i)));
        }
    }
    for (i, cat) in CATEGORIES.iter().enumerate() {
        let (name, count) = &seen[i];
        assert_eq!(name, cat);
        assert_eq!(*count, 2_500, "{cat} must hold rows where id % 6 == {i}");
    }
}

#[tokio::test]
async fn projection_pushdown_selects_subset_of_columns() {
    let dir = tempfile::tempdir().unwrap();
    let engine = HybridEngine::open(dir.path()).await.unwrap();

    engine.ingest(1_000).await.unwrap();
    engine.flush().await.unwrap();
    engine.ingest(500).await.unwrap();

    let batches = query(&engine, "SELECT id, qty FROM events").await;
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1_500);

    for batch in &batches {
        assert_eq!(batch.num_columns(), 2, "only id and qty are projected");
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.schema().field(1).name(), "qty");
        assert_eq!(batch.column(0).data_type(), &DataType::Int64);
        assert_eq!(batch.column(1).data_type(), &DataType::Int32);
    }
}

#[tokio::test]
async fn filter_pushdown_applies_to_both_tiers() {
    let dir = tempfile::tempdir().unwrap();
    let engine = HybridEngine::open(dir.path()).await.unwrap();

    engine.ingest(6_000).await.unwrap(); // ids [0, 6000): hot
    engine.flush().await.unwrap();
    engine.ingest(6_000).await.unwrap(); // ids [6000, 12000): hot

    // category = 'cat-0' <=> id % 6 == 0. ids [0,12000) -> 2000 matches.
    let n = query_i64(
        &engine,
        "SELECT COUNT(*) FROM events WHERE category = 'cat-0'",
    )
    .await;
    assert_eq!(n, 2_000, "filter must apply to hot rows AND cold rows");

    // Narrow numeric filter spanning both tiers: id >= 5995 and id < 6005.
    let n = query_i64(
        &engine,
        "SELECT COUNT(*) FROM events WHERE id >= 5995 AND id < 6005",
    )
    .await;
    assert_eq!(n, 10, "predicate across the hot/cold seam must be exact");
}

#[tokio::test]
async fn flush_empty_buffer_is_a_noop() {
    let dir = tempfile::tempdir().unwrap();
    let engine = HybridEngine::open(dir.path()).await.unwrap();
    assert!(engine.flush().await.unwrap().is_none());
    let status = engine.status().await;
    assert_eq!(status.cold_files, 0);
    assert_eq!(query_i64(&engine, "SELECT COUNT(*) FROM events").await, 0);
}

#[tokio::test]
async fn deterministic_generator_batches_are_reproducible() {
    let a = generate_batches(0, 10_000).unwrap();
    let b = generate_batches(0, 10_000).unwrap();
    assert_eq!(a.len(), b.len());
    for (ba, bb) in a.iter().zip(b.iter()) {
        assert_eq!(ba, bb);
    }
    let c = generate_batches(10_000, 5_000).unwrap();
    let first_c_id = c[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(first_c_id, 10_000, "start_id must seed the id column");
}

//! Integration test: the seam chain over local Parquet (no network dependency — CI-safe).
//!
//! Verifies the generated data AND the query-execution path the wire handler
//! uses (`wire::dispatch_sql`), including the honest-error paths for
//! transactions and unsupported statements.

use std::path::PathBuf;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, TimestampMillisecondArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use pgwire::api::results::Response;
use pgwire_sql_endpoint::datagen::{self, BASE_TS_MILLIS};
use pgwire_sql_endpoint::engine;
use pgwire_sql_endpoint::wire;

/// Unique output dir per call: all tests in this binary share one process id,
/// and tokio runs them in parallel — a pid-only path races on remove_dir_all.
static DIR_N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

async fn test_ctx(rows: usize) -> (SessionContext, PathBuf) {
    let out = std::env::temp_dir().join(format!(
        "pgwire-sql-endpoint-itest-{}-{}",
        std::process::id(),
        DIR_N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&out);
    // 120_000 rows, 1 file -> 6 category blocks of 20_000 rows each.
    let paths = datagen::generate(rows, 1, &out).await.unwrap();
    assert_eq!(paths.len(), 1);

    let ctx = engine::build_context(&[]).await.unwrap();
    engine::register_parquet(&ctx, "events", out.to_str().unwrap())
        .await
        .unwrap();
    (ctx, out)
}

#[tokio::test]
async fn generated_data_aggregates_match_expectation() {
    let (ctx, out) = test_ctx(120_000).await;

    let (batches, _) = engine::run_query(
        &ctx,
        "SELECT category, COUNT(*) AS c, SUM(qty) AS s \
         FROM events GROUP BY category ORDER BY category",
    )
    .await
    .unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 6, "expected one row per category");

    let mut counts = Vec::new();
    for batch in &batches {
        // DataFusion dictionary-encodes Utf8 group keys; cast back for assertions.
        let cats = cast(batch.column(0), &DataType::Utf8).expect("cast category to Utf8");
        let cats = cats
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .unwrap();
        let cs = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            counts.push((cats.value(i).to_string(), cs.value(i)));
        }
    }
    assert!(
        counts.iter().all(|(_, c)| *c == 20_000),
        "each category block must hold 20k rows"
    );
    assert!(counts.iter().any(|(name, _)| name == "cat-3"));

    let _ = std::fs::remove_dir_all(&out);
}

#[tokio::test]
async fn dispatch_sql_runs_boolean_and_timestamp_predicates() {
    let (ctx, out) = test_ctx(60_000).await;

    // Boolean predicate: active is true for exactly half of the deterministic data.
    let resp = wire::dispatch_sql(&ctx, "SELECT COUNT(*) AS c FROM events WHERE active").await;
    let Response::Query(qr) = resp else {
        panic!("expected query response")
    };
    let rows: Vec<_> = qr.data_rows().collect().await;
    assert_eq!(rows.len(), 1);

    // Timestamp predicate: all rows are within one day of BASE_TS_MILLIS.
    let resp = wire::dispatch_sql(
        &ctx,
        "SELECT COUNT(*) AS c FROM events WHERE ts >= to_timestamp_millis(1704067200000)",
    )
    .await;
    let Response::Query(qr) = resp else {
        panic!("expected query response")
    };
    let rows: Vec<_> = qr.data_rows().collect().await;
    assert_eq!(rows.len(), 1);

    // The engine sees the same values the wire path encodes.
    let (batches, _) = engine::run_query(
        &ctx,
        "SELECT COUNT(*) AS c, MIN(ts) AS min_ts FROM events WHERE active",
    )
    .await
    .unwrap();
    let c = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        c.value(0),
        30_000,
        "half of 60k deterministic rows are active"
    );
    let min_ts = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap();
    assert_eq!(min_ts.value(0), BASE_TS_MILLIS + 2);

    let _ = std::fs::remove_dir_all(&out);
}

#[tokio::test]
async fn dispatch_sql_rejects_transactions_honestly() {
    let ctx = engine::build_context(&[]).await.unwrap();
    for sql in ["BEGIN", "COMMIT", "ROLLBACK", "START TRANSACTION"] {
        let resp = wire::dispatch_sql(&ctx, sql).await;
        assert!(
            matches!(resp, Response::Error(_)),
            "{sql} must produce an error response"
        );
    }
}

#[tokio::test]
async fn dispatch_sql_surfaces_query_errors_as_error_responses() {
    let (ctx, out) = test_ctx(1_000).await;
    let resp = wire::dispatch_sql(&ctx, "SELECT * FROM no_such_table").await;
    assert!(
        matches!(resp, Response::Error(_)),
        "unknown table must be an error response"
    );
    let _ = std::fs::remove_dir_all(&out);
}

#[tokio::test]
async fn shared_ctx_is_usable_from_a_reference() {
    let (ctx, out) = test_ctx(1_000).await;
    let shared = Arc::new(ctx);
    let resp = wire::dispatch_sql(&shared, "SELECT COUNT(*) FROM events").await;
    assert!(matches!(resp, Response::Query(_)));
    let _ = std::fs::remove_dir_all(&out);
}

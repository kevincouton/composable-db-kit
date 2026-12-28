//! Integration tests: full router hit in-process via `oneshot` (no network —
//! CI has no services). The Parquet fixture is written to a temp dir with the
//! parquet crate.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    BooleanArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_json_api::engine::{self, EngineConfig};
use http_json_api::http::{self, AppState};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use tower::ServiceExt;

const TS_2021_01_01_MS: i64 = 1_609_459_200_000; // 2021-01-01T00:00:00Z

/// 3-row fixture exercising every JSON-supported type (and nulls).
fn write_fixture(dir: &Path, rows: usize) -> PathBuf {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).unwrap();
    let path = dir.join("events.parquet");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("active", DataType::Boolean, true),
        Field::new("score", DataType::Float64, true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
    ]));

    let n = rows as i64;
    let ids = Int64Array::from_iter_values(1..=n);
    let names = StringArray::from_iter_values((1..=n).map(|i| format!("user-{}", i % 100)));
    let active = BooleanArray::from_iter((1..=n).map(|i| Some(i % 2 == 0)));
    let score: Float64Array = (1..=n)
        .map(|i| {
            if i % 3 == 0 {
                None
            } else {
                Some(i as f64 + 0.5)
            }
        })
        .collect();
    let ts = TimestampMillisecondArray::from_iter((1..=n).map(|i| {
        if i % 5 == 0 {
            None
        } else {
            Some(TS_2021_01_01_MS + i * 1500)
        }
    }));

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(ids),
            Arc::new(names),
            Arc::new(active),
            Arc::new(score),
            Arc::new(ts),
        ],
    )
    .unwrap();

    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    path
}

async fn test_router(rows: usize, max_concurrency: usize) -> (Router, tempfile::TempDir) {
    // Unique per test (not keyed on `rows`) so parallel tests never share or
    // remove_dir_all each other's live Parquet file; TempDir cleans up on drop.
    let dir = tempfile::tempdir().expect("create unique tempdir for test");
    write_fixture(dir.path(), rows);
    let location = dir.path().to_str().unwrap().to_string();

    let mut cfg = EngineConfig::new("events", location.clone());
    cfg.target_partitions = 4;
    cfg.memory_pool_bytes = 64 * 1024 * 1024;
    let ctx = engine::build_context(&cfg).await.unwrap();
    engine::register_parquet(&ctx, "events", &location)
        .await
        .unwrap();
    let router = http::build_router(AppState { ctx }, max_concurrency, Duration::from_secs(30));
    (router, dir)
}

fn post_json(uri: &str, body: Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_string(&body).unwrap()))
        .unwrap()
}

async fn body_json(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

// ---------------------------------------------------------------------------

#[tokio::test]
async fn health_returns_ok() {
    let (router, _dir) = test_router(3, 8).await;
    let resp = router
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await, json!({"status": "ok"}));
}

#[tokio::test]
async fn select_returns_exact_rows() {
    let (router, _dir) = test_router(3, 8).await;
    let resp = router
        .clone()
        .oneshot(post_json(
            "/sql",
            json!({"query": "SELECT id, name, active, score, ts FROM events ORDER BY id"}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_json(resp).await;

    assert_eq!(
        body["columns"],
        json!(["id", "name", "active", "score", "ts"])
    );
    assert_eq!(body["row_count"], 3);
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    // Int64, Utf8, Boolean, Float64, Timestamp(millisecond → RFC3339), nulls.
    assert_eq!(
        rows[0],
        json!([1, "user-1", false, 1.5, "2021-01-01T00:00:01.500Z"])
    );
    assert_eq!(
        rows[1],
        json!([2, "user-2", true, 2.5, "2021-01-01T00:00:03Z"])
    );
    assert_eq!(
        rows[2],
        json!([3, "user-3", false, Value::Null, "2021-01-01T00:00:04.500Z"])
    );
    assert!(body["elapsed_ms"].as_u64().is_some());
}

#[tokio::test]
async fn group_by_resolves_dictionary_encoded_strings() {
    let (router, _dir) = test_router(3, 8).await;
    let resp = router
        .oneshot(post_json(
            "/sql",
            json!({"query": "SELECT name, COUNT(*) AS c FROM events GROUP BY name ORDER BY name"}),
        ))
        .await
        .unwrap();
    let status = resp.status();
    let body = body_json(resp).await;
    if status != StatusCode::OK {
        panic!("unexpected status {status}, body: {body}");
    }
    assert_eq!(body["columns"], json!(["name", "c"]));
    assert_eq!(
        body["rows"],
        json!([["user-1", 1], ["user-2", 1], ["user-3", 1]])
    );
}

#[tokio::test]
async fn max_rows_truncates_output() {
    let (router, _dir) = test_router(10, 8).await;
    let resp = router
        .oneshot(post_json(
            "/sql",
            json!({"query": "SELECT id FROM events ORDER BY id", "max_rows": 4}),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = body_json(resp).await;
    assert_eq!(body["row_count"], 4);
    assert_eq!(body["rows"], json!([[1], [2], [3], [4]]));
}

#[tokio::test]
async fn write_statements_are_rejected_400() {
    let (router, _dir) = test_router(3, 8).await;
    for sql in [
        "INSERT INTO events VALUES (99, 'mallory', true, 1.0, NULL)",
        "CREATE TABLE evil AS SELECT 1",
        "DELETE FROM events",
    ] {
        let resp = router
            .clone()
            .oneshot(post_json("/sql", json!({"query": sql})))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "for: {sql}");
        let body = body_json(resp).await;
        assert_eq!(body["error"], "only read-only queries are allowed");
    }
}

#[tokio::test]
async fn malformed_sql_is_rejected_400() {
    let (router, _dir) = test_router(3, 8).await;
    let resp = router
        .oneshot(post_json("/sql", json!({"query": "SELEC oops"})))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body = body_json(resp).await;
    assert!(body["error"].as_str().unwrap().contains("parse error"));
}

/// Burst against a 1-permit stack with a real (non-trivial) query: the first
/// request holds the permit for the query duration; the rest must be shed with
/// 503 rather than queue forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrency_limit_sheds_burst_with_503() {
    let (router, _dir) = test_router(200_000, 1).await;
    let mut handles = Vec::new();
    for _ in 0..8 {
        let r = router.clone();
        handles.push(tokio::spawn(async move {
            r.oneshot(post_json(
                "/sql",
                json!({"query": "SELECT name, COUNT(*) AS c FROM events GROUP BY name"}),
            ))
            .await
            .unwrap()
            .status()
        }));
    }
    let mut statuses = Vec::new();
    for h in handles {
        statuses.push(h.await.unwrap());
    }
    let rejected = statuses
        .iter()
        .filter(|s| **s == StatusCode::SERVICE_UNAVAILABLE)
        .count();
    let ok = statuses.iter().filter(|s| **s == StatusCode::OK).count();
    assert!(ok >= 1, "expected at least one success, got {statuses:?}");
    assert!(
        rejected >= 1,
        "expected at least one 503 from load shed, got {statuses:?}"
    );
}

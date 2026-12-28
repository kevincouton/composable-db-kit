//! Loopback integration tests for HTTP/1.1, HTTP/2 prior-knowledge, and HTTP/3 QUIC.
//!
//! Loopback `127.0.0.1:0` needs no external service (network-free for CI). Servers
//! are shut down cleanly via oneshot handles and `Drop`-aborted client drivers.

use std::sync::Arc;

use arrow::array::Int64Array;
use serde_json::{json, Value};
use tokio::sync::oneshot;
use transport_protocol_lab::client::{H1Client, H2Client, H3Client};
use transport_protocol_lab::engine::{build_context_with_fixture, preset_query};
use transport_protocol_lab::query::{
    decode_arrow_ipc, decode_ndjson, SqlRequest, ARROW_IPC_CONTENT_TYPE,
};
use transport_protocol_lab::{http3, server, tls};

fn sql_req(sql: &str, format: &str, stream: bool) -> SqlRequest {
    SqlRequest {
        query: sql.to_string(),
        format: Some(format.to_string()),
        stream: Some(stream),
        max_rows: None,
    }
}

fn expected_tiny_rows() -> Vec<Value> {
    (0..10i64)
        .map(|i| json!([i, i % 10_000, (i * 31) % 10_007]))
        .collect()
}

fn expected_tiny_ndjson() -> Vec<Value> {
    (0..10i64)
        .map(|i| json!({"id": i, "grp": i % 10_000, "val": (i * 31) % 10_007}))
        .collect()
}

fn extract_id_col(batches: &[arrow::record_batch::RecordBatch]) -> Vec<i64> {
    let mut out = Vec::new();
    for b in batches {
        let col = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 id column");
        out.extend(col.values().iter().copied());
    }
    out
}

async fn start_h1(
    ctx: datafusion::execution::context::SessionContext,
) -> (
    std::net::SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        server::serve_h1(listener, ctx, async move {
            let _ = rx.await;
        })
        .await
    });
    (addr, tx, handle)
}

async fn start_h2(
    ctx: datafusion::execution::context::SessionContext,
) -> (
    std::net::SocketAddr,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        server::serve_h2(listener, ctx, async move {
            let _ = rx.await;
        })
        .await
    });
    (addr, tx, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h1_keepalive_roundtrip_exact_rows_and_streaming() {
    let ctx = build_context_with_fixture("events", 100_000, 2).unwrap();
    let (addr, tx, handle) = start_h1(ctx).await;

    let mut client = H1Client::connect(addr).await.unwrap();
    let sql = preset_query("tiny").unwrap();
    let r1 = client.post_sql(&sql_req(sql, "json", false)).await.unwrap();
    assert_eq!(r1.status, 200);
    assert_eq!(r1.version, axum::http::Version::HTTP_11);
    assert_eq!(r1.content_type.as_deref(), Some("application/json"));
    let body: Value = serde_json::from_slice(&r1.body).unwrap();
    assert_eq!(body["row_count"], 10);
    assert_eq!(body["rows"], Value::Array(expected_tiny_rows()));

    let r2 = client.post_sql(&sql_req(sql, "json", true)).await.unwrap();
    assert_eq!(r2.status, 200);
    assert_eq!(r2.version, axum::http::Version::HTTP_11);
    assert_eq!(r2.content_type.as_deref(), Some("application/x-ndjson"));
    assert_eq!(decode_ndjson(&r2.body).unwrap(), expected_tiny_ndjson());

    let group_sql = "SELECT CAST(id % 3 AS VARCHAR) AS label, COUNT(*) AS c FROM events WHERE id < 9 GROUP BY label ORDER BY label";
    let rg = client
        .post_sql(&sql_req(group_sql, "json", false))
        .await
        .unwrap();
    assert_eq!(
        rg.status,
        200,
        "group by failed: {:?}",
        String::from_utf8_lossy(&rg.body)
    );
    let gb: Value = serde_json::from_slice(&rg.body).unwrap();
    assert_eq!(gb["rows"], json!([["0", 3], ["1", 3], ["2", 3]]));

    drop(client);
    tx.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .expect("h1 shutdown timed out")
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h1_arrow_ipc_buffered_and_stream_exact_rows() {
    let ctx = build_context_with_fixture("events", 1000, 2).unwrap();
    let (addr, tx, handle) = start_h1(ctx).await;
    let mut client = H1Client::connect(addr).await.unwrap();

    for stream in [false, true] {
        let r = client
            .post_sql(&sql_req(preset_query("tiny").unwrap(), "arrow", stream))
            .await
            .unwrap();
        assert_eq!(r.status, 200);
        assert_eq!(r.content_type.as_deref(), Some(ARROW_IPC_CONTENT_TYPE));
        let batches = decode_arrow_ipc(&r.body).unwrap();
        let ids = extract_id_col(&batches);
        assert_eq!(ids, (0..10i64).collect::<Vec<_>>());
        if !stream {
            assert_eq!(r.row_count_header, Some(10));
        }
    }

    drop(client);
    tx.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_only_gate_rejects_writes_and_bad_sql() {
    let ctx = build_context_with_fixture("events", 100, 1).unwrap();
    let (addr, tx, handle) = start_h1(ctx).await;
    let mut client = H1Client::connect(addr).await.unwrap();

    for bad in [
        "DROP TABLE events",
        "DELETE FROM events",
        "SELEC oops",
        "SELECT 1; DROP TABLE events",
    ] {
        let r = client.post_sql(&sql_req(bad, "json", false)).await.unwrap();
        assert_eq!(r.status, 400, "expected 400 for {bad}");
        let v: Value = serde_json::from_slice(&r.body).unwrap();
        assert!(v.get("error").is_some());
    }

    drop(client);
    tx.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h2_prior_knowledge_roundtrip_and_single_connection_multiplexing() {
    let ctx = build_context_with_fixture("events", 10_000, 4).unwrap();
    let (addr, tx, handle) = start_h2(ctx).await;

    let client = Arc::new(H2Client::connect(addr).await.unwrap());
    let mut tasks = Vec::new();
    for i in 0..12 {
        let c = Arc::clone(&client);
        tasks.push(tokio::spawn(async move {
            let sql = format!("SELECT id, val FROM events WHERE id = {}", i * 7);
            let r = c.post_sql(&sql_req(&sql, "json", false)).await.unwrap();
            assert_eq!(r.status, 200);
            assert_eq!(r.version, axum::http::Version::HTTP_2);
            let v: Value = serde_json::from_slice(&r.body).unwrap();
            let expected_id = (i * 7) as i64;
            assert_eq!(
                v["rows"],
                json!([[expected_id, (expected_id * 31) % 10_007]])
            );
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    let ar = client
        .post_sql(&sql_req(preset_query("tiny").unwrap(), "arrow", true))
        .await
        .unwrap();
    assert_eq!(ar.status, 200);
    assert_eq!(
        extract_id_col(&decode_arrow_ipc(&ar.body).unwrap()),
        (0..10).collect::<Vec<i64>>()
    );

    drop(client);
    tx.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), handle)
        .await
        .expect("h2 shutdown timed out")
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h3_quic_roundtrip_root_store_streaming_and_get() {
    let ctx = build_context_with_fixture("events", 100_000, 2).unwrap();
    let handle = http3::start_h3_server(ctx).await.unwrap();

    let ep = tls::client_endpoint("127.0.0.1:0".parse().unwrap(), &handle.cert_der, false).unwrap();
    let client = H3Client::connect(&ep, handle.local_addr, "localhost")
        .await
        .expect("h3 handshake with RootCertStore verification");

    let r1 = client
        .post_sql(&sql_req(preset_query("tiny").unwrap(), "json", false))
        .await
        .unwrap();
    assert_eq!(
        r1.status,
        200,
        "h3 body: {:?}",
        String::from_utf8_lossy(&r1.body)
    );
    assert_eq!(r1.version, axum::http::Version::HTTP_3);
    let v: Value = serde_json::from_slice(&r1.body).unwrap();
    assert_eq!(v["rows"], Value::Array(expected_tiny_rows()));

    let ar = client
        .post_sql(&sql_req(preset_query("medium").unwrap(), "arrow", true))
        .await
        .unwrap();
    assert_eq!(ar.status, 200);
    assert_eq!(ar.content_type.as_deref(), Some(ARROW_IPC_CONTENT_TYPE));
    assert_eq!(
        extract_id_col(&decode_arrow_ipc(&ar.body).unwrap()).len(),
        100_000
    );

    let g = client
        .get("/sql?query=SELECT%20id%2C%20val%20FROM%20events%20WHERE%20id%20%3D%207&format=json")
        .await
        .unwrap();
    assert_eq!(g.status, 200);
    let gv: Value = serde_json::from_slice(&g.body).unwrap();
    assert_eq!(gv["rows"], json!([[7, 217]]));

    let client = Arc::new(client);
    let mut tasks = Vec::new();
    for i in 0..8 {
        let c = Arc::clone(&client);
        tasks.push(tokio::spawn(async move {
            let sql = format!("SELECT id FROM events WHERE id = {}", 100 + i);
            let r = c.post_sql(&sql_req(&sql, "json", false)).await.unwrap();
            assert_eq!(r.status, 200);
            let v: Value = serde_json::from_slice(&r.body).unwrap();
            assert_eq!(v["rows"], json!([[100 + i]]));
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    drop(client);
    ep.close(0u32.into(), b"test done");
    handle.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h3_untrusted_self_signed_cert_is_rejected() {
    let (server_ep, server_tls) = tls::server_endpoint("127.0.0.1:0".parse().unwrap()).unwrap();
    let server_addr = server_ep.local_addr().unwrap();
    let accept_ep = server_ep.clone();
    let accept_task = tokio::spawn(async move {
        if let Some(incoming) = accept_ep.accept().await {
            if let Ok(connecting) = incoming.accept() {
                let _ = tokio::time::timeout(std::time::Duration::from_secs(2), connecting).await;
            }
        }
    });
    drop(server_ep);

    let other_tls = tls::generate_server_tls().unwrap();
    assert_ne!(server_tls.cert_der, other_tls.cert_der);
    let client_ep =
        tls::client_endpoint("127.0.0.1:0".parse().unwrap(), &other_tls.cert_der, false).unwrap();
    let result = client_ep.connect(server_addr, "localhost").unwrap().await;
    assert!(
        result.is_err(),
        "TLS verification must reject untrusted cert"
    );
    drop(client_ep);
    accept_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn h3_0rtt_session_resumption_sends_early_data_lookup() {
    let ctx = build_context_with_fixture("events", 10_000, 2).unwrap();
    let handle = http3::start_h3_server(ctx).await.unwrap();

    let ep = tls::client_endpoint("127.0.0.1:0".parse().unwrap(), &handle.cert_der, true).unwrap();
    {
        let c1 = H3Client::connect(&ep, handle.local_addr, "localhost")
            .await
            .unwrap();
        let r = c1
            .post_sql(&sql_req(preset_query("lookup").unwrap(), "json", false))
            .await
            .unwrap();
        assert_eq!(r.status, 200);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        c1.conn.close(0u32.into(), b"resuming");
        drop(c1);
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    }

    let (mut client, used_0rtt) = H3Client::connect_0rtt(&ep, handle.local_addr, "localhost")
        .await
        .unwrap();
    assert!(
        used_0rtt,
        "client should have a cached session ticket enabling into_0rtt"
    );

    let r = client
        .post_sql(&sql_req(preset_query("lookup").unwrap(), "json", false))
        .await
        .unwrap();
    assert_eq!(r.status, 200);
    let v: Value = serde_json::from_slice(&r.body).unwrap();
    assert_eq!(v["rows"], json!([[42, 1302]]));
    if let Some(fut) = client.zero_rtt_accepted.take() {
        let accepted = tokio::time::timeout(std::time::Duration::from_secs(3), fut)
            .await
            .expect("zero rtt status timeout");
        assert!(
            accepted,
            "server should confirm ZeroRttAccepted on loopback"
        );
    }

    drop(client);
    ep.close(0u32.into(), b"done");
    handle.shutdown().await.unwrap();
}

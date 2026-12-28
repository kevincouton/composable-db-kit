//! Loopback wire test — intentionally `#[ignore]`d so CI (`cargo test` with no
//! services) stays network-free. Run manually against a live endpoint:
//!
//!     cargo test -- --ignored
//!
//! What it does: generates deterministic Parquet data, starts the real pgwire
//! server on 127.0.0.1:15433 in-process, then drives it with the actual `psql`
//! binary (simple query protocol) and asserts on psql's exit status and output.
//! If `psql` is not on PATH the test passes with a note — the conversion and
//! dispatch paths are already covered network-free by the other test files.

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use pgwire_sql_endpoint::engine;
use pgwire_sql_endpoint::wire;

const ADDR: &str = "127.0.0.1:15433";

// multi_thread: the test blocks this thread in a synchronous psql call while the
// in-process server must keep polling accept() — impossible on a current-thread
// runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "loopback wire test: requires psql on PATH; run with `cargo test -- --ignored`"]
async fn psql_simple_query_over_loopback() {
    if Command::new("psql").arg("--version").output().is_err() {
        eprintln!("psql not found on PATH; skipping loopback wire test");
        return;
    }

    let out = std::env::temp_dir().join("pgwire-sql-endpoint-wire-itest");
    let _ = std::fs::remove_dir_all(&out);
    pgwire_sql_endpoint::datagen::generate(60_000, 1, &out)
        .await
        .unwrap();

    let ctx = engine::build_context(&[]).await.unwrap();
    engine::register_parquet(&ctx, "events", out.to_str().unwrap())
        .await
        .unwrap();

    tokio::spawn(wire::serve(Arc::new(ctx), ADDR.parse().unwrap()));
    tokio::time::sleep(Duration::from_millis(500)).await;

    // 1. Aggregation over all wire-supported types.
    let output = Command::new("psql")
        .args([
            "-h",
            "127.0.0.1",
            "-p",
            "15433",
            "-X",
            "-t",
            "-A",
            "-c",
            // DF46's sqlparser 0.54 rejects the FILTER clause — use CASE.
            "SELECT COUNT(*), SUM(CASE WHEN active THEN 1 ELSE 0 END), MIN(qty), MAX(value) FROM events",
        ])
        .env("PGCONNECT_TIMEOUT", "5")
        .output()
        .expect("spawn psql");
    assert!(output.status.success(), "psql failed: {:?}", output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.trim().starts_with("60000|30000|1|999.9"),
        "unexpected aggregate result: {stdout}"
    );

    // 2. Group by (dictionary-encoded Utf8 keys) + timestamp display.
    let output = Command::new("psql")
        .args([
            "-h",
            "127.0.0.1",
            "-p",
            "15433",
            "-X",
            "-t",
            "-A",
            "-c",
            "SELECT category, COUNT(*) FROM events GROUP BY category ORDER BY category LIMIT 1",
        ])
        .env("PGCONNECT_TIMEOUT", "5")
        .output()
        .expect("spawn psql");
    assert!(output.status.success(), "psql failed: {:?}", output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.trim().starts_with("cat-0|10000"),
        "unexpected group result: {stdout}"
    );

    // 3. Timestamp column renders as a Postgres timestamp.
    let output = Command::new("psql")
        .args([
            "-h",
            "127.0.0.1",
            "-p",
            "15433",
            "-X",
            "-t",
            "-A",
            "-c",
            "SELECT ts FROM events ORDER BY id LIMIT 1",
        ])
        .env("PGCONNECT_TIMEOUT", "5")
        .output()
        .expect("spawn psql");
    assert!(output.status.success(), "psql failed: {:?}", output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.trim().starts_with("2024-01-01 00:00:00"),
        "unexpected timestamp rendering: {stdout}"
    );

    // 4. Honest errors: transactions and unknown tables surface as psql errors.
    for sql in ["BEGIN", "SELECT * FROM no_such_table"] {
        let output = Command::new("psql")
            .args(["-h", "127.0.0.1", "-p", "15433", "-X", "-c", sql])
            .env("PGCONNECT_TIMEOUT", "5")
            .output()
            .expect("spawn psql");
        assert!(!output.status.success(), "'{sql}' must fail in psql");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("ERROR"),
            "expected ERROR in stderr: {stderr}"
        );
    }

    let _ = std::fs::remove_dir_all(&out);
}

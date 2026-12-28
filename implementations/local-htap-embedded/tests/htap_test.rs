//! Seam tests, all network-free (tempfile dirs). Each test owns its tempdir
//! for the whole test body — parallel runs never share paths.

use anyhow::{Context, Result};
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::record_batch::RecordBatch;
use local_htap_embedded::{HtapEngine, Row};
use tempfile::TempDir;

/// Helper row: qty follows `i % 100 + 1` so bulk sums have closed forms
/// (10 rows -> 55, 500 rows -> 5 x 5050 = 25250, 1000 rows -> 50500).
fn row(i: i64) -> Row {
    let qty = i % 100 + 1;
    Row {
        seq: i,
        qty,
        price: qty as f64,
        category: format!("cat{}", i % 3),
    }
}

/// First column, first row as i64 (COUNT/SUM results).
fn first_i64(batch: &RecordBatch) -> Result<i64> {
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("expected Int64 result column")?;
    Ok(col.value(0))
}

#[tokio::test]
async fn put_get_roundtrip() -> Result<()> {
    let dir = TempDir::new()?;
    let engine = HtapEngine::open(dir.path()).await?;

    // Typed path.
    engine.put_row("user-1", &row(41))?;
    assert_eq!(engine.get_row("user-1")?, Some(row(41)));
    assert_eq!(engine.get_row("missing")?, None);

    // Generic opaque-bytes path (the KV is payload-agnostic).
    engine.upsert(b"raw", b"opaque bytes")?;
    assert_eq!(engine.get(b"raw")?.as_deref(), Some(&b"opaque bytes"[..]));

    // Overwrite: last write wins.
    engine.put_row("user-1", &row(42))?;
    assert_eq!(engine.get_row("user-1")?, Some(row(42)));

    let status = engine.status()?;
    assert_eq!(status.kv_keys, 2, "user-1 (overwritten) + raw");
    Ok(())
}

#[tokio::test]
async fn flush_exact_counts_across_seam() -> Result<()> {
    let dir = TempDir::new()?;
    let engine = HtapEngine::open(dir.path()).await?;

    // 1000 generated rows: qty in [1,100] cycles 10 times.
    for i in 0..1000 {
        engine.put_row(&format!("key-{i}"), &row(i))?;
    }
    let info = engine.flush().await?;
    assert_eq!(info.rows, 1000);
    assert_eq!(engine.status()?.olap_files, 1);

    // Exact across the KV/OLAP seam: COUNT and SUM against the closed form
    // (10 cycles x 5050 = 50500).
    let (batches, _) = engine.query("SELECT COUNT(*), SUM(qty) FROM htap").await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(first_i64(&batches[0])?, 1000);
    let sum_col = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("expected Int64 SUM column")?;
    assert_eq!(sum_col.value(0), 50_500);

    // Category split via SUM(CASE WHEN ...) — DF46 sqlparser rejects
    // COUNT(*) FILTER (WHERE ...) (implementations/QUALITY.md rule 3).
    // 1000 rows over cat0/cat1/cat2 -> 334/333/333.
    let (batches, _) = engine
        .query(
            "SELECT \
               SUM(CASE WHEN category = 'cat0' THEN 1 ELSE 0 END), \
               SUM(CASE WHEN category = 'cat1' THEN 1 ELSE 0 END), \
               SUM(CASE WHEN category = 'cat2' THEN 1 ELSE 0 END) \
             FROM htap",
        )
        .await?;
    let b = &batches[0];
    let c0 = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let c1 = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let c2 = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((c0.value(0), c1.value(0), c2.value(0)), (334, 333, 333));
    Ok(())
}

#[tokio::test]
async fn reopen_durability() -> Result<()> {
    let dir = TempDir::new()?;

    // Write + flush + close, then reopen: both tiers must survive.
    {
        let engine = HtapEngine::open(dir.path()).await?;
        for i in 0..500 {
            engine.put_row(&format!("key-{i}"), &row(i))?;
        }
        engine.flush().await?;
        engine.close()?;
    }

    let engine = HtapEngine::open(dir.path()).await?;
    assert_eq!(engine.get_row("key-499")?, Some(row(499)));
    assert_eq!(engine.status()?.kv_keys, 500);
    assert_eq!(engine.status()?.olap_files, 1);

    // OLAP mirror still exact after reopen (closed form: 5 x 5050 = 25250).
    let (batches, _) = engine.query("SELECT COUNT(*), SUM(qty) FROM htap").await?;
    assert_eq!(first_i64(&batches[0])?, 500);
    let sum_col = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("expected Int64 SUM column")?;
    assert_eq!(sum_col.value(0), 25_250);
    Ok(())
}

#[tokio::test]
async fn freshness_seam_is_explicit() -> Result<()> {
    let dir = TempDir::new()?;
    let engine = HtapEngine::open(dir.path()).await?;

    // Before the first flush the mirror table does not exist — analytics
    // error loudly instead of silently returning stale emptiness.
    let before = engine.query("SELECT COUNT(*) FROM htap").await;
    assert!(
        before.is_err(),
        "query before first flush must fail (no mirror)"
    );

    for i in 0..10 {
        engine.put_row(&format!("key-{i}"), &row(i))?;
    }
    engine.flush().await?;
    let (batches, _) = engine.query("SELECT COUNT(*) FROM htap").await?;
    assert_eq!(first_i64(&batches[0])?, 10);

    // Writes after the flush are fresh in the KV but NOT in the mirror —
    // this gap is the archetype's freshness dial (README).
    engine.put_row("key-10", &row(10))?;
    assert_eq!(engine.get_row("key-10")?, Some(row(10))); // fresh point get
    let (batches, _) = engine.query("SELECT COUNT(*) FROM htap").await?;
    assert_eq!(first_i64(&batches[0])?, 10, "mirror is as-of last flush");

    // Second flush REPLACES the mirror with the new snapshot: each row is
    // held exactly once (successive snapshots overlap by construction).
    engine.flush().await?;
    let (batches, _) = engine.query("SELECT COUNT(*) FROM htap").await?;
    assert_eq!(first_i64(&batches[0])?, 11);
    assert_eq!(engine.status()?.olap_files, 1);
    Ok(())
}

#[tokio::test]
async fn flush_aborts_on_non_row_payload() -> Result<()> {
    let dir = TempDir::new()?;
    let engine = HtapEngine::open(dir.path()).await?;
    engine.put_row("good", &row(1))?;
    engine.upsert(b"garbage", b"not a row")?;

    // The mirror refuses to export an undecodable value, before writing.
    let result = engine.flush().await;
    assert!(result.is_err());
    assert!(format!("{:#}", result.unwrap_err()).contains("garbage"));
    assert_eq!(engine.status()?.olap_files, 0);
    Ok(())
}

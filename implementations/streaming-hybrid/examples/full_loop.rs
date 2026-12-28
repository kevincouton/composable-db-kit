//! Full freshness-dial loop in one process — the reference run for the
//! `hybrid-streaming-db` archetype:
//!
//!   ingest 100k -> query (hot only) -> flush -> query (hot+cold)
//!   -> ingest 40k -> query (hot+cold mix) -> flush -> query (all cold)
//!
//! Run: cargo run --example full_loop -- --data-dir /tmp/sh-demo

use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use streaming_hybrid::engine::HybridEngine;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "/tmp/sh-demo")]
    data_dir: PathBuf,
}

async fn count_query(engine: &HybridEngine) -> (i64, i64, std::time::Duration) {
    let (batches, elapsed) = engine
        .query("SELECT COUNT(*) AS n, SUM(qty) AS total_qty FROM events")
        .await
        .expect("count query");
    let batch = &batches[0];
    let n = datafusion::arrow::compute::cast(
        batch.column(0),
        &datafusion::arrow::datatypes::DataType::Int64,
    )
    .expect("cast n")
    .as_any()
    .downcast_ref::<datafusion::arrow::array::Int64Array>()
    .expect("n as Int64")
    .value(0);
    let qty = datafusion::arrow::compute::cast(
        batch.column(1),
        &datafusion::arrow::datatypes::DataType::Int64,
    )
    .expect("cast qty")
    .as_any()
    .downcast_ref::<datafusion::arrow::array::Int64Array>()
    .expect("qty as Int64")
    .value(0);
    (n, qty, elapsed)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let _ = std::fs::remove_dir_all(&args.data_dir);
    let engine = HybridEngine::open(&args.data_dir).await?;

    engine.ingest(100_000).await?;
    let (n, qty, e) = count_query(&engine).await;
    println!("after ingest 100k:            count={n} sum_qty={qty} ({e:.1?}) [hot only]");

    let (_, rows) = engine.flush().await?.unwrap();
    let (n, qty, e) = count_query(&engine).await;
    println!("after flush ({rows} rows):      count={n} sum_qty={qty} ({e:.1?}) [all cold]");

    engine.ingest(40_000).await?;
    let (n, qty, e) = count_query(&engine).await;
    println!(
        "after ingest 40k:             count={n} sum_qty={qty} ({e:.1?}) [40k hot + 100k cold]"
    );

    let (_, rows) = engine.flush().await?.unwrap();
    let (n, qty, e) = count_query(&engine).await;
    println!("after 2nd flush ({rows} rows):  count={n} sum_qty={qty} ({e:.1?}) [all cold]");

    let s = engine.status().await;
    println!(
        "status: hot_rows={} cold_files={} cold_bytes={}",
        s.hot_rows, s.cold_files, s.cold_bytes
    );
    Ok(())
}

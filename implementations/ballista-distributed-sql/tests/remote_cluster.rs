//! End-to-end loopback test of a real multi-process Ballista cluster vs single-node DataFusion.

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use ballista_distributed_sql::cluster::ClusterHandle;
use ballista_distributed_sql::dataset::{parquet_files, write_dataset, DatasetSpec};
use ballista_distributed_sql::query::{local_context, register_events, run_timed, BENCHMARK_SQL};

#[test]
fn multi_process_cluster_matches_local_datafusion_exactly() -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(4)
        .thread_stack_size(32 * 1024 * 1024)
        .build()?
        .block_on(run_remote_cluster_test())
}

async fn run_remote_cluster_test() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let data_dir = tmp.path().join("events");
    let stats = write_dataset(&DatasetSpec {
        dir: data_dir.clone(),
        files: 4,
        rows_per_file: 10_000,
    })?;
    assert_eq!(stats.total_rows, 40_000);
    assert_eq!(parquet_files(&data_dir)?.len(), 4);
    assert!(stats.total_bytes > 0);

    let local = local_context(4);
    register_events(&local, &data_dir).await?;
    let expected = run_timed(&local, BENCHMARK_SQL).await?;
    assert!(!expected.rows.is_empty());
    assert!(expected.row_count > 20);

    let bin = env!("CARGO_BIN_EXE_ballista-distributed-sql");
    let cluster = tokio::time::timeout(
        Duration::from_secs(120),
        ClusterHandle::start_with_binary(Path::new(bin), &data_dir, 2, 2),
    )
    .await
    .context("timed out waiting for Ballista test cluster readiness")??;

    let remote = cluster.remote_context(&data_dir).await?;
    let actual = match run_timed(&remote, BENCHMARK_SQL).await {
        Ok(a) => a,
        Err(e) => {
            eprintln!("QUERY FAILED: {e:#}\n{}", cluster.diagnostics());
            return Err(e);
        }
    };
    assert_eq!(actual.row_count, expected.row_count);
    assert_eq!(actual.rows, expected.rows);

    // Second query shape (point filter + ORDER BY + LIMIT) checks shuffle and merge paths too.
    let top_sql = "SELECT region, category, amount_cents FROM events WHERE quantity = 7 ORDER BY amount_cents DESC, region, category LIMIT 50";
    let local_top = run_timed(&local, top_sql).await?;
    let remote_top = match run_timed(&remote, top_sql).await {
        Ok(a) => a,
        Err(e) => {
            eprintln!("TOP QUERY FAILED: {e:#}\n{}", cluster.diagnostics());
            return Err(e);
        }
    };
    assert_eq!(remote_top.rows, local_top.rows);
    assert_eq!(remote_top.row_count, 50);

    drop(cluster);
    Ok(())
}

#[test]
fn dataset_batches_are_deterministic() {
    use ballista_distributed_sql::dataset::{build_batch, events_schema};
    let schema = events_schema();
    let a = build_batch(schema.clone(), 1, 0, 512);
    let b = build_batch(schema, 1, 0, 512);
    assert_eq!(a.num_rows(), 512);
    assert_eq!(a, b);
    assert_eq!(a.column(0).data_type(), &arrow::datatypes::DataType::Utf8);
}

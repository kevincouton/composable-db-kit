//! CLI for multi-process Ballista distributed SQL nodes, demo runs, and local-vs-remote benchmarks.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use arrow::util::pretty::pretty_format_batches;
use ballista_distributed_sql::cluster::ClusterHandle;
use ballista_distributed_sql::dataset::{events_schema, write_dataset, DatasetSpec};
use ballista_distributed_sql::query::{
    local_context, register_events, run_timed, summarize_ms, BENCHMARK_SQL,
};
use ballista_distributed_sql::server::{
    run_executor, run_scheduler, ExecutorOptions, SchedulerOptions,
};
use clap::{Parser, Subcommand};
use serde::Serialize;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "ballista-distributed-sql",
    about = "Multi-process distributed SQL reference on Ballista + DataFusion with exact-match verification"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a standalone Ballista scheduler node (blocks until killed).
    Scheduler {
        /// gRPC port on 127.0.0.1.
        #[arg(long)]
        port: u16,
    },
    /// Run a standalone Ballista executor node (blocks until killed).
    Executor {
        /// Scheduler gRPC port on 127.0.0.1.
        #[arg(long)]
        scheduler_port: u16,
        /// Arrow Flight bind port on 127.0.0.1.
        #[arg(long)]
        port: u16,
        /// Internal executor gRPC bind port on 127.0.0.1.
        #[arg(long)]
        grpc_port: u16,
        /// Concurrent task slots.
        #[arg(long, default_value_t = 4)]
        slots: usize,
        /// Scratch directory for shuffle and intermediate files.
        #[arg(long)]
        work_dir: PathBuf,
    },
    /// Generate a small dataset, run a 1-scheduler + N-executor cluster, and print verified results.
    Demo {
        /// Number of executor processes.
        #[arg(long, default_value_t = 2)]
        executors: usize,
        /// Rows per Parquet shard (4 shards per executor).
        #[arg(long, default_value_t = 50_000)]
        rows_per_file: u64,
    },
    /// Benchmark local DataFusion vs multi-process Ballista with exact-match assertions.
    Bench {
        /// Number of Parquet shards.
        #[arg(long, default_value_t = 16)]
        files: usize,
        /// Rows per Parquet shard.
        #[arg(long, default_value_t = 1_000_000)]
        rows_per_file: u64,
        /// Comma-separated executor process counts to benchmark.
        #[arg(long, value_delimiter = ',', default_value = "2,4")]
        executors: Vec<usize>,
        /// Task slots per executor process.
        #[arg(long, default_value_t = 4)]
        slots: usize,
        /// Timed repetitions per configuration (plus one warmup).
        #[arg(long, default_value_t = 5)]
        repeats: usize,
        /// Local DataFusion target partitions.
        #[arg(long, default_value_t = 8)]
        local_partitions: usize,
        /// Optional directory to keep the generated dataset in.
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Optional path to write the JSON benchmark report.
        #[arg(long)]
        json_out: Option<PathBuf>,
    },
}

#[derive(Serialize)]
struct LocalSummary {
    partitions: usize,
    warmup_ms: f64,
    samples_ms: Vec<f64>,
    min_ms: f64,
    median_ms: f64,
    mean_ms: f64,
    throughput_rows_per_sec: f64,
}

#[derive(Serialize)]
struct DistributedSummary {
    executors: usize,
    slots_per_executor: usize,
    total_slots: usize,
    cluster_startup_ms: f64,
    cluster_shutdown_ms: f64,
    samples_ms: Vec<f64>,
    min_ms: f64,
    median_ms: f64,
    mean_ms: f64,
    throughput_rows_per_sec: f64,
    speedup_vs_local_median: f64,
    exact_match_all_runs: bool,
}

#[derive(Serialize)]
struct BenchReport {
    dataset_rows: u64,
    dataset_parquet_bytes: u64,
    dataset_generation_ms: f64,
    parquet_files: usize,
    benchmark_sql: &'static str,
    result_groups: usize,
    exact_match_asserted: bool,
    local: LocalSummary,
    distributed: Vec<DistributedSummary>,
}

fn init_logging() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

fn main() -> Result<()> {
    init_logging();
    // Ballista's own scheduler binary uses 32 MiB worker stacks: DataFusion plan serialization
    // recurses deeply on multi-column aggregates and overflows default 2 MiB tokio stacks.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(32 * 1024 * 1024)
        .build()?;
    runtime.block_on(run_cli())
}

async fn run_cli() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Scheduler { port } => run_scheduler(SchedulerOptions { bind_port: port }).await,
        Commands::Executor {
            scheduler_port,
            port,
            grpc_port,
            slots,
            work_dir,
        } => {
            run_executor(ExecutorOptions {
                scheduler_port,
                bind_port: port,
                grpc_port,
                slots,
                work_dir,
            })
            .await
        }
        Commands::Demo {
            executors,
            rows_per_file,
        } => run_demo(executors, rows_per_file).await,
        Commands::Bench {
            files,
            rows_per_file,
            executors,
            slots,
            repeats,
            local_partitions,
            data_dir,
            json_out,
        } => {
            run_bench(BenchParams {
                files,
                rows_per_file,
                executors,
                slots,
                repeats,
                local_partitions,
                data_dir,
                json_out,
            })
            .await
        }
    }
}

async fn run_demo(executors: usize, rows_per_file: u64) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let data_dir = tmp.path().join("data");
    let stats = write_dataset(&DatasetSpec {
        dir: data_dir.clone(),
        files: executors.max(1) * 4,
        rows_per_file,
    })?;
    println!(
        "Generated {} rows ({} Parquet files, {:.2} MiB)",
        stats.total_rows,
        executors * 4,
        stats.total_bytes as f64 / (1024.0 * 1024.0)
    );

    let cluster = ClusterHandle::start(&data_dir, executors, 4).await?;
    println!(
        "Cluster ready: 1 scheduler + {} executors in {:.1} ms",
        executors,
        cluster.startup_elapsed().as_secs_f64() * 1_000.0
    );

    let remote = cluster.remote_context(&data_dir).await?;
    let local = local_context(8);
    register_events(&local, &data_dir).await?;

    let local_result = run_timed(&local, BENCHMARK_SQL).await?;
    let remote_result = run_timed(&remote, BENCHMARK_SQL).await?;
    if local_result.rows != remote_result.rows || local_result.row_count == 0 {
        bail!(
            "distributed result mismatch (local rows={}, remote rows={})",
            local_result.row_count,
            remote_result.row_count
        );
    }
    println!(
        "Exact-match verification passed ({} groups) — local {:.1} ms, distributed {:.1} ms",
        remote_result.row_count,
        local_result.elapsed.as_secs_f64() * 1_000.0,
        remote_result.elapsed.as_secs_f64() * 1_000.0
    );
    let preview_sql =
        "SELECT region, category, amount_cents, quantity FROM events ORDER BY region, category";
    let batches = remote.sql(preview_sql).await?.collect().await?;
    let preview_schema = batches
        .first()
        .map(arrow::record_batch::RecordBatch::schema)
        .unwrap_or_else(events_schema);
    let full = arrow::compute::concat_batches(&preview_schema, &batches)?;
    let preview = full.slice(0, full.num_rows().min(12));
    println!("{}", pretty_format_batches(&[preview])?);
    drop(cluster);
    println!("Cluster processes terminated and reaped.");
    Ok(())
}

struct BenchParams {
    files: usize,
    rows_per_file: u64,
    executors: Vec<usize>,
    slots: usize,
    repeats: usize,
    local_partitions: usize,
    data_dir: Option<PathBuf>,
    json_out: Option<PathBuf>,
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1_000.0
}

async fn run_bench(params: BenchParams) -> Result<()> {
    if params.repeats == 0 || params.files == 0 {
        bail!("repeats and files must be positive");
    }
    let _temp_data_guard;
    let data_dir = match &params.data_dir {
        Some(dir) => {
            if dir.join("events").exists() {
                std::fs::remove_dir_all(dir.join("events"))?;
            }
            dir.clone()
        }
        None => {
            let tmp = tempfile::tempdir()?;
            let path = tmp.path().join("data");
            _temp_data_guard = tmp;
            path
        }
    };
    let dataset_dir = data_dir.join("events");
    let gen_start = Instant::now();
    let stats = write_dataset(&DatasetSpec {
        dir: dataset_dir.clone(),
        files: params.files,
        rows_per_file: params.rows_per_file,
    })?;
    let dataset_generation_ms = ms(gen_start.elapsed());
    println!(
        "Dataset: {} rows, {} Parquet shards, {:.2} MiB compressed (written in {:.0} ms)",
        stats.total_rows,
        params.files,
        stats.total_bytes as f64 / (1024.0 * 1024.0),
        dataset_generation_ms
    );

    // Single-node baseline.
    let local = local_context(params.local_partitions);
    register_events(&local, &dataset_dir).await?;
    let local_warm = run_timed(&local, BENCHMARK_SQL).await?;
    if local_warm.row_count == 0 {
        bail!("benchmark query returned zero rows — check filter and dataset");
    }
    let reference = local_warm.rows.clone();
    let mut local_samples = Vec::with_capacity(params.repeats);
    for _ in 0..params.repeats {
        let r = run_timed(&local, BENCHMARK_SQL).await?;
        if r.rows != reference {
            bail!("local non-deterministic result rows");
        }
        local_samples.push(r.elapsed);
    }
    let (l_min, l_med, l_mean) = summarize_ms(&local_samples)?;
    let local_tp = stats.total_rows as f64 / (l_med / 1_000.0);
    println!(
        "Local DataFusion (partitions={}): min {:.1} ms, median {:.1} ms, mean {:.1} ms ({:.1} M rows/s)",
        params.local_partitions,
        l_min,
        l_med,
        l_mean,
        local_tp / 1e6
    );

    let bin = std::env::current_exe()?;
    let mut dist_summaries = Vec::new();
    for n in params.executors {
        let startup = Instant::now();
        let cluster = ClusterHandle::start_with_binary(&bin, &dataset_dir, n, params.slots).await?;
        let startup_ms = ms(startup.elapsed());
        let remote = cluster.remote_context(&dataset_dir).await?;

        // Warmup also validates that the distributed plan executes all stages cleanly.
        let warm = run_timed(&remote, BENCHMARK_SQL).await?;
        if warm.rows != reference {
            bail!(
                "distributed result differs from local reference on {} executors (warmup)",
                n
            );
        }

        let mut samples = Vec::with_capacity(params.repeats);
        for i in 0..params.repeats {
            let r = run_timed(&remote, BENCHMARK_SQL).await?;
            if r.rows != reference || r.row_count != local_warm.row_count {
                bail!(
                    "distributed exact-match failed on {} executors at run {i}",
                    n
                );
            }
            samples.push(r.elapsed);
        }
        let (d_min, d_med, d_mean) = summarize_ms(&samples)?;
        let tp = stats.total_rows as f64 / (d_med / 1_000.0);
        let speedup = l_med / d_med;

        let sd_start = Instant::now();
        drop(cluster);
        let shutdown_ms = ms(sd_start.elapsed());

        println!(
            "Ballista ({} executors x {} slots, total slots={}): min {:.1} ms, median {:.1} ms, mean {:.1} ms | speedup {:.2}x | startup {:.0} ms, shutdown {:.0} ms",
            n, params.slots, n * params.slots, d_min, d_med, d_mean, speedup, startup_ms, shutdown_ms
        );

        dist_summaries.push(DistributedSummary {
            executors: n,
            slots_per_executor: params.slots,
            total_slots: n * params.slots,
            cluster_startup_ms: startup_ms,
            cluster_shutdown_ms: shutdown_ms,
            samples_ms: samples.iter().map(|d| ms(*d)).collect(),
            min_ms: d_min,
            median_ms: d_med,
            mean_ms: d_mean,
            throughput_rows_per_sec: tp,
            speedup_vs_local_median: speedup,
            exact_match_all_runs: true,
        });
    }

    let report = BenchReport {
        dataset_rows: stats.total_rows,
        dataset_parquet_bytes: stats.total_bytes,
        dataset_generation_ms,
        parquet_files: params.files,
        benchmark_sql: BENCHMARK_SQL,
        result_groups: local_warm.row_count,
        exact_match_asserted: true,
        local: LocalSummary {
            partitions: params.local_partitions,
            warmup_ms: ms(local_warm.elapsed),
            samples_ms: local_samples.iter().map(|d| ms(*d)).collect(),
            min_ms: l_min,
            median_ms: l_med,
            mean_ms: l_mean,
            throughput_rows_per_sec: local_tp,
        },
        distributed: dist_summaries,
    };
    let json = serde_json::to_string_pretty(&report)?;
    if let Some(path) = &params.json_out {
        std::fs::write(path, &json).with_context(|| format!("writing {}", path.display()))?;
        println!("JSON report written to {}", path.display());
    }
    Ok(())
}

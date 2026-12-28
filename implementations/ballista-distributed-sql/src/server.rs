//! Ballista scheduler and executor server entry points.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use ballista_executor::executor_process::{start_executor_process, ExecutorProcessConfig};
use ballista_scheduler::cluster::BallistaCluster;
use ballista_scheduler::config::SchedulerConfig;
use ballista_scheduler::scheduler_process::start_server;

/// Maximum gRPC message size (128 MiB) for Arrow Flight shuffle and result batches.
pub const GRPC_MAX_MESSAGE_SIZE: u32 = 128 * 1024 * 1024;

/// Options for running a standalone Ballista scheduler node.
#[derive(Debug, Clone)]
pub struct SchedulerOptions {
    /// Loopback TCP port the scheduler gRPC service binds to.
    pub bind_port: u16,
}

/// Options for running a standalone Ballista executor node.
#[derive(Debug, Clone)]
pub struct ExecutorOptions {
    /// Loopback port of the scheduler to register with.
    pub scheduler_port: u16,
    /// Loopback TCP port for the executor Arrow Flight service.
    pub bind_port: u16,
    /// Loopback TCP port for the internal executor gRPC service.
    pub grpc_port: u16,
    /// Number of concurrent task slots on this executor.
    pub slots: usize,
    /// Scratch directory for executor intermediate and shuffle files.
    pub work_dir: PathBuf,
}

/// Runs a scheduler until its gRPC server stops (typically killed by the supervisor).
pub async fn run_scheduler(opts: SchedulerOptions) -> Result<()> {
    let config = SchedulerConfig {
        external_host: "127.0.0.1".to_string(),
        bind_host: "127.0.0.1".to_string(),
        bind_port: opts.bind_port,
        grpc_server_max_decoding_message_size: GRPC_MAX_MESSAGE_SIZE,
        grpc_server_max_encoding_message_size: GRPC_MAX_MESSAGE_SIZE,
        // Keep intermediate job data briefly so post-run inspection works without unbounded growth.
        finished_job_data_clean_up_interval_seconds: 60,
        finished_job_state_clean_up_interval_seconds: 300,
        ..SchedulerConfig::default()
    };
    let cluster = BallistaCluster::new_from_config(&config)
        .await
        .context("creating in-memory Ballista cluster state")?;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), opts.bind_port);
    start_server(cluster, addr, Arc::new(config))
        .await
        .context("running Ballista scheduler server")?;
    Ok(())
}

/// Runs an executor process connected to the scheduler until shut down.
pub async fn run_executor(opts: ExecutorOptions) -> Result<()> {
    std::fs::create_dir_all(&opts.work_dir)
        .with_context(|| format!("creating executor work dir {}", opts.work_dir.display()))?;
    let config = ExecutorProcessConfig {
        bind_host: "127.0.0.1".to_string(),
        external_host: Some("127.0.0.1".to_string()),
        port: opts.bind_port,
        grpc_port: opts.grpc_port,
        scheduler_host: "127.0.0.1".to_string(),
        scheduler_port: opts.scheduler_port,
        // Retry scheduler connection for up to 30 seconds while the scheduler process boots.
        scheduler_connect_timeout_seconds: 30,
        concurrent_tasks: opts.slots,
        work_dir: Some(opts.work_dir.to_string_lossy().into_owned()),
        grpc_max_decoding_message_size: GRPC_MAX_MESSAGE_SIZE,
        grpc_max_encoding_message_size: GRPC_MAX_MESSAGE_SIZE,
        ..ExecutorProcessConfig::default()
    };
    start_executor_process(Arc::new(config))
        .await
        .context("running Ballista executor process")?;
    Ok(())
}

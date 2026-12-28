//! Supervised multi-process Ballista cluster on loopback with deterministic readiness and cleanup.

use std::fs::File;
use std::io::Read;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use ballista::extension::SessionContextExt;
use datafusion::prelude::SessionContext;
use tempfile::TempDir;

use crate::query::register_events;

const FLIGHT_BOUND_MARKER: &str = "Built-in arrow flight server listening on:";

fn free_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").context("reserving free loopback port")?;
    Ok(listener.local_addr()?.port())
}

fn log_contains(path: &Path, needle: &str) -> bool {
    let mut buf = String::new();
    if let Ok(mut f) = File::open(path) {
        let _ = f.read_to_string(&mut buf);
    }
    buf.contains(needle)
}

fn tail_file(path: &Path, max_lines: usize) -> String {
    let mut buf = String::new();
    if let Ok(mut f) = File::open(path) {
        let _ = f.read_to_string(&mut buf);
    }
    let lines: Vec<&str> = buf.lines().collect();
    let start = lines.len().saturating_sub(max_lines);
    lines[start..].join("\n")
}

/// A running scheduler plus N executor processes that are terminated and reaped on drop.
#[derive(Debug)]
pub struct ClusterHandle {
    children: Vec<Child>,
    log_files: Vec<PathBuf>,
    _root_dir: TempDir,
    /// Scheduler gRPC port on `127.0.0.1`.
    pub scheduler_port: u16,
    /// Executor Arrow Flight ports on `127.0.0.1`.
    pub executor_ports: Vec<u16>,
    startup_elapsed: Duration,
}

impl ClusterHandle {
    /// Spawns a cluster using the current executable and waits until every executor has registered.
    pub async fn start(
        parquet_dir: &Path,
        executors: usize,
        slots_per_executor: usize,
    ) -> Result<Self> {
        let bin = std::env::current_exe().context("resolving current executable path")?;
        Self::start_with_binary(&bin, parquet_dir, executors, slots_per_executor).await
    }

    /// Spawns a cluster using an explicit `ballista-distributed-sql` binary path.
    pub async fn start_with_binary(
        binary: &Path,
        parquet_dir: &Path,
        executors: usize,
        slots_per_executor: usize,
    ) -> Result<Self> {
        if executors == 0 {
            bail!("cluster needs at least one executor process");
        }
        let start = Instant::now();
        let root_dir = TempDir::new().context("creating cluster temp directory")?;
        let mut children = Vec::new();
        let mut log_files = Vec::new();

        let scheduler_port = free_port()?;
        let sched_log = root_dir.path().join("scheduler.log");
        let sched_child = spawn_node(
            binary,
            &[
                "scheduler".to_string(),
                "--port".to_string(),
                scheduler_port.to_string(),
            ],
            &sched_log,
            "warn",
        )?;
        children.push(sched_child);
        log_files.push(sched_log);

        let mut executor_ports = Vec::with_capacity(executors);
        for idx in 0..executors {
            let port = free_port()?;
            let grpc_port = loop {
                let candidate = free_port()?;
                if candidate != port {
                    break candidate;
                }
            };
            executor_ports.push(port);
            let exec_log = root_dir.path().join(format!("executor-{idx}.log"));
            let work_dir = root_dir.path().join(format!("work-{idx}"));
            let child = spawn_node(
                binary,
                &[
                    "executor".to_string(),
                    "--scheduler-port".to_string(),
                    scheduler_port.to_string(),
                    "--port".to_string(),
                    port.to_string(),
                    "--grpc-port".to_string(),
                    grpc_port.to_string(),
                    "--slots".to_string(),
                    slots_per_executor.to_string(),
                    "--work-dir".to_string(),
                    work_dir.to_string_lossy().into_owned(),
                ],
                &exec_log,
                "warn,ballista_executor::executor_process=info",
            )?;
            children.push(child);
            log_files.push(exec_log);
        }

        let mut handle = Self {
            children,
            log_files,
            _root_dir: root_dir,
            scheduler_port,
            executor_ports,
            startup_elapsed: Duration::ZERO,
        };
        handle.wait_ready(parquet_dir).await?;
        handle.startup_elapsed = start.elapsed();
        Ok(handle)
    }

    /// Scheduler URL in the `df://` form expected by `SessionContext::remote`.
    pub fn remote_url(&self) -> String {
        format!("df://127.0.0.1:{}", self.scheduler_port)
    }

    /// Time from spawn start until all executors registered and a remote query succeeded.
    pub fn startup_elapsed(&self) -> Duration {
        self.startup_elapsed
    }

    /// Creates a fresh remote Ballista session context with the `events` table registered.
    pub async fn remote_context(&self, parquet_dir: &Path) -> Result<SessionContext> {
        let ctx = SessionContext::remote(&self.remote_url())
            .await
            .with_context(|| {
                format!(
                    "connecting remote Ballista session to {}",
                    self.remote_url()
                )
            })?;
        register_events(&ctx, parquet_dir).await?;
        Ok(ctx)
    }

    async fn wait_ready(&mut self, parquet_dir: &Path) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(90);
        let exec_logs: Vec<PathBuf> = self.log_files.iter().skip(1).cloned().collect();
        loop {
            for (idx, child) in self.children.iter_mut().enumerate() {
                if let Some(status) = child.try_wait().context("polling child process status")? {
                    let logs = self.format_logs();
                    bail!(
                        "Ballista node process {idx} exited early with {status} before cluster ready:\n{logs}"
                    );
                }
            }
            let all_registered = exec_logs
                .iter()
                .all(|p| log_contains(p, FLIGHT_BOUND_MARKER));
            if all_registered {
                if let Ok(ctx) = SessionContext::remote(&self.remote_url()).await {
                    if register_events(&ctx, parquet_dir).await.is_ok() {
                        let count_sql = "SELECT COUNT(*) AS n FROM events";
                        if let Ok(df) = ctx.sql(count_sql).await {
                            if let Ok(batches) = df.collect().await {
                                let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                                if rows == 1 {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
            }
            if Instant::now() >= deadline {
                bail!(
                    "cluster did not become ready within 90s (flight_bound={all_registered}):\n{}",
                    self.format_logs()
                );
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Renders the tail of scheduler and executor log files for error diagnostics.
    pub fn diagnostics(&self) -> String {
        self.format_logs()
    }

    fn format_logs(&self) -> String {
        self.log_files
            .iter()
            .map(|p| format!("--- {} ---\n{}", p.display(), tail_file(p, 25)))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl Drop for ClusterHandle {
    fn drop(&mut self) {
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn spawn_node(binary: &Path, args: &[String], log_path: &Path, rust_log: &str) -> Result<Child> {
    let stdout = File::create(log_path)
        .with_context(|| format!("creating log file {}", log_path.display()))?;
    let stderr = stdout.try_clone()?;
    Command::new(binary)
        .args(args)
        .env("RUST_LOG", rust_log)
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .with_context(|| format!("spawning {} {:?}", binary.display(), args))
}

//! HTTP/1.1 and HTTP/2 (h2c prior-knowledge) TCP servers sharing one axum `Router`.

use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use datafusion::execution::context::SessionContext;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::service::TowerToHyperService;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{debug, info};

use crate::http::{build_router, AppState};

async fn drain_tasks(mut tasks: JoinSet<()>) {
    let joined = tokio::time::timeout(Duration::from_secs(5), async {
        while tasks.join_next().await.is_some() {}
    })
    .await;
    if joined.is_err() {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
}

/// Serve HTTP/1.1 (keep-alive enabled, chunked streaming via hyper) on a bound TCP listener.
///
/// Protocol logic is limited to hyper's HTTP/1.1 connection driver and the shared
/// axum router; SQL/serialization lives in `crate::query`. Shutting down via
/// `shutdown` gracefully closes idle keep-alive connections and joins all tasks.
pub async fn serve_h1<F>(listener: TcpListener, ctx: SessionContext, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let router = build_router(AppState { ctx });
    let (sd_tx, sd_rx) = watch::channel(false);
    let mut shutdown = Box::pin(shutdown);
    let mut tasks = JoinSet::new();
    info!(addr = ?listener.local_addr().ok(), "http/1.1 server listening");

    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let _ = stream.set_nodelay(true);
                let app = router.clone();
                let mut rx = sd_rx.clone();
                tasks.spawn(async move {
                    let service = TowerToHyperService::new(app);
                    let conn = hyper::server::conn::http1::Builder::new()
                        .keep_alive(true)
                        .serve_connection(TokioIo::new(stream), service);
                    tokio::pin!(conn);
                    tokio::select! {
                        r = &mut conn => {
                            if let Err(e) = r {
                                debug!(%peer, error = %e, "h1 connection ended");
                            }
                        }
                        _ = rx.changed() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = tokio::time::timeout(Duration::from_secs(3), conn.as_mut()).await;
                        }
                    }
                });
            }
        }
    }

    let _ = sd_tx.send(true);
    drain_tasks(tasks).await;
    Ok(())
}

/// Serve cleartext HTTP/2 with prior-knowledge (`h2c` direct prior-knowledge, no HTTP/1.1
/// Upgrade required) on a bound TCP listener.
///
/// Uses `hyper::server::conn::http2::Builder` directly because `axum::serve` uses
/// hyper-util's auto-detecting builder rather than forcing HTTP/2-only prior-knowledge.
pub async fn serve_h2<F>(listener: TcpListener, ctx: SessionContext, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let router = build_router(AppState { ctx });
    let (sd_tx, sd_rx) = watch::channel(false);
    let mut shutdown = Box::pin(shutdown);
    let mut tasks = JoinSet::new();
    info!(addr = ?listener.local_addr().ok(), "http/2 prior-knowledge server listening");

    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            accepted = listener.accept() => {
                let (stream, peer) = accepted?;
                let _ = stream.set_nodelay(true);
                let app = router.clone();
                let mut rx = sd_rx.clone();
                tasks.spawn(async move {
                    let service = TowerToHyperService::new(app);
                    let conn = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service);
                    tokio::pin!(conn);
                    tokio::select! {
                        r = &mut conn => {
                            if let Err(e) = r {
                                debug!(%peer, error = %e, "h2 connection ended");
                            }
                        }
                        _ = rx.changed() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = tokio::time::timeout(Duration::from_secs(3), conn.as_mut()).await;
                        }
                    }
                });
            }
        }
    }

    let _ = sd_tx.send(true);
    drain_tasks(tasks).await;
    Ok(())
}

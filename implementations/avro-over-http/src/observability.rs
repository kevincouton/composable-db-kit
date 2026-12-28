//! Observability: `tracing` everywhere; structured logs (text or JSON) to stdout.
//!
//! Design rule: every seam-crossing function carries a `#[instrument]` span (see
//! engine.rs and http.rs). The exporter is a deployment decision, not a code
//! change — the `otel` feature of the reference lakehouse-node shows the OTLP path.
//! Nothing here can panic the node.

use anyhow::Result;

/// Initialize global tracing. `json = true` emits JSON lines (ship to Loki/ELK);
/// `json = false` emits human-readable text for development.
pub fn init_tracing(json: bool) -> Result<()> {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,avro_over_http=debug,tower_http=info"));

    let fmt = tracing_subscriber::fmt::layer().with_target(true);

    if json {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt.json())
            .try_init()?;
    } else {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt)
            .try_init()?;
    }
    Ok(())
}

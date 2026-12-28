//! Observability: `tracing` everywhere; structured logs (text or JSON) to stdout.
//!
//! Design rule for this codebase: every seam-crossing function carries a
//! `#[instrument]` span (see lib.rs, kv.rs, flush.rs). An OTLP exporter is a
//! deployment decision, not a code change — swap the subscriber here.

use anyhow::Result;

/// Initialize global tracing. `json = true` emits JSON lines (ship to Loki/ELK);
/// `json = false` emits human-readable text for development.
pub fn init_tracing(json: bool) -> Result<()> {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,local_htap_embedded=debug"));

    let fmt = tracing_subscriber::fmt::layer().with_target(true);
    let registry = tracing_subscriber::registry().with(filter);

    if json {
        registry.with(fmt.json()).try_init()?;
    } else {
        registry.with(fmt).try_init()?;
    }
    Ok(())
}

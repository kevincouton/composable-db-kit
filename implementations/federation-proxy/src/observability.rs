//! Observability: `tracing` everywhere; JSON logs to stdout behind `--json`.
//!
//! Every seam-crossing function carries a `#[instrument]` span (engine,
//! sources, wire). The audit seam emits one INFO event per statement — with
//! the JSON formatter that is a structured audit line per query, no extra
//! infrastructure required.

use anyhow::Result;

/// Initialize global tracing. `json = true` emits JSON lines (ship to Loki/ELK);
/// `json = false` emits human-readable text for development.
pub fn init_tracing(json: bool) -> Result<()> {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,federation_proxy=debug"));

    let fmt = tracing_subscriber::fmt::layer().with_target(true);
    let registry = tracing_subscriber::registry().with(filter);
    if json {
        registry.with(fmt.json()).try_init()?;
    } else {
        registry.with(fmt).try_init()?;
    }
    Ok(())
}

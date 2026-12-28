//! Observability: `tracing` spans plus optional OTLP export behind the `otel` feature.
//!
//! Without `otel`, logs stay local with no collector needed. With `otel` and
//! `OTEL_EXPORTER_OTLP_ENDPOINT` set, spans export over gRPC to a collector such as Jaeger or Tempo.
//! Unreachable collectors drop spans rather than panicking the process.

use anyhow::Result;
/// Initialize global tracing. `json = true` emits JSON lines (ship to Loki/ELK);
/// `json = false` emits human-readable text for development.
pub fn init_tracing(json: bool) -> Result<()> {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,parquet_codec_lab=info,object_store=info"));

    let fmt = tracing_subscriber::fmt::layer().with_target(true);

    let registry = tracing_subscriber::registry().with(filter);
    #[cfg(feature = "otel")]
    let registry = registry.with(otel_layer());
    #[cfg(not(feature = "otel"))]
    let registry = registry;

    if json {
        registry.with(fmt.json()).try_init()?;
    } else {
        registry.with(fmt).try_init()?;
    }
    Ok(())
}

/// OTLP layer. Only compiled in with `--features otel`.
#[cfg(feature = "otel")]
fn otel_layer<S>() -> Option<
    tracing_opentelemetry::OpenTelemetryLayer<S, opentelemetry_sdk::trace::SdkTracer>,
>
where
    S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
{
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::WithExportConfig;

    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()?;
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()
        .ok()?;
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .build();
    let tracer = provider.tracer("lakehouse-node");
    opentelemetry::global::set_tracer_provider(provider);
    Some(tracing_opentelemetry::layer().with_tracer(tracer))
}

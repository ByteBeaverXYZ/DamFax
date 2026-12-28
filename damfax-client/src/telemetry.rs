use opentelemetry::{trace::TracerProvider as _, KeyValue};
use opentelemetry_otlp::SpanExporter;
use opentelemetry_sdk::{trace::SdkTracerProvider, Resource};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

pub struct TelemetryGuard {
    provider: Option<SdkTracerProvider>,
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take() {
            let _ = provider.shutdown();
        }
    }
}

/// Initialize structured tracing and, if `OTEL_EXPORTER_OTLP_ENDPOINT` is set,
/// attach a blocking OpenTelemetry OTLP/HTTP trace exporter.
pub fn init_telemetry(service_name: &'static str) -> TelemetryGuard {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,damfax=debug"));
    let fmt_layer = tracing_subscriber::fmt::layer();

    let otlp_enabled = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false);

    if otlp_enabled {
        match SpanExporter::builder().with_http().build() {
            Ok(exporter) => {
                let resource = Resource::builder()
                    .with_attribute(KeyValue::new("service.name", service_name))
                    .build();
                let provider = SdkTracerProvider::builder()
                    .with_simple_exporter(exporter)
                    .with_resource(resource)
                    .build();
                let tracer = provider.tracer(service_name);
                let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);

                tracing_subscriber::registry()
                    .with(filter)
                    .with(fmt_layer)
                    .with(otel_layer)
                    .init();

                tracing::info!(service = service_name, "OpenTelemetry OTLP exporter enabled");
                return TelemetryGuard {
                    provider: Some(provider),
                };
            }
            Err(e) => {
                eprintln!("warning: failed to initialize OTLP exporter: {e}");
            }
        }
    }

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .init();

    TelemetryGuard { provider: None }
}

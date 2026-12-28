//! Part 14: wiring `tracing` to JSON logs and, optionally, to OpenTelemetry.
//!
//! The engine only *emits* spans and events. Nothing in `promisekeeper` picks
//! where they go; that is this crate's job, and it is a few lines in `main`:
//!
//! ```no_run
//! use promisekeeper_telemetry::{init, TelemetryConfig};
//!
//! # async fn run() -> Result<(), promisekeeper_telemetry::TelemetryError> {
//! let telemetry = init(&TelemetryConfig::from_env("pk-server"))?;
//! // ... run the program ...
//! telemetry.shutdown(); // flush spans that are still queued for export
//! # Ok(())
//! # }
//! ```
//!
//! Settings, all optional:
//! - `RUST_LOG`: standard filter syntax; default `info`.
//! - `PK_LOG_FORMAT`: `json` (default) or `compact`.
//! - `PK_OTLP`: set to `1` to export spans over OTLP/HTTP. The endpoint comes
//!   from `OTEL_EXPORTER_OTLP_ENDPOINT` (default `http://localhost:4318`).
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::Resource;
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

/// How log lines are written to stderr.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    /// One JSON object per line, with the current span's fields attached.
    Json,
    /// A single human-readable line per event.
    Compact,
}

#[derive(Debug, Clone)]
pub struct TelemetryConfig {
    /// The `service.name` resource attribute that identifies this process in a trace backend.
    pub service_name: String,
    pub log_format: LogFormat,
    /// Export spans over OTLP/HTTP.
    pub otlp: bool,
    /// Used when `RUST_LOG` is not set.
    pub default_filter: String,
}

impl TelemetryConfig {
    pub fn new(service_name: impl Into<String>) -> Self {
        TelemetryConfig {
            service_name: service_name.into(),
            log_format: LogFormat::Json,
            otlp: false,
            default_filter: "info".to_string(),
        }
    }

    /// Defaults, overridden by `PK_LOG_FORMAT` and `PK_OTLP`.
    pub fn from_env(service_name: impl Into<String>) -> Self {
        let mut config = Self::new(service_name);
        if std::env::var("PK_LOG_FORMAT").is_ok_and(|v| v.eq_ignore_ascii_case("compact")) {
            config.log_format = LogFormat::Compact;
        }
        config.otlp = std::env::var("PK_OTLP").is_ok_and(|v| v == "1");
        config
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TelemetryError {
    #[error("cannot build the OTLP span exporter: {0}")]
    Exporter(#[from] opentelemetry_otlp::ExporterBuildError),
    #[error("a global tracing subscriber is already installed")]
    AlreadyInstalled(#[from] tracing_subscriber::util::TryInitError),
}

/// Keep this alive for as long as the program runs. Spans reach the exporter
/// in batches, so a program that exits without flushing loses the last few.
#[derive(Debug)]
pub struct TelemetryGuard {
    provider: Option<SdkTracerProvider>,
}

impl TelemetryGuard {
    /// Flush queued spans and stop the exporter. Safe to call once; `Drop`
    /// does the same if you forget.
    pub fn shutdown(mut self) {
        self.flush_and_stop();
    }

    fn flush_and_stop(&mut self) {
        if let Some(provider) = self.provider.take() {
            if let Err(err) = provider.shutdown() {
                eprintln!("promisekeeper-telemetry: exporter shutdown failed: {err}");
            }
        }
    }
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        self.flush_and_stop();
    }
}

fn build_provider(service_name: &str) -> Result<SdkTracerProvider, TelemetryError> {
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .build()?;
    Ok(SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(
            Resource::builder()
                .with_service_name(service_name.to_owned())
                .build(),
        )
        .build())
}

/// Install the global subscriber: an env filter, a log layer on stderr, and
/// (when `config.otlp` is true) an OpenTelemetry layer.
pub fn init(config: &TelemetryConfig) -> Result<TelemetryGuard, TelemetryError> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(&config.default_filter));

    let provider = if config.otlp {
        Some(build_provider(&config.service_name)?)
    } else {
        None
    };
    let otel = provider
        .as_ref()
        .map(|p| tracing_opentelemetry::layer().with_tracer(p.tracer("promisekeeper")));

    // Both format layers are `Option`s: exactly one is `Some`, and a `None`
    // layer does nothing. That avoids boxing two different layer types.
    let json = (config.log_format == LogFormat::Json).then(|| {
        tracing_subscriber::fmt::layer()
            .json()
            .with_writer(std::io::stderr)
            .with_current_span(true)
            // The full chain of enclosing spans, so an event inside an `attempt` span still
            // carries the promise id from its parent.
            .with_span_list(true)
    });
    let compact = (config.log_format == LogFormat::Compact).then(|| {
        tracing_subscriber::fmt::layer()
            .compact()
            .with_writer(std::io::stderr)
            .with_span_events(FmtSpan::NONE)
    });

    tracing_subscriber::registry()
        .with(filter)
        .with(otel)
        .with(json)
        .with(compact)
        .try_init()?;
    Ok(TelemetryGuard { provider })
}

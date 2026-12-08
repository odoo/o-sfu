//! Process-global tracing setup and correlation spans.
//!
//! [`init_tracing`] installs the subscriber that the formatter tests also
//! build. Every OpenTelemetry dependency stays in the `otel` module, which
//! the `otel-tracing` feature swaps for inert stand-ins.

mod json;
#[cfg(feature = "otel-tracing")]
mod otel;
#[cfg(not(feature = "otel-tracing"))]
#[path = "otel_disabled.rs"]
mod otel;

use std::io;

use anyhow::Result;
use serde::Serialize;
use tracing::{Span, Subscriber, field};
use tracing_subscriber::{
    EnvFilter, Registry,
    fmt::{MakeWriter, format::JsonFields, layer as fmt_layer},
    layer::SubscriberExt,
    registry::LookupSpan,
    util::SubscriberInitExt,
};

use self::json::JsonFormatter;
use crate::{TelemetryConfig, TelemetryLogFormat, schema};

const DEFAULT_ENV_FILTER: &str = "o_sfu=info,o_sfu_core=info,o_sfu_router=info";

/// Keeps trace export running until dropped.
#[derive(Debug, Default)]
pub struct TelemetryHandle {
    _trace_export: otel::TraceExport,
}

/// Resource attributes repeated on every JSON log line and exported span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct ResourceFields {
    #[serde(rename = "service.name")]
    service_name: String,
    #[serde(rename = "service.version")]
    service_version: String,
    #[serde(rename = "service.instance.id")]
    service_instance_id: String,
    #[serde(rename = "deployment.environment")]
    deployment_environment: String,
}

impl ResourceFields {
    fn new(config: &TelemetryConfig, process_id: u32) -> Self {
        Self {
            service_name: config.resource.service_name.clone(),
            service_version: env!("CARGO_PKG_VERSION").to_owned(),
            service_instance_id: config.resource.resolved_instance_id(process_id),
            deployment_environment: config.resource.deployment_environment.clone(),
        }
    }
}

/// Installs the configured tracing subscriber and retains its exporter until
/// the returned handle is dropped.
///
/// # Errors
///
/// Returns an [`anyhow::Error`] when subscriber initialization fails or when the
/// `otel-tracing` feature is enabled and OTLP exporter construction fails.
pub fn init_tracing(config: &TelemetryConfig, process_id: u32) -> Result<TelemetryHandle> {
    let resource = ResourceFields::new(config, process_id);
    let trace_export = otel::TraceExport::new(config, &resource)?;
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_error| EnvFilter::new(DEFAULT_ENV_FILTER));
    subscriber(
        env_filter,
        config.log_format,
        resource.clone(),
        &trace_export,
        io::stdout,
    )
    .try_init()?;
    tracing::info!(
        event = schema::event::RUNTIME_TELEMETRY_INITIALIZED,
        service_name = resource.service_name.as_str(),
        service_version = resource.service_version.as_str(),
        deployment_environment = resource.deployment_environment.as_str(),
        service_instance_id = resource.service_instance_id.as_str(),
        log_format = config.log_format.as_str(),
        common_fields = ?schema::COMMON_FIELD_NAMES,
        correlation_fields = ?schema::CORRELATION_FIELD_NAMES,
        trace_export_otlp_endpoint = otel::endpoint_label(config),
        "initialized runtime telemetry"
    );
    Ok(TelemetryHandle {
        _trace_export: trace_export,
    })
}

fn subscriber<W>(
    env_filter: EnvFilter,
    format: TelemetryLogFormat,
    resource: ResourceFields,
    trace_export: &otel::TraceExport,
    writer: W,
) -> impl Subscriber + Send + Sync + for<'span> LookupSpan<'span> + use<W>
where
    W: for<'writer> MakeWriter<'writer> + Send + Sync + 'static,
{
    // `Option` layers do not forward `on_register_dispatch`, which the trace id
    // lookup needs, so this layer is installed for every format.
    let trace_ids = otel::TraceIds::default();
    let (compact, json) = match format {
        TelemetryLogFormat::Compact => (
            Some(fmt_layer().with_target(false).compact().with_writer(writer)),
            None,
        ),
        TelemetryLogFormat::Json => (
            None,
            Some(
                fmt_layer()
                    .fmt_fields(JsonFields::new())
                    .event_format(JsonFormatter::new(resource, trace_ids.clone()))
                    .with_ansi(false)
                    .with_writer(writer),
            ),
        ),
    };
    Registry::default()
        .with(env_filter)
        .with(trace_ids)
        .with(json)
        .with(compact)
        .with(trace_export.layer())
}

/// Span with empty correlation fields that handlers record once known.
macro_rules! correlation_span {
    ($name:literal $(, $($fields:tt)+)?) => {
        activated_span(tracing::info_span!(
            $name,
            $($($fields)+,)?
            { schema::field::ROOM_ID } = field::Empty,
            { schema::field::USER_ID } = field::Empty,
            { schema::field::CONNECTION_ID } = field::Empty,
            { schema::field::REMOTE_ADDRESS } = field::Empty
        ))
    };
}

#[must_use]
pub fn http_request_span(route: &'static str) -> Span {
    correlation_span!("http.request", "otel.kind" = "server", route)
}

#[must_use]
pub fn ws_upgrade_span() -> Span {
    correlation_span!("ws.upgrade")
}

#[must_use]
pub fn ws_handshake_span() -> Span {
    correlation_span!("ws.handshake")
}

/// Assigns the span's trace context at creation when trace export is compiled in.
#[must_use]
pub fn activated_span(span: Span) -> Span {
    otel::activate(&span);
    span
}

#[cfg(test)]
#[path = "TESTS/mod.rs"]
mod tests;

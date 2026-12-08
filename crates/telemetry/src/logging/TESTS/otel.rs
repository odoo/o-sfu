use std::{error::Error, io};

use opentelemetry::trace::TraceContextExt;
use opentelemetry_sdk::trace::SdkTracerProvider;
use serde_json::Value;
use tracing::{Span, subscriber};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use super::{TraceExport, normalize_endpoint};
use crate::logging::{
    activated_span,
    tests::{SharedWriter, json_subscriber, json_values},
};

/// Trace export with valid trace contexts and no network exporter.
fn local_trace_export() -> TraceExport {
    TraceExport {
        provider: Some(SdkTracerProvider::builder().build()),
    }
}

#[test]
fn normalize_endpoint_appends_default_http_trace_path() {
    assert_eq!(
        normalize_endpoint("http://collector:4318"),
        "http://collector:4318/v1/traces"
    );
    assert_eq!(
        normalize_endpoint("http://collector:4318/v1/traces"),
        "http://collector:4318/v1/traces"
    );
}

/// Emits events under an explicit parent, under the entered span and without
/// a parent. Returns the trace id of the explicit parent.
fn emit_scoped_events() -> String {
    let parent = activated_span(tracing::info_span!(parent: None, "parent"));
    let entered = activated_span(tracing::info_span!(parent: None, "entered"));
    let _guard = entered.enter();
    emit_events(&parent);
    parent
        .context()
        .span()
        .span_context()
        .trace_id()
        .to_string()
}

fn emit_events(parent: &Span) {
    tracing::info!(parent: parent, "explicit parent");
    tracing::info!("entered parent");
    tracing::info!(parent: None, "unparented event");
}

#[test]
fn json_formatter_reports_the_event_parent_trace_id() -> Result<(), Box<dyn Error>> {
    let writer = SharedWriter::default();
    let trace_export = local_trace_export();
    let parent_trace_id = subscriber::with_default(
        json_subscriber(writer.clone(), &trace_export),
        emit_scoped_events,
    );
    let values = json_values(&writer)?;
    let [parented, entered, unparented] = values.as_slice() else {
        return Err(io::Error::other("expected three JSON logs").into());
    };
    assert_eq!(
        parented.get("trace_id").and_then(Value::as_str),
        Some(parent_trace_id.as_str())
    );
    let entered_trace_id = entered.get("trace_id").and_then(Value::as_str);
    assert!(entered_trace_id.is_some_and(|id| id != parent_trace_id));
    assert!(unparented.get("trace_id").is_none());
    Ok(())
}

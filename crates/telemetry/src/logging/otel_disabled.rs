//! Inert stand-ins for the `otel` module when `otel-tracing` is off.

use anyhow::Result;
use tracing::{Span, Subscriber};
use tracing_subscriber::{
    Layer,
    fmt::{FmtContext, format::JsonFields},
    layer::Identity,
};

use super::ResourceFields;
use crate::TelemetryConfig;

#[derive(Debug, Default)]
pub(super) struct TraceExport {}

impl TraceExport {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "matches the fallible OTLP constructor of the otel-tracing build"
    )]
    pub(super) fn new(_config: &TelemetryConfig, _resource: &ResourceFields) -> Result<Self> {
        Ok(Self {})
    }

    #[expect(
        clippy::unused_self,
        reason = "matches the export layer accessor of the otel-tracing build"
    )]
    pub(super) fn layer(&self) -> Identity {
        Identity::new()
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct TraceIds {}

impl TraceIds {
    #[expect(
        clippy::unused_self,
        reason = "matches the trace id lookup of the otel-tracing build"
    )]
    pub(super) fn trace_id<S>(&self, _ctx: &FmtContext<'_, S, JsonFields>) -> Option<String>
    where
        S: Subscriber,
    {
        None
    }
}

impl<S: Subscriber> Layer<S> for TraceIds {}

pub(super) fn activate(_span: &Span) {}

pub(super) fn endpoint_label(_config: &TelemetryConfig) -> &'static str {
    "feature_disabled"
}

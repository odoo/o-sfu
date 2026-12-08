//! OpenTelemetry span export and trace ids for JSON logs.

use std::sync::{Arc, OnceLock};

use anyhow::Result;
use opentelemetry::{
    KeyValue, global,
    trace::{TraceContextExt, TracerProvider as _},
};
use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::{
    Resource,
    trace::{RandomIdGenerator, Sampler, SdkTracerProvider},
};
use tracing::{Dispatch, Span, Subscriber, dispatcher::WeakDispatch};
use tracing_opentelemetry::{OpenTelemetrySpanExt, get_otel_context};
use tracing_subscriber::{
    Layer,
    fmt::{FmtContext, format::JsonFields},
    registry::LookupSpan,
};

use super::ResourceFields;
use crate::{TelemetryConfig, schema};

const PRODUCTION_ENVIRONMENT_NAME: &str = "production";
const PRODUCTION_TRACE_SAMPLE_RATIO: f64 = 0.05;
const TRACE_EXPORTER_NAME: &str = "o-sfu.runtime";

/// OTLP span export, shut down when dropped.
#[derive(Debug, Default)]
pub(super) struct TraceExport {
    provider: Option<SdkTracerProvider>,
}

impl TraceExport {
    /// Starts export when an OTLP endpoint is configured and installs its
    /// provider as the global tracer provider.
    pub(super) fn new(config: &TelemetryConfig, resource: &ResourceFields) -> Result<Self> {
        let Some(endpoint) = config.trace_export.otlp_endpoint.as_deref() else {
            return Ok(Self::default());
        };
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(normalize_endpoint(endpoint))
            .build()?;
        let provider = SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_sampler(sampler(resource.deployment_environment.as_str()))
            .with_id_generator(RandomIdGenerator::default())
            .with_resource(
                Resource::builder_empty()
                    .with_attributes([
                        KeyValue::new(schema::field::SERVICE_NAME, resource.service_name.clone()),
                        KeyValue::new(
                            schema::field::SERVICE_VERSION,
                            resource.service_version.clone(),
                        ),
                        KeyValue::new(
                            schema::field::SERVICE_INSTANCE_ID,
                            resource.service_instance_id.clone(),
                        ),
                        KeyValue::new(
                            schema::field::DEPLOYMENT_ENVIRONMENT,
                            resource.deployment_environment.clone(),
                        ),
                    ])
                    .build(),
            )
            .build();
        global::set_tracer_provider(provider.clone());
        Ok(Self {
            provider: Some(provider),
        })
    }

    /// Layer that exports spans, absent when export is off.
    pub(super) fn layer<S>(&self) -> Option<impl Layer<S> + use<S>>
    where
        S: Subscriber + for<'span> LookupSpan<'span>,
    {
        self.provider.as_ref().map(|provider| {
            tracing_opentelemetry::layer().with_tracer(provider.tracer(TRACE_EXPORTER_NAME))
        })
    }
}

impl Drop for TraceExport {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take()
            && let Err(_error) = provider.shutdown()
        {
            // Drop cannot surface shutdown failures to a caller, and logging here would
            // recurse through the subscriber that is being torn down.
        }
    }
}

/// Resolves the trace id of an event's parent span for JSON logs.
#[derive(Debug, Clone, Default)]
pub(super) struct TraceIds {
    dispatch: Arc<OnceLock<WeakDispatch>>,
}

impl TraceIds {
    pub(super) fn trace_id<S>(&self, ctx: &FmtContext<'_, S, JsonFields>) -> Option<String>
    where
        S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    {
        let dispatch = self.dispatch.get()?.upgrade()?;
        let parent = ctx.parent_span()?;
        let context = get_otel_context(&parent.id(), &dispatch)?;
        let span = context.span();
        let span_context = span.span_context();
        span_context
            .is_valid()
            .then(|| span_context.trace_id().to_string())
    }
}

impl<S: Subscriber> Layer<S> for TraceIds {
    fn on_register_dispatch(&self, dispatch: &Dispatch) {
        // Nested get_default calls hide the subscriber during event dispatch,
        // so keep a weak handle to the dispatch this layer was registered with.
        let _ = self.dispatch.set(dispatch.downgrade());
    }
}

pub(super) fn activate(span: &Span) {
    let _context = span.context();
}

pub(super) fn endpoint_label(config: &TelemetryConfig) -> &str {
    config
        .trace_export
        .otlp_endpoint
        .as_deref()
        .unwrap_or("disabled")
}

fn sampler(deployment_environment: &str) -> Sampler {
    if deployment_environment == PRODUCTION_ENVIRONMENT_NAME {
        Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            PRODUCTION_TRACE_SAMPLE_RATIO,
        )))
    } else {
        Sampler::AlwaysOn
    }
}

fn normalize_endpoint(endpoint: &str) -> String {
    if endpoint.ends_with("/v1/traces") {
        endpoint.to_owned()
    } else {
        format!("{}/v1/traces", endpoint.trim_end_matches('/'))
    }
}

#[cfg(test)]
#[path = "TESTS/otel.rs"]
mod tests;

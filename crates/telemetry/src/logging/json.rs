//! JSON log envelope with event fields kept apart from span fields.

use std::fmt;

use serde::{
    Serialize, Serializer,
    ser::{Error as _, SerializeSeq},
};
use serde_json::value::RawValue;
use time::format_description::well_known::Rfc3339;
use tracing::{Event, Subscriber};
use tracing_serde::fields::AsMap;
use tracing_subscriber::{
    fmt::{
        FmtContext, FormattedFields,
        format::{FormatEvent, JsonFields, Writer},
    },
    registry::{LookupSpan, Scope},
};

use super::{ResourceFields, otel::TraceIds};

#[derive(Debug, Clone)]
pub(super) struct JsonFormatter {
    resource: ResourceFields,
    trace_ids: TraceIds,
}

impl JsonFormatter {
    /// `trace_ids` must also be installed as a layer of the same subscriber.
    pub(super) fn new(resource: ResourceFields, trace_ids: TraceIds) -> Self {
        Self {
            resource,
            trace_ids,
        }
    }
}

#[derive(Serialize)]
struct JsonEvent<'a, E, S> {
    timestamp: String,
    level: &'static str,
    target: &'static str,
    #[serde(flatten)]
    resource: &'a ResourceFields,
    #[serde(skip_serializing_if = "Option::is_none")]
    trace_id: Option<String>,
    fields: E,
    spans: S,
}

#[derive(Serialize)]
struct JsonSpan<'a> {
    name: &'static str,
    fields: &'a RawValue,
}

struct JsonSpans<'a, 'context, S>(&'a FmtContext<'context, S, JsonFields>);

impl<S> FormatEvent<S, JsonFields> for JsonFormatter
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, JsonFields>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let payload = JsonEvent {
            timestamp: time::OffsetDateTime::now_utc()
                .format(&Rfc3339)
                .map_err(|_error| fmt::Error)?,
            level: event.metadata().level().as_str(),
            target: event.metadata().target(),
            resource: &self.resource,
            trace_id: self.trace_ids.trace_id(ctx),
            fields: event.field_map(),
            spans: JsonSpans(ctx),
        };
        let encoded = serde_json::to_string(&payload).map_err(|_error| fmt::Error)?;
        writeln!(writer, "{encoded}")
    }
}

impl<S> Serialize for JsonSpans<'_, '_, S>
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn serialize<T: Serializer>(&self, serializer: T) -> Result<T::Ok, T::Error> {
        let mut sequence = serializer.serialize_seq(None)?;
        // Explicit-parent events can belong to a different scope than the entered span.
        for span in self.0.event_scope().into_iter().flat_map(Scope::from_root) {
            let extensions = span.extensions();
            if let Some(fields) = extensions.get::<FormattedFields<JsonFields>>() {
                let fields = serde_json::from_str::<&RawValue>(fields.fields.as_str())
                    .map_err(T::Error::custom)?;
                sequence.serialize_element(&JsonSpan {
                    name: span.name(),
                    fields,
                })?;
            }
        }
        sequence.end()
    }
}

use o_sfu_telemetry::{diagnostics::DiagnosticsTransportHealth, metrics::SourceSelectionKind};

use crate::engine::{media_transport::TransportSessionHealth, source_model::SourceSelector};

pub(crate) const fn diagnostics_transport_health(
    health: TransportSessionHealth,
) -> DiagnosticsTransportHealth {
    match health {
        TransportSessionHealth::Connected => DiagnosticsTransportHealth::Connected,
        TransportSessionHealth::Disconnected => DiagnosticsTransportHealth::Disconnected,
    }
}

pub(crate) const fn source_selection_kind(selector: SourceSelector) -> SourceSelectionKind {
    match selector {
        SourceSelector::Open => SourceSelectionKind::Open,
        SourceSelector::Encoding(_) => SourceSelectionKind::Encoding,
    }
}

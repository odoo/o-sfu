use super::ForwardingDestination;
use crate::TransportMediaId;

impl ForwardingDestination {
    /// Exposes the local RTC route handle for route-planner assertions.
    pub(crate) const fn local_route(&self) -> Option<(TransportMediaId, usize)> {
        match self {
            Self::LocalRtc(destination) => Some((destination.src_media, destination.dst_idx)),
            Self::PacketSink(_) | Self::Relay(_) => None,
        }
    }
}

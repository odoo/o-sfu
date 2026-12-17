use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use o_sfu_model::UserId;
use o_sfu_router::rtp::MediaCapabilities;
use o_sfu_telemetry::metrics::{RuntimeMetrics, WorkerMetrics};
use str0m::{change::SdpAnswer, net::Protocol};

use super::{
    bootstrap, codec,
    packet_loop::{
        IngressPacket, ingress_routing::route_pkt_to_session_at, routing_miss::DemuxRecoveryState,
    },
    state::{PacketLoopState, demux::RemoteTransportAddr},
};
use crate::{Bitrate, ConnectionId, MediaWorkerId, RoomInstanceId, TransportSessionKey};

const MAX_PACKET_LEN: usize = 1500;
const MAX_REPEATS: u8 = 8;

#[must_use]
pub fn client_rtp_capabilities_from_answer(answer_sdp: &str) -> Option<MediaCapabilities> {
    codec::validate_answer_sdp(answer_sdp).ok()?;
    let answer = SdpAnswer::from_sdp_string(answer_sdp).ok()?;
    codec::client_rtp_capabilities_from_sdp_answer(&answer).unwrap_or_default()
}

pub fn route_packet_loop_ingress_demux(
    mode: u8,
    source_port: u16,
    candidate_port: u16,
    packet: &[u8],
    repeats: u8,
) {
    let source_addr = SocketAddr::from(([127, 0, 0, 1], source_port));
    let candidate_addr = SocketAddr::from(([127, 0, 0, 1], candidate_port));
    let mut fixture = IngressDemuxFuzzFixture::new(source_addr, candidate_addr);
    match mode % 4 {
        0 => fixture.route_repeated(packet, repeats),
        1 => {
            fixture.pin_live_route();
            fixture.route_repeated(packet, repeats);
        }
        2 => {
            fixture.pin_live_route();
            fixture.remove_session();
            fixture.route_repeated(packet, repeats);
        }
        _ => {
            fixture.route_once(packet);
            fixture.route_repeated(packet, repeats);
        }
    }
}

struct IngressDemuxFuzzFixture {
    state: PacketLoopState,
    demux: DemuxRecoveryState,
    worker_metrics: Arc<WorkerMetrics>,
    session_key: TransportSessionKey,
    datagram: IngressPacket,
}

impl IngressDemuxFuzzFixture {
    fn new(source_addr: SocketAddr, candidate_addr: SocketAddr) -> Self {
        let session_key = TransportSessionKey::new(
            RoomInstanceId::from_raw(61),
            MediaWorkerId::from_raw(0),
            ConnectionId::from_raw(62),
            UserId::Integer(63),
        );
        let mut state = PacketLoopState::default();
        let _ = bootstrap::test_support::ensure_session_rtc_state(
            &mut state.users,
            &session_key,
            candidate_addr,
            Bitrate::from_mbps(10),
        );
        let metrics = RuntimeMetrics::default();
        Self {
            state,
            demux: DemuxRecoveryState::new(),
            worker_metrics: metrics.register_worker(0),
            session_key,
            datagram: IngressPacket {
                source_addr,
                candidate_addr,
                received_at: Instant::now() + Duration::from_secs(1),
                packet: Vec::with_capacity(MAX_PACKET_LEN),
                protocol: Protocol::Udp,
            },
        }
    }

    fn pin_live_route(&mut self) {
        let _ = self.state.remote_addr_demux.remember_remote_addr(
            RemoteTransportAddr::new(self.datagram.source_addr, Protocol::Udp),
            &self.session_key,
        );
    }

    fn remove_session(&mut self) {
        let _ = self.state.users.remove(&self.session_key);
    }

    fn route_repeated(&mut self, packet: &[u8], repeats: u8) {
        let repeats = repeats.clamp(1, MAX_REPEATS);
        for _ in 0..repeats {
            self.route_once(packet);
        }
    }

    fn route_once(&mut self, packet: &[u8]) {
        let packet = packet.get(..MAX_PACKET_LEN).unwrap_or(packet);
        self.datagram.packet.clear();
        self.datagram.packet.extend_from_slice(packet);
        route_pkt_to_session_at(
            &mut self.state,
            &mut self.demux,
            &self.worker_metrics,
            &self.datagram,
        );
    }
}

use std::{
    error::Error,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Instant,
};

use o_sfu_model::UserId;
use o_sfu_rfc::webrtc::ice::transport;
use o_sfu_router::rtp::{MediaStream, StreamBinding};
use o_sfu_telemetry::metrics::{RuntimeMetrics, WorkerMetrics};
use str0m::{Candidate, Event, Rtc, bwe::BweKind, change::SdpOffer, media::MediaKind};
use tokio::sync::oneshot;

use super::*;
use crate::{
    AppliedSessionAnswer, ParsedSessionAnswer, RtcSessionOffer, RtcWorkerCommand, RtcWorkerConfig,
    RtcWorkerResponse, TransportSessionKey,
    bootstrap::test_support::ensure_session_rtc_state,
    control::{WorkerCommandContext, handle_worker_command},
    egress::TcpEgress,
    state::{PacketLoopState, RtcSnapshotState, bitrate::BitrateRegistry},
    test_support::test_transport_session_key,
    worker::{
        self,
        session_drain_peer::{
            connect_rtc_pair, deliver_collecting, drain_mutation, exchange_until_connected,
            take_rtcp,
        },
    },
};

#[test]
fn keep_existing_primary_replaces_the_complete_repair_pair() -> Result<(), &'static str> {
    let mut rtc = Rtc::builder().set_rtp_mode(true).build(Instant::now());
    let mid = Mid::from("cam-up");
    let primary = Ssrc::from(101);
    let repair = Ssrc::from(102);
    let next_repair = Ssrc::from(103);
    let bitrate = Bitrate::from_mbps(1);
    let mut api = rtc.direct_api();
    api.declare_media(mid, MediaKind::Video);

    apply_recv_stream(
        &mut api,
        mid,
        None,
        primary,
        RecvStreamRepair {
            ssrc: Some(repair),
            nack_enabled: true,
        },
        bitrate,
        StaleSsrcPolicy::ReplaceStale,
    );
    apply_recv_stream(
        &mut api,
        mid,
        None,
        Ssrc::from(201),
        RecvStreamRepair {
            ssrc: Some(next_repair),
            nack_enabled: true,
        },
        bitrate,
        StaleSsrcPolicy::KeepExisting,
    );

    let stream = api
        .stream_rx_by_mid(mid, None)
        .ok_or("receive stream should remain declared")?;
    assert_eq!(stream.ssrc(), primary);
    assert_eq!(stream.rtx(), Some(next_repair));

    apply_recv_stream(
        &mut api,
        mid,
        None,
        Ssrc::from(202),
        RecvStreamRepair {
            ssrc: None,
            nack_enabled: false,
        },
        bitrate,
        StaleSsrcPolicy::KeepExisting,
    );
    let stream = api
        .stream_rx_by_mid(mid, None)
        .ok_or("primary receive stream should remain after repair removal")?;
    assert_eq!(stream.ssrc(), primary);
    assert_eq!(stream.rtx(), None);
    Ok(())
}

#[test]
fn inbound_cap_reaches_the_sender_on_add_and_refresh() -> Result<(), Box<dyn Error>> {
    let session = test_transport_session_key(5, 0, 6, UserId::Integer(7));
    let server_addr = SocketAddr::from(([127, 0, 0, 1], 46_200));
    let mid = Mid::from("aud-up");
    let primary = Ssrc::from(42_424);
    let mut state = PacketLoopState::default();
    ensure_session_rtc_state(
        &mut state.users,
        &session,
        server_addr,
        Bitrate::from_mbps(10),
    )?;
    let started_at = Instant::now();
    let mut peer = Rtc::builder().set_rtp_mode(true).build(started_at);
    let now = connect_rtc_pair(
        server_rtc(&mut state, &session)?,
        &mut peer,
        server_addr,
        SocketAddr::from(([127, 0, 0, 1], 46_201)),
        started_at,
    )?;
    {
        let mut api = peer.direct_api();
        api.declare_media(mid, MediaKind::Audio);
        api.declare_stream_tx(primary, None, mid, None);
    }
    drain_mutation(&mut peer)?;

    WorkerCommands::new(server_addr, Bitrate::from_kbps(600)).request(
        &mut state,
        now,
        |response| RtcWorkerCommand::AddRecvMedia {
            session_key: session.clone(),
            media_kind: MediaKind::Audio,
            rtp_parameters: recv_parameters(mid, primary),
            response,
        },
    )?;
    assert_eq!(
        sent_rembs(server_rtc(&mut state, &session)?, &mut peer, now)?,
        [(mid, 600_000)]
    );

    // Answer application reapplies cap to kept bindings and to bindings
    // recreated for new repair SSRC.
    for (repair_ssrc, cap_kbps) in [(None, 800), (Some(Ssrc::from(42_425)), 900)] {
        apply_recv_stream(
            &mut server_rtc(&mut state, &session)?.direct_api(),
            mid,
            None,
            primary,
            RecvStreamRepair {
                ssrc: repair_ssrc,
                nack_enabled: repair_ssrc.is_some(),
            },
            Bitrate::from_kbps(cap_kbps),
            StaleSsrcPolicy::KeepExisting,
        );
        assert_eq!(
            sent_rembs(server_rtc(&mut state, &session)?, &mut peer, now)?,
            [(mid, cap_kbps * 1_000)]
        );
    }
    Ok(())
}

#[test]
fn answered_renegotiation_sends_the_inbound_cap_to_the_sender() -> Result<(), Box<dyn Error>> {
    let session = test_transport_session_key(5, 0, 8, UserId::Integer(9));
    let primary = Ssrc::from(42_424);
    let commands = WorkerCommands::new(
        SocketAddr::from(([127, 0, 0, 1], 46_210)),
        Bitrate::from_kbps(700),
    );
    let mut state = PacketLoopState::default();
    let mut peer = Rtc::new(Instant::now());
    peer.add_local_candidate(Candidate::host(
        SocketAddr::from(([127, 0, 0, 1], 46_211)),
        transport::UDP,
    )?)
    .ok_or("peer candidate should register")?;
    let offer = commands.request(&mut state, Instant::now(), |response| {
        RtcWorkerCommand::CreateInitialSessionOffer {
            room_id: Arc::from("test-room"),
            session_key: session.clone(),
            mid_reuse: true,
            response,
        }
    })?;
    // Worker builds server `Rtc` during offer request, using current system
    // time. Exchange start time must follow offer request.
    let started_at = Instant::now();
    commands.answer(&mut state, &session, &mut peer, offer, started_at)?;
    // str0m clears RTCP feedback until connectivity checks nominate send
    // path. Producer therefore joins after connection, matching browser flow.
    let now = exchange_until_connected(server_rtc(&mut state, &session)?, &mut peer, started_at)?;

    let media = commands.request(&mut state, now, |response| RtcWorkerCommand::AddRecvMedia {
        session_key: session.clone(),
        media_kind: MediaKind::Audio,
        rtp_parameters: recv_parameters(Mid::from("aud-up"), primary),
        response,
    })?;
    let offer = commands.request(&mut state, now, |response| {
        RtcWorkerCommand::CreateSessionRenegotiationOffer {
            session_key: session.clone(),
            committed_consumers: Vec::new(),
            response,
        }
    })?;
    let mid = commands
        .answer(&mut state, &session, &mut peer, offer, now)?
        .negotiated_producer_parameters(media)
        .and_then(MediaStream::mid)
        .map(Mid::from)
        .ok_or("answer should negotiate the producer")?;
    // Received REMB reaches `StreamTx` only via matching SSRC. Test peer uses
    // `AddRecvMedia` SSRC for `StreamTx`.
    peer.direct_api()
        .declare_stream_tx(primary, None, mid, None);
    drain_mutation(&mut peer)?;
    assert_eq!(
        sent_rembs(server_rtc(&mut state, &session)?, &mut peer, now)?,
        [(mid, 700_000)]
    );
    Ok(())
}

/// Worker command inputs with configured inbound cap `max_bitrate_in`.
struct WorkerCommands {
    candidate_addr: SocketAddr,
    config: RtcWorkerConfig,
    metrics: RuntimeMetrics,
    worker_metrics: Arc<WorkerMetrics>,
    bitrate_registry: Arc<Mutex<BitrateRegistry>>,
    snapshot_state: Arc<Mutex<RtcSnapshotState>>,
}

impl WorkerCommands {
    fn new(candidate_addr: SocketAddr, max_bitrate_in: Bitrate) -> Self {
        let metrics = RuntimeMetrics::default();
        Self {
            candidate_addr,
            config: worker::test_support::rtc_worker_config(max_bitrate_in),
            worker_metrics: metrics.register_worker(0),
            metrics,
            bitrate_registry: Arc::default(),
            snapshot_state: Arc::default(),
        }
    }

    /// Handles command built around response channel, returning worker result.
    fn request<T>(
        &self,
        state: &mut PacketLoopState,
        now: Instant,
        command: impl FnOnce(RtcWorkerResponse<T>) -> RtcWorkerCommand,
    ) -> Result<T, Box<dyn Error>> {
        let (response, mut outcome) = oneshot::channel();
        handle_worker_command(
            state,
            &mut TcpEgress::default(),
            &WorkerCommandContext {
                bitrate_registry: &self.bitrate_registry,
                snapshot_state: &self.snapshot_state,
                candidate_addr: self.candidate_addr,
                now,
                config: &self.config,
                runtime_metrics: &self.metrics,
                worker_metrics: &self.worker_metrics,
            },
            command(response),
        );
        Ok(outcome.try_recv()??)
    }

    /// Passes server SDP to `peer` and `peer` SDP to `ApplySessionAnswer` for `session`.
    fn answer(
        &self,
        state: &mut PacketLoopState,
        session: &TransportSessionKey,
        peer: &mut Rtc,
        offer: RtcSessionOffer,
        now: Instant,
    ) -> Result<AppliedSessionAnswer, Box<dyn Error>> {
        let (offer_sdp, _upload_slots) = offer.into_session_offer().into_parts();
        let answer = peer
            .sdp_api()
            .accept_offer(SdpOffer::from_sdp_string(&offer_sdp)?)?;
        drain_mutation(peer)?;
        let answer = ParsedSessionAnswer::parse(&answer.to_sdp_string())?;
        self.request(state, now, |response| {
            RtcWorkerCommand::ApplySessionAnswer {
                session_key: session.clone(),
                answer,
                response,
            }
        })
    }
}

fn recv_parameters(mid: Mid, ssrc: Ssrc) -> MediaStream {
    MediaStream::new(vec![], vec![], vec![StreamBinding::new().with_ssrc(*ssrc)])
        .with_mid(mid.to_string())
}

fn server_rtc<'a>(
    state: &'a mut PacketLoopState,
    session: &TransportSessionKey,
) -> Result<&'a mut Rtc, &'static str> {
    state
        .users
        .get_mut(session)
        .map(|session_state| &mut session_state.rtc)
        .ok_or("server session should exist")
}

/// Delivers `server` RTCP output to `peer`, returning REMB caps from `peer` events.
fn sent_rembs(
    server: &mut Rtc,
    peer: &mut Rtc,
    now: Instant,
) -> Result<Vec<(Mid, u64)>, &'static str> {
    deliver_collecting(peer, &take_rtcp(server, now)?, now, |event| match event {
        Event::EgressBitrateEstimate(BweKind::Remb { mid, estimate }) => {
            Some((mid, estimate.as_u64()))
        }
        _ => None,
    })
}

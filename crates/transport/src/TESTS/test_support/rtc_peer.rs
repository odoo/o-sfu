//! A str0m peer driven by hand in tests.

use std::{net::SocketAddr, time::Instant};

use o_sfu_rfc::webrtc;
use str0m::{
    Candidate, Event, IceConnectionState, Input, Output, Rtc,
    change::SdpOffer,
    net::{Protocol, Transmit},
};

/// An `Rtc` with the state tests assert on: ICE state, DTLS connection, next
/// deadline and the routes used once ICE is connected.
pub struct Peer {
    pub rtc: Rtc,
    pub ice: IceConnectionState,
    pub connected: bool,
    pub deadline: Instant,
    pub nominated_routes: Vec<(Protocol, SocketAddr, SocketAddr)>,
}

impl Peer {
    /// Maximum outputs a fixture handles before it reports a stalled flow.
    pub const MAX_FIXTURE_STEPS: usize = 10_000;

    #[must_use]
    pub const fn new(rtc: Rtc, now: Instant) -> Self {
        Self {
            rtc,
            ice: IceConnectionState::New,
            connected: false,
            deadline: now,
            nominated_routes: Vec::new(),
        }
    }

    /// Builds a loopback UDP test peer on `port`.
    ///
    /// # Panics
    ///
    /// Panics if str0m rejects the loopback UDP host address.
    #[must_use]
    pub fn new_with_udp_candidate(port: u16) -> Self {
        let now = Instant::now();
        Self::new(Rtc::new(now), now).with_udp_candidate(port)
    }

    /// Adds a loopback UDP host address on `port`.
    ///
    /// # Panics
    ///
    /// Panics if str0m rejects the loopback UDP host address.
    #[allow(
        clippy::expect_used,
        reason = "loopback host candidate registration must hold in test fixtures"
    )]
    #[must_use]
    pub fn with_udp_candidate(mut self, port: u16) -> Self {
        self.rtc
            .add_local_candidate(
                Candidate::host(
                    SocketAddr::from(([127, 0, 0, 1], port)),
                    webrtc::ice::transport::UDP,
                )
                .expect("test host candidate should build"),
            )
            .expect("remote candidate should register");
        self
    }

    /// Accepts `offer_sdp` on this peer and returns the SDP answer.
    ///
    /// # Panics
    ///
    /// Panics if `offer_sdp` fails SDP parsing or str0m rejects it.
    #[allow(clippy::expect_used, reason = "test SDP offers must parse")]
    pub fn answer_offer(&mut self, offer_sdp: &str) -> String {
        let offer = SdpOffer::from_sdp_string(offer_sdp)
            .expect("adapter should return parseable SDP offer");
        self.answer_parsed_offer(offer)
    }

    #[allow(
        clippy::expect_used,
        reason = "test SDP offers must produce an SDP answer"
    )]
    pub(crate) fn answer_parsed_offer(&mut self, offer: SdpOffer) -> String {
        self.rtc
            .sdp_api()
            .accept_offer(offer)
            .expect("remote answer should build")
            .to_sdp_string()
    }

    /// Polls output until a future timeout and returns packets to send.
    ///
    /// # Panics
    ///
    /// Panics if str0m errors or exceeds [`Self::MAX_FIXTURE_STEPS`] outputs.
    #[allow(
        clippy::expect_used,
        clippy::panic,
        reason = "stalled or failing test peers must abort the fixture immediately"
    )]
    pub fn drain(&mut self, now: Instant) -> Vec<Transmit> {
        let mut packets = Vec::new();
        for _ in 0..Self::MAX_FIXTURE_STEPS {
            match self.rtc.poll_output().expect("RTC output") {
                Output::Timeout(deadline) if deadline <= now => {
                    self.rtc
                        .handle_input(Input::Timeout(now))
                        .expect("immediate timeout");
                }
                Output::Timeout(deadline) => {
                    self.deadline = deadline;
                    return packets;
                }
                Output::Event(Event::IceConnectionStateChange(state)) => self.ice = state,
                Output::Event(Event::Connected) => self.connected = true,
                Output::Event(_) => {}
                Output::Transmit(packet) => {
                    if self.ice.is_connected() {
                        self.nominated_routes.push((
                            packet.proto,
                            packet.source,
                            packet.destination,
                        ));
                    }
                    packets.push(packet);
                }
            }
        }
        panic!(
            "RTC did not reach a future timeout, last ICE state: {:?}",
            self.ice
        );
    }
}

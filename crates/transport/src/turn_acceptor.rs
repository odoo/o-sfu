//! TURN listener that ends the relayed path at the SFU itself.
//!
//! A client behind a firewall that only lets TLS or TCP out allocates a relay address here,
//! through a TLS terminator when the URL is `turns:`. The address is invented: packets the
//! client relays to the SFU candidate go straight to the worker of its session, which sees
//! an ordinary UDP peer at that address.
//!
//! ```text
//! browser -- TURN over TCP/TLS --> serve_turn_stream -- bare packets --> worker
//! ```

use std::{
    io::{self, IoSlice},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Instant,
};

use o_sfu_rfc::turn_framing::{ChannelData, TurnFrameDecoder, TurnFramingError};
use str0m::net::Protocol;
use thiserror::Error;
use tokio::{
    net::{
        TcpStream,
        tcp::{ReadHalf, WriteHalf},
    },
    select,
    sync::mpsc,
    time::{self, Duration, timeout, timeout_at},
};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::{
    RtcTurnConfig, RtcTurnDeadlines, RtcWorker, UfragWorkerMap,
    connection::{self, ConnectionError, ConnectionListener, UnknownUfragError},
    packet_loop::IngressPacket,
    state::demux::RemoteTransportAddr,
    turn_allocation::{self, TurnAction, TurnAllocation, TurnCredential, TurnError},
    worker::session_drain::SESSION_DRAIN_MAX_TRANSMITS,
};

/// Replies waiting for the writer. A client that does not read them stops being read.
const CONTROL_QUEUE_CAPACITY: usize = 8;

/// Starts the TURN listener. Dropping it closes every connection.
///
/// `sfu_ip` is the IP of the candidates offered to clients, the only one they can relay to.
///
/// # Errors
///
/// Returns the [`io::Error`] that prevented the listener from starting.
pub(crate) fn spawn(
    config: &RtcTurnConfig,
    sfu_ip: IpAddr,
    ufrag_worker_map: UfragWorkerMap,
    workers: Arc<[RtcWorker]>,
) -> io::Result<ConnectionListener> {
    let service = Arc::new(TurnService {
        credential: TurnCredential::new(&config.username, &config.password),
        deadlines: config.deadlines,
        relayed_addrs: RelayedAddrs::new(sfu_ip),
        sfu_ip,
        ufrag_worker_map,
        workers,
    });
    ConnectionListener::spawn(
        "rtc-turn-acceptor",
        config.bind_addr,
        config.max_conn,
        move |stream, client_addr| serve_turn_stream(stream, client_addr, Arc::clone(&service)),
    )
}

/// What every TURN connection needs from the listener.
struct TurnService {
    credential: TurnCredential,
    deadlines: RtcTurnDeadlines,
    relayed_addrs: RelayedAddrs,
    sfu_ip: IpAddr,
    ufrag_worker_map: UfragWorkerMap,
    workers: Arc<[RtcWorker]>,
}

/// Invents the relayed address of each connection.
///
/// Workers tell clients apart by remote address, so two live connections must not share one.
/// The documentation prefixes (RFC 5737, RFC 3849) are not routable: no real client can be
/// seen at these addresses, and a packet sent there by mistake goes nowhere.
#[derive(Debug)]
struct RelayedAddrs {
    /// ICE only pairs candidates of the same family.
    sfu_ip_is_v4: bool,
    next: AtomicU32,
}

impl RelayedAddrs {
    const FIRST_PORT: u16 = 49152;
    const PORTS_PER_IP: u32 = 16384;
    const IP_COUNT: u32 = 254;

    fn new(sfu_ip: IpAddr) -> Self {
        Self {
            sfu_ip_is_v4: sfu_ip.is_ipv4(),
            next: AtomicU32::new(0),
        }
    }

    /// Cannot clash with a real client, whose address is never in a documentation prefix, nor
    /// with another live connection: an address is only reused after all 4 million others.
    fn next(&self) -> SocketAddr {
        let index = self.next.fetch_add(1, Ordering::Relaxed);
        let port_offset = u16::try_from(index % Self::PORTS_PER_IP).unwrap_or_default();
        let host =
            1 + u8::try_from(index / Self::PORTS_PER_IP % Self::IP_COUNT).unwrap_or_default();
        let ip = if self.sfu_ip_is_v4 {
            IpAddr::V4(Ipv4Addr::new(192, 0, 2, host))
        } else {
            IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, host.into()))
        };
        SocketAddr::new(ip, Self::FIRST_PORT + port_offset)
    }
}

/// Failure encountered while serving a TURN connection.
#[derive(Debug, Error)]
enum TurnFailure {
    #[error(transparent)]
    Connection(#[from] ConnectionError),
    #[error(transparent)]
    Framing(#[from] TurnFramingError),
    #[error(transparent)]
    Turn(#[from] TurnError),
    #[error(transparent)]
    UnknownUfrag(#[from] UnknownUfragError),
    #[error("client did not allocate within {0:?}")]
    AllocateTimeout(Duration),
    #[error("client did not reach a session within {0:?}")]
    UfragTimeout(Duration),
    #[error("allocation expired")]
    AllocationExpired,
    #[error("client did not read what it was sent within {0:?}")]
    StalledWrite(Duration),
    #[error("could not register to the worker")]
    WorkerRegistrationFailed,
    #[error("packet loop is stopped")]
    PacketLoopGone,
    #[error("session closed")]
    SessionClosed,
}

/// How packets from the SFU are wrapped for the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Downlink {
    sfu_addr: SocketAddr,
    /// Channel bound by the client. Data indications are used without one.
    channel: Option<u16>,
}

/// Instruction from the reading side of a connection to its writing side.
enum Control {
    Reply(Vec<u8>),
    Downlink(Downlink),
}

/// Message ready to be written to the client.
enum Outgoing {
    Stun(Vec<u8>),
    ChannelData(ChannelData),
}

impl Outgoing {
    fn wrap(packet: Vec<u8>, downlink: Downlink) -> Result<Self, TurnError> {
        match downlink.channel {
            Some(channel) => Ok(Self::ChannelData(ChannelData::try_new(channel, packet)?)),
            None => turn_allocation::data_indication(downlink.sfu_addr, &packet).map(Self::Stun),
        }
    }

    fn io_slices(&self) -> [IoSlice<'_>; 3] {
        match self {
            Self::Stun(bytes) => [IoSlice::new(bytes), IoSlice::new(&[]), IoSlice::new(&[])],
            Self::ChannelData(message) => message.io_slices(),
        }
    }
}

/// Connection to the worker serving the client.
struct Uplink {
    sfu_addr: SocketAddr,
    ingress_tx: mpsc::Sender<IngressPacket>,
}

/// Reading side of one TURN connection.
struct TurnIngress<'a> {
    service: &'a TurnService,
    allocation: TurnAllocation<'a>,
    relayed_addr: SocketAddr,
    accepted_at: Instant,
    allocated_at: Option<Instant>,
    uplink: Option<Uplink>,
    downlink: Option<Downlink>,
    /// Given to the worker with the first binding request.
    outbox_tx: Option<mpsc::Sender<Vec<u8>>>,
    control_tx: mpsc::Sender<Control>,
}

impl TurnIngress<'_> {
    /// Serves the client until its last reply is queued, which ends the connection.
    async fn run(mut self, reader: ReadHalf<'_>) -> Result<(), TurnFailure> {
        let mut decoder = TurnFrameDecoder::new();
        loop {
            let received_at = Instant::now();
            while let Some(frame) = decoder.next().transpose()? {
                match self.allocation.handle_frame(frame, received_at)? {
                    TurnAction::Relay { sfu_addr, packet } => {
                        self.relay(sfu_addr, packet, received_at).await?;
                    }
                    TurnAction::Reply {
                        bytes,
                        should_close,
                    } => {
                        self.control(Control::Reply(bytes)).await?;
                        if should_close {
                            return Ok(());
                        }
                    }
                    TurnAction::Ignore => {}
                }
                if self.allocated_at.is_none() && self.allocation.expires_at().is_some() {
                    self.allocated_at = Some(received_at);
                }
                self.sync_downlink().await?;
            }
            let (deadline, failure) = self.deadline();
            // A client that never stops sending would otherwise outlive its deadline.
            if Instant::now() >= deadline {
                return Err(failure);
            }
            timeout_at(
                time::Instant::from_std(deadline),
                connection::read_into_decoder(&reader, &mut decoder),
            )
            .await
            .map_err(|_elapsed| failure)??;
        }
    }

    /// Next deadline of the connection, and why it closes once reached.
    fn deadline(&self) -> (Instant, TurnFailure) {
        let RtcTurnDeadlines {
            allocate,
            resolve_ufrag,
            ..
        } = self.service.deadlines;
        let (Some(expires_at), Some(allocated_at)) =
            (self.allocation.expires_at(), self.allocated_at)
        else {
            return (
                self.accepted_at + allocate,
                TurnFailure::AllocateTimeout(allocate),
            );
        };
        let resolve_by = allocated_at + resolve_ufrag;
        if self.uplink.is_none() && resolve_by < expires_at {
            return (resolve_by, TurnFailure::UfragTimeout(resolve_ufrag));
        }
        (expires_at, TurnFailure::AllocationExpired)
    }

    /// Hands a packet to the worker of the client. The first binding request finds it, what
    /// comes before is dropped.
    async fn relay(
        &mut self,
        sfu_addr: SocketAddr,
        packet: Vec<u8>,
        received_at: Instant,
    ) -> Result<(), TurnFailure> {
        if self.uplink.is_none() {
            self.uplink = self.find_uplink(sfu_addr, &packet).await?;
        }
        // Replies are wrapped as coming from one address: the others cannot be served.
        let Some(uplink) = self
            .uplink
            .as_ref()
            .filter(|uplink| uplink.sfu_addr == sfu_addr)
        else {
            return Ok(());
        };
        uplink
            .ingress_tx
            .send(IngressPacket {
                source_addr: self.relayed_addr,
                candidate_addr: sfu_addr,
                received_at,
                protocol: Protocol::Udp,
                packet,
            })
            .await
            .map_err(|_error| TurnFailure::PacketLoopGone)
    }

    async fn find_uplink(
        &mut self,
        sfu_addr: SocketAddr,
        packet: &[u8],
    ) -> Result<Option<Uplink>, TurnFailure> {
        let Some((worker, ufrag)) = connection::worker_for_packet(
            self.relayed_addr,
            packet,
            &self.service.ufrag_worker_map,
            &self.service.workers,
        )?
        else {
            return Ok(None);
        };
        let outbox_tx = self
            .outbox_tx
            .take()
            .ok_or(TurnFailure::WorkerRegistrationFailed)?;
        let ingress_tx = worker
            .register_connection(
                RemoteTransportAddr::new(self.relayed_addr, Protocol::Udp),
                ufrag,
                outbox_tx,
            )
            .await
            .map_err(|_error| TurnFailure::WorkerRegistrationFailed)?;
        debug!(relayed_addr = %self.relayed_addr, "TURN connection resolved to a worker");
        Ok(Some(Uplink {
            sfu_addr,
            ingress_tx,
        }))
    }

    /// Tells the writing side how to wrap packets when it changed.
    async fn sync_downlink(&mut self) -> Result<(), TurnFailure> {
        let downlink = self.uplink.as_ref().map(|uplink| Downlink {
            sfu_addr: uplink.sfu_addr,
            channel: self.allocation.channel_to(uplink.sfu_addr),
        });
        if let Some(changed) = downlink.filter(|_| downlink != self.downlink) {
            self.control(Control::Downlink(changed)).await?;
            self.downlink = downlink;
        }
        Ok(())
    }

    async fn control(&self, control: Control) -> Result<(), TurnFailure> {
        self.control_tx
            .send(control)
            .await
            .map_err(|_error| TurnFailure::SessionClosed)
    }
}

/// Writing side of one TURN connection. Ends once the reading side is done and all its
/// replies are written, or fails when the session closes.
///
/// Packets only arrive after a binding request reached the worker, but may beat the
/// [`Downlink`] that follows it. They wait in the outbox until it is known.
async fn turn_egress_loop(
    mut writer: WriteHalf<'_>,
    mut control_rx: mpsc::Receiver<Control>,
    mut outbox_rx: mpsc::Receiver<Vec<u8>>,
    stalled_write: Duration,
) -> Result<(), TurnFailure> {
    let mut downlink: Option<Downlink> = None;
    let mut packets: Vec<Vec<u8>> = Vec::with_capacity(SESSION_DRAIN_MAX_TRANSMITS);
    let mut outgoing: Vec<Outgoing> = Vec::with_capacity(SESSION_DRAIN_MAX_TRANSMITS);
    loop {
        select! {
            // The reply to a ChannelBind must leave before data uses the channel.
            biased;
            control = control_rx.recv() => match control {
                Some(Control::Reply(bytes)) => outgoing.push(Outgoing::Stun(bytes)),
                Some(Control::Downlink(changed)) => downlink = Some(changed),
                None => return Ok(()),
            },
            added = outbox_rx.recv_many(&mut packets, SESSION_DRAIN_MAX_TRANSMITS),
                if downlink.is_some() =>
            {
                if added == 0 {
                    return Err(TurnFailure::SessionClosed);
                }
                let Some(downlink) = downlink else { continue };
                outgoing.extend(packets.drain(..).filter_map(|packet| {
                    Outgoing::wrap(packet, downlink)
                        .inspect_err(|error| warn!(%error, "dropped TURN packet"))
                        .ok()
                }));
            }
        }
        let mut slices: Vec<_> = outgoing.iter().flat_map(Outgoing::io_slices).collect();
        timeout(
            stalled_write,
            connection::write_slices(&mut writer, &mut slices),
        )
        .await
        .map_err(|_elapsed| TurnFailure::StalledWrite(stalled_write))??;
        outgoing.clear();
    }
}

/// Handles one TURN connection:
///   - Authenticates the client and answers its TURN requests.
///   - Finds the worker of its session from the first relayed STUN binding request.
///   - Relays packets between the client and the packet loop of that worker.
///
/// # Errors
///
/// [`TurnFailure`] when the connection ends for any other reason than the client deleting its
/// allocation or being refused one.
async fn serve_turn_stream(
    mut stream: TcpStream,
    client_addr: SocketAddr,
    service: Arc<TurnService>,
) -> Result<(), TurnFailure> {
    stream
        .set_nodelay(true)
        .map_err(ConnectionError::NoDelayFailed)?;
    let (reader, writer) = stream.split();
    let (outbox_tx, outbox_rx) = mpsc::channel(SESSION_DRAIN_MAX_TRANSMITS);
    let (control_tx, control_rx) = mpsc::channel(CONTROL_QUEUE_CAPACITY);
    let relayed_addr = service.relayed_addrs.next();
    let ingress = TurnIngress {
        service: &service,
        allocation: TurnAllocation::new(
            &service.credential,
            Uuid::new_v4().simple().to_string(),
            relayed_addr,
            client_addr,
            service.sfu_ip,
        ),
        relayed_addr,
        accepted_at: Instant::now(),
        allocated_at: None,
        uplink: None,
        downlink: None,
        outbox_tx: Some(outbox_tx),
        control_tx,
    };
    let mut egress = pin!(turn_egress_loop(
        writer,
        control_rx,
        outbox_rx,
        service.deadlines.stalled_write,
    ));
    select! {
        result = ingress.run(reader) => result?,
        result = &mut egress => return result,
    }
    // The reading side queued its last reply: let the client know before closing.
    egress.await
}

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
    collections::VecDeque,
    io,
    net::{IpAddr, SocketAddr},
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Instant,
};

use o_sfu_rfc::turn_framing::{self, MAX_FRAME_SIZE, TurnFrameDecoder, TurnFramingError};
use str0m::net::Protocol;
use thiserror::Error;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpStream, tcp::WriteHalf},
    select,
    sync::mpsc,
    time::{Duration, sleep_until, timeout},
};
use tracing::warn;
use uuid::Uuid;

use crate::{
    RtcTurnConfig, RtcTurnDeadlines,
    connection::{self, ConnectionError, ConnectionListener, PacketSender, WorkerDirectory},
    state::demux::RemoteTransportAddr,
    turn_allocation::{TurnAllocation, TurnCredential, TurnError},
    worker::session_drain::SESSION_DRAIN_MAX_TRANSMITS,
};

/// Packets written to a client at once. Replies it does not read may take as much room, then
/// the client is not read either.
const WRITE_BATCH: usize = 64;

/// Starts the TURN listener. Dropping it closes every connection.
///
/// `sfu_ip` is the IP of the candidates offered to clients, the only one they can relay to.
pub(crate) fn spawn(
    config: &RtcTurnConfig,
    sfu_ip: IpAddr,
    directory: WorkerDirectory,
) -> io::Result<ConnectionListener> {
    let service = Arc::new(TurnService {
        credential: TurnCredential::new(&config.username, &config.password),
        deadlines: config.deadlines,
        sfu_ip,
        directory,
        connection_count: AtomicU32::new(0),
    });
    ConnectionListener::spawn(
        "rtc-turn-acceptor",
        config.bind_addr,
        config.max_conn,
        move |stream, client_addr| serve_turn_stream(stream, client_addr, Arc::clone(&service)),
    )
}

struct TurnService {
    credential: TurnCredential,
    deadlines: RtcTurnDeadlines,
    sfu_ip: IpAddr,
    directory: WorkerDirectory,
    connection_count: AtomicU32,
}

/// Invents a relayed address. Workers tell clients apart by remote address, so one is only
/// reused after all 4 million others. The documentation prefixes (RFC 5737, RFC 3849) are not
/// routable, so no real client has these addresses.
pub(super) fn relayed_addr(sfu_ip: IpAddr, connection: u32) -> SocketAddr {
    const FIRST_PORT: u16 = 49152;
    const PORTS_PER_HOST: u32 = 16384;
    const HOST_COUNT: u32 = 254;
    let port_offset = u16::try_from(connection % PORTS_PER_HOST).unwrap_or_default();
    let host = u8::try_from(1 + connection / PORTS_PER_HOST % HOST_COUNT).unwrap_or_default();
    // ICE only pairs candidates of the same family.
    let ip = match sfu_ip {
        IpAddr::V4(_) => IpAddr::from([192, 0, 2, host]),
        IpAddr::V6(_) => IpAddr::from([0x2001, 0xdb8, 0, 0, 0, 0, 0, host.into()]),
    };
    SocketAddr::new(ip, FIRST_PORT + port_offset)
}

#[derive(Debug, Error)]
enum TurnFailure {
    #[error(transparent)]
    Connection(#[from] ConnectionError),
    #[error(transparent)]
    Framing(#[from] TurnFramingError),
    #[error(transparent)]
    Turn(#[from] TurnError),
    #[error("client did not reach a session within {0:?}")]
    UfragTimeout(Duration),
    #[error("allocation expired or was deleted")]
    AllocationEnded,
    #[error("client did not read what it was sent within {0:?}")]
    StalledWrite(Duration),
    #[error("session closed")]
    SessionClosed,
}

struct TurnConnection<'a> {
    directory: &'a WorkerDirectory,
    allocation: TurnAllocation<'a>,
    relayed_addr: SocketAddr,
    packet_tx: Option<PacketSender>,
    outbox_tx: Option<mpsc::Sender<Vec<u8>>>,
    /// Shared by replies and packets, so the reply to a `ChannelBind` leaves before data uses
    /// the channel.
    outgoing: VecDeque<u8>,
}

impl TurnConnection<'_> {
    /// Answers the requests received so far and hands the relayed packets to the worker of
    /// the client. The first binding request finds it, what comes before is dropped.
    async fn handle_frames(&mut self, decoder: &mut TurnFrameDecoder) -> Result<(), TurnFailure> {
        let received_at = Instant::now();
        while let Some(frame) = decoder.next().transpose()? {
            let relayed = self
                .allocation
                .handle_frame(frame, received_at, &mut self.outgoing)?;
            let Some((sfu_addr, packet)) = relayed else {
                continue;
            };
            if self.packet_tx.is_none()
                && let Some((worker, ufrag)) = self
                    .directory
                    .worker_for_packet(self.relayed_addr, &packet)?
                && let Some(outbox_tx) = self.outbox_tx.take()
            {
                let client_addr = RemoteTransportAddr::new(self.relayed_addr, Protocol::Udp);
                let packet_tx =
                    PacketSender::open(worker, ufrag, client_addr, sfu_addr, outbox_tx).await?;
                self.packet_tx = Some(packet_tx);
            }
            // Packets of the SFU are wrapped as coming from one address: a client using
            // others cannot be served.
            if let Some(packet_tx) = &self.packet_tx
                && packet_tx.sfu_addr == sfu_addr
            {
                packet_tx.send(packet, received_at).await?;
            }
        }
        Ok(())
    }

    fn wrap(&mut self, packets: &mut Vec<Vec<u8>>) {
        let Some(PacketSender { sfu_addr, .. }) = self.packet_tx else {
            return;
        };
        let channel = self.allocation.channel_to(sfu_addr);
        for packet in packets.drain(..) {
            if let Err(error) =
                turn_framing::encode_packet(&mut self.outgoing, sfu_addr, channel, &packet)
            {
                warn!(%error, "dropped TURN packet");
            }
        }
    }
}

async fn serve_turn_stream(
    mut stream: TcpStream,
    client_addr: SocketAddr,
    service: Arc<TurnService>,
) -> Result<(), TurnFailure> {
    stream
        .set_nodelay(true)
        .map_err(ConnectionError::NoDelayFailed)?;
    let (reader, mut writer) = stream.split();
    let RtcTurnDeadlines {
        resolve_ufrag,
        stalled_write,
    } = service.deadlines;
    let resolve_by = Instant::now() + resolve_ufrag;
    let connection_number = service.connection_count.fetch_add(1, Ordering::Relaxed);
    let relayed_addr = relayed_addr(service.sfu_ip, connection_number);
    let (outbox_tx, mut outbox_rx) = mpsc::channel(SESSION_DRAIN_MAX_TRANSMITS);
    let mut connection = TurnConnection {
        directory: &service.directory,
        allocation: TurnAllocation::new(
            &service.credential,
            Uuid::new_v4().simple().to_string(),
            relayed_addr,
            client_addr,
            service.sfu_ip,
        ),
        relayed_addr,
        packet_tx: None,
        outbox_tx: Some(outbox_tx),
        outgoing: VecDeque::new(),
    };
    let mut decoder = TurnFrameDecoder::new();
    let mut packets = Vec::with_capacity(WRITE_BATCH);
    // Kept across turns: registering a timer for each packet costs a quarter of the read path.
    let mut timer = pin!(sleep_until(resolve_by.into()));
    loop {
        let (deadline, failure) = match (&connection.packet_tx, connection.allocation.expires_at())
        {
            (Some(_), Some(expires_at)) => (expires_at, TurnFailure::AllocationEnded),
            _ => (resolve_by, TurnFailure::UfragTimeout(resolve_ufrag)),
        };
        if timer.deadline() != deadline.into() {
            timer.as_mut().reset(deadline.into());
        }
        select! {
            // The last reply leaves before a deadline closes the connection. The client comes
            // last: it cannot starve the rest by sending without a pause.
            biased;
            written = write(&mut writer, &mut connection.outgoing, stalled_write),
                if !connection.outgoing.is_empty() => written?,
            () = &mut timer => return Err(failure),
            count = outbox_rx.recv_many(&mut packets, WRITE_BATCH),
                if connection.outgoing.is_empty() =>
            {
                if count == 0 {
                    return Err(TurnFailure::SessionClosed);
                }
                connection.wrap(&mut packets);
            }
            read = connection::read_into_decoder(&reader, &mut decoder),
                if connection.outgoing.len() < WRITE_BATCH * MAX_FRAME_SIZE =>
            {
                read?;
                if let Err(failure) = connection.handle_frames(&mut decoder).await {
                    // The client is told why it is refused before the connection closes.
                    write(&mut writer, &mut connection.outgoing, stalled_write).await?;
                    return Err(failure);
                }
            }
        }
    }
}

/// Cancel safe: what is already written is removed from `outgoing`.
async fn write(
    writer: &mut WriteHalf<'_>,
    outgoing: &mut VecDeque<u8>,
    stalled_write: Duration,
) -> Result<(), TurnFailure> {
    timeout(stalled_write, writer.write_all_buf(outgoing))
        .await
        .map_err(|_elapsed| TurnFailure::StalledWrite(stalled_write))?
        .map_err(|error| ConnectionError::WriteFailed(error).into())
}

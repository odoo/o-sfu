//! RTC over TCP: RFC 4571 frames exchanged with clients using the passive TCP candidate.

use std::{io, net::SocketAddr, sync::Arc, time::Instant};

use o_sfu_rfc::tcp_framing::{FrameTooLargeError, TcpFrame, TcpFrameDecoder};
use str0m::net::Protocol;
use thiserror::Error;
use tokio::{
    net::{
        TcpStream,
        tcp::{ReadHalf, WriteHalf},
    },
    select,
    sync::mpsc,
    time::{Duration, timeout},
};
use tracing::{debug, warn};

use crate::{
    RtcTcpConfig, RtcTcpDeadlines, RtcWorker, UfragWorkerMap,
    connection::{self, ConnectionError, ConnectionListener, UnknownUfragError},
    packet_loop::IngressPacket,
    state::demux::RemoteTransportAddr,
    worker::session_drain::SESSION_DRAIN_MAX_TRANSMITS,
};

/// Starts the RTC TCP listener. Dropping it closes every stream.
///
/// # Errors
///
/// Returns the [`io::Error`] that prevented the listener from starting.
pub(crate) fn spawn(
    config: RtcTcpConfig,
    ufrag_worker_map: UfragWorkerMap,
    workers: Arc<[RtcWorker]>,
) -> io::Result<ConnectionListener> {
    ConnectionListener::spawn(
        "rtc-tcp-acceptor",
        config.bind_addr,
        config.max_conn,
        move |stream, peer_addr| {
            serve_tcp_stream(
                stream,
                peer_addr,
                config.announced_addr,
                config.deadlines,
                ufrag_worker_map.clone(),
                Arc::clone(&workers),
            )
        },
    )
}

/// Failure encountered while serving a TCP stream.
#[derive(Debug, Error)]
enum TcpFailure {
    #[error("authentication did not complete within {0:?}")]
    AuthTimeout(Duration),
    #[error(transparent)]
    FrameTooLarge(#[from] FrameTooLargeError),
    #[error("outbox was already closed by the worker")]
    OutboxClosed,
    #[error("packet loop is stopped")]
    PacketLoopGone,
    #[error(transparent)]
    Connection(#[from] ConnectionError),
    #[error(transparent)]
    UnknownUfrag(#[from] UnknownUfragError),
    #[error("no ufrag received within the deadline")]
    UfragTimeout,
    #[error("could not register to the worker")]
    WorkerRegistrationFailed,
    #[error("peer did not send any packet in the last {0:?}")]
    StallPeer(Duration),
}

/// Reads one chunk from `stream` into `decoder`.
///
/// # Errors
///
/// [`TcpFailure`] when the tcp stream closed, the socket couldn't be read or no packets
/// were received within `stall_peer`.
async fn read_into_decoder(
    reader: &ReadHalf<'_>,
    decoder: &mut TcpFrameDecoder,
    stall_peer: Duration,
) -> Result<(), TcpFailure> {
    timeout(stall_peer, connection::read_into_decoder(reader, decoder))
        .await
        .map_err(|_e| TcpFailure::StallPeer(stall_peer))??;
    Ok(())
}

/// Finds the worker handling the peer from the STUN binding request, and returns it along
/// with the ufrag and the frame that carried it.
///
/// # Errors
///
/// Returns [`TcpFailure::UfragTimeout`] when the ufrag could not be retrieved within
/// the `resolve_ufrag` deadline or [`TcpFailure::UnknownUfrag`] when the ufrag is
/// unknown or other variants of [`TcpFailure`] when an error occured while trying to read
/// the stream.
async fn find_worker<'w>(
    peer_addr: SocketAddr,
    reader: &ReadHalf<'_>,
    decoder: &mut TcpFrameDecoder,
    deadlines: RtcTcpDeadlines,
    ufrag_worker_map: &UfragWorkerMap,
    workers: &'w [RtcWorker],
) -> Result<(&'w RtcWorker, String, TcpFrame), TcpFailure> {
    timeout(deadlines.resolve_ufrag, async {
        loop {
            while let Some(frame) = decoder.next().transpose()? {
                if let Some((worker, ufrag)) = connection::worker_for_packet(
                    peer_addr,
                    frame.payload(),
                    ufrag_worker_map,
                    workers,
                )? {
                    return Ok((worker, ufrag, frame));
                }
            }
            read_into_decoder(reader, decoder, deadlines.stall_peer).await?;
        }
    })
    .await
    .map_err(|_elapsed| TcpFailure::UfragTimeout)?
}

/// Pushes a frame received from a TCP stream into its worker's ingress queue.
async fn push_ingress(
    frame: TcpFrame,
    tx: &mpsc::Sender<IngressPacket>,
    source_addr: SocketAddr,
    candidate_addr: SocketAddr,
    received_at: Instant,
) -> Result<(), TcpFailure> {
    let packet = IngressPacket {
        source_addr,
        candidate_addr,
        received_at,
        protocol: Protocol::Tcp,
        packet: frame.into_payload(),
    };
    tx.send(packet)
        .await
        .map_err(|_err| TcpFailure::PacketLoopGone)
}

/// Receiver part of the TCP stream task. Consumes the stream and relays tcp frames to the
/// worker packet loop.
async fn tcp_ingress_loop(
    reader: ReadHalf<'_>,
    peer_addr: SocketAddr,
    announced_addr: SocketAddr,
    deadlines: RtcTcpDeadlines,
    outbox_tx: mpsc::Sender<Vec<u8>>,
    ufrag_worker_map: UfragWorkerMap,
    workers: Arc<[RtcWorker]>,
) -> Result<(), TcpFailure> {
    let mut decoder = TcpFrameDecoder::new();
    let (worker, ufrag, frame) = find_worker(
        peer_addr,
        &reader,
        &mut decoder,
        deadlines,
        &ufrag_worker_map,
        &workers,
    )
    .await?;
    let mut received_at = Instant::now();
    let tx = worker
        .register_connection(
            RemoteTransportAddr::new(peer_addr, Protocol::Tcp),
            ufrag,
            outbox_tx,
        )
        .await
        .map_err(|_err| TcpFailure::WorkerRegistrationFailed)?;
    debug!(%peer_addr, "TCP stream resolved to a worker");
    push_ingress(frame, &tx, peer_addr, announced_addr, received_at).await?;
    loop {
        while let Some(frame) = decoder.next().transpose()? {
            if frame.is_null() {
                continue;
            }
            push_ingress(frame, &tx, peer_addr, announced_addr, received_at).await?;
        }
        read_into_decoder(&reader, &mut decoder, deadlines.stall_peer).await?;
        received_at = Instant::now();
    }
}

/// Drains the outbox, frames its packets and writes each batch to the TCP stream until the outbox closes or a
/// write fails.
async fn tcp_egress_loop(
    mut writer: WriteHalf<'_>,
    mut outbox_rx: mpsc::Receiver<Vec<u8>>,
    auth: Duration,
) -> Result<(), TcpFailure> {
    let mut packets: Vec<Vec<u8>> = Vec::with_capacity(SESSION_DRAIN_MAX_TRANSMITS);
    let mut frames: Vec<TcpFrame> = Vec::with_capacity(SESSION_DRAIN_MAX_TRANSMITS);
    let mut auth_wait = Some(auth);
    loop {
        let receive = outbox_rx.recv_many(&mut packets, SESSION_DRAIN_MAX_TRANSMITS);
        let added = match auth_wait.take() {
            Some(limit) => timeout(limit, receive)
                .await
                .map_err(|_e| TcpFailure::AuthTimeout(limit))?,
            None => receive.await,
        };
        if added == 0 {
            return Err(TcpFailure::OutboxClosed);
        }
        frames.extend(packets.drain(..).filter_map(|packet| {
            TcpFrame::try_new(packet)
                .inspect_err(|error| warn!(%error, "dropped TCP packet"))
                .ok()
        }));
        let mut slices: Vec<_> = frames.iter().flat_map(TcpFrame::io_slices).collect();
        connection::write_slices(&mut writer, &mut slices).await?;
        frames.clear();
    }
}

/// Handle one incoming stream over TCP:
///   - Wait for the STUN binding request, read the given ufrag to register to the
///     appropriate worker.
///   - Relays packets to the worker's packet loop.
///   - Sends back packets pushed into the outbox queue.
///
/// # Errors
///
/// [`TcpFailure`] when an error occurred at any of those steps: connection closed or reset,
/// unreadable socket, ufrag not provided, unknown ufrag...
async fn serve_tcp_stream(
    mut stream: TcpStream,
    peer_addr: SocketAddr,
    announced_addr: SocketAddr,
    deadlines: RtcTcpDeadlines,
    ufrag_worker_map: UfragWorkerMap,
    workers: Arc<[RtcWorker]>,
) -> Result<(), TcpFailure> {
    stream
        .set_nodelay(true)
        .map_err(ConnectionError::NoDelayFailed)?;
    let (reader, writer) = stream.split();
    let (outbox_tx, outbox_rx) = mpsc::channel(SESSION_DRAIN_MAX_TRANSMITS);
    let ingress_future = tcp_ingress_loop(
        reader,
        peer_addr,
        announced_addr,
        deadlines,
        outbox_tx,
        ufrag_worker_map,
        workers,
    );
    let egress_future = tcp_egress_loop(writer, outbox_rx, deadlines.auth);
    select! {
        result = ingress_future => result,
        result = egress_future => result,
    }
}

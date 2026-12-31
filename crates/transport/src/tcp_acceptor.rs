//! RTC over TCP: RFC 4571 frames exchanged with clients using the passive TCP candidate.

use std::{io, net::SocketAddr, time::Instant};

use o_sfu_rfc::tcp_framing::{FrameTooLargeError, TcpFrame, TcpFrameDecoder};
use str0m::net::Protocol;
use thiserror::Error;
use tokio::{
    io::AsyncWriteExt,
    net::{
        TcpStream,
        tcp::{ReadHalf, WriteHalf},
    },
    select,
    sync::mpsc,
    time::{Duration, timeout},
};
use tracing::warn;

use crate::{
    RtcTcpConfig, RtcTcpDeadlines, RtcWorker,
    connection::{self, ConnectionError, ConnectionListener, PacketSender, WorkerDirectory},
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
    directory: WorkerDirectory,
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
                directory.clone(),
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
    #[error(transparent)]
    Connection(#[from] ConnectionError),
    #[error("no ufrag received within the deadline")]
    UfragTimeout,
    #[error("peer did not send any packet in the last {0:?}")]
    StallPeer(Duration),
}

/// Reads one chunk from `stream` into `decoder`.
///
/// # Errors
///
/// [`TcpFailure`] when the tcp stream closed, the socket couldn't be read or no packets
/// were received within `stall_peer`.
async fn read_before_stall(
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
/// the `resolve_ufrag` deadline or [`ConnectionError::UnknownUfrag`] when the ufrag is
/// unknown or other variants of [`TcpFailure`] when an error occured while trying to read
/// the stream.
async fn find_worker<'w>(
    peer_addr: SocketAddr,
    reader: &ReadHalf<'_>,
    decoder: &mut TcpFrameDecoder,
    deadlines: RtcTcpDeadlines,
    directory: &'w WorkerDirectory,
) -> Result<(&'w RtcWorker, String, TcpFrame), TcpFailure> {
    timeout(deadlines.resolve_ufrag, async {
        loop {
            while let Some(frame) = decoder.next().transpose()? {
                if let Some((worker, ufrag)) =
                    directory.worker_for_packet(peer_addr, frame.payload())?
                {
                    return Ok((worker, ufrag, frame));
                }
            }
            read_before_stall(reader, decoder, deadlines.stall_peer).await?;
        }
    })
    .await
    .map_err(|_elapsed| TcpFailure::UfragTimeout)?
}

/// Writes frames, pushed to the task outbox queue, to the TCP stream. The batch is sent
/// in one go, retrying partial send until every byte is sent.
async fn write_egress(writer: &mut WriteHalf<'_>, frames: &[TcpFrame]) -> Result<(), TcpFailure> {
    let mut to_send: Vec<io::IoSlice<'_>> = frames.iter().flat_map(|f| f.io_slices()).collect();
    let mut remaining = &mut to_send[..];
    while !remaining.is_empty() {
        let written = writer
            .write_vectored(remaining)
            .await
            .map_err(ConnectionError::WriteFailed)?;
        if written == 0 {
            return Err(ConnectionError::WriteFailed(io::ErrorKind::WriteZero.into()).into());
        }
        io::IoSlice::advance_slices(&mut remaining, written);
    }
    Ok(())
}

/// Receiver part of the TCP stream task. Consumes the stream and relays tcp frames to the
/// worker packet loop.
async fn tcp_ingress_loop(
    reader: ReadHalf<'_>,
    peer_addr: SocketAddr,
    announced_addr: SocketAddr,
    deadlines: RtcTcpDeadlines,
    outbox_tx: mpsc::Sender<Vec<u8>>,
    directory: WorkerDirectory,
) -> Result<(), TcpFailure> {
    let mut decoder = TcpFrameDecoder::new();
    let (worker, ufrag, frame) =
        find_worker(peer_addr, &reader, &mut decoder, deadlines, &directory).await?;
    let mut received_at = Instant::now();
    let client_addr = RemoteTransportAddr::new(peer_addr, Protocol::Tcp);
    let packet_tx =
        PacketSender::open(worker, ufrag, client_addr, announced_addr, outbox_tx).await?;
    packet_tx.send(frame.into_payload(), received_at).await?;
    loop {
        while let Some(frame) = decoder.next().transpose()? {
            if frame.is_null() {
                continue;
            }
            packet_tx.send(frame.into_payload(), received_at).await?;
        }
        read_before_stall(&reader, &mut decoder, deadlines.stall_peer).await?;
        received_at = Instant::now();
    }
}

/// Drains the outbox, frames its packets and writes each batch to the TCP stream until the
/// outbox closes or a write fails.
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
        write_egress(&mut writer, &frames).await?;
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
    directory: WorkerDirectory,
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
        directory,
    );
    let egress_future = tcp_egress_loop(writer, outbox_rx, deadlines.auth);
    select! {
        result = ingress_future => result,
        result = egress_future => result,
    }
}

//! Building blocks shared by the connections that own their socket: accepting them, reading
//! frames and reaching the worker of their client.

use std::{
    fmt::Display,
    io::{
        self,
        ErrorKind::{self, WouldBlock},
    },
    net::{SocketAddr, TcpListener as StdTcpListener},
    sync::Arc,
    thread,
    time::Instant,
};

use o_sfu_rfc::stream_decoder::{FrameCodec, StreamDecoder};
use thiserror::Error;
use tokio::{
    net::{TcpListener, TcpStream, tcp::ReadHalf},
    runtime::Builder as TokioRuntimeBuilder,
    select,
    sync::{Semaphore, mpsc},
    time::{Duration, sleep},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::{
    RtcWorker, UfragWorkerMap,
    packet_loop::{
        IngressPacket,
        ingress_routing::{PacketIndexProbe, packet_index_probe},
    },
    state::demux::RemoteTransportAddr,
};

const ACCEPT_BACKOFF_MAX: Duration = Duration::from_millis(100);

/// Accepts connections on its own thread until dropped, which also ends every connection.
#[derive(Debug)]
pub(crate) struct ConnectionListener {
    shutdown: CancellationToken,
}

impl Drop for ConnectionListener {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl ConnectionListener {
    /// Binds `bind_addr` and runs `serve` for each accepted connection, at most `max_conn` at
    /// once. Excess connections are closed on accept.
    pub fn spawn<Serve, Served, Failure>(
        listener_name: &'static str,
        bind_addr: SocketAddr,
        max_conn: usize,
        serve: Serve,
    ) -> io::Result<Self>
    where
        Serve: Fn(TcpStream, SocketAddr) -> Served + Send + 'static,
        Served: Future<Output = Result<(), Failure>> + Send + 'static,
        Failure: Display + Send,
    {
        let listener = StdTcpListener::bind(bind_addr)?;
        listener.set_nonblocking(true)?;
        let runtime = TokioRuntimeBuilder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()?;
        let tokio_listener = {
            let _guard = runtime.enter();
            TcpListener::from_std(listener)?
        };
        let shutdown = CancellationToken::new();
        let shutdown_clone = shutdown.clone();
        thread::Builder::new()
            .name(listener_name.into())
            .spawn(move || {
                runtime.block_on(accept_loop(
                    listener_name,
                    tokio_listener,
                    max_conn,
                    shutdown_clone,
                    serve,
                ));
            })?;
        Ok(Self { shutdown })
    }
}

async fn accept_loop<Serve, Served, Failure>(
    listener_name: &'static str,
    listener: TcpListener,
    max_conn: usize,
    shutdown: CancellationToken,
    serve: Serve,
) where
    Serve: Fn(TcpStream, SocketAddr) -> Served,
    Served: Future<Output = Result<(), Failure>> + Send + 'static,
    Failure: Display + Send,
{
    let semaphore = Arc::new(Semaphore::new(max_conn));
    let mut failure_backoff = Duration::from_millis(1);
    loop {
        select! {
            () = shutdown.cancelled() => {
                break;
            }
            accepted = listener.accept() =>  {
                match accepted {
                    Ok((stream, peer)) => {
                        failure_backoff = Duration::from_millis(1);
                        let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                            debug!(listener_name, "connection rejected: not enough room left");
                            continue;
                        };
                        let task_shutdown = shutdown.clone();
                        let served = serve(stream, peer);
                        tokio::spawn(async move {
                            let _permit = permit;
                            select! {
                                () = task_shutdown.cancelled() => {}
                                result = served => {
                                    if let Err(error) = result {
                                        debug!(listener_name, %peer, %error, "connection closed");
                                    }
                                }
                            }
                        });
                    }
                    Err(error) => {
                        // Single client failures, shouldn't put the accept loop to sleep.
                        if matches!(
                            error.kind(),
                            ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
                        ) {
                            continue;
                        }
                        warn!(listener_name, ?error, "failed to accept connection");
                        sleep(failure_backoff).await;
                        failure_backoff = (failure_backoff * 2).min(ACCEPT_BACKOFF_MAX);
                    }
                }
            }
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum ConnectionError {
    #[error("peer closed the stream")]
    PeerClosed,
    #[error("peer reset or aborted the connection: {0}")]
    PeerReset(io::Error),
    #[error("waiting for stream readiness failed: {0}")]
    ReadinessFailed(io::Error),
    #[error("read failed: {0}")]
    ReadFailed(io::Error),
    #[error("write failed: {0}")]
    WriteFailed(io::Error),
    #[error("setting TCP_NODELAY failed: {0}")]
    NoDelayFailed(io::Error),
    #[error("no worker registered for ufrag {0:?}")]
    UnknownUfrag(String),
    #[error("could not register to the worker")]
    WorkerRegistrationFailed,
    #[error("packet loop is stopped")]
    PacketLoopGone,
}

/// Waits for the stream to be readable, then reads one chunk into `decoder`.
pub(crate) async fn read_into_decoder<C: FrameCodec>(
    reader: &ReadHalf<'_>,
    decoder: &mut StreamDecoder<C>,
) -> Result<(), ConnectionError> {
    reader
        .readable()
        .await
        .map_err(ConnectionError::ReadinessFailed)?;
    match decoder.feed_with(|b| reader.try_read(b)) {
        Ok(0) => Err(ConnectionError::PeerClosed),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == WouldBlock => Ok(()),
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ) =>
        {
            Err(ConnectionError::PeerReset(error))
        }
        Err(error) => Err(ConnectionError::ReadFailed(error)),
    }
}

#[derive(Clone)]
pub(crate) struct WorkerDirectory {
    pub ufrag_worker_map: UfragWorkerMap,
    pub workers: Arc<[RtcWorker]>,
}

impl WorkerDirectory {
    /// Returns the worker of a client and the ufrag of its session, both found from its STUN
    /// binding request. Returns `None` for any other packet.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectionError::UnknownUfrag`] when no session of any worker uses the ufrag.
    pub fn worker_for_packet(
        &self,
        source_addr: SocketAddr,
        packet: &[u8],
    ) -> Result<Option<(&RtcWorker, String)>, ConnectionError> {
        let Some(PacketIndexProbe::LocalIceUfrag(ufrag)) = packet_index_probe(source_addr, packet)
        else {
            return Ok(None);
        };
        let worker = self
            .ufrag_worker_map
            .get(ufrag)
            .and_then(|worker_id| self.workers.get(worker_id.as_usize()))
            .ok_or_else(|| ConnectionError::UnknownUfrag(ufrag.to_owned()))?;
        Ok(Some((worker, ufrag.to_owned())))
    }
}

/// Sends the packets of a connection to the packet loop of the worker serving its client.
pub(crate) struct PacketSender {
    client_addr: RemoteTransportAddr,
    pub sfu_addr: SocketAddr,
    packet_tx: mpsc::Sender<IngressPacket>,
}

impl PacketSender {
    pub async fn open(
        worker: &RtcWorker,
        ufrag: String,
        client_addr: RemoteTransportAddr,
        sfu_addr: SocketAddr,
        outbox_tx: mpsc::Sender<Vec<u8>>,
    ) -> Result<Self, ConnectionError> {
        let packet_tx = worker
            .register_connection(client_addr, ufrag, outbox_tx)
            .await
            .map_err(|_error| ConnectionError::WorkerRegistrationFailed)?;
        debug!(?client_addr, "connection resolved to a worker");
        Ok(Self {
            client_addr,
            sfu_addr,
            packet_tx,
        })
    }

    /// Waits for room in the queue of the packet loop.
    pub async fn send(&self, packet: Vec<u8>, received_at: Instant) -> Result<(), ConnectionError> {
        self.packet_tx
            .send(IngressPacket {
                source_addr: self.client_addr.addr,
                candidate_addr: self.sfu_addr,
                received_at,
                protocol: self.client_addr.protocol,
                packet,
            })
            .await
            .map_err(|_error| ConnectionError::PacketLoopGone)
    }
}

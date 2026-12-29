//! Building blocks shared by the connections that own their socket: accepting them, reading
//! frames, writing batches and finding the worker of their client.
//!
//! What a connection speaks belongs to its own module, such as [`tcp_acceptor`](crate::tcp_acceptor).

use std::{
    fmt::Display,
    io::{
        self,
        ErrorKind::{self, WouldBlock},
    },
    net::{SocketAddr, TcpListener as StdTcpListener},
    sync::Arc,
    thread,
};

use o_sfu_rfc::stream_decoder::{FrameCodec, StreamDecoder};
use thiserror::Error;
use tokio::{
    io::AsyncWriteExt,
    net::{
        TcpListener, TcpStream,
        tcp::{ReadHalf, WriteHalf},
    },
    runtime::Builder as TokioRuntimeBuilder,
    select,
    sync::Semaphore,
    time::{Duration, sleep},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::{
    RtcWorker, UfragWorkerMap,
    packet_loop::ingress_routing::{PacketIndexProbe, packet_index_probe},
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
    ///
    /// # Errors
    ///
    /// Returns the [`io::Error`] that prevented the listener or its thread from starting.
    pub fn spawn<Serve, Served, Failure>(
        thread_name: &'static str,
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
            .name(thread_name.into())
            .spawn(move || {
                runtime.block_on(accept_loop(
                    thread_name,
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

/// Socket failure that ends a connection.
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
}

/// Waits for the stream to be readable, then reads one chunk into `decoder`.
///
/// # Errors
///
/// [`ConnectionError`] when the stream closed or the socket couldn't be read.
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

/// Writes `slices` in one go, retrying partial sends until every byte is sent.
///
/// # Errors
///
/// [`ConnectionError::WriteFailed`] when the socket couldn't be written.
pub(crate) async fn write_slices(
    writer: &mut WriteHalf<'_>,
    slices: &mut [io::IoSlice<'_>],
) -> Result<(), ConnectionError> {
    let mut remaining = slices;
    // Leading empty slices would make a complete write look like a closed stream.
    io::IoSlice::advance_slices(&mut remaining, 0);
    while !remaining.is_empty() {
        let written = writer
            .write_vectored(remaining)
            .await
            .map_err(ConnectionError::WriteFailed)?;
        if written == 0 {
            return Err(ConnectionError::WriteFailed(io::Error::from(
                ErrorKind::WriteZero,
            )));
        }
        io::IoSlice::advance_slices(&mut remaining, written);
    }
    Ok(())
}

/// No session of any worker uses this ufrag.
#[derive(Debug, Error)]
#[error("no worker registered for ufrag {0:?}")]
pub(crate) struct UnknownUfragError(String);

/// Finds the worker of a client from the ufrag of its STUN binding request. Returns `None`
/// for any other packet.
///
/// # Errors
///
/// Returns [`UnknownUfragError`] when no worker serves the ufrag.
pub(crate) fn worker_for_packet<'w>(
    source_addr: SocketAddr,
    packet: &[u8],
    ufrag_worker_map: &UfragWorkerMap,
    workers: &'w [RtcWorker],
) -> Result<Option<(&'w RtcWorker, String)>, UnknownUfragError> {
    let Some(PacketIndexProbe::LocalIceUfrag(ufrag)) = packet_index_probe(source_addr, packet)
    else {
        return Ok(None);
    };
    let worker = ufrag_worker_map
        .get(ufrag)
        .and_then(|worker_id| workers.get(worker_id.as_usize()))
        .ok_or_else(|| UnknownUfragError(ufrag.to_owned()))?;
    Ok(Some((worker, ufrag.to_owned())))
}

//! One bounded physical transport admission across the two distinct Meta listeners.
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
};
use tokio_stream::{Stream, StreamExt};
use tonic::transport::server::{Connected, TcpConnectInfo};
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
pub const CONNECTION_OVERHEAD: usize = 64 * 1024;
/// Aggregate the exact predecode maximum including outbound payload. Each
/// distinct handler admission is separate from this socket/stream bound.
pub fn payload_charge(
    connections: usize,
    streams_per_connection: usize,
    max_frame: usize,
) -> io::Result<usize> {
    if connections == 0
        || connections > Semaphore::MAX_PERMITS
        || streams_per_connection == 0
        || streams_per_connection > u32::MAX as usize
        || max_frame == 0
    {
        return Err(invalid("invalid Meta stream capacity"));
    }
    connections
        .checked_mul(streams_per_connection)
        .and_then(|n| n.checked_mul(max_frame.checked_mul(2)?))
        .and_then(|n| n.checked_add(connections.checked_mul(CONNECTION_OVERHEAD)?))
        .ok_or_else(|| invalid("Meta predecode capacity overflow"))
}
/// One allocation per listener. These are socket counters, including TLS
/// handshakes, not authenticated requests or successful business operations.
#[derive(Default)]
pub struct ListenerMetrics {
    limit: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
    accepted: AtomicU64,
    errors: AtomicU64,
    received: AtomicU64,
    sent: AtomicU64,
    waits: AtomicU64,
    wait_micros: AtomicU64,
}

impl ListenerMetrics {
    /// Independent local counters. No observer can acquire a transport
    /// permit or hold a lock needed for network progress.
    pub fn counters(&self) -> impl Iterator<Item = (&'static str, u64)> {
        [
            ("connection_limit", self.limit.load(Relaxed) as u64),
            ("active", self.active.load(Relaxed) as u64),
            ("peak", self.peak.load(Relaxed) as u64),
            ("accepted_total", self.accepted.load(Relaxed)),
            ("accept_errors_total", self.errors.load(Relaxed)),
            ("received_bytes_total", self.received.load(Relaxed)),
            ("sent_bytes_total", self.sent.load(Relaxed)),
            ("capacity_waits_total", self.waits.load(Relaxed)),
            ("capacity_wait_us_total", self.wait_micros.load(Relaxed)),
        ]
        .into_iter()
    }
}

/// One permit accompanies one actual physical socket through TLS and HTTP/2,
/// including a socket queued for the server. Closing it releases the permit.
pub struct BoundedMetaConnection {
    socket: TcpStream,
    metrics: Arc<ListenerMetrics>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for BoundedMetaConnection {
    fn drop(&mut self) {
        self.metrics.active.fetch_sub(1, Relaxed);
    }
}
impl Connected for BoundedMetaConnection {
    type ConnectInfo = TcpConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        self.socket.connect_info()
    }
}
impl AsyncRead for BoundedMetaConnection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.socket).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = result {
            self.metrics
                .received
                .fetch_add((buf.filled().len() - before) as u64, Relaxed);
        }
        result
    }
}
impl AsyncWrite for BoundedMetaConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.socket).poll_write(cx, buf);
        if let Poll::Ready(Ok(bytes)) = result {
            self.metrics.sent.fetch_add(bytes as u64, Relaxed);
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}
/// Tonic polls acceptance directly. Dropping the stream on shutdown closes
/// its socket and pending acquisition without leaving a detached accept task.
pub fn bounded_incoming(
    listener: TcpListener,
    max_connections: usize,
    metrics: Arc<ListenerMetrics>,
    on_failure: impl FnOnce() + Send + 'static,
) -> io::Result<impl Stream<Item = io::Result<BoundedMetaConnection>>> {
    if max_connections == 0 || max_connections > Semaphore::MAX_PERMITS {
        return Err(invalid("invalid Meta connection limit"));
    }
    metrics.limit.store(max_connections, Relaxed);
    let permits = Arc::new(Semaphore::new(max_connections));
    let listener = Arc::new(listener);
    let attempts = tokio_stream::iter(std::iter::repeat(())).then(move |()| {
        let permits = permits.clone();
        let listener = listener.clone();
        let metrics = metrics.clone();
        async move {
            let waiting = (permits.available_permits() == 0).then(|| {
                metrics.waits.fetch_add(1, Relaxed);
                std::time::Instant::now()
            });
            let permit = permits.acquire_owned().await.map_err(io::Error::other)?;
            if let Some(start) = waiting {
                metrics
                    .wait_micros
                    .fetch_add(start.elapsed().as_micros() as u64, Relaxed);
            }
            let (socket, _) = listener.accept().await.inspect_err(|_| {
                metrics.errors.fetch_add(1, Relaxed);
            })?;
            metrics.accepted.fetch_add(1, Relaxed);
            let active = metrics.active.fetch_add(1, Relaxed) + 1;
            metrics.peak.fetch_max(active, Relaxed);
            Ok(BoundedMetaConnection {
                socket,
                metrics,
                _permit: permit,
            })
        }
    });
    Ok(until_listener_failure(attempts, on_failure))
}

/// Mirror tonic's transient accept errors. A terminal error must wake the host
/// *before* stream EOF: tonic can wait for open HTTP/2 calls before returning.
fn until_listener_failure<T>(
    incoming: impl Stream<Item = io::Result<T>>,
    on_failure: impl FnOnce(),
) -> impl Stream<Item = io::Result<T>> {
    let mut notify = Some(on_failure);
    incoming.map_while(move |result| {
        if let Err(error) = &result {
            if !matches!(
                error.kind(),
                io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::Interrupted
                    | io::ErrorKind::WouldBlock
                    | io::ErrorKind::TimedOut
            ) {
                if let Some(failed) = notify.take() {
                    failed();
                }
                return None;
            }
        }
        Some(result)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_stream::StreamExt;
    #[tokio::test]
    async fn actual_socket_capacity_before_tls_decode() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let metrics = Arc::new(ListenerMetrics::default());
        let mut incoming = Box::pin(
            bounded_incoming(listener, 1, metrics.clone(), || {
                panic!("ordinary shutdown marked failed")
            })
            .unwrap(),
        );
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut first_client = TcpStream::connect(address).await.unwrap();
        let mut first = incoming.next().await.unwrap().unwrap();
        first_client.write_all(b"receive").await.unwrap();
        let mut buf = [0; 7];
        first.read_exact(&mut buf).await.unwrap();
        first.write_all(b"send").await.unwrap();
        first_client.read_exact(&mut buf[..4]).await.unwrap();
        let live: std::collections::BTreeMap<_, _> = metrics.counters().collect();
        assert_eq!(
            (
                live["connection_limit"],
                live["active"],
                live["peak"],
                live["accepted_total"]
            ),
            (1, 1, 1, 1)
        );
        assert_eq!(
            (
                live["received_bytes_total"],
                live["sent_bytes_total"],
                live["accept_errors_total"]
            ),
            (7, 4, 0)
        );
        let second_client = TcpStream::connect(address).await.unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), incoming.next())
                .await
                .is_err()
        );
        drop(first);
        let second = tokio::time::timeout(std::time::Duration::from_secs(2), incoming.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(second);
        drop(first_client);
        drop(second_client);
        drop(incoming);
        let stopped: std::collections::BTreeMap<_, _> = metrics.counters().collect();
        assert_eq!(
            (
                stopped["active"],
                stopped["peak"],
                stopped["accepted_total"],
                stopped["capacity_waits_total"]
            ),
            (0, 1, 2, 1)
        );
        assert!(stopped["capacity_wait_us_total"] > 0);
        let _reopened = TcpListener::bind(address)
            .await
            .expect("accept owner retained the listener after drop");
    }

    #[tokio::test]
    async fn fatal_accept_notifies_before_eof_and_transient_errors_leave_capacity_live() {
        let (failure, mut notified) = tokio::sync::oneshot::channel();
        let incoming = tokio_stream::iter([
            Err(io::Error::from(io::ErrorKind::ConnectionAborted)),
            Ok(42),
            Err(io::Error::from(io::ErrorKind::OutOfMemory)),
            Ok(43),
        ]);
        let mut events = until_listener_failure(incoming, move || failure.send(()).unwrap());
        assert_eq!(
            events.next().await.unwrap().unwrap_err().kind(),
            io::ErrorKind::ConnectionAborted
        );
        assert_eq!(events.next().await.unwrap().unwrap(), 42);
        assert_eq!(
            notified.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        );
        assert!(events.next().await.is_none());
        notified
            .try_recv()
            .expect("failure notification must precede connection drain");
        assert!(events.next().await.is_none());
    }
}

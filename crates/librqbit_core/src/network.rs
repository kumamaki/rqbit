use std::{
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Outbound IP predicate (`true` = allowed, `false` = blocked) enforced on
/// direct OS TCP/UDP/DNS dials when configured on `SessionOptions`.
pub type OutboundIpFilter = Arc<dyn Fn(IpAddr) -> bool + Send + Sync>;

/// Combined async read/write stream usable behind a trait object.
pub trait AsyncReadWrite: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> AsyncReadWrite for T {}

pub type BoxAsyncStream = Box<dyn AsyncReadWrite>;

/// Error returned by [`UdpSocket`] operations.
///
/// Distinguishes a permanently closed socket from a single-datagram failure so
/// background reader loops terminate cleanly instead of hot-looping.
///
/// # Contract
///
/// Readers (`UdpTrackerClient` and DHT) retry [`UdpError::Datagram`] immediately
/// without backoff. Implementors must return [`UdpError::Datagram`] only for a
/// failure scoped to one datagram on a socket that remains usable; any socket
/// that has been closed or cannot recover must return [`UdpError::Closed`].
#[derive(Debug, thiserror::Error)]
pub enum UdpError {
    /// The socket has been permanently closed or cannot recover; callers stop
    /// reading from it immediately.
    #[error("UDP socket closed")]
    Closed,
    /// A failure on a single datagram while the socket itself remains usable;
    /// readers retry immediately without backoff.
    #[error(transparent)]
    Datagram(#[from] io::Error),
}

/// Custom UDP socket abstraction usable as `Arc<dyn UdpSocket>`.
///
/// Implementations must return [`UdpError::Closed`] once the socket cannot
/// recover (for example after shutdown or drop), and reserve
/// [`UdpError::Datagram`] for single-datagram errors, since readers retry
/// `Datagram` immediately.
pub trait UdpSocket: Send + Sync + 'static {
    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> BoxFuture<'a, Result<usize, UdpError>>;

    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<(usize, SocketAddr), UdpError>>;

    fn local_addr(&self) -> io::Result<SocketAddr>;
}

/// Custom network stack usable as `Arc<dyn Network>`.
///
/// When supplied to a session, peer TCP dials, UDP trackers, DHT sockets, and
/// hostname lookups route exclusively through this trait.
pub trait Network: std::fmt::Debug + Send + Sync + 'static {
    fn connect_tcp(&self, addr: SocketAddr) -> BoxFuture<'_, io::Result<BoxAsyncStream>>;

    fn bind_udp(&self) -> BoxFuture<'_, io::Result<Arc<dyn UdpSocket>>>;

    fn resolve<'a>(
        &'a self,
        host: &'a str,
        port: u16,
    ) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>>;

    /// Reports whether this network can route IPv6 traffic.
    ///
    /// Intentionally has no default implementation so implementors declare IPv6
    /// capability explicitly.
    fn supports_ipv6(&self) -> bool;
}

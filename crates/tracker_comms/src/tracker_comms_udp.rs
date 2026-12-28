use std::{
    collections::{HashMap, hash_map::Entry},
    ffi::CStr,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use librqbit_core::{
    hash_id::Id20,
    network::{Network, UdpError, UdpSocket as CustomUdpSocket},
    spawn_utils::spawn_with_cancel,
};
use librqbit_dualstack_sockets::{BindDevice, UdpSocket};
use parking_lot::RwLock;
use rand::RngExt;
use tokio_util::sync::CancellationToken;
use tracing::{debug, debug_span, trace, warn};

use crate::tracker_comms_http::MAX_PEERS_PER_RESPONSE;

const ACTION_CONNECT: u32 = 0;
const ACTION_ANNOUNCE: u32 = 1;
const ACTION_ERROR: u32 = 3;

pub const EVENT_NONE: u32 = 0;
pub const EVENT_COMPLETED: u32 = 1;
pub const EVENT_STARTED: u32 = 2;
pub const EVENT_STOPPED: u32 = 3;

pub type ConnectionId = u64;
const CONNECTION_ID_MAGIC: ConnectionId = 0x41727101980;

pub type TransactionId = u32;

const DEFAULT_UDP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub fn new_transaction_id() -> TransactionId {
    rand::rng().random()
}

/// Typed failure returned by [`UdpTrackerClient::announce`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UdpTrackerError {
    #[error("UDP tracker timed out")]
    TimedOut,
    #[error("UDP tracker unreachable ({0:?})")]
    Unreachable(io::ErrorKind),
    #[error("UDP tracker refused request")]
    Refused(String),
    #[error("bad response from UDP tracker")]
    BadResponse,
}

#[derive(Debug, Clone, Copy)]
pub struct AnnounceFields {
    pub info_hash: Id20,
    pub peer_id: Id20,
    pub downloaded: u64,
    pub left: u64,
    pub uploaded: u64,
    pub event: u32,
    pub key: u32,
    pub port: u16,
}

#[derive(Debug)]
pub enum Request {
    Connect,
    Announce(ConnectionId, AnnounceFields),
}

impl Request {
    pub fn serialize(
        &self,
        transaction_id: TransactionId,
        buf: &mut [u8],
    ) -> anyhow::Result<usize> {
        struct W<'a> {
            buf: &'a mut [u8],
            offset: usize,
        }
        impl W<'_> {
            fn extend_from_slice(&mut self, s: &[u8]) -> anyhow::Result<()> {
                if self.buf.len() < self.offset + s.len() {
                    bail!("not enough space in buffer")
                }
                self.buf[self.offset..self.offset + s.len()].copy_from_slice(s);
                self.offset += s.len();
                Ok(())
            }
        }

        let mut w = W { buf, offset: 0 };

        match self {
            Request::Connect => {
                w.extend_from_slice(&CONNECTION_ID_MAGIC.to_be_bytes())?;
                w.extend_from_slice(&ACTION_CONNECT.to_be_bytes())?;
                w.extend_from_slice(&transaction_id.to_be_bytes())?;
            }
            Request::Announce(connection_id, fields) => {
                w.extend_from_slice(&connection_id.to_be_bytes())?;
                w.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes())?;
                w.extend_from_slice(&transaction_id.to_be_bytes())?;
                w.extend_from_slice(&fields.info_hash.0)?;
                w.extend_from_slice(&fields.peer_id.0)?;
                w.extend_from_slice(&fields.downloaded.to_be_bytes())?;
                w.extend_from_slice(&fields.left.to_be_bytes())?;
                w.extend_from_slice(&fields.uploaded.to_be_bytes())?;
                w.extend_from_slice(&fields.event.to_be_bytes())?;
                w.extend_from_slice(&0u32.to_be_bytes())?; // ip address 0
                w.extend_from_slice(&fields.key.to_be_bytes())?;
                w.extend_from_slice(&(-1i32).to_be_bytes())?; // num want -1
                w.extend_from_slice(&fields.port.to_be_bytes())?;
            }
        }
        Ok(w.offset)
    }
}

#[derive(Debug)]
pub struct AnnounceResponse {
    pub interval: u32,
    pub leechers: u32,
    pub seeders: u32,
    pub addrs: Vec<SocketAddr>,
}

pub enum Response {
    Connect(ConnectionId),
    Announce(AnnounceResponse),
    Error(String),
    Unknown,
}

impl std::fmt::Debug for Response {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect(id) => f.debug_tuple("Connect").field(id).finish(),
            Self::Announce(resp) => f.debug_tuple("Announce").field(resp).finish(),
            // Raw UDP ACTION_ERROR text can echo a tracker passkey before URL-based redaction.
            Self::Error(msg) => write!(f, "Error(<{} bytes>)", msg.len()),
            Self::Unknown => f.write_str("Unknown"),
        }
    }
}

fn split_slice(s: &[u8], first_len: usize) -> Option<(&[u8], &[u8])> {
    if s.len() < first_len {
        return None;
    }
    Some(s.split_at(first_len))
}

fn s_to_arr<const T: usize>(buf: &[u8]) -> [u8; T] {
    let mut arr = [0u8; T];
    arr.copy_from_slice(buf);
    arr
}

trait ParseNum: Sized {
    fn parse_num(buf: &[u8]) -> anyhow::Result<(Self, &[u8])>;
}

macro_rules! parse_impl {
    ($ty:tt, $size:expr) => {
        impl ParseNum for $ty {
            fn parse_num(buf: &[u8]) -> anyhow::Result<($ty, &[u8])> {
                let (bytes, rest) =
                    split_slice(buf, $size).with_context(|| format!("expected {} bytes", $size))?;
                let num = $ty::from_be_bytes(s_to_arr(bytes));
                Ok((num, rest))
            }
        }
    };
}

parse_impl!(u32, 4);
parse_impl!(u64, 8);
parse_impl!(u128, 16);
parse_impl!(u16, 2);
parse_impl!(i32, 4);
parse_impl!(i64, 8);
parse_impl!(i16, 2);

impl Response {
    pub fn parse(buf: &[u8], is_ipv6: bool) -> anyhow::Result<(TransactionId, Self)> {
        let (action, buf) = u32::parse_num(buf).context("can't parse action")?;
        let (tid, buf) = u32::parse_num(buf).context("can't parse transaction id")?;

        let response = match Self::parse_response(action, is_ipv6, buf) {
            Ok(r) => r,
            Err(e) => {
                debug!("error parsing UDP tracker response: {e:#}");
                Response::Unknown
            }
        };

        Ok((tid, response))
    }

    fn parse_response(action: u32, is_ipv6: bool, mut buf: &[u8]) -> anyhow::Result<Self> {
        let response = match action {
            ACTION_CONNECT => {
                let (connection_id, b) =
                    u64::parse_num(buf).context("can't parse connection id")?;
                buf = b;
                Response::Connect(connection_id)
            }
            ACTION_ANNOUNCE => {
                let (interval, b) = u32::parse_num(buf).context("can't parse interval")?;
                let (leechers, b) = u32::parse_num(b).context("can't parse leechers")?;
                let (seeders, mut b) = u32::parse_num(b).context("can't parse seeders")?;
                let peer_stride = if is_ipv6 { 18 } else { 6 };
                if !b.len().is_multiple_of(peer_stride) {
                    bail!(
                        "UDP announce peer payload length {} is not a multiple of {peer_stride}",
                        b.len()
                    );
                }
                let peer_count = (b.len() / peer_stride).min(MAX_PEERS_PER_RESPONSE);
                let mut addrs = Vec::with_capacity(peer_count);
                for _ in 0..peer_count {
                    let (addr, b2) = if is_ipv6 {
                        let (ip, b2) = u128::parse_num(b)?;
                        (IpAddr::V6(Ipv6Addr::from(ip)), b2)
                    } else {
                        let (ip, b2) = u32::parse_num(b)?;
                        (IpAddr::V4(Ipv4Addr::from(ip)), b2)
                    };
                    b = b2;

                    let (port, b2) = u16::parse_num(b)?;
                    b = b2;
                    addrs.push(SocketAddr::new(addr, port));
                }
                // Consume any peers past MAX_PEERS_PER_RESPONSE (already stride-validated).
                buf = &[];
                Response::Announce(AnnounceResponse {
                    interval,
                    leechers,
                    seeders,
                    addrs,
                })
            }
            ACTION_ERROR => {
                let raw = CStr::from_bytes_until_nul(buf)
                    .map(|s| s.to_bytes())
                    .unwrap_or(buf);
                // Preserve full datagram text so URL-based passkey redaction runs before 512-byte truncation.
                return Ok(Response::Error(String::from_utf8_lossy(raw).into_owned()));
            }
            _ => bail!("unsupported action {action}"),
        };

        if !buf.is_empty() {
            bail!(
                "parsed {response:?} so far, but got {} remaining bytes",
                buf.len()
            );
        }

        Ok(response)
    }
}

struct ConnectionIdMeta {
    id: ConnectionId,
    created: Instant,
}

#[derive(Default)]
struct ClientLocked {
    connections: HashMap<SocketAddr, ConnectionIdMeta>,
    transactions: HashMap<TransactionId, tokio::sync::oneshot::Sender<Response>>,
}

enum TrackerSocket {
    Dualstack(UdpSocket),
    Custom(Arc<dyn CustomUdpSocket>),
}

impl TrackerSocket {
    async fn recv_from(&self, buf: &mut [u8]) -> Result<(usize, SocketAddr), UdpError> {
        match self {
            Self::Dualstack(sock) => sock.recv_from(buf).await.map_err(UdpError::Datagram),
            Self::Custom(sock) => sock.recv_from(buf).await,
        }
    }

    async fn send_to(&self, buf: &[u8], addr: SocketAddr) -> Result<usize, UdpError> {
        match self {
            Self::Dualstack(sock) => sock.send_to(buf, addr).await.map_err(UdpError::Datagram),
            Self::Custom(sock) => sock.send_to(buf, addr).await,
        }
    }
}

struct ClientShared {
    sock: TrackerSocket,
    network: Option<Arc<dyn Network>>,
    locked: RwLock<ClientLocked>,
}

#[derive(Clone)]
pub struct UdpTrackerClient {
    state: Arc<ClientShared>,
}

struct TransactionIdGuard<'a> {
    tid: TransactionId,
    state: &'a ClientShared,
}

impl Drop for TransactionIdGuard<'_> {
    fn drop(&mut self) {
        let mut g = self.state.locked.write();
        g.transactions.remove(&self.tid);
    }
}

impl UdpTrackerClient {
    pub async fn new(
        cancel_token: CancellationToken,
        bind_device: Option<&BindDevice>,
    ) -> anyhow::Result<Self> {
        let addr = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0);
        let sock = UdpSocket::bind_udp(
            addr,
            librqbit_dualstack_sockets::BindOpts {
                device: bind_device,
                ..Default::default()
            },
        )
        .with_context(|| format!("error creating UDP socket at {addr}"))?;

        Ok(Self::start(
            TrackerSocket::Dualstack(sock),
            None,
            cancel_token,
        ))
    }

    pub async fn new_with_network(
        cancel_token: CancellationToken,
        network: Arc<dyn Network>,
    ) -> anyhow::Result<Self> {
        let sock = network
            .bind_udp()
            .await
            .context("error creating custom UDP socket for tracker client")?;

        Ok(Self::start(
            TrackerSocket::Custom(sock),
            Some(network),
            cancel_token,
        ))
    }

    fn start(
        sock: TrackerSocket,
        network: Option<Arc<dyn Network>>,
        cancel_token: CancellationToken,
    ) -> Self {
        let client = Self {
            state: Arc::new(ClientShared {
                sock,
                network,
                locked: RwLock::new(Default::default()),
            }),
        };

        spawn_with_cancel(debug_span!("udp_tracker"), "udp_tracker", cancel_token, {
            let client = client.clone();
            async move { client.run().await }
        });

        client
    }

    pub(crate) fn network(&self) -> Option<&Arc<dyn Network>> {
        self.state.network.as_ref()
    }

    pub(crate) fn supports_ipv6(&self) -> bool {
        self.state
            .network
            .as_ref()
            .is_none_or(|network| network.supports_ipv6())
    }

    async fn run(self) -> anyhow::Result<()> {
        let mut buf = [0u8; 16384];
        loop {
            let (len, addr) = match self.state.sock.recv_from(&mut buf).await {
                Ok(r) => r,
                Err(UdpError::Closed) => {
                    debug!("UDP tracker socket closed, stopping reader");
                    self.state.locked.write().transactions.clear();
                    return Ok(());
                }
                Err(UdpError::Datagram(error)) => {
                    warn!("error in UdpSocket::recv_from: {error:#}");
                    continue;
                }
            };

            let (tid, response) = match Response::parse(&buf[..len], addr.is_ipv6()) {
                Ok(r) => r,
                Err(e) => {
                    debug!(?addr, "error parsing UDP response: {e:#}");
                    continue;
                }
            };

            trace!(?tid, ?response, ?addr, "received");

            let t = self.state.locked.write().transactions.remove(&tid);
            match t {
                Some(tx) => match tx.send(response) {
                    Ok(_) => {}
                    Err(_) => {
                        debug!(tid, "reader dead");
                    }
                },
                None => {
                    debug!(tid, "nowhere to send response");
                }
            };
        }
    }

    async fn get_connection_id(
        &self,
        addr: SocketAddr,
        timeout: Duration,
    ) -> Result<ConnectionId, UdpTrackerError> {
        if let Some(m) = self.state.locked.read().connections.get(&addr)
            && m.created.elapsed() < Duration::from_secs(60)
        {
            return Ok(m.id);
        }

        let response = self.request(addr, Request::Connect, timeout).await?;
        match response {
            Response::Connect(connection_id) => {
                self.state.locked.write().connections.insert(
                    addr,
                    ConnectionIdMeta {
                        id: connection_id,
                        created: Instant::now(),
                    },
                );
                Ok(connection_id)
            }
            _ => Err(UdpTrackerError::BadResponse),
        }
    }

    async fn request(
        &self,
        addr: SocketAddr,
        request: Request,
        timeout: Duration,
    ) -> Result<Response, UdpTrackerError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let tid_g = self.reserve_transaction_id(tx)?;

        let mut write_buf = [0u8; 1024];
        let len = request
            .serialize(tid_g.tid, &mut write_buf)
            .map_err(|_| UdpTrackerError::BadResponse)?;
        self.state
            .sock
            .send_to(&write_buf[..len], addr)
            .await
            .map_err(|err| match err {
                UdpError::Closed => UdpTrackerError::Unreachable(io::ErrorKind::BrokenPipe),
                UdpError::Datagram(e) if e.kind() == io::ErrorKind::TimedOut => {
                    UdpTrackerError::TimedOut
                }
                UdpError::Datagram(e) => UdpTrackerError::Unreachable(e.kind()),
            })?;

        let response = tokio::time::timeout(timeout, rx)
            .await
            .map_err(|_| UdpTrackerError::TimedOut)?
            .map_err(|_| UdpTrackerError::Unreachable(io::ErrorKind::BrokenPipe))?;
        match response {
            Response::Error(msg) => Err(UdpTrackerError::Refused(msg)),
            Response::Unknown => Err(UdpTrackerError::BadResponse),
            other => Ok(other),
        }
    }

    fn reserve_transaction_id(
        &self,
        tx: tokio::sync::oneshot::Sender<Response>,
    ) -> Result<TransactionIdGuard<'_>, UdpTrackerError> {
        let mut g = self.state.locked.write();
        for _ in 0..10 {
            let t = new_transaction_id();
            match g.transactions.entry(t) {
                Entry::Occupied(_) => continue,
                Entry::Vacant(vac) => {
                    vac.insert(tx);
                    return Ok(TransactionIdGuard {
                        tid: t,
                        state: &self.state,
                    });
                }
            }
        }
        Err(UdpTrackerError::Unreachable(io::ErrorKind::Other))
    }

    pub async fn announce(
        &self,
        tracker: SocketAddr,
        fields: AnnounceFields,
    ) -> Result<AnnounceResponse, UdpTrackerError> {
        self.announce_with_timeout(tracker, fields, DEFAULT_UDP_REQUEST_TIMEOUT)
            .await
    }

    #[cfg(test)]
    pub(crate) fn pending_transactions(&self) -> usize {
        self.state.locked.read().transactions.len()
    }

    pub async fn announce_with_timeout(
        &self,
        tracker: SocketAddr,
        fields: AnnounceFields,
        timeout: Duration,
    ) -> Result<AnnounceResponse, UdpTrackerError> {
        let deadline = tokio::time::Instant::now() + timeout;
        let connection_id = self.get_connection_id(tracker, timeout).await?;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(UdpTrackerError::TimedOut);
        }
        let request = Request::Announce(connection_id, fields);
        let response = self.request(tracker, request, remaining).await?;
        match response {
            Response::Announce(r) => Ok(r),
            _ => Err(UdpTrackerError::BadResponse),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Write, str::FromStr};

    use super::*;
    use librqbit_core::{hash_id::Id20, peer_id::generate_peer_id};

    use crate::tracker_comms_udp::{
        AnnounceFields, EVENT_NONE, Request, Response, new_transaction_id,
    };

    #[test]
    fn test_parse_announce() {
        let b = include_bytes!("../resources/test/udp-tracker-announce-response.bin");
        let (tid, response) = Response::parse(b, false).unwrap();
        assert!(matches!(response, Response::Announce(_)));
        let _ = tid;
    }

    #[test]
    fn test_parse_announce_caps_peers() {
        let count = MAX_PEERS_PER_RESPONSE + 25;
        let mut buf = Vec::with_capacity(20 + count * 6);
        buf.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
        buf.extend_from_slice(&7u32.to_be_bytes());
        buf.extend_from_slice(&60u32.to_be_bytes());
        buf.extend_from_slice(&2u32.to_be_bytes());
        buf.extend_from_slice(&5u32.to_be_bytes());
        for i in 0..count {
            buf.extend_from_slice(&[127, 0, 0, 1]);
            buf.extend_from_slice(&((1000 + (i % 50_000)) as u16).to_be_bytes());
        }
        let (_, resp) = Response::parse(&buf, false).unwrap();
        let Response::Announce(ann) = resp else {
            panic!("expected announce");
        };
        assert_eq!(ann.addrs.len(), MAX_PEERS_PER_RESPONSE);
    }

    #[ignore]
    #[tokio::test]
    async fn test_announce() {
        let sock = tokio::net::UdpSocket::bind("0.0.0.0:0").await.unwrap();
        sock.connect("opentor.net:6969").await.unwrap();

        let tid = new_transaction_id();
        let mut write_buf = [0u8; 16384];
        let mut read_buf = vec![0u8; 4096];

        let len = Request::Connect.serialize(tid, &mut write_buf).unwrap();

        sock.send(&write_buf[..len]).await.unwrap();

        let size = sock.recv(&mut read_buf).await.unwrap();

        let (rtid, response) = Response::parse(&read_buf[..size], false).unwrap();
        assert_eq!(tid, rtid);
        let connection_id = match response {
            Response::Connect(connection_id) => connection_id,
            other => panic!("unexpected response {:?}", other),
        };

        let hash = Id20::from_str("775459190aa65566591634203f8d9f17d341f969").unwrap();

        let tid = new_transaction_id();
        let request = Request::Announce(
            connection_id,
            AnnounceFields {
                info_hash: hash,
                peer_id: generate_peer_id(b"-xx1234-"),
                downloaded: 0,
                left: 0,
                uploaded: 0,
                event: EVENT_NONE,
                key: 0,
                port: 24563,
            },
        );
        let size = request.serialize(tid, &mut write_buf).unwrap();

        sock.send(&write_buf[..size]).await.unwrap();
        let size = sock.recv(&mut read_buf).await.unwrap();

        {
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open("/tmp/proto.bin")
                .unwrap();
            f.write_all(&read_buf[..size]).unwrap();
        }

        let (rtid, response) = Response::parse(&read_buf[..size], false).unwrap();
        assert_eq!(tid, rtid);
        assert!(matches!(response, Response::Announce(_)));
    }

    type RecvItem = Result<(Vec<u8>, SocketAddr), UdpError>;

    struct FakeUdpSocket {
        recv_rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<RecvItem>>,
        recv_tx: tokio::sync::mpsc::UnboundedSender<RecvItem>,
        recv_calls: std::sync::atomic::AtomicUsize,
        send_targets: parking_lot::Mutex<Vec<SocketAddr>>,
        auto_reply_connect: std::sync::atomic::AtomicBool,
    }

    impl FakeUdpSocket {
        fn new() -> Arc<Self> {
            let (recv_tx, recv_rx) = tokio::sync::mpsc::unbounded_channel();
            Arc::new(Self {
                recv_rx: tokio::sync::Mutex::new(recv_rx),
                recv_tx,
                recv_calls: std::sync::atomic::AtomicUsize::new(0),
                send_targets: parking_lot::Mutex::new(Vec::new()),
                auto_reply_connect: std::sync::atomic::AtomicBool::new(false),
            })
        }
    }

    impl CustomUdpSocket for FakeUdpSocket {
        fn send_to<'a>(
            &'a self,
            buf: &'a [u8],
            target: SocketAddr,
        ) -> librqbit_core::network::BoxFuture<'a, Result<usize, UdpError>> {
            Box::pin(async move {
                self.send_targets.lock().push(target);
                if self
                    .auto_reply_connect
                    .load(std::sync::atomic::Ordering::SeqCst)
                    && buf.len() >= 16
                {
                    let tid = &buf[12..16];
                    let mut reply = Vec::with_capacity(16);
                    reply.extend_from_slice(&0u32.to_be_bytes());
                    reply.extend_from_slice(tid);
                    reply.extend_from_slice(&0x1122334455667788u64.to_be_bytes());
                    let _ = self.recv_tx.send(Ok((reply, target)));
                }
                Ok(buf.len())
            })
        }

        fn recv_from<'a>(
            &'a self,
            buf: &'a mut [u8],
        ) -> librqbit_core::network::BoxFuture<'a, Result<(usize, SocketAddr), UdpError>> {
            Box::pin(async move {
                self.recv_calls
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut rx = self.recv_rx.lock().await;
                match rx.recv().await {
                    Some(Ok((data, addr))) => {
                        let len = data.len().min(buf.len());
                        buf[..len].copy_from_slice(&data[..len]);
                        Ok((len, addr))
                    }
                    Some(Err(error)) => Err(error),
                    None => Err(UdpError::Closed),
                }
            })
        }

        fn local_addr(&self) -> std::io::Result<SocketAddr> {
            Ok(([127, 0, 0, 1], 40000).into())
        }
    }

    struct FakeNetwork {
        sock: Arc<FakeUdpSocket>,
        supports_ipv6: bool,
        resolved: Vec<SocketAddr>,
    }

    impl std::fmt::Debug for FakeNetwork {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("FakeNetwork")
                .field("supports_ipv6", &self.supports_ipv6)
                .finish_non_exhaustive()
        }
    }

    impl Network for FakeNetwork {
        fn connect_tcp(
            &self,
            _addr: SocketAddr,
        ) -> librqbit_core::network::BoxFuture<
            '_,
            std::io::Result<librqbit_core::network::BoxAsyncStream>,
        > {
            Box::pin(async { Err(std::io::Error::other("unused")) })
        }

        fn bind_udp(
            &self,
        ) -> librqbit_core::network::BoxFuture<'_, std::io::Result<Arc<dyn CustomUdpSocket>>>
        {
            let sock: Arc<dyn CustomUdpSocket> = self.sock.clone();
            Box::pin(async move { Ok(sock) })
        }

        fn resolve<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
        ) -> librqbit_core::network::BoxFuture<'a, std::io::Result<Vec<SocketAddr>>> {
            let resolved = self.resolved.clone();
            Box::pin(async move { Ok(resolved) })
        }

        fn supports_ipv6(&self) -> bool {
            self.supports_ipv6
        }
    }

    #[tokio::test]
    async fn test_closed_udp_socket_ends_tracker_task_and_datagram_error_continues() {
        let sock = FakeUdpSocket::new();
        let sock_weak = Arc::downgrade(&sock);
        let recv_tx = sock.recv_tx.clone();
        let net: Arc<dyn Network> = Arc::new(FakeNetwork {
            sock: sock.clone(),
            supports_ipv6: false,
            resolved: Vec::new(),
        });

        let token = CancellationToken::new();
        let client = UdpTrackerClient::new_with_network(token.clone(), net)
            .await
            .unwrap();

        // A single datagram error must not terminate the reader loop.
        recv_tx
            .send(Err(UdpError::Datagram(std::io::Error::other(
                "single datagram failed",
            ))))
            .unwrap();
        sock.auto_reply_connect
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let v4_tracker: SocketAddr = ([127, 0, 0, 1], 6969).into();
        let conn_id = tokio::time::timeout(
            Duration::from_secs(2),
            client.get_connection_id(v4_tracker, DEFAULT_UDP_REQUEST_TIMEOUT),
        )
        .await
        .expect("reader should still answer after a single datagram error")
        .unwrap();
        assert_eq!(conn_id, 0x1122334455667788);

        // Closing the UDP socket ends the background task without cancelling the token.
        let calls_before_close = sock.recv_calls.load(std::sync::atomic::Ordering::SeqCst);
        drop(sock);
        drop(client);
        recv_tx.send(Err(UdpError::Closed)).unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            while sock_weak.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("UDP tracker reader task should exit when socket closes");

        assert!(!token.is_cancelled());
        assert!(calls_before_close >= 2);
    }

    #[tokio::test]
    async fn test_dual_stack_tracker_name_uses_ipv4_when_ipv6_unsupported() {
        let v4: SocketAddr = ([127, 0, 0, 1], 6969).into();
        let v6: SocketAddr = "[::1]:6969".parse().unwrap();
        let sock = FakeUdpSocket::new();
        let net: Arc<dyn Network> = Arc::new(FakeNetwork {
            sock: sock.clone(),
            supports_ipv6: false,
            resolved: vec![v6, v4],
        });

        let resolved = crate::protocol::udp_tracker_to_socket_addrs(
            url::Host::Domain("tracker.test"),
            6969,
            Some(&net),
        )
        .await
        .unwrap();
        assert!(matches!(
            resolved,
            crate::protocol::UdpTrackerResolveResult::One(addr) if addr == v4
        ));

        // Literal IPv6 UDP tracker never sends a datagram when IPv6 is unsupported.
        let token = CancellationToken::new();
        let client = UdpTrackerClient::new_with_network(token.clone(), net)
            .await
            .unwrap();
        #[derive(Debug)]
        struct NoopHttpClient;
        impl librqbit_core::http::HttpClient for NoopHttpClient {
            fn get<'a>(
                &'a self,
                _url: &'a str,
            ) -> librqbit_core::network::BoxFuture<
                'a,
                std::io::Result<librqbit_core::http::HttpResponse>,
            > {
                Box::pin(async {
                    Err(std::io::Error::other("unexpected HTTP request in UDP test"))
                })
            }
        }

        let trackers = crate::TorrentTrackers::new(
            vec!["udp://[::1]:6969/announce".parse().unwrap()],
            Vec::new(),
            crate::TrackerCommsParams {
                info_hash: Id20::default(),
                peer_id: Id20::default(),
                stats: Box::new(()),
                force_interval: None,
                announce_port: 6881,
                http_client: Arc::new(NoopHttpClient),
                udp_client: client,
                session_cancel: token.clone(),
                enabled: true,
                is_private: false,
            },
        );
        let mut stream = trackers.start();
        tokio::task::yield_now().await;
        assert!(sock.send_targets.lock().is_empty());
        let statuses = trackers.statuses();
        assert_eq!(statuses.len(), 1);
        assert_eq!(
            statuses[0].state,
            crate::TrackerState::Failing {
                reason: crate::TrackerFailureReason::Unreachable
            }
        );
        let stopped = trackers.stop(None);
        assert!(stopped.wait(Duration::from_secs(1)).await);
        assert!(futures::StreamExt::next(&mut stream).await.is_none());
        token.cancel();
    }
}

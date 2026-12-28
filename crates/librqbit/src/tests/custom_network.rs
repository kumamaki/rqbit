use std::{
    collections::{HashMap, HashSet},
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bencode::{ByteBufOwned, bencode_serialize_to_writer};
use librqbit_core::http::{HttpClient, HttpResponse};
use librqbit_core::network::{
    BoxAsyncStream, BoxFuture, Network, UdpError, UdpSocket as CustomUdpSocket,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream, UdpSocket as TokioUdpSocket};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, CustomNetworkConfigError,
    CustomNetworkOptions, DhtSessionConfig, ListenerMode, ListenerOptions,
    OutboundIpFilterConfigError, ReannounceResult, Session, SessionOptions,
    SessionPersistenceConfig, SetTrackersError, TrackerFailureReason, TrackerOrigin, TrackerState,
    create_torrent, spawn_utils::BlockingSpawner,
    tests::test_util::create_default_random_dir_with_torrents,
};

#[derive(Debug, Default)]
struct RecordingHttpClient {
    urls: Mutex<Vec<String>>,
}

impl HttpClient for RecordingHttpClient {
    fn get<'a>(&'a self, url: &'a str) -> BoxFuture<'a, io::Result<HttpResponse>> {
        self.urls.lock().push(url.to_owned());
        Box::pin(async { Err(io::Error::other("stub http client refused request")) })
    }
}

#[derive(Debug, Default)]
struct CountingNetwork {
    supports_ipv6: bool,
    tcp_connects: AtomicUsize,
    udp_binds: AtomicUsize,
    resolves: AtomicUsize,
}

impl CountingNetwork {
    fn assert_untouched(&self, label: &str) {
        assert_eq!(
            self.tcp_connects.load(Ordering::SeqCst),
            0,
            "{label}: tcp_connect called before refusal"
        );
        assert_eq!(
            self.udp_binds.load(Ordering::SeqCst),
            0,
            "{label}: bind_udp called before refusal"
        );
        assert_eq!(
            self.resolves.load(Ordering::SeqCst),
            0,
            "{label}: resolve called before refusal"
        );
    }
}

impl Network for CountingNetwork {
    fn connect_tcp(&self, _addr: SocketAddr) -> BoxFuture<'_, io::Result<BoxAsyncStream>> {
        self.tcp_connects.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(io::Error::other("unexpected connect_tcp")) })
    }

    fn bind_udp(&self) -> BoxFuture<'_, io::Result<Arc<dyn CustomUdpSocket>>> {
        self.udp_binds.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(io::Error::other("unexpected bind_udp")) })
    }

    fn resolve<'a>(
        &'a self,
        _host: &'a str,
        _port: u16,
    ) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>> {
        self.resolves.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(io::Error::other("unexpected resolve")) })
    }

    fn supports_ipv6(&self) -> bool {
        self.supports_ipv6
    }
}

fn valid_custom_session_opts(
    network: Arc<dyn Network>,
    http_client: Arc<dyn HttpClient>,
) -> SessionOptions {
    SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        network: Some(CustomNetworkOptions {
            network,
            http_client,
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn test_custom_network_and_ip_filter_refusals_before_opening_anything() {
    type Mutator = Box<dyn FnOnce(&mut SessionOptions)>;
    #[allow(unused_mut)]
    let mut cases: Vec<(&str, CustomNetworkConfigError, Mutator)> = vec![
        (
            "listen",
            CustomNetworkConfigError::ListenerUnsupported,
            Box::new(|opts| {
                opts.listen = Some(ListenerOptions {
                    mode: ListenerMode::TcpOnly,
                    listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                    ..Default::default()
                });
            }),
        ),
        (
            "lsd_enabled",
            CustomNetworkConfigError::LocalServiceDiscoveryUnsupported,
            Box::new(|opts| {
                opts.disable_local_service_discovery = false;
            }),
        ),
        (
            "bind_device_name",
            CustomNetworkConfigError::BindDeviceUnsupported,
            Box::new(|opts| {
                opts.bind_device_name = Some("lo0".to_owned());
            }),
        ),
        (
            "duplicate_http_client",
            CustomNetworkConfigError::DuplicateHttpClient,
            Box::new(|opts| {
                opts.http_client = Some(Arc::new(RecordingHttpClient::default()));
            }),
        ),
        (
            "outbound_ip_filter",
            CustomNetworkConfigError::OutboundIpFilterUnsupported,
            Box::new(|opts| {
                opts.outbound_ip_filter = Some(Arc::new(|_| true));
            }),
        ),
        (
            "connect_proxy_url",
            CustomNetworkConfigError::ConnectProxyUrlUnsupported,
            Box::new(|opts| {
                opts.connect = Some(ConnectionOptions {
                    proxy_url: Some("socks5h://127.0.0.1:1080".to_owned()),
                    ..Default::default()
                });
            }),
        ),
        (
            "connect_tcp_disabled",
            CustomNetworkConfigError::TcpDisabled,
            Box::new(|opts| {
                opts.connect = Some(ConnectionOptions {
                    enable_tcp: false,
                    ..Default::default()
                });
            }),
        ),
        (
            "dht_port",
            CustomNetworkConfigError::DhtPortUnsupported,
            Box::new(|opts| {
                opts.dht = Some(DhtSessionConfig {
                    port: Some(6881),
                    persistence: None,
                    ..Default::default()
                });
            }),
        ),
        (
            "dht_persistence",
            CustomNetworkConfigError::DhtPersistenceUnsupported,
            Box::new(|opts| {
                opts.dht = Some(DhtSessionConfig {
                    persistence: Some(dht::DhtPersistenceConfig::default()),
                    ..Default::default()
                });
            }),
        ),
    ];

    #[cfg(feature = "postgres")]
    cases.push((
        "postgres_persistence",
        CustomNetworkConfigError::PostgresPersistenceUnsupported,
        Box::new(|opts| {
            opts.persistence = Some(SessionPersistenceConfig::Postgres {
                connection_string: "postgres://localhost/rqbit".to_owned(),
            });
        }),
    ));

    let out_dir = TempDir::with_prefix("rqbit_custom_net_refusal").unwrap();

    for (label, expected, mutate) in cases {
        let net = Arc::new(CountingNetwork::default());
        let http = Arc::new(RecordingHttpClient::default());
        let mut opts = valid_custom_session_opts(net.clone(), http.clone());
        mutate(&mut opts);

        let err = match Session::new_with_opts(out_dir.path().to_path_buf(), opts).await {
            Ok(_) => panic!("{label}: expected refusal"),
            Err(err) => err,
        };
        let typed = err.downcast_ref::<CustomNetworkConfigError>();
        assert_eq!(typed, Some(&expected), "{label}: unexpected error: {err:#}");
        net.assert_untouched(label);
        assert!(http.urls.lock().is_empty(), "{label}: http client touched");
    }

    // OutboundIpFilter refusals (notice `listen` IS allowed and tested below).
    let filter_cases: Vec<(&str, OutboundIpFilterConfigError, Mutator)> = vec![
        (
            "filter_missing_http_client",
            OutboundIpFilterConfigError::MissingHttpClient,
            Box::new(|opts| {
                opts.http_client = None;
            }),
        ),
        (
            "filter_lsd_enabled",
            OutboundIpFilterConfigError::LocalServiceDiscoveryUnsupported,
            Box::new(|opts| {
                opts.disable_local_service_discovery = false;
            }),
        ),
        (
            "filter_bind_device_name",
            OutboundIpFilterConfigError::BindDeviceUnsupported,
            Box::new(|opts| {
                opts.bind_device_name = Some("lo0".to_owned());
            }),
        ),
        (
            "filter_connect_proxy_url",
            OutboundIpFilterConfigError::ConnectProxyUrlUnsupported,
            Box::new(|opts| {
                opts.connect = Some(ConnectionOptions {
                    proxy_url: Some("socks5h://127.0.0.1:1080".to_owned()),
                    ..Default::default()
                });
            }),
        ),
        (
            "filter_connect_tcp_disabled",
            OutboundIpFilterConfigError::TcpDisabled,
            Box::new(|opts| {
                opts.connect = Some(ConnectionOptions {
                    enable_tcp: false,
                    ..Default::default()
                });
            }),
        ),
        (
            "filter_dht_port",
            OutboundIpFilterConfigError::DhtPortUnsupported,
            Box::new(|opts| {
                opts.dht = Some(DhtSessionConfig {
                    port: Some(6881),
                    persistence: None,
                    ..Default::default()
                });
            }),
        ),
        (
            "filter_dht_persistence",
            OutboundIpFilterConfigError::DhtPersistenceUnsupported,
            Box::new(|opts| {
                opts.dht = Some(DhtSessionConfig {
                    persistence: Some(dht::DhtPersistenceConfig::default()),
                    ..Default::default()
                });
            }),
        ),
    ];

    for (label, expected, mutate) in filter_cases {
        let mut opts = SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            http_client: Some(Arc::new(RecordingHttpClient::default())),
            outbound_ip_filter: Some(Arc::new(|_| true)),
            ..Default::default()
        };
        mutate(&mut opts);
        let err = match Session::new_with_opts(out_dir.path().to_path_buf(), opts).await {
            Ok(_) => panic!("{label}: expected refusal"),
            Err(err) => err,
        };
        assert_eq!(
            err.downcast_ref::<OutboundIpFilterConfigError>(),
            Some(&expected),
            "{label}: unexpected error: {err:#}"
        );
    }
}

struct RecordingUdpSocket {
    inner: TokioUdpSocket,
    sent_targets: Arc<Mutex<Vec<SocketAddr>>>,
}

impl CustomUdpSocket for RecordingUdpSocket {
    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> BoxFuture<'a, Result<usize, UdpError>> {
        Box::pin(async move {
            self.sent_targets.lock().push(target);
            self.inner
                .send_to(buf, target)
                .await
                .map_err(UdpError::Datagram)
        })
    }

    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<(usize, SocketAddr), UdpError>> {
        Box::pin(async move { self.inner.recv_from(buf).await.map_err(UdpError::Datagram) })
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

#[derive(Debug)]
struct LoopbackFakeNetwork {
    dns: HashMap<String, Vec<SocketAddr>>,
    tcp_dials: Mutex<Vec<SocketAddr>>,
    udp_sends: Arc<Mutex<Vec<SocketAddr>>>,
    udp_binds: AtomicUsize,
    lookups: Mutex<Vec<(String, u16)>>,
}

impl Network for LoopbackFakeNetwork {
    fn connect_tcp(&self, addr: SocketAddr) -> BoxFuture<'_, io::Result<BoxAsyncStream>> {
        self.tcp_dials.lock().push(addr);
        Box::pin(async move {
            let stream = TcpStream::connect(addr).await?;
            Ok(Box::new(stream) as BoxAsyncStream)
        })
    }

    fn bind_udp(&self) -> BoxFuture<'_, io::Result<Arc<dyn CustomUdpSocket>>> {
        self.udp_binds.fetch_add(1, Ordering::SeqCst);
        let sent_targets = self.udp_sends.clone();
        Box::pin(async move {
            let inner = TokioUdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            Ok(Arc::new(RecordingUdpSocket {
                inner,
                sent_targets,
            }) as Arc<dyn CustomUdpSocket>)
        })
    }

    fn resolve<'a>(
        &'a self,
        host: &'a str,
        port: u16,
    ) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>> {
        self.lookups.lock().push((host.to_owned(), port));
        let addrs = self.dns.get(host).cloned();
        Box::pin(async move {
            addrs.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown fake host"))
        })
    }

    fn supports_ipv6(&self) -> bool {
        false
    }
}

async fn spawn_mock_udp_tracker(
    peer_addr: SocketAddr,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let sock = TokioUdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let local_addr = sock.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let conn_id: u64 = 0x55aa_1234_5678_9abc;
        while let Ok((len, from)) = sock.recv_from(&mut buf).await {
            if len < 16 {
                continue;
            }
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            let tid = &buf[12..16];
            match action {
                0 => {
                    let mut reply = Vec::with_capacity(16);
                    reply.extend_from_slice(&0u32.to_be_bytes());
                    reply.extend_from_slice(tid);
                    reply.extend_from_slice(&conn_id.to_be_bytes());
                    let _ = sock.send_to(&reply, from).await;
                }
                1 => {
                    let SocketAddr::V4(v4) = peer_addr else {
                        continue;
                    };
                    let mut reply = Vec::with_capacity(26);
                    reply.extend_from_slice(&1u32.to_be_bytes());
                    reply.extend_from_slice(tid);
                    reply.extend_from_slice(&60u32.to_be_bytes()); // interval
                    reply.extend_from_slice(&0u32.to_be_bytes()); // leechers
                    reply.extend_from_slice(&1u32.to_be_bytes()); // seeders
                    reply.extend_from_slice(&v4.ip().octets());
                    reply.extend_from_slice(&v4.port().to_be_bytes());
                    let _ = sock.send_to(&reply, from).await;
                }
                _ => {}
            }
        }
    });
    (local_addr, handle)
}

#[derive(Deserialize)]
struct DhtQuery<'a> {
    t: &'a [u8],
    q: Option<&'a [u8]>,
}

#[derive(Serialize)]
struct DhtReply<'a, R: Serialize> {
    t: ByteBufOwned,
    y: &'a str,
    r: R,
}

#[derive(Serialize)]
struct FindNodeReply {
    id: ByteBufOwned,
    nodes: ByteBufOwned,
}

#[derive(Serialize)]
struct GetPeersReply {
    id: ByteBufOwned,
    values: Vec<ByteBufOwned>,
    token: ByteBufOwned,
}

async fn spawn_mock_dht_node(peer_addr: SocketAddr) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let sock = TokioUdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let local_addr = sock.local_addr().unwrap();
    let node_id = [0x42u8; 20];
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let mut out = Vec::new();
        let (SocketAddr::V4(v4_self), SocketAddr::V4(v4_peer)) = (local_addr, peer_addr) else {
            return;
        };
        let mut compact_self = Vec::with_capacity(26);
        compact_self.extend_from_slice(&node_id);
        compact_self.extend_from_slice(&v4_self.ip().octets());
        compact_self.extend_from_slice(&v4_self.port().to_be_bytes());

        let mut compact_peer = Vec::with_capacity(6);
        compact_peer.extend_from_slice(&v4_peer.ip().octets());
        compact_peer.extend_from_slice(&v4_peer.port().to_be_bytes());

        while let Ok((len, from)) = sock.recv_from(&mut buf).await {
            let Ok(query) = bencode::from_bytes::<DhtQuery<'_>>(&buf[..len]) else {
                continue;
            };
            out.clear();
            let tid = ByteBufOwned::from(query.t);
            match query.q {
                Some(b"find_node") => {
                    let reply = DhtReply {
                        t: tid,
                        y: "r",
                        r: FindNodeReply {
                            id: ByteBufOwned::from(&node_id[..]),
                            nodes: ByteBufOwned::from(compact_self.as_slice()),
                        },
                    };
                    bencode_serialize_to_writer(&reply, &mut out).unwrap();
                }
                Some(b"get_peers") => {
                    let reply = DhtReply {
                        t: tid,
                        y: "r",
                        r: GetPeersReply {
                            id: ByteBufOwned::from(&node_id[..]),
                            values: vec![ByteBufOwned::from(compact_peer.as_slice())],
                            token: ByteBufOwned::from(&b"tok"[..]),
                        },
                    };
                    bencode_serialize_to_writer(&reply, &mut out).unwrap();
                }
                _ => continue,
            }
            let _ = sock.send_to(&out, from).await;
        }
    });
    (local_addr, handle)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_custom_network_loopback_download_and_http_proxy_isolation() {
    let seed_dir = create_default_random_dir_with_torrents(1, 64 * 1024, Some("rqbit_cn_seed"));
    let torrent = create_torrent(
        seed_dir.path(),
        crate::CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = torrent.as_bytes().unwrap();

    // Start a real local seeder over TCP loopback.
    let seeder = Session::new_with_opts(
        seed_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            disable_trackers: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let seeder_handle = seeder
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let ready = seeder_handle.with_state(|s| match s {
                crate::ManagedTorrentState::Live(live) => live.is_finished(),
                _ => false,
            });
            if ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("seeder did not become live");

    let seeder_addr = seeder.listen_addr().unwrap();

    // Mock loopback UDP tracker, mock DHT node, and an injected HttpClient.
    let (tracker_addr, tracker_task) = spawn_mock_udp_tracker(seeder_addr).await;
    let (dht_addr, dht_task) = spawn_mock_dht_node(seeder_addr).await;
    let recording_http = Arc::new(RecordingHttpClient::default());

    let mut dns = HashMap::new();
    dns.insert(
        "tracker.fake".to_owned(),
        vec![
            SocketAddr::new("::1".parse().unwrap(), tracker_addr.port()),
            tracker_addr,
        ],
    );
    dns.insert(
        "dht.fake".to_owned(),
        vec![
            SocketAddr::new("::1".parse().unwrap(), dht_addr.port()),
            dht_addr,
        ],
    );

    let fake_network = Arc::new(LoopbackFakeNetwork {
        dns,
        tcp_dials: Mutex::new(Vec::new()),
        udp_sends: Arc::new(Mutex::new(Vec::new())),
        udp_binds: AtomicUsize::new(0),
        lookups: Mutex::new(Vec::new()),
    });

    let client_root = TempDir::with_prefix("rqbit_cn_client").unwrap();
    let client_out = client_root.path().join("out");
    let client_session_dir = client_root.path().join("session");

    let client = Session::new_with_opts(
        client_out.clone(),
        SessionOptions {
            dht: Some(DhtSessionConfig {
                bootstrap_addrs: Some(vec![
                    "[::1]:6881".to_owned(),
                    format!("dht.fake:{}", dht_addr.port()),
                ]),
                port: None,
                persistence: None,
            }),
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(client_session_dir),
            }),
            disable_local_service_discovery: true,
            trackers: HashSet::from([
                format!("udp://tracker.fake:{}/announce", tracker_addr.port())
                    .parse()
                    .unwrap(),
                "udp://[::1]:6969/announce".parse().unwrap(),
            ]),
            network: Some(CustomNetworkOptions {
                network: fake_network.clone(),
                http_client: recording_http.clone(),
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Verify HTTP traffic (.torrent URL fetch) routes exclusively through the injected HttpClient.
    let http_err = client
        .add_torrent(
            AddTorrent::from_url("http://unreachable.invalid/a.torrent"),
            None,
        )
        .await;
    assert!(http_err.is_err());
    assert_eq!(
        recording_http.urls.lock().as_slice(),
        &["http://unreachable.invalid/a.torrent"]
    );

    // Download the torrent using only peers discovered via the fake network (no initial_peers).
    let handle = client
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                initial_peers: Some(vec!["[::1]:54321".parse().unwrap()]),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    tokio::time::timeout(Duration::from_secs(20), handle.wait_until_completed())
        .await
        .expect("custom-network download timed out")
        .unwrap();

    let downloaded = std::fs::read(client_out.join("0.data")).unwrap();
    let expected = std::fs::read(seed_dir.path().join("0.data")).unwrap();
    assert_eq!(downloaded, expected);

    // Every transport and lookup went through the fake network, with zero IPv6 attempts.
    assert!(fake_network.udp_binds.load(Ordering::SeqCst) >= 2);
    let tcp_dials = fake_network.tcp_dials.lock().clone();
    assert!(
        tcp_dials.contains(&seeder_addr),
        "expected TCP dial to seeder {seeder_addr}, saw {tcp_dials:?}"
    );
    assert!(
        tcp_dials.iter().all(|addr| addr.is_ipv4()),
        "unexpected IPv6 TCP dial: {tcp_dials:?}"
    );

    let udp_sends = fake_network.udp_sends.lock().clone();
    assert!(
        udp_sends.contains(&tracker_addr),
        "expected UDP tracker traffic to {tracker_addr}, saw {udp_sends:?}"
    );
    assert!(
        udp_sends.contains(&dht_addr),
        "expected DHT traffic to {dht_addr}, saw {udp_sends:?}"
    );
    assert!(
        udp_sends.iter().all(|addr| addr.is_ipv4()),
        "unexpected IPv6 UDP send: {udp_sends:?}"
    );

    let lookups = fake_network.lookups.lock().clone();
    assert!(
        lookups.contains(&("tracker.fake".to_owned(), tracker_addr.port())),
        "expected tracker hostname lookup, saw {lookups:?}"
    );
    assert!(
        lookups.contains(&("dht.fake".to_owned(), dht_addr.port())),
        "expected DHT bootstrap hostname lookup, saw {lookups:?}"
    );

    tracker_task.abort();
    dht_task.abort();
    seeder.stop().await;
    client.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_outbound_ip_filter_allows_listener_and_blocks_disallowed_targets() {
    let blocked_tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let blocked_tcp_addr = blocked_tcp.local_addr().unwrap();
    let blocked_udp = TokioUdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let blocked_udp_addr = blocked_udp.local_addr().unwrap();

    let out_dir = TempDir::with_prefix("rqbit_ip_filter").unwrap();
    let blocked_http = Arc::new(RecordingHttpClient::default());
    let session = Session::new_with_opts(
        out_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            http_client: Some(blocked_http.clone()),
            // Deny all loopback IPs (simulates AddressPolicy::Strict).
            outbound_ip_filter: Some(Arc::new(|ip| !ip.is_loopback())),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Seeding listener binds normally alongside outbound_ip_filter.
    assert!(session.listen_addr().is_some());

    // Direct TCP dial to loopback is refused by FilteredOsNetwork before touching the socket.
    assert!(session.connector.connect(blocked_tcp_addr).await.is_err());
    assert!(
        tokio::time::timeout(Duration::from_millis(150), blocked_tcp.accept())
            .await
            .is_err(),
        "blocked loopback TCP listener must receive zero connections"
    );

    // FilteredOsNetwork blocks UDP sends and DNS lookups resolving to loopback.
    let net =
        crate::filtered_network::FilteredOsNetwork::new(Arc::new(|ip| !ip.is_loopback()), false);
    let sock = net.bind_udp().await.unwrap();
    let udp_err = sock.send_to(b"probe", blocked_udp_addr).await.unwrap_err();
    assert!(
        matches!(udp_err, UdpError::Datagram(ref e) if e.kind() == io::ErrorKind::PermissionDenied)
    );
    let mut recv_buf = [0u8; 16];
    assert!(
        tokio::time::timeout(
            Duration::from_millis(150),
            blocked_udp.recv_from(&mut recv_buf)
        )
        .await
        .is_err(),
        "blocked loopback UDP socket must receive zero datagrams"
    );
    let dns_err = net.resolve("localhost", 80).await.unwrap_err();
    assert_eq!(dns_err.kind(), io::ErrorKind::PermissionDenied);

    session.stop().await;
}

#[derive(Clone, Debug)]
struct RecordedTrackerHttp {
    host: String,
    event: Option<String>,
    left: Option<u64>,
    downloaded: Option<u64>,
}

fn parse_tracker_http(url_str: &str) -> RecordedTrackerHttp {
    let url = url::Url::parse(url_str).unwrap();
    let mut event = None;
    let mut left = None;
    let mut downloaded = None;
    for (k, v) in url.query_pairs() {
        match k.as_ref() {
            "event" => event = Some(v.into_owned()),
            "left" => left = v.parse().ok(),
            "downloaded" => downloaded = v.parse().ok(),
            _ => {}
        }
    }
    RecordedTrackerHttp {
        host: url.host_str().unwrap_or_default().to_owned(),
        event,
        left,
        downloaded,
    }
}

fn bencode_http_tracker_reply(
    interval: u64,
    min_interval: Option<u64>,
    peers: &[std::net::SocketAddrV4],
) -> bytes::Bytes {
    let mut out = Vec::new();
    out.extend_from_slice(b"d8:completei1e10:incompletei0e");
    out.extend_from_slice(format!("8:intervali{interval}e").as_bytes());
    if let Some(m) = min_interval {
        out.extend_from_slice(format!("12:min intervali{m}e").as_bytes());
    }
    let mut compact = Vec::with_capacity(peers.len() * 6);
    for p in peers {
        compact.extend_from_slice(&p.ip().octets());
        compact.extend_from_slice(&p.port().to_be_bytes());
    }
    out.extend_from_slice(format!("5:peers{}:", compact.len()).as_bytes());
    out.extend_from_slice(&compact);
    out.extend_from_slice(b"e");
    out.into()
}

struct MockTrackerHttpClient {
    peers: Vec<std::net::SocketAddrV4>,
    interval: u64,
    min_interval: Option<u64>,
    tx: mpsc::UnboundedSender<RecordedTrackerHttp>,
    hang_on_stopped: Option<Arc<Notify>>,
    stopped_arrived: Mutex<Option<oneshot::Sender<()>>>,
}

impl std::fmt::Debug for MockTrackerHttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockTrackerHttpClient").finish()
    }
}

impl HttpClient for MockTrackerHttpClient {
    fn get<'a>(&'a self, url: &'a str) -> BoxFuture<'a, io::Result<HttpResponse>> {
        let rec = parse_tracker_http(url);
        let _ = self.tx.send(rec.clone());
        let is_stopped = rec.event.as_deref() == Some("stopped");
        let hang = self.hang_on_stopped.clone();
        let arrived = if is_stopped {
            self.stopped_arrived.lock().take()
        } else {
            None
        };
        let body = bencode_http_tracker_reply(self.interval, self.min_interval, &self.peers);
        Box::pin(async move {
            if is_stopped {
                if let Some(tx) = arrived {
                    let _ = tx.send(());
                }
                if let Some(notify) = hang {
                    notify.notified().await;
                }
            }
            Ok(HttpResponse { status: 200, body })
        })
    }
}

async fn spawn_recording_udp_tracker(
    peer_addr: SocketAddr,
    interval_secs: u32,
) -> (
    SocketAddr,
    mpsc::UnboundedReceiver<(u32, u64)>,
    tokio::task::JoinHandle<()>,
) {
    let sock = TokioUdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let local_addr = sock.local_addr().unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    let handle = tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        let conn_id: u64 = 0x55aa_1234_5678_9abc;
        while let Ok((len, from)) = sock.recv_from(&mut buf).await {
            if len < 16 {
                continue;
            }
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            let tid = &buf[12..16];
            match action {
                0 => {
                    let mut reply = Vec::with_capacity(16);
                    reply.extend_from_slice(&0u32.to_be_bytes());
                    reply.extend_from_slice(tid);
                    reply.extend_from_slice(&conn_id.to_be_bytes());
                    let _ = sock.send_to(&reply, from).await;
                }
                1 if len >= 98 => {
                    let left = u64::from_be_bytes(buf[64..72].try_into().unwrap());
                    let event = u32::from_be_bytes(buf[80..84].try_into().unwrap());
                    let _ = tx.send((event, left));
                    let SocketAddr::V4(v4) = peer_addr else {
                        continue;
                    };
                    let mut reply = Vec::with_capacity(26);
                    reply.extend_from_slice(&1u32.to_be_bytes());
                    reply.extend_from_slice(tid);
                    reply.extend_from_slice(&interval_secs.to_be_bytes());
                    reply.extend_from_slice(&0u32.to_be_bytes());
                    reply.extend_from_slice(&1u32.to_be_bytes());
                    reply.extend_from_slice(&v4.ip().octets());
                    reply.extend_from_slice(&v4.port().to_be_bytes());
                    let _ = sock.send_to(&reply, from).await;
                }
                _ => {}
            }
        }
    });
    (local_addr, rx, handle)
}

#[tokio::test(start_paused = true)]
async fn test_custom_network_trackers_http_udp_events_reannounce_and_stopped() {
    let seed_dir = create_default_random_dir_with_torrents(1, 32 * 1024, Some("rqbit_tr_seed"));
    let torrent = create_torrent(
        seed_dir.path(),
        crate::CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = torrent.as_bytes().unwrap();

    // Start an already-complete seeder with its own mock HTTP tracker to verify
    // already-complete torrents send `started` (left=0) and NEVER send `completed`.
    let (seeder_http_tx, mut seeder_http_rx) = mpsc::unbounded_channel();
    let seeder_http = Arc::new(MockTrackerHttpClient {
        peers: Vec::new(),
        interval: 300,
        min_interval: Some(30),
        tx: seeder_http_tx,
        hang_on_stopped: None,
        stopped_arrived: Mutex::new(None),
    });
    let seeder = Session::new_with_opts(
        seed_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            http_client: Some(seeder_http),
            trackers: HashSet::from(["http://seeder-tracker.invalid/announce".parse().unwrap()]),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let seeder_handle = seeder
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    let seeder_started = seeder_http_rx.recv().await.unwrap();
    assert_eq!(seeder_started.event.as_deref(), Some("started"));
    assert_eq!(seeder_started.left, Some(0));
    assert_eq!(
        seeder_started.downloaded,
        Some(0),
        "already-on-disk bytes must not be reported as downloaded in this run"
    );

    let seeder_addr = seeder.listen_addr().unwrap();
    let SocketAddr::V4(seeder_v4) = seeder_addr else {
        panic!("expected IPv4 loopback seeder");
    };

    // Mock UDP and HTTP trackers behind CustomNetworkOptions.
    let (udp_tracker_addr, mut udp_events_rx, udp_task) =
        spawn_recording_udp_tracker(seeder_addr, 300).await;
    let (http_tx, mut http_rx) = mpsc::unbounded_channel();
    let mock_http = Arc::new(MockTrackerHttpClient {
        peers: vec![seeder_v4],
        interval: 300,
        min_interval: Some(30),
        tx: http_tx,
        hang_on_stopped: None,
        stopped_arrived: Mutex::new(None),
    });

    let mut dns = HashMap::new();
    dns.insert(
        "udp-tracker.fake".to_owned(),
        vec![
            SocketAddr::new("::1".parse().unwrap(), udp_tracker_addr.port()),
            udp_tracker_addr,
        ],
    );
    let fake_network = Arc::new(LoopbackFakeNetwork {
        dns,
        tcp_dials: Mutex::new(Vec::new()),
        udp_sends: Arc::new(Mutex::new(Vec::new())),
        udp_binds: AtomicUsize::new(0),
        lookups: Mutex::new(Vec::new()),
    });

    let client_dir = TempDir::with_prefix("rqbit_tr_client").unwrap();
    let client = Session::new_with_opts(
        client_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            trackers: HashSet::from([
                "http://http-tracker.fake/announce".parse().unwrap(),
                format!(
                    "udp://udp-tracker.fake:{}/announce",
                    udp_tracker_addr.port()
                )
                .parse()
                .unwrap(),
                "udp://[::1]:6969/announce".parse().unwrap(),
            ]),
            network: Some(CustomNetworkOptions {
                network: fake_network.clone(),
                http_client: mock_http,
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let handle = client
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    // Download completes via peers returned by HTTP + UDP trackers over the custom network.
    tokio::time::timeout(Duration::from_secs(20), handle.wait_until_completed())
        .await
        .expect("download timed out")
        .unwrap();

    // Verify `started` followed by `completed` (once) on BOTH HTTP and UDP.
    let h1 = http_rx.recv().await.unwrap();
    assert_eq!(h1.event.as_deref(), Some("started"));
    let h2 = http_rx.recv().await.unwrap();
    assert_eq!(h2.event.as_deref(), Some("completed"));
    assert_eq!(h2.left, Some(0));

    let (u1_ev, _) = udp_events_rx.recv().await.unwrap();
    assert_eq!(u1_ev, 2); // EVENT_STARTED
    let (u2_ev, u2_left) = udp_events_rx.recv().await.unwrap();
    assert_eq!(u2_ev, 1); // EVENT_COMPLETED
    assert_eq!(u2_left, 0);

    // Wait until both active trackers settle into Working and literal IPv6 stays Failing.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let statuses = handle.trackers();
            let working = statuses
                .iter()
                .filter(|s| matches!(s.state, TrackerState::Working { .. }))
                .count();
            if working == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let statuses = handle.trackers();
    assert_eq!(statuses.len(), 3);
    assert!(statuses.iter().any(|s| {
        s.url.host_str() == Some("[::1]")
            && s.state
                == TrackerState::Failing {
                    reason: TrackerFailureReason::Unreachable,
                }
    }));

    // Manual reannounce respects min_interval (30s HTTP, 60s default floor on UDP).
    assert!(matches!(
        handle.reannounce(),
        ReannounceResult::TooSoon { .. }
    ));
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(handle.reannounce(), ReannounceResult::Announced);
    let h3 = http_rx.recv().await.unwrap();
    assert_eq!(h3.event, None);
    let (u3_ev, _) = udp_events_rx.recv().await.unwrap();
    assert_eq!(u3_ev, 0); // EVENT_NONE

    // Deleting sends `stopped` over BOTH HTTP and UDP through the custom network.
    client.delete(handle.id().into(), false).await.unwrap();
    assert!(client.wait_stopped(Duration::from_secs(5)).await);
    let h4 = http_rx.recv().await.unwrap();
    assert_eq!(h4.event.as_deref(), Some("stopped"));
    let (u4_ev, _) = udp_events_rx.recv().await.unwrap();
    assert_eq!(u4_ev, 3); // EVENT_STOPPED

    // Zero IPv6 UDP traffic, and every UDP lookup went through fake_network.
    let udp_sends = fake_network.udp_sends.lock().clone();
    assert!(udp_sends.contains(&udp_tracker_addr));
    assert!(udp_sends.iter().all(|a| a.is_ipv4()));
    assert!(
        fake_network
            .lookups
            .lock()
            .contains(&("udp-tracker.fake".to_owned(), udp_tracker_addr.port()))
    );

    // Deleting the already-complete seeder sends `stopped` without ever having sent `completed`.
    seeder
        .delete(seeder_handle.id().into(), false)
        .await
        .unwrap();
    assert!(seeder.wait_stopped(Duration::from_secs(5)).await);
    let seeder_next = seeder_http_rx.recv().await.unwrap();
    assert_eq!(
        seeder_next.event.as_deref(),
        Some("stopped"),
        "already-complete seeder must never emit completed before stopped"
    );

    udp_task.abort();
    seeder.stop().await;
    client.stop().await;
}

#[tokio::test(start_paused = true)]
async fn test_outbound_ip_filter_blocks_tracker_http_udp_reannounce_and_stopped() {
    let seed_dir = create_default_random_dir_with_torrents(1, 16 * 1024, Some("rqbit_filt_tr"));
    let torrent = create_torrent(
        seed_dir.path(),
        crate::CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = torrent.as_bytes().unwrap();

    let blocked_udp = TokioUdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let blocked_udp_addr = blocked_udp.local_addr().unwrap();

    let (http_tx, mut http_rx) = mpsc::unbounded_channel();
    let mock_http = Arc::new(MockTrackerHttpClient {
        peers: Vec::new(),
        interval: 300,
        min_interval: Some(15),
        tx: http_tx,
        hang_on_stopped: None,
        stopped_arrived: Mutex::new(None),
    });

    let out_dir = TempDir::with_prefix("rqbit_filt_out").unwrap();
    let session = Session::new_with_opts(
        out_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            http_client: Some(mock_http),
            outbound_ip_filter: Some(Arc::new(|ip| !ip.is_loopback())),
            trackers: HashSet::from([
                "http://filtered-http.invalid/announce".parse().unwrap(),
                format!("udp://127.0.0.1:{}/announce", blocked_udp_addr.port())
                    .parse()
                    .unwrap(),
                format!("udp://localhost:{}/announce", blocked_udp_addr.port())
                    .parse()
                    .unwrap(),
            ]),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    // HTTP `started` goes through the injected HttpClient.
    let h1 = http_rx.recv().await.unwrap();
    assert_eq!(h1.event.as_deref(), Some("started"));

    // Both loopback UDP trackers (direct IP and `localhost` DNS) fail as Unreachable.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let statuses = handle.trackers();
            let udp_failed = statuses
                .iter()
                .filter(|s| {
                    s.url.scheme() == "udp"
                        && s.state
                            == TrackerState::Failing {
                                reason: TrackerFailureReason::Unreachable,
                            }
                })
                .count();
            if udp_failed == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Reannounce and stop route HTTP through injected HttpClient while UDP stays blocked.
    tokio::time::advance(Duration::from_secs(16)).await;
    assert_eq!(handle.reannounce(), ReannounceResult::Announced);
    let h2 = http_rx.recv().await.unwrap();
    assert_eq!(h2.event, None);

    session.delete(handle.id().into(), false).await.unwrap();
    assert!(session.wait_stopped(Duration::from_secs(5)).await);
    let h3 = http_rx.recv().await.unwrap();
    assert_eq!(h3.event.as_deref(), Some("stopped"));

    // Confirm zero UDP datagrams ever reached the blocked loopback socket.
    let mut recv_buf = [0u8; 32];
    assert!(
        blocked_udp.try_recv_from(&mut recv_buf).is_err(),
        "blocked loopback UDP socket must receive zero datagrams"
    );

    session.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delete_with_hanging_tracker_closes_files_and_close_listener_releases_port() {
    let seed_dir = create_default_random_dir_with_torrents(1, 16 * 1024, Some("rqbit_hang_src"));
    let torrent = create_torrent(
        seed_dir.path(),
        crate::CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = torrent.as_bytes().unwrap();

    let (http_tx, mut http_rx) = mpsc::unbounded_channel();
    let (stopped_tx, stopped_rx) = oneshot::channel();
    let release_stopped = Arc::new(Notify::new());
    let mock_http = Arc::new(MockTrackerHttpClient {
        peers: Vec::new(),
        interval: 300,
        min_interval: Some(30),
        tx: http_tx,
        hang_on_stopped: Some(Arc::clone(&release_stopped)),
        stopped_arrived: Mutex::new(Some(stopped_tx)),
    });

    let out_dir = TempDir::with_prefix("rqbit_hang_out").unwrap();
    let session = Session::new_with_opts(
        out_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            http_client: Some(mock_http),
            trackers: HashSet::from(["http://hanging-tracker.invalid/announce".parse().unwrap()]),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let bound_addr = session.listen_addr().expect("TCP listener bound");
    assert!(
        std::net::TcpListener::bind(bound_addr).is_err(),
        "port should be held by the session listener before close_listener"
    );

    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    // Wait for `started` to be acknowledged so `stopped` will fire on delete.
    let first = http_rx.recv().await.unwrap();
    assert_eq!(first.event.as_deref(), Some("started"));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(
                handle.trackers().first().map(|s| &s.state),
                Some(TrackerState::Working { .. })
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let payload_path = out_dir.path().join("0.data");
    let torrent_id = handle.id();
    let weak_handle = Arc::downgrade(&handle);
    drop(handle);

    // Delete returns immediately even though `stopped` hangs, drops the torrent handle,
    // and removes the payload file.
    tokio::time::timeout(
        Duration::from_secs(2),
        session.delete(torrent_id.into(), true),
    )
    .await
    .expect("delete must not block on hanging stopped announce")
    .unwrap();

    // Confirm `stopped` is actually in flight.
    tokio::time::timeout(Duration::from_secs(2), stopped_rx)
        .await
        .expect("stopped announce did not start")
        .unwrap();

    assert!(
        weak_handle.upgrade().is_none(),
        "in-flight stopped announce must hold zero ManagedTorrent references"
    );
    assert!(
        !payload_path.exists(),
        "payload file should be closed and deleted immediately"
    );
    assert!(
        !session.wait_stopped(Duration::from_millis(25)).await,
        "wait_stopped must report false while stopped is hanging"
    );

    // Release the inbound listener while `stopped` is still hanging: port binds immediately!
    session.close_listener().await;
    let rebound = std::net::TcpListener::bind(bound_addr)
        .expect("bound port must be re-bindable immediately after close_listener");
    drop(rebound);

    // Releasing the hanging tracker lets wait_stopped return true.
    release_stopped.notify_waiters();
    assert!(session.wait_stopped(Duration::from_secs(2)).await);

    // Also verify suppress_stopped_announces drops in-flight stopped immediately.
    let handle2 = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let _ = http_rx.recv().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(
                handle2.trackers().first().map(|s| &s.state),
                Some(TrackerState::Working { .. })
            ) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let id2 = handle2.id();
    drop(handle2);
    session.delete(id2.into(), true).await.unwrap();
    session.suppress_stopped_announces();
    assert!(session.wait_stopped(Duration::from_secs(2)).await);

    session.stop().await;
}

async fn spawn_mock_metadata_peer(
    info_hash: librqbit_core::hash_id::Id20,
    info_bytes: Vec<u8>,
    gate: Option<Arc<Notify>>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let mock_peer = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let mock_peer_addr = mock_peer.local_addr().unwrap();
    let task = tokio::spawn(async move {
        use peer_binary_protocol::{
            Handshake, Message,
            extended::{
                ExtendedMessage,
                handshake::ExtendedHandshake,
                ut_metadata::{UtMetadata, UtMetadataData},
            },
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let Ok((mut stream, _)) = mock_peer.accept().await else {
            return;
        };
        let mut hs_buf = [0u8; 68];
        if stream.read_exact(&mut hs_buf).await.is_err() {
            return;
        }
        let mut peer_id = [0x99u8; 20];
        peer_id[0] = b'-';
        let mut reply_hs = [0u8; 68];
        let hlen = Handshake::new(info_hash, librqbit_core::hash_id::Id20::new(peer_id))
            .serialize_unchecked_len(&mut reply_hs);
        if stream.write_all(&reply_hs[..hlen]).await.is_err() {
            return;
        }

        let info_len = u32::try_from(info_bytes.len()).unwrap();
        let mut ext_hs = ExtendedHandshake::<buffers::ByteBuf<'_>>::new();
        ext_hs.m.ut_metadata = Some(1);
        ext_hs.metadata_size = Some(info_len);
        let mut out = vec![0u8; 4096];
        let n = Message::Extended(ExtendedMessage::Handshake(ext_hs))
            .serialize(&mut out, &|| Default::default())
            .unwrap();
        if stream.write_all(&out[..n]).await.is_err() {
            return;
        }

        let mut client_ut_metadata_id = 1u8;
        let mut len_buf = [0u8; 4];
        for _ in 0..4 {
            if stream.read_exact(&mut len_buf).await.is_err() {
                return;
            }
            let frame_len = u32::from_be_bytes(len_buf) as usize;
            let mut frame = vec![0u8; 4 + frame_len];
            frame[..4].copy_from_slice(&len_buf);
            if frame_len > 0 && stream.read_exact(&mut frame[4..]).await.is_err() {
                return;
            }
            if let Ok((Message::Extended(ExtendedMessage::Handshake(client_hs)), _)) =
                Message::deserialize(&frame, &[])
                && let Some(id) = client_hs.m.ut_metadata
            {
                client_ut_metadata_id = id;
                break;
            }
        }

        if let Some(gate) = gate {
            gate.notified().await;
        }

        let ext_ids = peer_binary_protocol::extended::PeerExtendedMessageIds {
            ut_metadata: Some(client_ut_metadata_id),
            ..Default::default()
        };
        let data_msg = Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(
            UtMetadataData::from_bytes(0, info_len, info_bytes.as_slice().into()),
        )));
        let mut data_out = vec![0u8; 32 * 1024];
        let n = data_msg.serialize(&mut data_out, &|| ext_ids).unwrap();
        let _ = stream.write_all(&data_out[..n]).await;
        let mut drain = [0u8; 64];
        while matches!(stream.read(&mut drain).await, Ok(n) if n > 0) {}
    });
    (mock_peer_addr, task)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_magnet_resolved_private_drops_added_trackers() {
    let seed_dir = create_default_random_dir_with_torrents(1, 16 * 1024, Some("rqbit_priv_src"));
    let created = create_torrent(
        &seed_dir.path().join("0.data"),
        crate::CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();

    // Build a valid private=1 torrent from the generated info dict.
    let raw_bytes = created.as_bytes().unwrap();
    let parsed = librqbit_core::torrent_metainfo::torrent_from_bytes(&raw_bytes).unwrap();
    let info = parsed.info.data;
    #[derive(Serialize)]
    struct PrivateInfo<'a> {
        length: u64,
        name: buffers::ByteBuf<'a>,
        #[serde(rename = "piece length")]
        piece_length: u32,
        pieces: buffers::ByteBuf<'a>,
        private: u8,
    }
    #[derive(Serialize)]
    struct PrivateTorrent<'a> {
        announce: &'a str,
        info: PrivateInfo<'a>,
    }
    let mut private_bytes = Vec::new();
    bencode_serialize_to_writer(
        &PrivateTorrent {
            announce: "http://torrent-origin.invalid/announce",
            info: PrivateInfo {
                length: info.length.unwrap(),
                name: info.name.unwrap(),
                piece_length: info.piece_length,
                pieces: info.pieces,
                private: 1,
            },
        },
        &mut private_bytes,
    )
    .unwrap();
    let private_bytes: bytes::Bytes = private_bytes.into();
    let private_meta = librqbit_core::torrent_metainfo::torrent_from_bytes(&private_bytes).unwrap();
    let info_hash = private_meta.info_hash;
    let info_bytes = private_meta.info.raw_bytes.0.to_vec();

    // Minimal BEP 9 mock peer serving `info_bytes` (with `private=1`), gated until
    // the added tracker has acknowledged `started` so the drop + `stopped` transition
    // is asserted deterministically without races.
    let release_metadata = Arc::new(Notify::new());
    let (mock_peer_addr, mock_peer_task) =
        spawn_mock_metadata_peer(info_hash, info_bytes, Some(Arc::clone(&release_metadata))).await;

    let (client_http_tx, mut client_http_rx) = mpsc::unbounded_channel();
    let client_dir = TempDir::with_prefix("rqbit_priv_out").unwrap();
    let client = Session::new_with_opts(
        client_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            http_client: Some(Arc::new(MockTrackerHttpClient {
                peers: Vec::new(),
                interval: 300,
                min_interval: None,
                tx: client_http_tx,
                hang_on_stopped: None,
                stopped_arrived: Mutex::new(None),
            })),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let magnet = format!(
        "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2Ftorrent-origin.invalid%2Fannounce",
        info_hash.as_string()
    );
    let client_for_add = Arc::clone(&client);
    let add_task = tokio::spawn(async move {
        client_for_add
            .add_torrent(
                AddTorrent::from_url(magnet),
                Some(AddTorrentOptions {
                    overwrite: true,
                    initial_peers: Some(vec![mock_peer_addr]),
                    trackers: Some(vec!["http://added-tracker.invalid/announce".to_owned()]),
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap()
    });

    // Wait until both torrent-origin and added tracker have received `started` (with non-zero
    // unknown `left`), then let the mock peer deliver private=1 metadata.
    let mut saw_added_started = false;
    let mut saw_torrent_started = false;
    while !(saw_added_started && saw_torrent_started) {
        let req = tokio::time::timeout(Duration::from_secs(3), client_http_rx.recv())
            .await
            .expect("timed out waiting for magnet started announces")
            .unwrap();
        assert_eq!(req.event.as_deref(), Some("started"));
        assert_eq!(
            req.left,
            Some(tracker_comms::UNKNOWN_LEFT_BYTES),
            "unresolved magnet must report non-zero unknown left"
        );
        if req.host == "added-tracker.invalid" {
            saw_added_started = true;
        } else if req.host == "torrent-origin.invalid" {
            saw_torrent_started = true;
        }
    }
    // Wait until the driver loop has actually recorded `Working` (and `started_acked`)
    // for both trackers before releasing the mock peer to deliver private=1 metadata.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(statuses) = client.resolving_tracker_statuses(info_hash)
                && statuses.len() == 2
                && statuses
                    .iter()
                    .all(|s| matches!(s.state, TrackerState::Working { .. }))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for resolving trackers to record started ack");
    release_metadata.notify_one();

    let handle = tokio::time::timeout(Duration::from_secs(5), add_task)
        .await
        .expect("magnet add_torrent timed out")
        .unwrap();

    // Metadata revealed private=1: added tracker was dropped, only torrent-origin remains,
    // and further attempts to add trackers are refused with PrivateTorrent.
    let statuses = handle.trackers();
    assert_eq!(statuses.len(), 1);
    assert_eq!(
        statuses[0].url.as_str(),
        "http://torrent-origin.invalid/announce"
    );
    assert_eq!(statuses[0].origin, TrackerOrigin::Torrent);
    assert_eq!(
        handle.set_added_trackers(["http://other.invalid/announce".parse().unwrap()]),
        Err(SetTrackersError::PrivateTorrent)
    );

    assert!(client.wait_stopped(Duration::from_secs(2)).await);
    let stopped_req = tokio::time::timeout(Duration::from_secs(2), client_http_rx.recv())
        .await
        .expect("dropped added tracker must receive stopped")
        .unwrap();
    assert_eq!(stopped_req.host, "added-tracker.invalid");
    assert_eq!(stopped_req.event.as_deref(), Some("stopped"));

    mock_peer_task.abort();
    client.stop().await;
}

#[tokio::test(start_paused = true)]
async fn test_partial_files_left_and_whole_torrent_completed_once() {
    let seed_dir = create_default_random_dir_with_torrents(2, 16 * 1024, Some("rqbit_part_seed"));
    let torrent = create_torrent(
        seed_dir.path(),
        crate::CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = torrent.as_bytes().unwrap();

    let (seeder_tx, _) = mpsc::unbounded_channel();
    let seeder = Session::new_with_opts(
        seed_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            disable_trackers: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            http_client: Some(Arc::new(MockTrackerHttpClient {
                peers: Vec::new(),
                interval: 300,
                min_interval: None,
                tx: seeder_tx,
                hang_on_stopped: None,
                stopped_arrived: Mutex::new(None),
            })),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let _seeder_handle = seeder
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let seeder_addr = seeder.listen_addr().unwrap();

    let (http_tx, mut http_rx) = mpsc::unbounded_channel();
    let client_dir = TempDir::with_prefix("rqbit_part_out").unwrap();
    let client = Session::new_with_opts(
        client_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            http_client: Some(Arc::new(MockTrackerHttpClient {
                peers: Vec::new(),
                interval: 300,
                min_interval: Some(10),
                tx: http_tx,
                hang_on_stopped: None,
                stopped_arrived: Mutex::new(None),
            })),
            trackers: HashSet::from(["http://partial.invalid/announce".parse().unwrap()]),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Select only file 0 out of 2 (16 KiB selected, 32 KiB whole torrent).
    let handle = client
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                only_files: Some(vec![0]),
                initial_peers: Some(vec![seeder_addr]),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    let started = http_rx.recv().await.unwrap();
    assert_eq!(started.event.as_deref(), Some("started"));
    assert_eq!(started.left, Some(32 * 1024));
    assert_eq!(started.downloaded, Some(0));

    // Wait for file 0 to finish; whole torrent is still incomplete so `completed` must NOT fire
    // and `left` must still equal the unselected 16 KiB.
    tokio::time::timeout(Duration::from_secs(10), handle.wait_until_completed())
        .await
        .unwrap()
        .unwrap();
    tokio::task::yield_now().await;
    assert!(
        http_rx.try_recv().is_err(),
        "finishing partial selection must not emit completed"
    );

    tokio::time::advance(Duration::from_secs(11)).await;
    assert_eq!(handle.reannounce(), ReannounceResult::Announced);
    let partial_announce = http_rx.recv().await.unwrap();
    assert_eq!(partial_announce.event, None);
    assert_eq!(partial_announce.left, Some(16 * 1024));
    assert_eq!(partial_announce.downloaded, Some(16 * 1024));

    // Now select both files and finish file 1: whole torrent completes -> `completed` fires once!
    client
        .update_only_files(&handle, &HashSet::from([0, 1]))
        .await
        .unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(10), http_rx.recv())
        .await
        .expect("whole-torrent completion must emit completed")
        .unwrap();
    assert_eq!(completed.event.as_deref(), Some("completed"));
    assert_eq!(completed.left, Some(0));
    assert_eq!(completed.downloaded, Some(32 * 1024));

    seeder.stop().await;
    client.stop().await;
}

#[tokio::test(start_paused = true)]
async fn test_failed_initial_check_and_dropped_magnet_stop_announcer() {
    let seed_dir = create_default_random_dir_with_torrents(1, 16 * 1024, Some("rqbit_err_src"));
    let created = create_torrent(
        &seed_dir.path().join("0.data"),
        crate::CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let raw_bytes = created.as_bytes().unwrap();
    let parsed = librqbit_core::torrent_metainfo::torrent_from_bytes(&raw_bytes).unwrap();
    let info_hash = parsed.info_hash;
    let info_bytes = parsed.info.raw_bytes.0.to_vec();

    // Part 1: Dropping an in-flight magnet `add_torrent` future stops its announcer immediately.
    let (drop_tx, mut drop_rx) = mpsc::unbounded_channel();
    let out_dir = TempDir::with_prefix("rqbit_err_out").unwrap();
    let session = Session::new_with_opts(
        out_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            http_client: Some(Arc::new(MockTrackerHttpClient {
                peers: Vec::new(),
                interval: 10,
                min_interval: None,
                tx: drop_tx,
                hang_on_stopped: None,
                stopped_arrived: Mutex::new(None),
            })),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let magnet_drop = format!(
        "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2Fdropped-magnet.invalid%2Fannounce",
        info_hash.as_string()
    );
    {
        let mut add_fut =
            std::pin::pin!(session.add_torrent(AddTorrent::from_url(magnet_drop), None));
        let started = tokio::select! {
            _ = &mut add_fut => panic!("magnet without peers should not resolve"),
            req = drop_rx.recv() => req.unwrap(),
        };
        assert_eq!(started.event.as_deref(), Some("started"));
        // Poll until the driver loop has actually recorded `Working` (`started_acked`)
        // before dropping `add_fut`.
        let wait_acked = async {
            loop {
                if let Some(statuses) = session.resolving_tracker_statuses(info_hash)
                    && statuses
                        .iter()
                        .any(|s| matches!(s.state, TrackerState::Working { .. }))
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::select! {
                _ = &mut add_fut => panic!("magnet without peers should not resolve"),
                _ = wait_acked => {}
            }
        })
        .await
        .expect("timed out waiting for resolving magnet tracker to ack started");
    }
    assert!(session.wait_stopped(Duration::from_secs(2)).await);
    let stopped_on_drop = drop_rx.recv().await.unwrap();
    assert_eq!(stopped_on_drop.event.as_deref(), Some("stopped"));

    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    assert!(
        drop_rx.try_recv().is_err(),
        "dropped magnet future must leave no announcer running"
    );

    // Part 2: Magnet resolves, then `create_and_init` fails (overwrite=false with pre-existing file)
    // -> `AnnouncerGuard` stops announcer and leaves zero further announces.
    std::fs::write(out_dir.path().join("0.data"), vec![0u8; 16 * 1024]).unwrap();
    let (mock_peer_addr, mock_peer_task) =
        spawn_mock_metadata_peer(info_hash, info_bytes.clone(), None).await;

    let magnet_create_fail = format!(
        "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2Fcreate-fail.invalid%2Fannounce",
        info_hash.as_string()
    );
    let create_err = session
        .add_torrent(
            AddTorrent::from_url(magnet_create_fail),
            Some(AddTorrentOptions {
                overwrite: false,
                initial_peers: Some(vec![mock_peer_addr]),
                ..Default::default()
            }),
        )
        .await;
    assert!(
        create_err.is_err(),
        "expected create_and_init to fail when file exists and overwrite=false"
    );
    assert!(session.wait_stopped(Duration::from_secs(2)).await);
    while drop_rx.try_recv().is_ok() {}
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    assert!(
        drop_rx.try_recv().is_err(),
        "failed create_and_init after magnet resolution must leave no announcer running"
    );
    mock_peer_task.abort();

    // Part 3: Magnet resolves and `create_and_init` succeeds, then `Initializing::check()` fails
    // -> enters Error state, stops announcer, and `delete()` leaves zero further announces.
    #[derive(Clone, Copy)]
    struct FailingCheckStorage;
    impl crate::storage::TorrentStorage for FailingCheckStorage {
        fn init(
            &mut self,
            _shared: &crate::ManagedTorrentShared,
            _metadata: &crate::TorrentMetadata,
        ) -> anyhow::Result<()> {
            Ok(())
        }
        fn pread_exact(
            &self,
            _file_id: usize,
            _offset: u64,
            _buf: &mut [u8],
        ) -> anyhow::Result<()> {
            anyhow::bail!("simulated disk read failure during initial check")
        }
        fn pwrite_all(&self, _file_id: usize, _offset: u64, _buf: &[u8]) -> anyhow::Result<()> {
            Ok(())
        }
        fn remove_file(&self, _file_id: usize, _filename: &std::path::Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn remove_directory_if_empty(&self, _path: &std::path::Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
            anyhow::bail!("simulated check failure")
        }
        fn take(&self) -> anyhow::Result<Box<dyn crate::storage::TorrentStorage>> {
            anyhow::bail!("simulated initial check failure")
        }
    }
    #[derive(Clone, Copy)]
    struct FailingCheckStorageFactory;
    impl crate::storage::StorageFactory for FailingCheckStorageFactory {
        type Storage = FailingCheckStorage;
        fn create(
            &self,
            _shared: &crate::ManagedTorrentShared,
            _metadata: &crate::TorrentMetadata,
        ) -> anyhow::Result<Self::Storage> {
            Ok(FailingCheckStorage)
        }
        fn clone_box(&self) -> crate::storage::BoxStorageFactory {
            crate::storage::StorageFactoryExt::boxed(*self)
        }
    }

    let (mock_peer_addr2, mock_peer_task2) =
        spawn_mock_metadata_peer(info_hash, info_bytes, None).await;
    let magnet_check_fail = format!(
        "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2Fcheck-fail.invalid%2Fannounce",
        info_hash.as_string()
    );
    let handle = session
        .add_torrent(
            AddTorrent::from_url(magnet_check_fail),
            Some(AddTorrentOptions {
                overwrite: true,
                initial_peers: Some(vec![mock_peer_addr2]),
                storage_factory: Some(crate::storage::StorageFactoryExt::boxed(
                    FailingCheckStorageFactory,
                )),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    assert!(
        handle.wait_until_initialized().await.is_err(),
        "expected initial check to fail and enter Error state"
    );
    session.delete(handle.id().into(), false).await.unwrap();
    assert!(session.wait_stopped(Duration::from_secs(2)).await);
    while drop_rx.try_recv().is_ok() {}

    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::task::yield_now().await;
    assert!(
        drop_rx.try_recv().is_err(),
        "failed initial check + delete must leave no announcer running"
    );

    mock_peer_task2.abort();
    session.stop().await;
}

#[tokio::test(start_paused = true)]
async fn test_delete_immediately_after_wait_until_completed_sends_completed_then_stopped() {
    let seed_dir = create_default_random_dir_with_torrents(1, 16 * 1024, Some("rqbit_del_seed"));
    let torrent = create_torrent(
        seed_dir.path(),
        crate::CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = torrent.as_bytes().unwrap();

    let (seeder_tx, _) = mpsc::unbounded_channel();
    let seeder = Session::new_with_opts(
        seed_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            disable_trackers: true,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            http_client: Some(Arc::new(MockTrackerHttpClient {
                peers: Vec::new(),
                interval: 300,
                min_interval: None,
                tx: seeder_tx,
                hang_on_stopped: None,
                stopped_arrived: Mutex::new(None),
            })),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let _seeder_handle = seeder
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    let seeder_v4 = match seeder.listen_addr().unwrap() {
        SocketAddr::V4(addr) => addr,
        SocketAddr::V6(_) => unreachable!("seeder bound to IPv4 localhost"),
    };

    let (http_tx, mut http_rx) = mpsc::unbounded_channel();
    let client_dir = TempDir::with_prefix("rqbit_del_out").unwrap();
    let client = Session::new_with_opts(
        client_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            http_client: Some(Arc::new(MockTrackerHttpClient {
                // Deliver the seeder via the `started` response so `started_acked` is guaranteed
                // before any piece can arrive — no race and no poll loop.
                peers: vec![seeder_v4],
                interval: 300,
                min_interval: None,
                tx: http_tx,
                hang_on_stopped: None,
                stopped_arrived: Mutex::new(None),
            })),
            trackers: HashSet::from(["http://delete-after-complete.invalid/announce"
                .parse()
                .unwrap()]),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let handle = client
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    let started = tokio::time::timeout(Duration::from_secs(10), http_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(started.event.as_deref(), Some("started"));

    // Immediately delete as soon as `wait_until_completed` resolves (Pulli's non-seeding path).
    tokio::time::timeout(Duration::from_secs(10), handle.wait_until_completed())
        .await
        .unwrap()
        .unwrap();
    client.delete(handle.id().into(), false).await.unwrap();
    assert!(client.wait_stopped(Duration::from_secs(2)).await);

    let completed = tokio::time::timeout(Duration::from_secs(5), http_rx.recv())
        .await
        .expect("expected completed announce after immediate delete")
        .unwrap();
    assert_eq!(completed.event.as_deref(), Some("completed"));
    assert_eq!(completed.left, Some(0));

    let stopped = tokio::time::timeout(Duration::from_secs(5), http_rx.recv())
        .await
        .expect("expected stopped announce after completed")
        .unwrap();
    assert_eq!(stopped.event.as_deref(), Some("stopped"));
    assert_eq!(stopped.left, Some(0));
    assert!(
        http_rx.try_recv().is_err(),
        "expected exactly started, completed, stopped"
    );

    seeder.stop().await;
    client.stop().await;
}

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

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, CustomNetworkConfigError,
    CustomNetworkOptions, DhtSessionConfig, ListenerMode, ListenerOptions,
    OutboundIpFilterConfigError, Session, SessionOptions, SessionPersistenceConfig, create_torrent,
    spawn_utils::BlockingSpawner, tests::test_util::create_default_random_dir_with_torrents,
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

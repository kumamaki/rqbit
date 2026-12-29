use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroU32,
    sync::Arc,
    time::Duration,
};

use bencode::{ByteBufOwned, bencode_serialize_to_writer};
use buffers::ByteBuf;
use librqbit_core::{
    hash_id::Id20,
    http::{HttpClient, HttpResponse},
    network::BoxFuture,
};
use peer_binary_protocol::{
    Handshake, Message, Piece, Request,
    extended::{
        ExtendedMessage, PeerExtendedMessageIds,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
        ut_pex::UtPex,
    },
};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket as TokioUdpSocket},
    sync::mpsc,
    time::timeout,
};

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionKind, CreateTorrentOptions, DhtSessionConfig,
    FilePriority, ListenerMode, ListenerOptions, PeerConnectionOptions, PeerSource, PieceOrder,
    PieceSnapshot, RateLimitSource, Session, SessionOptions, SwarmSnapshot, create_torrent,
    spawn_utils::BlockingSpawner, tests::test_util::create_default_random_dir_with_torrents,
    torrent_state::ManagedTorrentHandle,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);
const PIECE_LEN: u32 = 16 * 1024;

#[derive(Debug, Default)]
struct StubHttpClient;

impl HttpClient for StubHttpClient {
    fn get<'a>(&'a self, _url: &'a str) -> BoxFuture<'a, io::Result<HttpResponse>> {
        Box::pin(async { Err(io::Error::other("stub http client")) })
    }
}

/// Local HTTP tracker stub that always responds with one compact IPv4 peer.
#[derive(Debug)]
struct StaticPeerTrackerHttpClient {
    peer_addr: SocketAddr,
}

impl HttpClient for StaticPeerTrackerHttpClient {
    fn get<'a>(&'a self, _url: &'a str) -> BoxFuture<'a, io::Result<HttpResponse>> {
        let SocketAddr::V4(v4) = self.peer_addr else {
            panic!("expected IPv4 peer addr");
        };
        let mut compact = Vec::with_capacity(6);
        compact.extend_from_slice(&v4.ip().octets());
        compact.extend_from_slice(&v4.port().to_be_bytes());

        #[derive(Serialize)]
        struct TrackerResp<'a> {
            interval: u32,
            peers: ByteBuf<'a>,
        }
        let mut body = Vec::new();
        bencode_serialize_to_writer(
            &TrackerResp {
                interval: 600,
                peers: ByteBuf(&compact),
            },
            &mut body,
        )
        .unwrap();

        Box::pin(async move {
            Ok(HttpResponse {
                status: 200,
                body: body.into(),
            })
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ScriptedEvent {
    Connected,
    ExtendedHandshake,
    Interested,
    Request(u32),
    Cancel(u32),
    Have(u32),
    PieceReceived(u32),
    Disconnected,
}

enum ScriptedCommand {
    Unchoke,
    Choke,
    Interested,
    NotInterested,
    Piece { index: u32, corrupt: bool },
    Chunk { index: u32, begin: u32, len: u32 },
    Request { index: u32, len: u32 },
    Cancel { index: u32, len: u32 },
    Pex { added: Vec<SocketAddr> },
    Close,
}

async fn read_bt_frame(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let frame_len = u32::from_be_bytes(len_buf) as usize;
    let mut frame = vec![0u8; 4 + frame_len];
    frame[..4].copy_from_slice(&len_buf);
    if frame_len > 0 {
        stream.read_exact(&mut frame[4..]).await?;
    }
    Ok(frame)
}

async fn write_bt_message(
    stream: &mut TcpStream,
    msg: &Message<'_>,
    ext_ids: PeerExtendedMessageIds,
) -> io::Result<()> {
    let mut buf = vec![0u8; 32 * 1024];
    let n = msg
        .serialize(&mut buf, &|| ext_ids)
        .map_err(|err| io::Error::other(err.to_string()))?;
    stream.write_all(&buf[..n]).await
}

struct ScriptedPeerConfig {
    info_hash: Id20,
    peer_id_byte: u8,
    client_name: Option<String>,
    bitfield: Vec<u8>,
    piece_data: Arc<Vec<Vec<u8>>>,
    metadata_info_bytes: Option<Vec<u8>>,
}

async fn spawn_scripted_peer(
    cfg: ScriptedPeerConfig,
) -> (
    SocketAddr,
    mpsc::UnboundedSender<ScriptedCommand>,
    mpsc::UnboundedReceiver<ScriptedEvent>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
    let (event_tx, event_rx) = mpsc::unbounded_channel();

    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut hs_buf = [0u8; 68];
            if stream.read_exact(&mut hs_buf).await.is_err() {
                continue;
            }
            let mut peer_id = [cfg.peer_id_byte; 20];
            peer_id[0] = b'-';
            let mut reply_hs = [0u8; 68];
            let hlen = Handshake::new(cfg.info_hash, Id20::new(peer_id))
                .serialize_unchecked_len(&mut reply_hs);
            if stream.write_all(&reply_hs[..hlen]).await.is_err() {
                continue;
            }

            let mut ext_hs = ExtendedHandshake::<ByteBuf<'_>>::new();
            if let Some(ref name) = cfg.client_name {
                ext_hs.v = Some(ByteBuf(name.as_bytes()));
            }
            ext_hs.m.ut_pex = Some(2);
            if let Some(ref info_bytes) = cfg.metadata_info_bytes {
                ext_hs.m.ut_metadata = Some(1);
                ext_hs.metadata_size = Some(u32::try_from(info_bytes.len()).unwrap());
            }
            if write_bt_message(
                &mut stream,
                &Message::Extended(ExtendedMessage::Handshake(ext_hs)),
                PeerExtendedMessageIds::default(),
            )
            .await
            .is_err()
            {
                continue;
            }

            if !cfg.bitfield.is_empty()
                && write_bt_message(
                    &mut stream,
                    &Message::Bitfield(ByteBuf(&cfg.bitfield)),
                    PeerExtendedMessageIds::default(),
                )
                .await
                .is_err()
            {
                continue;
            }

            let _ = event_tx.send(ScriptedEvent::Connected);
            let mut client_ext_ids = PeerExtendedMessageIds::default();

            loop {
                tokio::select! {
                    frame = read_bt_frame(&mut stream) => {
                        let Ok(frame) = frame else {
                            break;
                        };
                        if let Ok((msg, _)) = Message::deserialize(&frame, &[]) {
                            match msg {
                                Message::Extended(ExtendedMessage::Handshake(hs)) => {
                                    client_ext_ids.ut_metadata = hs.m.ut_metadata;
                                    client_ext_ids.ut_pex = hs.m.ut_pex;
                                    if let Some(ref info_bytes) = cfg.metadata_info_bytes
                                        && client_ext_ids.ut_metadata.is_some()
                                    {
                                        let len = u32::try_from(info_bytes.len()).unwrap();
                                        let data = Message::Extended(ExtendedMessage::UtMetadata(
                                            UtMetadata::Data(UtMetadataData::from_bytes(
                                                0,
                                                len,
                                                ByteBuf(info_bytes.as_slice()),
                                            )),
                                        ));
                                        let _ = write_bt_message(&mut stream, &data, client_ext_ids)
                                            .await;
                                    }
                                    let _ = event_tx.send(ScriptedEvent::ExtendedHandshake);
                                }
                                Message::Interested => {
                                    let _ = event_tx.send(ScriptedEvent::Interested);
                                }
                                Message::Request(req) => {
                                    let _ = event_tx.send(ScriptedEvent::Request(req.index));
                                }
                                Message::Cancel(req) => {
                                    let _ = event_tx.send(ScriptedEvent::Cancel(req.index));
                                }
                                Message::Have(idx) => {
                                    let _ = event_tx.send(ScriptedEvent::Have(idx));
                                }
                                Message::Piece(p) => {
                                    let _ = event_tx.send(ScriptedEvent::PieceReceived(p.index));
                                }
                                _ => {}
                            }
                        }
                    }
                    cmd = cmd_rx.recv() => {
                        let Some(cmd) = cmd else {
                            return;
                        };
                        let ok = match cmd {
                            ScriptedCommand::Unchoke => {
                                write_bt_message(&mut stream, &Message::Unchoke, client_ext_ids).await.is_ok()
                            }
                            ScriptedCommand::Choke => {
                                write_bt_message(&mut stream, &Message::Choke, client_ext_ids).await.is_ok()
                            }
                            ScriptedCommand::Interested => {
                                write_bt_message(&mut stream, &Message::Interested, client_ext_ids).await.is_ok()
                            }
                            ScriptedCommand::NotInterested => {
                                write_bt_message(&mut stream, &Message::NotInterested, client_ext_ids).await.is_ok()
                            }
                            ScriptedCommand::Piece { index, corrupt } => {
                                let mut data = cfg.piece_data[index as usize].clone();
                                if corrupt {
                                    data[0] ^= 0xff;
                                }
                                let msg = Message::Piece(Piece::from_data(index, 0, &data));
                                write_bt_message(&mut stream, &msg, client_ext_ids).await.is_ok()
                            }
                            ScriptedCommand::Chunk { index, begin, len } => {
                                let slice = &cfg.piece_data[index as usize]
                                    [begin as usize..(begin + len) as usize];
                                let msg = Message::Piece(Piece::from_data(index, begin, slice));
                                write_bt_message(&mut stream, &msg, client_ext_ids).await.is_ok()
                            }
                            ScriptedCommand::Request { index, len } => {
                                let msg = Message::Request(Request { index, begin: 0, length: len });
                                write_bt_message(&mut stream, &msg, client_ext_ids).await.is_ok()
                            }
                            ScriptedCommand::Cancel { index, len } => {
                                let msg = Message::Cancel(Request { index, begin: 0, length: len });
                                write_bt_message(&mut stream, &msg, client_ext_ids).await.is_ok()
                            }
                            ScriptedCommand::Pex { added } => {
                                let pex = UtPex::from_addrs(added.into_iter(), std::iter::empty());
                                let msg =
                                    Message::Extended(ExtendedMessage::UtPex(pex.as_borrowed()));
                                write_bt_message(&mut stream, &msg, client_ext_ids)
                                    .await
                                    .is_ok()
                            }
                            ScriptedCommand::Close => false,
                        };
                        if !ok {
                            break;
                        }
                    }
                }
            }
            let _ = event_tx.send(ScriptedEvent::Disconnected);
        }
    });

    (addr, cmd_tx, event_rx, task)
}

async fn next_event(rx: &mut mpsc::UnboundedReceiver<ScriptedEvent>) -> ScriptedEvent {
    timeout(TEST_TIMEOUT, rx.recv())
        .await
        .expect("timed out waiting for scripted peer event")
        .expect("scripted peer channel closed")
}

async fn wait_for_event(rx: &mut mpsc::UnboundedReceiver<ScriptedEvent>, want: ScriptedEvent) {
    timeout(TEST_TIMEOUT, async {
        loop {
            let ev = rx.recv().await.expect("scripted peer channel closed");
            if ev == want {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for event {want:?}"));
}

async fn wait_for_snapshot(
    handle: &ManagedTorrentHandle,
    label: &str,
    mut pred: impl FnMut(&SwarmSnapshot) -> bool,
) -> SwarmSnapshot {
    timeout(TEST_TIMEOUT, async {
        loop {
            if let Some(snap) = handle.swarm_snapshot() {
                for (idx, p) in snap.pieces.iter().enumerate() {
                    assert!(
                        !(p.have && p.in_flight),
                        "{label}: piece {idx} was both have and in_flight"
                    );
                }
                if pred(&snap) {
                    return snap;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for snapshot condition ({label}); last snapshot = {:?}",
            handle.swarm_snapshot()
        )
    })
}

fn make_bitfield(total_pieces: usize, present: &[usize]) -> Vec<u8> {
    let mut bytes = vec![0u8; total_pieces.div_ceil(8)];
    for &p in present {
        bytes[p / 8] |= 0x80u8 >> (p % 8);
    }
    bytes
}

/// Live end-to-end test sharing one download setup to observe changes in:
/// - `swarm_snapshot()` returning `None` when paused and `Some` when live
/// - Pieces (`have`, `wanted`, `in_flight`, `copies`) and `!(have && in_flight)`
/// - Peers (`addr`, `client_name`, `connection_kind`, `pieces_have`, `is_seeder`,
///   `download_bps` rising > 0 and returning to 0 when idle, `upload_bps`,
///   `downloaded_bytes`, `uploaded_bytes`, `peer_choking`, `am_interested`, `peer_interested`)
/// - `wasted_bytes` from both `LateCanceled` chunk and hash-failed piece (counted once each)
/// - `download_limited` (Torrent and Session) and `upload_limited` (Torrent) from actual waiting
#[tokio::test(flavor = "multi_thread")]
async fn test_swarm_snapshot_live_facts_wasted_and_rate_limits() {
    // 2 files × 2 pieces × 16 KiB = 4 pieces total (file 0: pieces 0..2, file 1: pieces 2..4).
    let src_dir = create_default_random_dir_with_torrents(2, 2 * PIECE_LEN as usize, None);
    let created = create_torrent(
        src_dir.path(),
        CreateTorrentOptions {
            piece_length: Some(PIECE_LEN),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = created.as_bytes().unwrap();
    let info_hash = created.info_hash();
    let validated = created.as_info().info.data.clone().validate().unwrap();
    let mut raw_stream = Vec::new();
    for fi in validated.iter_file_details() {
        let bytes = std::fs::read(src_dir.path().join(fi.filename.to_pathbuf())).unwrap();
        raw_stream.extend_from_slice(&bytes);
    }
    let piece_data: Arc<Vec<Vec<u8>>> = Arc::new(
        raw_stream
            .chunks(PIECE_LEN as usize)
            .map(|c| c.to_vec())
            .collect(),
    );
    assert_eq!(piece_data.len(), 4);

    let full_bf = make_bitfield(4, &[0, 1, 2, 3]);
    let (peer1_addr, peer1_cmd, mut peer1_events, peer1_task) =
        spawn_scripted_peer(ScriptedPeerConfig {
            info_hash,
            peer_id_byte: 0x31,
            client_name: Some("ScriptedPeer/1.0".to_owned()),
            bitfield: full_bf,
            piece_data: Arc::clone(&piece_data),
            metadata_info_bytes: None,
        })
        .await;

    let out_dir = TempDir::new().unwrap();
    let session = Session::new_with_opts(
        out_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            persistence: None,
            listen: None,
            http_client: Some(Arc::new(StubHttpClient)),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // 1. Add paused: swarm_snapshot() must be None while not live.
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                paused: true,
                file_priorities: Some(vec![FilePriority::Normal, FilePriority::Skip]),
                piece_order: PieceOrder::InOrder,
                initial_peers: Some(vec![peer1_addr]),
                disable_trackers: true,
                peer_opts: Some(PeerConnectionOptions {
                    max_request_window: Some(1),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    timeout(TEST_TIMEOUT, handle.wait_until_initialized())
        .await
        .unwrap()
        .unwrap();
    assert!(handle.swarm_snapshot().is_none());

    // 2. Unpause: peer1 connects (choked initially) and sends bitfield + extended handshake.
    session.unpause(&handle).await.unwrap();
    assert_eq!(
        next_event(&mut peer1_events).await,
        ScriptedEvent::Connected
    );
    wait_for_event(&mut peer1_events, ScriptedEvent::Interested).await;

    let snap = wait_for_snapshot(&handle, "initial choked peer", |s| {
        s.peers.len() == 1
            && s.peers[0].client_name.as_deref() == Some("ScriptedPeer/1.0")
            && s.peers[0].pieces_have == 4
            && s.peers[0].am_interested
    })
    .await;
    assert_eq!(
        snap.pieces,
        vec![
            PieceSnapshot {
                have: false,
                wanted: true,
                in_flight: false,
                copies: 1
            },
            PieceSnapshot {
                have: false,
                wanted: true,
                in_flight: false,
                copies: 1
            },
            PieceSnapshot {
                have: false,
                wanted: false,
                in_flight: false,
                copies: 1
            },
            PieceSnapshot {
                have: false,
                wanted: false,
                in_flight: false,
                copies: 1
            },
        ]
    );
    let p1 = &snap.peers[0];
    assert_eq!(p1.addr, peer1_addr);
    assert_eq!(p1.connection_kind, ConnectionKind::Tcp);
    assert!(p1.is_seeder);
    assert_eq!(p1.source, PeerSource::Caller);
    assert!(p1.peer_choking);
    assert!(p1.am_interested);
    assert!(!p1.peer_interested);
    assert_eq!(p1.downloaded_bytes, 0);
    assert_eq!(p1.uploaded_bytes, 0);
    assert_eq!(snap.wasted_bytes, 0);
    assert_eq!(snap.download_limited, None);
    assert_eq!(snap.upload_limited, None);
    assert_eq!(snap.dht_nodes, None);

    // 3. Unchoke -> piece 0 becomes in_flight -> fulfill piece 0 -> have=true, in_flight=false,
    //    downloaded_bytes & download_bps > 0.
    peer1_cmd.send(ScriptedCommand::Unchoke).unwrap();
    wait_for_event(&mut peer1_events, ScriptedEvent::Request(0)).await;

    let snap = wait_for_snapshot(&handle, "piece 0 in flight", |s| {
        s.pieces[0].in_flight && !s.peers[0].peer_choking
    })
    .await;
    assert!(!snap.pieces[0].have);
    assert!(!snap.peers[0].peer_choking);

    peer1_cmd
        .send(ScriptedCommand::Piece {
            index: 0,
            corrupt: false,
        })
        .unwrap();
    wait_for_event(&mut peer1_events, ScriptedEvent::Request(1)).await;

    let snap = wait_for_snapshot(&handle, "piece 0 verified and download_bps > 0", |s| {
        s.pieces[0].have
            && !s.pieces[0].in_flight
            && s.peers[0].downloaded_bytes >= u64::from(PIECE_LEN)
            && s.peers[0].download_bps > 0
    })
    .await;
    assert_eq!(snap.wasted_bytes, 0);

    // 4. Skip file 0 while piece 1 is in flight -> Cancel(1) -> peer sends LateCanceled piece 1
    //    -> wasted_bytes increments by exactly PIECE_LEN.
    session
        .set_file_priorities(&handle, vec![FilePriority::Skip, FilePriority::Normal])
        .await
        .unwrap();
    wait_for_event(&mut peer1_events, ScriptedEvent::Cancel(1)).await;
    peer1_cmd
        .send(ScriptedCommand::Piece {
            index: 1,
            corrupt: false,
        })
        .unwrap();
    wait_for_event(&mut peer1_events, ScriptedEvent::Request(2)).await;

    let snap = wait_for_snapshot(&handle, "late canceled chunk wasted", |s| {
        s.wasted_bytes == u64::from(PIECE_LEN)
    })
    .await;
    assert!(!snap.pieces[1].wanted);
    assert!(snap.pieces[2].wanted);

    // 5. Torrent download rate limit (< 1 block): blocks next request -> download_limited == Torrent,
    //    then lifting the cap unblocks Request(3) immediately.
    handle.ratelimits().set_download_bps(NonZeroU32::new(8_192));
    peer1_cmd
        .send(ScriptedCommand::Piece {
            index: 2,
            corrupt: false,
        })
        .unwrap();

    wait_for_snapshot(&handle, "torrent download limited", |s| {
        s.download_limited == Some(RateLimitSource::Torrent)
    })
    .await;

    handle.ratelimits().set_download_bps(None);
    wait_for_event(&mut peer1_events, ScriptedEvent::Request(3)).await;

    // 6. Session download rate limit (< 1 block): raise file 0, fulfill piece 3 -> blocks on
    //    session limiter -> download_limited == Session, then lift cap -> Request(1).
    session
        .set_file_priorities(&handle, vec![FilePriority::Normal, FilePriority::Normal])
        .await
        .unwrap();
    session.ratelimits.set_download_bps(NonZeroU32::new(8_192));
    peer1_cmd
        .send(ScriptedCommand::Piece {
            index: 3,
            corrupt: false,
        })
        .unwrap();

    wait_for_snapshot(&handle, "session download limited", |s| {
        s.download_limited == Some(RateLimitSource::Session)
    })
    .await;

    session.ratelimits.set_download_bps(None);
    wait_for_event(&mut peer1_events, ScriptedEvent::Request(1)).await;

    // 7. Upload at 1 B/s + upload cancel (active & queued) + upload_limited + peer_interested + peer_choking.
    //    Request pieces 0 (active wait at 1 B/s) and 2 (queued), cancel both, request piece 3,
    //    then lift cap: only piece 3 may be sent (cancelled 0 and 2 must NOT be sent).
    handle.ratelimits().set_upload_bps(NonZeroU32::new(1));
    peer1_cmd.send(ScriptedCommand::Interested).unwrap();
    peer1_cmd
        .send(ScriptedCommand::Request {
            index: 0,
            len: PIECE_LEN,
        })
        .unwrap();
    peer1_cmd
        .send(ScriptedCommand::Request {
            index: 2,
            len: PIECE_LEN,
        })
        .unwrap();

    wait_for_snapshot(&handle, "torrent upload limited and peer_interested", |s| {
        s.upload_limited == Some(RateLimitSource::Torrent) && s.peers[0].peer_interested
    })
    .await;

    // Cancel both active piece 0 and queued piece 2, queue piece 3, then send NotInterested
    // as a FIFO wire barrier proving the client processed both cancels before we lift the cap.
    peer1_cmd
        .send(ScriptedCommand::Cancel {
            index: 0,
            len: PIECE_LEN,
        })
        .unwrap();
    peer1_cmd
        .send(ScriptedCommand::Cancel {
            index: 2,
            len: PIECE_LEN,
        })
        .unwrap();
    peer1_cmd
        .send(ScriptedCommand::Request {
            index: 3,
            len: PIECE_LEN,
        })
        .unwrap();
    peer1_cmd.send(ScriptedCommand::NotInterested).unwrap();
    peer1_cmd.send(ScriptedCommand::Choke).unwrap();

    wait_for_snapshot(
        &handle,
        "peer not interested and choking after cancels",
        |s| !s.peers[0].peer_interested && s.peers[0].peer_choking,
    )
    .await;

    handle.ratelimits().set_upload_bps(None);
    // The very first uploaded piece received must be 3 (cancelled 0 and 2 must never arrive).
    let uploaded_piece = timeout(TEST_TIMEOUT, async {
        loop {
            if let ScriptedEvent::PieceReceived(idx) = peer1_events.recv().await.unwrap() {
                return idx;
            }
        }
    })
    .await
    .expect("timed out waiting for non-cancelled uploaded piece 3");
    assert_eq!(
        uploaded_piece, 3,
        "cancelled upload requests 0 and 2 must not be sent after lifting cap"
    );

    wait_for_snapshot(&handle, "upload bytes and speed > 0", |s| {
        s.peers[0].uploaded_bytes >= u64::from(PIECE_LEN) && s.peers[0].upload_bps > 0
    })
    .await;

    // 8. Hash failure waste: peer1 sends corrupt piece 1 -> wasted_bytes grows by exactly PIECE_LEN.
    peer1_cmd
        .send(ScriptedCommand::Piece {
            index: 1,
            corrupt: true,
        })
        .unwrap();
    wait_for_snapshot(&handle, "hash failure wasted bytes", |s| {
        s.wasted_bytes == 2 * u64::from(PIECE_LEN)
    })
    .await;

    peer1_task.abort();
    session.stop().await;
}

/// Verifies Must #2: when a peer sends only part of a multi-chunk piece and then disconnects,
/// releasing that piece counts the discarded chunk bytes in `wasted_bytes`.
#[tokio::test(flavor = "multi_thread")]
async fn test_partial_multichunk_piece_discarded_on_peer_disconnect_counts_as_waste() {
    const MULTI_CHUNK_PIECE: u32 = 32 * 1024; // 2 chunks × 16 KiB per piece
    let src_dir = create_default_random_dir_with_torrents(1, 2 * MULTI_CHUNK_PIECE as usize, None);
    let created = create_torrent(
        src_dir.path(),
        CreateTorrentOptions {
            piece_length: Some(MULTI_CHUNK_PIECE),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = created.as_bytes().unwrap();
    let info_hash = created.info_hash();
    let validated = created.as_info().info.data.clone().validate().unwrap();
    let mut raw_stream = Vec::new();
    for fi in validated.iter_file_details() {
        let bytes = std::fs::read(src_dir.path().join(fi.filename.to_pathbuf())).unwrap();
        raw_stream.extend_from_slice(&bytes);
    }
    let piece_data: Arc<Vec<Vec<u8>>> = Arc::new(
        raw_stream
            .chunks(MULTI_CHUNK_PIECE as usize)
            .map(|c| c.to_vec())
            .collect(),
    );
    assert_eq!(piece_data.len(), 2);

    let full_bf = make_bitfield(2, &[0, 1]);
    let (peer_addr, peer_cmd, mut peer_events, peer_task) =
        spawn_scripted_peer(ScriptedPeerConfig {
            info_hash,
            peer_id_byte: 0x55,
            client_name: None,
            bitfield: full_bf,
            piece_data,
            metadata_info_bytes: None,
        })
        .await;

    let out_dir = TempDir::new().unwrap();
    let session = Session::new_with_opts(
        out_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            persistence: None,
            listen: None,
            http_client: Some(Arc::new(StubHttpClient)),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                piece_order: PieceOrder::InOrder,
                initial_peers: Some(vec![peer_addr]),
                disable_trackers: true,
                peer_opts: Some(PeerConnectionOptions {
                    max_request_window: Some(2),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    assert_eq!(next_event(&mut peer_events).await, ScriptedEvent::Connected);
    peer_cmd.send(ScriptedCommand::Unchoke).unwrap();
    // Wait for both chunk requests of piece 0.
    wait_for_event(&mut peer_events, ScriptedEvent::Request(0)).await;
    wait_for_event(&mut peer_events, ScriptedEvent::Request(0)).await;

    // Send only the first 16 KiB chunk of the 32 KiB piece, followed by Interested as a
    // FIFO wire barrier: on_received_message runs sequentially, so peer_interested == true
    // guarantees write_to_disk + mark_chunk_downloaded have completed before we disconnect.
    peer_cmd
        .send(ScriptedCommand::Chunk {
            index: 0,
            begin: 0,
            len: PIECE_LEN,
        })
        .unwrap();
    peer_cmd.send(ScriptedCommand::Interested).unwrap();
    wait_for_snapshot(&handle, "first chunk written to chunk_status", |s| {
        s.peers.len() == 1
            && s.peers[0].downloaded_bytes == u64::from(PIECE_LEN)
            && s.peers[0].peer_interested
    })
    .await;

    peer_cmd.send(ScriptedCommand::Close).unwrap();
    wait_for_event(&mut peer_events, ScriptedEvent::Disconnected).await;

    let snap = wait_for_snapshot(&handle, "partial piece discarded as wasted_bytes", |s| {
        s.wasted_bytes == u64::from(PIECE_LEN) && !s.pieces[0].in_flight
    })
    .await;
    assert!(!snap.pieces[0].have);
    assert_eq!(snap.wasted_bytes, u64::from(PIECE_LEN));

    peer_task.abort();
    session.stop().await;
}

#[derive(Deserialize)]
struct DhtQuery<'a> {
    t: &'a [u8],
    q: Option<&'a [u8]>,
}

#[derive(Serialize)]
struct DhtReply<R> {
    t: ByteBufOwned,
    y: &'static str,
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

/// Verifies PeerSource tagging across every origin producible in a test:
/// - `Caller` (via `initial_peers`)
/// - `Incoming` (inbound TCP connection to listener)
/// - `PeerExchange` (via `UtPex` from a connected peer) + first-source-wins
/// - `Dht` (via local mock DHT node) + `dht_nodes` reported as `Some`
/// - `Tracker` preserved through magnet metadata resolution (`seen_peers`)
#[tokio::test(flavor = "multi_thread")]
async fn test_peer_source_tags_and_magnet_retention() {
    let src_dir = create_default_random_dir_with_torrents(1, PIECE_LEN as usize, None);
    let created = create_torrent(
        src_dir.path(),
        CreateTorrentOptions {
            piece_length: Some(PIECE_LEN),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = created.as_bytes().unwrap();
    let info_hash = created.info_hash();
    let info_bytes = created.as_info().info.raw_bytes.0.to_vec();
    let piece_data = Arc::new(vec![vec![0u8; PIECE_LEN as usize]]);
    let empty_bf = vec![0u8; 1];

    // Part A: Caller, Incoming, PeerExchange (and first-source-wins), and Dht on one torrent.
    let (caller_addr, caller_cmd, mut caller_events, caller_task) =
        spawn_scripted_peer(ScriptedPeerConfig {
            info_hash,
            peer_id_byte: 0x41,
            client_name: None,
            bitfield: empty_bf.clone(),
            piece_data: Arc::clone(&piece_data),
            metadata_info_bytes: None,
        })
        .await;
    let (pex_addr, _pex_cmd, mut pex_events, pex_task) = spawn_scripted_peer(ScriptedPeerConfig {
        info_hash,
        peer_id_byte: 0x42,
        client_name: None,
        bitfield: empty_bf.clone(),
        piece_data: Arc::clone(&piece_data),
        metadata_info_bytes: None,
    })
    .await;
    let (dht_peer_addr, _dht_peer_cmd, mut dht_peer_events, dht_peer_task) =
        spawn_scripted_peer(ScriptedPeerConfig {
            info_hash,
            peer_id_byte: 0x43,
            client_name: None,
            bitfield: empty_bf.clone(),
            piece_data: Arc::clone(&piece_data),
            metadata_info_bytes: None,
        })
        .await;
    let (dht_node_addr, dht_node_task) = spawn_mock_dht_node(dht_peer_addr).await;

    let out_dir = TempDir::new().unwrap();
    let session = Session::new_with_opts(
        out_dir.path().to_path_buf(),
        SessionOptions {
            dht: Some(DhtSessionConfig {
                bootstrap_addrs: Some(vec![dht_node_addr.to_string()]),
                port: None,
                persistence: None,
            }),
            disable_local_service_discovery: true,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            http_client: Some(Arc::new(StubHttpClient)),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![caller_addr]),
                disable_trackers: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    // Connect an incoming peer to the session listener.
    let listen_addr = session.listen_addr().unwrap();
    let mut incoming_stream = TcpStream::connect(listen_addr).await.unwrap();
    let incoming_local_addr = incoming_stream.local_addr().unwrap();
    let mut inc_peer_id = [0x44u8; 20];
    inc_peer_id[0] = b'-';
    let mut hs_bytes = [0u8; 68];
    let hlen =
        Handshake::new(info_hash, Id20::new(inc_peer_id)).serialize_unchecked_len(&mut hs_bytes);
    incoming_stream.write_all(&hs_bytes[..hlen]).await.unwrap();
    let mut reply_hs = [0u8; 68];
    incoming_stream.read_exact(&mut reply_hs).await.unwrap();
    write_bt_message(
        &mut incoming_stream,
        &Message::Bitfield(ByteBuf(&empty_bf)),
        PeerExtendedMessageIds::default(),
    )
    .await
    .unwrap();

    // Wait for caller peer's extended handshake (so ut_pex id is known), then advertise
    // pex_addr AND incoming_local_addr via PEX.
    wait_for_event(&mut caller_events, ScriptedEvent::ExtendedHandshake).await;
    // Wait until incoming peer is live before sending PEX so first-source-wins is tested deterministically.
    wait_for_snapshot(&handle, "incoming peer live", |s| {
        s.peers.iter().any(|p| p.addr == incoming_local_addr)
    })
    .await;

    caller_cmd
        .send(ScriptedCommand::Pex {
            added: vec![pex_addr, incoming_local_addr],
        })
        .unwrap();

    wait_for_event(&mut pex_events, ScriptedEvent::Connected).await;
    wait_for_event(&mut dht_peer_events, ScriptedEvent::Connected).await;

    let snap = wait_for_snapshot(&handle, "all four live sources present", |s| {
        s.peers.len() == 4 && s.dht_nodes.is_some()
    })
    .await;
    let source_of = |addr: SocketAddr| snap.peers.iter().find(|p| p.addr == addr).map(|p| p.source);
    assert_eq!(source_of(caller_addr), Some(PeerSource::Caller));
    assert_eq!(source_of(incoming_local_addr), Some(PeerSource::Incoming));
    assert_eq!(source_of(pex_addr), Some(PeerSource::PeerExchange));
    assert_eq!(source_of(dht_peer_addr), Some(PeerSource::Dht));
    assert!(snap.dht_nodes.is_some());

    drop(incoming_stream);
    caller_task.abort();
    pex_task.abort();
    dht_peer_task.abort();
    dht_node_task.abort();
    session.stop().await;

    // Part B: Tracker discovery preserved through magnet resolution (`seen_peers`).
    let (tracker_peer_addr, _tracker_peer_cmd, mut tracker_peer_events, tracker_peer_task) =
        spawn_scripted_peer(ScriptedPeerConfig {
            info_hash,
            peer_id_byte: 0x45,
            client_name: None,
            bitfield: empty_bf,
            piece_data,
            metadata_info_bytes: Some(info_bytes),
        })
        .await;

    let out_dir_magnet = TempDir::new().unwrap();
    let magnet_session = Session::new_with_opts(
        out_dir_magnet.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            persistence: None,
            listen: None,
            http_client: Some(Arc::new(StaticPeerTrackerHttpClient {
                peer_addr: tracker_peer_addr,
            })),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let magnet = format!(
        "magnet:?xt=urn:btih:{}&tr=http://mock-tracker.invalid/announce",
        info_hash.as_string()
    );
    let magnet_handle = timeout(
        TEST_TIMEOUT,
        magnet_session.add_torrent(AddTorrent::from_url(magnet), None),
    )
    .await
    .expect("timed out resolving magnet")
    .unwrap()
    .into_handle()
    .unwrap();

    // First connection resolved metadata; second connection is the live torrent peer from seen_peers.
    assert_eq!(
        next_event(&mut tracker_peer_events).await,
        ScriptedEvent::Connected
    );
    let magnet_snap = wait_for_snapshot(&magnet_handle, "magnet tracker peer live", |s| {
        s.peers.iter().any(|p| p.addr == tracker_peer_addr)
    })
    .await;
    assert_eq!(
        magnet_snap
            .peers
            .iter()
            .find(|p| p.addr == tracker_peer_addr)
            .map(|p| p.source),
        Some(PeerSource::Tracker)
    );

    tracker_peer_task.abort();
    magnet_session.stop().await;
}

/// Verifies that our extended handshake advertises `reqq == 512` and that a peer bursting
/// more than 128 upload requests at once receives every single block.
#[tokio::test(flavor = "multi_thread")]
async fn test_upload_queue_advertises_reqq_and_serves_burst_over_128() {
    const BURST_PIECES: usize = 160;
    let src_dir =
        create_default_random_dir_with_torrents(1, BURST_PIECES * PIECE_LEN as usize, None);
    let created = create_torrent(
        src_dir.path(),
        CreateTorrentOptions {
            piece_length: Some(PIECE_LEN),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = created.as_bytes().unwrap();
    let info_hash = created.info_hash();

    let session = Session::new_with_opts(
        src_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            http_client: Some(Arc::new(StubHttpClient)),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                disable_trackers: true,
                output_folder: Some(src_dir.path().to_string_lossy().into_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    timeout(TEST_TIMEOUT, handle.wait_until_completed())
        .await
        .expect("seeder did not finish initial check")
        .unwrap();

    let listen_addr = session.listen_addr().unwrap();
    let mut stream = TcpStream::connect(listen_addr).await.unwrap();
    let mut peer_id = [0x66u8; 20];
    peer_id[0] = b'-';
    let mut hs_bytes = [0u8; 68];
    let hlen = Handshake::new(info_hash, Id20::new(peer_id)).serialize_unchecked_len(&mut hs_bytes);
    stream.write_all(&hs_bytes[..hlen]).await.unwrap();
    let mut reply_hs = [0u8; 68];
    stream.read_exact(&mut reply_hs).await.unwrap();

    // Send our extended handshake + Interested, then read until we see the seeder's
    // extended handshake and Unchoke.
    let ext_hs = ExtendedHandshake::<ByteBuf<'_>>::new();
    write_bt_message(
        &mut stream,
        &Message::Extended(ExtendedMessage::Handshake(ext_hs)),
        PeerExtendedMessageIds::default(),
    )
    .await
    .unwrap();
    write_bt_message(
        &mut stream,
        &Message::Interested,
        PeerExtendedMessageIds::default(),
    )
    .await
    .unwrap();

    let mut advertised_reqq = None;
    let mut unchoked = false;
    timeout(TEST_TIMEOUT, async {
        while advertised_reqq.is_none() || !unchoked {
            let frame = read_bt_frame(&mut stream).await.unwrap();
            if let Ok((msg, _)) = Message::deserialize(&frame, &[]) {
                match msg {
                    Message::Extended(ExtendedMessage::Handshake(hs)) => {
                        advertised_reqq = hs.reqq;
                    }
                    Message::Unchoke => {
                        unchoked = true;
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("timed out waiting for seeder extended handshake and unchoke");
    assert_eq!(advertised_reqq, Some(512));

    // Burst all 160 block requests (> 128) at once before reading any Piece response.
    let mut burst_buf = Vec::with_capacity(BURST_PIECES * 17);
    let mut msg_buf = [0u8; 64];
    for idx in 0..BURST_PIECES {
        let req = Message::Request(Request {
            index: u32::try_from(idx).unwrap(),
            begin: 0,
            length: PIECE_LEN,
        });
        let n = req.serialize(&mut msg_buf, &|| Default::default()).unwrap();
        burst_buf.extend_from_slice(&msg_buf[..n]);
    }
    stream.write_all(&burst_buf).await.unwrap();

    // Every one of the 160 requested blocks must arrive.
    let mut received = std::collections::HashSet::with_capacity(BURST_PIECES);
    timeout(TEST_TIMEOUT, async {
        while received.len() < BURST_PIECES {
            let frame = read_bt_frame(&mut stream).await.unwrap();
            if let Ok((Message::Piece(piece), _)) = Message::deserialize(&frame, &[]) {
                assert_eq!(piece.begin, 0);
                assert_eq!(piece.len(), PIECE_LEN as usize);
                received.insert(piece.index);
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for all {BURST_PIECES} burst blocks; received {}",
            received.len()
        )
    });
    assert_eq!(received.len(), BURST_PIECES);

    drop(stream);
    session.stop().await;
}

async fn make_shared_limit_seeder_and_peer(
    shared: Arc<crate::limits::Limits>,
    pieces: usize,
    peer_id_byte: u8,
    client_name: &str,
) -> (
    TempDir,
    Arc<Session>,
    ManagedTorrentHandle,
    mpsc::UnboundedSender<ScriptedCommand>,
    mpsc::UnboundedReceiver<ScriptedEvent>,
    tokio::task::JoinHandle<()>,
) {
    let src_dir = create_default_random_dir_with_torrents(1, pieces * PIECE_LEN as usize, None);
    let created = create_torrent(
        src_dir.path(),
        CreateTorrentOptions {
            piece_length: Some(PIECE_LEN),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent_bytes = created.as_bytes().unwrap();
    let info_hash = created.info_hash();

    let (peer_addr, peer_cmd, peer_events, peer_task) = spawn_scripted_peer(ScriptedPeerConfig {
        info_hash,
        peer_id_byte,
        client_name: Some(client_name.to_owned()),
        bitfield: vec![0u8; pieces.div_ceil(8)],
        piece_data: Arc::new(Vec::new()),
        metadata_info_bytes: None,
    })
    .await;

    let session = Session::new_with_opts(
        src_dir.path().to_path_buf(),
        SessionOptions {
            dht: None,
            persistence: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            shared_ratelimits: Some(shared),
            http_client: Some(Arc::new(StubHttpClient)),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(src_dir.path().to_string_lossy().into_owned()),
                initial_peers: Some(vec![peer_addr]),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    timeout(TEST_TIMEOUT, handle.wait_until_completed())
        .await
        .unwrap()
        .unwrap();
    (src_dir, session, handle, peer_cmd, peer_events, peer_task)
}

/// Shared `Arc<Limits>` across two independent sessions:
/// - Combined upload across both sessions stays under the shared cap.
/// - Raising the shared cap immediately wakes and speeds up both sessions.
/// - Per-torrent limits still apply on top of the shared cap.
/// - Closing one session while blocked on the shared cap neither holds nor
///   drains the shared limiter for the remaining session.
#[tokio::test(flavor = "multi_thread")]
async fn test_shared_ratelimits_across_sessions_and_teardown() {
    use crate::limits::{Limits, LimitsConfig};
    use std::time::Instant;

    const PIECES: usize = 10;
    const SHARED_SLOW_BPS: u32 = 32 * 1024; // 2 pieces/s combined across both sessions
    const SHARED_FAST_BPS: u32 = 4 * 1024 * 1024;

    let shared = Arc::new(Limits::new(LimitsConfig {
        upload_bps: NonZeroU32::new(SHARED_SLOW_BPS),
        download_bps: None,
    }));

    let (_dir_a, session_a, handle_a, cmd_a, mut events_a, task_a) =
        make_shared_limit_seeder_and_peer(Arc::clone(&shared), PIECES, b'A', "SharedLimitPeer")
            .await;
    let (_dir_b, session_b, _handle_b, cmd_b, mut events_b, task_b) =
        make_shared_limit_seeder_and_peer(Arc::clone(&shared), PIECES, b'B', "SharedLimitPeer")
            .await;

    wait_for_event(&mut events_a, ScriptedEvent::Connected).await;
    wait_for_event(&mut events_b, ScriptedEvent::Connected).await;

    cmd_a.send(ScriptedCommand::Interested).unwrap();
    cmd_b.send(ScriptedCommand::Interested).unwrap();
    for idx in 0..5u32 {
        cmd_a
            .send(ScriptedCommand::Request {
                index: idx,
                len: PIECE_LEN,
            })
            .unwrap();
        cmd_b
            .send(ScriptedCommand::Request {
                index: idx,
                len: PIECE_LEN,
            })
            .unwrap();
    }

    // Drain the initial 1-second burst (2 pieces = 32 KiB) across both sessions,
    // then time the next 4 pieces (64 KiB combined). Under one shared 32 KiB/s
    // bucket, 64 KiB takes ~2.0s; two independent 32 KiB/s buckets would finish
    // in <= 0.6s.
    let mut got_a = 0usize;
    let mut got_b = 0usize;
    let mut post_burst_start: Option<Instant> = None;
    timeout(TEST_TIMEOUT, async {
        while got_a + got_b < 6 {
            tokio::select! {
                Some(ev) = events_a.recv() => {
                    if matches!(ev, ScriptedEvent::PieceReceived(_)) {
                        got_a += 1;
                    }
                }
                Some(ev) = events_b.recv() => {
                    if matches!(ev, ScriptedEvent::PieceReceived(_)) {
                        got_b += 1;
                    }
                }
            }
            if post_burst_start.is_none() && got_a + got_b >= 2 {
                post_burst_start = Some(Instant::now());
            }
        }
    })
    .await
    .expect("timed out receiving initial paced pieces across both sessions");
    let slow_elapsed = post_burst_start.expect("burst drained").elapsed();
    let slow_combined_bps = (4.0 * f64::from(PIECE_LEN)) / slow_elapsed.as_secs_f64();
    assert!(
        slow_elapsed >= Duration::from_millis(1_400),
        "combined 64 KiB across two sessions finished too fast ({slow_elapsed:?}, {slow_combined_bps:.0} B/s) for shared 32 KiB/s cap (a={got_a}, b={got_b})"
    );
    assert!(
        got_a > 0 && got_b > 0,
        "both sessions must transfer under the shared cap (a={got_a}, b={got_b})"
    );

    // Queue 5 more pieces on each peer (10 more total; 14 remaining overall),
    // then raise the shared limit: both sessions must wake and speed up.
    for idx in 5..10u32 {
        cmd_a
            .send(ScriptedCommand::Request {
                index: idx,
                len: PIECE_LEN,
            })
            .unwrap();
        cmd_b
            .send(ScriptedCommand::Request {
                index: idx,
                len: PIECE_LEN,
            })
            .unwrap();
    }
    let remaining_pieces = (2 * PIECES) - (got_a + got_b);
    let fast_start = Instant::now();
    shared.set_upload_bps(NonZeroU32::new(SHARED_FAST_BPS));
    timeout(TEST_TIMEOUT, async {
        while got_a < PIECES || got_b < PIECES {
            tokio::select! {
                Some(ev) = events_a.recv(), if got_a < PIECES => {
                    if matches!(ev, ScriptedEvent::PieceReceived(_)) {
                        got_a += 1;
                    }
                }
                Some(ev) = events_b.recv(), if got_b < PIECES => {
                    if matches!(ev, ScriptedEvent::PieceReceived(_)) {
                        got_b += 1;
                    }
                }
            }
        }
    })
    .await
    .expect("timed out waiting for remaining pieces after raising shared cap");
    let fast_elapsed = fast_start.elapsed();
    let fast_combined_bps =
        (remaining_pieces as f64 * f64::from(PIECE_LEN)) / fast_elapsed.as_secs_f64().max(1e-6);
    assert!(
        fast_combined_bps > slow_combined_bps * 3.0,
        "raising shared cap must speed up both sessions (slow={slow_combined_bps:.0} B/s, fast={fast_combined_bps:.0} B/s, elapsed={fast_elapsed:?})"
    );

    // Per-torrent cap still applies on top of a higher shared cap:
    // throttle handle_a to 1 B/s while handle_b uploads freely under shared 4 MiB/s.
    handle_a.ratelimits().set_upload_bps(NonZeroU32::new(1));
    cmd_a
        .send(ScriptedCommand::Request {
            index: 0,
            len: PIECE_LEN,
        })
        .unwrap();
    cmd_b
        .send(ScriptedCommand::Request {
            index: 0,
            len: PIECE_LEN,
        })
        .unwrap();
    wait_for_event(&mut events_b, ScriptedEvent::PieceReceived(0)).await;
    wait_for_snapshot(
        &handle_a,
        "per-torrent upload cap on top of shared cap",
        |s| s.upload_limited == Some(RateLimitSource::Torrent),
    )
    .await;
    handle_a.ratelimits().set_upload_bps(None);
    wait_for_event(&mut events_a, ScriptedEvent::PieceReceived(0)).await;

    // Closing session_a while blocked on the shared cap must not hold or drain
    // the shared limiter for session_b, WITH THE SHARED CAP LEFT UNCHANGED.
    // At 5,461 B/s (1/3 of a 16 KiB piece per second), Limit::set caps carried
    // tokens to the 1s burst (~5.4 KiB):
    //   - First piece waits ~2.0s.
    //   - Second piece (if A completed and spent 16 KiB) waits another ~3.0s (~5.0s total).
    // When session_a stops mid-wait, it releases the gate without taking tokens,
    // so session_b completes its piece in one wait (~2.0s, well under 3.3s).
    const TEARDOWN_BPS: u32 = PIECE_LEN / 3;
    shared.set_upload_bps(NonZeroU32::new(TEARDOWN_BPS));
    cmd_a
        .send(ScriptedCommand::Request {
            index: 1,
            len: PIECE_LEN,
        })
        .unwrap();
    wait_for_snapshot(&handle_a, "session_a blocked on shared cap", |s| {
        s.upload_limited == Some(RateLimitSource::Session)
    })
    .await;
    let teardown_start = Instant::now();
    cmd_b
        .send(ScriptedCommand::Request {
            index: 1,
            len: PIECE_LEN,
        })
        .unwrap();
    // Give session_b's upload scheduler time to dequeue the request and queue
    // behind session_a on the shared gate.
    tokio::time::sleep(Duration::from_millis(150)).await;
    session_a.stop().await;
    timeout(Duration::from_secs(8), async {
        wait_for_event(&mut events_b, ScriptedEvent::PieceReceived(1)).await;
    })
    .await
    .expect("session_b timed out waiting for piece 1 after session_a stopped");
    let teardown_elapsed = teardown_start.elapsed();
    assert!(
        teardown_elapsed < Duration::from_millis(3_300),
        "session_b took {teardown_elapsed:?} under unchanged {TEARDOWN_BPS} B/s cap after session_a stopped (expected single wait ~2.0s, not two waits ~5.0s)"
    );

    task_a.abort();
    task_b.abort();
    session_b.stop().await;
}

/// Per-torrent, per-direction session-limit bypass (`bypass_session_upload_limit` /
/// `bypass_session_download_limit`) and per-torrent `RateLimitSource::Session`
/// attribution:
/// - Only a torrent actually waiting on the shared cap reports `RateLimitSource::Session`;
///   an idle sibling sharing the same limiter reports `None`.
/// - Switching a torrent to skip the shared cap mid-wait wakes it immediately
///   without taking shared tokens or holding the gate, and stops reporting
///   `RateLimitSource::Session`, while a sibling session stays capped.
/// - Setting bypass at add time skips the shared cap from the first piece.
#[tokio::test(flavor = "multi_thread")]
async fn test_bypass_session_ratelimits_wakes_mid_wait_per_direction() {
    use crate::limits::{Limits, LimitsConfig};

    const PIECES: usize = 3;

    // 1. Upload direction: two sessions on one 1 B/s shared upload cap.
    // First only A requests: A reports Session, idle B reports None.
    // Then B requests too, A switches to skip mid-wait and finishes; B stays capped.
    let shared_up = Arc::new(Limits::new(LimitsConfig {
        upload_bps: NonZeroU32::new(1),
        download_bps: None,
    }));
    let (_dir_a, session_a, handle_a, cmd_a, mut events_a, task_a) =
        make_shared_limit_seeder_and_peer(Arc::clone(&shared_up), PIECES, b'U', "BypassUploadPeer")
            .await;
    let (_dir_b, session_b, handle_b, cmd_b, mut events_b, task_b) =
        make_shared_limit_seeder_and_peer(Arc::clone(&shared_up), PIECES, b'V', "BypassUploadPeer")
            .await;

    wait_for_event(&mut events_a, ScriptedEvent::Connected).await;
    wait_for_event(&mut events_b, ScriptedEvent::Connected).await;

    cmd_a.send(ScriptedCommand::Interested).unwrap();
    for idx in 0..u32::try_from(PIECES).unwrap() {
        cmd_a
            .send(ScriptedCommand::Request {
                index: idx,
                len: PIECE_LEN,
            })
            .unwrap();
    }

    wait_for_snapshot(&handle_a, "upload A waiting on shared 1 B/s cap", |s| {
        s.upload_limited == Some(RateLimitSource::Session)
    })
    .await;
    assert_eq!(
        handle_b
            .swarm_snapshot()
            .expect("live snapshot B")
            .upload_limited,
        None,
        "idle session B must not report RateLimitSource::Session while only A waits on the shared cap"
    );

    // Now B requests too and queues behind A on the shared cap.
    cmd_b.send(ScriptedCommand::Interested).unwrap();
    for idx in 0..u32::try_from(PIECES).unwrap() {
        cmd_b
            .send(ScriptedCommand::Request {
                index: idx,
                len: PIECE_LEN,
            })
            .unwrap();
    }
    wait_for_snapshot(
        &handle_b,
        "upload B queued behind A on shared 1 B/s cap",
        |s| s.upload_limited == Some(RateLimitSource::Session),
    )
    .await;

    handle_a.set_bypass_session_upload_limit(true);
    assert!(handle_a.bypasses_session_upload_limit());
    assert!(!handle_a.bypasses_session_download_limit());
    assert_eq!(
        handle_a
            .swarm_snapshot()
            .expect("live snapshot")
            .upload_limited,
        None,
        "bypassing torrent must stop reporting RateLimitSource::Session immediately"
    );

    timeout(Duration::from_secs(3), async {
        let mut got_a = 0usize;
        while got_a < PIECES {
            if let Some(ScriptedEvent::PieceReceived(_)) = events_a.recv().await {
                got_a += 1;
            }
        }
    })
    .await
    .expect("session A must wake mid-wait and upload all pieces after enabling upload bypass");

    // B must still be held by the 1 B/s shared upload cap with zero pieces delivered.
    wait_for_snapshot(&handle_b, "upload B stays capped on shared 1 B/s", |s| {
        s.upload_limited == Some(RateLimitSource::Session)
    })
    .await;
    assert_eq!(handle_b.stats().uploaded_bytes, 0);

    task_a.abort();
    task_b.abort();
    session_a.stop().await;
    session_b.stop().await;

    // 2. Download direction: two sessions on one 1 B/s shared download cap.
    // A switches to skip mid-wait and finishes; B stays capped; C starts with
    // `bypass_session_download_limit: true` at add time and finishes without waiting.
    let shared_down = Arc::new(Limits::new(LimitsConfig {
        upload_bps: None,
        download_bps: NonZeroU32::new(1),
    }));

    async fn make_downloader_and_seeder(
        shared: Arc<Limits>,
        peer_id_byte: u8,
        bypass_at_add: bool,
    ) -> (
        TempDir,
        TempDir,
        Arc<Session>,
        ManagedTorrentHandle,
        tokio::task::JoinHandle<()>,
    ) {
        let src_dir = create_default_random_dir_with_torrents(1, PIECES * PIECE_LEN as usize, None);
        let payload = std::fs::read(src_dir.path().join("0.data")).unwrap();
        let pieces: Vec<Vec<u8>> = payload
            .chunks(PIECE_LEN as usize)
            .map(|c| c.to_vec())
            .collect();
        let created = create_torrent(
            src_dir.path(),
            CreateTorrentOptions {
                piece_length: Some(PIECE_LEN),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await
        .unwrap();
        let torrent_bytes = created.as_bytes().unwrap();
        let info_hash = created.info_hash();

        let mut bitfield = vec![0u8; PIECES.div_ceil(8)];
        for idx in 0..PIECES {
            bitfield[idx / 8] |= 1 << (7 - (idx % 8));
        }

        let (peer_addr, peer_cmd, mut peer_events, peer_task) =
            spawn_scripted_peer(ScriptedPeerConfig {
                info_hash,
                peer_id_byte,
                client_name: Some("BypassDownloadSeeder".to_owned()),
                bitfield,
                piece_data: Arc::new(pieces),
                metadata_info_bytes: None,
            })
            .await;

        let responder = tokio::spawn(async move {
            let mut unchoked = false;
            while let Some(ev) = peer_events.recv().await {
                match ev {
                    ScriptedEvent::Connected | ScriptedEvent::Interested if !unchoked => {
                        unchoked = true;
                        let _ = peer_cmd.send(ScriptedCommand::Unchoke);
                    }
                    ScriptedEvent::Request(idx) => {
                        let _ = peer_cmd.send(ScriptedCommand::Piece {
                            index: idx,
                            corrupt: false,
                        });
                    }
                    ScriptedEvent::Disconnected => break,
                    _ => {}
                }
            }
            peer_task.abort();
        });

        let out_dir = TempDir::new().unwrap();
        let session = Session::new_with_opts(
            out_dir.path().to_path_buf(),
            SessionOptions {
                dht: None,
                persistence: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                shared_ratelimits: Some(shared),
                http_client: Some(Arc::new(StubHttpClient)),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes),
                Some(AddTorrentOptions {
                    overwrite: true,
                    output_folder: Some(out_dir.path().to_string_lossy().into_owned()),
                    initial_peers: Some(vec![peer_addr]),
                    bypass_session_download_limit: bypass_at_add,
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();
        (src_dir, out_dir, session, handle, responder)
    }

    let (_src_da, _out_da, dl_session_a, dl_handle_a, resp_da) =
        make_downloader_and_seeder(Arc::clone(&shared_down), b'X', false).await;
    let (_src_db, _out_db, dl_session_b, dl_handle_b, resp_db) =
        make_downloader_and_seeder(Arc::clone(&shared_down), b'Y', false).await;

    wait_for_snapshot(
        &dl_handle_a,
        "download A waiting on shared 1 B/s cap",
        |s| s.download_limited == Some(RateLimitSource::Session),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    dl_handle_a.set_bypass_session_download_limit(true);
    assert!(dl_handle_a.bypasses_session_download_limit());
    assert!(!dl_handle_a.bypasses_session_upload_limit());
    assert_eq!(
        dl_handle_a
            .swarm_snapshot()
            .expect("live snapshot")
            .download_limited,
        None,
        "bypassing download torrent must stop reporting RateLimitSource::Session immediately"
    );

    timeout(Duration::from_secs(3), dl_handle_a.wait_until_completed())
        .await
        .expect("download A must wake mid-wait and complete after enabling download bypass")
        .unwrap();

    wait_for_snapshot(
        &dl_handle_b,
        "download B stays capped on shared 1 B/s",
        |s| s.download_limited == Some(RateLimitSource::Session),
    )
    .await;
    assert_eq!(dl_handle_b.stats().progress_bytes, 0);

    // Add-time bypass finishes immediately without ever waiting on the 1 B/s shared cap.
    let (_src_dc, _out_dc, dl_session_c, dl_handle_c, resp_dc) =
        make_downloader_and_seeder(Arc::clone(&shared_down), b'Z', true).await;
    timeout(Duration::from_secs(3), dl_handle_c.wait_until_completed())
        .await
        .expect("download C with add-time bypass must complete immediately")
        .unwrap();

    resp_da.abort();
    resp_db.abort();
    resp_dc.abort();
    dl_session_a.stop().await;
    dl_session_b.stop().await;
    dl_session_c.stop().await;
}

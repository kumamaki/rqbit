use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use buffers::ByteBuf;
use librqbit_core::{
    hash_id::Id20,
    http::{HttpClient, HttpResponse},
    network::BoxFuture,
};
use peer_binary_protocol::{Handshake, Message, Piece};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{Notify, mpsc},
    time::timeout,
};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, FilePriority, PeerConnectionOptions,
    PieceOrder, Session, SessionOptions, create_torrent,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::{FilesystemStorage, FilesystemStorageFactory},
    },
    tests::test_util::create_default_random_dir_with_torrents,
    torrent_state::{ManagedTorrentShared, TorrentMetadata},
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

#[derive(Debug, PartialEq, Eq)]
enum PeerEvent {
    Connected,
    Interested,
    Request(u32),
    Cancel(u32),
    Disconnected,
}

enum PeerCommand {
    Fulfill(u32),
}

async fn read_bt_frame(stream: &mut tokio::net::TcpStream) -> io::Result<Vec<u8>> {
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

async fn write_bt_message(stream: &mut tokio::net::TcpStream, msg: &Message<'_>) -> io::Result<()> {
    let mut buf = vec![0u8; 32 * 1024];
    let n = msg
        .serialize(&mut buf, &|| Default::default())
        .map_err(|err| io::Error::other(err.to_string()))?;
    stream.write_all(&buf[..n]).await
}

async fn spawn_gated_peer(
    info_hash: Id20,
    peer_id_byte: u8,
    bitfield: Vec<u8>,
    unchoke: bool,
    piece_data: Arc<Vec<Vec<u8>>>,
) -> (
    SocketAddr,
    mpsc::UnboundedSender<PeerCommand>,
    mpsc::UnboundedReceiver<PeerEvent>,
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
            let mut peer_id = [peer_id_byte; 20];
            peer_id[0] = b'-';
            let mut reply_hs = [0u8; 68];
            let hlen = Handshake::new(info_hash, Id20::new(peer_id))
                .serialize_unchecked_len(&mut reply_hs);
            if stream.write_all(&reply_hs[..hlen]).await.is_err() {
                continue;
            }

            if write_bt_message(&mut stream, &Message::Bitfield(ByteBuf(&bitfield)))
                .await
                .is_err()
            {
                continue;
            }
            if unchoke
                && write_bt_message(&mut stream, &Message::Unchoke)
                    .await
                    .is_err()
            {
                continue;
            }
            let _ = event_tx.send(PeerEvent::Connected);

            loop {
                tokio::select! {
                    frame = read_bt_frame(&mut stream) => {
                        let Ok(frame) = frame else {
                            break;
                        };
                        if let Ok((msg, _)) = Message::deserialize(&frame, &[]) {
                            match msg {
                                Message::Interested => {
                                    let _ = event_tx.send(PeerEvent::Interested);
                                }
                                Message::Request(req) => {
                                    let _ = event_tx.send(PeerEvent::Request(req.index));
                                }
                                Message::Cancel(req) => {
                                    let _ = event_tx.send(PeerEvent::Cancel(req.index));
                                }
                                _ => {}
                            }
                        }
                    }
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(PeerCommand::Fulfill(piece_idx)) => {
                                let data = &piece_data[piece_idx as usize];
                                let msg = Message::Piece(Piece::from_data(piece_idx, 0, data));
                                if write_bt_message(&mut stream, &msg).await.is_err() {
                                    break;
                                }
                            }
                            None => return,
                        }
                    }
                }
            }
            let _ = event_tx.send(PeerEvent::Disconnected);
        }
    });

    (addr, cmd_tx, event_rx, task)
}

async fn next_event(rx: &mut mpsc::UnboundedReceiver<PeerEvent>) -> PeerEvent {
    timeout(TEST_TIMEOUT, rx.recv())
        .await
        .expect("timed out waiting for peer event")
        .expect("peer event channel closed")
}

async fn expect_request(rx: &mut mpsc::UnboundedReceiver<PeerEvent>, expected_piece: u32) {
    loop {
        match next_event(rx).await {
            PeerEvent::Interested => continue,
            PeerEvent::Request(p) => {
                assert_eq!(p, expected_piece, "unexpected piece requested");
                return;
            }
            other => panic!("expected Request({expected_piece}), got {other:?}"),
        }
    }
}

fn make_bitfield(total_pieces: usize, present: &[usize]) -> Vec<u8> {
    let mut bytes = vec![0u8; total_pieces.div_ceil(8)];
    for &p in present {
        bytes[p / 8] |= 0x80u8 >> (p % 8);
    }
    bytes
}

fn test_session_options() -> SessionOptions {
    SessionOptions {
        dht: None,
        disable_local_service_discovery: true,
        persistence: None,
        listen: None,
        http_client: Some(Arc::new(StubHttpClient)),
        ..Default::default()
    }
}

/// Live end-to-end verification of:
/// 1. `PieceOrder::InOrder` picking first, last, then interior pieces within the
///    highest wanted priority tier.
/// 2. Live `set_file_priorities` cancelling an in-flight piece dropped to `Skip`
///    and immediately switching to a newly raised `High` file without restarting.
/// 3. Live `set_piece_order` switching to `RarestFirst` and picking the rarest piece
///    based on live peer availability.
/// 4. Disconnecting a full seeder when selected files finish, then raising a skipped
///    file to reconnect the seeder and download its remaining pieces cleanly.
#[tokio::test(flavor = "multi_thread")]
async fn test_live_file_priorities_and_piece_order_switching() {
    // 3 files × 4 pieces × 16 KiB = 12 pieces total:
    //   0.data: pieces 0..4
    //   1.data: pieces 4..8
    //   2.data: pieces 8..12
    let src_dir = create_default_random_dir_with_torrents(3, 4 * PIECE_LEN as usize, None);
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

    // Build contiguous piece slices directly from the generated files in metadata order.
    let meta_info = created.as_info();
    let validated = meta_info.info.data.clone().validate().unwrap();
    let mut raw_stream = Vec::new();
    for fi in validated.iter_file_details() {
        let rel = fi.filename.to_pathbuf();
        let bytes = std::fs::read(src_dir.path().join(rel)).unwrap();
        raw_stream.extend_from_slice(&bytes);
    }
    let piece_data: Arc<Vec<Vec<u8>>> = Arc::new(
        raw_stream
            .chunks(PIECE_LEN as usize)
            .map(|c| c.to_vec())
            .collect(),
    );
    assert_eq!(piece_data.len(), 12);

    // Peer 1: full seeder (pieces 0..12), unchoked, gated 1-request-at-a-time.
    let full_bf = make_bitfield(12, &(0..12).collect::<Vec<_>>());
    let (peer1_addr, peer1_cmd, mut peer1_events, peer1_task) =
        spawn_gated_peer(info_hash, 0x11, full_bf, true, Arc::clone(&piece_data)).await;

    // Peer 2: choked partial peer advertising pieces 0..11 (missing piece 11),
    // so piece 11 has strictly lower availability (1) than pieces 8, 9, 10 (2).
    let partial_bf = make_bitfield(12, &(0..11).collect::<Vec<_>>());
    let (peer2_addr, _peer2_cmd, mut peer2_events, peer2_task) =
        spawn_gated_peer(info_hash, 0x22, partial_bf, false, Arc::clone(&piece_data)).await;

    let out_dir = TempDir::new().unwrap();
    let session = Session::new_with_opts(out_dir.path().to_path_buf(), test_session_options())
        .await
        .unwrap();

    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                file_priorities: Some(vec![
                    FilePriority::Normal,
                    FilePriority::Skip,
                    FilePriority::Low,
                ]),
                piece_order: PieceOrder::InOrder,
                initial_peers: Some(vec![peer1_addr, peer2_addr]),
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

    assert_eq!(
        handle.file_priorities(),
        vec![FilePriority::Normal, FilePriority::Skip, FilePriority::Low]
    );
    assert_eq!(handle.piece_order(), PieceOrder::InOrder);

    assert_eq!(next_event(&mut peer1_events).await, PeerEvent::Connected);
    assert_eq!(next_event(&mut peer2_events).await, PeerEvent::Connected);
    // Client only sends Interested after processing peer2's Bitfield into PieceAvailability.
    assert_eq!(next_event(&mut peer2_events).await, PeerEvent::Interested);

    // Phase 1: InOrder on file 0 (Normal > Low, file 1 Skip):
    // expects piece 0 (first), piece 3 (last), then piece 1 (interior).
    expect_request(&mut peer1_events, 0).await;
    peer1_cmd.send(PeerCommand::Fulfill(0)).unwrap();

    expect_request(&mut peer1_events, 3).await;
    peer1_cmd.send(PeerCommand::Fulfill(3)).unwrap();

    expect_request(&mut peer1_events, 1).await;

    // Phase 2: While piece 1 is in flight, skip file 0 and raise file 1 to High.
    // Piece 1 must be cancelled, and file 1 (High) starts immediately in order (4, 7, 5, 6).
    session
        .set_file_priorities(
            &handle,
            vec![FilePriority::Skip, FilePriority::High, FilePriority::Low],
        )
        .await
        .unwrap();

    assert_eq!(next_event(&mut peer1_events).await, PeerEvent::Cancel(1));
    expect_request(&mut peer1_events, 4).await;
    peer1_cmd.send(PeerCommand::Fulfill(4)).unwrap();

    expect_request(&mut peer1_events, 7).await;
    peer1_cmd.send(PeerCommand::Fulfill(7)).unwrap();

    expect_request(&mut peer1_events, 5).await;
    peer1_cmd.send(PeerCommand::Fulfill(5)).unwrap();

    expect_request(&mut peer1_events, 6).await;

    // Phase 3: Switch live to RarestFirst before fulfilling piece 6.
    // We already have 5 pieces (>= 4 initial random threshold), so once file 1
    // completes, file 2 (Low, pieces 8..12) must pick rarest piece 11 (avail 1 vs 2).
    session.set_piece_order(&handle, PieceOrder::RarestFirst);
    assert_eq!(handle.piece_order(), PieceOrder::RarestFirst);

    peer1_cmd.send(PeerCommand::Fulfill(6)).unwrap();
    expect_request(&mut peer1_events, 11).await;

    // Phase 4: Skip file 2 too (file 1 is already complete -> selected files finished).
    // Piece 11 cancels and full seeder peer1 is disconnected.
    session
        .set_file_priorities(
            &handle,
            vec![FilePriority::Skip, FilePriority::High, FilePriority::Skip],
        )
        .await
        .unwrap();

    loop {
        match next_event(&mut peer1_events).await {
            PeerEvent::Cancel(11) => {}
            PeerEvent::Disconnected => break,
            other => panic!("unexpected event while disconnecting seeder: {other:?}"),
        }
    }

    // Raise file 0 back to Normal (in order): peer1 reconnects and finishes pieces 1 and 2.
    session.set_piece_order(&handle, PieceOrder::InOrder);
    session
        .set_file_priorities(
            &handle,
            vec![FilePriority::Normal, FilePriority::High, FilePriority::Skip],
        )
        .await
        .unwrap();

    assert_eq!(next_event(&mut peer1_events).await, PeerEvent::Connected);
    expect_request(&mut peer1_events, 1).await;
    peer1_cmd.send(PeerCommand::Fulfill(1)).unwrap();

    expect_request(&mut peer1_events, 2).await;
    peer1_cmd.send(PeerCommand::Fulfill(2)).unwrap();

    timeout(TEST_TIMEOUT, handle.wait_until_completed())
        .await
        .expect("timed out waiting for torrent completion")
        .unwrap();

    // Verify downloaded files 0 and 1 match source bytes exactly.
    for file_idx in [0usize, 1usize] {
        let rel = handle
            .with_metadata(|m| m.file_infos[file_idx].relative_filename.clone())
            .unwrap();
        let expected = std::fs::read(src_dir.path().join(&rel)).unwrap();
        let actual = std::fs::read(handle.output_folder().join(&rel)).unwrap();
        assert_eq!(actual, expected, "downloaded file {file_idx} mismatch");
    }

    peer1_task.abort();
    peer2_task.abort();
    session.stop().await;
}

struct GateStorageFactory {
    entered_check: Arc<Notify>,
    release_check: Arc<Notify>,
    gated_once: Arc<AtomicBool>,
}

struct GateStorage {
    inner: FilesystemStorage,
    entered_check: Arc<Notify>,
    release_check: Arc<Notify>,
    gated_once: Arc<AtomicBool>,
}

impl StorageFactory for GateStorageFactory {
    type Storage = GateStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(GateStorage {
            inner: FilesystemStorageFactory::default().create(shared, metadata)?,
            entered_check: Arc::clone(&self.entered_check),
            release_check: Arc::clone(&self.release_check),
            gated_once: Arc::clone(&self.gated_once),
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        GateStorageFactory {
            entered_check: Arc::clone(&self.entered_check),
            release_check: Arc::clone(&self.release_check),
            gated_once: Arc::clone(&self.gated_once),
        }
        .boxed()
    }
}

impl TorrentStorage for GateStorage {
    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        if !self
            .gated_once
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.entered_check.notify_one();
            tokio::runtime::Handle::current().block_on(self.release_check.notified());
        }
        self.inner.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.inner.pwrite_all(file_id, offset, buf)
    }

    fn remove_file(&self, file_id: usize, filename: &std::path::Path) -> anyhow::Result<()> {
        self.inner.remove_file(file_id, filename)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        self.inner.take()
    }

    fn remove_directory_if_empty(&self, path: &std::path::Path) -> anyhow::Result<()> {
        self.inner.remove_directory_if_empty(path)
    }

    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.init(shared, metadata)
    }
}

/// Verifies option validation (mutual exclusion & length mismatch) and applying
/// priority/order changes in `Initializing` and `Paused` states without rechecking.
#[tokio::test(flavor = "multi_thread")]
async fn test_priority_options_validation_and_initializing_paused_updates() {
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

    let out_dir = TempDir::new().unwrap();
    let session = Session::new_with_opts(out_dir.path().to_path_buf(), test_session_options())
        .await
        .unwrap();

    // Reject combining file_priorities with only_files or only_files_regex.
    assert!(
        session
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    only_files: Some(vec![0]),
                    file_priorities: Some(vec![FilePriority::Normal, FilePriority::Skip]),
                    ..Default::default()
                }),
            )
            .await
            .is_err()
    );
    assert!(
        session
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    only_files_regex: Some("0".to_owned()),
                    file_priorities: Some(vec![FilePriority::Normal, FilePriority::Skip]),
                    ..Default::default()
                }),
            )
            .await
            .is_err()
    );
    // Reject wrong-length file_priorities.
    assert!(
        session
            .add_torrent(
                AddTorrent::from_bytes(torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    file_priorities: Some(vec![FilePriority::Normal]),
                    ..Default::default()
                }),
            )
            .await
            .is_err()
    );

    // Gate initial_check so we can reliably mutate priorities while Initializing.
    let entered_check = Arc::new(Notify::new());
    let release_check = Arc::new(Notify::new());
    let storage_factory = GateStorageFactory {
        entered_check: Arc::clone(&entered_check),
        release_check: Arc::clone(&release_check),
        gated_once: Arc::new(AtomicBool::new(false)),
    }
    .boxed();

    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                paused: true,
                file_priorities: Some(vec![FilePriority::Normal, FilePriority::Normal]),
                piece_order: PieceOrder::RarestFirst,
                storage_factory: Some(storage_factory),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    timeout(TEST_TIMEOUT, entered_check.notified())
        .await
        .expect("timed out waiting for Initializing check to start");

    // Mutate priorities and order while Initializing.
    session
        .set_file_priorities(&handle, vec![FilePriority::High, FilePriority::Skip])
        .await
        .unwrap();
    session.set_piece_order(&handle, PieceOrder::InOrder);
    release_check.notify_one();

    timeout(TEST_TIMEOUT, handle.wait_until_initialized())
        .await
        .expect("timed out waiting for initialization to finish")
        .unwrap();

    // Paused state immediately reflects the Initializing-time update (1 file selected = 32 KiB).
    assert_eq!(
        handle.file_priorities(),
        vec![FilePriority::High, FilePriority::Skip]
    );
    assert_eq!(handle.piece_order(), PieceOrder::InOrder);
    assert_eq!(handle.only_files(), Some(vec![0]));
    assert_eq!(handle.stats().total_bytes, 2 * u64::from(PIECE_LEN));

    // Mutate priorities while Paused: total_bytes updates to both files (64 KiB) without recheck.
    session
        .set_file_priorities(&handle, vec![FilePriority::Low, FilePriority::Normal])
        .await
        .unwrap();
    assert_eq!(handle.only_files(), None);
    assert_eq!(handle.stats().total_bytes, 4 * u64::from(PIECE_LEN));

    session.stop().await;
}

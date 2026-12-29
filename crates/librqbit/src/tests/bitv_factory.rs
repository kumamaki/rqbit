use std::{
    any::TypeId,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::Mutex;
use tempfile::TempDir;

use crate::{
    AddTorrent, AddTorrentOptions, BF, BitV, BitVFactory, CreateTorrentOptions, LoadedBitV,
    ManagedTorrentShared, Session, SessionOptions, TorrentMetadata,
    api::TorrentIdOrHash,
    bitv_from_bytes, create_torrent,
    piece_picking::FilePrioritySet,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::{FilesystemStorage, FilesystemStorageFactory},
    },
    torrent_state::initializing::TorrentStateInitializing,
};

#[derive(Clone)]
struct CountingStorageFactory {
    bytes_read: Arc<AtomicU64>,
}

impl CountingStorageFactory {
    fn new() -> (Self, Arc<AtomicU64>) {
        let bytes_read = Arc::new(AtomicU64::new(0));
        (
            Self {
                bytes_read: bytes_read.clone(),
            },
            bytes_read,
        )
    }
}

struct CountingStorage {
    inner: Box<dyn TorrentStorage>,
    bytes_read: Arc<AtomicU64>,
}

impl StorageFactory for CountingStorageFactory {
    type Storage = CountingStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        let inner: FilesystemStorage =
            FilesystemStorageFactory::default().create(shared, metadata)?;
        Ok(CountingStorage {
            inner: Box::new(inner),
            bytes_read: self.bytes_read.clone(),
        })
    }

    fn is_type_id(&self, type_id: TypeId) -> bool {
        FilesystemStorageFactory::default().is_type_id(type_id)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

impl TorrentStorage for CountingStorage {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.inner.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.bytes_read
            .fetch_add(buf.len() as u64, Ordering::Relaxed);
        self.inner.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.inner.pwrite_all(file_id, offset, buf)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        self.inner.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.inner.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(CountingStorage {
            inner: self.inner.take()?,
            bytes_read: self.bytes_read.clone(),
        }))
    }

    fn on_piece_completed(&self, piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        self.inner.on_piece_completed(piece_index)
    }
}

#[derive(Clone)]
enum LoadAnswer {
    Missing,
    SampleCheck(Vec<u8>),
    Proven(Vec<u8>),
}

struct StubBitVFactory {
    answer: Mutex<LoadAnswer>,
    load_calls: AtomicU64,
    clear_calls: AtomicU64,
    stored: Mutex<Vec<Vec<u8>>>,
}

impl StubBitVFactory {
    fn new(answer: LoadAnswer) -> Arc<Self> {
        Arc::new(Self {
            answer: Mutex::new(answer),
            load_calls: AtomicU64::new(0),
            clear_calls: AtomicU64::new(0),
            stored: Mutex::new(Vec::new()),
        })
    }

    fn stored_snapshots(&self) -> Vec<Vec<u8>> {
        self.stored.lock().clone()
    }
}

#[async_trait::async_trait]
impl BitVFactory for StubBitVFactory {
    async fn load(&self, _id: TorrentIdOrHash) -> anyhow::Result<LoadedBitV> {
        self.load_calls.fetch_add(1, Ordering::Relaxed);
        Ok(match self.answer.lock().clone() {
            LoadAnswer::Missing => LoadedBitV::Missing,
            LoadAnswer::SampleCheck(bytes) => LoadedBitV::SampleCheck(bitv_from_bytes(bytes)),
            LoadAnswer::Proven(bytes) => LoadedBitV::Proven(bitv_from_bytes(bytes)),
        })
    }

    async fn clear(&self, _id: TorrentIdOrHash) -> anyhow::Result<()> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        *self.answer.lock() = LoadAnswer::Missing;
        Ok(())
    }

    async fn store_initial_check(
        &self,
        _id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>> {
        self.stored.lock().push(b.as_bytes().to_vec());
        Ok(Box::new(b))
    }
}

const PIECE_LEN: u32 = 16 * 1024;
const TOTAL_LEN: usize = PIECE_LEN as usize * 8;

async fn create_single_file_fixture() -> (TempDir, bytes::Bytes, std::path::PathBuf) {
    let dir = TempDir::new().unwrap();
    let payload_path = dir.path().join("payload.bin");
    let data: Vec<u8> = (0..TOTAL_LEN)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    std::fs::write(&payload_path, &data).unwrap();

    let created = create_torrent(
        &payload_path,
        CreateTorrentOptions {
            piece_length: Some(PIECE_LEN),
            ..Default::default()
        },
        &BlockingSpawner::new(2),
    )
    .await
    .unwrap();
    let torrent_bytes = created.as_bytes().unwrap();
    (dir, torrent_bytes, payload_path)
}

async fn open_paused_torrent(
    dir: &Path,
    torrent_bytes: bytes::Bytes,
    factory: Option<Arc<dyn BitVFactory>>,
) -> (Arc<Session>, Arc<crate::ManagedTorrent>, Arc<AtomicU64>) {
    let (storage_factory, bytes_read) = CountingStorageFactory::new();
    let session = Session::new_with_opts(
        dir.to_path_buf(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            persistence: None,
            bitv_factory: factory,
            default_storage_factory: Some(storage_factory.boxed()),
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
                paused: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    (session, handle, bytes_read)
}

#[tokio::test]
async fn proven_bitv_skips_payload_reads() {
    let (dir, torrent_bytes, _payload_path) = create_single_file_fixture().await;

    // First pass: Missing runs a full check and captures the real bitfield.
    let initial_factory = StubBitVFactory::new(LoadAnswer::Missing);
    let (_session1, handle1, bytes_read1) = open_paused_torrent(
        dir.path(),
        torrent_bytes.clone(),
        Some(initial_factory.clone()),
    )
    .await;
    assert!(handle1.stats().finished);
    assert_eq!(bytes_read1.load(Ordering::Relaxed), TOTAL_LEN as u64);
    let saved_bits = initial_factory.stored_snapshots().pop().unwrap();

    // Second pass: Proven skips validate_fastresume and reads zero payload bytes.
    let proven_factory = StubBitVFactory::new(LoadAnswer::Proven(saved_bits));
    let (_session2, handle2, bytes_read2) =
        open_paused_torrent(dir.path(), torrent_bytes, Some(proven_factory.clone())).await;
    let stats = handle2.stats();
    assert!(stats.finished);
    assert_eq!(stats.progress_bytes, TOTAL_LEN as u64);
    assert_eq!(bytes_read2.load(Ordering::Relaxed), 0);
    assert_eq!(proven_factory.load_calls.load(Ordering::Relaxed), 1);
    assert!(proven_factory.stored_snapshots().is_empty());
}

#[tokio::test]
async fn proven_bitv_wrong_length_runs_full_check() {
    let (dir, torrent_bytes, _payload_path) = create_single_file_fixture().await;

    // 8 pieces need 1 byte; pass 3 bytes so the length check rejects it.
    let factory = StubBitVFactory::new(LoadAnswer::Proven(vec![0xff; 3]));
    let (_session, handle, bytes_read) =
        open_paused_torrent(dir.path(), torrent_bytes, Some(factory.clone())).await;

    assert!(handle.stats().finished);
    assert_eq!(bytes_read.load(Ordering::Relaxed), TOTAL_LEN as u64);
    assert_eq!(factory.stored_snapshots().len(), 1);
    assert_eq!(factory.stored_snapshots()[0].len(), 1);
}

#[tokio::test]
async fn sample_check_validates_and_rechecks_on_corruption() {
    let (dir, torrent_bytes, payload_path) = create_single_file_fixture().await;

    let initial_factory = StubBitVFactory::new(LoadAnswer::Missing);
    let (_session1, _handle1, _) = open_paused_torrent(
        dir.path(),
        torrent_bytes.clone(),
        Some(initial_factory.clone()),
    )
    .await;
    let saved_bits = initial_factory.stored_snapshots().pop().unwrap();

    // Intact payload: SampleCheck reads a sample of pieces and trusts the bitfield.
    let sample_factory = StubBitVFactory::new(LoadAnswer::SampleCheck(saved_bits.clone()));
    let (_session2, handle2, bytes_read2) = open_paused_torrent(
        dir.path(),
        torrent_bytes.clone(),
        Some(sample_factory.clone()),
    )
    .await;
    assert!(handle2.stats().finished);
    assert!(bytes_read2.load(Ordering::Relaxed) >= PIECE_LEN as u64);
    assert!(sample_factory.stored_snapshots().is_empty());
    assert_eq!(sample_factory.clear_calls.load(Ordering::Relaxed), 0);

    // Truncate the payload so piece 0 fails to read: SampleCheck clears the
    // stale bitfield and falls back to a full check.
    std::fs::write(&payload_path, &[] as &[u8]).unwrap();

    let corrupt_factory = StubBitVFactory::new(LoadAnswer::SampleCheck(saved_bits));
    let (_session3, handle3, bytes_read3) =
        open_paused_torrent(dir.path(), torrent_bytes, Some(corrupt_factory.clone())).await;
    let stats3 = handle3.stats();
    assert!(!stats3.finished);
    assert_eq!(stats3.progress_bytes, 0);
    assert!(bytes_read3.load(Ordering::Relaxed) >= PIECE_LEN as u64);
    assert_eq!(corrupt_factory.clear_calls.load(Ordering::Relaxed), 1);
    assert_eq!(corrupt_factory.stored_snapshots().len(), 1);
}

#[tokio::test]
async fn previously_errored_clears_and_runs_full_check_despite_proven() {
    let (dir, torrent_bytes, _payload_path) = create_single_file_fixture().await;

    let initial_factory = StubBitVFactory::new(LoadAnswer::Missing);
    let (_session1, _handle1, _) = open_paused_torrent(
        dir.path(),
        torrent_bytes.clone(),
        Some(initial_factory.clone()),
    )
    .await;
    let saved_bits = initial_factory.stored_snapshots().pop().unwrap();

    let factory = StubBitVFactory::new(LoadAnswer::Proven(saved_bits));
    let (_session2, handle2, bytes_read2) =
        open_paused_torrent(dir.path(), torrent_bytes, Some(factory.clone())).await;
    assert_eq!(bytes_read2.load(Ordering::Relaxed), 0);
    assert_eq!(factory.load_calls.load(Ordering::Relaxed), 1);

    // Simulate a re-check after a runtime error: must clear, skip load, and full-check.
    let metadata = handle2.metadata.load_full().unwrap();
    let storage = handle2
        .shared()
        .storage_factory
        .create_and_init(handle2.shared(), &metadata)
        .unwrap();
    let initializing = TorrentStateInitializing::new(
        handle2.shared.clone(),
        metadata.clone(),
        FilePrioritySet::from_options(&metadata.file_infos, None, None).unwrap(),
        storage,
        true,
    );
    let paused = initializing.check().await.unwrap();
    assert!(paused.chunk_tracker.get_hns().finished());
    assert_eq!(factory.clear_calls.load(Ordering::Relaxed), 1);
    assert_eq!(factory.load_calls.load(Ordering::Relaxed), 1);
    assert_eq!(bytes_read2.load(Ordering::Relaxed), TOTAL_LEN as u64);
    assert_eq!(factory.stored_snapshots().len(), 1);
}

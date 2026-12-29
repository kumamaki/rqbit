pub mod initializing;
pub mod live;
pub mod paused;
pub mod stats;
mod streaming;
pub mod utils;

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context;
use anyhow::bail;
use arc_swap::ArcSwapOption;
use buffers::ByteBufOwned;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use librqbit_core::hash_id::Id20;
use librqbit_core::lengths::Lengths;

use librqbit_core::spawn_utils::spawn_with_cancel;
use librqbit_core::torrent_metainfo::ValidatedTorrentMetaV1Info;
pub use live::*;
use parking_lot::RwLock;

use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use tracing::warn;

use crate::Session;
use crate::chunk_tracker::ChunkTracker;
use crate::file_info::FileInfo;
use crate::limits::Limits;
use crate::piece_picking::{FilePriority, FilePrioritySet, PieceOrder};
use crate::session::TorrentId;
use crate::spawn_utils::BlockingSpawner;
use crate::storage::BoxStorageFactory;
use crate::stream_connect::StreamConnector;
use crate::swarm_snapshot::SwarmSnapshot;
use crate::torrent_state::stats::LiveStats;
use crate::type_aliases::FileInfos;
use crate::type_aliases::PeerStream;

use initializing::TorrentStateInitializing;

use self::paused::TorrentStatePaused;
pub use self::stats::{TorrentStats, TorrentStatsState};
pub use self::streaming::FileStream;

// State machine transitions.
//
// - error -> initializing
// - initializing -> paused
// - paused -> live
// - live -> paused
//
// - initializing -> error
// - live -> error
pub enum ManagedTorrentState {
    Initializing(Arc<TorrentStateInitializing>),
    Paused(TorrentStatePaused),
    Live(Arc<TorrentStateLive>),
    Error(anyhow::Error),

    // This is used when swapping between states, outside world should never see it.
    None,
}

impl ManagedTorrentState {
    pub fn name(&self) -> &'static str {
        match self {
            ManagedTorrentState::Initializing(_) => "initializing",
            ManagedTorrentState::Paused(_) => "paused",
            ManagedTorrentState::Live(_) => "live",
            ManagedTorrentState::Error(_) => "error",
            ManagedTorrentState::None => "<invalid: none>",
        }
    }

    fn assert_paused(self) -> TorrentStatePaused {
        match self {
            Self::Paused(paused) => paused,
            _ => panic!("Expected paused state"),
        }
    }

    pub(crate) fn take(&mut self) -> Self {
        std::mem::replace(self, Self::None)
    }
}

pub(crate) struct ManagedTorrentLocked {
    // The torrent might not be in "paused" state technically,
    // but the intention might be for it to stay paused.
    //
    // This should change only on "unpause".
    pub(crate) paused: bool,
    pub(crate) state: ManagedTorrentState,
    pub(crate) priorities: FilePrioritySet,
    pub(crate) piece_order: PieceOrder,
}

#[derive(Default)]
pub(crate) struct ManagedTorrentOptions {
    pub disable_trackers: bool,
    pub peer_connect_timeout: Option<Duration>,
    pub peer_read_write_timeout: Option<Duration>,
    pub peer_max_request_window: Option<usize>,
    pub allow_overwrite: bool,
    pub output_folder: PathBuf,
    pub initial_peers: Vec<SocketAddr>,
    pub peer_limit: Option<usize>,
    #[cfg(feature = "disable-upload")]
    pub _disable_upload: bool,
}

impl ManagedTorrentOptions {
    #[cfg(feature = "disable-upload")]
    pub fn disable_upload(&self) -> bool {
        self._disable_upload
    }

    #[cfg(not(feature = "disable-upload"))]
    pub const fn disable_upload(&self) -> bool {
        false
    }
}

// Torrent bencodee "info" + some precomputed fields based on it for frequent access.
pub struct TorrentMetadata {
    pub info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
    pub torrent_bytes: Bytes,
    pub info_bytes: Bytes,
    pub file_infos: FileInfos,
}

impl TorrentMetadata {
    pub(crate) fn new(
        info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
        torrent_bytes: Bytes,
        info_bytes: Bytes,
    ) -> anyhow::Result<Self> {
        let file_infos = info
            .iter_file_details_ext()
            .map(|fd| {
                Ok::<_, anyhow::Error>(FileInfo {
                    relative_filename: fd.details.filename.to_pathbuf(),
                    offset_in_torrent: fd.offset,
                    piece_range: fd.pieces,
                    len: fd.details.len,
                    attrs: fd.details.attrs(),
                })
            })
            .collect::<anyhow::Result<Vec<FileInfo>>>()?;

        Ok(Self {
            info,
            torrent_bytes,
            info_bytes,
            file_infos,
        })
    }

    pub fn lengths(&self) -> &Lengths {
        self.info.lengths()
    }
}

/// Common information about torrent shared among all possible states.
///
// The reason it's not inlined into ManagedTorrent is to break the Arc cycle:
// ManagedTorrent contains the current torrent state, which in turn needs access to a bunch
// of stuff, but it shouldn't access the state.
pub struct ManagedTorrentShared {
    pub id: TorrentId,
    pub info_hash: Id20,
    pub(crate) spawner: BlockingSpawner,
    pub trackers: HashSet<url::Url>,
    pub(crate) announcer: Arc<tracker_comms::TorrentTrackers>,
    pub peer_id: Id20,
    pub span: tracing::Span,
    pub(crate) options: ManagedTorrentOptions,
    pub(crate) ratelimits: Limits,
    pub(crate) session_limits: crate::limits::SessionLimitControl,
    pub(crate) connector: Arc<StreamConnector>,
    pub(crate) storage_factory: BoxStorageFactory,
    pub(crate) session: Weak<Session>,

    // "dn" from magnet link
    pub(crate) magnet_name: Option<String>,

    pub(crate) client_name_and_version: String,
}

impl ManagedTorrentShared {
    pub(crate) fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

pub struct ManagedTorrent {
    // Static torrent configuration that doesn't change.
    pub shared: Arc<ManagedTorrentShared>,
    // Torrent metadata. Maybe be None when the magnet is resolving (not implemented yet)
    pub metadata: ArcSwapOption<TorrentMetadata>,
    pub(crate) state_change_notify: Notify,
    pub(crate) locked: RwLock<ManagedTorrentLocked>,
}

impl ManagedTorrent {
    pub fn id(&self) -> TorrentId {
        self.shared.id
    }

    pub fn name(&self) -> Option<String> {
        if let Some(m) = &*self.metadata.load() {
            return m
                .info
                .name()
                .map(|n| n.into_owned())
                .or_else(|| self.shared.magnet_name.clone());
        }
        self.shared.magnet_name.clone()
    }

    pub fn shared(&self) -> &ManagedTorrentShared {
        &self.shared
    }

    /// The resolved on-disk folder this torrent's files are written under.
    pub fn output_folder(&self) -> &Path {
        &self.shared.options.output_folder
    }

    pub fn with_metadata<R>(
        &self,
        mut f: impl FnMut(&Arc<TorrentMetadata>) -> R,
    ) -> anyhow::Result<R> {
        let r = self.metadata.load();
        let r = r.as_ref().context("torrent is not resolved")?;
        Ok(f(r))
    }

    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }

    /// Snapshot of every configured tracker's state, counts, and next announce time.
    pub fn trackers(&self) -> Vec<tracker_comms::TrackerStatus> {
        self.shared.announcer.statuses()
    }

    /// Per-torrent bandwidth rate limiter. Changes take effect live without restarting.
    pub fn ratelimits(&self) -> &Limits {
        &self.shared.ratelimits
    }

    /// Controls whether uploads on this torrent skip the session-level rate limiter.
    /// Enabling bypass wakes any upload currently waiting on the session limiter
    /// without consuming shared tokens or holding its gate.
    pub fn set_bypass_session_upload_limit(&self, bypass: bool) {
        self.shared.session_limits.set_upload_bypass(bypass);
    }

    /// Controls whether downloads on this torrent skip the session-level rate limiter.
    /// Enabling bypass wakes any download currently waiting on the session limiter
    /// without consuming shared tokens or holding its gate.
    pub fn set_bypass_session_download_limit(&self, bypass: bool) {
        self.shared.session_limits.set_download_bypass(bypass);
    }

    /// Whether uploads on this torrent currently skip the session-level rate limiter.
    pub fn bypasses_session_upload_limit(&self) -> bool {
        self.shared.session_limits.is_upload_bypassed()
    }

    /// Whether downloads on this torrent currently skip the session-level rate limiter.
    pub fn bypasses_session_download_limit(&self) -> bool {
        self.shared.session_limits.is_download_bypassed()
    }

    /// Owned snapshot of live swarm state (pieces, connected peers, wasted bytes,
    /// rate-limit throttling, and DHT routing table size). Returns `None` when not live.
    pub fn swarm_snapshot(&self) -> Option<SwarmSnapshot> {
        self.live()?.swarm_snapshot()
    }

    /// Requests an immediate announce for eligible trackers, respecting `min_interval`.
    pub fn reannounce(&self) -> tracker_comms::ReannounceResult {
        self.shared.announcer.reannounce()
    }

    /// Replaces the set of `Added` trackers while leaving `Torrent`-origin
    /// trackers untouched. Refused on private torrents.
    pub fn set_added_trackers(
        &self,
        trackers: impl IntoIterator<Item = url::Url>,
    ) -> Result<(), tracker_comms::SetTrackersError> {
        if let Some(stopped) = self.shared.announcer.set_added_trackers(trackers)?
            && let Some(session) = self.shared.session.upgrade()
        {
            session.record_stopped(stopped);
        }
        Ok(())
    }

    /// Suppresses future `stopped` announces for this torrent and cancels any
    /// already in flight.
    pub fn suppress_stopped_announces(&self) {
        self.shared.announcer.suppress_stopped_announces();
    }

    /// Waits up to `timeout` for this torrent's in-flight `stopped` announces to finish.
    pub async fn wait_stopped(&self, timeout: Duration) -> bool {
        self.shared.announcer.wait_stopped(timeout).await
    }

    pub(crate) fn tracker_stats(&self) -> tracker_comms::TrackerCommsStats {
        let Some(metadata) = self.metadata.load_full() else {
            return tracker_comms::TrackerCommsStats::Unknown;
        };
        let total_length = metadata.info.lengths().total_length();
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Live(live) => {
                let have_bytes = live
                    .get_hns()
                    .map(|h| h.have_bytes)
                    .unwrap_or_else(|| live.get_approx_have_bytes());
                tracker_comms::TrackerCommsStats::Known {
                    uploaded_bytes: live.get_uploaded_bytes(),
                    downloaded_bytes: live.get_downloaded_bytes(),
                    left_bytes: total_length.saturating_sub(have_bytes),
                }
            }
            ManagedTorrentState::Paused(paused) => tracker_comms::TrackerCommsStats::Known {
                uploaded_bytes: 0,
                downloaded_bytes: 0,
                left_bytes: total_length.saturating_sub(paused.hns().have_bytes),
            },
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => tracker_comms::TrackerCommsStats::Known {
                uploaded_bytes: 0,
                downloaded_bytes: 0,
                left_bytes: total_length,
            },
        }
    }

    pub(crate) fn stop_announcer(&self) -> tracker_comms::StoppedAnnounces {
        let final_stats = self.tracker_stats();
        let handle = self.shared.announcer.stop(Some(final_stats));
        if let Some(session) = self.shared.session.upgrade() {
            session.record_stopped(handle.clone());
        }
        handle
    }

    pub fn only_files(&self) -> Option<Vec<usize>> {
        let metadata = self.metadata.load();
        let metadata = metadata.as_ref()?;
        self.locked
            .read()
            .priorities
            .only_files(&metadata.file_infos)
    }

    /// Current per-file download priorities in `file_infos` order.
    pub fn file_priorities(&self) -> Vec<FilePriority> {
        self.locked.read().priorities.as_slice().to_vec()
    }

    /// Current piece selection order (`RarestFirst` or `InOrder`).
    pub fn piece_order(&self) -> PieceOrder {
        self.locked.read().piece_order
    }

    /// Replace all per-file priorities. Takes effect immediately across `Live`, `Paused`,
    /// `Initializing`, and `Error` states without restarting or rechecking.
    pub(crate) fn set_file_priorities(&self, priorities: Vec<FilePriority>) -> anyhow::Result<()> {
        let metadata = self.metadata.load();
        let metadata = metadata.as_ref().context("torrent is not resolved")?;

        let mut g = self.locked.write();
        g.priorities.set_all(&metadata.file_infos, priorities)?;
        let updated = g.priorities.clone();
        match &mut g.state {
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => {}
            ManagedTorrentState::Paused(p) => {
                p.set_file_priorities(&updated)?;
            }
            ManagedTorrentState::Live(l) => {
                l.set_file_priorities(&updated)?;
            }
        }
        Ok(())
    }

    /// Switch piece picking order (`RarestFirst` / `InOrder`) without restarting.
    pub(crate) fn set_piece_order(&self, order: PieceOrder) {
        let mut g = self.locked.write();
        g.piece_order = order;
        if let ManagedTorrentState::Live(l) = &g.state {
            l.set_piece_order(order);
        }
    }

    pub fn with_state<R>(&self, f: impl FnOnce(&ManagedTorrentState) -> R) -> R {
        f(&self.locked.read().state)
    }

    pub(crate) fn with_state_mut<R>(&self, f: impl FnOnce(&mut ManagedTorrentState) -> R) -> R {
        f(&mut self.locked.write().state)
    }

    pub(crate) fn with_chunk_tracker<R>(
        &self,
        f: impl FnOnce(&ChunkTracker) -> R,
    ) -> anyhow::Result<R> {
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Paused(p) => Ok(f(&p.chunk_tracker)),
            ManagedTorrentState::Live(l) => Ok(f(l
                .lock_read("chunk_tracker")
                .get_chunks()
                .context("error getting chunks")?)),
            _ => bail!("no chunk tracker, torrent neither paused nor live"),
        }
    }

    /// Get the live state if the torrent is live.
    pub fn live(&self) -> Option<Arc<TorrentStateLive>> {
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Live(live) => Some(live.clone()),
            _ => None,
        }
    }

    // Get live torrent but wait a bit until it's initialized if it is
    pub(crate) async fn live_wait_initializing(
        &self,
        duration: Duration,
    ) -> Option<Arc<TorrentStateLive>> {
        timeout(duration, self.wait_until_initialized())
            .await
            .ok()?
            .ok()?;
        self.live()
    }

    fn stop_with_error(&self, error: anyhow::Error) {
        let _ = self.stop_announcer();
        let mut g = self.locked.write();

        match g.state.take() {
            ManagedTorrentState::Live(live) => {
                if let Err(err) = live.pause() {
                    warn!(
                        id = self.shared.id,
                        info_hash = ?self.shared.info_hash,
                        "error pausing live torrent during fatal error handling: {err:#}",
                    );
                }
            }
            ManagedTorrentState::Error(e) => {
                warn!(
                    id = self.shared.id,
                    info_hash = ?self.shared.info_hash,
                    "bug: torrent already was in error state when trying to stop it. Previous error was: {e:#}",
                );
            }
            ManagedTorrentState::None => {
                warn!(
                    id = self.shared.id,
                    info_hash = ?self.shared.info_hash,
                    "bug: torrent encountered in None state during fatal error handling"
                )
            }
            _ => {}
        };

        self.state_change_notify.notify_waiters();

        g.state = ManagedTorrentState::Error(error)
    }

    /// peer_rx: the peer stream. If start_paused=false, must be set.
    /// start_paused: if set, the torrent will initialize (check file integrity), but will not start
    pub(crate) fn start(
        self: &Arc<Self>,
        peer_rx: Option<PeerStream>,
        start_paused: bool,
    ) -> anyhow::Result<()> {
        fn _start<'a>(
            t: &'a Arc<ManagedTorrent>,
            peer_rx: Option<PeerStream>,
            start_paused: bool,
            session: Arc<Session>,
            g: Option<parking_lot::RwLockWriteGuard<'a, ManagedTorrentLocked>>,
            token: CancellationToken,
        ) -> anyhow::Result<()> {
            let mut g = g.unwrap_or_else(|| t.locked.write());

            match &g.state {
                ManagedTorrentState::Live(_) => {
                    bail!("torrent is already live");
                }
                ManagedTorrentState::Initializing(init) => {
                    let init = init.clone();
                    init.clear_pause_request();
                    if !init.try_start_check() {
                        return Ok(());
                    }

                    let t = t.clone();
                    let span = t.shared().span.clone();
                    let token = token.clone();

                    spawn_with_cancel(
                        debug_span!(parent: span.clone(), "initialize_and_start"),
                        "initialize_and_start",
                        token.clone(),
                        async move {
                            let concurrent_init_semaphore =
                                session.concurrent_initialize_semaphore.clone();
                            let _permit = concurrent_init_semaphore
                                .acquire()
                                .await
                                .context("bug: concurrent init semaphore was closed")?;

                            let check_result = init.check().await;
                            init.finish_check();

                            match check_result {
                                Ok(mut paused) => {
                                    let mut g = t.locked.write();
                                    if let ManagedTorrentState::Initializing(_) = &g.state {
                                    } else {
                                        debug!(
                                            "no need to start torrent anymore, as it switched state from initializing"
                                        );
                                        return Ok(());
                                    }

                                    // Apply any priority updates made while checking without rechecking.
                                    paused.set_file_priorities(&g.priorities)?;
                                    g.state = ManagedTorrentState::Paused(paused);
                                    let effective_start_paused = g.paused || start_paused;
                                    t.state_change_notify.notify_waiters();
                                    _start(
                                        &t,
                                        if effective_start_paused {
                                            None
                                        } else {
                                            peer_rx
                                        },
                                        effective_start_paused,
                                        session,
                                        Some(g),
                                        token,
                                    )
                                }
                                Err(err) => {
                                    if init.is_pause_requested() {
                                        debug!("initial check paused");
                                        t.state_change_notify.notify_waiters();
                                        return Ok(());
                                    }

                                    let _ = t.stop_announcer();
                                    let result = anyhow::anyhow!("{:?}", err);
                                    t.locked.write().state = ManagedTorrentState::Error(err);
                                    t.state_change_notify.notify_waiters();
                                    Err(result)
                                }
                            }
                        },
                    );
                    Ok(())
                }
                ManagedTorrentState::Paused(_) => {
                    if start_paused {
                        return Ok(());
                    }
                    let paused = g.state.take().assert_paused();
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let live = TorrentStateLive::new(
                        paused,
                        g.piece_order,
                        g.priorities.as_slice(),
                        tx,
                        token.clone(),
                    )?;
                    g.state = ManagedTorrentState::Live(live.clone());
                    drop(g);
                    t.state_change_notify.notify_waiters();

                    spawn_fatal_errors_receiver(t, rx, token);
                    let peer_rx = peer_rx.or_else(|| session.make_peer_rx_managed_torrent(t, true));
                    if let Some(peer_rx) = peer_rx {
                        spawn_peer_adder(&live, peer_rx);
                    }
                    Ok(())
                }
                ManagedTorrentState::Error(_) => {
                    let metadata = t.metadata.load_full().expect("TODO");
                    let initializing = Arc::new(TorrentStateInitializing::new(
                        t.shared.clone(),
                        metadata.clone(),
                        g.priorities.clone(),
                        t.shared
                            .storage_factory
                            .create_and_init(t.shared(), &metadata)?,
                        true,
                    ));
                    g.state = ManagedTorrentState::Initializing(initializing.clone());
                    t.state_change_notify.notify_waiters();

                    // Recurse.
                    _start(t, peer_rx, start_paused, session, Some(g), token)
                }
                ManagedTorrentState::None => bail!("bug: torrent is in empty state"),
            }
        }

        let session = self
            .shared
            .session
            .upgrade()
            .context("session is dead, cannot start torrent")?;
        let mut g = self.locked.write();
        g.paused = start_paused;
        let cancellation_token = session.cancellation_token().child_token();

        _start(
            self,
            peer_rx,
            start_paused,
            session,
            Some(g),
            cancellation_token,
        )
    }

    pub fn is_paused(&self) -> bool {
        self.locked.read().paused
    }

    /// Pause the torrent if it's live.
    pub(crate) fn pause(&self) -> anyhow::Result<()> {
        let final_stats = self.tracker_stats();
        let result = {
            let mut g = self.locked.write();
            match &g.state {
                ManagedTorrentState::Live(live) => {
                    let paused = live.pause()?;
                    g.state = ManagedTorrentState::Paused(paused);
                    g.paused = true;
                    self.state_change_notify.notify_waiters();
                    Ok(())
                }
                ManagedTorrentState::Initializing(init) => {
                    let init = init.clone();
                    g.paused = true;
                    init.request_pause();
                    self.state_change_notify.notify_waiters();
                    Ok(())
                }
                ManagedTorrentState::Paused(_) => {
                    bail!("torrent is already paused");
                }
                ManagedTorrentState::Error(_) => {
                    bail!("can't pause torrent in error state")
                }
                ManagedTorrentState::None => bail!("bug: torrent is in empty state"),
            }
        };
        if result.is_ok() {
            let handle = self.shared.announcer.stop(Some(final_stats));
            if let Some(session) = self.shared.session.upgrade() {
                session.record_stopped(handle);
            }
        }
        result
    }

    /// Get stats.
    pub fn stats(&self) -> TorrentStats {
        use stats::TorrentStatsState as S;
        let mut resp = TorrentStats {
            total_bytes: self
                .metadata
                .load()
                .as_ref()
                .map(|r| r.info.lengths().total_length())
                .unwrap_or_default(),
            file_progress: Vec::new(),
            state: S::Error,
            error: None,
            progress_bytes: 0,
            uploaded_bytes: 0,
            finished: false,
            live: None,
        };

        {
            let g = self.locked.read();
            match &g.state {
                ManagedTorrentState::Initializing(i) => {
                    resp.state = S::Initializing { paused: g.paused };
                    resp.progress_bytes = i.checked_bytes.load(Ordering::Relaxed);
                }
                ManagedTorrentState::Paused(p) => {
                    resp.state = S::Paused;
                    let hns = p.hns();
                    resp.total_bytes = hns.total();
                    resp.progress_bytes = hns.progress();
                    resp.finished = hns.finished();
                    resp.file_progress = p.chunk_tracker.per_file_have_bytes().to_owned();
                }
                ManagedTorrentState::Live(l) => {
                    resp.state = S::Live;
                    let live_stats = LiveStats::from(l.as_ref());
                    let hns = l.get_hns().unwrap_or_default();
                    resp.total_bytes = hns.total();
                    resp.progress_bytes = hns.progress();
                    resp.finished = hns.finished();
                    resp.uploaded_bytes = l.get_uploaded_bytes();
                    resp.file_progress = l
                        .lock_read("file_progress")
                        .get_chunks()
                        .ok()
                        .map(|c| c.per_file_have_bytes().to_owned())
                        .unwrap_or_default();
                    resp.live = Some(live_stats);
                }
                ManagedTorrentState::Error(e) => {
                    resp.state = S::Error;
                    resp.error = Some(format!("{e:?}"))
                }
                ManagedTorrentState::None => {
                    resp.state = S::Error;
                    resp.error = Some("bug: torrent in broken \"None\" state".to_string());
                }
            }
        }

        resp
    }

    #[inline(never)]
    pub fn wait_until_initialized(&self) -> BoxFuture<'_, anyhow::Result<()>> {
        async move {
            // TODO: rewrite, this polling is horrible
            loop {
                let done = self.with_state(|s| match s {
                    ManagedTorrentState::Initializing(_) => Ok(false),
                    ManagedTorrentState::Error(e) => bail!("{:?}", e),
                    ManagedTorrentState::None => bail!("bug: torrent state is None"),
                    _ => Ok(true),
                })?;
                if done {
                    return Ok(());
                }
                let _ = timeout(
                    Duration::from_millis(100),
                    self.state_change_notify.notified(),
                )
                .await;
            }
        }
        .boxed()
    }

    #[inline(never)]
    pub fn wait_until_completed(&self) -> BoxFuture<'_, anyhow::Result<()>> {
        async move {
            // TODO: rewrite, this polling is horrible
            let live = loop {
                let live = self.with_state(|s| match s {
                    ManagedTorrentState::Initializing(_) | ManagedTorrentState::Paused(_) => {
                        Ok(None)
                    }
                    ManagedTorrentState::Live(l) => Ok(Some(l.clone())),
                    ManagedTorrentState::Error(e) => bail!("{:?}", e),
                    ManagedTorrentState::None => bail!("bug: torrent state is None"),
                })?;
                if let Some(live) = live {
                    break live;
                }
                let _ = timeout(Duration::from_secs(1), self.state_change_notify.notified()).await;
            };

            live.wait_until_completed().await;
            Ok(())
        }
        .boxed()
    }

    pub(crate) fn update_only_files(&self, only_files: &HashSet<usize>) -> anyhow::Result<()> {
        let metadata = self.metadata.load();
        let metadata = metadata.as_ref().context("torrent is not resolved")?;

        let mut g = self.locked.write();
        if matches!(&g.state, ManagedTorrentState::Initializing(_)) {
            bail!("can't update initializing torrent");
        }
        g.priorities
            .update_only_files(&metadata.file_infos, only_files)?;
        let updated = g.priorities.clone();
        match &mut g.state {
            ManagedTorrentState::Initializing(_) => unreachable!(),
            ManagedTorrentState::Error(_) | ManagedTorrentState::None => {}
            ManagedTorrentState::Paused(p) => {
                p.set_file_priorities(&updated)?;
            }
            ManagedTorrentState::Live(l) => {
                l.set_file_priorities(&updated)?;
            }
        }
        Ok(())
    }
}

pub type ManagedTorrentHandle = Arc<ManagedTorrent>;

fn spawn_fatal_errors_receiver(
    state: &Arc<ManagedTorrent>,
    rx: tokio::sync::oneshot::Receiver<anyhow::Error>,
    token: CancellationToken,
) {
    let span = state.shared.span.clone();
    let id = state.shared.id;
    let info_hash = state.shared.info_hash;
    let state = Arc::downgrade(state);
    spawn_with_cancel::<&'static str>(
        debug_span!(parent: span, "fatal_errors_receiver"),
        "fatal_errors_receiver",
        token,
        async move {
            let e = match rx.await {
                Ok(e) => e,
                Err(_) => return Ok(()),
            };
            if let Some(state) = state.upgrade() {
                state.stop_with_error(e);
            } else {
                warn!(
                    ?id,
                    ?info_hash,
                    "tried to stop the torrent with error, but couldn't upgrade the arc"
                );
            }
            Ok(())
        },
    );
}

fn spawn_peer_adder(live: &Arc<TorrentStateLive>, mut peer_rx: PeerStream) {
    live.spawn(
        debug_span!(parent: live.torrent().span.clone(), "external_peer_adder"),
        format!("[{}]external_peer_adder", live.shared.id),
        {
            let live = live.clone();
            async move {
                let live = {
                    let weak = Arc::downgrade(&live);
                    drop(live);
                    weak
                };

                loop {
                    match timeout(Duration::from_secs(5), peer_rx.next()).await {
                        Ok(Some((peer, source))) => {
                            trace!(?peer, ?source, "received peer");
                            let live = match live.upgrade() {
                                Some(live) => live,
                                None => return Ok(()),
                            };
                            live.add_peer_if_not_seen(peer, source)?;
                        }
                        Ok(None) => {
                            debug!("peer_rx closed, closing peer adder");
                            return Ok(());
                        }
                        // If timeout, check if the torrent is live.
                        Err(_) if live.strong_count() == 0 => {
                            debug!("timed out waiting for peers, torrent isn't live, closing peer adder");
                            return Ok(());
                        }
                        Err(_) => continue,
                    }
                }
            }
        },
    );
}

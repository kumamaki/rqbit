use std::collections::HashSet;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, FuturesUnordered};
use parking_lot::Mutex;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span};
use url::Url;

use crate::protocol::{
    AnnounceJob, AnnounceOutcome, CompletedStatsSlot, InFlightCompleted, PendingCompleted,
    Protocol, SharedConfig, StoppedTarget, UdpTrackerResolveResult, execute_announce,
    send_completed_once, send_stopped_once,
};
use crate::redact::RedactedTrackerUrl;
use crate::tracker_comms_http::TrackerRequestEvent;
use crate::types::{
    ReannounceResult, STOPPED_ANNOUNCE_TIMEOUT, SetTrackersError, StoppedAnnounces,
    TorrentStatsProvider, TrackerCommsParams, TrackerCommsStats, TrackerFailureReason,
    TrackerOrigin, TrackerState, TrackerStatus,
};

/// Bounded channel capacity for peers handed from the announcer to the torrent.
const PEER_CHANNEL_CAPACITY: usize = 2048;
/// Exponential retry floor and ceiling after failed announces.
const RETRY_MIN: Duration = Duration::from_secs(10);
const RETRY_MAX: Duration = Duration::from_secs(600);
/// Default cooldown for manual `reannounce()` when a tracker omits `min_interval`
/// (which includes all UDP trackers).
const REANNOUNCE_FLOOR: Duration = Duration::from_secs(60);

type PendingAnnounce = BoxFuture<'static, Option<AnnounceOutcome>>;

enum DueJob {
    Regular(AnnounceJob),
    Completed {
        stats_slot: CompletedStatsSlot,
        outcome_rx: oneshot::Receiver<AnnounceOutcome>,
    },
}

struct TrackerEntry {
    id: u64,
    url: Url,
    origin: TrackerOrigin,
    protocol: Protocol,
    settled_state: TrackerState,
    seeders: Option<u32>,
    leechers: Option<u32>,
    next_at: Option<TokioInstant>,
    last_attempt: Option<TokioInstant>,
    min_interval: Option<Duration>,
    fails: u32,
    in_flight: bool,
    needs_started: bool,
    started_acked: bool,
    pending_completed: bool,
    in_flight_completed: Option<InFlightCompleted>,
    tracker_id: Option<String>,
    resolved: Option<UdpTrackerResolveResult>,
    disabled: bool,
}

impl TrackerEntry {
    fn new(id: u64, url: Url, origin: TrackerOrigin, supports_ipv6: bool) -> Self {
        let protocol = Protocol::from_url(&url);
        let ipv6_unsupported = protocol == Protocol::Udp
            && matches!(url.host(), Some(url::Host::Ipv6(_)))
            && !supports_ipv6;
        let udp_missing_host_or_port =
            protocol == Protocol::Udp && (url.host().is_none() || url.port().is_none());

        let (disabled, settled_state) = if protocol == Protocol::Unsupported {
            debug!(
                tracker = %RedactedTrackerUrl(&url),
                "unsupported tracker scheme"
            );
            (
                true,
                TrackerState::Failing {
                    reason: TrackerFailureReason::Unreachable,
                },
            )
        } else if ipv6_unsupported || udp_missing_host_or_port {
            debug!(
                tracker = %RedactedTrackerUrl(&url),
                "skipping unusable UDP tracker"
            );
            (
                true,
                TrackerState::Failing {
                    reason: TrackerFailureReason::Unreachable,
                },
            )
        } else {
            (false, TrackerState::Waiting)
        };

        Self {
            id,
            url,
            origin,
            protocol,
            settled_state,
            seeders: None,
            leechers: None,
            next_at: None,
            last_attempt: None,
            min_interval: None,
            fails: 0,
            in_flight: false,
            needs_started: true,
            started_acked: false,
            pending_completed: false,
            in_flight_completed: None,
            tracker_id: None,
            resolved: None,
            disabled,
        }
    }

    fn begin_run(&mut self) {
        if self.disabled {
            return;
        }
        self.settled_state = TrackerState::Waiting;
        self.next_at = None;
        self.fails = 0;
        self.in_flight = false;
        self.needs_started = true;
        self.started_acked = false;
        self.pending_completed = false;
        self.in_flight_completed = None;
    }

    fn next_event(&self) -> Option<TrackerRequestEvent> {
        if self.needs_started {
            Some(TrackerRequestEvent::Started)
        } else if self.pending_completed {
            Some(TrackerRequestEvent::Completed)
        } else {
            None
        }
    }

    fn reannounce_cooldown(&self) -> Duration {
        self.min_interval.unwrap_or(REANNOUNCE_FLOOR)
    }

    fn status(&self, running: bool, is_active: bool) -> TrackerStatus {
        let state = if self.in_flight && is_active {
            TrackerState::Announcing
        } else {
            self.settled_state.clone()
        };
        let next_announce = if running && is_active && !self.in_flight && !self.disabled {
            self.next_at.map(|at| {
                let remaining = at.saturating_duration_since(TokioInstant::now());
                Instant::now() + remaining
            })
        } else {
            None
        };
        TrackerStatus {
            url: self.url.clone(),
            origin: self.origin,
            state,
            seeders: self.seeders,
            leechers: self.leechers,
            next_announce,
        }
    }

    fn take_stopped_target(&mut self, include_completed: bool) -> Option<StoppedTarget> {
        let in_flight_completed = self.in_flight_completed.take();
        let pending_completed = std::mem::take(&mut self.pending_completed);
        if !self.started_acked || self.disabled {
            return None;
        }
        let completed = if !include_completed {
            PendingCompleted::None
        } else if let Some(in_flight) = in_flight_completed {
            PendingCompleted::InFlight(in_flight)
        } else if pending_completed {
            PendingCompleted::Send
        } else {
            PendingCompleted::None
        };
        Some(StoppedTarget {
            url: self.url.clone(),
            protocol: self.protocol,
            tracker_id: self.tracker_id.clone(),
            resolved: self.resolved,
            completed,
        })
    }
}

struct ActiveRun {
    id: u64,
    cancel: CancellationToken,
    wake: Arc<Notify>,
    peer_tx: mpsc::Sender<SocketAddr>,
}

struct TrackersState {
    next_entry_id: u64,
    next_run_id: u64,
    entries: Vec<TrackerEntry>,
    is_private: bool,
    active_private_id: Option<u64>,
    active_run: Option<ActiveRun>,
    suppressed_stopped: bool,
    active_stopped: Vec<StoppedAnnounces>,
}

impl TrackersState {
    fn is_entry_active(&self, entry_id: u64) -> bool {
        !self.is_private || self.active_private_id == Some(entry_id)
    }

    fn first_usable_id(&self) -> Option<u64> {
        self.entries.iter().find(|e| !e.disabled).map(|e| e.id)
    }

    fn next_usable_id(&self, after_id: u64) -> Option<u64> {
        let usable: Vec<u64> = self
            .entries
            .iter()
            .filter(|e| !e.disabled)
            .map(|e| e.id)
            .collect();
        if usable.len() <= 1 {
            return None;
        }
        let pos = usable.iter().position(|&id| id == after_id)?;
        Some(usable[(pos + 1) % usable.len()])
    }
}

/// Per-torrent tracker announcer owning every tracker's state, event machine,
/// dynamic tracker set, and detached `stopped` announces.
pub struct TorrentTrackers {
    config: Arc<SharedConfig>,
    stats: Box<dyn TorrentStatsProvider>,
    /// Lock order: torrent state first, then this lock; never call `self.stats.get()` while holding it.
    state: Mutex<TrackersState>,
}

impl fmt::Debug for TorrentTrackers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let g = self.state.lock();
        f.debug_struct("TorrentTrackers")
            .field("info_hash", &self.config.info_hash)
            .field("is_private", &g.is_private)
            .field("running", &g.active_run.is_some())
            .field("tracker_count", &g.entries.len())
            .finish()
    }
}

impl TorrentTrackers {
    pub fn new(
        torrent_trackers: Vec<Url>,
        added_trackers: Vec<Url>,
        params: TrackerCommsParams,
    ) -> Arc<Self> {
        let supports_ipv6 = params.udp_client.supports_ipv6();
        let mut entries = Vec::new();
        let mut seen = HashSet::new();
        let mut next_id = 1u64;

        for url in torrent_trackers {
            if seen.insert(url.clone()) {
                entries.push(TrackerEntry::new(
                    next_id,
                    url,
                    TrackerOrigin::Torrent,
                    supports_ipv6,
                ));
                next_id += 1;
            }
        }
        if !params.is_private {
            for url in added_trackers {
                if seen.insert(url.clone()) {
                    entries.push(TrackerEntry::new(
                        next_id,
                        url,
                        TrackerOrigin::Added,
                        supports_ipv6,
                    ));
                    next_id += 1;
                }
            }
        }

        let active_private_id = if params.is_private {
            entries.iter().find(|e| !e.disabled).map(|e| e.id)
        } else {
            None
        };

        let config = Arc::new(SharedConfig {
            info_hash: params.info_hash,
            peer_id: params.peer_id,
            key: rand::random(),
            announce_port: params.announce_port,
            force_interval: params.force_interval,
            http_client: params.http_client,
            udp_client: params.udp_client,
            session_cancel: params.session_cancel,
            enabled: params.enabled,
        });

        Arc::new(Self {
            config,
            stats: params.stats,
            state: Mutex::new(TrackersState {
                next_entry_id: next_id,
                next_run_id: 0,
                entries,
                is_private: params.is_private,
                active_private_id,
                active_run: None,
                suppressed_stopped: false,
                active_stopped: Vec::new(),
            }),
        })
    }

    /// Snapshot of every configured tracker's state, counts, and next announce.
    pub fn statuses(&self) -> Vec<TrackerStatus> {
        let g = self.state.lock();
        let running = g.active_run.is_some() && self.config.enabled;
        g.entries
            .iter()
            .map(|e| e.status(running, g.is_entry_active(e.id)))
            .collect()
    }

    /// Returns whether this torrent is marked private.
    pub fn is_private(&self) -> bool {
        self.state.lock().is_private
    }

    /// Returns whether announcing is enabled and at least one usable tracker exists.
    pub fn has_active_trackers(&self) -> bool {
        self.config.enabled && self.state.lock().entries.iter().any(|e| !e.disabled)
    }

    /// Starts (or restarts) announcing for a fresh run and returns the stream of
    /// discovered peers.
    pub fn start(self: &Arc<Self>) -> BoxStream<'static, SocketAddr> {
        let (tx, mut rx) = mpsc::channel(PEER_CHANNEL_CAPACITY);
        let run_cancel = self.config.session_cancel.child_token();
        let wake = Arc::new(Notify::new());

        let run_id = {
            let mut g = self.state.lock();
            if let Some(prev) = g.active_run.take() {
                prev.cancel.cancel();
            }
            for entry in &mut g.entries {
                entry.begin_run();
            }
            if g.is_private {
                g.active_private_id = g.first_usable_id();
            } else {
                g.active_private_id = None;
            }
            g.next_run_id += 1;
            let run_id = g.next_run_id;
            if self.config.enabled {
                g.active_run = Some(ActiveRun {
                    id: run_id,
                    cancel: run_cancel.clone(),
                    wake: Arc::clone(&wake),
                    peer_tx: tx,
                });
            }
            run_id
        };

        if self.config.enabled {
            let this = Arc::clone(self);
            let span = debug_span!(
                parent: None,
                "torrent_trackers",
                info_hash = ?self.config.info_hash
            );
            tokio::spawn(
                async move {
                    this.driver_loop(run_id, run_cancel, wake).await;
                }
                .instrument(span),
            );
        }

        let stream = futures::stream::poll_fn(move |cx| rx.poll_recv(cx));
        stream.boxed()
    }

    /// Marks the whole torrent as completed while running, scheduling one
    /// `completed` announce per active tracker. Never called for torrents that
    /// were already complete when started.
    pub fn completed(&self) {
        let wake = {
            let mut g = self.state.lock();
            if !self.config.enabled || g.suppressed_stopped {
                return;
            }
            let Some(wake) = g.active_run.as_ref().map(|r| Arc::clone(&r.wake)) else {
                return;
            };
            let is_private = g.is_private;
            let active_private_id = g.active_private_id;
            let now = TokioInstant::now();
            let mut should_wake = false;
            for entry in &mut g.entries {
                if entry.disabled || (is_private && active_private_id != Some(entry.id)) {
                    continue;
                }
                entry.pending_completed = true;
                if !entry.in_flight {
                    entry.next_at = Some(now);
                    should_wake = true;
                }
            }
            should_wake.then_some(wake)
        };
        if let Some(wake) = wake {
            wake.notify_one();
        }
    }

    /// Requests an immediate announce for eligible trackers, respecting each
    /// tracker's clamped `min_interval` (or the 60s default floor).
    pub fn reannounce(&self) -> ReannounceResult {
        let now = TokioInstant::now();
        let (result, wake) = {
            let mut g = self.state.lock();
            if !self.config.enabled {
                return ReannounceResult::NoTrackers;
            }
            let Some(run_wake) = g.active_run.as_ref().map(|r| Arc::clone(&r.wake)) else {
                return ReannounceResult::NotRunning;
            };
            let is_private = g.is_private;
            let active_private_id = g.active_private_id;

            let eligible_count = g
                .entries
                .iter()
                .filter(|e| !e.disabled && (!is_private || active_private_id == Some(e.id)))
                .count();
            if eligible_count == 0 {
                return ReannounceResult::NoTrackers;
            }

            let mut announced_any = false;
            let mut should_wake = false;
            let mut shortest_wait: Option<Duration> = None;

            for entry in &mut g.entries {
                if entry.disabled || (is_private && active_private_id != Some(entry.id)) {
                    continue;
                }
                if entry.in_flight {
                    announced_any = true;
                    continue;
                }
                let earliest = entry
                    .last_attempt
                    .map(|last| last + entry.reannounce_cooldown());
                match earliest {
                    Some(at) if at > now => {
                        let wait = at.saturating_duration_since(now);
                        shortest_wait = Some(shortest_wait.map_or(wait, |prev| prev.min(wait)));
                    }
                    _ => {
                        entry.next_at = Some(now);
                        announced_any = true;
                        should_wake = true;
                    }
                }
            }

            let result = if announced_any {
                ReannounceResult::Announced
            } else {
                ReannounceResult::TooSoon {
                    wait: shortest_wait.unwrap_or(REANNOUNCE_FLOOR),
                }
            };
            (result, should_wake.then_some(run_wake))
        };

        if let Some(wake) = wake {
            wake.notify_one();
        }
        result
    }

    /// Replaces the set of `Added` trackers while leaving `Torrent`-origin
    /// trackers untouched. Unchanged added trackers preserve their state and
    /// timers; removed ones send `stopped` if they acknowledged `started`; new
    /// ones begin announcing right away if running.
    pub fn set_added_trackers(
        &self,
        new_added: impl IntoIterator<Item = Url>,
    ) -> Result<Option<StoppedAnnounces>, SetTrackersError> {
        let requested: Vec<Url> = new_added.into_iter().collect();
        let supports_ipv6 = self.config.udp_client.supports_ipv6();
        let wake: Option<Arc<Notify>>;
        let removed_targets: Vec<StoppedTarget>;
        let should_send_stopped: bool;

        {
            let mut g = self.state.lock();
            if g.is_private && !requested.is_empty() {
                return Err(SetTrackersError::PrivateTorrent);
            }

            let torrent_urls: HashSet<Url> = g
                .entries
                .iter()
                .filter(|e| e.origin == TrackerOrigin::Torrent)
                .map(|e| e.url.clone())
                .collect();

            let mut desired_added = Vec::new();
            let mut desired_set = HashSet::new();
            for url in requested {
                if !torrent_urls.contains(&url) && desired_set.insert(url.clone()) {
                    desired_added.push(url);
                }
            }

            let mut existing_added = Vec::new();
            let mut kept_torrent = Vec::new();
            for entry in std::mem::take(&mut g.entries) {
                match entry.origin {
                    TrackerOrigin::Torrent => kept_torrent.push(entry),
                    TrackerOrigin::Added => existing_added.push(entry),
                }
            }

            let mut removed = Vec::new();
            let mut retained_added = Vec::new();
            for mut entry in existing_added {
                if desired_set.contains(&entry.url) {
                    retained_added.push(entry);
                } else if let Some(target) = entry.take_stopped_target(false) {
                    removed.push(target);
                }
            }

            let running_wake = g.active_run.as_ref().map(|r| Arc::clone(&r.wake));
            let is_running = running_wake.is_some();
            let mut added_any = false;
            let retained_urls: HashSet<Url> =
                retained_added.iter().map(|e| e.url.clone()).collect();
            for url in desired_added {
                if !retained_urls.contains(&url) {
                    let id = g.next_entry_id;
                    g.next_entry_id += 1;
                    let mut entry = TrackerEntry::new(id, url, TrackerOrigin::Added, supports_ipv6);
                    if is_running {
                        entry.begin_run();
                        added_any = true;
                    }
                    retained_added.push(entry);
                }
            }

            kept_torrent.extend(retained_added);
            g.entries = kept_torrent;
            should_send_stopped = is_running && self.config.enabled && !g.suppressed_stopped;
            removed_targets = removed;
            wake = if added_any { running_wake } else { None };
        }

        if let Some(wake) = wake {
            wake.notify_one();
        }

        if should_send_stopped && !removed_targets.is_empty() {
            let stats = self.stats.get();
            let handle = self.spawn_stopped_targets(removed_targets, stats);
            Ok(Some(handle))
        } else {
            Ok(None)
        }
    }

    /// Marks the torrent private (e.g. once magnet metadata reveals `private=1`),
    /// drops every `Added` tracker, and keeps only the first usable torrent
    /// tracker active, sending `stopped` to any dropped or deactivated tracker
    /// that already acknowledged `started`.
    pub fn mark_private_and_drop_added(&self) -> Option<StoppedAnnounces> {
        let removed_targets: Vec<StoppedTarget>;
        let should_send_stopped: bool;

        {
            let mut g = self.state.lock();
            g.is_private = true;
            let mut removed = Vec::new();
            let mut kept = Vec::new();
            for mut entry in std::mem::take(&mut g.entries) {
                match entry.origin {
                    TrackerOrigin::Torrent => kept.push(entry),
                    TrackerOrigin::Added => {
                        if let Some(target) = entry.take_stopped_target(false) {
                            removed.push(target);
                        }
                    }
                }
            }
            let active_id = kept.iter().find(|e| !e.disabled).map(|e| e.id);
            for entry in &mut kept {
                if Some(entry.id) != active_id {
                    if let Some(target) = entry.take_stopped_target(false) {
                        removed.push(target);
                    }
                    if !entry.disabled {
                        entry.begin_run();
                    }
                }
            }
            g.entries = kept;
            g.active_private_id = active_id;
            should_send_stopped =
                g.active_run.is_some() && self.config.enabled && !g.suppressed_stopped;
            removed_targets = removed;
        }

        if should_send_stopped && !removed_targets.is_empty() {
            let stats = self.stats.get();
            Some(self.spawn_stopped_targets(removed_targets, stats))
        } else {
            None
        }
    }

    /// Suppresses future `stopped` (and owed `completed`) announces and cancels
    /// any already in flight (for closed tunnel or app quit).
    pub fn suppress_stopped_announces(&self) {
        let active: Vec<StoppedAnnounces> = {
            let mut g = self.state.lock();
            g.suppressed_stopped = true;
            for entry in &mut g.entries {
                entry.pending_completed = false;
                entry.in_flight_completed = None;
            }
            std::mem::take(&mut g.active_stopped)
        };
        for handle in active {
            handle.cancel();
        }
    }

    /// Stops regular announcing and spawns detached `stopped` announces for
    /// every tracker that acknowledged `started` (unless suppressed).
    ///
    /// Any `completed` announce already in flight on a tracker is allowed to
    /// finish (never cancelled and resent); an owed `completed` not yet sent is
    /// sent once; then `stopped` follows on the same tracker.
    ///
    /// Pass `final_stats` snapshotted before closing files / dropping the
    /// torrent so the detached task holds zero torrent references.
    pub fn stop(&self, final_stats: Option<TrackerCommsStats>) -> StoppedAnnounces {
        let stats = final_stats.unwrap_or_else(|| self.stats.get());
        let targets: Vec<StoppedTarget>;
        let should_send: bool;

        {
            let mut g = self.state.lock();
            if let Some(run) = g.active_run.take() {
                run.cancel.cancel();
            }
            should_send = self.config.enabled && !g.suppressed_stopped;
            targets = g
                .entries
                .iter_mut()
                .filter_map(|entry| {
                    let target = entry.take_stopped_target(should_send);
                    entry.in_flight = false;
                    entry.started_acked = false;
                    entry.next_at = None;
                    target
                })
                .collect();
        }

        if should_send && !targets.is_empty() {
            self.spawn_stopped_targets(targets, stats)
        } else {
            StoppedAnnounces::completed()
        }
    }

    /// Waits up to `timeout` for all in-flight `stopped` announces spawned by
    /// this announcer to finish.
    pub async fn wait_stopped(&self, timeout: Duration) -> bool {
        let handles: Vec<StoppedAnnounces> = self.state.lock().active_stopped.clone();
        if handles.is_empty() {
            return true;
        }
        tokio::time::timeout(
            timeout,
            futures::future::join_all(handles.into_iter().map(|h| h.fut)),
        )
        .await
        .is_ok()
    }

    fn spawn_stopped_targets(
        &self,
        targets: Vec<StoppedTarget>,
        stats: TrackerCommsStats,
    ) -> StoppedAnnounces {
        if self.config.session_cancel.is_cancelled() {
            return StoppedAnnounces::completed();
        }
        let config = Arc::clone(&self.config);
        // Child of `session_cancel` so dropping a session cancels in-flight `stopped`
        // announces immediately; `Session::stop()` awaits `wait_stopped` before cancelling.
        let cancel = self.config.session_cancel.child_token();
        let cancel_child = cancel.clone();
        let span = debug_span!(
            parent: None,
            "tracker_stopped",
            info_hash = ?config.info_hash,
            count = targets.len()
        );

        let fut = tokio::spawn(
            async move {
                let mut futs = FuturesUnordered::new();
                for mut target in targets {
                    let cfg = Arc::clone(&config);
                    futs.push(async move {
                        match std::mem::replace(&mut target.completed, PendingCompleted::None) {
                            PendingCompleted::None => {}
                            PendingCompleted::InFlight(in_flight) => {
                                in_flight.supply_stats(stats);
                                in_flight.wait().await;
                            }
                            PendingCompleted::Send => {
                                let _ = send_completed_once(&cfg, &target, stats).await;
                            }
                        }
                        let _ = send_stopped_once(&cfg, &target, stats).await;
                    });
                }
                let run_all = async { while futs.next().await.is_some() {} };
                tokio::select! {
                    biased;
                    _ = cancel_child.cancelled() => {},
                    _ = tokio::time::timeout(STOPPED_ANNOUNCE_TIMEOUT, run_all) => {},
                }
            }
            .instrument(span),
        )
        .map(|_| ())
        .boxed()
        .shared();

        let handle = StoppedAnnounces { fut, cancel };
        let mut g = self.state.lock();
        g.active_stopped.retain(|h| h.fut.peek().is_none());
        g.active_stopped.push(handle.clone());
        handle
    }

    // MARK: - Driver loop

    async fn driver_loop(
        self: Arc<Self>,
        run_id: u64,
        run_cancel: CancellationToken,
        wake: Arc<Notify>,
    ) {
        let mut in_flight: FuturesUnordered<PendingAnnounce> = FuturesUnordered::new();

        while let Some((due_jobs, next_deadline)) = self.collect_due_jobs(run_id) {
            for due in due_jobs {
                let stats = self.stats.get();
                match due {
                    DueJob::Regular(job) => {
                        let cfg = Arc::clone(&self.config);
                        in_flight.push(
                            async move { Some(execute_announce(&cfg, job, stats).await) }.boxed(),
                        );
                    }
                    DueJob::Completed {
                        stats_slot,
                        outcome_rx,
                    } => {
                        stats_slot.send(stats);
                        in_flight.push(async move { outcome_rx.await.ok() }.boxed());
                    }
                }
            }

            let sleep_fut = async {
                match next_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            };

            tokio::select! {
                biased;
                _ = run_cancel.cancelled() => {
                    break;
                }
                _ = wake.notified() => {}
                Some(outcome) = in_flight.next(), if !in_flight.is_empty() => {
                    if let Some(outcome) = outcome
                        && !self.apply_outcome(run_id, outcome)
                    {
                        break;
                    }
                }
                _ = sleep_fut => {}
            }
        }
    }

    fn collect_due_jobs(&self, run_id: u64) -> Option<(Vec<DueJob>, Option<TokioInstant>)> {
        let now = TokioInstant::now();
        let mut g = self.state.lock();
        if g.active_run.as_ref().is_none_or(|r| r.id != run_id) {
            return None;
        }

        let is_private = g.is_private;
        let active_private_id = g.active_private_id;
        let mut jobs = Vec::new();
        let mut earliest: Option<TokioInstant> = None;

        for entry in &mut g.entries {
            if entry.disabled || (is_private && active_private_id != Some(entry.id)) {
                continue;
            }
            if entry.in_flight {
                continue;
            }
            match entry.next_at {
                Some(at) if at > now => {
                    earliest = Some(earliest.map_or(at, |prev| prev.min(at)));
                }
                _ => {
                    let event = entry.next_event();
                    entry.in_flight = true;
                    entry.last_attempt = Some(now);
                    entry.next_at = None;
                    let job = AnnounceJob {
                        entry_id: entry.id,
                        url: entry.url.clone(),
                        protocol: entry.protocol,
                        event,
                        tracker_id: entry.tracker_id.clone(),
                        resolved: entry.resolved,
                    };
                    if event == Some(TrackerRequestEvent::Completed) {
                        // Spawn `completed` under its own child of `session_cancel` and store
                        // the handle on the entry atomically under `self.state` so `stop()`
                        // can hand over the in-flight request without cancelling or resending.
                        // Stats are read after releasing `self.state` and sent over `stats_slot`.
                        let cancel = self.config.session_cancel.child_token();
                        let cancel_child = cancel.clone();
                        let (stats_tx, stats_rx) = oneshot::channel();
                        let stats_slot = CompletedStatsSlot::new(stats_tx);
                        let (outcome_tx, outcome_rx) = oneshot::channel();
                        let cfg = Arc::clone(&self.config);
                        let span = debug_span!(
                            parent: None,
                            "tracker_completed_inflight",
                            info_hash = ?self.config.info_hash
                        );
                        let completed_fut = tokio::spawn(
                            async move {
                                let stats = tokio::select! {
                                    biased;
                                    _ = cancel_child.cancelled() => return,
                                    res = stats_rx => match res {
                                        Ok(stats) => stats,
                                        Err(_) => return,
                                    },
                                };
                                let outcome = tokio::select! {
                                    biased;
                                    _ = cancel_child.cancelled() => return,
                                    outcome = execute_announce(&cfg, job, stats) => outcome,
                                };
                                let _ = outcome_tx.send(outcome);
                            }
                            .instrument(span),
                        )
                        .map(|_| ())
                        .boxed()
                        .shared();
                        entry.in_flight_completed = Some(InFlightCompleted::new(
                            completed_fut,
                            cancel,
                            stats_slot.clone(),
                        ));
                        jobs.push(DueJob::Completed {
                            stats_slot,
                            outcome_rx,
                        });
                    } else {
                        jobs.push(DueJob::Regular(job));
                    }
                }
            }
        }

        Some((jobs, earliest))
    }

    /// Returns `true` if `run_id` is still the current run, `false` if stale.
    fn apply_outcome(&self, run_id: u64, outcome: AnnounceOutcome) -> bool {
        let now = TokioInstant::now();
        let (peers_to_send, peer_tx, failover_stopped) = {
            let mut g = self.state.lock();
            let Some(peer_tx) = g
                .active_run
                .as_ref()
                .filter(|r| r.id == run_id)
                .map(|r| r.peer_tx.clone())
            else {
                return false;
            };
            let is_private = g.is_private;
            let suppressed_stopped = g.suppressed_stopped;
            let next_private = if is_private && g.active_private_id == Some(outcome.entry_id) {
                g.next_usable_id(outcome.entry_id)
            } else {
                None
            };

            let Some(entry) = g.entries.iter_mut().find(|e| e.id == outcome.entry_id) else {
                return true;
            };
            entry.in_flight = false;
            if outcome.event == Some(TrackerRequestEvent::Completed) {
                entry.in_flight_completed = None;
            }

            match outcome.result {
                Ok(success) => {
                    entry.fails = 0;
                    if outcome.event == Some(TrackerRequestEvent::Started) {
                        entry.needs_started = false;
                        entry.started_acked = true;
                    }
                    if outcome.event == Some(TrackerRequestEvent::Completed) {
                        entry.pending_completed = false;
                    }
                    entry.settled_state = TrackerState::Working {
                        warning: success.warning,
                    };
                    if let Some(s) = success.seeders {
                        entry.seeders = Some(s);
                    }
                    if let Some(l) = success.leechers {
                        entry.leechers = Some(l);
                    }
                    if let Some(id) = success.tracker_id {
                        entry.tracker_id = Some(id);
                    }
                    if let Some(resolved) = success.resolved {
                        entry.resolved = Some(resolved);
                    }
                    entry.min_interval = success.min_interval;

                    // If `completed` arrived while `started` was in flight, send it immediately.
                    if entry.pending_completed {
                        entry.next_at = Some(now);
                    } else {
                        let interval = self.config.force_interval.unwrap_or(success.interval);
                        entry.next_at = Some(now + interval);
                    }

                    (success.peers, Some(peer_tx), None)
                }
                Err(reason) => {
                    entry.fails = entry.fails.saturating_add(1);
                    let shift = (entry.fails - 1).min(10);
                    let backoff = RETRY_MIN.saturating_mul(1u32 << shift).min(RETRY_MAX);
                    entry.settled_state = TrackerState::Failing { reason };
                    entry.next_at = Some(now + backoff);

                    let mut left_target = None;
                    let mut carry_completed = false;
                    if is_private && let Some(next_id) = next_private {
                        carry_completed = entry.pending_completed
                            || outcome.event == Some(TrackerRequestEvent::Completed);
                        if !suppressed_stopped && self.config.enabled {
                            left_target = entry.take_stopped_target(false);
                        } else {
                            let _ = entry.take_stopped_target(false);
                        }
                        entry.started_acked = false;
                        entry.needs_started = true;
                        g.active_private_id = Some(next_id);
                    }
                    if carry_completed
                        && let Some(next_id) = next_private
                        && let Some(next_entry) = g.entries.iter_mut().find(|e| e.id == next_id)
                    {
                        next_entry.pending_completed = true;
                    }

                    (Vec::new(), None, left_target)
                }
            }
        };

        if let Some(target) = failover_stopped {
            let stats = self.stats.get();
            let _ = self.spawn_stopped_targets(vec![target], stats);
        }

        if let Some(tx) = peer_tx {
            for peer in peers_to_send {
                let _ = tx.try_send(peer);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MAX_HTTP_RESPONSE_BYTES;
    use crate::MAX_TRACKER_TEXT_BYTES;
    use crate::protocol::MAX_INTERVAL_CLAMP;
    use crate::tracker_comms_udp::{self, UdpTrackerClient};
    use crate::types::UNKNOWN_LEFT_BYTES;
    use librqbit_core::hash_id::Id20;
    use librqbit_core::http::{HttpClient, HttpResponse};
    use librqbit_core::network::{BoxAsyncStream, Network, UdpError, UdpSocket as CoreUdpSocket};
    use std::collections::VecDeque;
    use std::io;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

    #[derive(Debug)]
    struct AtomicStats {
        stats: Mutex<TrackerCommsStats>,
    }

    impl AtomicStats {
        fn new(stats: TrackerCommsStats) -> Arc<Self> {
            Arc::new(Self {
                stats: Mutex::new(stats),
            })
        }

        fn set(&self, stats: TrackerCommsStats) {
            *self.stats.lock() = stats;
        }
    }

    struct SharedStats(Arc<AtomicStats>);

    impl TorrentStatsProvider for SharedStats {
        fn get(&self) -> TrackerCommsStats {
            *self.0.stats.lock()
        }
    }

    #[derive(Clone, Debug)]
    struct RecordedHttpRequest {
        url: Url,
        event: Option<String>,
        left: Option<u64>,
    }

    enum ScriptedHttpReply {
        Immediate(io::Result<HttpResponse>),
        Gated {
            arrived: Mutex<Option<oneshot::Sender<RecordedHttpRequest>>>,
            release: Arc<Notify>,
            reply: io::Result<HttpResponse>,
        },
    }

    struct ScriptedHttpClient {
        replies: Mutex<VecDeque<ScriptedHttpReply>>,
        tx: mpsc::UnboundedSender<RecordedHttpRequest>,
    }

    impl fmt::Debug for ScriptedHttpClient {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("ScriptedHttpClient").finish()
        }
    }

    impl ScriptedHttpClient {
        fn new(
            replies: Vec<ScriptedHttpReply>,
        ) -> (Arc<Self>, mpsc::UnboundedReceiver<RecordedHttpRequest>) {
            let (tx, rx) = mpsc::unbounded_channel();
            (
                Arc::new(Self {
                    replies: Mutex::new(replies.into()),
                    tx,
                }),
                rx,
            )
        }
    }

    fn parse_recorded_http(url_str: &str) -> RecordedHttpRequest {
        let url = Url::parse(url_str).unwrap();
        let mut event = None;
        let mut left = None;
        for (k, v) in url.query_pairs() {
            match k.as_ref() {
                "event" => event = Some(v.into_owned()),
                "left" => left = v.parse().ok(),
                _ => {}
            }
        }
        RecordedHttpRequest { url, event, left }
    }

    impl HttpClient for ScriptedHttpClient {
        fn get<'a>(&'a self, url: &'a str) -> BoxFuture<'a, io::Result<HttpResponse>> {
            let rec = parse_recorded_http(url);
            let _ = self.tx.send(rec.clone());
            let scripted = self.replies.lock().pop_front();
            Box::pin(async move {
                match scripted {
                    Some(ScriptedHttpReply::Immediate(res)) => res,
                    Some(ScriptedHttpReply::Gated {
                        arrived,
                        release,
                        reply,
                    }) => {
                        if let Some(tx) = arrived.lock().take() {
                            let _ = tx.send(rec);
                        }
                        release.notified().await;
                        reply
                    }
                    None => Ok(HttpResponse {
                        status: 200,
                        body: bencode_ok_response(60, None, None, None, None, &[]),
                    }),
                }
            })
        }
    }

    fn bencode_ok_response(
        interval: u64,
        min_interval: Option<u64>,
        seeders: Option<u32>,
        leechers: Option<u32>,
        warning: Option<&str>,
        peers: &[SocketAddrV4],
    ) -> bytes::Bytes {
        let mut out = Vec::new();
        out.extend_from_slice(b"d");
        if let Some(s) = seeders {
            out.extend_from_slice(format!("8:completei{s}e").as_bytes());
        }
        if let Some(l) = leechers {
            out.extend_from_slice(format!("10:incompletei{l}e").as_bytes());
        }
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
        if let Some(w) = warning {
            out.extend_from_slice(format!("15:warning message{}:{w}", w.len()).as_bytes());
        }
        out.extend_from_slice(b"e");
        out.into()
    }

    struct InMemoryUdpTrackerNetwork {
        supports_ipv6: bool,
        resolved_addrs: Mutex<Vec<SocketAddr>>,
        events_tx: mpsc::UnboundedSender<(SocketAddr, u32, u64)>,
        peer_v4: SocketAddrV4,
        peer_v6: SocketAddrV6,
        interval_secs: u32,
        seeders: u32,
        leechers: u32,
    }

    impl fmt::Debug for InMemoryUdpTrackerNetwork {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("InMemoryUdpTrackerNetwork").finish()
        }
    }

    struct InMemoryUdpSocket {
        incoming_tx: mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
        incoming_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>>,
        events_tx: mpsc::UnboundedSender<(SocketAddr, u32, u64)>,
        peer_v4: SocketAddrV4,
        peer_v6: SocketAddrV6,
        interval_secs: u32,
        seeders: u32,
        leechers: u32,
    }

    impl CoreUdpSocket for InMemoryUdpSocket {
        fn local_addr(&self) -> io::Result<SocketAddr> {
            Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        }

        fn send_to<'a>(
            &'a self,
            buf: &'a [u8],
            target: SocketAddr,
        ) -> BoxFuture<'a, Result<usize, UdpError>> {
            Box::pin(async move {
                if buf.len() < 16 {
                    return Ok(buf.len());
                }
                let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
                let tid = &buf[12..16];
                match action {
                    0 => {
                        let mut reply = Vec::with_capacity(16);
                        reply.extend_from_slice(&0u32.to_be_bytes());
                        reply.extend_from_slice(tid);
                        reply.extend_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
                        let _ = self.incoming_tx.send((reply, target));
                    }
                    1 if buf.len() >= 98 => {
                        let left = u64::from_be_bytes(buf[64..72].try_into().unwrap());
                        let event = u32::from_be_bytes(buf[80..84].try_into().unwrap());
                        let _ = self.events_tx.send((target, event, left));
                        let mut reply = Vec::new();
                        reply.extend_from_slice(&1u32.to_be_bytes());
                        reply.extend_from_slice(tid);
                        reply.extend_from_slice(&self.interval_secs.to_be_bytes());
                        reply.extend_from_slice(&self.leechers.to_be_bytes());
                        reply.extend_from_slice(&self.seeders.to_be_bytes());
                        match target {
                            SocketAddr::V4(_) => {
                                reply.extend_from_slice(&self.peer_v4.ip().octets());
                                reply.extend_from_slice(&self.peer_v4.port().to_be_bytes());
                            }
                            SocketAddr::V6(_) => {
                                reply.extend_from_slice(&self.peer_v6.ip().octets());
                                reply.extend_from_slice(&self.peer_v6.port().to_be_bytes());
                            }
                        }
                        let _ = self.incoming_tx.send((reply, target));
                    }
                    _ => {}
                }
                Ok(buf.len())
            })
        }

        fn recv_from<'a>(
            &'a self,
            buf: &'a mut [u8],
        ) -> BoxFuture<'a, Result<(usize, SocketAddr), UdpError>> {
            Box::pin(async move {
                let mut rx = self.incoming_rx.lock().await;
                match rx.recv().await {
                    Some((data, addr)) => {
                        let n = data.len().min(buf.len());
                        buf[..n].copy_from_slice(&data[..n]);
                        Ok((n, addr))
                    }
                    None => Err(UdpError::Closed),
                }
            })
        }
    }

    impl Network for InMemoryUdpTrackerNetwork {
        fn connect_tcp(&self, _addr: SocketAddr) -> BoxFuture<'_, io::Result<BoxAsyncStream>> {
            Box::pin(async { Err(io::Error::new(io::ErrorKind::Unsupported, "no tcp")) })
        }

        fn bind_udp(&self) -> BoxFuture<'_, io::Result<Arc<dyn CoreUdpSocket>>> {
            let (tx, rx) = mpsc::unbounded_channel();
            let sock = Arc::new(InMemoryUdpSocket {
                incoming_tx: tx,
                incoming_rx: tokio::sync::Mutex::new(rx),
                events_tx: self.events_tx.clone(),
                peer_v4: self.peer_v4,
                peer_v6: self.peer_v6,
                interval_secs: self.interval_secs,
                seeders: self.seeders,
                leechers: self.leechers,
            });
            Box::pin(async move { Ok(sock as Arc<dyn CoreUdpSocket>) })
        }

        fn resolve<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
        ) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>> {
            let addrs = self.resolved_addrs.lock().clone();
            Box::pin(async move {
                if addrs.is_empty() {
                    Err(io::Error::new(io::ErrorKind::NotFound, "no addresses"))
                } else {
                    Ok(addrs)
                }
            })
        }

        fn supports_ipv6(&self) -> bool {
            self.supports_ipv6
        }
    }

    async fn make_idle_udp_client(token: &CancellationToken) -> UdpTrackerClient {
        let (udp_tx, _udp_rx) = mpsc::unbounded_channel();
        let udp_net: Arc<dyn Network> = Arc::new(InMemoryUdpTrackerNetwork {
            supports_ipv6: false,
            resolved_addrs: Mutex::new(vec![]),
            events_tx: udp_tx,
            peer_v4: SocketAddrV4::new(Ipv4Addr::LOCALHOST, 1),
            peer_v6: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 1, 0, 0),
            interval_secs: 60,
            seeders: 0,
            leechers: 0,
        });
        UdpTrackerClient::new_with_network(token.clone(), udp_net)
            .await
            .unwrap()
    }

    fn test_params(
        http_client: Arc<dyn HttpClient>,
        udp_client: UdpTrackerClient,
        token: &CancellationToken,
        stats: Box<dyn TorrentStatsProvider>,
        is_private: bool,
    ) -> TrackerCommsParams {
        TrackerCommsParams {
            info_hash: Id20::default(),
            peer_id: Id20::default(),
            stats,
            force_interval: None,
            announce_port: 6881,
            http_client,
            udp_client,
            session_cancel: token.clone(),
            enabled: true,
            is_private,
        }
    }

    async fn wait_status<F>(trackers: &TorrentTrackers, mut pred: F) -> Vec<TrackerStatus>
    where
        F: FnMut(&[TrackerStatus]) -> bool,
    {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let statuses = trackers.statuses();
                if pred(&statuses) {
                    return statuses;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("timed out waiting for expected tracker status")
    }

    #[tokio::test(start_paused = true)]
    async fn test_announce_event_lifecycle_http_and_udp() {
        let token = CancellationToken::new();
        let peer_v4 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 10), 6881);
        let peer_v6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0);

        // Case 1: Fresh download -> started -> regular (none) -> completed (once) -> regular (none) -> stopped
        let (http, mut http_rx) = ScriptedHttpClient::new(vec![
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(60, Some(10), Some(7), Some(3), None, &[peer_v4]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(60, Some(10), Some(7), Some(3), None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(60, Some(10), Some(8), Some(2), None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(60, Some(10), Some(8), Some(2), None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(60, None, None, None, None, &[]),
            })),
        ]);
        let (udp_tx, mut udp_rx) = mpsc::unbounded_channel();
        let udp_net: Arc<dyn Network> = Arc::new(InMemoryUdpTrackerNetwork {
            supports_ipv6: false,
            resolved_addrs: Mutex::new(vec![SocketAddr::from((
                Ipv4Addr::new(198, 51, 100, 1),
                6969,
            ))]),
            events_tx: udp_tx,
            peer_v4,
            peer_v6,
            interval_secs: 60,
            seeders: 4,
            leechers: 1,
        });
        let udp_client = UdpTrackerClient::new_with_network(token.clone(), udp_net)
            .await
            .unwrap();
        let stats = AtomicStats::new(TrackerCommsStats::Known {
            uploaded_bytes: 0,
            downloaded_bytes: 0,
            left_bytes: 1000,
        });

        let trackers = TorrentTrackers::new(
            vec![
                "http://tracker.test/announce".parse().unwrap(),
                "udp://tracker.test:6969/announce".parse().unwrap(),
            ],
            Vec::new(),
            test_params(
                http,
                udp_client.clone(),
                &token,
                Box::new(SharedStats(Arc::clone(&stats))),
                false,
            ),
        );

        let mut peers = trackers.start();
        let req1 = http_rx.recv().await.unwrap();
        assert_eq!(req1.event.as_deref(), Some("started"));
        assert_eq!(req1.left, Some(1000));
        let (_, udp_ev1, udp_left1) = udp_rx.recv().await.unwrap();
        assert_eq!(udp_ev1, tracker_comms_udp::EVENT_STARTED);
        assert_eq!(udp_left1, 1000);
        assert_eq!(peers.next().await, Some(SocketAddr::V4(peer_v4)));

        wait_status(&trackers, |s| {
            s.iter()
                .all(|e| matches!(e.state, TrackerState::Working { .. }))
        })
        .await;

        // Regular announce at `interval` sends no event.
        tokio::time::advance(Duration::from_secs(61)).await;
        let req2 = http_rx.recv().await.unwrap();
        assert_eq!(req2.event, None);
        let (_, udp_ev2, _) = udp_rx.recv().await.unwrap();
        assert_eq!(udp_ev2, tracker_comms_udp::EVENT_NONE);

        // Download finishes while running -> `completed` sent once.
        stats.set(TrackerCommsStats::Known {
            uploaded_bytes: 50,
            downloaded_bytes: 1000,
            left_bytes: 0,
        });
        trackers.completed();
        let req3 = http_rx.recv().await.unwrap();
        assert_eq!(req3.event.as_deref(), Some("completed"));
        assert_eq!(req3.left, Some(0));
        let (_, udp_ev3, udp_left3) = udp_rx.recv().await.unwrap();
        assert_eq!(udp_ev3, tracker_comms_udp::EVENT_COMPLETED);
        assert_eq!(udp_left3, 0);

        wait_status(&trackers, |s| {
            s.iter().all(|e| {
                matches!(e.state, TrackerState::Working { .. }) && e.next_announce.is_some()
            })
        })
        .await;

        // Next regular announce after `completed` sends no event again.
        tokio::time::advance(Duration::from_secs(61)).await;
        let req4 = http_rx.recv().await.unwrap();
        assert_eq!(req4.event, None);
        let (_, udp_ev4, _) = udp_rx.recv().await.unwrap();
        assert_eq!(udp_ev4, tracker_comms_udp::EVENT_NONE);

        // Stop sends `stopped` once to each tracker that acked `started`.
        let stopped = trackers.stop(Some(*stats.stats.lock()));
        assert!(stopped.wait(Duration::from_secs(2)).await);
        let req5 = http_rx.recv().await.unwrap();
        assert_eq!(req5.event.as_deref(), Some("stopped"));
        let (_, udp_ev5, _) = udp_rx.recv().await.unwrap();
        assert_eq!(udp_ev5, tracker_comms_udp::EVENT_STOPPED);

        // Case 2: Already-complete torrent -> started (left=0) -> regular (never completed) -> stopped
        let (http2, mut http2_rx) = ScriptedHttpClient::new(vec![]);
        let stats2 = AtomicStats::new(TrackerCommsStats::Known {
            uploaded_bytes: 0,
            downloaded_bytes: 0,
            left_bytes: 0,
        });
        let trackers2 = TorrentTrackers::new(
            vec!["http://seeder.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(
                http2,
                udp_client.clone(),
                &token,
                Box::new(SharedStats(stats2)),
                false,
            ),
        );
        let _stream2 = trackers2.start();
        let s1 = http2_rx.recv().await.unwrap();
        assert_eq!(s1.event.as_deref(), Some("started"));
        assert_eq!(s1.left, Some(0));
        wait_status(&trackers2, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;
        tokio::time::advance(Duration::from_secs(61)).await;
        let s2 = http2_rx.recv().await.unwrap();
        assert_eq!(s2.event, None);
        let stopped2 = trackers2.stop(None);
        assert!(stopped2.wait(Duration::from_secs(2)).await);
        let s3 = http2_rx.recv().await.unwrap();
        assert_eq!(s3.event.as_deref(), Some("stopped"));

        // Case 3: Unknown stats (e.g. unresolved magnet) reports non-zero `left`,
        // and stop before `started` answers sends zero `stopped`.
        let (arrived_tx, arrived_rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let (http3, mut http3_rx) = ScriptedHttpClient::new(vec![ScriptedHttpReply::Gated {
            arrived: Mutex::new(Some(arrived_tx)),
            release: Arc::clone(&release),
            reply: Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(60, None, None, None, None, &[]),
            }),
        }]);
        let trackers3 = TorrentTrackers::new(
            vec!["http://slow.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(http3, udp_client, &token, Box::new(()), false),
        );
        let _stream3 = trackers3.start();
        let arrived_req = arrived_rx.await.unwrap();
        assert_eq!(arrived_req.event.as_deref(), Some("started"));
        assert_eq!(arrived_req.left, Some(UNKNOWN_LEFT_BYTES));
        assert_eq!(
            http3_rx.recv().await.unwrap().event.as_deref(),
            Some("started")
        );

        let stopped3 = trackers3.stop(None);
        assert!(stopped3.wait(Duration::from_secs(1)).await);
        release.notify_waiters();
        tokio::task::yield_now().await;
        assert!(
            http3_rx.try_recv().is_err(),
            "must not send stopped when started was never acknowledged"
        );
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_stop_then_immediate_start_isolates_runs() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;

        let (old_arrived_tx, old_arrived_rx) = oneshot::channel();
        let old_release = Arc::new(Notify::new());
        let (http, mut http_rx) = ScriptedHttpClient::new(vec![
            ScriptedHttpReply::Gated {
                arrived: Mutex::new(Some(old_arrived_tx)),
                release: Arc::clone(&old_release),
                reply: Ok(HttpResponse {
                    status: 503,
                    body: bytes::Bytes::from_static(b"old-run-failure"),
                }),
            },
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, Some(9), Some(2), None, &[]),
            })),
        ]);

        let trackers = TorrentTrackers::new(
            vec!["http://restart.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(http, udp_client, &token, Box::new(()), false),
        );

        let _old_stream = trackers.start();
        let old_req = old_arrived_rx.await.unwrap();
        assert_eq!(old_req.event.as_deref(), Some("started"));
        let _ = http_rx.recv().await.unwrap();

        // Stop and immediately start before the old driver task is polled again.
        let _ = trackers.stop(None);
        let _new_stream = trackers.start();
        old_release.notify_waiters();

        // New run must send `started` and settle to Working (never stuck in Announcing
        // and never overwritten by the old run's 503).
        let new_req = tokio::time::timeout(Duration::from_secs(2), http_rx.recv())
            .await
            .expect("new run must send started immediately")
            .unwrap();
        assert_eq!(new_req.event.as_deref(), Some("started"));

        let statuses = wait_status(&trackers, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;
        assert_eq!(statuses[0].seeders, Some(9));
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_reannounce_respects_min_interval_60s_floor_and_regular_uses_interval() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;

        let (http, mut http_rx) = ScriptedHttpClient::new(vec![
            // interval=120, min_interval=30 -> regular announce waits 120s, manual reannounce 30s
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, Some(30), Some(1), Some(1), None, &[]),
            })),
            // interval=1 (below 5s clamp), no min_interval -> regular clamped to 5s, manual floor is 60s
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(1, None, Some(2), Some(1), None, &[]),
            })),
            // interval=999_999 (above 24h clamp), no min_interval -> regular clamped to 24h, manual floor 60s
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(999_999, None, Some(3), Some(1), None, &[]),
            })),
        ]);

        let trackers = TorrentTrackers::new(
            vec!["http://interval.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(http, udp_client.clone(), &token, Box::new(()), false),
        );

        assert_eq!(trackers.reannounce(), ReannounceResult::NotRunning);

        let _stream = trackers.start();
        assert_eq!(
            http_rx.recv().await.unwrap().event.as_deref(),
            Some("started")
        );
        wait_status(&trackers, |s| {
            matches!(s[0].state, TrackerState::Working { .. }) && s[0].next_announce.is_some()
        })
        .await;

        // Immediately after started: blocked by explicit min_interval (30s).
        match trackers.reannounce() {
            ReannounceResult::TooSoon { wait } => {
                assert!(wait >= Duration::from_secs(29) && wait <= Duration::from_secs(30));
            }
            other => panic!("expected TooSoon, got {other:?}"),
        }

        // Advance past min_interval (31s) but well before interval (120s): no automatic announce ran.
        tokio::time::advance(Duration::from_secs(31)).await;
        tokio::task::yield_now().await;
        assert!(
            http_rx.try_recv().is_err(),
            "regular announce must follow interval (120s), not min_interval (30s)"
        );

        // Manual reannounce now succeeds.
        assert_eq!(trackers.reannounce(), ReannounceResult::Announced);
        assert_eq!(http_rx.recv().await.unwrap().event, None);
        wait_status(&trackers, |s| s[0].seeders == Some(2)).await;

        // Second reply had interval=1 -> clamped to 5s (fires at +6s, not +4s).
        tokio::time::advance(Duration::from_secs(4)).await;
        tokio::task::yield_now().await;
        assert!(http_rx.try_recv().is_err());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(http_rx.recv().await.unwrap().event, None);
        wait_status(&trackers, |s| s[0].seeders == Some(3)).await;

        // Third reply omitted min_interval -> manual reannounce floor is 60s.
        match trackers.reannounce() {
            ReannounceResult::TooSoon { wait } => {
                assert!(
                    wait >= Duration::from_secs(59) && wait <= Duration::from_secs(60),
                    "expected ~60s default reannounce floor, got {wait:?}"
                );
            }
            other => panic!("expected TooSoon (~60s), got {other:?}"),
        }

        // Third reply had interval=999_999 -> clamped to 24h (86400s).
        let remaining = trackers.statuses()[0]
            .next_announce
            .unwrap()
            .saturating_duration_since(Instant::now());
        assert!(
            remaining <= MAX_INTERVAL_CLAMP
                && remaining >= MAX_INTERVAL_CLAMP - Duration::from_secs(2)
        );

        // Empty tracker list returns NoTrackers.
        let empty = TorrentTrackers::new(
            Vec::new(),
            Vec::new(),
            test_params(
                ScriptedHttpClient::new(vec![]).0,
                udp_client,
                &token,
                Box::new(()),
                false,
            ),
        );
        let _empty_stream = empty.start();
        assert_eq!(empty.reannounce(), ReannounceResult::NoTrackers);
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_private_torrent_announces_one_tracker_at_a_time_with_failover() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;

        let t1: Url = "http://priv1.test/announce".parse().unwrap();
        let t2: Url = "http://priv2.test/announce".parse().unwrap();

        let (http, mut http_rx) = ScriptedHttpClient::new(vec![
            // T1 `started` succeeds (interval=120, min_interval=30)
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, Some(30), Some(5), Some(1), None, &[]),
            })),
            // T1 `completed` fails with 503 -> triggers failover to T2 (carrying `completed`) + `stopped` to T1
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 503,
                body: bytes::Bytes::from_static(b"down"),
            })),
            // Next requests: T1 `stopped`, T2 `started`, and T2 `completed`
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, Some(6), Some(2), None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, Some(6), Some(2), None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, Some(6), Some(2), None, &[]),
            })),
        ]);

        let trackers = TorrentTrackers::new(
            vec![t1.clone(), t2.clone()],
            vec!["http://ignored-added.test/announce".parse().unwrap()],
            test_params(http, udp_client, &token, Box::new(()), true),
        );

        let _stream = trackers.start();
        let first = http_rx.recv().await.unwrap();
        assert_eq!(first.url.host_str(), Some("priv1.test"));
        assert_eq!(first.event.as_deref(), Some("started"));
        wait_status(&trackers, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;

        // T2 must NOT have been contacted; it reads Waiting with no next_announce.
        assert!(http_rx.try_recv().is_err());
        let statuses = trackers.statuses();
        assert_eq!(statuses.len(), 2);
        assert_eq!(statuses[1].url, t2);
        assert_eq!(statuses[1].state, TrackerState::Waiting);
        assert_eq!(statuses[1].next_announce, None);

        // `reannounce()` acts ONLY on T1 (blocked by T1's min_interval).
        assert!(matches!(
            trackers.reannounce(),
            ReannounceResult::TooSoon { .. }
        ));

        // Download completes while on T1; T1's `completed` fails with 503.
        trackers.completed();
        let fail_req = http_rx.recv().await.unwrap();
        assert_eq!(fail_req.url.host_str(), Some("priv1.test"));
        assert_eq!(fail_req.event.as_deref(), Some("completed"));

        // T1 failed after acking `started` with pending `completed`:
        // must send `stopped` to T1, `started` to T2, and then carry `completed` to T2!
        let next_three = [
            http_rx.recv().await.unwrap(),
            http_rx.recv().await.unwrap(),
            http_rx.recv().await.unwrap(),
        ];
        assert!(next_three.iter().any(|r| {
            r.url.host_str() == Some("priv1.test") && r.event.as_deref() == Some("stopped")
        }));
        let t2_events: Vec<Option<&str>> = next_three
            .iter()
            .filter(|r| r.url.host_str() == Some("priv2.test"))
            .map(|r| r.event.as_deref())
            .collect();
        assert_eq!(
            t2_events,
            vec![Some("started"), Some("completed")],
            "failover tracker must send started then carried completed"
        );

        let statuses = wait_status(&trackers, |s| {
            matches!(s[1].state, TrackerState::Working { .. })
                && s[1].seeders == Some(6)
                && s[1].next_announce.is_some()
        })
        .await;
        assert_eq!(statuses[0].next_announce, None);
        assert!(statuses[1].next_announce.is_some());
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_set_added_trackers_and_private_rules() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;

        let t_url: Url = "http://torrent.test/announce".parse().unwrap();
        let a1_url: Url = "http://added1.test/announce".parse().unwrap();
        let a2_url: Url = "http://added2.test/announce".parse().unwrap();
        let a3_url: Url = "http://added3.test/announce".parse().unwrap();

        let (http, mut http_rx) = ScriptedHttpClient::new(vec![]);
        let trackers = TorrentTrackers::new(
            vec![t_url.clone()],
            vec![a1_url.clone()],
            test_params(http, udp_client, &token, Box::new(()), false),
        );

        let _stream = trackers.start();
        let first_two = [http_rx.recv().await.unwrap(), http_rx.recv().await.unwrap()];
        assert!(
            first_two
                .iter()
                .all(|r| r.event.as_deref() == Some("started"))
        );
        wait_status(&trackers, |s| {
            s.len() == 2
                && s.iter()
                    .all(|e| matches!(e.state, TrackerState::Working { .. }))
        })
        .await;

        // Advance 30s before adding A2 while keeping A1: only A2 announces `started`,
        // and A1 keeps its existing timer (~30s left) instead of resetting to 60s.
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(
            trackers
                .set_added_trackers([a1_url.clone(), a2_url.clone()])
                .unwrap()
                .is_none()
        );
        let a2_req = http_rx.recv().await.unwrap();
        assert_eq!(a2_req.url.host_str(), Some("added2.test"));
        assert_eq!(a2_req.event.as_deref(), Some("started"));
        wait_status(&trackers, |s| {
            s.len() == 3
                && s.iter()
                    .all(|e| matches!(e.state, TrackerState::Working { .. }))
        })
        .await;
        let statuses = trackers.statuses();
        let a1_remaining = statuses
            .iter()
            .find(|s| s.url == a1_url)
            .unwrap()
            .next_announce
            .unwrap()
            .saturating_duration_since(Instant::now());
        let a2_remaining = statuses
            .iter()
            .find(|s| s.url == a2_url)
            .unwrap()
            .next_announce
            .unwrap()
            .saturating_duration_since(Instant::now());
        assert!(
            a1_remaining <= Duration::from_secs(31) && a1_remaining >= Duration::from_secs(28),
            "expected retained A1 to keep ~30s timer, got {a1_remaining:?}"
        );
        assert!(
            a2_remaining <= Duration::from_secs(61) && a2_remaining >= Duration::from_secs(58),
            "expected newly added A2 to start with ~60s timer, got {a2_remaining:?}"
        );

        // Replace added trackers with [A2] only -> A1 sends `stopped` and leaves, T stays untouched.
        let stopped_a1 = trackers
            .set_added_trackers([a2_url.clone()])
            .unwrap()
            .expect("removed A1 should spawn stopped");
        assert!(stopped_a1.wait(Duration::from_secs(2)).await);
        let a1_stopped = http_rx.recv().await.unwrap();
        assert_eq!(a1_stopped.url.host_str(), Some("added1.test"));
        assert_eq!(a1_stopped.event.as_deref(), Some("stopped"));

        let statuses = trackers.statuses();
        assert_eq!(statuses.len(), 2);
        assert_eq!(statuses[0].url, t_url);
        assert_eq!(statuses[0].origin, TrackerOrigin::Torrent);
        assert_eq!(statuses[1].url, a2_url);
        assert_eq!(statuses[1].origin, TrackerOrigin::Added);

        // Mark private -> drops A2 with `stopped`, keeps T, refuses further additions.
        let stopped_a2 = trackers
            .mark_private_and_drop_added()
            .expect("dropping A2 on private should spawn stopped");
        assert!(stopped_a2.wait(Duration::from_secs(2)).await);
        let a2_stopped = http_rx.recv().await.unwrap();
        assert_eq!(a2_stopped.url.host_str(), Some("added2.test"));
        assert_eq!(a2_stopped.event.as_deref(), Some("stopped"));

        assert_eq!(trackers.statuses().len(), 1);
        assert_eq!(trackers.statuses()[0].url, t_url);
        assert_eq!(
            trackers.set_added_trackers([a3_url]).unwrap_err(),
            SetTrackersError::PrivateTorrent
        );
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_failure_classification_warning_and_dual_stack_udp() {
        let token = CancellationToken::new();
        let long_msg = "x".repeat(MAX_TRACKER_TEXT_BYTES + 100);
        let expected_truncated = "x".repeat(MAX_TRACKER_TEXT_BYTES);
        let refusal_body: bytes::Bytes =
            format!("d14:failure reason{}:{long_msg}e", long_msg.len())
                .into_bytes()
                .into();
        let warning_body = bencode_ok_response(60, None, Some(2), Some(1), Some(&long_msg), &[]);
        let oversized_body: bytes::Bytes = vec![b'a'; MAX_HTTP_RESPONSE_BYTES + 1].into();

        let cases: Vec<(&str, io::Result<HttpResponse>, TrackerState)> = vec![
            (
                "http://connrefused.test/announce",
                Err(io::Error::new(io::ErrorKind::ConnectionRefused, "refused")),
                TrackerState::Failing {
                    reason: TrackerFailureReason::Unreachable,
                },
            ),
            (
                "http://timedout.test/announce",
                Err(io::Error::new(io::ErrorKind::TimedOut, "timeout")),
                TrackerState::Failing {
                    reason: TrackerFailureReason::TimedOut,
                },
            ),
            (
                "http://status503.test/announce",
                Ok(HttpResponse {
                    status: 503,
                    body: bytes::Bytes::from_static(b"unavailable"),
                }),
                TrackerState::Failing {
                    reason: TrackerFailureReason::HttpStatus { status: 503 },
                },
            ),
            (
                "http://refused.test/announce",
                Ok(HttpResponse {
                    status: 200,
                    body: refusal_body,
                }),
                TrackerState::Failing {
                    reason: TrackerFailureReason::Refused {
                        message: expected_truncated.clone(),
                    },
                },
            ),
            (
                "http://corrupt.test/announce",
                Ok(HttpResponse {
                    status: 200,
                    body: bytes::Bytes::from_static(b"not-valid-bencode"),
                }),
                TrackerState::Failing {
                    reason: TrackerFailureReason::BadResponse,
                },
            ),
            (
                "http://oversized.test/announce",
                Ok(HttpResponse {
                    status: 200,
                    body: oversized_body,
                }),
                TrackerState::Failing {
                    reason: TrackerFailureReason::BadResponse,
                },
            ),
            (
                "http://warning.test/announce",
                Ok(HttpResponse {
                    status: 200,
                    body: warning_body,
                }),
                TrackerState::Working {
                    warning: Some(expected_truncated),
                },
            ),
        ];

        let (udp_tx, mut udp_rx) = mpsc::unbounded_channel();
        let peer_v4 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 11), 6881);
        let peer_v6 = SocketAddrV6::new(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1), 6882, 0, 0);
        let udp_net: Arc<dyn Network> = Arc::new(InMemoryUdpTrackerNetwork {
            supports_ipv6: true,
            resolved_addrs: Mutex::new(vec![
                SocketAddr::from((Ipv4Addr::new(198, 51, 100, 2), 6969)),
                SocketAddr::from((Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 2), 6969)),
            ]),
            events_tx: udp_tx,
            peer_v4,
            peer_v6,
            interval_secs: 90,
            seeders: 12,
            leechers: 5,
        });
        let udp_client = UdpTrackerClient::new_with_network(token.clone(), udp_net)
            .await
            .unwrap();

        for (url, reply, expected_state) in cases {
            let (http, mut rx) = ScriptedHttpClient::new(vec![ScriptedHttpReply::Immediate(reply)]);
            let trackers = TorrentTrackers::new(
                vec![url.parse().unwrap()],
                Vec::new(),
                test_params(http, udp_client.clone(), &token, Box::new(()), false),
            );
            let _stream = trackers.start();
            let _ = rx.recv().await.unwrap();
            let statuses = wait_status(&trackers, |s| {
                !matches!(s[0].state, TrackerState::Waiting | TrackerState::Announcing)
            })
            .await;
            assert_eq!(statuses[0].state, expected_state, "mismatch for {url}");
            let _ = trackers.stop(None);
        }

        // Dual-stack UDP host stays ONE entry and merges v4 + v6 responses.
        let trackers = TorrentTrackers::new(
            vec!["udp://dualstack.test:6969/announce".parse().unwrap()],
            Vec::new(),
            test_params(
                ScriptedHttpClient::new(vec![]).0,
                udp_client,
                &token,
                Box::new(()),
                false,
            ),
        );
        let mut peers = trackers.start();
        let _ = udp_rx.recv().await.unwrap();
        let _ = udp_rx.recv().await.unwrap();
        let p1 = peers.next().await.unwrap();
        let p2 = peers.next().await.unwrap();
        assert_eq!(
            HashSet::from([p1, p2]),
            HashSet::from([SocketAddr::V4(peer_v4), SocketAddr::V6(peer_v6)])
        );
        let statuses = wait_status(&trackers, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;
        assert_eq!(statuses.len(), 1, "dual-stack host must remain one entry");
        assert_eq!(statuses[0].seeders, Some(12));
        assert_eq!(statuses[0].leechers, Some(5));
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_session_cancel_stops_inflight_stopped_announces() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;

        let (stopped_arrived_tx, stopped_arrived_rx) = oneshot::channel();
        let never_release = Arc::new(Notify::new());
        let (http, mut http_rx) = ScriptedHttpClient::new(vec![
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
            ScriptedHttpReply::Gated {
                arrived: Mutex::new(Some(stopped_arrived_tx)),
                release: never_release,
                reply: Ok(HttpResponse {
                    status: 200,
                    body: bencode_ok_response(120, None, None, None, None, &[]),
                }),
            },
        ]);

        let trackers = TorrentTrackers::new(
            vec!["http://hang-on-drop.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(http, udp_client, &token, Box::new(()), false),
        );

        let _stream = trackers.start();
        let _ = http_rx.recv().await.unwrap();
        wait_status(&trackers, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;

        let stopped = trackers.stop(None);
        let _ = stopped_arrived_rx.await.unwrap();
        assert!(!stopped.is_finished());

        // Cancelling the session token (as on Session drop) terminates `stopped` immediately.
        token.cancel();
        assert!(stopped.wait(Duration::from_millis(50)).await);
    }

    #[tokio::test(start_paused = true)]
    async fn test_stop_right_after_completed_sends_completed_then_stopped() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;
        let stats = AtomicStats::new(TrackerCommsStats::Known {
            uploaded_bytes: 0,
            downloaded_bytes: 0,
            left_bytes: 4096,
        });
        let (http, mut http_rx) = ScriptedHttpClient::new(vec![
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
        ]);

        let trackers = TorrentTrackers::new(
            vec!["http://owed-completed.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(
                http,
                udp_client,
                &token,
                Box::new(SharedStats(Arc::clone(&stats))),
                false,
            ),
        );

        let _stream = trackers.start();
        let started = http_rx.recv().await.unwrap();
        assert_eq!(started.event.as_deref(), Some("started"));
        wait_status(&trackers, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;

        let final_stats = TrackerCommsStats::Known {
            uploaded_bytes: 0,
            downloaded_bytes: 4096,
            left_bytes: 0,
        };
        stats.set(final_stats);
        // Stop immediately after `completed()` with no yield in between so the driver
        // has not sent `completed` yet; stop owns sending `completed` once, then `stopped`.
        trackers.completed();
        let stopped = trackers.stop(Some(final_stats));
        assert!(stopped.wait(Duration::from_secs(2)).await);

        let completed_req = http_rx.recv().await.unwrap();
        assert_eq!(completed_req.event.as_deref(), Some("completed"));
        assert_eq!(completed_req.left, Some(0));

        let stopped_req = http_rx.recv().await.unwrap();
        assert_eq!(stopped_req.event.as_deref(), Some("stopped"));
        assert_eq!(stopped_req.left, Some(0));
        assert!(
            http_rx.try_recv().is_err(),
            "no extra announces after completed + stopped"
        );
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_stop_while_completed_in_flight_finishes_it_without_resending_then_stops() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;
        let stats = AtomicStats::new(TrackerCommsStats::Known {
            uploaded_bytes: 0,
            downloaded_bytes: 0,
            left_bytes: 4096,
        });
        let (completed_arrived_tx, completed_arrived_rx) = oneshot::channel();
        let release_completed = Arc::new(Notify::new());
        let (http, mut http_rx) = ScriptedHttpClient::new(vec![
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
            ScriptedHttpReply::Gated {
                arrived: Mutex::new(Some(completed_arrived_tx)),
                release: Arc::clone(&release_completed),
                reply: Ok(HttpResponse {
                    status: 200,
                    body: bencode_ok_response(120, None, None, None, None, &[]),
                }),
            },
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
        ]);

        let trackers = TorrentTrackers::new(
            vec!["http://inflight-completed.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(
                http,
                udp_client,
                &token,
                Box::new(SharedStats(Arc::clone(&stats))),
                false,
            ),
        );

        let _stream = trackers.start();
        let started = http_rx.recv().await.unwrap();
        assert_eq!(started.event.as_deref(), Some("started"));
        wait_status(&trackers, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;

        let final_stats = TrackerCommsStats::Known {
            uploaded_bytes: 0,
            downloaded_bytes: 4096,
            left_bytes: 0,
        };
        stats.set(final_stats);
        trackers.completed();
        let completed_req = completed_arrived_rx.await.unwrap();
        assert_eq!(completed_req.event.as_deref(), Some("completed"));
        let logged_completed = http_rx.recv().await.unwrap();
        assert_eq!(logged_completed.event.as_deref(), Some("completed"));

        // Stop while that `completed` request is still open on the wire.
        let stopped = trackers.stop(Some(final_stats));
        assert!(!stopped.is_finished());
        // Drive any ready tasks once: neither a duplicate `completed` nor an early `stopped`
        // may be sent before the in-flight `completed` completes.
        tokio::task::yield_now().await;
        assert!(
            http_rx.try_recv().is_err(),
            "must not resend completed or send stopped while in-flight completed is open"
        );

        // Release the single in-flight `completed`; `stopped` must follow immediately.
        release_completed.notify_one();
        assert!(stopped.wait(Duration::from_secs(2)).await);

        let stopped_req = http_rx.recv().await.unwrap();
        assert_eq!(stopped_req.event.as_deref(), Some("stopped"));
        assert!(
            http_rx.try_recv().is_err(),
            "completed must never be sent twice"
        );
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_suppress_cancels_inflight_and_owed_completed_and_sends_nothing() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;

        // Part 1: In-flight `completed` handed to `stop()` is cancelled immediately on suppress,
        // and no `stopped` follows.
        let (completed_arrived_tx, completed_arrived_rx) = oneshot::channel();
        let never_release = Arc::new(Notify::new());
        let (http1, mut http1_rx) = ScriptedHttpClient::new(vec![
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
            ScriptedHttpReply::Gated {
                arrived: Mutex::new(Some(completed_arrived_tx)),
                release: never_release,
                reply: Ok(HttpResponse {
                    status: 200,
                    body: bencode_ok_response(120, None, None, None, None, &[]),
                }),
            },
        ]);

        let trackers1 = TorrentTrackers::new(
            vec!["http://suppress-inflight.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(http1, udp_client.clone(), &token, Box::new(()), false),
        );
        let _stream1 = trackers1.start();
        let _ = http1_rx.recv().await.unwrap();
        wait_status(&trackers1, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;

        trackers1.completed();
        let _ = completed_arrived_rx.await.unwrap();
        let _ = http1_rx.recv().await.unwrap();

        let stopped1 = trackers1.stop(None);
        assert!(!stopped1.is_finished());
        trackers1.suppress_stopped_announces();
        assert!(stopped1.wait(Duration::from_millis(50)).await);
        assert!(
            http1_rx.try_recv().is_err(),
            "suppress must cancel in-flight completed and send no stopped"
        );

        // Part 2: Owed `completed` suppressed before `stop()` sends neither `completed` nor `stopped`.
        let (http2, mut http2_rx) =
            ScriptedHttpClient::new(vec![ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            }))]);
        let trackers2 = TorrentTrackers::new(
            vec!["http://suppress-owed.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(http2, udp_client, &token, Box::new(()), false),
        );
        let _stream2 = trackers2.start();
        let _ = http2_rx.recv().await.unwrap();
        wait_status(&trackers2, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;

        trackers2.completed();
        trackers2.suppress_stopped_announces();
        let stopped2 = trackers2.stop(None);
        assert!(stopped2.wait(Duration::from_millis(50)).await);
        assert!(
            http2_rx.try_recv().is_err(),
            "suppress before stop must send neither completed nor stopped"
        );
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_stop_unfinished_sends_only_stopped_and_unacked_started_sends_neither() {
        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;

        // Part 1: Unfinished torrent (started acked, never completed) sends only `stopped`.
        let (http1, mut http1_rx) = ScriptedHttpClient::new(vec![
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
        ]);
        let trackers1 = TorrentTrackers::new(
            vec!["http://unfinished.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(http1, udp_client.clone(), &token, Box::new(()), false),
        );
        let _stream1 = trackers1.start();
        let started1 = http1_rx.recv().await.unwrap();
        assert_eq!(started1.event.as_deref(), Some("started"));
        wait_status(&trackers1, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;

        let stopped1 = trackers1.stop(None);
        assert!(stopped1.wait(Duration::from_secs(2)).await);
        let req1 = http1_rx.recv().await.unwrap();
        assert_eq!(req1.event.as_deref(), Some("stopped"));
        assert!(http1_rx.try_recv().is_err());

        // Part 2: `started` not yet acked when `completed()` + `stop()` happen -> sends neither.
        let (started_arrived_tx, started_arrived_rx) = oneshot::channel();
        let never_release = Arc::new(Notify::new());
        let (http2, mut http2_rx) = ScriptedHttpClient::new(vec![ScriptedHttpReply::Gated {
            arrived: Mutex::new(Some(started_arrived_tx)),
            release: never_release,
            reply: Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            }),
        }]);
        let trackers2 = TorrentTrackers::new(
            vec!["http://unacked-started.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(http2, udp_client, &token, Box::new(()), false),
        );
        let _stream2 = trackers2.start();
        let _ = started_arrived_rx.await.unwrap();
        let _ = http2_rx.recv().await.unwrap();

        trackers2.completed();
        let stopped2 = trackers2.stop(None);
        assert!(stopped2.wait(Duration::from_millis(50)).await);
        assert!(
            http2_rx.try_recv().is_err(),
            "unacked started must emit neither completed nor stopped"
        );
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_completed_reads_stats_after_collect_not_before() {
        use std::sync::{OnceLock, Weak};

        // Reports `left = 0` only once the announcer has transitioned the entry
        // into `Announcing` (i.e. after `collect_due_jobs` released the lock).
        // Calling `statuses()` inside `get()` also proves `self.state` is not held.
        struct PostCollectStats {
            trackers: Arc<OnceLock<Weak<TorrentTrackers>>>,
            started_done: Arc<std::sync::atomic::AtomicBool>,
        }

        impl TorrentStatsProvider for PostCollectStats {
            fn get(&self) -> TrackerCommsStats {
                let is_announcing = self
                    .trackers
                    .get()
                    .and_then(Weak::upgrade)
                    .is_some_and(|t| {
                        t.statuses()
                            .first()
                            .is_some_and(|s| matches!(s.state, TrackerState::Announcing))
                    });
                if self.started_done.load(std::sync::atomic::Ordering::Acquire) && is_announcing {
                    TrackerCommsStats::Known {
                        uploaded_bytes: 0,
                        downloaded_bytes: 4096,
                        left_bytes: 0,
                    }
                } else {
                    TrackerCommsStats::Known {
                        uploaded_bytes: 0,
                        downloaded_bytes: 0,
                        left_bytes: 4096,
                    }
                }
            }
        }

        let token = CancellationToken::new();
        let udp_client = make_idle_udp_client(&token).await;
        let trackers_slot = Arc::new(OnceLock::new());
        let started_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (http, mut http_rx) = ScriptedHttpClient::new(vec![
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
            ScriptedHttpReply::Immediate(Ok(HttpResponse {
                status: 200,
                body: bencode_ok_response(120, None, None, None, None, &[]),
            })),
        ]);

        let trackers = TorrentTrackers::new(
            vec!["http://post-collect-stats.test/announce".parse().unwrap()],
            Vec::new(),
            test_params(
                http,
                udp_client,
                &token,
                Box::new(PostCollectStats {
                    trackers: Arc::clone(&trackers_slot),
                    started_done: Arc::clone(&started_done),
                }),
                false,
            ),
        );
        let _ = trackers_slot.set(Arc::downgrade(&trackers));

        let _stream = trackers.start();
        let started = http_rx.recv().await.unwrap();
        assert_eq!(started.event.as_deref(), Some("started"));
        assert_eq!(started.left, Some(4096));
        wait_status(&trackers, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;

        started_done.store(true, std::sync::atomic::Ordering::Release);
        trackers.completed();
        let completed = http_rx.recv().await.unwrap();
        assert_eq!(completed.event.as_deref(), Some("completed"));
        assert_eq!(
            completed.left,
            Some(0),
            "completed must read stats after collect_due_jobs releases the lock"
        );
        token.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn test_dual_stack_udp_silent_family_does_not_stall_and_cleans_up_transactions() {
        use crate::protocol::{DUAL_STACK_SIBLING_GRACE, REQUEST_TIMEOUT};

        type UdpDatagram = (Vec<u8>, SocketAddr);
        type CapturedDatagram = Arc<Mutex<Option<UdpDatagram>>>;

        struct SelectiveUdpNetwork {
            resolved_addrs: Vec<SocketAddr>,
            reply_v4: bool,
            reply_v6: bool,
            peer_v4: SocketAddrV4,
            events_tx: mpsc::UnboundedSender<(SocketAddr, u32)>,
            late_v6_reply_tx: Mutex<Option<mpsc::UnboundedSender<UdpDatagram>>>,
            captured_v6_connect: CapturedDatagram,
        }

        impl fmt::Debug for SelectiveUdpNetwork {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct("SelectiveUdpNetwork").finish()
            }
        }

        struct SelectiveUdpSocket {
            incoming_tx: mpsc::UnboundedSender<UdpDatagram>,
            incoming_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<UdpDatagram>>,
            reply_v4: bool,
            reply_v6: bool,
            peer_v4: SocketAddrV4,
            events_tx: mpsc::UnboundedSender<(SocketAddr, u32)>,
            captured_v6_connect: CapturedDatagram,
        }

        impl CoreUdpSocket for SelectiveUdpSocket {
            fn local_addr(&self) -> io::Result<SocketAddr> {
                Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            }

            fn send_to<'a>(
                &'a self,
                buf: &'a [u8],
                target: SocketAddr,
            ) -> BoxFuture<'a, Result<usize, UdpError>> {
                Box::pin(async move {
                    if buf.len() < 16 {
                        return Ok(buf.len());
                    }
                    let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
                    let tid = &buf[12..16];
                    let should_reply = match target {
                        SocketAddr::V4(_) => self.reply_v4,
                        SocketAddr::V6(_) => self.reply_v6,
                    };
                    if !should_reply {
                        if target.is_ipv6() && action == 0 {
                            let mut late = Vec::with_capacity(16);
                            late.extend_from_slice(&0u32.to_be_bytes());
                            late.extend_from_slice(tid);
                            late.extend_from_slice(&0x5566_7788_1122_3344u64.to_be_bytes());
                            *self.captured_v6_connect.lock() = Some((late, target));
                        }
                        return Ok(buf.len());
                    }
                    match action {
                        0 => {
                            let mut reply = Vec::with_capacity(16);
                            reply.extend_from_slice(&0u32.to_be_bytes());
                            reply.extend_from_slice(tid);
                            reply.extend_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
                            let _ = self.incoming_tx.send((reply, target));
                        }
                        1 if buf.len() >= 98 => {
                            let event = u32::from_be_bytes(buf[80..84].try_into().unwrap());
                            let _ = self.events_tx.send((target, event));
                            let mut reply = Vec::new();
                            reply.extend_from_slice(&1u32.to_be_bytes());
                            reply.extend_from_slice(tid);
                            reply.extend_from_slice(&60u32.to_be_bytes());
                            reply.extend_from_slice(&1u32.to_be_bytes());
                            reply.extend_from_slice(&2u32.to_be_bytes());
                            reply.extend_from_slice(&self.peer_v4.ip().octets());
                            reply.extend_from_slice(&self.peer_v4.port().to_be_bytes());
                            let _ = self.incoming_tx.send((reply, target));
                        }
                        _ => {}
                    }
                    Ok(buf.len())
                })
            }

            fn recv_from<'a>(
                &'a self,
                buf: &'a mut [u8],
            ) -> BoxFuture<'a, Result<(usize, SocketAddr), UdpError>> {
                Box::pin(async move {
                    let mut rx = self.incoming_rx.lock().await;
                    let (pkt, addr) = rx.recv().await.ok_or(UdpError::Closed)?;
                    let n = pkt.len().min(buf.len());
                    buf[..n].copy_from_slice(&pkt[..n]);
                    Ok((n, addr))
                })
            }
        }

        impl Network for SelectiveUdpNetwork {
            fn connect_tcp(&self, _addr: SocketAddr) -> BoxFuture<'_, io::Result<BoxAsyncStream>> {
                Box::pin(async { Err(io::Error::other("unused")) })
            }

            fn bind_udp(&self) -> BoxFuture<'_, io::Result<Arc<dyn CoreUdpSocket>>> {
                let (tx, rx) = mpsc::unbounded_channel();
                *self.late_v6_reply_tx.lock() = Some(tx.clone());
                let sock = Arc::new(SelectiveUdpSocket {
                    incoming_tx: tx,
                    incoming_rx: tokio::sync::Mutex::new(rx),
                    reply_v4: self.reply_v4,
                    reply_v6: self.reply_v6,
                    peer_v4: self.peer_v4,
                    events_tx: self.events_tx.clone(),
                    captured_v6_connect: Arc::clone(&self.captured_v6_connect),
                });
                let sock_dyn: Arc<dyn CoreUdpSocket> = sock;
                Box::pin(async move { Ok(sock_dyn) })
            }

            fn resolve<'a>(
                &'a self,
                _host: &'a str,
                _port: u16,
            ) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>> {
                let addrs = self.resolved_addrs.clone();
                Box::pin(async move { Ok(addrs) })
            }

            fn supports_ipv6(&self) -> bool {
                true
            }
        }

        let token = CancellationToken::new();
        let v4_addr = SocketAddr::from((Ipv4Addr::new(198, 51, 100, 2), 6969));
        let v6_addr = SocketAddr::from((Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 2), 6969));
        let peer_v4 = SocketAddrV4::new(Ipv4Addr::new(198, 51, 100, 11), 6881);

        // Part 1: IPv4 replies immediately, IPv6 is silent -> `started` finishes after
        // the 250 ms sibling grace (not 30 s), leaves zero pending UDP transactions,
        // and `stopped` also finishes well inside Pulli's 2 s wait budget.
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let net1 = Arc::new(SelectiveUdpNetwork {
            resolved_addrs: vec![v4_addr, v6_addr],
            reply_v4: true,
            reply_v6: false,
            peer_v4,
            events_tx: ev_tx,
            late_v6_reply_tx: Mutex::new(None),
            captured_v6_connect: Arc::new(Mutex::new(None)),
        });
        let udp1 = UdpTrackerClient::new_with_network(token.clone(), net1.clone())
            .await
            .unwrap();
        let trackers1 = TorrentTrackers::new(
            vec![
                "udp://v4-only-dualstack.test:6969/announce"
                    .parse()
                    .unwrap(),
            ],
            Vec::new(),
            test_params(
                ScriptedHttpClient::new(vec![]).0,
                udp1.clone(),
                &token,
                Box::new(()),
                false,
            ),
        );

        let started_at = TokioInstant::now();
        let mut peers = trackers1.start();
        let first_peer = tokio::time::timeout(Duration::from_secs(2), peers.next())
            .await
            .expect("v4 peer must arrive after sibling grace, not 30 s timeout")
            .unwrap();
        assert_eq!(first_peer, SocketAddr::V4(peer_v4));
        let start_elapsed = started_at.elapsed();
        assert!(
            start_elapsed <= DUAL_STACK_SIBLING_GRACE + Duration::from_millis(50),
            "started took {start_elapsed:?}, expected <= ~250ms grace"
        );
        wait_status(&trackers1, |s| {
            matches!(s[0].state, TrackerState::Working { .. })
        })
        .await;
        assert_eq!(
            udp1.pending_transactions(),
            0,
            "dropping the silent v6 sibling must remove its pending transaction"
        );
        let (addr, ev) = ev_rx.recv().await.unwrap();
        assert_eq!((addr, ev), (v4_addr, tracker_comms_udp::EVENT_STARTED));

        // Feed the real late v6 connect reply (with the dropped transaction's ID)
        // after the grace window: ignored cleanly with zero pending transactions.
        let late_pkt = net1
            .captured_v6_connect
            .lock()
            .take()
            .expect("v6 connect attempt must have been sent");
        if let Some(tx) = net1.late_v6_reply_tx.lock().clone() {
            let _ = tx.send(late_pkt);
        }

        // `stopped` to the same tracker with silent IPv6 finishes inside Pulli's 2 s wait.
        let stop_at = TokioInstant::now();
        let stopped = trackers1.stop(None);
        assert!(stopped.wait(Duration::from_secs(2)).await);
        let stop_elapsed = stop_at.elapsed();
        assert!(
            stop_elapsed <= DUAL_STACK_SIBLING_GRACE + Duration::from_millis(50),
            "stopped took {stop_elapsed:?}, expected <= ~250ms grace"
        );
        assert_eq!(
            udp1.pending_transactions(),
            0,
            "stopped must leave zero pending UDP transactions after dropping silent v6"
        );
        let (stop_addr, stop_ev) = ev_rx.recv().await.unwrap();
        assert_eq!(
            (stop_addr, stop_ev),
            (v4_addr, tracker_comms_udp::EVENT_STOPPED)
        );

        // Part 2: Both families silent -> fails within ONE `REQUEST_TIMEOUT` (30 s), not 60 s.
        let (ev_tx2, _ev_rx2) = mpsc::unbounded_channel();
        let net2 = Arc::new(SelectiveUdpNetwork {
            resolved_addrs: vec![v4_addr, v6_addr],
            reply_v4: false,
            reply_v6: false,
            peer_v4,
            events_tx: ev_tx2,
            late_v6_reply_tx: Mutex::new(None),
            captured_v6_connect: Arc::new(Mutex::new(None)),
        });
        let udp2 = UdpTrackerClient::new_with_network(token.clone(), net2)
            .await
            .unwrap();
        let trackers2 = TorrentTrackers::new(
            vec!["udp://both-silent.test:6969/announce".parse().unwrap()],
            Vec::new(),
            test_params(
                ScriptedHttpClient::new(vec![]).0,
                udp2.clone(),
                &token,
                Box::new(()),
                false,
            ),
        );

        let fail_start = TokioInstant::now();
        let _peers2 = trackers2.start();
        wait_status(&trackers2, |s| {
            matches!(s[0].state, TrackerState::Announcing)
        })
        .await;
        // Advance paused virtual clock by one REQUEST_TIMEOUT (30 s): if the two
        // families timed out sequentially (60 s) the tracker would still be Announcing.
        tokio::time::advance(REQUEST_TIMEOUT + Duration::from_millis(1)).await;
        let failed = wait_status(&trackers2, |s| {
            matches!(
                s[0].state,
                TrackerState::Failing {
                    reason: TrackerFailureReason::TimedOut
                }
            )
        })
        .await;
        assert_eq!(
            failed[0].state,
            TrackerState::Failing {
                reason: TrackerFailureReason::TimedOut
            }
        );
        let fail_elapsed = fail_start.elapsed();
        assert!(
            fail_elapsed <= REQUEST_TIMEOUT + Duration::from_millis(50),
            "both silent families must time out within one REQUEST_TIMEOUT ({REQUEST_TIMEOUT:?}), took {fail_elapsed:?}"
        );
        assert_eq!(
            udp2.pending_transactions(),
            0,
            "timed out dual-stack announce must leave zero pending transactions"
        );
        token.cancel();
    }
}

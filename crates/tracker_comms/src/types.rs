use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::redact::RedactedTrackerUrl;
use crate::tracker_comms_udp::UdpTrackerClient;
use librqbit_core::hash_id::Id20;
use librqbit_core::http::HttpClient;

/// Non-zero placeholder `left` sent while magnet metadata is still unknown so
/// trackers treat us as a leecher (and return seeders) instead of a seeder.
pub const UNKNOWN_LEFT_BYTES: u64 = 16_384;

/// Maximum time a detached `stopped` announce waits before giving up.
pub const STOPPED_ANNOUNCE_TIMEOUT: Duration = Duration::from_secs(3);

/// Transfer totals supplied to tracker announces.
///
/// `Unknown` represents torrents whose metadata is not yet resolved (e.g.
/// magnets before `ut_metadata` finishes) so `left` is never misreported as `0`.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrackerCommsStats {
    #[default]
    Unknown,
    Known {
        uploaded_bytes: u64,
        downloaded_bytes: u64,
        left_bytes: u64,
    },
}

impl TrackerCommsStats {
    pub(crate) fn wire_counts(self) -> (u64, u64, u64) {
        match self {
            Self::Unknown => (0, 0, UNKNOWN_LEFT_BYTES),
            Self::Known {
                uploaded_bytes,
                downloaded_bytes,
                left_bytes,
            } => (uploaded_bytes, downloaded_bytes, left_bytes),
        }
    }
}

pub trait TorrentStatsProvider: Send + Sync {
    fn get(&self) -> TrackerCommsStats;
}

impl TorrentStatsProvider for () {
    fn get(&self) -> TrackerCommsStats {
        TrackerCommsStats::Unknown
    }
}

/// Where a tracker entry originated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrackerOrigin {
    /// Declared by the `.torrent` metainfo or magnet `&tr=` links.
    Torrent,
    /// Added by the caller or session defaults.
    Added,
}

/// Typed reason a tracker announce failed.
///
/// Maps one-to-one onto `TrackerFailureView` without string parsing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrackerFailureReason {
    Unreachable,
    TimedOut,
    HttpStatus { status: u16 },
    Refused { message: String },
    BadResponse,
}

/// Current announce state of one tracker entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrackerState {
    Waiting,
    Announcing,
    Working { warning: Option<String> },
    Failing { reason: TrackerFailureReason },
}

/// Snapshot of one tracker entry on a torrent.
///
/// Carries `url` so callers can match entries, while its [`fmt::Debug`] output
/// prints only `scheme://host[:port]` so passkeys never leak.
#[derive(Clone, PartialEq, Eq)]
pub struct TrackerStatus {
    pub url: Url,
    pub origin: TrackerOrigin,
    pub state: TrackerState,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub next_announce: Option<Instant>,
}

impl fmt::Debug for TrackerStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TrackerStatus")
            .field("url", &RedactedTrackerUrl(&self.url))
            .field("origin", &self.origin)
            .field("state", &self.state)
            .field("seeders", &self.seeders)
            .field("leechers", &self.leechers)
            .field("next_announce", &self.next_announce)
            .finish()
    }
}

/// Outcome of a manual "announce now" trigger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReannounceResult {
    /// Scheduled an immediate announce on one or more trackers.
    Announced,
    /// Every eligible tracker is within its `min_interval`; retry after `wait`.
    TooSoon { wait: Duration },
    /// No trackers are configured or enabled on this torrent.
    NoTrackers,
    /// The torrent is not currently running announces.
    NotRunning,
}

/// Typed error returned when replacing a torrent's added trackers is refused.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SetTrackersError {
    #[error("cannot add trackers to a private torrent")]
    PrivateTorrent,
}

/// Inputs used to construct a [`crate::TorrentTrackers`] announcer for one torrent.
pub struct TrackerCommsParams {
    pub info_hash: Id20,
    pub peer_id: Id20,
    pub stats: Box<dyn TorrentStatsProvider>,
    pub force_interval: Option<Duration>,
    /// Must be non-zero as trackers reject port 0.
    pub announce_port: u16,
    pub http_client: Arc<dyn HttpClient>,
    pub udp_client: UdpTrackerClient,
    pub session_cancel: CancellationToken,
    pub enabled: bool,
    pub is_private: bool,
}

/// Handle to detached `stopped` announces for one stop/removal transition.
///
/// Holds no torrent handle or payload storage. Callers may wait on it with a
/// time limit via [`StoppedAnnounces::wait`], cancel it via
/// [`StoppedAnnounces::cancel`], or drop it to let the background task finish
/// on its own (bounded by `STOPPED_ANNOUNCE_TIMEOUT` and session cancellation).
#[derive(Clone)]
pub struct StoppedAnnounces {
    pub(crate) fut: Shared<BoxFuture<'static, ()>>,
    pub(crate) cancel: CancellationToken,
}

impl fmt::Debug for StoppedAnnounces {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoppedAnnounces")
            .field("cancelled", &self.cancel.is_cancelled())
            .finish()
    }
}

impl StoppedAnnounces {
    pub(crate) fn completed() -> Self {
        Self {
            fut: async {}.boxed().shared(),
            cancel: CancellationToken::new(),
        }
    }

    /// Waits up to `timeout` for every `stopped` announce to complete.
    /// Returns `true` if all finished before `timeout`, `false` if timed out.
    pub async fn wait(&self, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, self.fut.clone())
            .await
            .is_ok()
    }

    /// Cancels any still-running `stopped` announces immediately.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Returns whether every `stopped` announce in this handle has already completed.
    pub fn is_finished(&self) -> bool {
        self.fut.peek().is_some()
    }
}

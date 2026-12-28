use std::io;
use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};
use std::sync::Arc;
use std::time::Duration;

use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span, trace, trace_span};
use url::Url;

use crate::redact::{RedactedTrackerUrl, redact_tracker_message};
use crate::tracker_comms_http::{
    self, MAX_HTTP_RESPONSE_BYTES, MAX_PEERS_PER_RESPONSE, MAX_TRACKER_ID_LEN, TrackerRequestEvent,
};
use crate::tracker_comms_udp::{self, UdpTrackerClient, UdpTrackerError};
use crate::types::{STOPPED_ANNOUNCE_TIMEOUT, TrackerCommsStats, TrackerFailureReason};
use librqbit_core::hash_id::Id20;
use librqbit_core::http::HttpClient;
use librqbit_core::network::Network;

/// Fallback announce interval when a tracker omits or zeroes `interval`.
pub(crate) const DEFAULT_INTERVAL: Duration = Duration::from_secs(1800);
/// Minimum clamped announce / `min_interval` duration.
pub(crate) const MIN_INTERVAL_CLAMP: Duration = Duration::from_secs(5);
/// Maximum clamped announce / `min_interval` duration (1 day).
pub(crate) const MAX_INTERVAL_CLAMP: Duration = Duration::from_secs(24 * 3600);
/// Per-request timeout for regular HTTP/UDP announces.
pub(crate) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Grace window to wait for the sibling family on a dual-stack UDP tracker
/// once the other family has already answered, so working dual-stack trackers
/// still merge both peer lists without stalling on a silent family.
pub(crate) const DUAL_STACK_SIBLING_GRACE: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Protocol {
    Http,
    Udp,
    Unsupported,
}

impl Protocol {
    pub(crate) fn from_url(url: &Url) -> Self {
        match url.scheme() {
            "http" | "https" => Self::Http,
            "udp" => Self::Udp,
            _ => Self::Unsupported,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum UdpTrackerResolveResult {
    One(SocketAddr),
    Two(SocketAddrV4, SocketAddrV6),
}

pub(crate) struct SharedConfig {
    pub(crate) info_hash: Id20,
    pub(crate) peer_id: Id20,
    pub(crate) key: u32,
    pub(crate) announce_port: u16,
    pub(crate) force_interval: Option<Duration>,
    pub(crate) http_client: Arc<dyn HttpClient>,
    pub(crate) udp_client: UdpTrackerClient,
    pub(crate) session_cancel: CancellationToken,
    pub(crate) enabled: bool,
}

/// One-shot handoff supplying post-collect stats to a spawned `completed` task.
/// Whichever side (`driver_loop` after releasing the announcer lock, or `stop()`
/// with its snapshotted `final_stats`) arrives first delivers the stats once.
#[derive(Clone)]
pub(crate) struct CompletedStatsSlot(Arc<Mutex<Option<oneshot::Sender<TrackerCommsStats>>>>);

impl CompletedStatsSlot {
    pub(crate) fn new(tx: oneshot::Sender<TrackerCommsStats>) -> Self {
        Self(Arc::new(Mutex::new(Some(tx))))
    }

    pub(crate) fn send(&self, stats: TrackerCommsStats) {
        if let Some(tx) = self.0.lock().take() {
            let _ = tx.send(stats);
        }
    }
}

pub(crate) struct InFlightCompleted {
    fut: Shared<BoxFuture<'static, ()>>,
    cancel: CancellationToken,
    stats_slot: CompletedStatsSlot,
}

impl InFlightCompleted {
    pub(crate) fn new(
        fut: Shared<BoxFuture<'static, ()>>,
        cancel: CancellationToken,
        stats_slot: CompletedStatsSlot,
    ) -> Self {
        Self {
            fut,
            cancel,
            stats_slot,
        }
    }

    pub(crate) fn supply_stats(&self, stats: TrackerCommsStats) {
        self.stats_slot.send(stats);
    }

    pub(crate) async fn wait(mut self) {
        (&mut self.fut).await;
    }
}

impl Drop for InFlightCompleted {
    fn drop(&mut self) {
        // Dropping before completion (e.g. suppress, timeout, or discarded tracker) aborts
        // the spawned request immediately; after completion this is a no-op.
        self.cancel.cancel();
    }
}

pub(crate) enum PendingCompleted {
    None,
    Send,
    InFlight(InFlightCompleted),
}

pub(crate) struct StoppedTarget {
    pub(crate) url: Url,
    pub(crate) protocol: Protocol,
    pub(crate) tracker_id: Option<String>,
    pub(crate) resolved: Option<UdpTrackerResolveResult>,
    pub(crate) completed: PendingCompleted,
}

pub(crate) struct AnnounceJob {
    pub(crate) entry_id: u64,
    pub(crate) url: Url,
    pub(crate) protocol: Protocol,
    pub(crate) event: Option<TrackerRequestEvent>,
    pub(crate) tracker_id: Option<String>,
    pub(crate) resolved: Option<UdpTrackerResolveResult>,
}

pub(crate) struct AnnounceSuccess {
    pub(crate) peers: Vec<SocketAddr>,
    pub(crate) interval: Duration,
    pub(crate) min_interval: Option<Duration>,
    pub(crate) seeders: Option<u32>,
    pub(crate) leechers: Option<u32>,
    pub(crate) warning: Option<String>,
    pub(crate) tracker_id: Option<String>,
    pub(crate) resolved: Option<UdpTrackerResolveResult>,
}

pub(crate) struct AnnounceOutcome {
    pub(crate) entry_id: u64,
    pub(crate) event: Option<TrackerRequestEvent>,
    pub(crate) result: Result<AnnounceSuccess, TrackerFailureReason>,
}

pub(crate) async fn udp_tracker_to_socket_addrs(
    host: url::Host<&str>,
    port: u16,
    network: Option<&Arc<dyn Network>>,
) -> Result<UdpTrackerResolveResult, TrackerFailureReason> {
    let allow_ipv6 = network.is_none_or(|network| network.supports_ipv6());
    let res = match host {
        url::Host::Domain(name) => {
            let addrs: Vec<SocketAddr> = match network {
                Some(network) => network
                    .resolve(name, port)
                    .await
                    .map_err(classify_io_error)?,
                None => tokio::net::lookup_host((name, port))
                    .await
                    .map_err(classify_io_error)?
                    .collect(),
            };

            let mut v4: Option<SocketAddrV4> = None;
            let mut v6: Option<SocketAddrV6> = None;
            for addr in addrs {
                match (v4, v6, addr) {
                    (None, _, SocketAddr::V4(addr)) => v4 = Some(addr),
                    (_, None, SocketAddr::V6(addr)) if allow_ipv6 => v6 = Some(addr),
                    _ => continue,
                }
            }
            let res = match (v4, v6) {
                (Some(v4), Some(v6)) => UdpTrackerResolveResult::Two(v4, v6),
                (Some(v4), None) => UdpTrackerResolveResult::One(v4.into()),
                (None, Some(v6)) => UdpTrackerResolveResult::One(v6.into()),
                _ => return Err(TrackerFailureReason::Unreachable),
            };
            trace!(?res, "resolved UDP tracker");
            res
        }
        url::Host::Ipv4(addr) => UdpTrackerResolveResult::One((addr, port).into()),
        url::Host::Ipv6(addr) => {
            if !allow_ipv6 {
                return Err(TrackerFailureReason::Unreachable);
            }
            UdpTrackerResolveResult::One((addr, port).into())
        }
    };
    Ok(res)
}

fn classify_io_error(error: io::Error) -> TrackerFailureReason {
    match error.kind() {
        io::ErrorKind::TimedOut => TrackerFailureReason::TimedOut,
        io::ErrorKind::InvalidData => TrackerFailureReason::BadResponse,
        _ => TrackerFailureReason::Unreachable,
    }
}

fn classify_udp_error(url: &Url, error: UdpTrackerError) -> TrackerFailureReason {
    match error {
        UdpTrackerError::TimedOut => TrackerFailureReason::TimedOut,
        UdpTrackerError::Unreachable(_) => TrackerFailureReason::Unreachable,
        UdpTrackerError::Refused(message) => TrackerFailureReason::Refused {
            message: redact_tracker_message(url, message.as_bytes()),
        },
        UdpTrackerError::BadResponse => TrackerFailureReason::BadResponse,
    }
}

pub(crate) fn clamp_interval(secs: Option<u64>) -> Duration {
    match secs {
        Some(0) | None => DEFAULT_INTERVAL,
        Some(raw) => Duration::from_secs(raw).clamp(MIN_INTERVAL_CLAMP, MAX_INTERVAL_CLAMP),
    }
}

pub(crate) fn clamp_min_interval(secs: Option<u64>, interval: Duration) -> Option<Duration> {
    let raw = secs?;
    if raw == 0 {
        return None;
    }
    Some(
        Duration::from_secs(raw)
            .clamp(MIN_INTERVAL_CLAMP, MAX_INTERVAL_CLAMP)
            .min(interval),
    )
}

pub(crate) async fn execute_announce(
    config: &SharedConfig,
    job: AnnounceJob,
    stats: TrackerCommsStats,
) -> AnnounceOutcome {
    let span = debug_span!(
        parent: None,
        "tracker_announce",
        tracker = %RedactedTrackerUrl(&job.url),
        info_hash = ?config.info_hash
    );
    let result = match job.protocol {
        Protocol::Http => {
            announce_http(
                config,
                &job.url,
                job.event,
                job.tracker_id.as_deref(),
                stats,
                REQUEST_TIMEOUT,
            )
            .instrument(span)
            .await
        }
        Protocol::Udp => {
            announce_udp(
                config,
                &job.url,
                job.event,
                job.resolved,
                stats,
                REQUEST_TIMEOUT,
            )
            .instrument(span)
            .await
        }
        Protocol::Unsupported => Err(TrackerFailureReason::Unreachable),
    };

    AnnounceOutcome {
        entry_id: job.entry_id,
        event: job.event,
        result,
    }
}

pub(crate) async fn send_completed_once(
    config: &SharedConfig,
    target: &StoppedTarget,
    stats: TrackerCommsStats,
) -> Result<(), TrackerFailureReason> {
    let span = debug_span!(
        parent: None,
        "tracker_completed_one",
        tracker = %RedactedTrackerUrl(&target.url),
        info_hash = ?config.info_hash
    );
    send_once_event(config, target, TrackerRequestEvent::Completed, stats)
        .instrument(span)
        .await
}

pub(crate) async fn send_stopped_once(
    config: &SharedConfig,
    target: &StoppedTarget,
    stats: TrackerCommsStats,
) -> Result<(), TrackerFailureReason> {
    let span = debug_span!(
        parent: None,
        "tracker_stopped_one",
        tracker = %RedactedTrackerUrl(&target.url),
        info_hash = ?config.info_hash
    );
    send_once_event(config, target, TrackerRequestEvent::Stopped, stats)
        .instrument(span)
        .await
}

async fn send_once_event(
    config: &SharedConfig,
    target: &StoppedTarget,
    event: TrackerRequestEvent,
    stats: TrackerCommsStats,
) -> Result<(), TrackerFailureReason> {
    match target.protocol {
        Protocol::Http => {
            let _ = announce_http(
                config,
                &target.url,
                Some(event),
                target.tracker_id.as_deref(),
                stats,
                STOPPED_ANNOUNCE_TIMEOUT,
            )
            .await?;
            Ok(())
        }
        Protocol::Udp => {
            let _ = announce_udp(
                config,
                &target.url,
                Some(event),
                target.resolved,
                stats,
                STOPPED_ANNOUNCE_TIMEOUT,
            )
            .await?;
            Ok(())
        }
        Protocol::Unsupported => Ok(()),
    }
}

async fn announce_http(
    config: &SharedConfig,
    tracker_url: &Url,
    event: Option<TrackerRequestEvent>,
    tracker_id: Option<&str>,
    stats: TrackerCommsStats,
    timeout: Duration,
) -> Result<AnnounceSuccess, TrackerFailureReason> {
    let (uploaded, downloaded, left) = stats.wire_counts();
    let request = tracker_comms_http::TrackerRequest {
        info_hash: &config.info_hash,
        peer_id: &config.peer_id,
        port: config.announce_port,
        uploaded,
        downloaded,
        left,
        compact: true,
        no_peer_id: false,
        event,
        ip: None,
        numwant: if event == Some(TrackerRequestEvent::Stopped) {
            Some(0)
        } else {
            None
        },
        key: Some(config.key),
        trackerid: tracker_id,
    };

    let mut url = tracker_url.clone();
    let mut queries = request.as_querystring();
    if let Some(url_query) = url.query() {
        queries.push('&');
        queries.push_str(url_query);
    }
    url.set_query(Some(&queries));

    let response = tokio::time::timeout(timeout, config.http_client.get(url.as_str()))
        .await
        .map_err(|_| {
            debug!("HTTP tracker request timed out");
            TrackerFailureReason::TimedOut
        })?
        .map_err(|io_err| {
            // Log only ErrorKind — never echo caller HttpClient error text that might carry the URL.
            debug!(kind = ?io_err.kind(), "HTTP tracker request failed");
            classify_io_error(io_err)
        })?;

    if !response.is_success() {
        debug!(
            status = response.status,
            "HTTP tracker returned non-success"
        );
        return Err(TrackerFailureReason::HttpStatus {
            status: response.status,
        });
    }

    if response.body.len() > MAX_HTTP_RESPONSE_BYTES {
        debug!(
            bytes = response.body.len(),
            "HTTP tracker response exceeded max size"
        );
        return Err(TrackerFailureReason::BadResponse);
    }

    let bytes = response.body;
    if let Ok((error, _)) =
        bencode::from_bytes_with_rest::<tracker_comms_http::TrackerError>(&bytes)
    {
        let message = redact_tracker_message(tracker_url, error.failure_reason.as_ref());
        return Err(TrackerFailureReason::Refused { message });
    }

    let parsed = bencode::from_bytes_with_rest::<tracker_comms_http::TrackerResponse>(&bytes)
        .map_err(|_| {
            debug!("HTTP tracker response failed bencode parse");
            TrackerFailureReason::BadResponse
        })?
        .0;

    let interval = clamp_interval(parsed.interval);
    let min_interval = clamp_min_interval(parsed.min_interval, interval);
    let warning = parsed
        .warning_message
        .map(|w| redact_tracker_message(tracker_url, w.as_ref()))
        .filter(|w| !w.is_empty());
    let tracker_id = parsed
        .tracker_id
        .filter(|id| id.as_ref().len() <= MAX_TRACKER_ID_LEN)
        .and_then(|id| std::str::from_utf8(id.as_ref()).ok().map(str::to_owned));
    let peers: Vec<SocketAddr> = parsed.iter_peers().collect();
    let seeders = parsed
        .complete
        .map(|v| u32::try_from(v).unwrap_or(u32::MAX));
    let leechers = parsed
        .incomplete
        .map(|v| u32::try_from(v).unwrap_or(u32::MAX));

    Ok(AnnounceSuccess {
        peers,
        interval,
        min_interval,
        seeders,
        leechers,
        warning,
        tracker_id,
        resolved: None,
    })
}

fn udp_event_code(event: Option<TrackerRequestEvent>) -> u32 {
    match event {
        None => tracker_comms_udp::EVENT_NONE,
        Some(TrackerRequestEvent::Started) => tracker_comms_udp::EVENT_STARTED,
        Some(TrackerRequestEvent::Completed) => tracker_comms_udp::EVENT_COMPLETED,
        Some(TrackerRequestEvent::Stopped) => tracker_comms_udp::EVENT_STOPPED,
    }
}

async fn announce_udp(
    config: &SharedConfig,
    url: &Url,
    event: Option<TrackerRequestEvent>,
    prev_resolved: Option<UdpTrackerResolveResult>,
    stats: TrackerCommsStats,
    timeout: Duration,
) -> Result<AnnounceSuccess, TrackerFailureReason> {
    if url.scheme() != "udp" {
        return Err(TrackerFailureReason::Unreachable);
    }
    let (Some(host), Some(port)) = (url.host(), url.port()) else {
        return Err(TrackerFailureReason::Unreachable);
    };
    if matches!(host, url::Host::Ipv6(_)) && !config.udp_client.supports_ipv6() {
        return Err(TrackerFailureReason::Unreachable);
    }

    let addrs = match tokio::time::timeout(
        timeout,
        udp_tracker_to_socket_addrs(host, port, config.udp_client.network())
            .instrument(trace_span!("udp_resolve")),
    )
    .await
    {
        Ok(Ok(addrs)) => addrs,
        Ok(Err(reason)) => match prev_resolved {
            // Keep previously resolved address only on transient timeout, not
            // when a network/filter actively refused resolution.
            Some(cached) if reason == TrackerFailureReason::TimedOut => cached,
            _ => return Err(reason),
        },
        Err(_) => match prev_resolved {
            Some(cached) => cached,
            None => return Err(TrackerFailureReason::TimedOut),
        },
    };

    let (uploaded, downloaded, left) = stats.wire_counts();
    let fields = tracker_comms_udp::AnnounceFields {
        info_hash: config.info_hash,
        peer_id: config.peer_id,
        downloaded,
        left,
        uploaded,
        event: udp_event_code(event),
        key: config.key,
        port: config.announce_port,
    };

    match addrs {
        UdpTrackerResolveResult::One(addr) => {
            let response = config
                .udp_client
                .announce_with_timeout(addr, fields, timeout)
                .await
                .map_err(|err| classify_udp_error(url, err))?;
            let interval = clamp_interval(Some(u64::from(response.interval)));
            Ok(AnnounceSuccess {
                peers: response.addrs,
                interval,
                min_interval: None,
                seeders: Some(response.seeders),
                leechers: Some(response.leechers),
                warning: None,
                tracker_id: None,
                resolved: Some(addrs),
            })
        }
        UdpTrackerResolveResult::Two(v4, v6) => {
            let deadline = tokio::time::Instant::now() + timeout;
            let f4 = config
                .udp_client
                .announce_with_timeout(v4.into(), fields, timeout);
            let f6 = config
                .udp_client
                .announce_with_timeout(v6.into(), fields, timeout);
            tokio::pin!(f4);
            tokio::pin!(f6);

            let (r4, r6) = tokio::select! {
                res4 = &mut f4 => match res4 {
                    Ok(a4) => {
                        let grace = deadline
                            .saturating_duration_since(tokio::time::Instant::now())
                            .min(DUAL_STACK_SIBLING_GRACE);
                        let res6 = tokio::time::timeout(grace, &mut f6)
                            .await
                            .unwrap_or(Err(UdpTrackerError::TimedOut));
                        (Ok(a4), res6)
                    }
                    Err(e4) => {
                        let remaining = deadline
                            .saturating_duration_since(tokio::time::Instant::now());
                        let res6 = tokio::time::timeout(remaining, &mut f6)
                            .await
                            .unwrap_or(Err(UdpTrackerError::TimedOut));
                        (Err(e4), res6)
                    }
                },
                res6 = &mut f6 => match res6 {
                    Ok(a6) => {
                        let grace = deadline
                            .saturating_duration_since(tokio::time::Instant::now())
                            .min(DUAL_STACK_SIBLING_GRACE);
                        let res4 = tokio::time::timeout(grace, &mut f4)
                            .await
                            .unwrap_or(Err(UdpTrackerError::TimedOut));
                        (res4, Ok(a6))
                    }
                    Err(e6) => {
                        let remaining = deadline
                            .saturating_duration_since(tokio::time::Instant::now());
                        let res4 = tokio::time::timeout(remaining, &mut f4)
                            .await
                            .unwrap_or(Err(UdpTrackerError::TimedOut));
                        (res4, Err(e6))
                    }
                },
            };

            match (r4, r6) {
                (Ok(a4), Ok(a6)) => {
                    let mut peers = a4.addrs;
                    let remaining = MAX_PEERS_PER_RESPONSE.saturating_sub(peers.len());
                    peers.extend(a6.addrs.into_iter().take(remaining));
                    let interval = clamp_interval(Some(u64::from(a4.interval.min(a6.interval))));
                    Ok(AnnounceSuccess {
                        peers,
                        interval,
                        min_interval: None,
                        seeders: Some(a4.seeders.max(a6.seeders)),
                        leechers: Some(a4.leechers.max(a6.leechers)),
                        warning: None,
                        tracker_id: None,
                        resolved: Some(addrs),
                    })
                }
                (Ok(a), Err(_)) | (Err(_), Ok(a)) => {
                    let interval = clamp_interval(Some(u64::from(a.interval)));
                    Ok(AnnounceSuccess {
                        peers: a.addrs,
                        interval,
                        min_interval: None,
                        seeders: Some(a.seeders),
                        leechers: Some(a.leechers),
                        warning: None,
                        tracker_id: None,
                        resolved: Some(addrs),
                    })
                }
                (Err(e4), Err(_)) => Err(classify_udp_error(url, e4)),
            }
        }
    }
}

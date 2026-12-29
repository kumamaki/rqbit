use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::Instant;

const NANOS_PER_SEC: u128 = 1_000_000_000;

#[derive(Default, Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct LimitsConfig {
    pub upload_bps: Option<NonZeroU32>,
    pub download_bps: Option<NonZeroU32>,
}

struct LimitState {
    bps: Option<NonZeroU32>,
    // Available tokens in nano-bytes (1 byte = NANOS_PER_SEC nano-bytes).
    tokens_nano_bytes: u128,
    last_refill: Instant,
    // Number of waiters currently sleeping for this limiter.
    active_waiters: usize,
    // Last instant at which a waiter spent time sleeping on this limiter.
    last_throttled: Option<Instant>,
}

impl LimitState {
    fn new(bps: Option<NonZeroU32>, now: Instant) -> Self {
        let tokens_nano_bytes = bps.map_or(0, |b| u128::from(b.get()) * NANOS_PER_SEC);
        Self {
            bps,
            tokens_nano_bytes,
            last_refill: now,
            active_waiters: 0,
            last_throttled: None,
        }
    }

    fn refill(&mut self, now: Instant, min_cap_nano_bytes: u128) {
        let Some(bps) = self.bps else {
            return;
        };
        let elapsed_nanos = now.saturating_duration_since(self.last_refill).as_nanos();
        if elapsed_nanos > 0 {
            let cap = (u128::from(bps.get()) * NANOS_PER_SEC).max(min_cap_nano_bytes);
            let added = elapsed_nanos.saturating_mul(u128::from(bps.get()));
            self.tokens_nano_bytes = self.tokens_nano_bytes.saturating_add(added).min(cap);
            self.last_refill = now;
        }
    }
}

/// Decrements `active_waiters` and stamps `last_throttled` even if the waiting
/// future is cancelled mid-sleep.
struct WaitGuard<'a> {
    state: &'a Mutex<LimitState>,
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        let mut s = self.state.lock();
        s.active_waiters -= 1;
        s.last_throttled = Some(Instant::now());
    }
}

struct Limit {
    current_bps: AtomicU32,
    gate: AsyncMutex<()>,
    state: Mutex<LimitState>,
    changed: Notify,
}

impl Limit {
    fn new(bps: Option<NonZeroU32>) -> Self {
        Self {
            current_bps: AtomicU32::new(bps.map_or(0, NonZeroU32::get)),
            gate: AsyncMutex::new(()),
            state: Mutex::new(LimitState::new(bps, Instant::now())),
            changed: Notify::new(),
        }
    }

    async fn acquire(&self, size: NonZeroU32) {
        self.acquire_with_tracker(size, None).await;
    }

    async fn acquire_with_tracker(&self, size: NonZeroU32, tracker: Option<&DirectionControl>) {
        if self.current_bps.load(Ordering::Acquire) == 0 {
            return;
        }

        let _gate = match self.gate.try_lock() {
            Ok(guard) => guard,
            Err(_) => {
                // Queuing behind another waiter on the shared gate counts as a
                // session-limit wait for this torrent.
                let _queue_guard = tracker.map(DirectionControl::begin_wait);
                self.gate.lock().await
            }
        };
        let needed_nano_bytes = u128::from(size.get()) * NANOS_PER_SEC;
        let mut waited = false;

        loop {
            let (wait_dur, changed_notified) = {
                let mut s = self.state.lock();
                let Some(bps) = s.bps else {
                    return;
                };
                let now = Instant::now();
                // Idle time before a request arrives never accumulates beyond the 1-second
                // burst; only time actually spent waiting here may accumulate up to `size`
                // for sub-block caps (`bps < size`).
                s.refill(now, if waited { needed_nano_bytes } else { 0 });

                if s.tokens_nano_bytes >= needed_nano_bytes {
                    s.tokens_nano_bytes -= needed_nano_bytes;
                    return;
                }

                // Deficit may exceed the 1-second burst when `bps < size` (e.g. 1 B/s
                // for a 16 KiB block). Wait the exact deficit instead of failing;
                // any timer overshoot stays credited on the next refill.
                let deficit = needed_nano_bytes - s.tokens_nano_bytes;
                let wait_nanos = deficit.div_ceil(u128::from(bps.get()));
                let wait_dur = Duration::from_nanos(u64::try_from(wait_nanos).unwrap_or(u64::MAX));

                s.active_waiters += 1;
                s.last_throttled = Some(now);
                (wait_dur, self.changed.notified())
            };

            let guard = WaitGuard { state: &self.state };
            let torrent_guard = tracker.map(DirectionControl::begin_wait);
            tokio::select! {
                () = tokio::time::sleep(wait_dur) => {}
                () = changed_notified => {}
            }
            drop(torrent_guard);
            drop(guard);
            waited = true;
        }
    }

    fn set(&self, limit: Option<NonZeroU32>) {
        let mut s = self.state.lock();
        if s.bps == limit {
            return;
        }
        let now = Instant::now();
        s.refill(now, 0);
        s.bps = limit;
        match limit {
            Some(new_bps) => {
                // Carry existing tokens over, capped at the new 1-second burst,
                // so dragging a limit control does not grant a fresh burst per step.
                let new_burst = u128::from(new_bps.get()) * NANOS_PER_SEC;
                s.tokens_nano_bytes = s.tokens_nano_bytes.min(new_burst);
            }
            None => {
                s.tokens_nano_bytes = 0;
                s.last_throttled = None;
            }
        }
        s.last_refill = now;
        self.current_bps
            .store(limit.map_or(0, NonZeroU32::get), Ordering::Release);
        drop(s);
        self.changed.notify_waiters();
    }

    fn get(&self) -> Option<NonZeroU32> {
        NonZeroU32::new(self.current_bps.load(Ordering::Acquire))
    }

    fn is_limited(&self, window: Duration) -> bool {
        let s = self.state.lock();
        if s.bps.is_none() {
            return false;
        }
        if s.active_waiters > 0 {
            return true;
        }
        s.last_throttled
            .is_some_and(|t| Instant::now().saturating_duration_since(t) <= window)
    }
}

pub struct Limits {
    down: Limit,
    up: Limit,
}

impl Limits {
    pub fn new(config: LimitsConfig) -> Self {
        Self {
            down: Limit::new(config.download_bps),
            up: Limit::new(config.upload_bps),
        }
    }

    pub async fn prepare_for_upload(&self, len: NonZeroU32) {
        self.up.acquire(len).await;
    }

    pub async fn prepare_for_download(&self, len: NonZeroU32) {
        self.down.acquire(len).await;
    }

    pub fn set_upload_bps(&self, bps: Option<NonZeroU32>) {
        self.up.set(bps);
    }

    pub fn set_download_bps(&self, bps: Option<NonZeroU32>) {
        self.down.set(bps);
    }

    pub fn get_upload_bps(&self) -> Option<NonZeroU32> {
        self.up.get()
    }

    pub fn get_download_bps(&self) -> Option<NonZeroU32> {
        self.down.get()
    }

    pub fn get_config(&self) -> LimitsConfig {
        LimitsConfig {
            upload_bps: self.get_upload_bps(),
            download_bps: self.get_download_bps(),
        }
    }

    pub(crate) fn is_download_limited(&self, window: Duration) -> bool {
        self.down.is_limited(window)
    }

    pub(crate) fn is_upload_limited(&self, window: Duration) -> bool {
        self.up.is_limited(window)
    }
}

#[derive(Default)]
struct DirectionWaitState {
    active_waiters: usize,
    last_throttled: Option<Instant>,
}

struct DirectionWaitGuard<'a> {
    control: &'a DirectionControl,
}

impl Drop for DirectionWaitGuard<'_> {
    fn drop(&mut self) {
        let mut s = self.control.wait.lock();
        s.active_waiters -= 1;
        if self.control.is_bypassed() {
            s.last_throttled = None;
        } else {
            s.last_throttled = Some(Instant::now());
        }
    }
}

struct DirectionControl {
    bypassed: AtomicBool,
    became_bypassed: Notify,
    wait: Mutex<DirectionWaitState>,
}

impl DirectionControl {
    fn new(bypassed: bool) -> Self {
        Self {
            bypassed: AtomicBool::new(bypassed),
            became_bypassed: Notify::new(),
            wait: Mutex::new(DirectionWaitState::default()),
        }
    }

    fn is_bypassed(&self) -> bool {
        self.bypassed.load(Ordering::Acquire)
    }

    fn set(&self, bypass: bool) {
        let prev = self.bypassed.swap(bypass, Ordering::AcqRel);
        if bypass {
            self.wait.lock().last_throttled = None;
            if !prev {
                self.became_bypassed.notify_waiters();
            }
        }
    }

    fn begin_wait(&self) -> DirectionWaitGuard<'_> {
        let mut s = self.wait.lock();
        s.active_waiters += 1;
        s.last_throttled = Some(Instant::now());
        DirectionWaitGuard { control: self }
    }

    fn is_limited(&self, session_limiter_limited: bool, window: Duration) -> bool {
        if self.is_bypassed() || !session_limiter_limited {
            return false;
        }
        let s = self.wait.lock();
        if s.active_waiters > 0 {
            return true;
        }
        s.last_throttled
            .is_some_and(|t| Instant::now().saturating_duration_since(t) <= window)
    }

    async fn wait_until_bypassed(&self) {
        loop {
            let notified = self.became_bypassed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_bypassed() {
                return;
            }
            notified.await;
        }
    }
}

/// Per-torrent, per-direction session rate-limit control: bypass switch plus
/// wait marks scoped to this torrent's own transfers (never to sibling torrents
/// sharing the same session limiter).
pub(crate) struct SessionLimitControl {
    down: DirectionControl,
    up: DirectionControl,
}

impl SessionLimitControl {
    pub(crate) fn new(bypass_download: bool, bypass_upload: bool) -> Self {
        Self {
            down: DirectionControl::new(bypass_download),
            up: DirectionControl::new(bypass_upload),
        }
    }

    pub(crate) fn is_download_bypassed(&self) -> bool {
        self.down.is_bypassed()
    }

    pub(crate) fn is_upload_bypassed(&self) -> bool {
        self.up.is_bypassed()
    }

    pub(crate) fn set_download_bypass(&self, bypass: bool) {
        self.down.set(bypass);
    }

    pub(crate) fn set_upload_bypass(&self, bypass: bool) {
        self.up.set(bypass);
    }

    pub(crate) async fn prepare_download(&self, session_limits: &Limits, size: NonZeroU32) {
        if self.down.is_bypassed() {
            return;
        }
        tokio::select! {
            biased;
            () = self.down.wait_until_bypassed() => {}
            () = session_limits.down.acquire_with_tracker(size, Some(&self.down)) => {}
        }
    }

    pub(crate) async fn prepare_upload(&self, session_limits: &Limits, size: NonZeroU32) {
        if self.up.is_bypassed() {
            return;
        }
        tokio::select! {
            biased;
            () = self.up.wait_until_bypassed() => {}
            () = session_limits.up.acquire_with_tracker(size, Some(&self.up)) => {}
        }
    }

    pub(crate) fn is_download_limited(&self, session_limits: &Limits, window: Duration) -> bool {
        self.down
            .is_limited(session_limits.down.is_limited(window), window)
    }

    pub(crate) fn is_upload_limited(&self, session_limits: &Limits, window: Duration) -> bool {
        self.up
            .is_limited(session_limits.up.is_limited(window), window)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use tokio::sync::oneshot;

    use super::*;

    const BLOCK: u32 = 16_384;
    const WINDOW: Duration = Duration::from_secs(1);

    #[tokio::test(start_paused = true)]
    async fn live_limit_change_unblocks_waiting_transfers_immediately() {
        let limits = Arc::new(Limits::new(LimitsConfig {
            download_bps: NonZeroU32::new(1),
            upload_bps: NonZeroU32::new(1),
        }));

        // Start a 16 KiB transfer at 1 B/s (would wait 16,383 seconds).
        let (done_tx, mut done_rx) = oneshot::channel();
        let limits_task = Arc::clone(&limits);
        let task = tokio::spawn(async move {
            limits_task
                .prepare_for_download(NonZeroU32::new(BLOCK).unwrap())
                .await;
            let _ = done_tx.send(Instant::now());
        });

        // Advance 10s: waiter is actively sleeping and reported as limited.
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(done_rx.try_recv().is_err());
        assert!(limits.is_download_limited(WINDOW));
        assert!(!limits.is_upload_limited(WINDOW));

        // Switch to unlimited: waiter wakes immediately without waiting hours.
        let switched_at = Instant::now();
        limits.set_download_bps(None);
        assert!(!limits.is_download_limited(WINDOW));

        let completed_at = tokio::time::timeout(Duration::from_secs(1), done_rx)
            .await
            .expect("waiter must wake immediately when limit becomes unlimited")
            .unwrap();
        assert_eq!(completed_at, switched_at);
        task.await.unwrap();

        // Raising from 1 B/s to 16 KiB/s wakes the waiter to pace under the new cap
        // (carrying over existing tokens rather than granting a fresh burst).
        let (up_tx, mut up_rx) = oneshot::channel();
        let limits_up = Arc::clone(&limits);
        let up_task = tokio::spawn(async move {
            limits_up
                .prepare_for_upload(NonZeroU32::new(BLOCK).unwrap())
                .await;
            let _ = up_tx.send(Instant::now());
        });

        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(up_rx.try_recv().is_err());
        assert!(limits.is_upload_limited(WINDOW));

        let raised_at = Instant::now();
        limits.set_upload_bps(NonZeroU32::new(BLOCK));
        let up_completed_at = tokio::time::timeout(Duration::from_secs(2), up_rx)
            .await
            .expect("waiter must complete promptly under the raised 16 KiB/s cap")
            .unwrap();
        let waited_after_raise = up_completed_at.saturating_duration_since(raised_at);
        assert!(
            waited_after_raise <= Duration::from_secs(1),
            "expected ~1s wait under raised cap, waited {waited_after_raise:?}"
        );
        up_task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn sub_block_low_limits_pace_slowly_instead_of_failing() {
        // 4 KiB/s with 16 KiB blocks: block 1 waits 3s (1s initial burst = 4 KiB),
        // block 2 waits 4s, block 3 waits 4s.
        let limits = Limits::new(LimitsConfig {
            download_bps: NonZeroU32::new(4_096),
            upload_bps: NonZeroU32::new(1),
        });
        let start = Instant::now();
        let block = NonZeroU32::new(BLOCK).unwrap();

        limits.prepare_for_download(block).await;
        assert_eq!(start.elapsed(), Duration::from_secs(3));
        assert!(limits.is_download_limited(WINDOW));

        limits.prepare_for_download(block).await;
        assert_eq!(start.elapsed(), Duration::from_secs(7));

        limits.prepare_for_download(block).await;
        assert_eq!(start.elapsed(), Duration::from_secs(11));

        // 1 B/s upload (Pulli's "seeding off" cap) succeeds after 16,383s rather than erroring.
        let up_start = Instant::now();
        limits.prepare_for_upload(block).await;
        assert_eq!(up_start.elapsed(), Duration::from_secs(16_383));
    }

    #[tokio::test(start_paused = true)]
    async fn high_cap_steady_state_throughput_tracks_limit_accurately() {
        // 50 MB/s cap requires ~0.33ms per 16 KiB block (sub-millisecond). Overshoot from
        // millisecond timer granularity must carry forward as credit so throughput tracks 50 MB/s.
        let cap_bps = 50_000_000u32;
        let limits = Limits::new(LimitsConfig {
            download_bps: NonZeroU32::new(cap_bps),
            upload_bps: None,
        });
        let block = NonZeroU32::new(BLOCK).unwrap();

        // Drain the initial 1-second burst.
        let warmup_end = Instant::now() + Duration::from_secs(1);
        while Instant::now() < warmup_end {
            limits.prepare_for_download(block).await;
        }

        // Measure steady-state throughput over 4 virtual seconds.
        let measure_start = Instant::now();
        let measure_end = measure_start + Duration::from_secs(4);
        let mut bytes = 0u64;
        while Instant::now() < measure_end {
            limits.prepare_for_download(block).await;
            bytes += u64::from(BLOCK);
        }
        let elapsed = measure_start.elapsed().as_secs_f64();
        let achieved_bps = bytes as f64 / elapsed;
        let target = f64::from(cap_bps);
        let ratio = achieved_bps / target;
        assert!(
            (0.97..=1.03).contains(&ratio),
            "expected throughput within ±3% of {cap_bps} B/s, got {achieved_bps:.0} B/s (ratio {ratio:.4})"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn is_limited_tracks_actual_waiting_and_decays_after_window() {
        let limits = Limits::new(LimitsConfig {
            download_bps: NonZeroU32::new(BLOCK * 2),
            upload_bps: None,
        });
        let block = NonZeroU32::new(BLOCK).unwrap();

        // Consuming up to the cap without sleeping must NOT report limited.
        limits.prepare_for_download(block).await;
        limits.prepare_for_download(block).await;
        assert!(!limits.is_download_limited(WINDOW));

        // Waiting half a second then taking one block stays within refilled tokens -> still not limited.
        tokio::time::advance(Duration::from_millis(500)).await;
        limits.prepare_for_download(block).await;
        assert!(!limits.is_download_limited(WINDOW));

        // Exceeding the cap forces a 500ms sleep -> limited is true during & right after.
        let before = Instant::now();
        limits.prepare_for_download(block).await;
        assert_eq!(before.elapsed(), Duration::from_millis(500));
        assert!(limits.is_download_limited(WINDOW));

        // After more than 1s with no waiting, limited returns to false.
        tokio::time::advance(Duration::from_millis(1_001)).await;
        assert!(!limits.is_download_limited(WINDOW));
    }

    #[tokio::test(start_paused = true)]
    async fn busy_gate_with_tokens_to_spare_does_not_report_torrent_limited() {
        let limits = Arc::new(Limits::new(LimitsConfig {
            download_bps: NonZeroU32::new(BLOCK * 100),
            upload_bps: NonZeroU32::new(BLOCK * 100),
        }));
        let control = Arc::new(SessionLimitControl::new(false, false));
        let block = NonZeroU32::new(BLOCK).unwrap();

        // Hold the gate directly while tokens are plentiful so a tracked acquire
        // misses `try_lock()` and queues without ever sleeping for tokens.
        let gate_guard = limits.down.gate.lock().await;

        let limits_task = Arc::clone(&limits);
        let control_task = Arc::clone(&control);
        let (done_tx, mut done_rx) = oneshot::channel();
        let waiter = tokio::spawn(async move {
            control_task.prepare_download(&limits_task, block).await;
            let _ = done_tx.send(());
        });

        // Let the spawned task reach `gate.lock().await` and mark `DirectionControl`.
        tokio::task::yield_now().await;
        assert!(done_rx.try_recv().is_err());
        assert!(
            !control.is_download_limited(&limits, WINDOW),
            "queuing behind an unthrottled gate must not report limited while waiting"
        );

        drop(gate_guard);
        waiter.await.unwrap();
        assert!(done_rx.try_recv().is_ok());
        assert!(
            !control.is_download_limited(&limits, WINDOW),
            "queuing behind an unthrottled gate must not report limited after release"
        );
    }
}

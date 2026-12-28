use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
    time::Instant,
};

use dashmap::DashMap;
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::RwLock;

use crate::{
    Error,
    piece_picking::PieceAvailability,
    swarm_snapshot::PeerSource,
    torrent_state::utils::{TimedExistence, atomic_inc},
    type_aliases::{BF, PeerHandle},
};

use self::stats::{AggregatePeerStats, AggregatePeerStatsAtomic};

use super::peer::{LivePeerState, Peer, PeerRx, PeerState, PeerTx};

pub mod stats;

pub(crate) enum RecordHaveResult {
    Updated { is_seeder: bool },
    OutOfRange,
}

pub(crate) struct PeerStates {
    pub session_stats: Arc<AggregatePeerStatsAtomic>,

    // This keeps track of live addresses we connected to, for PEX.
    pub live_outgoing_peers: RwLock<HashSet<PeerHandle>>,
    pub stats: AggregatePeerStatsAtomic,
    pub states: DashMap<PeerHandle, Peer>,
    pub availability: PieceAvailability,
}

impl Drop for PeerStates {
    fn drop(&mut self) {
        for (_, p) in std::mem::take(&mut self.states).into_iter() {
            p.destroy(self);
        }
    }
}

impl PeerStates {
    pub fn stats(&self) -> AggregatePeerStats {
        self.stats.snapshot()
    }

    pub fn add_if_not_seen(&self, addr: SocketAddr, source: PeerSource) -> Option<PeerHandle> {
        use dashmap::mapref::entry::Entry;
        match self.states.entry(addr) {
            Entry::Occupied(_) => None,
            Entry::Vacant(vac) => {
                vac.insert(Peer::new_with_outgoing_address(addr, source));
                atomic_inc(&self.stats.queued);
                atomic_inc(&self.session_stats.queued);

                atomic_inc(&self.stats.seen);
                atomic_inc(&self.session_stats.seen);
                Some(addr)
            }
        }
    }
    pub fn with_peer<R>(&self, addr: PeerHandle, f: impl FnOnce(&Peer) -> R) -> Option<R> {
        self.states.get(&addr).map(|e| f(e.value()))
    }

    pub fn with_peer_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut Peer) -> R,
    ) -> Option<R> {
        use crate::torrent_state::utils::timeit;
        timeit(reason, || self.states.get_mut(&addr))
            .map(|e| f(TimedExistence::new(e, reason).value_mut()))
    }

    pub fn with_live<R>(&self, addr: PeerHandle, f: impl FnOnce(&LivePeerState) -> R) -> Option<R> {
        self.with_peer(addr, |peer| peer.get_live().map(f))
            .flatten()
    }

    pub fn with_live_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut LivePeerState) -> R,
    ) -> Option<R> {
        self.with_peer_mut(addr, reason, |peer| peer.get_live_mut().map(f))
            .flatten()
    }

    pub fn drop_peer(&self, handle: PeerHandle) -> Option<Peer> {
        let p = self.states.remove(&handle).map(|r| r.1)?;
        let s = p.get_state();
        self.stats.dec(s);
        self.session_stats.dec(s);
        if let PeerState::Live(live) = s {
            self.forget_availability(live);
        }

        Some(p)
    }

    pub fn is_peer_not_interested_and_has_full_torrent(
        &self,
        handle: PeerHandle,
        total_pieces: usize,
    ) -> bool {
        self.with_live(handle, |live| {
            !live.peer_interested && live.has_full_torrent(total_pieces)
        })
        .unwrap_or(false)
    }

    pub fn mark_peer_interested_for_tx(
        &self,
        handle: PeerHandle,
        tx: &PeerTx,
        is_interested: bool,
    ) -> Option<bool> {
        self.with_live_mut(handle, "mark_peer_interested", |live| {
            if !live.tx.same_channel(tx) {
                return None;
            }
            let prev = live.peer_interested;
            live.peer_interested = is_interested;
            Some(prev)
        })
        .flatten()
    }

    pub fn mark_am_interested_for_tx(&self, handle: PeerHandle, tx: &PeerTx, is_interested: bool) {
        self.with_live_mut(handle, "mark_am_interested", |live| {
            if live.tx.same_channel(tx) {
                live.am_interested = is_interested;
            }
        });
    }

    pub fn mark_peer_choking_for_tx(&self, handle: PeerHandle, tx: &PeerTx, is_choking: bool) {
        self.with_live_mut(handle, "mark_peer_choking", |live| {
            if live.tx.same_channel(tx) {
                live.peer_choking = is_choking;
            }
        });
    }

    pub(crate) fn update_peer_speeds(&self, now: Instant) {
        for entry in self.states.iter() {
            if let PeerState::Live(live) = entry.value().get_state() {
                if now <= live.connected_at {
                    continue;
                }
                let counters = &entry.value().stats.counters;
                let fetched = counters.fetched_bytes.load(Ordering::Relaxed);
                let uploaded = counters.uploaded_bytes.load(Ordering::Relaxed);
                live.down_speed.add_snapshot(fetched, None, now);
                live.up_speed.add_snapshot(uploaded, None, now);
            }
        }
    }

    pub(crate) fn count_availability(&self, live: &mut LivePeerState, total_pieces: usize) {
        if total_pieces > 0 && live.has_full_torrent(total_pieces) {
            self.availability.add_seed();
            live.counted_as_seed = true;
        } else {
            self.availability.add_pieces(&live.bitfield);
            live.counted_as_seed = false;
        }
    }

    pub(crate) fn forget_availability(&self, live: &LivePeerState) {
        if live.counted_as_seed {
            self.availability.remove_seed();
        } else if !live.bitfield.is_empty() {
            self.availability.remove_pieces(&live.bitfield);
        }
    }

    fn apply_bitfield(&self, live: &mut LivePeerState, bitfield: BF, total_pieces: usize) {
        self.forget_availability(live);
        let len = bitfield.len().min(total_pieces);
        live.pieces_have = u32::try_from(bitfield[..len].count_ones()).unwrap_or(u32::MAX);
        live.bitfield = bitfield;
        self.count_availability(live, total_pieces);
        self.update_seeder_flag(live, total_pieces);
    }

    #[cfg(test)]
    pub fn update_bitfield(
        &self,
        handle: PeerHandle,
        bitfield: BF,
        total_pieces: usize,
    ) -> Option<()> {
        self.with_live_mut(handle, "update_bitfield", |live| {
            self.apply_bitfield(live, bitfield, total_pieces);
        })
    }

    pub fn update_bitfield_for_tx(
        &self,
        handle: PeerHandle,
        tx: &PeerTx,
        bitfield: BF,
        total_pieces: usize,
    ) -> Option<()> {
        self.with_live_mut(handle, "update_bitfield", |live| {
            if !live.tx.same_channel(tx) {
                return None;
            }
            self.apply_bitfield(live, bitfield, total_pieces);
            Some(())
        })
        .flatten()
    }

    pub fn record_have_for_tx(
        &self,
        handle: PeerHandle,
        tx: &PeerTx,
        have: usize,
        bitfield_bytes: usize,
        total_pieces: usize,
    ) -> Option<RecordHaveResult> {
        self.with_live_mut(handle, "on_have", |live| {
            if !live.tx.same_channel(tx) {
                return None;
            }
            if have >= total_pieces {
                return Some(RecordHaveResult::OutOfRange);
            }
            // If bitfield wasn't allocated yet, let's do it. Some clients start empty
            // so they never send bitfields.
            if live.bitfield.is_empty() {
                live.bitfield = BF::from_boxed_slice(vec![0u8; bitfield_bytes].into_boxed_slice());
            }
            let was_set = live.bitfield.replace(have, true);
            if !was_set {
                live.pieces_have += 1;
                if !live.counted_as_seed {
                    self.availability.add_piece(have);
                }
            }
            self.update_seeder_flag(live, total_pieces);
            Some(RecordHaveResult::Updated {
                is_seeder: live.seeder,
            })
        })
        .flatten()
    }

    // Recompute the cached "this peer has the full torrent" flag after its bitfield
    // changed, keeping the aggregate seeder counters in sync. Must be called on every
    // bitfield change of a live peer.
    pub fn update_seeder_flag(&self, live: &mut LivePeerState, total_pieces: usize) {
        let seeder = live.has_full_torrent(total_pieces);
        if seeder == live.seeder {
            return;
        }
        live.seeder = seeder;
        self.stats.seeder_flag_changed(seeder);
        self.session_stats.seeder_flag_changed(seeder);
    }

    pub fn mark_peer_connecting(&self, h: PeerHandle) -> crate::Result<(PeerRx, PeerTx)> {
        let rx = self
            .with_peer_mut(h, "mark_peer_connecting", |peer| {
                peer.idle_to_connecting(self)
                    .ok_or(Error::BugInvalidPeerState)
            })
            .ok_or(Error::BugPeerNotFound)??;
        Ok(rx)
    }

    pub fn reset_peer_backoff(&self, handle: PeerHandle) {
        self.with_peer_mut(handle, "reset_peer_backoff", |p| {
            p.stats.reset_backoff();
        });
    }

    pub fn mark_peer_not_needed(&self, handle: PeerHandle) -> Option<PeerState> {
        let prev = self.with_peer_mut(handle, "mark_peer_not_needed", |peer| {
            peer.set_not_needed(self)
        })?;
        Some(prev)
    }

    pub(crate) fn on_steal(
        &self,
        from_peer: SocketAddr,
        to_peer: SocketAddr,
        stolen_idx: ValidPieceIndex,
    ) {
        self.with_peer(to_peer, |p| {
            atomic_inc(&p.stats.counters.times_i_stole);
        });
        self.with_peer(from_peer, |p| {
            atomic_inc(&p.stats.counters.times_stolen_from_me);
        });
        self.stats.inc_steals();
        self.session_stats.inc_steals();

        self.with_live_mut(from_peer, "send_cancellations", |live| {
            live.cancel_inflight_requests_for_piece(stolen_idx);
        });
    }
}

#[cfg(test)]
mod tests {
    use librqbit_core::hash_id::Id20;

    use super::*;
    use crate::stream_connect::ConnectionKind;

    const TOTAL_PIECES: usize = 8;

    fn full_bitfield() -> BF {
        BF::from_boxed_slice(vec![0xffu8; 1].into_boxed_slice())
    }

    fn empty_bitfield() -> BF {
        BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice())
    }

    fn make_peer_states_with_pieces(total_pieces: u32) -> PeerStates {
        PeerStates {
            session_stats: Default::default(),
            live_outgoing_peers: Default::default(),
            stats: Default::default(),
            states: Default::default(),
            availability: PieceAvailability::new(total_pieces),
        }
    }

    fn make_peer_states() -> PeerStates {
        make_peer_states_with_pieces(u32::try_from(TOTAL_PIECES).unwrap())
    }

    // Returns the peer handle, tx, and rx (keeping the receiving end alive).
    fn add_live_peer_with_tx(peers: &PeerStates, addr: &str) -> (PeerHandle, PeerTx, PeerRx) {
        let addr: SocketAddr = addr.parse().unwrap();
        peers.add_if_not_seen(addr, PeerSource::Caller);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "test", |peer| {
                peer.incoming_connection(Id20::default(), tx.clone(), peers, ConnectionKind::Tcp)
            })
            .unwrap()
            .unwrap();
        (addr, tx, rx)
    }

    // Returns the peer handle, keeping the receiving end of the peer channel alive.
    fn add_live_peer(peers: &PeerStates, addr: &str) -> (PeerHandle, PeerRx) {
        let (addr, _tx, rx) = add_live_peer_with_tx(peers, addr);
        (addr, rx)
    }

    fn live_seeders(peers: &PeerStates) -> (u32, u32) {
        (
            peers.stats().live_seeders,
            peers.session_stats.snapshot().live_seeders,
        )
    }

    #[test]
    fn full_bitfield_counts_as_seeder_and_is_uncounted_on_disconnect() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        // Repeated updates must not double-count.
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.drop_peer(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn bitfield_completed_piece_by_piece_counts_as_seeder() {
        let peers = make_peer_states();
        let (addr, tx, _rx) = add_live_peer_with_tx(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield_for_tx(addr, &tx, empty_bitfield(), TOTAL_PIECES)
            .unwrap();

        for piece in 0..TOTAL_PIECES {
            peers
                .record_have_for_tx(addr, &tx, piece, 1, TOTAL_PIECES)
                .unwrap();
            let expected = u32::from(piece == TOTAL_PIECES - 1);
            assert_eq!(live_seeders(&peers), (expected, expected));
        }
    }

    #[test]
    fn seeder_is_uncounted_when_peer_leaves_live_state() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.mark_peer_not_needed(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn seeders_are_counted_per_peer() {
        let peers = make_peer_states();
        let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
        let (b, _rx_b) = add_live_peer(&peers, "127.0.0.1:1235");

        peers
            .update_bitfield(a, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        peers
            .update_bitfield(b, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers
            .update_bitfield(b, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (2, 2));

        peers.drop_peer(a).unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));
    }

    fn bf_from_pieces(bitfield_bytes: usize, pieces: &[usize], set_trailing_padding: bool) -> BF {
        let mut bf = BF::from_boxed_slice(vec![0u8; bitfield_bytes].into_boxed_slice());
        for &p in pieces {
            bf.set(p, true);
        }
        if set_trailing_padding {
            // Set high padding bits (10..16) to ensure availability ignores padding.
            for p in 10..(bitfield_bytes * 8) {
                bf.set(p, true);
            }
        }
        bf
    }

    fn assert_availability_matches_live_recount(
        peers: &PeerStates,
        total_pieces: usize,
        step: &str,
    ) {
        let mut expected = vec![0u32; total_pieces];
        for entry in peers.states.iter() {
            if let PeerState::Live(live) = entry.value().get_state() {
                let mut peer_count = 0u32;
                for (p, slot) in expected.iter_mut().enumerate() {
                    if live.bitfield.get(p).as_deref() == Some(&true) {
                        *slot += 1;
                        peer_count += 1;
                    }
                }
                assert_eq!(
                    live.pieces_have,
                    peer_count,
                    "pieces_have mismatch for peer {} after step: {step}",
                    entry.key()
                );
            }
        }
        for (p, &exp) in expected.iter().enumerate() {
            assert_eq!(
                peers.availability.get(p),
                exp,
                "availability mismatch for piece {p} after step: {step}"
            );
        }
    }

    #[test]
    fn availability_matches_live_recount_across_all_transitions() {
        // Non-multiple of 8 so trailing bitfield padding bits (10..16) are tested.
        const PIECES: usize = 10;
        const BF_BYTES: usize = 2;

        let peers = make_peer_states_with_pieces(u32::try_from(PIECES).unwrap());
        assert_availability_matches_live_recount(&peers, PIECES, "initial empty");

        // 1. Peer A: first partial bitfield (with trailing padding bits set).
        let (a, tx_a1, _rx_a1) = add_live_peer_with_tx(&peers, "127.0.0.1:2001");
        peers
            .update_bitfield_for_tx(
                a,
                &tx_a1,
                bf_from_pieces(BF_BYTES, &[0, 2, 9], true),
                PIECES,
            )
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "A first partial bitfield");

        // 2. Peer A: second bitfield replaces first, then repeated have, then out-of-range have.
        peers
            .update_bitfield_for_tx(
                a,
                &tx_a1,
                bf_from_pieces(BF_BYTES, &[1, 2, 5], false),
                PIECES,
            )
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "A replacement partial bitfield");

        peers
            .record_have_for_tx(a, &tx_a1, 2, BF_BYTES, PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "A duplicate have");

        peers
            .record_have_for_tx(a, &tx_a1, 7, BF_BYTES, PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "A new have");

        assert!(matches!(
            peers.record_have_for_tx(a, &tx_a1, PIECES, BF_BYTES, PIECES),
            Some(RecordHaveResult::OutOfRange)
        ));
        assert_availability_matches_live_recount(&peers, PIECES, "A out-of-range have");

        // 3. Peer B: empty-start peer sending only haves until it becomes a seeder.
        let (b, tx_b, _rx_b) = add_live_peer_with_tx(&peers, "127.0.0.1:2002");
        for p in 0..PIECES {
            peers
                .record_have_for_tx(b, &tx_b, p, BF_BYTES, PIECES)
                .unwrap();
            assert_availability_matches_live_recount(
                &peers,
                PIECES,
                &format!("B empty-start have {p}"),
            );
        }
        assert_eq!(live_seeders(&peers), (1, 1));
        // Duplicate have after reaching full torrent via haves.
        peers
            .record_have_for_tx(b, &tx_b, 0, BF_BYTES, PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "B duplicate have as seeder");

        // 4. Peer C: full-bitfield seeder (counted_as_seed = true) + duplicate have + replaced with partial + back to full.
        let (c, tx_c, _rx_c) = add_live_peer_with_tx(&peers, "127.0.0.1:2003");
        let full_10 = bf_from_pieces(BF_BYTES, &(0..PIECES).collect::<Vec<_>>(), true);
        peers
            .update_bitfield_for_tx(c, &tx_c, full_10.clone(), PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "C full-bitfield seeder");
        peers
            .record_have_for_tx(c, &tx_c, 3, BF_BYTES, PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "C duplicate have on seed");
        peers
            .update_bitfield_for_tx(c, &tx_c, bf_from_pieces(BF_BYTES, &[3, 4], false), PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "C seed replaced by partial");
        peers
            .update_bitfield_for_tx(c, &tx_c, full_10.clone(), PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "C partial replaced by seed");

        // 5. Peer B (seeder via haves) transitions to Dead.
        peers
            .with_peer_mut(b, "test_dead", |peer| {
                peer.set_state(PeerState::Dead, &peers);
            })
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "B -> Dead");

        // 6. Peer C (counted_as_seed) transitions to NotNeeded.
        peers.mark_peer_not_needed(c).unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "C -> NotNeeded");

        // 7. Peer A replaced by a newer connection on the same address:
        //    NotNeeded -> incoming replacement; stale tx_a1 mutations must be ignored.
        peers.mark_peer_not_needed(a).unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "A -> NotNeeded");
        let (_, tx_a2, _rx_a2) = add_live_peer_with_tx(&peers, "127.0.0.1:2001");
        peers
            .update_bitfield_for_tx(a, &tx_a2, bf_from_pieces(BF_BYTES, &[8, 9], false), PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "A replacement connection");
        // Stale connection attempts to mutate A's bitfield/have -> ignored.
        assert!(
            peers
                .update_bitfield_for_tx(a, &tx_a1, full_10.clone(), PIECES)
                .is_none()
        );
        assert!(
            peers
                .record_have_for_tx(a, &tx_a1, 0, BF_BYTES, PIECES)
                .is_none()
        );
        assert_availability_matches_live_recount(&peers, PIECES, "A stale tx ignored");

        // 8. Peer D added and removed via drop_peer.
        let (d, tx_d, _rx_d) = add_live_peer_with_tx(&peers, "127.0.0.1:2004");
        peers
            .update_bitfield_for_tx(d, &tx_d, full_10, PIECES)
            .unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "D full seeder added");
        peers.drop_peer(d).unwrap();
        assert_availability_matches_live_recount(&peers, PIECES, "D dropped via drop_peer");

        // 9. Dropping PeerStates destroys remaining live peers cleanly (Peer A still live).
        drop(peers);
    }

    #[test]
    #[should_panic(expected = "piece availability went below zero")]
    fn availability_underflow_panics_instead_of_clamping() {
        let avail = PieceAvailability::new(4);
        let bf = bf_from_pieces(1, &[1], false);
        avail.remove_pieces(&bf);
    }

    #[test]
    fn first_peer_source_wins_and_new_connection_resets_speed() {
        let peers = make_peer_states();
        let addr: SocketAddr = "127.0.0.1:2099".parse().unwrap();
        assert_eq!(
            peers.add_if_not_seen(addr, PeerSource::LocalDiscovery),
            Some(addr)
        );
        // Later discovery from another source must not overwrite the first source.
        assert_eq!(peers.add_if_not_seen(addr, PeerSource::PeerExchange), None);
        assert_eq!(
            peers.with_peer(addr, |p| p.source),
            Some(PeerSource::LocalDiscovery)
        );

        let (tx1, _rx1) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "test", |p| {
                p.incoming_connection(Id20::default(), tx1, &peers, ConnectionKind::Tcp)
            })
            .unwrap()
            .unwrap();
        // Simulate 1 MiB fetched on connection 1 and advance estimator at 1s cadence.
        peers.with_peer(addr, |p| {
            p.stats
                .counters
                .fetched_bytes
                .store(1_048_576, Ordering::Relaxed);
        });
        let base = Instant::now();
        peers.update_peer_speeds(base + std::time::Duration::from_secs(1));
        let speed1 = peers.with_live(addr, |l| l.down_speed.bps()).unwrap();
        assert!(speed1 > 0, "connection 1 should report positive speed");

        // After 5 idle 1-second samples (the ~5s window), speed decays to 0.
        for s in 2..=6u64 {
            peers.update_peer_speeds(base + std::time::Duration::from_secs(s));
        }
        assert_eq!(
            peers.with_live(addr, |l| l.down_speed.bps()),
            Some(0),
            "idle peer speed must decay to 0 after the 5-second window"
        );

        // Disconnect and reconnect on the same address: source stays LocalDiscovery, speed resets to 0.
        peers.mark_peer_not_needed(addr).unwrap();
        let (tx2, _rx2) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "test", |p| {
                p.incoming_connection(Id20::default(), tx2, &peers, ConnectionKind::Tcp)
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            peers.with_peer(addr, |p| p.source),
            Some(PeerSource::LocalDiscovery)
        );
        assert_eq!(peers.with_live(addr, |l| l.down_speed.bps()), Some(0));
        // Next tick with no new bytes on connection 2 stays at 0 (does not inherit old 1 MiB).
        peers.update_peer_speeds(base + std::time::Duration::from_secs(7));
        assert_eq!(peers.with_live(addr, |l| l.down_speed.bps()), Some(0));
    }
}

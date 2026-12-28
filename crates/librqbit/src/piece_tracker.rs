//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use buffers::ByteBuf;
use librqbit_core::lengths::ValidPieceIndex;
use peer_binary_protocol::Piece;

use crate::{
    chunk_tracker::{ChunkMarkingResult, ChunkTracker, HaveNeededSelected},
    file_info::FileInfo,
    piece_picking::{FilePriority, PieceAvailability, PiecePicker},
    type_aliases::{BS, PeerHandle},
};

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    pub started: Instant,
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for open streams).
    pub priority_pieces: I,
    /// Piece picker ordering queued pieces according to priority and order.
    pub picker: &'a PiecePicker,
    /// Connected-peer availability counts per piece.
    pub availability: &'a PieceAvailability,
    /// Bitfield of pieces held by `peer`.
    pub peer_bitfield: &'a BS,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
}

/// Result of [`PieceTracker::set_piece_priorities`].
pub(crate) struct PriorityUpdate {
    pub hns: HaveNeededSelected,
    pub released: Vec<(ValidPieceIndex, PeerHandle)>,
    pub discarded_bytes: u64,
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
}

impl PieceTracker {
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
        }
    }

    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        for piece in self.inflight.into_keys() {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    /// Attempt to acquire a piece for the requesting peer:
    /// 1. Try to steal from a peer 10x slower
    /// 2. Reserve an open stream's needed piece
    /// 3. Pick one queued piece via [`PiecePicker`] (priority -> order)
    /// 4. Try to steal from a peer 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    pub fn acquire_piece<I, S>(&mut self, mut req: AcquireRequest<'_, I, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        S: Fn(ValidPieceIndex) -> bool,
    {
        if let Some(result) = self.try_steal(&req, 10.0) {
            return result;
        }

        for piece in &mut req.priority_pieces {
            if !self.chunks.is_piece_have(piece)
                && !self.inflight.contains_key(&piece)
                && peer_has(req.peer_bitfield, piece)
            {
                return self.reserve_piece(piece, req.peer);
            }
        }

        if let Some(piece) = self.pick_queued(&req) {
            return self.reserve_piece(piece, req.peer);
        }

        if let Some(result) = self.try_steal(&req, 3.0) {
            return result;
        }

        AcquireResult::NoneAvailable
    }

    fn pick_queued<I, S>(&self, req: &AcquireRequest<'_, I, S>) -> Option<ValidPieceIndex>
    where
        I: Iterator<Item = ValidPieceIndex>,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let picked = req.picker.pick(
            self.chunks.queued_pieces(),
            self.chunks.piece_priorities(),
            self.chunks.get_hns().have_bytes,
            req.availability,
            req.peer_bitfield,
        )?;
        let idx = u32::try_from(picked).ok()?;
        self.chunks.get_lengths().validate_piece_index(idx)
    }

    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                started: Instant::now(),
            },
        );
        AcquireResult::Reserved(piece)
    }

    fn try_steal<I, S>(
        &mut self,
        req: &AcquireRequest<'_, I, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let min_elapsed = Duration::from_secs_f64(my_avg.as_secs_f64() * threshold);

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download).
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer != req.peer)
            .filter(|(p, _)| peer_has(req.peer_bitfield, **p))
            .map(|(p, info)| (*p, info.peer, info.started.elapsed()))
            .filter(|(_, _, elapsed)| *elapsed >= min_elapsed)
            .max_by_key(|(_, _, elapsed)| *elapsed)?;

        if !(req.can_steal)(piece) {
            return None;
        }

        let info = self.inflight.get_mut(&piece)?;
        info.peer = req.peer;
        info.started = Instant::now();

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    pub fn take_inflight(&mut self, piece: ValidPieceIndex) -> Option<Duration> {
        let inflight = self.inflight.remove(&piece)?;
        Some(inflight.started.elapsed())
    }

    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - requeues the piece
    /// and returns the number of previously received payload bytes discarded.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) -> u64 {
        self.chunks.mark_piece_broken_if_not_have(piece)
    }

    /// Release all pieces owned by a peer (on peer death or disconnect).
    ///
    /// Moves all pieces owned by the peer from IN_FLIGHT back to QUEUED.
    /// Returns `(released_piece_count, discarded_chunk_bytes)`.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> (usize, u64) {
        let pieces_to_release: Vec<_> = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer == peer)
            .map(|(p, _)| *p)
            .collect();

        let count = pieces_to_release.len();
        let mut discarded_bytes = 0u64;
        for piece in pieces_to_release {
            self.inflight.remove(&piece);
            discarded_bytes += self.chunks.mark_piece_broken_if_not_have(piece);
        }
        (count, discarded_bytes)
    }

    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    pub(crate) fn inflight_piece_indices(&self) -> impl Iterator<Item = ValidPieceIndex> + '_ {
        self.inflight.keys().copied()
    }

    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    pub fn mark_chunk_downloaded(
        &mut self,
        piece: &Piece<ByteBuf<'_>>,
    ) -> Option<ChunkMarkingResult> {
        self.chunks.mark_chunk_downloaded(piece)
    }

    /// Replaces effective per-piece priorities and releases any in-flight pieces
    /// whose effective priority dropped to `Skip` unless needed by an open stream.
    ///
    /// Returns the new [`HaveNeededSelected`], the released `(piece, peer)` pairs so the
    /// caller can cancel chunk requests after dropping the torrent state lock, and the
    /// number of previously received chunk bytes discarded from those pieces.
    pub(crate) fn set_piece_priorities(
        &mut self,
        piece_priorities: Box<[FilePriority]>,
        is_streamed: impl Fn(ValidPieceIndex) -> bool,
    ) -> anyhow::Result<PriorityUpdate> {
        let inflight = &self.inflight;
        let hns = self
            .chunks
            .set_piece_priorities(piece_priorities, |p| inflight.contains_key(&p))?;

        let selected = self.chunks.get_selected_pieces();
        let released: Vec<(ValidPieceIndex, PeerHandle)> = self
            .inflight
            .iter()
            .filter(|(p, _)| !selected[p.get_usize()] && !is_streamed(**p))
            .map(|(p, info)| (*p, info.peer))
            .collect();

        let mut discarded_bytes = 0u64;
        for &(piece, _) in &released {
            self.inflight.remove(&piece);
            discarded_bytes += self.chunks.mark_piece_broken_if_not_have(piece);
        }

        Ok(PriorityUpdate {
            hns,
            released,
            discarded_bytes,
        })
    }

    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[inline]
fn peer_has(bitfield: &BS, piece: ValidPieceIndex) -> bool {
    bitfield.get(piece.get_usize()).is_some_and(|bit| *bit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bitv::BitV as BitVTrait,
        piece_picking::{PieceAvailability, PieceOrder, PiecePicker},
        type_aliases::{BF, FileInfos},
    };
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        let piece_length = 16384u32;
        let total_length = piece_length as u64 * num_pieces as u64;
        let lengths = Lengths::new(total_length, piece_length).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        let prios = vec![FilePriority::Normal; num_pieces as usize].into_boxed_slice();
        let file_infos = make_test_file_infos(num_pieces);
        ChunkTracker::new(have.into_dyn(), prios, lengths, &file_infos).unwrap()
    }

    fn make_picker(chunks: &ChunkTracker, num_pieces: u32, order: PieceOrder) -> PiecePicker {
        let files = make_test_file_infos(num_pieces);
        PiecePicker::new(
            order,
            *chunks.get_lengths(),
            &files,
            &[FilePriority::Normal],
        )
    }

    fn make_bf(chunks: &ChunkTracker, pred: impl Fn(u32) -> bool) -> BF {
        let lengths = chunks.get_lengths();
        let mut bf =
            BF::from_boxed_slice(vec![0u8; lengths.piece_bitfield_bytes()].into_boxed_slice());
        for i in 0..lengths.total_pieces() {
            if pred(i) {
                bf.set(i as usize, true);
            }
        }
        bf
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let all_bf = make_bf(&chunks, |_| true);
        let mut tracker = PieceTracker::new(chunks);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let partial_bf = make_bf(&chunks, |p| p >= 2);
        let mut tracker = PieceTracker::new(chunks);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &partial_bf,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 4);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let all_bf = make_bf(&chunks, |_| true);
        let mut tracker = PieceTracker::new(chunks);

        let AcquireResult::Reserved(piece) = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };

        let duration = tracker.take_inflight(piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let all_bf = make_bf(&chunks, |_| true);
        let mut tracker = PieceTracker::new(chunks);

        let AcquireResult::Reserved(piece) = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };

        let only_that = make_bf(tracker.chunks(), |p| p == piece.get());
        assert!(tracker.take_inflight(piece).is_some());
        tracker.mark_piece_hash_failed(piece);
        assert!(!tracker.is_inflight(piece));
        assert!(!tracker.chunks().is_piece_have(piece));

        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &only_that,
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let all_bf = make_bf(&chunks, |_| true);
        let mut tracker = PieceTracker::new(chunks);

        let peer_a = peer(1);
        let peer_b = peer(2);

        let AcquireResult::Reserved(piece_a1) = tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };
        let AcquireResult::Reserved(piece_a2) = tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };
        let AcquireResult::Reserved(piece_b) = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };

        assert_eq!(tracker.inflight_count(), 3);
        let (released, discarded) = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(discarded, 0);
        assert_eq!(tracker.inflight_count(), 1);
        assert!(tracker.is_inflight(piece_b));
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let all_bf = make_bf(&chunks, |_| true);
        let mut tracker = PieceTracker::new(chunks);

        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        });
        assert_eq!(tracker.inflight_count(), 2);

        let chunks = tracker.into_chunks();
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let all_bf = make_bf(&chunks, |_| true);
        let mut tracker = PieceTracker::new(chunks);

        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: [piece3, piece2].into_iter(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let empty_bf = make_bf(&chunks, |_| false);
        let mut tracker = PieceTracker::new(chunks);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &empty_bf,
            can_steal: |_| true,
        });

        assert!(matches!(result, AcquireResult::NoneAvailable));
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();
        assert!(tracker.take_inflight(piece).is_none());
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        let chunks = make_test_chunk_tracker(5);
        let picker = make_picker(&chunks, 5, PieceOrder::InOrder);
        let avail = PieceAvailability::new(5);
        let all_bf = make_bf(&chunks, |_| true);
        let only_4_bf = make_bf(&chunks, |p| p == 4);
        let mut tracker = PieceTracker::new(chunks);

        let peer_a = peer(1);
        let peer_b = peer(2);

        let AcquireResult::Reserved(piece_0) = tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };
        assert_eq!(piece_0.get(), 0);

        let AcquireResult::Reserved(piece_4) = tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };
        assert_eq!(piece_4.get(), 4);

        // Age in-flight timestamps synthetically instead of sleeping.
        let old = Instant::now() - Duration::from_secs(10);
        for info in tracker.inflight.values_mut() {
            info.started = old;
        }

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &only_4_bf,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4);
                assert_eq!(from_peer, peer_a);
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }

    #[test]
    fn test_skipping_releases_inflight_unless_streamed() {
        let chunks = make_test_chunk_tracker(4);
        let picker = make_picker(&chunks, 4, PieceOrder::InOrder);
        let avail = PieceAvailability::new(4);
        let all_bf = make_bf(&chunks, |_| true);
        let mut tracker = PieceTracker::new(chunks);

        let peer_a = peer(1);
        let AcquireResult::Reserved(p0) = tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };
        let AcquireResult::Reserved(p3) = tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picker: &picker,
            availability: &avail,
            peer_bitfield: &all_bf,
            can_steal: |_| true,
        }) else {
            panic!("Expected Reserved");
        };

        // Drop all pieces to Skip, with p3 needed by an open stream.
        let update = tracker
            .set_piece_priorities(vec![FilePriority::Skip; 4].into_boxed_slice(), |p| p == p3)
            .unwrap();
        assert_eq!(update.released, vec![(p0, peer_a)]);
        assert_eq!(update.discarded_bytes, 0);
        assert!(!tracker.is_inflight(p0));
        assert!(tracker.is_inflight(p3));
        assert!(!tracker.chunks().queued_pieces()[p0.get_usize()]);
    }
}

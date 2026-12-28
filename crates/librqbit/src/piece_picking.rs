//! File priorities, piece availability, and piece picking order.
//!
//! Three separate facts decide the next piece:
//! - *What is wanted:* one [`FilePriority`] per file (`Skip | Low | Normal | High`).
//!   Selection is derived from it; a piece takes the highest priority of every
//!   non-padding file touching it.
//! - *How many peers have it:* [`PieceAvailability`], owned by the peer table and
//!   mutated only where a live peer's bitfield changes or a peer leaves `Live`.
//! - *The order:* [`PieceOrder::RarestFirst`] (default) or [`PieceOrder::InOrder`].
//!   [`PiecePicker`] reads the first two and returns one piece without mutating anything.

use std::{
    cmp::Reverse,
    collections::HashSet,
    ops::Range,
    sync::atomic::{AtomicU32, Ordering},
};

use anyhow::bail;
use librqbit_core::lengths::Lengths;
use rand::RngExt;
use serde::{Deserialize, Serialize};

use crate::{
    file_info::FileInfo,
    type_aliases::{BS, FileInfos},
};

/// Download priority of one file in a torrent.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub enum FilePriority {
    Skip = 0,
    Low = 1,
    #[default]
    Normal = 2,
    High = 3,
}

impl FilePriority {
    pub const fn is_wanted(self) -> bool {
        !matches!(self, Self::Skip)
    }
}

/// Piece selection order for a torrent.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PieceOrder {
    /// Favor the queued piece held by the fewest connected peers (ties broken
    /// randomly per run), picking the first few pieces at random so a fresh
    /// download quickly has whole pieces to share.
    #[default]
    RarestFirst,
    /// Download each wanted file's first and last pieces, then the rest from
    /// start to end, with files ordered by name within each priority tier.
    InOrder,
}

/// How many pieces are picked at random before rarest-first takes over.
const INITIAL_RANDOM_PIECES: u64 = 4;

/// Per-file priority truth for a torrent. Padding files are always [`FilePriority::Skip`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FilePrioritySet {
    files: Vec<FilePriority>,
}

impl FilePrioritySet {
    pub fn from_options(
        file_infos: &FileInfos,
        only_files: Option<&[usize]>,
        file_priorities: Option<Vec<FilePriority>>,
    ) -> anyhow::Result<Self> {
        let mut files = match (only_files, file_priorities) {
            (Some(_), Some(_)) => {
                bail!("only_files and file_priorities are mutually exclusive");
            }
            (None, Some(priorities)) => {
                if priorities.len() != file_infos.len() {
                    bail!(
                        "file_priorities length ({}) does not match file count ({})",
                        priorities.len(),
                        file_infos.len()
                    );
                }
                priorities
            }
            (Some(only), None) => {
                let mut v = vec![FilePriority::Skip; file_infos.len()];
                for &idx in only {
                    if idx >= file_infos.len() {
                        bail!("file id {idx} is out of range");
                    }
                    v[idx] = FilePriority::Normal;
                }
                v
            }
            (None, None) => vec![FilePriority::Normal; file_infos.len()],
        };
        Self::zero_padding(&mut files, file_infos);
        Ok(Self { files })
    }

    fn zero_padding(files: &mut [FilePriority], file_infos: &FileInfos) {
        for (prio, fi) in files.iter_mut().zip(file_infos.iter()) {
            if fi.attrs.padding {
                *prio = FilePriority::Skip;
            }
        }
    }

    pub fn as_slice(&self) -> &[FilePriority] {
        &self.files
    }

    pub fn set_all(
        &mut self,
        file_infos: &FileInfos,
        mut priorities: Vec<FilePriority>,
    ) -> anyhow::Result<()> {
        if priorities.len() != file_infos.len() {
            bail!(
                "file_priorities length ({}) does not match file count ({})",
                priorities.len(),
                file_infos.len()
            );
        }
        Self::zero_padding(&mut priorities, file_infos);
        self.files = priorities;
        Ok(())
    }

    /// Thin compatibility wrapper for `update_only_files`: files in `only_files`
    /// that are already wanted keep their existing priority; skipped ones become
    /// `Normal`; unlisted (and padding) files become `Skip`.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        only_files: &HashSet<usize>,
    ) -> anyhow::Result<()> {
        let file_count = file_infos.len();
        for &f in only_files {
            if f >= file_count {
                bail!("only_files contains invalid value {f}");
            }
        }
        for (idx, (prio, fi)) in self.files.iter_mut().zip(file_infos.iter()).enumerate() {
            if fi.attrs.padding || !only_files.contains(&idx) {
                *prio = FilePriority::Skip;
            } else if !prio.is_wanted() {
                *prio = FilePriority::Normal;
            }
        }
        Ok(())
    }

    /// Returns `None` when every non-padding file is wanted, otherwise the list
    /// of wanted file indices.
    pub fn only_files(&self, file_infos: &FileInfos) -> Option<Vec<usize>> {
        let mut all_non_padding_wanted = true;
        let mut wanted = Vec::new();
        for (idx, (&prio, fi)) in self.files.iter().zip(file_infos.iter()).enumerate() {
            if fi.attrs.padding {
                continue;
            }
            if prio.is_wanted() {
                wanted.push(idx);
            } else {
                all_non_padding_wanted = false;
            }
        }
        if all_non_padding_wanted {
            None
        } else {
            Some(wanted)
        }
    }

    /// Derives each piece's effective priority as the maximum across all
    /// non-padding files touching that piece.
    pub fn derive_piece_priorities(
        &self,
        lengths: &Lengths,
        file_infos: &FileInfos,
    ) -> Box<[FilePriority]> {
        let total = lengths.total_pieces() as usize;
        let mut pieces = vec![FilePriority::Skip; total].into_boxed_slice();
        for (&prio, fi) in self.files.iter().zip(file_infos.iter()) {
            if fi.attrs.padding || !prio.is_wanted() {
                continue;
            }
            let range = fi.piece_range_usize();
            let end = range.end.min(total);
            for slot in &mut pieces[range.start.min(end)..end] {
                if prio > *slot {
                    *slot = prio;
                }
            }
        }
        pieces
    }
}

/// Exact count of connected live peers holding each piece.
///
/// Peers whose bitfield covered the entire torrent on arrival are tracked in
/// `seeds` (O(1) on connect/disconnect) instead of incrementing every piece.
/// Underflow panics instead of clamping quietly so availability drift bugs
/// surface immediately.
pub(crate) struct PieceAvailability {
    counts: Box<[AtomicU32]>,
    seeds: AtomicU32,
}

fn decrement(counter: &AtomicU32) {
    let prev = counter.fetch_sub(1, Ordering::Relaxed);
    assert!(prev > 0, "bug: piece availability went below zero");
}

impl PieceAvailability {
    pub fn new(total_pieces: u32) -> Self {
        Self {
            counts: (0..total_pieces).map(|_| AtomicU32::new(0)).collect(),
            seeds: AtomicU32::new(0),
        }
    }

    pub fn add_seed(&self) {
        self.seeds.fetch_add(1, Ordering::Relaxed);
    }

    pub fn remove_seed(&self) {
        decrement(&self.seeds);
    }

    pub fn add_piece(&self, piece: usize) {
        if let Some(c) = self.counts.get(piece) {
            c.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Count every set bit within `0..total_pieces`; trailing padding bits are ignored.
    pub fn add_pieces(&self, bits: &BS) {
        let len = bits.len().min(self.counts.len());
        for piece in bits[..len].iter_ones() {
            self.counts[piece].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Undo [`Self::add_pieces`] for the same bitfield.
    pub fn remove_pieces(&self, bits: &BS) {
        let len = bits.len().min(self.counts.len());
        for piece in bits[..len].iter_ones() {
            decrement(&self.counts[piece]);
        }
    }

    /// Raw non-seed peer count for `piece`. Useful for relative rarity
    /// comparisons where the shared `seeds` counter cancels out.
    #[inline]
    pub(crate) fn raw_count(&self, piece: usize) -> u32 {
        self.counts
            .get(piece)
            .map(|c| c.load(Ordering::Relaxed))
            .unwrap_or_default()
    }

    /// Fill `slot.copies` for each piece in `pieces` without holding any locks.
    pub(crate) fn fill_copies(&self, pieces: &mut [crate::swarm_snapshot::PieceSnapshot]) {
        let seeds = self.seeds.load(Ordering::Relaxed);
        for (slot, count) in pieces.iter_mut().zip(self.counts.iter()) {
            slot.copies = count.load(Ordering::Relaxed).saturating_add(seeds);
        }
    }

    #[cfg(test)]
    #[inline]
    pub fn get(&self, piece: usize) -> u32 {
        self.raw_count(piece)
            .saturating_add(self.seeds.load(Ordering::Relaxed))
    }
}

struct OrderedFile {
    pieces: Range<usize>,
    priority: FilePriority,
}

/// Stateless-per-pick piece selector reading queued pieces, effective piece
/// priorities, and peer availability.
pub(crate) struct PiecePicker {
    order: PieceOrder,
    lengths: Lengths,
    // Wanted non-padding files sorted by `(Reverse(priority), relative_filename)`.
    ordered_files: Vec<OrderedFile>,
    // Random per-run salt to break rarity ties differently across runs/peers.
    salt: u64,
}

#[inline]
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

impl PiecePicker {
    pub fn new(
        order: PieceOrder,
        lengths: Lengths,
        file_infos: &FileInfos,
        file_priorities: &[FilePriority],
    ) -> Self {
        let mut picker = Self {
            order,
            lengths,
            ordered_files: Vec::new(),
            salt: rand::rng().random(),
        };
        picker.update_files(file_infos, file_priorities);
        picker
    }

    #[cfg(test)]
    fn with_salt(
        order: PieceOrder,
        lengths: Lengths,
        file_infos: &FileInfos,
        file_priorities: &[FilePriority],
        salt: u64,
    ) -> Self {
        let mut picker = Self {
            order,
            lengths,
            ordered_files: Vec::new(),
            salt,
        };
        picker.update_files(file_infos, file_priorities);
        picker
    }

    pub fn set_order(&mut self, order: PieceOrder) {
        self.order = order;
    }

    pub fn update_files(&mut self, file_infos: &FileInfos, file_priorities: &[FilePriority]) {
        let mut files: Vec<(&FileInfo, FilePriority)> = file_infos
            .iter()
            .zip(file_priorities.iter().copied())
            .filter(|(fi, prio)| {
                !fi.attrs.padding && prio.is_wanted() && !fi.piece_range.is_empty()
            })
            .collect();
        files.sort_by(|(fi_a, p_a), (fi_b, p_b)| {
            (Reverse(*p_a), &fi_a.relative_filename).cmp(&(Reverse(*p_b), &fi_b.relative_filename))
        });
        self.ordered_files = files
            .into_iter()
            .map(|(fi, priority)| OrderedFile {
                pieces: fi.piece_range_usize(),
                priority,
            })
            .collect();
    }

    /// Picks the next queued piece for a peer holding `peer_bitfield`.
    ///
    /// Returns `None` if no queued piece is available on this peer.
    /// Does not allocate and does not mutate any state.
    pub fn pick(
        &self,
        queue: &BS,
        piece_priorities: &[FilePriority],
        have_bytes: u64,
        availability: &PieceAvailability,
        peer_bitfield: &BS,
    ) -> Option<usize> {
        if peer_bitfield.is_empty() {
            return None;
        }
        let total = (self.lengths.total_pieces() as usize)
            .min(queue.len())
            .min(peer_bitfield.len())
            .min(piece_priorities.len());
        if total == 0 {
            return None;
        }

        match self.order {
            PieceOrder::InOrder => {
                self.pick_in_order(queue, piece_priorities, peer_bitfield, total)
            }
            PieceOrder::RarestFirst => self.pick_rarest_first(
                queue,
                piece_priorities,
                have_bytes,
                availability,
                peer_bitfield,
                total,
            ),
        }
    }

    fn pick_in_order(
        &self,
        queue: &BS,
        piece_priorities: &[FilePriority],
        peer_bitfield: &BS,
        total: usize,
    ) -> Option<usize> {
        // `ordered_files` is sorted by `(Reverse(priority), filename)`. Every piece
        // of priority `P` belongs to at least one file of priority `P`, so any match
        // whose effective piece priority equals the file's priority cannot be beaten
        // by any later file and returns immediately.
        for file in &self.ordered_files {
            let start = file.pieces.start.min(total);
            let end = file.pieces.end.min(total);
            if start >= end {
                continue;
            }
            let check = |p: usize| -> bool {
                piece_priorities[p] == file.priority && queue[p] && peer_bitfield[p]
            };

            // First, then last, then the rest from start to end (matches FileInfo::iter_piece_priorities).
            if check(start) {
                return Some(start);
            }
            let last = end - 1;
            if last > start && check(last) {
                return Some(last);
            }
            if last > start + 1 {
                let mid_start = start + 1;
                for rel in queue[mid_start..last].iter_ones() {
                    let p = mid_start + rel;
                    if piece_priorities[p] == file.priority && peer_bitfield[p] {
                        return Some(p);
                    }
                }
            }
        }
        None
    }

    fn pick_rarest_first(
        &self,
        queue: &BS,
        piece_priorities: &[FilePriority],
        have_bytes: u64,
        availability: &PieceAvailability,
        peer_bitfield: &BS,
        total: usize,
    ) -> Option<usize> {
        use bitvec::domain::Domain;

        let random =
            have_bytes < INITIAL_RANDOM_PIECES * u64::from(self.lengths.default_piece_length());

        let mut best_piece: Option<usize> = None;
        let mut best_prio = FilePriority::Skip;
        let mut best_rarity = u32::MAX;
        let mut best_tie = u64::MAX;

        let mut consider = |p: usize| {
            let prio = piece_priorities[p];
            if prio < best_prio || !prio.is_wanted() {
                return;
            }
            // Seed count is identical for every piece, so raw non-seed counts
            // preserve exact rarity ordering without an extra atomic load per piece.
            let rarity = if random { 0 } else { availability.raw_count(p) };
            if prio == best_prio && rarity > best_rarity {
                return;
            }
            let tie = mix(self.salt ^ (p as u64));
            if prio > best_prio || rarity < best_rarity || tie < best_tie {
                best_piece = Some(p);
                best_prio = prio;
                best_rarity = rarity;
                best_tie = tie;
            }
        };

        if let (
            Domain::Region {
                head: None,
                body: q_bytes,
                tail: None,
            },
            Domain::Region {
                head: None,
                body: p_bytes,
                tail: None,
            },
        ) = (queue.domain(), peer_bitfield.domain())
        {
            let full_bytes = total / 8;
            let tail_bits = total % 8;

            for byte_idx in 0..full_bytes {
                let mut mask = q_bytes[byte_idx] & p_bytes[byte_idx];
                if mask == 0 {
                    continue;
                }
                let base = byte_idx * 8;
                while mask != 0 {
                    let bit = mask.leading_zeros() as usize;
                    mask &= !(0x80u8 >> bit);
                    consider(base + bit);
                }
            }

            if tail_bits > 0 {
                let valid_mask = !((1u8 << (8 - tail_bits)) - 1);
                let mut mask = q_bytes[full_bytes] & p_bytes[full_bytes] & valid_mask;
                let base = full_bytes * 8;
                while mask != 0 {
                    let bit = mask.leading_zeros() as usize;
                    mask &= !(0x80u8 >> bit);
                    consider(base + bit);
                }
            }
        } else {
            for p in queue[..total].iter_ones() {
                if peer_bitfield[p] {
                    consider(p);
                }
            }
        }

        best_piece
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use librqbit_core::{lengths::Lengths, torrent_metainfo::FileDetailsAttrs};

    use super::*;
    use crate::type_aliases::BF;

    const PIECE: u32 = 16_384;

    fn make_lengths(pieces: u32) -> Lengths {
        Lengths::new(u64::from(pieces) * u64::from(PIECE), PIECE).unwrap()
    }

    fn make_file(name: &str, start: u32, end: u32) -> FileInfo {
        FileInfo {
            relative_filename: name.into(),
            offset_in_torrent: u64::from(start) * u64::from(PIECE),
            piece_range: start..end,
            len: u64::from(end - start) * u64::from(PIECE),
            attrs: FileDetailsAttrs::default(),
        }
    }

    fn bf_from_indices(total: u32, set: &[usize]) -> BF {
        let len = make_lengths(total).piece_bitfield_bytes();
        let mut bf = BF::from_boxed_slice(vec![0u8; len].into_boxed_slice());
        for &p in set {
            bf.set(p, true);
        }
        bf
    }

    #[test]
    fn picker_table_priority_rarity_order_peer_bits_and_shared_borders() {
        struct Case {
            name: &'static str,
            order: PieceOrder,
            files: Vec<FileInfo>,
            file_priorities: Vec<FilePriority>,
            queued: Vec<usize>,
            peer_has: Vec<usize>,
            /// Availability counts per piece index.
            copies: Vec<u32>,
            expected: Option<usize>,
        }

        let total = 8u32;
        let lengths = make_lengths(total);
        let settled_have = INITIAL_RANDOM_PIECES * u64::from(PIECE);

        let cases = vec![
            Case {
                name: "rarest_first picks rarest piece the peer has",
                order: PieceOrder::RarestFirst,
                files: vec![make_file("a", 0, 8)],
                file_priorities: vec![FilePriority::Normal],
                queued: vec![0, 1, 2, 3, 4, 5, 6, 7],
                peer_has: vec![0, 1, 2, 3, 4, 5],
                copies: vec![5, 4, 3, 2, 6, 1, 0, 0],
                expected: Some(5),
            },
            Case {
                name: "higher priority beats rarer lower-priority piece",
                order: PieceOrder::RarestFirst,
                files: vec![make_file("low", 0, 4), make_file("high", 4, 8)],
                file_priorities: vec![FilePriority::Low, FilePriority::High],
                queued: vec![0, 1, 4, 5],
                peer_has: vec![0, 1, 4, 5],
                copies: vec![1, 1, 1, 1, 50, 40, 50, 50],
                expected: Some(5),
            },
            Case {
                name: "peer with only Low pieces still gets Low pieces",
                order: PieceOrder::RarestFirst,
                files: vec![make_file("low", 0, 4), make_file("high", 4, 8)],
                file_priorities: vec![FilePriority::Low, FilePriority::High],
                queued: vec![0, 1, 4, 5],
                peer_has: vec![0, 1],
                copies: vec![3, 1, 1, 1, 50, 50, 50, 50],
                expected: Some(1),
            },
            Case {
                name: "shared boundary piece takes highest priority of touching files",
                order: PieceOrder::RarestFirst,
                // File "a" (Low) covers 0..4, file "b" (High) covers 3..6 -> piece 3 is High.
                files: vec![make_file("a", 0, 4), make_file("b", 3, 6)],
                file_priorities: vec![FilePriority::Low, FilePriority::High],
                queued: vec![0, 1, 2, 3],
                peer_has: vec![0, 1, 2, 3],
                copies: vec![1, 1, 1, 99, 99, 99, 99, 99],
                expected: Some(3),
            },
            Case {
                name: "in_order picks first, then last, then middle, sorted by filename",
                order: PieceOrder::InOrder,
                files: vec![make_file("z.bin", 0, 4), make_file("a.bin", 4, 8)],
                file_priorities: vec![FilePriority::Normal, FilePriority::Normal],
                queued: vec![0, 1, 2, 3, 4, 5, 6, 7],
                peer_has: vec![0, 1, 2, 3, 4, 5, 6, 7],
                copies: vec![1; 8],
                expected: Some(4),
            },
            Case {
                name: "in_order picks last piece of first file right after first piece",
                order: PieceOrder::InOrder,
                files: vec![make_file("z.bin", 0, 4), make_file("a.bin", 4, 8)],
                file_priorities: vec![FilePriority::Normal, FilePriority::Normal],
                queued: vec![0, 1, 2, 3, 5, 6, 7],
                peer_has: vec![0, 1, 2, 3, 5, 6, 7],
                copies: vec![1; 8],
                expected: Some(7),
            },
            Case {
                name: "in_order respects file priority ahead of filename order",
                order: PieceOrder::InOrder,
                files: vec![make_file("a.bin", 0, 4), make_file("z.bin", 4, 8)],
                file_priorities: vec![FilePriority::Low, FilePriority::High],
                queued: vec![0, 1, 2, 3, 4, 5, 6, 7],
                peer_has: vec![0, 1, 2, 3, 4, 5, 6, 7],
                copies: vec![1; 8],
                expected: Some(4),
            },
            Case {
                name: "in_order falls back to lower priority when peer lacks higher-priority pieces",
                order: PieceOrder::InOrder,
                files: vec![make_file("a.bin", 0, 4), make_file("z.bin", 4, 8)],
                file_priorities: vec![FilePriority::Low, FilePriority::High],
                queued: vec![0, 1, 2, 3, 4, 5, 6, 7],
                peer_has: vec![1, 2],
                copies: vec![1; 8],
                expected: Some(1),
            },
            Case {
                name: "skipped file pieces are never picked even when peer has them",
                order: PieceOrder::RarestFirst,
                files: vec![make_file("a", 0, 4), make_file("b", 4, 8)],
                file_priorities: vec![FilePriority::Skip, FilePriority::Normal],
                queued: vec![4, 5],
                peer_has: vec![0, 1, 2, 3],
                copies: vec![1; 8],
                expected: None,
            },
        ];

        for case in cases {
            let pset = FilePrioritySet::from_options(&case.files, None, Some(case.file_priorities))
                .unwrap();
            let piece_prios = pset.derive_piece_priorities(&lengths, &case.files);
            let picker =
                PiecePicker::with_salt(case.order, lengths, &case.files, pset.as_slice(), 42);
            let queue = bf_from_indices(total, &case.queued);
            let peer_bf = bf_from_indices(total, &case.peer_has);
            let avail = PieceAvailability::new(total);
            for (p, &count) in case.copies.iter().enumerate() {
                for _ in 0..count {
                    avail.add_piece(p);
                }
            }
            let got = picker.pick(&queue, &piece_prios, settled_have, &avail, &peer_bf);
            assert_eq!(got, case.expected, "case failed: {}", case.name);
        }
    }

    #[test]
    fn rarest_first_breaks_ties_differently_per_run_and_picks_first_pieces_randomly() {
        let total = 64u32;
        let lengths = make_lengths(total);
        let files = vec![make_file("a", 0, total)];
        let pset = FilePrioritySet::from_options(&files, None, None).unwrap();
        let piece_prios = pset.derive_piece_priorities(&lengths, &files);
        let all: Vec<usize> = (0..total as usize).collect();
        let queue = bf_from_indices(total, &all);
        let peer_bf = bf_from_indices(total, &all);

        // Equal availability -> different runs pick different pieces.
        let avail_tied = PieceAvailability::new(total);
        let settled_have = INITIAL_RANDOM_PIECES * u64::from(PIECE);
        let tied_picks: HashSet<usize> =
            (0..32)
                .filter_map(|_| {
                    PiecePicker::new(PieceOrder::RarestFirst, lengths, &files, pset.as_slice())
                        .pick(&queue, &piece_prios, settled_have, &avail_tied, &peer_bf)
                })
                .collect();
        assert!(
            tied_picks.len() > 1,
            "expected random tie breaking across runs, got {tied_picks:?}"
        );

        // Strong rarity skew (piece 0 has 1 copy, others have 50) -> during initial random phase
        // (have_bytes == 0), different runs do NOT all pick piece 0.
        let avail_skewed = PieceAvailability::new(total);
        avail_skewed.add_piece(0);
        for p in 1..total as usize {
            for _ in 0..50 {
                avail_skewed.add_piece(p);
            }
        }
        let initial_picks: HashSet<usize> =
            (0..32)
                .filter_map(|_| {
                    PiecePicker::new(PieceOrder::RarestFirst, lengths, &files, pset.as_slice())
                        .pick(&queue, &piece_prios, 0, &avail_skewed, &peer_bf)
                })
                .collect();
        assert!(
            initial_picks.len() > 1,
            "expected initial random phase to ignore rarity, got {initial_picks:?}"
        );
    }

    #[test]
    fn update_only_files_preserves_existing_priorities() {
        let files = vec![
            make_file("a", 0, 2),
            make_file("b", 2, 4),
            make_file("c", 4, 6),
        ];
        let mut pset = FilePrioritySet::from_options(
            &files,
            None,
            Some(vec![
                FilePriority::High,
                FilePriority::Low,
                FilePriority::Skip,
            ]),
        )
        .unwrap();

        // Select files 0 (High -> stays High) and 2 (Skip -> becomes Normal); drop 1 (Low -> Skip).
        pset.update_only_files(&files, &HashSet::from([0, 2]))
            .unwrap();
        assert_eq!(
            pset.as_slice(),
            &[FilePriority::High, FilePriority::Skip, FilePriority::Normal]
        );
        assert_eq!(pset.only_files(&files), Some(vec![0, 2]));
    }
}

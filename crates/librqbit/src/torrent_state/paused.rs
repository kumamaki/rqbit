use std::sync::Arc;

use crate::{
    chunk_tracker::{ChunkTracker, HaveNeededSelected},
    piece_picking::FilePrioritySet,
    type_aliases::FileStorage,
};

use super::{ManagedTorrentShared, TorrentMetadata, streaming::TorrentStreams};

pub struct TorrentStatePaused {
    pub(crate) shared: Arc<ManagedTorrentShared>,
    pub(crate) metadata: Arc<TorrentMetadata>,
    pub(crate) files: FileStorage,
    pub(crate) chunk_tracker: ChunkTracker,
    pub(crate) streams: Arc<TorrentStreams>,
}

impl TorrentStatePaused {
    pub(crate) fn set_file_priorities(
        &mut self,
        priorities: &FilePrioritySet,
    ) -> anyhow::Result<()> {
        let piece_priorities =
            priorities.derive_piece_priorities(self.metadata.lengths(), &self.metadata.file_infos);
        self.chunk_tracker
            .set_piece_priorities(piece_priorities, |_| false)?;
        Ok(())
    }

    pub(crate) fn hns(&self) -> &HaveNeededSelected {
        self.chunk_tracker.get_hns()
    }
}

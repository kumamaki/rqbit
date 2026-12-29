use crate::{api::TorrentIdOrHash, bitv::BitV, type_aliases::BF};

/// Outcome of loading a saved piece bitfield from a [`BitVFactory`].
pub enum LoadedBitV {
    /// No saved bitfield exists; run a full initial checksum pass.
    Missing,
    /// A saved bitfield exists, but its pieces must be spot-checked against
    /// disk before trusting it.
    SampleCheck(Box<dyn BitV>),
    /// The caller has proven that the on-disk payload matches this bitfield;
    /// skip sample hashing after verifying the bitfield length.
    Proven(Box<dyn BitV>),
}

#[async_trait::async_trait]
pub trait BitVFactory: Send + Sync {
    async fn load(&self, id: TorrentIdOrHash) -> anyhow::Result<LoadedBitV>;
    async fn clear(&self, id: TorrentIdOrHash) -> anyhow::Result<()>;
    async fn store_initial_check(
        &self,
        id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>>;
}

pub struct NonPersistentBitVFactory {}

#[async_trait::async_trait]
impl BitVFactory for NonPersistentBitVFactory {
    async fn load(&self, _: TorrentIdOrHash) -> anyhow::Result<LoadedBitV> {
        Ok(LoadedBitV::Missing)
    }

    async fn clear(&self, _id: TorrentIdOrHash) -> anyhow::Result<()> {
        Ok(())
    }

    async fn store_initial_check(
        &self,
        _id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>> {
        Ok(Box::new(b))
    }
}

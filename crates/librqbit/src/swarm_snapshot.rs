use std::net::SocketAddr;

use crate::stream_connect::ConnectionKind;

/// How a peer address was first discovered for a torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PeerSource {
    Tracker,
    Dht,
    PeerExchange,
    Incoming,
    Caller,
    LocalDiscovery,
}

/// Which rate limiter held transfers back during the recent observation window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RateLimitSource {
    Torrent,
    Session,
    Both,
}

pub(crate) fn combine_rate_limit_sources(torrent: bool, session: bool) -> Option<RateLimitSource> {
    match (torrent, session) {
        (false, false) => None,
        (true, false) => Some(RateLimitSource::Torrent),
        (false, true) => Some(RateLimitSource::Session),
        (true, true) => Some(RateLimitSource::Both),
    }
}

/// Per-piece state inside a [`SwarmSnapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceSnapshot {
    pub have: bool,
    pub wanted: bool,
    pub in_flight: bool,
    pub copies: u32,
}

/// Per-live-peer state inside a [`SwarmSnapshot`].
///
/// Note: librqbit unchokes peers on connect and never sends `Choke`, so there is
/// no `am_choking` field here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerSnapshot {
    pub addr: SocketAddr,
    pub client_name: Option<String>,
    pub connection_kind: ConnectionKind,
    pub pieces_have: u32,
    pub is_seeder: bool,
    pub download_bps: u64,
    pub upload_bps: u64,
    pub downloaded_bytes: u64,
    pub uploaded_bytes: u64,
    pub source: PeerSource,
    pub peer_choking: bool,
    pub am_interested: bool,
    pub peer_interested: bool,
}

/// Owned, lock-free snapshot of a live torrent's swarm state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwarmSnapshot {
    pub pieces: Vec<PieceSnapshot>,
    pub peers: Vec<PeerSnapshot>,
    pub wasted_bytes: u64,
    pub download_limited: Option<RateLimitSource>,
    pub upload_limited: Option<RateLimitSource>,
    pub dht_nodes: Option<u32>,
}

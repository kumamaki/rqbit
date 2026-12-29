use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    io::Read,
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::{
    ApiError, CreateTorrentOptions, FileInfos, ManagedTorrent, ManagedTorrentShared,
    api::TorrentIdOrHash,
    api_error::WithStatus,
    bitv_factory::{BitVFactory, NonPersistentBitVFactory},
    create_torrent,
    create_torrent_file::CreateTorrentResult,
    dht_utils::{ReadMetainfoResult, read_metainfo_from_peer_receiver},
    ip_ranges::IpRanges,
    limits::{Limits, LimitsConfig},
    listen::{Accept, ListenerOptions},
    merge_streams::merge_streams,
    peer_connection::PeerConnectionOptions,
    piece_picking::{FilePriority, FilePrioritySet, PieceOrder},
    read_buf::ReadBuf,
    session_persistence::{SessionPersistenceStore, json::JsonSessionPersistenceStore},
    session_stats::SessionStats,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactoryExt, TorrentStorage, filesystem::FilesystemStorageFactory,
    },
    stream_connect::{
        ConnectionKind, ConnectionOptions, SocksProxyConfig, StreamConnector, StreamConnectorArgs,
    },
    swarm_snapshot::PeerSource,
    torrent_state::{
        ManagedTorrentHandle, ManagedTorrentLocked, ManagedTorrentOptions, ManagedTorrentState,
        TorrentMetadata, TorrentStateLive, initializing::TorrentStateInitializing,
    },
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite, PeerStream},
};
use anyhow::{Context, bail};
use arc_swap::ArcSwapOption;
use bencode::bencode_serialize_to_writer;
use buffers::ByteBufOwned;
use bytes::Bytes;
use clone_to_owned::CloneToOwned;
use dht::{Dht, DhtBuilder, DhtConfig, DhtPersistenceConfig, Id20, PersistentDht, dht_listen_addr};
use futures::{
    FutureExt, Stream, StreamExt, TryFutureExt,
    future::BoxFuture,
    stream::{BoxStream, FuturesUnordered},
};
use http::StatusCode;
use itertools::Itertools;
use librqbit_core::{
    crate_version,
    directories::get_configuration_directory,
    magnet::Magnet,
    peer_id::generate_azereus_style,
    spawn_utils::spawn_with_cancel,
    torrent_metainfo::{TorrentMetaV1Owned, ValidatedTorrentMetaV1Info},
};
use librqbit_lsd::{LocalServiceDiscovery, LocalServiceDiscoveryOptions};
use librqbit_utp::BindDevice;
use parking_lot::{Mutex, RwLock};
use peer_binary_protocol::Handshake;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};
use tracker_comms::{
    STOPPED_ANNOUNCE_TIMEOUT, StoppedAnnounces, TorrentTrackers, TrackerCommsParams,
    UdpTrackerClient,
};

pub const SUPPORTED_SCHEMES: [&str; 3] = ["http:", "https:", "magnet:"];

pub type TorrentId = usize;

struct ParsedTorrentFile {
    meta: TorrentMetaV1Owned,
    torrent_bytes: Bytes,
}

fn torrent_from_bytes(bytes: Bytes) -> anyhow::Result<ParsedTorrentFile> {
    trace!(bytes = bytes.len(), "parsing torrent metainfo");
    let parsed = librqbit_core::torrent_metainfo::torrent_from_bytes(&bytes)?;
    Ok(ParsedTorrentFile {
        meta: parsed.clone_to_owned(Some(&bytes)),
        torrent_bytes: bytes,
    })
}

#[derive(Default)]
pub struct SessionDatabase {
    torrents: HashMap<TorrentId, ManagedTorrentHandle>,
}

impl SessionDatabase {
    fn add_torrent(&mut self, torrent: ManagedTorrentHandle, id: TorrentId) {
        self.torrents.insert(id, torrent);
    }
}

pub struct Session {
    // Core state and services
    pub(crate) db: RwLock<SessionDatabase>,
    next_id: AtomicUsize,
    pub(crate) bitv_factory: Arc<dyn BitVFactory>,
    spawner: BlockingSpawner,

    // Network
    peer_id: Id20,
    announce_port: Option<u16>,
    listen_addr: Option<SocketAddr>,
    pub(crate) dht: Option<Dht>,
    pub(crate) connector: Arc<StreamConnector>,
    http_client: Arc<dyn librqbit_core::http::HttpClient>,
    udp_tracker_client: UdpTrackerClient,
    disable_trackers: bool,

    // Lifecycle management
    cancellation_token: CancellationToken,
    _cancellation_token_drop_guard: DropGuard,
    listener_cancel: CancellationToken,
    listener_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    suppressed_stopped: AtomicBool,
    active_stopped: Mutex<Vec<StoppedAnnounces>>,
    #[cfg(test)]
    resolving_announcers: Mutex<HashMap<Id20, Weak<TorrentTrackers>>>,

    // Runtime settings
    output_folder: PathBuf,
    peer_opts: PeerConnectionOptions,
    default_storage_factory: Option<BoxStorageFactory>,
    persistence: Option<Arc<dyn SessionPersistenceStore>>,
    trackers: HashSet<url::Url>,

    lsd: Option<LocalServiceDiscovery>,

    // Limits and throttling
    pub(crate) concurrent_initialize_semaphore: Arc<tokio::sync::Semaphore>,
    pub ratelimits: Arc<Limits>,

    pub blocklist: IpRanges,
    pub allowlist: Option<IpRanges>,

    // Monitoring / tracing / logging
    pub(crate) stats: Arc<SessionStats>,
    root_span: Option<tracing::Span>,

    // Feature flags
    #[cfg(feature = "disable-upload")]
    _disable_upload: bool,
    pub ipv4_only: bool,
    pub peer_limit: Option<usize>,
    client_name_and_version: String,
}

/// A 40 character hex string is a v1 info hash. Checking the length alone
/// also matches URLs that happen to be 40 characters long, such as
/// https://nyaa.si/download/1234567.torrent.
fn is_bare_info_hash(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

async fn torrent_from_url(
    http_client: &dyn librqbit_core::http::HttpClient,
    url: &str,
) -> anyhow::Result<ParsedTorrentFile> {
    let parsed = url::Url::parse(url).context("invalid torrent URL")?;
    let response = http_client
        .get(parsed.as_str())
        .await
        .context("error downloading torrent metadata")?;
    if !response.is_success() {
        bail!("GET {} returned HTTP {}", url, response.status)
    }
    torrent_from_bytes(response.body).context("error decoding torrent")
}

fn compute_only_files_regex<ByteBuf: AsRef<[u8]>>(
    torrent: &ValidatedTorrentMetaV1Info<ByteBuf>,
    filename_re: &str,
) -> anyhow::Result<Vec<usize>> {
    let filename_re = regex::Regex::new(filename_re).context("filename regex is incorrect")?;
    let mut only_files = Vec::new();
    for (idx, fd) in torrent.iter_file_details().enumerate() {
        let full_path = fd.filename.to_pathbuf();
        if filename_re.is_match(full_path.to_str().unwrap()) {
            only_files.push(idx);
        }
    }
    if only_files.is_empty() {
        bail!("none of the filenames match the given regex")
    }
    Ok(only_files)
}

fn compute_only_files(
    info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
    only_files: Option<Vec<usize>>,
    only_files_regex: Option<String>,
    list_only: bool,
) -> anyhow::Result<Option<Vec<usize>>> {
    match (only_files, only_files_regex) {
        (Some(_), Some(_)) => {
            bail!("only_files and only_files_regex are mutually exclusive");
        }
        (Some(only_files), None) => {
            let total_files = info.iter_file_lengths().count();
            for id in only_files.iter().copied() {
                if id >= total_files {
                    bail!("file id {} is out of range", id);
                }
            }
            Ok(Some(only_files))
        }
        (None, Some(filename_re)) => {
            let only_files = compute_only_files_regex(info, &filename_re)?;
            for (idx, fd) in info.iter_file_details().enumerate() {
                if !only_files.contains(&idx) {
                    continue;
                }
                if !list_only {
                    info!(filename=?fd.filename, "will download");
                }
            }
            Ok(Some(only_files))
        }
        (None, None) => Ok(None),
    }
}

fn merge_two_optional_streams<T>(
    s1: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
    s2: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
) -> Option<BoxStream<'static, T>> {
    match (s1, s2) {
        (Some(s1), None) => Some(Box::pin(s1)),
        (None, Some(s2)) => Some(Box::pin(s2)),
        (Some(s1), Some(s2)) => Some(Box::pin(merge_streams(s1, s2))),
        (None, None) => None,
    }
}

/// Options for adding new torrents to the session.
//
// Serialize/deserialize is for Tauri.
#[derive(Default, Serialize, Deserialize)]
pub struct AddTorrentOptions {
    /// Start in paused state.
    #[serde(default)]
    pub paused: bool,
    /// A regex to only download files matching it.
    pub only_files_regex: Option<String>,
    /// An explicit list of file IDs to download.
    /// To see the file indices, run with "list_only".
    pub only_files: Option<Vec<usize>>,
    /// Per-file download priorities in metadata file order.
    /// Mutually exclusive with `only_files` and `only_files_regex`.
    #[serde(default)]
    pub file_priorities: Option<Vec<FilePriority>>,
    /// Piece selection order (`RarestFirst` by default).
    #[serde(default)]
    pub piece_order: PieceOrder,
    /// Allow writing on top of existing files, including when resuming a torrent.
    /// You probably want to set it, however for safety it's not default.
    ///
    /// Even when all the torrent pieces have been written, `overwrite` needs to
    /// be enabled in order to resume/seed the torrent.
    #[serde(default)]
    pub overwrite: bool,
    /// Only list the files in the torrent without starting it.
    #[serde(default)]
    pub list_only: bool,
    /// The output folder for the torrent. If not set, the session's default one will be used.
    pub output_folder: Option<String>,
    /// Sub-folder within session's default output folder. Will error if "output_folder" if also set.
    /// By default, multi-torrent files are downloaded to a sub-folder.
    pub sub_folder: Option<String>,
    /// Peer connection options, timeouts etc. If not set, session's defaults will be used.
    pub peer_opts: Option<PeerConnectionOptions>,

    /// Force a refresh interval for polling trackers.
    pub force_tracker_interval: Option<Duration>,

    #[serde(default)]
    pub disable_trackers: bool,

    #[serde(default)]
    pub ratelimits: LimitsConfig,

    /// When true, uploads on this torrent bypass the session-level rate limiter.
    #[serde(default)]
    pub bypass_session_upload_limit: bool,

    /// When true, downloads on this torrent bypass the session-level rate limiter.
    #[serde(default)]
    pub bypass_session_download_limit: bool,

    /// Initial peers to start of with.
    pub initial_peers: Option<Vec<SocketAddr>>,

    /// Max concurrent connected peers.
    pub peer_limit: Option<usize>,

    /// This is used to restore the session from serialized state.
    pub preferred_id: Option<usize>,

    #[serde(skip)]
    pub storage_factory: Option<BoxStorageFactory>,

    // Custom trackers
    pub trackers: Option<Vec<String>>,
}

pub struct ListOnlyResponse {
    pub info_hash: Id20,
    pub info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
    pub only_files: Option<Vec<usize>>,
    pub output_folder: PathBuf,
    pub seen_peers: Vec<SocketAddr>,
    pub torrent_bytes: Bytes,
}

#[allow(clippy::large_enum_variant)]
pub enum AddTorrentResponse {
    AlreadyManaged(TorrentId, ManagedTorrentHandle),
    ListOnly(ListOnlyResponse),
    Added(TorrentId, ManagedTorrentHandle),
}

impl AddTorrentResponse {
    pub fn into_handle(self) -> Option<ManagedTorrentHandle> {
        match self {
            Self::AlreadyManaged(_, handle) => Some(handle),
            Self::ListOnly(_) => None,
            Self::Added(_, handle) => Some(handle),
        }
    }
}

pub fn read_local_file_including_stdin(filename: &str) -> anyhow::Result<Vec<u8>> {
    let mut buf = Vec::new();
    if filename == "-" {
        std::io::stdin()
            .read_to_end(&mut buf)
            .context("error reading stdin")?;
    } else {
        std::fs::File::open(filename)
            .context("error opening")?
            .read_to_end(&mut buf)
            .context("error reading")?;
    }
    Ok(buf)
}

pub enum AddTorrent<'a> {
    Url(Cow<'a, str>),
    TorrentFileBytes(Bytes),
}

impl<'a> AddTorrent<'a> {
    // Don't call this from HTTP API.
    #[inline(never)]
    pub fn from_cli_argument(path: &'a str) -> anyhow::Result<Self> {
        if SUPPORTED_SCHEMES.iter().any(|s| path.starts_with(s)) {
            return Ok(Self::Url(Cow::Borrowed(path)));
        }
        if path.len() == 40 && !Path::new(path).exists() && Magnet::parse(path).is_ok() {
            return Ok(Self::Url(Cow::Borrowed(path)));
        }
        Self::from_local_filename(path)
    }

    pub fn from_url(url: impl Into<Cow<'a, str>>) -> Self {
        Self::Url(url.into())
    }

    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Self::TorrentFileBytes(bytes.into())
    }

    // Don't call this from HTTP API.
    #[inline(never)]
    pub fn from_local_filename(filename: &str) -> anyhow::Result<Self> {
        let file = read_local_file_including_stdin(filename)
            .with_context(|| format!("error reading local file {filename:?}"))?;
        Ok(Self::TorrentFileBytes(file.into()))
    }

    pub fn into_bytes(self) -> Bytes {
        match self {
            Self::Url(s) => s.into_owned().into_bytes().into(),
            Self::TorrentFileBytes(b) => b,
        }
    }
}

pub enum SessionPersistenceConfig {
    /// The filename for persistence. By default uses an OS-specific folder.
    Json { folder: Option<PathBuf> },
    #[cfg(feature = "postgres")]
    Postgres { connection_string: String },
}

impl SessionPersistenceConfig {
    pub fn default_json_persistence_folder() -> anyhow::Result<PathBuf> {
        let dir = get_configuration_directory("session")?;
        Ok(dir.data_dir().to_owned())
    }
}

/// Configuration for the DHT subsystem.
/// Set to `None` in `SessionOptions::dht` to disable DHT entirely.
pub struct DhtSessionConfig {
    /// Bootstrap nodes (host:port or ip:port). Uses built-in defaults if None.
    pub bootstrap_addrs: Option<Vec<String>>,
    /// The DHT listen port. Priority: this explicit port -> persisted port
    /// (when persistence is enabled) -> random. The bind IP is derived from
    /// `SessionOptions::ipv4_only` (`0.0.0.0` if true, `[::]` otherwise).
    /// Use `SessionOptions::bind_device_name` to scope the bind to a specific
    /// network interface.
    pub port: Option<u16>,
    /// Persistence behavior. If None, persistence is disabled.
    pub persistence: Option<DhtPersistenceConfig>,
}

impl Default for DhtSessionConfig {
    fn default() -> Self {
        Self {
            bootstrap_addrs: None,
            port: None,
            persistence: Some(DhtPersistenceConfig::default()),
        }
    }
}

/// Custom network stack paired with an injected HTTP(S) client.
///
/// Pairing both fields guarantees a session cannot set a custom network
/// without also routing HTTP(S) traffic (web trackers, `.torrent` URLs,
/// blocklists, allowlists) through the caller's HTTP stack.
#[derive(Debug)]
pub struct CustomNetworkOptions {
    pub network: Arc<dyn librqbit_core::network::Network>,
    pub http_client: Arc<dyn librqbit_core::http::HttpClient>,
}

/// Typed validation errors returned before any socket or lookup runs when
/// [`SessionOptions::network`] is combined with incompatible options.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CustomNetworkConfigError {
    #[error("SessionOptions::listen is not supported with a custom network")]
    ListenerUnsupported,
    #[error("SessionOptions::disable_local_service_discovery must be true with a custom network")]
    LocalServiceDiscoveryUnsupported,
    #[error("SessionOptions::bind_device_name is not supported with a custom network")]
    BindDeviceUnsupported,
    #[error("ConnectionOptions::proxy_url is not supported with a custom network")]
    ConnectProxyUrlUnsupported,
    #[error("ConnectionOptions::enable_tcp must be true with a custom network")]
    TcpDisabled,
    #[error("DhtSessionConfig::port is not supported with a custom network")]
    DhtPortUnsupported,
    #[error("DhtSessionConfig::persistence is not supported with a custom network")]
    DhtPersistenceUnsupported,
    #[error("SessionPersistenceConfig::Postgres is not supported with a custom network")]
    PostgresPersistenceUnsupported,
    #[error("SessionOptions::http_client must not be set alongside CustomNetworkOptions")]
    DuplicateHttpClient,
    #[error("SessionOptions::outbound_ip_filter is not supported with a custom network")]
    OutboundIpFilterUnsupported,
}

/// Typed validation errors returned before any socket or lookup runs when
/// [`SessionOptions::outbound_ip_filter`] is combined with incompatible options.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OutboundIpFilterConfigError {
    #[error("SessionOptions::http_client is required when outbound_ip_filter is set")]
    MissingHttpClient,
    #[error(
        "SessionOptions::disable_local_service_discovery must be true when outbound_ip_filter is set"
    )]
    LocalServiceDiscoveryUnsupported,
    #[error("SessionOptions::bind_device_name is not supported when outbound_ip_filter is set")]
    BindDeviceUnsupported,
    #[error("ConnectionOptions::proxy_url is not supported when outbound_ip_filter is set")]
    ConnectProxyUrlUnsupported,
    #[error("ConnectionOptions::enable_tcp must be true when outbound_ip_filter is set")]
    TcpDisabled,
    #[error("DhtSessionConfig::port is not supported when outbound_ip_filter is set")]
    DhtPortUnsupported,
    #[error("DhtSessionConfig::persistence is not supported when outbound_ip_filter is set")]
    DhtPersistenceUnsupported,
    #[error("SessionPersistenceConfig::Postgres is not supported when outbound_ip_filter is set")]
    PostgresPersistenceUnsupported,
}

fn validate_custom_network_options(opts: &SessionOptions) -> Result<(), CustomNetworkConfigError> {
    // Exhaustively destructure SessionOptions so adding a new field fails to
    // compile until its interaction with a custom network is decided.
    let SessionOptions {
        dht,
        bind_device_name,
        disable_trackers: _,
        fastresume: _,
        persistence,
        bitv_factory: _,
        peer_id: _,
        listen,
        connect,
        default_storage_factory: _,
        cancellation_token: _,
        concurrent_init_limit: _,
        runtime_worker_threads: _,
        root_span: _,
        ratelimits: _,
        shared_ratelimits: _,
        blocklist_url: _,
        allowlist_url: _,
        trackers: _,
        peer_limit: _,
        #[cfg(feature = "disable-upload")]
            disable_upload: _,
        disable_local_service_discovery,
        ipv4_only: _,
        client_name_and_version: _,
        network: _,
        http_client,
        outbound_ip_filter,
    } = opts;

    if listen.is_some() {
        return Err(CustomNetworkConfigError::ListenerUnsupported);
    }
    if !*disable_local_service_discovery {
        return Err(CustomNetworkConfigError::LocalServiceDiscoveryUnsupported);
    }
    if bind_device_name.is_some() {
        return Err(CustomNetworkConfigError::BindDeviceUnsupported);
    }
    if http_client.is_some() {
        return Err(CustomNetworkConfigError::DuplicateHttpClient);
    }
    if outbound_ip_filter.is_some() {
        return Err(CustomNetworkConfigError::OutboundIpFilterUnsupported);
    }
    if let Some(ConnectionOptions {
        proxy_url,
        enable_tcp,
        peer_opts: _,
    }) = connect
    {
        if proxy_url.is_some() {
            return Err(CustomNetworkConfigError::ConnectProxyUrlUnsupported);
        }
        if !*enable_tcp {
            return Err(CustomNetworkConfigError::TcpDisabled);
        }
    }
    if let Some(DhtSessionConfig {
        bootstrap_addrs: _,
        port,
        persistence: dht_persistence,
    }) = dht
    {
        if port.is_some() {
            return Err(CustomNetworkConfigError::DhtPortUnsupported);
        }
        if dht_persistence.is_some() {
            return Err(CustomNetworkConfigError::DhtPersistenceUnsupported);
        }
    }
    match persistence {
        None | Some(SessionPersistenceConfig::Json { .. }) => {}
        #[cfg(feature = "postgres")]
        Some(SessionPersistenceConfig::Postgres { .. }) => {
            return Err(CustomNetworkConfigError::PostgresPersistenceUnsupported);
        }
    }
    Ok(())
}

fn validate_outbound_ip_filter_options(
    opts: &SessionOptions,
) -> Result<(), OutboundIpFilterConfigError> {
    // Exhaustively destructure SessionOptions so adding a new field fails to
    // compile until its interaction with outbound_ip_filter is decided.
    let SessionOptions {
        dht,
        bind_device_name,
        disable_trackers: _,
        fastresume: _,
        persistence,
        bitv_factory: _,
        peer_id: _,
        // Inbound seeding listeners are intentionally allowed with outbound_ip_filter.
        listen: _,
        connect,
        default_storage_factory: _,
        cancellation_token: _,
        concurrent_init_limit: _,
        runtime_worker_threads: _,
        root_span: _,
        ratelimits: _,
        shared_ratelimits: _,
        blocklist_url: _,
        allowlist_url: _,
        trackers: _,
        peer_limit: _,
        #[cfg(feature = "disable-upload")]
            disable_upload: _,
        disable_local_service_discovery,
        ipv4_only: _,
        client_name_and_version: _,
        network: _,
        http_client,
        outbound_ip_filter: _,
    } = opts;

    if http_client.is_none() {
        return Err(OutboundIpFilterConfigError::MissingHttpClient);
    }
    if !*disable_local_service_discovery {
        return Err(OutboundIpFilterConfigError::LocalServiceDiscoveryUnsupported);
    }
    if bind_device_name.is_some() {
        return Err(OutboundIpFilterConfigError::BindDeviceUnsupported);
    }
    if let Some(ConnectionOptions {
        proxy_url,
        enable_tcp,
        peer_opts: _,
    }) = connect
    {
        if proxy_url.is_some() {
            return Err(OutboundIpFilterConfigError::ConnectProxyUrlUnsupported);
        }
        if !*enable_tcp {
            return Err(OutboundIpFilterConfigError::TcpDisabled);
        }
    }
    if let Some(DhtSessionConfig {
        bootstrap_addrs: _,
        port,
        persistence: dht_persistence,
    }) = dht
    {
        if port.is_some() {
            return Err(OutboundIpFilterConfigError::DhtPortUnsupported);
        }
        if dht_persistence.is_some() {
            return Err(OutboundIpFilterConfigError::DhtPersistenceUnsupported);
        }
    }
    match persistence {
        None | Some(SessionPersistenceConfig::Json { .. }) => {}
        #[cfg(feature = "postgres")]
        Some(SessionPersistenceConfig::Postgres { .. }) => {
            return Err(OutboundIpFilterConfigError::PostgresPersistenceUnsupported);
        }
    }
    Ok(())
}

pub struct SessionOptions {
    /// DHT configuration. Set to None to disable DHT entirely.
    /// Defaults to DHT enabled with persistence.
    pub dht: Option<DhtSessionConfig>,

    /// What network device to bind to for DHT, BT-UDP, BT-TCP, trackers and LSD.
    /// On OSX will use IP(V6)_BOUND_IF, on Linux will use SO_BINDTODEVICE.
    pub bind_device_name: Option<String>,

    /// Disable tracker communication
    pub disable_trackers: bool,

    /// Enable fastresume, to restore state quickly after restart.
    pub fastresume: bool,

    /// Turn on to dump session contents into a file periodically, so that on next start
    /// all remembered torrents will continue where they left off.
    pub persistence: Option<SessionPersistenceConfig>,

    /// Optional custom piece-bitfield store. When `Some`, replaces the default
    /// non-persistent or persistence-backed [`BitVFactory`].
    pub bitv_factory: Option<Arc<dyn BitVFactory>>,

    /// The peer ID to use. If not specified, a random one will be generated.
    pub peer_id: Option<Id20>,

    /// Options for listening on TCP and/or uTP for incoming connections.
    pub listen: Option<ListenerOptions>,
    /// Options for connecting to peers (for outgiong connections).
    pub connect: Option<ConnectionOptions>,

    pub default_storage_factory: Option<BoxStorageFactory>,

    pub cancellation_token: Option<CancellationToken>,

    /// how many concurrent torrent initializations can happen
    pub concurrent_init_limit: Option<usize>,

    /// How many blocking threads does the tokio runtime have.
    /// Will limit blocking work to that number to avoid starving the runtime.
    pub runtime_worker_threads: Option<usize>,

    /// the root span to use. If not set will be None.
    pub root_span: Option<tracing::Span>,

    pub ratelimits: LimitsConfig,

    /// Optional limiter shared across multiple [`Session`]s. When `Some`, the
    /// session uses this limiter in place of creating one from [`Self::ratelimits`].
    pub shared_ratelimits: Option<Arc<Limits>>,

    pub blocklist_url: Option<String>,
    pub allowlist_url: Option<String>,

    // The list of tracker URLs to always use for each torrent.
    pub trackers: HashSet<url::Url>,

    /// Default peer limit per torrent.
    pub peer_limit: Option<usize>,

    #[cfg(feature = "disable-upload")]
    pub disable_upload: bool,

    /// Disable LSD multicast
    pub disable_local_service_discovery: bool,

    /// Force IPv4 only.
    pub ipv4_only: bool,

    /// Override the client name and version used in User-Agent headers and
    /// peer extended handshakes. Defaults to "rqbit X.Y.Z".
    pub client_name_and_version: Option<String>,

    /// Custom network stack and injected HTTP(S) client (e.g. WireGuard tunnel).
    pub network: Option<CustomNetworkOptions>,

    /// Injected HTTP(S) client for non-custom-network sessions. Required when
    /// `outbound_ip_filter` is set or the `default-http-client` feature is off.
    pub http_client: Option<Arc<dyn librqbit_core::http::HttpClient>>,

    /// Outbound IP predicate enforced on direct OS TCP/UDP/DNS dials while
    /// keeping `SessionOptions::listen` seeding listeners enabled.
    pub outbound_ip_filter: Option<librqbit_core::network::OutboundIpFilter>,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            dht: Some(DhtSessionConfig::default()),
            bind_device_name: None,
            disable_trackers: false,
            fastresume: false,
            persistence: None,
            bitv_factory: None,
            peer_id: None,
            listen: None,
            connect: None,
            default_storage_factory: None,
            cancellation_token: None,
            concurrent_init_limit: None,
            runtime_worker_threads: None,
            root_span: None,
            ratelimits: LimitsConfig::default(),
            shared_ratelimits: None,
            blocklist_url: None,
            allowlist_url: None,
            trackers: HashSet::new(),
            peer_limit: None,
            #[cfg(feature = "disable-upload")]
            disable_upload: false,
            disable_local_service_discovery: false,
            ipv4_only: false,
            client_name_and_version: None,
            network: None,
            http_client: None,
            outbound_ip_filter: None,
        }
    }
}

fn torrent_file_from_info_bytes(info_bytes: &[u8], trackers: &[url::Url]) -> anyhow::Result<Bytes> {
    #[derive(Serialize)]
    struct Tmp<'a> {
        announce: &'a str,
        #[serde(rename = "announce-list")]
        announce_list: &'a [&'a [url::Url]],
        info: bencode::raw_value::RawValue<&'a [u8]>,
    }

    let mut w = Vec::new();
    let v = Tmp {
        info: bencode::raw_value::RawValue(info_bytes),
        announce: trackers.first().map(|s| s.as_str()).unwrap_or(""),
        announce_list: &[trackers],
    };
    bencode_serialize_to_writer(&v, &mut w)?;
    Ok(w.into())
}

pub(crate) struct CheckedIncomingConnection {
    pub kind: ConnectionKind,
    pub addr: SocketAddr,
    pub reader: BoxAsyncReadVectored,
    pub writer: BoxAsyncWrite,
    pub read_buf: ReadBuf,
    pub handshake: Handshake,
}

struct InternalAddResult {
    info_hash: Id20,
    metadata: Option<TorrentMetadata>,
    torrent_trackers: Vec<url::Url>,
    added_trackers: Vec<url::Url>,
    name: Option<String>,
}

impl Session {
    /// Create a new session with default options.
    /// The passed in folder will be used as a default unless overridden per torrent.
    /// It will run a DHT server/client, a TCP listener and .
    #[inline(never)]
    pub fn new(default_output_folder: PathBuf) -> BoxFuture<'static, anyhow::Result<Arc<Self>>> {
        Self::new_with_opts(default_output_folder, SessionOptions::default())
    }

    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation_token
    }

    pub fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }

    /// Create a new session with options.
    #[inline(never)]
    pub fn new_with_opts(
        default_output_folder: PathBuf,
        mut opts: SessionOptions,
    ) -> BoxFuture<'static, anyhow::Result<Arc<Self>>> {
        async move {
            if opts.network.is_some() {
                validate_custom_network_options(&opts)?;
            } else if opts.outbound_ip_filter.is_some() {
                validate_outbound_ip_filter_options(&opts)?;
            }
            let (custom_network, injected_http_client) = match opts.network.take() {
                Some(custom) => (Some(custom.network), Some(custom.http_client)),
                None => {
                    let filtered_network = opts.outbound_ip_filter.take().map(|filter| {
                        Arc::new(crate::filtered_network::FilteredOsNetwork::new(
                            filter,
                            opts.ipv4_only,
                        )) as Arc<dyn librqbit_core::network::Network>
                    });
                    (filtered_network, opts.http_client.take())
                }
            };
            let ipv4_only = opts.ipv4_only
                || custom_network
                    .as_ref()
                    .is_some_and(|network| !network.supports_ipv6());

            let peer_id = opts
                .peer_id
                .unwrap_or_else(|| generate_azereus_style(*b"rQ", crate_version!()));
            let token = opts.cancellation_token.take().unwrap_or_default();
            let listener_cancel = token.child_token();

            #[cfg(feature = "disable-upload")]
            if opts.disable_upload {
                warn!("uploading disabled");
            }

            let bind_device = match opts.bind_device_name.as_ref() {
                Some(name) => Some(
                    BindDevice::new_from_name(name)
                        .with_context(|| format!("error creating bind device {name}"))?,
                ),
                None => None,
            };

            let listen_result = if let Some(listen_opts) = opts.listen.take() {
                Some(
                    listen_opts
                        .start(
                            opts.root_span.as_ref().and_then(|s| s.id()),
                            listener_cancel.clone(),
                            bind_device.as_ref(),
                        )
                        .await
                        .context("error starting listeners")?,
                )
            } else {
                None
            };

            let dht = if let Some(dht_config) = opts.dht.take() {
                let dht = if let Some(persistence_config) = dht_config.persistence {
                    PersistentDht::create(
                        persistence_config,
                        dht_config.port,
                        ipv4_only,
                        dht_config.bootstrap_addrs,
                        Some(token.clone()),
                        bind_device.as_ref(),
                    )
                    .await
                    .context("error initializing persistent DHT")?
                } else {
                    let listen_addr = dht_listen_addr(dht_config.port, None, ipv4_only);
                    DhtBuilder::with_config(DhtConfig {
                        bootstrap_addrs: dht_config.bootstrap_addrs,
                        cancellation_token: Some(token.child_token()),
                        bind_device: bind_device.as_ref(),
                        listen_addr: Some(listen_addr),
                        network: custom_network.clone(),
                        ..Default::default()
                    })
                    .await
                    .context("error initializing DHT")?
                };

                Some(dht)
            } else {
                None
            };
            let peer_opts = opts
                .connect
                .as_ref()
                .and_then(|p| p.peer_opts)
                .unwrap_or_default();

            async fn persistence_factory(
                opts: &SessionOptions,
                spawner: BlockingSpawner,
            ) -> anyhow::Result<(
                Option<Arc<dyn SessionPersistenceStore>>,
                Arc<dyn BitVFactory>,
            )> {
                macro_rules! make_result {
                    ($store:expr) => {
                        if let Some(factory) = opts.bitv_factory.clone() {
                            Ok((Some($store), factory))
                        } else if opts.fastresume {
                            Ok((Some($store.clone()), $store))
                        } else {
                            Ok((Some($store), Arc::new(NonPersistentBitVFactory {})))
                        }
                    };
                }

                match &opts.persistence {
                    Some(SessionPersistenceConfig::Json { folder }) => {
                        let folder = match folder.as_ref() {
                            Some(f) => f.clone(),
                            None => SessionPersistenceConfig::default_json_persistence_folder()?,
                        };

                        let s = Arc::new(
                            JsonSessionPersistenceStore::new(folder, spawner)
                                .await
                                .context("error initializing JsonSessionPersistenceStore")?,
                        );

                        make_result!(s)
                    }
                    #[cfg(feature = "postgres")]
                    Some(SessionPersistenceConfig::Postgres { connection_string }) => {
                        use crate::session_persistence::postgres::PostgresSessionStorage;
                        let p = Arc::new(PostgresSessionStorage::new(connection_string).await?);
                        make_result!(p)
                    }
                    None => Ok((
                        None,
                        opts.bitv_factory
                            .clone()
                            .unwrap_or_else(|| Arc::new(NonPersistentBitVFactory {})),
                    )),
                }
            }

            const DEFAULT_BLOCKING_THREADS_IF_NOT_SET: usize = 8;
            let spawner = BlockingSpawner::new(
                opts.runtime_worker_threads
                    .unwrap_or(DEFAULT_BLOCKING_THREADS_IF_NOT_SET),
            );

            let (persistence, bitv_factory) = persistence_factory(&opts, spawner.clone())
                .await
                .context("error initializing session persistence store")?;

            let proxy_url = opts.connect.as_ref().and_then(|s| s.proxy_url.as_ref());
            let proxy_config = match proxy_url {
                Some(pu) => Some(
                    SocksProxyConfig::parse(pu)
                        .with_context(|| format!("error parsing proxy url {pu}"))?,
                ),
                None => None,
            };

            let client_name_and_version = opts
                .client_name_and_version
                .unwrap_or_else(|| crate::client_name_and_version().to_owned());

            let http_client: Arc<dyn librqbit_core::http::HttpClient> =
                if let Some(client) = injected_http_client {
                    client
                } else {
                    #[cfg(feature = "default-http-client")]
                    {
                        let builder = if let Some(proxy_url) = proxy_url {
                            let proxy = reqwest::Proxy::all(proxy_url)
                                .context("error creating socks5 proxy for HTTP")?;
                            reqwest::Client::builder().proxy(proxy)
                        } else {
                            #[allow(unused_mut)]
                            let mut b = reqwest::Client::builder();
                            #[cfg(not(windows))]
                            if let Some(bd) = opts.bind_device_name.as_ref() {
                                b = b.interface(bd);
                            }
                            b
                        };

                        Arc::new(tracker_comms::ReqwestHttpClient::new(
                            builder
                                .user_agent(&client_name_and_version)
                                .build()
                                .context("error building HTTP(S) client")?,
                        ))
                    }
                    #[cfg(not(feature = "default-http-client"))]
                    {
                        let _ = (&proxy_url, &opts.bind_device_name);
                        anyhow::bail!(
                            "SessionOptions::http_client is required when default-http-client feature is disabled"
                        );
                    }
                };

            let stream_connector = Arc::new(
                StreamConnector::new(StreamConnectorArgs {
                    enable_tcp: opts.connect.as_ref().map(|c| c.enable_tcp).unwrap_or(true),
                    socks_proxy_config: proxy_config,
                    utp_socket: listen_result.as_ref().and_then(|l| l.utp_socket.clone()),
                    bind_device: bind_device.clone(),
                    ipv4_only,
                    network: custom_network.clone(),
                })
                .await
                .context("error creating stream connector")?,
            );

            let blocklist = if let Some(blocklist_url) = opts.blocklist_url {
                info!(url = blocklist_url, "loading p2p blocklist");
                let bl = IpRanges::load_from_url(http_client.as_ref(), &blocklist_url)
                    .await
                    .with_context(|| format!("error reading blocklist from {blocklist_url}"))?;
                info!(len = bl.len(), "loaded blocklist");
                bl
            } else {
                IpRanges::default()
            };

            let allowlist = if let Some(allowlist_url) = opts.allowlist_url {
                info!(url = allowlist_url, "loading p2p allowlist");
                let al = IpRanges::load_from_url(http_client.as_ref(), &allowlist_url)
                    .await
                    .with_context(|| format!("error reading allowlist from {allowlist_url}"))?;
                info!(len = al.len(), "loaded allowlist");
                Some(al)
            } else {
                None
            };

            let udp_tracker_client = match custom_network {
                Some(network) => UdpTrackerClient::new_with_network(token.clone(), network)
                    .await
                    .context("error creating UDP tracker client")?,
                None => UdpTrackerClient::new(token.clone(), bind_device.as_ref())
                    .await
                    .context("error creating UDP tracker client")?,
            };

            let lsd = {
                if opts.disable_local_service_discovery {
                    None
                } else {
                    LocalServiceDiscovery::new(LocalServiceDiscoveryOptions {
                        cancel_token: token.clone(),
                        bind_device: bind_device.as_ref(),
                        ..Default::default()
                    })
                    .await
                    .inspect_err(|e| warn!("error starting local service discovery: {e:#}"))
                    .ok()
                }
            };

            let session = Arc::new(Self {
                persistence,
                bitv_factory,
                peer_id,
                dht,
                peer_opts,
                spawner: spawner.clone(),
                output_folder: default_output_folder,
                next_id: AtomicUsize::new(0),
                db: RwLock::new(Default::default()),
                _cancellation_token_drop_guard: token.clone().drop_guard(),
                cancellation_token: token,
                listener_cancel,
                listener_tasks: Mutex::new(Vec::new()),
                suppressed_stopped: AtomicBool::new(false),
                active_stopped: Mutex::new(Vec::new()),
                #[cfg(test)]
                resolving_announcers: Mutex::new(HashMap::new()),
                announce_port: listen_result.as_ref().and_then(|l| l.announce_port),
                listen_addr: listen_result.as_ref().map(|l| l.addr),
                default_storage_factory: opts.default_storage_factory,
                http_client,
                connector: stream_connector,
                root_span: opts.root_span,
                stats: Arc::new(SessionStats::new()),
                concurrent_initialize_semaphore: Arc::new(tokio::sync::Semaphore::new(
                    opts.concurrent_init_limit.unwrap_or(3),
                )),
                udp_tracker_client,
                ratelimits: opts
                    .shared_ratelimits
                    .unwrap_or_else(|| Arc::new(Limits::new(opts.ratelimits))),
                ipv4_only,
                trackers: opts.trackers,
                disable_trackers: opts.disable_trackers,
                peer_limit: opts.peer_limit,
                client_name_and_version,

                #[cfg(feature = "disable-upload")]
                _disable_upload: opts.disable_upload,
                blocklist,
                allowlist,
                lsd,
            });

            if let Some(mut listen) = listen_result {
                if let Some(tcp) = listen.tcp_socket.take() {
                    let max_pending_incoming_handshake_checks =
                        listen.max_pending_incoming_handshake_checks;
                    let this = session.clone();
                    let cancel = session.listener_cancel.clone();
                    let span = debug_span!(parent: session.rs(), "tcp_listen", addr = ?listen.addr);
                    let handle = tokio::spawn(
                        async move {
                            tokio::select! {
                                _ = cancel.cancelled() => {}
                                res = this.task_listener(tcp, max_pending_incoming_handshake_checks) => {
                                    if let Err(e) = res {
                                        debug!("tcp_listen exited with error: {e:#}");
                                    }
                                }
                            }
                        }
                        .instrument(span),
                    );
                    session.listener_tasks.lock().push(handle);
                }
                if let Some(utp) = listen.utp_socket.take() {
                    let max_pending_incoming_handshake_checks =
                        listen.max_pending_incoming_handshake_checks;
                    let this = session.clone();
                    let cancel = session.listener_cancel.clone();
                    let span = debug_span!(parent: session.rs(), "utp_listen", addr = ?listen.addr);
                    let handle = tokio::spawn(
                        async move {
                            tokio::select! {
                                _ = cancel.cancelled() => {}
                                res = this.task_listener(utp, max_pending_incoming_handshake_checks) => {
                                    if let Err(e) = res {
                                        debug!("utp_listen exited with error: {e:#}");
                                    }
                                }
                            }
                        }
                        .instrument(span),
                    );
                    session.listener_tasks.lock().push(handle);
                }
                if listen.enable_upnp_port_forwarding
                    && let Some(announce_port) = listen.announce_port
                {
                    #[cfg(feature = "upnp")]
                    {
                        info!(port = announce_port, "starting UPnP port forwarder");
                        let bind_device = bind_device.clone();
                        spawn_with_cancel(
                            debug_span!(parent: session.rs(), "upnp_forward", port = announce_port),
                            "upnp_forward",
                            session.listener_cancel.clone(),
                            Self::task_upnp_port_forwarder(announce_port, bind_device),
                        );
                    }
                    #[cfg(not(feature = "upnp"))]
                    {
                        let _ = announce_port;
                        warn!("UPnP port forwarding requested, but `upnp` feature is disabled");
                    }
                }
            }

            if let Some(persistence) = session.persistence.as_ref() {
                info!("will use {persistence:?} for session persistence");

                let mut ps = persistence.stream_all().await?;
                let mut added_all = false;
                let mut futs = FuturesUnordered::new();

                while !added_all || !futs.is_empty() {
                    // NOTE: this closure exists purely to workaround rustfmt screwing up when inlining it.
                    let add_torrent_span = |info_hash: &Id20| -> tracing::Span {
                        debug_span!(parent: session.rs(), "add_torrent", info_hash=?info_hash)
                    };
                    tokio::select! {
                        Some(res) = futs.next(), if !futs.is_empty() => {
                            if let Err(e) = res {
                                error!("error adding torrent to session: {e:#}");
                            }
                        }
                        st = ps.next(), if !added_all => {
                            match st {
                                Some(st) => {
                                    let (id, st) = st?;
                                    let span = add_torrent_span(st.info_hash());
                                    let (add_torrent, mut opts) = st.into_add_torrent()?;
                                    opts.preferred_id = Some(id);
                                    let fut = session.add_torrent(add_torrent, Some(opts));
                                    let fut = fut.instrument(span);
                                    futs.push(fut);
                                },
                                None => added_all = true
                            };
                        }
                    };
                }
            }

            session.start_speed_estimator_updater();

            Ok(session)
        }
        .boxed()
    }

    async fn check_incoming_connection(
        self: Arc<Self>,
        addr: SocketAddr,
        kind: ConnectionKind,
        mut reader: BoxAsyncReadVectored,
        writer: BoxAsyncWrite,
    ) -> anyhow::Result<(Arc<TorrentStateLive>, CheckedIncomingConnection)> {
        let rwtimeout = self
            .peer_opts
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        let incoming_ip = addr.ip();
        if self.blocklist.has(incoming_ip) {
            self.stats
                .counters
                .blocked_incoming
                .fetch_add(1, Ordering::Relaxed);
            bail!("Incoming ip {incoming_ip} is in blocklist");
        }
        if self.allowlist.as_ref().is_some_and(|l| !l.has(incoming_ip)) {
            self.stats
                .counters
                .blocked_incoming
                .fetch_add(1, Ordering::Relaxed);
            bail!("Incoming ip {incoming_ip} is not in allowlist");
        }

        let mut read_buf = ReadBuf::new();
        let h = read_buf
            .read_handshake(&mut reader, rwtimeout)
            .await
            .context("error reading handshake")?;
        trace!("received handshake from {addr}: {:?}", h);

        if h.peer_id == self.peer_id {
            bail!("seems like we are connecting to ourselves, ignoring");
        }

        let (id, torrent) = self
            .db
            .read()
            .torrents
            .iter()
            .find(|(_, t)| t.info_hash() == h.info_hash)
            .map(|(id, t)| (*id, t.clone()))
            .with_context(|| format!("didn't find a matching torrent {:?}", h.info_hash))?;

        let live = torrent
            .live_wait_initializing(Duration::from_secs(5))
            .await
            .with_context(|| format!("torrent {id} is not live, ignoring connection"))?;

        Ok((
            live,
            CheckedIncomingConnection {
                addr,
                reader,
                writer,
                kind,
                handshake: h,
                read_buf,
            },
        ))
    }

    async fn task_listener<A: Accept>(
        self: Arc<Self>,
        l: A,
        max_pending_incoming_handshake_checks: usize,
    ) -> anyhow::Result<()> {
        let mut futs = FuturesUnordered::new();
        let session = Arc::downgrade(&self);
        drop(self);

        loop {
            tokio::select! {
                r = l.accept(), if futs.len() < max_pending_incoming_handshake_checks => {
                    match r {
                        Ok((addr, (read, write))) => {
                            trace!("accepted connection from {addr}");
                            let session = session.upgrade().context("session is dead")?;
                            let span = debug_span!(parent: session.rs(), "incoming", addr=%addr);
                            futs.push(
                                session.check_incoming_connection(addr, A::KIND, Box::new(read), Box::new(write))
                                    .map_err(|e| {
                                        debug!("error checking incoming connection: {e:#}");
                                        e
                                    })
                                    .instrument(span)
                            );
                        }
                        Err(e) => {
                            warn!("error accepting: {e:#}");
                            // Whatever is the reason, ensure we are not stuck trying to
                            // accept indefinitely.
                            tokio::time::sleep(Duration::from_secs(10)).await;
                            continue
                        }
                    }
                },
                Some(Ok((live, checked))) = futs.next(), if !futs.is_empty() => {
                    let (addr, kind) = (checked.addr, checked.kind);
                    if let Err(e) = live.add_incoming_peer(checked) {
                        warn!(?addr, ?kind, "error handing over incoming connection: {e:#}");
                    }
                },
                else => continue,
            }
        }
    }

    #[cfg(feature = "upnp")]
    async fn task_upnp_port_forwarder(
        port: u16,
        bind_device: Option<BindDevice>,
    ) -> anyhow::Result<()> {
        let pf = librqbit_upnp::UpnpPortForwarder::new(vec![port], None, bind_device)?;
        pf.run_forever().await
    }

    pub fn get_dht(&self) -> Option<&Dht> {
        self.dht.as_ref()
    }

    fn merge_peer_opts(&self, other: Option<PeerConnectionOptions>) -> PeerConnectionOptions {
        let other = match other {
            Some(o) => o,
            None => self.peer_opts,
        };
        PeerConnectionOptions {
            connect_timeout: other.connect_timeout.or(self.peer_opts.connect_timeout),
            read_write_timeout: other
                .read_write_timeout
                .or(self.peer_opts.read_write_timeout),
            keep_alive_interval: other
                .keep_alive_interval
                .or(self.peer_opts.keep_alive_interval),
            max_request_window: other
                .max_request_window
                .or(self.peer_opts.max_request_window),
        }
    }

    /// Spawn a task in the context of the session.
    #[track_caller]
    pub fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel(span, name, self.cancellation_token.clone(), fut);
    }

    pub(crate) fn rs(&self) -> Option<tracing::Id> {
        self.root_span.as_ref().and_then(|s| s.id())
    }

    /// Releases the inbound TCP/uTP listeners immediately so their bound port
    /// can be bound again while the session (and any in-flight `stopped`
    /// announces) stays alive.
    pub async fn close_listener(&self) {
        self.listener_cancel.cancel();
        self.connector.clear_utp_socket();
        let handles = std::mem::take(&mut *self.listener_tasks.lock());
        for handle in handles {
            let _ = handle.await;
        }
    }

    /// Suppresses future `stopped` announces across the session and cancels any
    /// already in flight (for example on tunnel close or immediate app quit).
    pub fn suppress_stopped_announces(&self) {
        self.suppressed_stopped.store(true, Ordering::Release);
        let torrents: Vec<ManagedTorrentHandle> =
            self.db.read().torrents.values().cloned().collect();
        for torrent in torrents {
            torrent.suppress_stopped_announces();
        }
        let active = std::mem::take(&mut *self.active_stopped.lock());
        for handle in active {
            handle.cancel();
        }
    }

    /// Waits up to `timeout` for every in-flight `stopped` announce spawned by
    /// this session to finish. Returns `true` if all completed in time.
    pub async fn wait_stopped(&self, timeout: Duration) -> bool {
        let handles: Vec<StoppedAnnounces> = self.active_stopped.lock().clone();
        if handles.is_empty() {
            return true;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let mut all_finished = true;
        for handle in handles {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if !handle.wait(remaining).await {
                all_finished = false;
            }
        }
        all_finished
    }

    pub(crate) fn record_stopped(&self, handle: StoppedAnnounces) {
        if self.suppressed_stopped.load(Ordering::Acquire) {
            handle.cancel();
            return;
        }
        let mut active = self.active_stopped.lock();
        active.retain(|existing| !existing.is_finished());
        active.push(handle);
    }

    #[cfg(test)]
    pub(crate) fn resolving_tracker_statuses(
        &self,
        info_hash: Id20,
    ) -> Option<Vec<tracker_comms::TrackerStatus>> {
        let weak = self.resolving_announcers.lock().get(&info_hash)?.clone();
        Some(weak.upgrade()?.statuses())
    }

    /// Stop the session and all managed tasks.
    pub async fn stop(&self) {
        let torrents = self
            .db
            .read()
            .torrents
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for torrent in torrents {
            if let Err(e) = torrent.pause() {
                debug!("error pausing torrent: {e:#}");
            }
        }
        self.close_listener().await;
        if !self.suppressed_stopped.load(Ordering::Acquire) {
            let _ = self.wait_stopped(STOPPED_ANNOUNCE_TIMEOUT).await;
        }
        self.cancellation_token.cancel();
    }

    /// Run a callback given the currently managed torrents.
    pub fn with_torrents<R>(
        &self,
        callback: impl Fn(&mut dyn Iterator<Item = (TorrentId, &ManagedTorrentHandle)>) -> R,
    ) -> R {
        callback(&mut self.db.read().torrents.iter().map(|(id, t)| (*id, t)))
    }

    /// Add a torrent to the session.
    #[inline(never)]
    pub fn add_torrent<'a>(
        self: &'a Arc<Self>,
        add: AddTorrent<'a>,
        opts: Option<AddTorrentOptions>,
    ) -> BoxFuture<'a, anyhow::Result<AddTorrentResponse>> {
        async move {
            let mut opts = opts.unwrap_or_default();
            let add_res = match add {
                AddTorrent::Url(magnet)
                    if magnet.starts_with("magnet:") || is_bare_info_hash(&magnet) =>
                {
                    let magnet = Magnet::parse(&magnet)
                        .context("provided path is not a valid magnet URL")?;
                    let info_hash = magnet
                        .as_id20()
                        .context("magnet link didn't contain a BTv1 infohash")?;
                    if let Some(so) = magnet.get_select_only() {
                        // Only overwrite opts.only_files if user didn't specify
                        if opts.only_files.is_none() {
                            opts.only_files = Some(so);
                        }
                    }

                    let added_trackers = opts
                        .trackers
                        .iter()
                        .flatten()
                        .filter_map(|t| url::Url::parse(t).ok())
                        .collect();

                    InternalAddResult {
                        info_hash,
                        torrent_trackers: magnet
                            .trackers
                            .into_iter()
                            .filter_map(|t| url::Url::parse(&t).ok())
                            .collect(),
                        added_trackers,
                        metadata: None,
                        name: magnet.name,
                    }
                }
                other => {
                    let torrent = match other {
                        AddTorrent::Url(url)
                            if url.starts_with("http://") || url.starts_with("https://") =>
                        {
                            torrent_from_url(self.http_client.as_ref(), &url).await?
                        }
                        AddTorrent::Url(url) => {
                            bail!(
                                "unsupported URL {:?}. Supporting magnet:, http:, and https",
                                url
                            )
                        }
                        AddTorrent::TorrentFileBytes(bytes) => {
                            torrent_from_bytes(bytes).context("error decoding torrent")?
                        }
                    };

                    let torrent_trackers = torrent
                        .meta
                        .iter_announce()
                        .unique()
                        .filter_map(|tracker| match std::str::from_utf8(tracker.as_ref()) {
                            Ok(url) => url::Url::parse(url).ok(),
                            Err(_) => {
                                warn!("cannot parse tracker url as utf-8, ignoring");
                                None
                            }
                        })
                        .collect::<Vec<_>>();
                    let added_trackers = opts
                        .trackers
                        .iter()
                        .flatten()
                        .filter_map(|t| url::Url::parse(t).ok())
                        .collect();

                    InternalAddResult {
                        info_hash: torrent.meta.info_hash,
                        metadata: Some(TorrentMetadata::new(
                            torrent.meta.info.data.validate()?,
                            torrent.torrent_bytes,
                            torrent.meta.info.raw_bytes.0,
                        )?),
                        torrent_trackers,
                        added_trackers,
                        name: None,
                    }
                }
            };

            self.add_torrent_internal(add_res, opts).await
        }
        .instrument(debug_span!(parent: self.rs(), "add_torrent"))
        .boxed()
    }

    fn get_default_subfolder_for_torrent(
        &self,
        info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
        magnet_name: Option<&str>,
    ) -> anyhow::Result<Option<PathBuf>> {
        let files = info
            .iter_file_details()
            .map(|fd| Ok((fd.filename.to_pathbuf(), fd.len)))
            .collect::<anyhow::Result<Vec<(PathBuf, u64)>>>()?;
        if files.len() < 2 {
            return Ok(None);
        }

        fn check_valid(pb: &Path) -> anyhow::Result<()> {
            if pb.components().any(|x| !matches!(x, Component::Normal(_))) {
                bail!("path traversal in torrent name detected")
            }
            Ok(())
        }

        if let Some(name) = info.name()
            && !name.is_empty()
        {
            let pb = PathBuf::from(name.as_ref());
            check_valid(&pb)?;
            return Ok(Some(pb));
        };
        if let Some(name) = magnet_name {
            let pb = PathBuf::from(name);
            check_valid(&pb)?;
            return Ok(Some(pb));
        }
        // Let the subfolder name be the longest filename
        let longest = files
            .iter()
            .max_by_key(|(_, l)| l)
            .unwrap()
            .0
            .file_stem()
            .context("can't determine longest filename")?;
        Ok::<_, anyhow::Error>(Some(PathBuf::from(longest)))
    }

    async fn add_torrent_internal(
        self: &Arc<Self>,
        add_res: InternalAddResult,
        mut opts: AddTorrentOptions,
    ) -> anyhow::Result<AddTorrentResponse> {
        let InternalAddResult {
            info_hash,
            metadata,
            torrent_trackers,
            mut added_trackers,
            name,
        } = add_res;

        if !opts.list_only
            && let Some((existing_id, handle)) =
                self.db.read().torrents.iter().find_map(|(eid, t)| {
                    if t.info_hash() == info_hash || opts.preferred_id == Some(*eid) {
                        Some((*eid, t.clone()))
                    } else {
                        None
                    }
                })
        {
            return Ok(AddTorrentResponse::AlreadyManaged(existing_id, handle));
        }

        let initial_private = metadata.as_ref().is_some_and(|m| m.info.info().private);
        let trackers_enabled = !self.disable_trackers && !opts.disable_trackers;

        if !initial_private && trackers_enabled {
            added_trackers.extend(self.trackers.iter().cloned());
        }

        let stats_slot: Arc<RwLock<Weak<ManagedTorrent>>> = Arc::new(RwLock::new(Weak::new()));
        let announcer = TorrentTrackers::new(
            torrent_trackers.clone(),
            added_trackers,
            TrackerCommsParams {
                info_hash,
                peer_id: self.peer_id,
                stats: Box::new(TorrentStatsSlot(Arc::clone(&stats_slot))),
                force_interval: opts.force_tracker_interval,
                announce_port: self.announce_port().unwrap_or(4240),
                http_client: self.http_client.clone(),
                udp_client: self.udp_tracker_client.clone(),
                session_cancel: self.cancellation_token.clone(),
                enabled: trackers_enabled,
                is_private: initial_private,
            },
        );
        if self.suppressed_stopped.load(Ordering::Acquire) {
            announcer.suppress_stopped_announces();
        }
        #[cfg(test)]
        self.resolving_announcers
            .lock()
            .insert(info_hash, Arc::downgrade(&announcer));

        let mut announcer_guard = AnnouncerGuard {
            session: self,
            #[cfg(test)]
            info_hash,
            announcer: Some(announcer.clone()),
        };

        let mut seen_peers = Vec::new();

        let (metadata, peer_rx) = match metadata {
            Some(metadata) => (metadata, None),
            None => {
                let started_announcer_for_magnet = announcer.has_active_trackers();
                let peer_rx = self
                    .make_peer_rx(
                        info_hash,
                        &announcer,
                        !opts.paused && !opts.list_only,
                        opts.initial_peers.clone().unwrap_or_default(),
                        initial_private,
                        started_announcer_for_magnet,
                    )
                    .context(
                        "no known way to resolve peers (no DHT, no trackers, no initial_peers)",
                    )?;
                let resolved_magnet = self
                    .resolve_magnet(info_hash, peer_rx, &torrent_trackers, opts.peer_opts)
                    .await?;

                if resolved_magnet.metadata.info.info().private
                    && let Some(stopped) = announcer.mark_private_and_drop_added()
                {
                    self.record_stopped(stopped);
                }

                // Add back seen_peers into the peer stream, as we consumed some peers
                // while resolving the magnet, preserving their first discovery source.
                seen_peers = resolved_magnet
                    .seen_peers
                    .iter()
                    .map(|(addr, _)| *addr)
                    .collect();
                let peer_rx = if opts.paused || opts.list_only {
                    None
                } else {
                    let base = merge_streams(
                        resolved_magnet.peer_rx,
                        futures::stream::iter(resolved_magnet.seen_peers),
                    )
                    .boxed();
                    if !started_announcer_for_magnet && trackers_enabled {
                        Some(
                            merge_streams(
                                base,
                                announcer.start().map(|addr| (addr, PeerSource::Tracker)),
                            )
                            .boxed(),
                        )
                    } else {
                        Some(base)
                    }
                };
                (resolved_magnet.metadata, peer_rx)
            }
        };

        trace!("Torrent metadata: {:#?}", &metadata.info.info());

        if opts.file_priorities.is_some()
            && (opts.only_files.is_some() || opts.only_files_regex.is_some())
        {
            bail!("file_priorities cannot be combined with only_files or only_files_regex");
        }

        let only_files = compute_only_files(
            &metadata.info,
            opts.only_files,
            opts.only_files_regex,
            opts.list_only,
        )?;
        let priorities = FilePrioritySet::from_options(
            &metadata.file_infos,
            only_files.as_deref(),
            opts.file_priorities,
        )?;
        let piece_order = opts.piece_order;

        let output_folder = match (opts.output_folder, opts.sub_folder) {
            (None, None) => self.output_folder.join(
                self.get_default_subfolder_for_torrent(&metadata.info, name.as_deref())?
                    .unwrap_or_default(),
            ),
            (Some(o), None) => PathBuf::from(o),
            (Some(_), Some(_)) => {
                bail!("you can't provide both output_folder and sub_folder")
            }
            (None, Some(s)) => self.output_folder.join(s),
        };

        if opts.list_only {
            return Ok(AddTorrentResponse::ListOnly(ListOnlyResponse {
                info_hash,
                info: metadata.info,
                only_files,
                output_folder,
                seen_peers,
                torrent_bytes: metadata.torrent_bytes,
            }));
        }

        let storage_factory = opts
            .storage_factory
            .take()
            .or_else(|| self.default_storage_factory.as_ref().map(|f| f.clone_box()))
            .unwrap_or_else(|| FilesystemStorageFactory::default().boxed());

        let id = if let Some(id) = opts.preferred_id {
            id
        } else if let Some(p) = self.persistence.as_ref() {
            p.next_id().await?
        } else {
            self.next_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        };

        let _permit = self.spawner.semaphore().acquire_owned().await?;

        let (managed_torrent, metadata) = {
            let mut g = self.db.write();
            if let Some((id, handle)) = g.torrents.iter().find_map(|(eid, t)| {
                if t.info_hash() == info_hash || *eid == id {
                    Some((*eid, t.clone()))
                } else {
                    None
                }
            }) {
                return Ok(AddTorrentResponse::AlreadyManaged(id, handle));
            }

            let span = debug_span!(parent: self.rs(), "torrent", id);
            let peer_opts = self.merge_peer_opts(opts.peer_opts);
            let metadata = Arc::new(metadata);
            let initial_tracker_urls: HashSet<url::Url> =
                announcer.statuses().into_iter().map(|s| s.url).collect();
            let minfo = Arc::new(ManagedTorrentShared {
                id,
                span,
                info_hash,
                trackers: initial_tracker_urls,
                announcer: announcer.clone(),
                spawner: self.spawner.clone(),
                peer_id: self.peer_id,
                storage_factory,
                options: ManagedTorrentOptions {
                    disable_trackers: opts.disable_trackers,
                    peer_connect_timeout: peer_opts.connect_timeout,
                    peer_read_write_timeout: peer_opts.read_write_timeout,
                    peer_max_request_window: peer_opts.max_request_window,
                    allow_overwrite: opts.overwrite,
                    output_folder,
                    initial_peers: opts.initial_peers.clone().unwrap_or_default(),
                    peer_limit: opts.peer_limit.or(self.peer_limit),
                    #[cfg(feature = "disable-upload")]
                    _disable_upload: self._disable_upload,
                },
                ratelimits: Limits::new(opts.ratelimits),
                session_limits: crate::limits::SessionLimitControl::new(
                    opts.bypass_session_download_limit,
                    opts.bypass_session_upload_limit,
                ),
                connector: self.connector.clone(),
                session: Arc::downgrade(self),
                magnet_name: name,
                client_name_and_version: self.client_name_and_version.clone(),
            });

            let initializing = Arc::new(TorrentStateInitializing::new(
                minfo.clone(),
                metadata.clone(),
                priorities.clone(),
                self.spawner
                    .block_in_place(|| minfo.storage_factory.create_and_init(&minfo, &metadata))?,
                false,
            ));
            let handle = Arc::new(ManagedTorrent {
                locked: RwLock::new(ManagedTorrentLocked {
                    paused: opts.paused,
                    state: ManagedTorrentState::Initializing(initializing),
                    priorities,
                    piece_order,
                }),
                state_change_notify: Notify::new(),
                shared: minfo,
                metadata: ArcSwapOption::new(Some(metadata.clone())),
            });

            *stats_slot.write() = Arc::downgrade(&handle);
            g.add_torrent(handle.clone(), id);
            (handle, metadata)
        };

        if let Some(p) = self.persistence.as_ref()
            && let Err(e) = p.store(id, &managed_torrent).await
        {
            self.db.write().torrents.remove(&id);
            return Err(e);
        }

        let _e = managed_torrent.shared.span.clone().entered();

        if opts.paused {
            let _ = managed_torrent.stop_announcer();
        }
        if let Err(e) = managed_torrent.start(peer_rx, opts.paused) {
            self.db.write().torrents.remove(&id);
            return Err(e).context("error starting torrent");
        }
        announcer_guard.disarm();

        if let Some(name) = metadata.info.name() {
            info!(?name, "added torrent");
        }

        Ok(AddTorrentResponse::Added(id, managed_torrent))
    }

    pub fn get(&self, id: TorrentIdOrHash) -> Option<ManagedTorrentHandle> {
        match id {
            TorrentIdOrHash::Id(id) => self.db.read().torrents.get(&id).cloned(),
            TorrentIdOrHash::Hash(id) => self.db.read().torrents.iter().find_map(|(_, v)| {
                if v.info_hash() == id {
                    Some(v.clone())
                } else {
                    None
                }
            }),
        }
    }

    pub async fn delete(&self, id: TorrentIdOrHash, delete_files: bool) -> anyhow::Result<()> {
        let id = match id {
            TorrentIdOrHash::Id(id) => id,
            TorrentIdOrHash::Hash(h) => self
                .db
                .read()
                .torrents
                .values()
                .find_map(|v| {
                    if v.info_hash() == h {
                        Some(v.id())
                    } else {
                        None
                    }
                })
                .context("no such torrent in db")?,
        };
        let removed = self
            .db
            .write()
            .torrents
            .remove(&id)
            .with_context(|| format!("torrent with id {id} did not exist"))?;

        // Always stop the announcer even when the torrent is already in `Error` or `Paused`.
        let _ = removed.stop_announcer();

        if let Err(e) = removed.pause() {
            debug!("error pausing torrent before deletion: {e:#}")
        }

        let metadata = removed.metadata.load_full().expect("TODO");

        let storage = removed
            .with_state_mut(|s| match s.take() {
                ManagedTorrentState::Initializing(p) => p.files.take().ok(),
                ManagedTorrentState::Paused(p) => Some(p.files),
                ManagedTorrentState::Live(l) => l
                    .pause()
                    // inspect_err not available in 1.75
                    .map_err(|e| {
                        warn!(?id, "error pausing torrent: {e:#}");
                        e
                    })
                    .ok()
                    .map(|p| p.files),
                _ => None,
            })
            .map(Ok)
            .unwrap_or_else(|| {
                removed
                    .shared
                    .storage_factory
                    .create(removed.shared(), &metadata)
            });

        if let Some(p) = self.persistence.as_ref() {
            if let Err(e) = p.delete(id).await {
                error!(
                    ?id,
                    "error deleting torrent from persistence database: {e:#}"
                );
            } else {
                debug!(?id, "deleted torrent from persistence database")
            }
        }

        match (storage, delete_files) {
            (Err(e), true) => return Err(e).context("torrent deleted, but could not delete files"),
            (Ok(storage), true) => {
                debug!("will delete files");
                remove_files_and_dirs(&metadata.file_infos, &storage);
                if removed.shared().options.output_folder != self.output_folder
                    && let Err(e) = storage.remove_directory_if_empty(Path::new(""))
                {
                    warn!(
                        ?id,
                        "error removing {:?}: {e:#}",
                        removed.shared().options.output_folder
                    )
                }
            }
            (_, false) => {
                debug!("not deleting files")
            }
        };

        info!(id, "deleted torrent");
        Ok(())
    }

    pub fn make_peer_rx_managed_torrent(
        self: &Arc<Self>,
        t: &Arc<ManagedTorrent>,
        announce: bool,
    ) -> Option<PeerStream> {
        let is_private = t.with_metadata(|m| m.info.info().private).unwrap_or(false);
        let start_trackers = !self.disable_trackers && !t.shared().options.disable_trackers;
        self.make_peer_rx(
            t.info_hash(),
            &t.shared().announcer,
            announce,
            t.shared().options.initial_peers.clone(),
            is_private,
            start_trackers,
        )
    }

    // Get a peer stream from both DHT and trackers.
    fn make_peer_rx(
        self: &Arc<Self>,
        info_hash: Id20,
        announcer: &Arc<TorrentTrackers>,
        announce: bool,
        initial_peers: Vec<SocketAddr>,
        is_private: bool,
        start_trackers: bool,
    ) -> Option<PeerStream> {
        let dht_rx = if is_private {
            None
        } else {
            self.dht.as_ref().map(|dht| {
                dht.get_peers(info_hash, if announce { self.announce_port } else { None })
                    .map(|addr| (addr, PeerSource::Dht))
            })
        };

        let lsd_rx = if is_private {
            None
        } else {
            self.lsd.as_ref().map(|lsd| {
                lsd.announce(info_hash, if announce { self.announce_port } else { None })
                    .map(|addr| (addr, PeerSource::LocalDiscovery))
            })
        };

        let tracker_rx = if start_trackers {
            Some(announcer.start().map(|addr| (addr, PeerSource::Tracker)))
        } else {
            None
        };

        let initial_peers_rx = if initial_peers.is_empty() {
            None
        } else {
            Some(futures::stream::iter(
                initial_peers
                    .into_iter()
                    .map(|addr| (addr, PeerSource::Caller)),
            ))
        };
        merge_two_optional_streams(
            merge_two_optional_streams(
                merge_two_optional_streams(dht_rx, tracker_rx),
                initial_peers_rx,
            ),
            lsd_rx,
        )
    }

    async fn try_update_persistence_metadata(&self, handle: &ManagedTorrentHandle) {
        if let Some(p) = self.persistence.as_ref()
            && let Err(e) = p.update_metadata(handle.id(), handle).await
        {
            warn!(storage=?p, error=?e, "error updating metadata")
        }
    }

    pub async fn pause(&self, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        handle.pause()?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub async fn unpause(self: &Arc<Self>, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        handle.start(None, false)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub async fn update_only_files(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        only_files: &HashSet<usize>,
    ) -> anyhow::Result<()> {
        handle.update_only_files(only_files)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub async fn set_file_priorities(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        priorities: Vec<FilePriority>,
    ) -> anyhow::Result<()> {
        handle.set_file_priorities(priorities)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub fn set_piece_order(self: &Arc<Self>, handle: &ManagedTorrentHandle, order: PieceOrder) {
        handle.set_piece_order(order);
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    pub fn announce_port(&self) -> Option<u16> {
        self.announce_port
    }

    async fn resolve_magnet(
        self: &Arc<Self>,
        info_hash: Id20,
        peer_rx: PeerStream,
        trackers: &[url::Url],
        peer_opts: Option<PeerConnectionOptions>,
    ) -> anyhow::Result<ResolveMagnetResult> {
        match read_metainfo_from_peer_receiver(
            self.peer_id,
            info_hash,
            Default::default(),
            peer_rx,
            Some(self.merge_peer_opts(peer_opts)),
            self.connector.clone(),
            self.client_name_and_version.clone(),
        )
        .await
        {
            ReadMetainfoResult::Found {
                info,
                info_bytes,
                rx,
                seen,
            } => {
                trace!(?info, "received result from DHT");
                let info = info.validate()?;
                Ok(ResolveMagnetResult {
                    metadata: TorrentMetadata::new(
                        info,
                        torrent_file_from_info_bytes(info_bytes.as_ref(), trackers)?,
                        info_bytes.0,
                    )?,
                    peer_rx: rx,
                    seen_peers: {
                        let seen = seen.into_iter().collect_vec();
                        for peer in &seen {
                            trace!(?peer, "seen")
                        }
                        seen
                    },
                })
            }
            ReadMetainfoResult::ChannelClosed { .. } => {
                bail!("input address stream exhausted, no way to discover torrent metainfo")
            }
        }
    }

    pub async fn create_and_serve_torrent(
        self: &Arc<Self>,
        path: &Path,
        opts: CreateTorrentOptions<'_>,
    ) -> Result<(CreateTorrentResult, ManagedTorrentHandle), ApiError> {
        if !path.exists() {
            return Err(ApiError::from((
                StatusCode::BAD_REQUEST,
                "path doesn't exist",
            )));
        }

        let torrent = create_torrent(path, opts, &self.spawner)
            .await
            .with_status(StatusCode::BAD_REQUEST)?;

        let bytes = torrent.as_bytes()?;

        let handle = self
            .add_torrent(
                AddTorrent::TorrentFileBytes(bytes.clone()),
                Some(AddTorrentOptions {
                    paused: false,
                    overwrite: true,
                    output_folder: Some(
                        torrent
                            .output_folder
                            .to_str()
                            .context("invalid utf-8")?
                            .to_owned(),
                    ),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("error adding to session")?;

        Ok((torrent, handle))
    }
}

pub(crate) struct ResolveMagnetResult {
    pub metadata: TorrentMetadata,
    pub peer_rx: PeerStream,
    pub seen_peers: Vec<(SocketAddr, PeerSource)>,
}

fn remove_files_and_dirs(infos: &FileInfos, files: &dyn TorrentStorage) {
    let mut all_dirs = HashSet::new();
    for (id, fi) in infos.iter().enumerate() {
        if fi.attrs.padding {
            continue;
        }
        let mut fname = &*fi.relative_filename;
        if let Err(e) = files.remove_file(id, fname) {
            warn!(?fi.relative_filename, error=?e, "could not delete file");
        } else {
            debug!(?fi.relative_filename, "deleted the file")
        }
        while let Some(parent) = fname.parent() {
            if parent != Path::new("") {
                all_dirs.insert(parent);
            }
            fname = parent;
        }
    }

    let all_dirs = {
        let mut v = all_dirs.into_iter().collect::<Vec<_>>();
        v.sort_unstable_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));
        v
    };
    for dir in all_dirs {
        if let Err(e) = files.remove_directory_if_empty(dir) {
            warn!("error removing {dir:?}: {e:#}");
        } else {
            debug!("removed {dir:?}")
        }
    }
}

// Guarantees an announcer created inside `add_torrent_internal` is stopped on any
// early return, error, `list_only`, `AlreadyManaged`, or dropped future.
struct AnnouncerGuard<'a> {
    session: &'a Session,
    #[cfg(test)]
    info_hash: Id20,
    announcer: Option<Arc<TorrentTrackers>>,
}

impl AnnouncerGuard<'_> {
    fn disarm(&mut self) {
        self.announcer = None;
        #[cfg(test)]
        self.session
            .resolving_announcers
            .lock()
            .remove(&self.info_hash);
    }
}

impl Drop for AnnouncerGuard<'_> {
    fn drop(&mut self) {
        #[cfg(test)]
        self.session
            .resolving_announcers
            .lock()
            .remove(&self.info_hash);
        if let Some(announcer) = self.announcer.take() {
            let stopped = announcer.stop(None);
            self.session.record_stopped(stopped);
        }
    }
}

// Weakly-referenced torrent stats adapter so tracker tasks never keep a
// `ManagedTorrent` (or its payload files) alive after deletion.
struct TorrentStatsSlot(Arc<RwLock<Weak<ManagedTorrent>>>);

impl tracker_comms::TorrentStatsProvider for TorrentStatsSlot {
    fn get(&self) -> tracker_comms::TrackerCommsStats {
        let Some(mt) = self.0.read().upgrade() else {
            return tracker_comms::TrackerCommsStats::Unknown;
        };
        mt.tracker_stats()
    }
}

#[cfg(test)]
mod tests {
    use buffers::ByteBuf;
    use itertools::Itertools;
    use librqbit_core::torrent_metainfo::{TorrentMetaV1, torrent_from_bytes};

    use super::{is_bare_info_hash, torrent_file_from_info_bytes};

    #[test]
    fn test_is_bare_info_hash() {
        assert!(is_bare_info_hash(
            "08ada5a7a6183aae1e09d831df6748d566095a10"
        ));
        assert!(is_bare_info_hash(
            "08ADA5A7A6183AAE1E09D831DF6748D566095A10"
        ));
        // 40 characters, but a URL.
        assert!(!is_bare_info_hash(
            "https://nyaa.si/download/2164312.torrent"
        ));
        assert!(!is_bare_info_hash(
            "08ada5a7a6183aae1e09d831df6748d566095a1"
        ));
    }

    #[test]
    fn test_torrent_file_from_info_and_bytes() {
        fn get_trackers(info: &TorrentMetaV1<ByteBuf>) -> Vec<url::Url> {
            info.iter_announce()
                .filter_map(|t| std::str::from_utf8(t.as_ref()).ok().map(|t| t.to_owned()))
                .filter_map(|t| t.parse().ok())
                .collect_vec()
        }

        let orig_full_torrent =
            include_bytes!("../resources/ubuntu-21.04-desktop-amd64.iso.torrent");
        let parsed = torrent_from_bytes(&orig_full_torrent[..]).unwrap();
        let parsed_trackers = get_trackers(&parsed);

        let generated_torrent =
            torrent_file_from_info_bytes(parsed.info.raw_bytes.as_ref(), &parsed_trackers).unwrap();
        let generated_parsed = torrent_from_bytes(generated_torrent.as_ref()).unwrap();
        assert_eq!(parsed.info_hash, generated_parsed.info_hash);
        assert_eq!(parsed.info, generated_parsed.info);
        assert_eq!(parsed_trackers, get_trackers(&generated_parsed));
    }
}

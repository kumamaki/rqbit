mod announcer;
mod protocol;
mod redact;
#[cfg(feature = "default-http-client")]
mod reqwest_client;
mod tracker_comms_http;
mod tracker_comms_udp;
mod types;

pub use announcer::TorrentTrackers;
pub use redact::RedactedTrackerUrl;
#[cfg(feature = "default-http-client")]
pub use reqwest_client::ReqwestHttpClient;
pub use tracker_comms_http::{
    MAX_HTTP_RESPONSE_BYTES, MAX_PEERS_PER_RESPONSE, MAX_TRACKER_ID_LEN, MAX_TRACKER_TEXT_BYTES,
};
pub use tracker_comms_udp::{UdpTrackerClient, UdpTrackerError};
pub use types::{
    ReannounceResult, STOPPED_ANNOUNCE_TIMEOUT, SetTrackersError, StoppedAnnounces,
    TorrentStatsProvider, TrackerCommsParams, TrackerCommsStats, TrackerFailureReason,
    TrackerOrigin, TrackerState, TrackerStatus, UNKNOWN_LEFT_BYTES,
};

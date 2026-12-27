use std::io;

use bytes::Bytes;

use crate::network::BoxFuture;

/// HTTP response returned by an injected [`HttpClient`].
#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Bytes,
}

impl HttpResponse {
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Custom HTTP(S) client usable as `Arc<dyn HttpClient>`.
///
/// Used by `librqbit` for HTTP(S) tracker announces, `.torrent` URL downloads,
/// and IP blocklist/allowlist downloads. Implementations own TLS, redirects,
/// timeouts, and address-policy enforcement.
pub trait HttpClient: std::fmt::Debug + Send + Sync + 'static {
    fn get<'a>(&'a self, url: &'a str) -> BoxFuture<'a, io::Result<HttpResponse>>;
}

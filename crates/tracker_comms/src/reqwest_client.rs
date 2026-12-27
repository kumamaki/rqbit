use std::io;

use url::Url;

use crate::tracker_comms_http::MAX_HTTP_RESPONSE_BYTES;
use librqbit_core::http::HttpClient;

const MAX_HTTP_REDIRECTS: usize = 10;

/// Default `reqwest`-backed [`HttpClient`] implementation used when callers do
/// not supply their own HTTP stack. Follows redirects hop-by-hop so `reqwest`
/// 0.13 preserves `Proxy-Authorization` across cross-host plain-HTTP redirects
/// when the inner client is built with `redirect::Policy::none()`.
#[derive(Clone, Debug)]
pub struct ReqwestHttpClient(reqwest::Client);

impl ReqwestHttpClient {
    pub fn new(client: reqwest::Client) -> Self {
        Self(client)
    }

    pub fn via_proxy(proxy_url: &str) -> anyhow::Result<Self> {
        let proxy = reqwest::Proxy::all(proxy_url)?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .proxy(proxy)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self(client))
    }

    fn map_reqwest_error(error: reqwest::Error) -> io::Error {
        let kind = if error.is_timeout() {
            io::ErrorKind::TimedOut
        } else if error.is_connect() {
            io::ErrorKind::ConnectionRefused
        } else {
            io::ErrorKind::Other
        };
        io::Error::new(kind, error.without_url())
    }

    async fn get_following_redirects(&self, mut url: Url) -> io::Result<reqwest::Response> {
        for _ in 0..=MAX_HTTP_REDIRECTS {
            let response = self
                .0
                .get(url.clone())
                .send()
                .await
                .map_err(Self::map_reqwest_error)?;
            let is_redirect = matches!(
                response.status(),
                reqwest::StatusCode::MOVED_PERMANENTLY
                    | reqwest::StatusCode::FOUND
                    | reqwest::StatusCode::SEE_OTHER
                    | reqwest::StatusCode::TEMPORARY_REDIRECT
                    | reqwest::StatusCode::PERMANENT_REDIRECT
            );
            if !is_redirect {
                return Ok(response);
            }
            let Some(location) = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|value| value.to_str().ok())
            else {
                return Ok(response);
            };
            let next = url
                .join(location)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid redirect URL"))?;
            if !matches!(next.scheme(), "http" | "https") {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unsupported redirect scheme",
                ));
            }
            url = next;
        }
        Err(io::Error::other(format!(
            "too many redirects (limit {MAX_HTTP_REDIRECTS})"
        )))
    }
}

impl HttpClient for ReqwestHttpClient {
    fn get<'a>(
        &'a self,
        url: &'a str,
    ) -> librqbit_core::network::BoxFuture<'a, io::Result<librqbit_core::http::HttpResponse>> {
        Box::pin(async move {
            let parsed = Url::parse(url)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid URL"))?;
            let mut response = self.get_following_redirects(parsed).await?;
            let status = response.status().as_u16();
            if response
                .content_length()
                .is_some_and(|len| len > MAX_HTTP_RESPONSE_BYTES as u64)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "response body exceeded maximum allowed size",
                ));
            }
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(Self::map_reqwest_error)? {
                if body.len().saturating_add(chunk.len()) > MAX_HTTP_RESPONSE_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "response body exceeded maximum allowed size",
                    ));
                }
                body.extend_from_slice(&chunk);
            }
            Ok(librqbit_core::http::HttpResponse {
                status,
                body: body.into(),
            })
        })
    }
}

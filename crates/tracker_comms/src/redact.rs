use std::collections::HashSet;
use std::fmt;

use url::Url;

use crate::tracker_comms_http::sanitize_tracker_text;

const GENERIC_PATH_SEGMENTS: &[&str] = &[
    "announce",
    "announce.php",
    "scrape",
    "scrape.php",
    "tracker",
    "torrent",
    "bt",
    "api",
    "v1",
    "v2",
];

/// Display/Debug wrapper that prints only `scheme://host[:port]` so tracker
/// paths, query strings, and userinfo (passkeys) never reach logs, spans,
/// errors, or `Debug` output.
#[derive(Clone, Copy)]
pub struct RedactedTrackerUrl<'a>(pub &'a Url);

impl fmt::Display for RedactedTrackerUrl<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://", self.0.scheme())?;
        match self.0.host_str() {
            Some(host) => write!(f, "{host}")?,
            None => write!(f, "<no-host>")?,
        }
        if let Some(port) = self.0.port() {
            write!(f, ":{port}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for RedactedTrackerUrl<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

fn is_generic_path_segment(segment: &str) -> bool {
    segment.len() < 4
        || GENERIC_PATH_SEGMENTS
            .iter()
            .any(|generic| segment.eq_ignore_ascii_case(generic))
}

fn collect_sensitive_tokens(url: &Url) -> Vec<String> {
    let mut unique = HashSet::new();

    let mut push_token = |raw: &str, min_len: usize| {
        if raw.len() >= min_len {
            unique.insert(raw.to_owned());
        }
        if let Ok(decoded) = urlencoding::decode(raw)
            && decoded.len() >= min_len
        {
            unique.insert(decoded.into_owned());
        }
    };

    if let Some(password) = url.password() {
        push_token(password, 1);
    }
    if !url.username().is_empty() {
        push_token(url.username(), 3);
    }

    if let Some(segments) = url.path_segments() {
        for segment in segments {
            if !is_generic_path_segment(segment) {
                push_token(segment, 4);
            }
        }
    }

    for (_, value) in url.query_pairs() {
        if value.len() >= 4 {
            unique.insert(value.into_owned());
        }
    }
    if let Some(raw_query) = url.query() {
        for pair in raw_query.split('&') {
            if let Some((_, raw_value)) = pair.split_once('=')
                && raw_value.len() >= 4
            {
                unique.insert(raw_value.to_owned());
            }
        }
    }

    // Replace longest tokens first so a short token cannot partially match inside a longer one.
    let mut tokens: Vec<String> = unique.into_iter().collect();
    tokens.sort_unstable_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    tokens
}

/// Strips any sensitive path segment, query value, or userinfo belonging to
/// `url` across the full message text, then trims and truncates to
/// `MAX_TRACKER_TEXT_BYTES` on a UTF-8 boundary.
///
/// Redacting before truncating ensures a passkey straddling byte 512 cannot
/// leave a partial prefix in the stored message.
pub(crate) fn redact_tracker_message(url: &Url, raw: &[u8]) -> String {
    let mut text = String::from_utf8_lossy(raw).into_owned();
    if text.trim().is_empty() {
        return String::new();
    }
    for token in collect_sensitive_tokens(url) {
        if text.contains(&token) {
            text = text.replace(&token, "[redacted]");
        }
    }
    sanitize_tracker_text(text.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacted_url_keeps_only_scheme_host_and_port() {
        let url: Url =
            "https://alice:hunter2@tracker.example:8443/secret-key/announce?passkey=abc12345"
                .parse()
                .unwrap();
        assert_eq!(
            format!("{}", RedactedTrackerUrl(&url)),
            "https://tracker.example:8443"
        );
        assert_eq!(
            format!("{:?}", RedactedTrackerUrl(&url)),
            "https://tracker.example:8443"
        );
    }

    #[test]
    fn redact_tracker_message_strips_echoed_passkeys_and_keeps_common_words() {
        let url: Url =
            "http://alice:SECRET_PW@tracker.example/SECRET_SEG/announce?passkey=SECRET_KEY&v=1"
                .parse()
                .unwrap();
        let raw =
            b"announce failed: invalid passkey SECRET_KEY in SECRET_SEG for alice / SECRET_PW (v=1)";
        let redacted = redact_tracker_message(&url, raw);
        assert!(redacted.contains("announce failed"));
        assert!(redacted.contains("invalid passkey [redacted]"));
        assert!(!redacted.contains("SECRET_KEY"));
        assert!(!redacted.contains("SECRET_SEG"));
        assert!(!redacted.contains("SECRET_PW"));
        assert!(!redacted.contains("alice"));
    }

    #[test]
    fn redact_tracker_message_strips_passkey_straddling_truncation_boundary() {
        let url: Url = "http://tracker.example/announce?passkey=BOUNDARY_PASSKEY_987654"
            .parse()
            .unwrap();
        let prefix = "a".repeat(crate::MAX_TRACKER_TEXT_BYTES - 8);
        let raw = format!("{prefix}BOUNDARY_PASSKEY_987654 trailing");
        let redacted = redact_tracker_message(&url, raw.as_bytes());
        assert!(redacted.len() <= crate::MAX_TRACKER_TEXT_BYTES);
        assert!(
            !redacted.contains("BOUNDARY"),
            "passkey prefix leaked across byte-512 cut: {redacted}"
        );
    }
}

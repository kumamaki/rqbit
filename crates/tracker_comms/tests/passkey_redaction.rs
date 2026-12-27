use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use librqbit_core::hash_id::Id20;
use librqbit_core::http::{HttpClient, HttpResponse};
use librqbit_core::network::{BoxAsyncStream, BoxFuture, Network, UdpError, UdpSocket};
use librqbit_tracker_comms::{
    MAX_TRACKER_TEXT_BYTES, RedactedTrackerUrl, TorrentTrackers, TrackerCommsParams,
    TrackerFailureReason, TrackerState, UdpTrackerClient,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use url::Url;

#[derive(Clone, Default)]
struct SharedBuf(Arc<Mutex<Vec<u8>>>);

impl io::Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
struct AdversarialHttpClient;

impl HttpClient for AdversarialHttpClient {
    fn get<'a>(&'a self, url: &'a str) -> BoxFuture<'a, io::Result<HttpResponse>> {
        let parsed = Url::parse(url).unwrap();
        let host = parsed.host_str().unwrap_or_default().to_owned();
        let leaked_err = format!("simulated client failure for full url {url}");
        Box::pin(async move {
            match host.as_str() {
                "err.example" => Err(io::Error::new(io::ErrorKind::ConnectionRefused, leaked_err)),
                "status.example" => Ok(HttpResponse {
                    status: 403,
                    body: Bytes::from_static(b"forbidden"),
                }),
                "corrupt.example" => Ok(HttpResponse {
                    status: 200,
                    body: Bytes::from_static(b"invalid-bencode"),
                }),
                "echo-refuse.example" => {
                    let msg = "announce failed: invalid passkey SECRET_HTTP_QUERY in SECRET_HTTP_PATH for user SECRET_HTTP_PASS";
                    let body = format!("d14:failure reason{}:{msg}e", msg.len());
                    Ok(HttpResponse {
                        status: 200,
                        body: body.into_bytes().into(),
                    })
                }
                "echo-warn.example" => {
                    let msg = "warning for announce passkey SECRET_HTTP_QUERY / SECRET_HTTP_PATH / SECRET_HTTP_PASS";
                    let body = format!(
                        "d8:intervali60e5:peers0:15:warning message{}:{msg}e",
                        msg.len()
                    );
                    Ok(HttpResponse {
                        status: 200,
                        body: body.into_bytes().into(),
                    })
                }
                "echo-boundary.example" => {
                    let pad = "p".repeat(MAX_TRACKER_TEXT_BYTES - 8);
                    let msg = format!("{pad}SECRET_HTTP_QUERY trailing");
                    let body = format!("d14:failure reason{}:{msg}e", msg.len());
                    Ok(HttpResponse {
                        status: 200,
                        body: body.into_bytes().into(),
                    })
                }
                _ => Err(io::Error::new(io::ErrorKind::ConnectionRefused, leaked_err)),
            }
        })
    }
}

#[derive(Debug)]
struct EchoingUdpNetwork;

struct EchoingUdpSocket {
    incoming_tx: mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>,
    incoming_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>>,
}

impl UdpSocket for EchoingUdpSocket {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
    }

    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> BoxFuture<'a, Result<usize, UdpError>> {
        Box::pin(async move {
            if buf.len() < 16 {
                return Ok(buf.len());
            }
            let action = u32::from_be_bytes(buf[8..12].try_into().unwrap());
            let tid = &buf[12..16];
            match action {
                0 => {
                    let mut reply = Vec::with_capacity(16);
                    reply.extend_from_slice(&0u32.to_be_bytes());
                    reply.extend_from_slice(tid);
                    reply.extend_from_slice(&0x1122_3344_5566_7788u64.to_be_bytes());
                    let _ = self.incoming_tx.send((reply, target));
                }
                1 => {
                    let msg = if target.ip()
                        == std::net::IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10))
                    {
                        let pad = "u".repeat(MAX_TRACKER_TEXT_BYTES - 8);
                        format!("{pad}SECRET_UDP_QUERY trailing").into_bytes()
                    } else {
                        b"announce rejected: invalid passkey SECRET_UDP_QUERY at SECRET_UDP_PATH for SECRET_UDP_PASS".to_vec()
                    };
                    let mut reply = Vec::with_capacity(8 + msg.len());
                    reply.extend_from_slice(&3u32.to_be_bytes()); // ACTION_ERROR
                    reply.extend_from_slice(tid);
                    reply.extend_from_slice(&msg);
                    let _ = self.incoming_tx.send((reply, target));
                }
                _ => {}
            }
            Ok(buf.len())
        })
    }

    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<(usize, SocketAddr), UdpError>> {
        Box::pin(async move {
            let mut rx = self.incoming_rx.lock().await;
            match rx.recv().await {
                Some((data, addr)) => {
                    let n = data.len().min(buf.len());
                    buf[..n].copy_from_slice(&data[..n]);
                    Ok((n, addr))
                }
                None => Err(UdpError::Closed),
            }
        })
    }
}

impl Network for EchoingUdpNetwork {
    fn connect_tcp(&self, _addr: SocketAddr) -> BoxFuture<'_, io::Result<BoxAsyncStream>> {
        Box::pin(async { Err(io::Error::new(io::ErrorKind::Unsupported, "no tcp")) })
    }

    fn bind_udp(&self) -> BoxFuture<'_, io::Result<Arc<dyn UdpSocket>>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let sock = Arc::new(EchoingUdpSocket {
            incoming_tx: tx,
            incoming_rx: tokio::sync::Mutex::new(rx),
        });
        Box::pin(async move { Ok(sock as Arc<dyn UdpSocket>) })
    }

    fn resolve<'a>(
        &'a self,
        host: &'a str,
        port: u16,
    ) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>> {
        let host = host.to_owned();
        Box::pin(async move {
            if host == "udp-echo.example" {
                Ok(vec![SocketAddr::from((
                    Ipv4Addr::new(198, 51, 100, 9),
                    port,
                ))])
            } else if host == "udp-boundary.example" {
                Ok(vec![SocketAddr::from((
                    Ipv4Addr::new(198, 51, 100, 10),
                    port,
                ))])
            } else {
                Err(io::Error::new(io::ErrorKind::NotFound, "no dns"))
            }
        })
    }

    fn supports_ipv6(&self) -> bool {
        false
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_passkeys_never_leak_in_logs_spans_errors_messages_or_debug() {
    let buf = SharedBuf::default();
    let make_writer = {
        let buf = buf.clone();
        move || buf.clone()
    };
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(make_writer)
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("set global tracing subscriber");

    let token = CancellationToken::new();
    let udp_client = UdpTrackerClient::new_with_network(token.clone(), Arc::new(EchoingUdpNetwork))
        .await
        .unwrap();

    let urls: Vec<Url> = [
        "http://user:SECRET_HTTP_PASS@err.example:8080/SECRET_HTTP_PATH/announce?passkey=SECRET_HTTP_QUERY",
        "http://user:SECRET_HTTP_PASS@status.example:8080/SECRET_HTTP_PATH/announce?passkey=SECRET_HTTP_QUERY",
        "http://user:SECRET_HTTP_PASS@corrupt.example:8080/SECRET_HTTP_PATH/announce?passkey=SECRET_HTTP_QUERY",
        "http://user:SECRET_HTTP_PASS@echo-refuse.example:8080/SECRET_HTTP_PATH/announce?passkey=SECRET_HTTP_QUERY",
        "http://user:SECRET_HTTP_PASS@echo-warn.example:8080/SECRET_HTTP_PATH/announce?passkey=SECRET_HTTP_QUERY",
        "http://user:SECRET_HTTP_PASS@echo-boundary.example:8080/SECRET_HTTP_PATH/announce?passkey=SECRET_HTTP_QUERY",
        "udp://user:SECRET_UDP_PASS@udp-echo.example:6969/SECRET_UDP_PATH/announce?auth=SECRET_UDP_QUERY",
        "udp://user:SECRET_UDP_PASS@udp-boundary.example:6969/SECRET_UDP_PATH/announce?auth=SECRET_UDP_QUERY",
        "udp://user:SECRET_UDP_PASS@udp-miss.example:6969/SECRET_UDP_PATH?auth=SECRET_UDP_QUERY",
        "wss://user:SECRET_BAD_PASS@bad.example/SECRET_BAD_PATH?k=SECRET_BAD_QUERY",
    ]
    .into_iter()
    .map(|u| u.parse().unwrap())
    .collect();

    let trackers = TorrentTrackers::new(
        urls.clone(),
        Vec::new(),
        TrackerCommsParams {
            info_hash: Id20::default(),
            peer_id: Id20::default(),
            stats: Box::new(()),
            force_interval: None,
            announce_port: 6881,
            http_client: Arc::new(AdversarialHttpClient),
            udp_client,
            session_cancel: token.clone(),
            enabled: true,
            is_private: false,
        },
    );
    let redacted_fmt = format!("{:?}", RedactedTrackerUrl(&urls[0]));

    let _stream = trackers.start();
    let statuses = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let s = trackers.statuses();
            if s.iter()
                .all(|e| !matches!(e.state, TrackerState::Waiting | TrackerState::Announcing))
            {
                return s;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all trackers should settle");

    let statuses_debug = format!("{statuses:?}");
    let _ = trackers.stop(None);
    token.cancel();

    // Verify echoing HTTP and UDP trackers stored readable messages with secrets stripped.
    let http_refuse_msg = match &statuses[3].state {
        TrackerState::Failing {
            reason: TrackerFailureReason::Refused { message },
        } => message.as_str(),
        other => panic!("expected HTTP Refused, got {other:?}"),
    };
    assert!(http_refuse_msg.contains("announce failed: invalid passkey [redacted]"));

    let http_warn_msg = match &statuses[4].state {
        TrackerState::Working {
            warning: Some(warning),
        } => warning.as_str(),
        other => panic!("expected HTTP Working with warning, got {other:?}"),
    };
    assert!(http_warn_msg.contains("warning for announce passkey [redacted]"));

    let http_boundary_msg = match &statuses[5].state {
        TrackerState::Failing {
            reason: TrackerFailureReason::Refused { message },
        } => message.as_str(),
        other => panic!("expected HTTP boundary Refused, got {other:?}"),
    };
    assert!(http_boundary_msg.len() <= MAX_TRACKER_TEXT_BYTES);
    assert!(
        !http_boundary_msg.contains("SECRET_H"),
        "HTTP passkey prefix leaked across byte-512 cut: {http_boundary_msg}"
    );

    let udp_refuse_msg = match &statuses[6].state {
        TrackerState::Failing {
            reason: TrackerFailureReason::Refused { message },
        } => message.as_str(),
        other => panic!("expected UDP Refused, got {other:?}"),
    };
    assert!(udp_refuse_msg.contains("announce rejected: invalid passkey [redacted]"));

    let udp_boundary_msg = match &statuses[7].state {
        TrackerState::Failing {
            reason: TrackerFailureReason::Refused { message },
        } => message.as_str(),
        other => panic!("expected UDP boundary Refused, got {other:?}"),
    };
    assert!(udp_boundary_msg.len() <= MAX_TRACKER_TEXT_BYTES);
    assert!(
        !udp_boundary_msg.contains("SECRET_U"),
        "UDP passkey prefix leaked across byte-512 cut: {udp_boundary_msg}"
    );

    let captured = String::from_utf8(buf.0.lock().clone()).unwrap();
    assert!(
        captured.contains("http://err.example:8080"),
        "expected redacted HTTP tracker host in captured logs; got:\n{captured}"
    );
    assert!(
        captured.contains("wss://bad.example"),
        "expected redacted unsupported scheme host in captured logs; got:\n{captured}"
    );
    assert_eq!(redacted_fmt, "http://err.example:8080");

    let secrets = [
        "SECRET_HTTP_PASS",
        "SECRET_HTTP_PATH",
        "SECRET_HTTP_QUERY",
        "SECRET_UDP_PASS",
        "SECRET_UDP_PATH",
        "SECRET_UDP_QUERY",
        "SECRET_BAD_PASS",
        "SECRET_BAD_PATH",
        "SECRET_BAD_QUERY",
    ];
    for secret in secrets {
        assert!(
            !captured.contains(secret),
            "passkey secret <{secret}> leaked in logs:\n{captured}"
        );
        assert!(
            !statuses_debug.contains(secret),
            "passkey secret <{secret}> leaked in TrackerStatus Debug"
        );
        assert!(
            !http_refuse_msg.contains(secret),
            "passkey secret <{secret}> leaked in HTTP failure message: {http_refuse_msg}"
        );
        assert!(
            !http_warn_msg.contains(secret),
            "passkey secret <{secret}> leaked in HTTP warning message: {http_warn_msg}"
        );
        assert!(
            !udp_refuse_msg.contains(secret),
            "passkey secret <{secret}> leaked in UDP failure message: {udp_refuse_msg}"
        );
    }
}

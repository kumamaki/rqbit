use std::{
    fmt, io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
};

use librqbit_core::network::{
    BoxAsyncStream, BoxFuture, Network, OutboundIpFilter, UdpError, UdpSocket as CustomUdpSocket,
};
use librqbit_dualstack_sockets::{BindOpts, UdpSocket as DualstackUdpSocket};
use tokio::net::TcpStream;

/// Direct OS network adapter that enforces an [`OutboundIpFilter`] before every
/// outbound TCP connect, UDP datagram send, and hostname lookup (all-or-nothing)
/// without blocking inbound `SessionOptions::listen` listeners.
pub(crate) struct FilteredOsNetwork {
    filter: OutboundIpFilter,
    ipv4_only: bool,
}

impl fmt::Debug for FilteredOsNetwork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilteredOsNetwork")
            .field("ipv4_only", &self.ipv4_only)
            .finish_non_exhaustive()
    }
}

impl FilteredOsNetwork {
    pub(crate) fn new(filter: OutboundIpFilter, ipv4_only: bool) -> Self {
        Self { filter, ipv4_only }
    }

    fn check_ip(&self, ip: IpAddr, context: &str) -> io::Result<()> {
        if (self.filter)(ip) {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("blocked outbound {context} to {ip}"),
            ))
        }
    }
}

struct FilteredUdpSocket {
    inner: DualstackUdpSocket,
    filter: OutboundIpFilter,
}

impl CustomUdpSocket for FilteredUdpSocket {
    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> BoxFuture<'a, Result<usize, UdpError>> {
        Box::pin(async move {
            if !(self.filter)(target.ip()) {
                return Err(UdpError::Datagram(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("blocked outbound UDP send to {target}"),
                )));
            }
            self.inner
                .send_to(buf, target)
                .await
                .map_err(UdpError::Datagram)
        })
    }

    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, Result<(usize, SocketAddr), UdpError>> {
        Box::pin(async move { self.inner.recv_from(buf).await.map_err(UdpError::Datagram) })
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.inner.bind_addr())
    }
}

impl Network for FilteredOsNetwork {
    fn connect_tcp(&self, addr: SocketAddr) -> BoxFuture<'_, io::Result<BoxAsyncStream>> {
        Box::pin(async move {
            self.check_ip(addr.ip(), "TCP dial")?;
            let stream = TcpStream::connect(addr).await?;
            Ok(Box::new(stream) as BoxAsyncStream)
        })
    }

    fn bind_udp(&self) -> BoxFuture<'_, io::Result<Arc<dyn CustomUdpSocket>>> {
        Box::pin(async move {
            let bind_addr = if self.ipv4_only {
                SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
            } else {
                SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0))
            };
            let socket = DualstackUdpSocket::bind_udp(
                bind_addr,
                BindOpts {
                    request_dualstack: !self.ipv4_only,
                    reuseport: false,
                    device: None,
                },
            )
            .or_else(|_| {
                DualstackUdpSocket::bind_udp(
                    SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
                    BindOpts {
                        request_dualstack: false,
                        reuseport: false,
                        device: None,
                    },
                )
            })
            .map_err(|error| io::Error::other(error.to_string()))?;
            let wrapped: Arc<dyn CustomUdpSocket> = Arc::new(FilteredUdpSocket {
                inner: socket,
                filter: Arc::clone(&self.filter),
            });
            Ok(wrapped)
        })
    }

    fn resolve<'a>(
        &'a self,
        host: &'a str,
        port: u16,
    ) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>> {
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
                .await?
                .filter(|addr| !self.ipv4_only || addr.is_ipv4())
                .collect();
            for addr in &addrs {
                self.check_ip(addr.ip(), "DNS resolution")?;
            }
            Ok(addrs)
        })
    }

    fn supports_ipv6(&self) -> bool {
        !self.ipv4_only
    }
}

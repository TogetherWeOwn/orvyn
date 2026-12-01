//! Workers connector for direct TLS or SOCKS5 with verified origin TLS.

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::num::NonZeroU16;
use std::pin::{pin, Pin};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::future::{select, Either};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use worker::{Delay, SecureTransport, Socket};

use crate::nntp::{self, Credentials, Limits, Request, Response};
#[cfg(feature = "socks5")]
pub use crate::socks5::Tls13Cipher;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("invalid Workers socket endpoint")]
    Endpoint,
    #[error("Workers operation timeout must be between 1 millisecond and 1 hour")]
    Timeout,
    #[error("Workers socket failed to open")]
    Socket,
    #[error(transparent)]
    Nntp(#[from] nntp::Error),
    #[cfg(feature = "socks5")]
    #[error(transparent)]
    Proxy(#[from] crate::socks5::Error),
}

#[derive(Debug)]
pub struct Endpoint {
    host: String,
    port: u16,
}

impl Endpoint {
    /// Accepts a DNS hostname or an IP address and a nonzero port.
    pub fn new(host: impl Into<String>, port: u16) -> Result<Self, Error> {
        let host = host.into();
        let host = host.strip_suffix('.').unwrap_or(&host);
        let valid_dns = host.len() <= 253
            && host.split('.').all(|label| {
                let bytes = label.as_bytes();
                bytes.len() <= 63
                    && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
                    && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
                    && bytes
                        .iter()
                        .all(|&b| b.is_ascii_alphanumeric() || b == b'-')
            });
        if port == 0 || (!valid_dns && host.parse::<IpAddr>().is_err()) {
            return Err(Error::Endpoint);
        }
        Ok(Self {
            host: host.to_owned(),
            port,
        })
    }
}

#[derive(Debug)]
pub enum Route {
    DirectTls,
    #[cfg(feature = "socks5")]
    Socks5 {
        proxy: Endpoint,
        credentials: Option<crate::ProxyCredentials>,
    },
    #[cfg(feature = "socks5")]
    VerifiedTls13 {
        cipher: Tls13Cipher,
        proxy: Option<(Endpoint, Option<crate::ProxyCredentials>)>,
    },
}

/// Share one limiter across clients of the same server within the isolate.
/// A permit covers dialing, the active session, and runtime socket close.
pub struct ConnectionLimit {
    slots: Arc<Semaphore>,
    capacity: usize,
    cap: usize,
    peak: Cell<usize>,
}

impl ConnectionLimit {
    pub fn new(max: NonZeroU16) -> Self {
        let capacity = usize::from(max.get());
        Self {
            slots: Arc::new(Semaphore::new(capacity)),
            capacity,
            cap: capacity,
            peak: Cell::new(0),
        }
    }

    /// Restrict this caller while sharing the same pool with other callers.
    pub fn capped(&self, max: NonZeroU16) -> Self {
        Self {
            slots: self.slots.clone(),
            capacity: self.capacity,
            cap: self.cap.min(usize::from(max.get())),
            peak: Cell::new(0),
        }
    }

    /// Highest shared occupancy seen when this caller acquired a socket permit.
    pub fn peak(&self) -> usize {
        self.peak.get()
    }

    pub fn occupancy(&self) -> usize {
        self.capacity - self.slots.available_permits()
    }

    pub fn maximum(&self) -> usize {
        self.cap
    }

    fn acquire(&self) -> Result<OwnedSemaphorePermit, nntp::Error> {
        let in_use = self.occupancy();
        if in_use >= self.cap {
            return Err(nntp::Error::LocalConnectionLimit);
        }
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| nntp::Error::LocalConnectionLimit)?;
        self.peak.set(self.peak.get().max(in_use + 1));
        Ok(permit)
    }
}

/// NNTP client with an overall deadline for opening and for each batch.
pub struct Client {
    client: nntp::Client<Box<dyn Stream>>,
    timeout: Duration,
}

impl Client {
    pub async fn connect(
        origin: &Endpoint,
        route: &Route,
        credentials: Option<&Credentials>,
        connections: &ConnectionLimit,
        limits: Limits,
        timeout: Duration,
    ) -> Result<Self, Error> {
        if !(Duration::from_millis(1)..=Duration::from_secs(3600)).contains(&timeout) {
            return Err(Error::Timeout);
        }

        let client = within(timeout, async {
            let stream: Box<dyn Stream> = match route {
                Route::DirectTls => Box::new(open(origin, SecureTransport::On, connections).await?),
                #[cfg(feature = "socks5")]
                Route::Socks5 { proxy, credentials } => {
                    let target = crate::socks5::Origin::for_tls(&origin.host, origin.port)?;
                    let config = crate::socks5::tls_config()?;
                    let socket = open(proxy, SecureTransport::Off, connections).await?;
                    Box::new(
                        crate::socks5::connect(socket, target, credentials.as_ref(), config)
                            .await?,
                    )
                }
                #[cfg(feature = "socks5")]
                Route::VerifiedTls13 { cipher, proxy } => {
                    let target = crate::socks5::Origin::new(&origin.host, origin.port)?;
                    let config = crate::socks5::tls_config_for(Some(*cipher))?;
                    let socket = open(
                        proxy.as_ref().map_or(origin, |(endpoint, _)| endpoint),
                        SecureTransport::Off,
                        connections,
                    )
                    .await?;
                    Box::new(match proxy {
                        Some((_, credentials)) => {
                            crate::socks5::connect(socket, target, credentials.as_ref(), config)
                                .await?
                        }
                        None => crate::socks5::secure(socket, target, config).await?,
                    })
                }
            };
            Ok::<_, Error>(nntp::Client::connect(stream, credentials, limits).await?)
        })
        .await?;
        Ok(Self { client, timeout })
    }

    pub async fn pipeline(
        &mut self,
        requests: &[Request<'_>],
    ) -> Result<Vec<Result<Response, nntp::Error>>, nntp::Error> {
        within(self.timeout, self.client.pipeline(requests)).await
    }

    pub async fn pipeline_into(
        &mut self,
        requests: &[Request<'_>],
        replies: &mut Vec<Result<Response, nntp::Error>>,
    ) -> Result<(), nntp::Error> {
        within(self.timeout, self.client.pipeline_into(requests, replies)).await
    }

    pub async fn quit(self) -> Result<(), nntp::Error> {
        within(self.timeout, self.client.quit()).await
    }
}

async fn within<T, E: From<nntp::Error>>(
    timeout: Duration,
    operation: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    match select(pin!(operation), pin!(Delay::from(timeout))).await {
        Either::Left((result, _)) => result,
        Either::Right(_) => Err(nntp::Error::Timeout.into()),
    }
}

async fn open(
    endpoint: &Endpoint,
    security: SecureTransport,
    limit: &ConnectionLimit,
) -> Result<OwnedSocket, Error> {
    let permit = limit.acquire()?;
    let socket = Socket::builder()
        .secure_transport(security)
        .connect(endpoint.host.as_str(), endpoint.port)
        .map_err(|_| Error::Socket)?;
    let socket = OwnedSocket(Some((socket, permit)));
    socket
        .0
        .as_ref()
        .unwrap()
        .0
        .opened()
        .await
        .map_err(|_| Error::Socket)?;
    Ok(socket)
}

/// Tunnel to a caller-validated address and verify TLS against the original HTTPS host.
#[cfg(feature = "socks5")]
pub async fn proxied_https_stream(
    host: &str,
    port: u16,
    address: IpAddr,
    proxy: &Endpoint,
    credentials: Option<&crate::ProxyCredentials>,
) -> Result<impl AsyncRead + AsyncWrite + Unpin + use<>, Error> {
    let target = crate::socks5::Origin::for_tls(host, port)?;
    let limit = ConnectionLimit::new(NonZeroU16::MIN);
    let socket = open(proxy, SecureTransport::Off, &limit).await?;
    Ok(crate::socks5::connect_https(socket, target, address, credentials).await?)
}

trait Stream: AsyncRead + AsyncWrite + Unpin {}
impl<T: AsyncRead + AsyncWrite + Unpin> Stream for T {}

struct OwnedSocket(Option<(Socket, OwnedSemaphorePermit)>);

impl OwnedSocket {
    fn io(&mut self) -> Pin<&mut Socket> {
        Pin::new(&mut self.0.as_mut().unwrap().0)
    }
}

impl Drop for OwnedSocket {
    fn drop(&mut self) {
        if let Some((mut socket, permit)) = self.0.take() {
            worker::wasm_bindgen_futures::spawn_local(async move {
                if socket.close().await.is_err() {
                    let _ = socket.closed().await;
                }
                drop(permit);
            });
        }
    }
}

impl AsyncRead for OwnedSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.io().poll_read(cx, buf)
    }
}

impl AsyncWrite for OwnedSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.io().poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io().poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io().poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasm_bindgen_test::wasm_bindgen_test;

    #[wasm_bindgen_test]
    fn endpoint_and_isolate_connection_limit() {
        assert!(Endpoint::new("origin.test", 0).is_err());
        assert!(Endpoint::new("origin.test:563", 563).is_err());
        assert!(Endpoint::new("https://origin.test", 563).is_err());
        assert_eq!(
            Endpoint::new("origin.test.", 563).unwrap().host,
            "origin.test"
        );
        assert!(Endpoint::new("::1", 1080).is_ok());

        let limit = ConnectionLimit::new(NonZeroU16::MIN);
        let first = limit.acquire().unwrap();
        assert!(matches!(
            limit.acquire(),
            Err(nntp::Error::LocalConnectionLimit)
        ));
        drop(first);
        assert!(limit.acquire().is_ok());
    }

    #[wasm_bindgen_test]
    fn capped_callers_share_open_connections() {
        let limit = ConnectionLimit::new(NonZeroU16::new(4).unwrap());
        let one = limit.capped(NonZeroU16::MIN);
        let another = limit.capped(NonZeroU16::new(2).unwrap());
        let first = limit.acquire().unwrap();
        assert!(one.acquire().is_err());
        assert_eq!(one.peak(), 0);
        let second = another.acquire().unwrap();
        assert_eq!(limit.peak(), 1);
        assert_eq!(another.peak(), 2);
        assert!(another.acquire().is_err());
        drop(first);
        assert!(one.acquire().is_err());
        drop(second);
        assert!(one.acquire().is_ok());
        assert_eq!(one.peak(), 1);
        assert_eq!(another.peak(), 2);
    }
}

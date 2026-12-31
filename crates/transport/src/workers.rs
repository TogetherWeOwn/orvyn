use std::cell::Cell;
#[cfg(feature = "socks5")]
use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::num::NonZeroU16;
use std::pin::{pin, Pin};
#[cfg(feature = "socks5")]
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::future::{select, Either};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use worker::js_sys::{self, ArrayBuffer, Reflect, Uint8Array};
use worker::wasm_bindgen::{JsCast, JsValue};
use worker::wasm_bindgen_futures::JsFuture;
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

#[derive(Clone, Debug, PartialEq, Eq)]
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
    byob_reads: bool,
    #[cfg(feature = "socks5")]
    socks_fallback: Rc<RefCell<Option<(Endpoint, Endpoint)>>>,
}

impl ConnectionLimit {
    pub fn new(max: NonZeroU16) -> Self {
        let capacity = usize::from(max.get());
        Self {
            slots: Arc::new(Semaphore::new(capacity)),
            capacity,
            cap: capacity,
            peak: Cell::new(0),
            byob_reads: false,
            #[cfg(feature = "socks5")]
            socks_fallback: Rc::default(),
        }
    }

    /// Sockets opened under this limit read through a BYOB reader, which returns all
    /// buffered bytes up to [`SOCKET_READ`] per read instead of 4 KiB chunks.
    #[must_use]
    pub fn with_byob_reads(mut self, enabled: bool) -> Self {
        self.byob_reads = enabled;
        self
    }

    /// Restrict this caller while sharing the same pool with other callers.
    pub fn capped(&self, max: NonZeroU16) -> Self {
        Self {
            slots: self.slots.clone(),
            capacity: self.capacity,
            cap: self.cap.min(usize::from(max.get())),
            peak: Cell::new(0),
            byob_reads: self.byob_reads,
            #[cfg(feature = "socks5")]
            socks_fallback: self.socks_fallback.clone(),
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

    /// Wait for a closing socket to release capacity. Returns whether the caller waited.
    pub async fn wait_for_slot(
        &self,
        deadline: u64,
        poll_ms: u64,
        halted: &dyn Fn() -> bool,
    ) -> bool {
        let mut waited = false;
        while self.occupancy() >= self.cap && !halted() {
            let remaining = deadline.saturating_sub(worker::Date::now().as_millis());
            if remaining == 0 {
                break;
            }
            Delay::from(Duration::from_millis(poll_ms.min(remaining))).await;
            waited = true;
        }
        waited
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
                    Box::new(open_socks(origin, proxy, credentials.as_ref(), connections).await?)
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

#[cfg(feature = "socks5")]
async fn open_socks(
    origin: &Endpoint,
    proxy: &Endpoint,
    credentials: Option<&crate::ProxyCredentials>,
    limit: &ConnectionLimit,
) -> Result<impl Stream, Error> {
    let target = crate::socks5::Origin::for_tls(&origin.host, origin.port)?;
    let known_fallback = limit
        .socks_fallback
        .borrow()
        .as_ref()
        .is_some_and(|(host, relay)| host == origin && relay == proxy);
    let mut socket = open(proxy, SecureTransport::Off, limit).await?;
    if !known_fallback {
        match crate::socks5::connect_chacha(socket, &target, credentials).await? {
            Ok(stream) => return Ok(stream),
            Err(rejected) => {
                rejected.close().await;
                socket = open(proxy, SecureTransport::Off, limit).await?;
            }
        }
    }
    let config = crate::socks5::tls_config()?;
    let stream = crate::socks5::connect(socket, target, credentials, config).await?;
    if !known_fallback {
        *limit.socks_fallback.borrow_mut() = Some((origin.clone(), proxy.clone()));
    }
    Ok(stream)
}

async fn open(
    endpoint: &Endpoint,
    security: SecureTransport,
    limit: &ConnectionLimit,
) -> Result<OwnedSocket, Error> {
    let permit = limit.acquire()?;
    let (socket, reader) = if limit.byob_reads {
        let raw = connect(endpoint, security).map_err(|_| Error::Socket)?;
        let reader = raw
            .readable()
            .ok()
            .and_then(|stream| ByobReader::new(&stream, SOCKET_READ).ok());
        (Socket::from(raw), reader)
    } else {
        let socket = Socket::builder()
            .secure_transport(security)
            .connect(endpoint.host.as_str(), endpoint.port)
            .map_err(|_| Error::Socket)?;
        (socket, None)
    };
    let mut socket = OwnedSocket {
        socket: Some((socket, permit)),
        reader,
    };
    socket
        .io()
        .map_err(|_| Error::Socket)?
        .opened()
        .await
        .map_err(|_| Error::Socket)?;
    Ok(socket)
}

fn connect(
    endpoint: &Endpoint,
    security: SecureTransport,
) -> Result<worker::worker_sys::Socket, JsValue> {
    let address = js_sys::Object::new();
    Reflect::set(&address, &"hostname".into(), &endpoint.host.as_str().into())?;
    Reflect::set(&address, &"port".into(), &endpoint.port.into())?;
    let options = js_sys::Object::new();
    Reflect::set(&options, &"allowHalfOpen".into(), &false.into())?;
    let security = match security {
        SecureTransport::On => "on",
        SecureTransport::Off => "off",
        SecureTransport::StartTls => "starttls",
    };
    Reflect::set(&options, &"secureTransport".into(), &security.into())?;
    worker::worker_sys::connect(address.into(), options.into())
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

struct OwnedSocket {
    socket: Option<(Socket, OwnedSemaphorePermit)>,
    reader: Option<ByobReader>,
}

impl OwnedSocket {
    fn io(&mut self) -> io::Result<Pin<&mut Socket>> {
        let (socket, _) = self.socket.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        Ok(Pin::new(socket))
    }

    #[cfg(feature = "socks5")]
    async fn close(mut self) {
        drop(self.reader.take());
        if let Some((socket, _)) = &mut self.socket {
            close_socket(socket).await;
        }
        drop(self.socket.take());
    }
}

impl Drop for OwnedSocket {
    fn drop(&mut self) {
        if let Some((mut socket, permit)) = self.socket.take() {
            worker::wasm_bindgen_futures::spawn_local(async move {
                close_socket(&mut socket).await;
                drop(permit);
            });
        }
    }
}

/// Does not wait for `closed` when the close fails. That promise belongs to the request that
/// opened the socket, and this can run outside any request, where waiting for it throws.
async fn close_socket(socket: &mut Socket) {
    let _ = socket.close().await;
}

impl AsyncRead for OwnedSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.reader {
            Some(reader) => Pin::new(reader).poll_read(cx, buf),
            None => self.io()?.poll_read(cx, buf),
        }
    }
}

pub const SOCKET_READ: u32 = 64 * 1024;

/// Reads a byte stream through a BYOB reader into one reused buffer. The runtime's
/// default reader returns at most 4 KiB per read, so a large body costs hundreds of
/// promise round trips and copies per MiB. A BYOB read returns every byte already
/// buffered, up to the requested length.
pub struct ByobReader {
    reader: web_sys::ReadableStreamByobReader,
    chunk: u32,
    buffer: Option<ArrayBuffer>,
    pending: Option<JsFuture>,
    filled: Option<(Uint8Array, u32)>,
    done: bool,
}

impl ByobReader {
    /// Locks `stream` for reads of at most `chunk` bytes. Fails without locking it when
    /// the stream does not support BYOB reads.
    pub fn new(stream: &web_sys::ReadableStream, chunk: u32) -> Result<Self, JsValue> {
        let options = js_sys::Object::new();
        Reflect::set(&options, &"mode".into(), &"byob".into())?;
        let get_reader: js_sys::Function = Reflect::get(stream, &"getReader".into())?.dyn_into()?;
        let reader = get_reader.call1(stream, &options)?.unchecked_into();
        Ok(Self {
            reader,
            chunk: chunk.max(1),
            buffer: None,
            pending: None,
            filled: None,
            done: false,
        })
    }

    /// Fills `output` completely, failing with `UnexpectedEof` if the stream ends first.
    pub async fn read_exact(&mut self, output: &mut [u8]) -> io::Result<()> {
        let mut buf = ReadBuf::new(output);
        while buf.remaining() != 0 {
            let before = buf.filled().len();
            std::future::poll_fn(|cx| Pin::new(&mut *self).poll_read(cx, &mut buf)).await?;
            if buf.filled().len() == before {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        Ok(())
    }

    /// Whether the stream has ended with no further bytes. Otherwise one byte is consumed.
    pub async fn at_end(&mut self) -> io::Result<bool> {
        let mut byte = [0];
        let mut buf = ReadBuf::new(&mut byte);
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_read(cx, &mut buf)).await?;
        Ok(buf.filled().is_empty())
    }
}

fn js_error(error: JsValue) -> io::Error {
    io::Error::other(error.dyn_ref::<js_sys::Error>().map_or_else(
        || "stream read failed".to_owned(),
        |error| String::from(error.message()),
    ))
}

impl AsyncRead for ByobReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            if let Some((view, start)) = this.filled.take() {
                let room = u32::try_from(buf.remaining()).unwrap_or(u32::MAX);
                let end = view.length().min(start.saturating_add(room));
                let count = (end - start) as usize;
                view.subarray(start, end)
                    .copy_to(&mut buf.initialize_unfilled_to(count)[..count]);
                buf.advance(count);
                if end < view.length() {
                    this.filled = Some((view, end));
                } else {
                    this.buffer = Some(view.buffer());
                }
                return Poll::Ready(Ok(()));
            }
            if this.done || buf.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            let pending = match &mut this.pending {
                Some(pending) => pending,
                None => {
                    let buffer = this
                        .buffer
                        .take()
                        .unwrap_or_else(|| ArrayBuffer::new(this.chunk));
                    let length = this
                        .chunk
                        .min(u32::try_from(buf.remaining()).unwrap_or(u32::MAX));
                    let view = Uint8Array::new_with_byte_offset_and_length(&buffer, 0, length);
                    this.pending.insert(JsFuture::from(
                        this.reader.read_with_array_buffer_view(&view),
                    ))
                }
            };
            let result = match Pin::new(pending).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => result,
            };
            this.pending = None;
            let result = result.map_err(js_error)?;
            if Reflect::get(&result, &"done".into())
                .map_err(js_error)?
                .is_truthy()
            {
                this.done = true;
                return Poll::Ready(Ok(()));
            }
            let view: Uint8Array = Reflect::get(&result, &"value".into())
                .map_err(js_error)?
                .dyn_into()
                .map_err(js_error)?;
            if view.length() == 0 {
                this.buffer = Some(view.buffer());
            } else {
                this.filled = Some((view, 0));
            }
        }
    }
}

impl Drop for ByobReader {
    fn drop(&mut self) {
        if !self.done {
            drop(JsFuture::from(self.reader.cancel()));
        }
    }
}

/// Writes `frames` to a stream whose reader may stop, or may never come. A write lasts until the
/// reader takes the frame. When that takes longer than `patience`, the stream fails and the
/// remaining frames are dropped with `held`; otherwise `held` is dropped after the last frame.
pub async fn write_frames(
    writer: web_sys::WritableStreamDefaultWriter,
    frames: impl IntoIterator<Item = Vec<u8>>,
    held: impl Sized,
    patience: Duration,
) {
    let taken = async |step: js_sys::Promise| {
        matches!(
            select(JsFuture::from(step), pin!(Delay::from(patience))).await,
            Either::Left((Ok(_), _))
        )
    };
    for frame in frames {
        let chunk = Uint8Array::from(frame.as_slice());
        drop(frame);
        if !taken(writer.write_with_chunk(&chunk)).await {
            drop(JsFuture::from(writer.abort()));
            return;
        }
    }
    drop(held);
    taken(writer.close()).await;
}

impl AsyncWrite for OwnedSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.io()?.poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io()?.poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.io()?.poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasm_bindgen_test::wasm_bindgen_test;

    #[wasm_bindgen_test]
    async fn released_socket_reports_not_connected() {
        let mut socket = OwnedSocket {
            socket: None,
            reader: None,
        };
        let written = std::future::poll_fn(|cx| Pin::new(&mut socket).poll_write(cx, b"x")).await;
        assert_eq!(
            written.map_err(|error| error.kind()),
            Err(io::ErrorKind::NotConnected)
        );
    }

    /// Outside a request, a close can fail, and workerd throws when a promise that a request
    /// created is waited on. Such a throw ends the whole Wasm instance.
    #[wasm_bindgen_test]
    async fn dropped_socket_whose_close_fails_frees_its_connection() {
        let raw: worker::worker_sys::Socket = js_sys::Function::new_no_args(
            "return {
                readable: new ReadableStream(), writable: new WritableStream(),
                close: () => Promise.reject(new Error('outside a request')),
                closed: { then() { throw new Error('outside a request'); } },
            };",
        )
        .call0(&JsValue::NULL)
        .unwrap()
        .unchecked_into();
        let limit = ConnectionLimit::new(NonZeroU16::MIN);
        drop(OwnedSocket {
            socket: Some((Socket::from(raw), limit.acquire().unwrap())),
            reader: None,
        });
        Delay::from(Duration::from_millis(1)).await;
        assert!(limit.acquire().is_ok());
    }

    #[wasm_bindgen_test]
    async fn replacement_waits_for_the_only_socket_to_finish_closing() {
        let raw: worker::worker_sys::Socket = js_sys::Function::new_no_args(
            "return {
                readable: new ReadableStream(), writable: new WritableStream(),
                close: () => new Promise(resolve => setTimeout(resolve, 25)),
            };",
        )
        .call0(&JsValue::NULL)
        .unwrap()
        .unchecked_into();
        let limit = ConnectionLimit::new(NonZeroU16::MIN);
        drop(OwnedSocket {
            socket: Some((Socket::from(raw), limit.acquire().unwrap())),
            reader: None,
        });
        assert_eq!(
            limit.acquire().err(),
            Some(nntp::Error::LocalConnectionLimit)
        );
        let deadline = worker::Date::now().as_millis() + 1_000;
        assert!(limit.wait_for_slot(deadline, 5, &|| false).await);
        let replacement = limit.acquire().unwrap();
        let now = worker::Date::now().as_millis();
        assert!(!limit.wait_for_slot(now, 5, &|| false).await);
        assert!(!limit.wait_for_slot(now + 1_000, 5, &|| true).await);
        assert_eq!(limit.occupancy(), 1);
        drop(replacement);
    }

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
        assert!(
            limit
                .capped(NonZeroU16::MIN)
                .with_byob_reads(true)
                .byob_reads
        );
        let reading = limit.with_byob_reads(true);
        assert!(reading.capped(NonZeroU16::MIN).byob_reads);
    }

    fn stream(kind: &str, chunks: &[u32]) -> web_sys::ReadableStream {
        let body = format!(
            "globalThis.cancelled = 0; let next = 0; const sizes = {chunks:?};
            return new ReadableStream({{ {kind}
                pull(controller) {{
                    const size = sizes.shift();
                    if (size === undefined) {{
                        controller.close();
                        return controller.byobRequest?.respond(0);
                    }}
                    controller.enqueue(Uint8Array.from({{ length: size }}, () => next++ & 255));
                }},
                cancel() {{ globalThis.cancelled++; }},
            }});"
        );
        js_sys::Function::new_no_args(&body)
            .call0(&JsValue::NULL)
            .unwrap()
            .unchecked_into()
    }

    fn cancelled() -> f64 {
        Reflect::get(&js_sys::global(), &"cancelled".into())
            .unwrap()
            .as_f64()
            .unwrap()
    }

    fn numbered(range: std::ops::Range<usize>) -> Vec<u8> {
        range.map(|byte| byte as u8).collect()
    }

    #[wasm_bindgen_test]
    async fn byob_reads_split_and_join_chunks() {
        let mut reader = ByobReader::new(&stream("type: 'bytes',", &[7, 1, 300, 12]), 5).unwrap();
        let mut first = [0; 3];
        reader.read_exact(&mut first).await.unwrap();
        assert_eq!(first[..], numbered(0..3));
        let mut middle = vec![0; 310];
        reader.read_exact(&mut middle).await.unwrap();
        assert_eq!(middle, numbered(3..313));
        let mut rest = [0; 7];
        reader.read_exact(&mut rest).await.unwrap();
        assert_eq!(rest[..], numbered(313..320));
        assert!(reader.at_end().await.unwrap());
        assert!(reader.at_end().await.unwrap());
        drop(reader);
        assert_eq!(cancelled(), 0.0);
    }

    #[wasm_bindgen_test]
    async fn byob_reads_report_truncation_and_extra_bytes() {
        let mut reader = ByobReader::new(&stream("type: 'bytes',", &[4]), 64).unwrap();
        let mut long = [0; 5];
        assert_eq!(
            reader.read_exact(&mut long).await.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );

        let mut reader = ByobReader::new(&stream("type: 'bytes',", &[4, 4]), 64).unwrap();
        let mut part = [0; 4];
        reader.read_exact(&mut part).await.unwrap();
        assert!(!reader.at_end().await.unwrap());
    }

    #[wasm_bindgen_test]
    async fn byob_reader_cancels_an_unfinished_stream() {
        let mut reader = ByobReader::new(&stream("type: 'bytes',", &[8, 8]), 64).unwrap();
        let mut part = [0; 4];
        reader.read_exact(&mut part).await.unwrap();
        drop(reader);
        assert_eq!(cancelled(), 1.0);
    }

    #[wasm_bindgen_test]
    async fn frames_nobody_takes_are_dropped_and_end_the_stream() {
        let pipe = web_sys::TransformStream::new().unwrap();
        let writer = pipe.writable().get_writer().unwrap();
        let reader: web_sys::ReadableStreamDefaultReader =
            pipe.readable().get_reader().unchecked_into();
        let held = std::rc::Rc::new(());
        let first = JsFuture::from(reader.read());
        let frames = [vec![1; 4], vec![2; 4], vec![3; 4]];
        write_frames(writer, frames, held.clone(), Duration::from_millis(20)).await;
        assert_eq!(std::rc::Rc::strong_count(&held), 1);
        assert!(first.await.is_ok());
        assert!(JsFuture::from(reader.read()).await.is_err());
    }

    #[wasm_bindgen_test]
    async fn streams_without_byob_support_stay_unlocked() {
        let source = stream("", &[8]);
        assert!(ByobReader::new(&source, 64).is_err());
        assert!(!source.locked());
    }
}

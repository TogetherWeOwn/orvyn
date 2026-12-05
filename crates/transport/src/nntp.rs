//! Read-only NNTP with bounded batches and ordered replies.

use std::io;

use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

const MAX_COMMAND_BYTES: usize = 512;
const MAX_STATUS_BYTES: usize = 512;
const MAX_BATCH_BYTES: usize = 32 * 1024 * 1024;
const MAX_PIPELINE: usize = 16;
/// Initial body capacity, enough for a typical article without reallocation.
const ARTICLE_RESERVE: usize = 1024 * 1024;
/// Compact short replies before the pipeline holds them alongside other bodies.
const COMPACT_ARTICLE_BYTES: usize = 512 * 1024;
/// Socket read buffer. Larger reads let most article lines frame without awaiting.
const READ_BUFFER: usize = 64 * 1024;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("invalid NNTP configuration: {0}")]
    Configuration(&'static str),
    #[error("invalid NNTP message ID")]
    InvalidMessageId,
    #[error("NNTP batch exceeds the configured pipeline depth")]
    BatchTooLarge,
    #[error("local NNTP connection limit reached")]
    LocalConnectionLimit,
    #[error("server NNTP connection limit reached (status {0})")]
    ServerConnectionLimit(u16),
    #[error("NNTP authentication failed (status {0})")]
    Authentication(u16),
    #[error("article unavailable (status {0})")]
    Unavailable(u16),
    #[error("NNTP command rejected (status {0})")]
    Rejected(u16),
    #[error("invalid NNTP framing: {0}")]
    Framing(&'static str),
    #[error("NNTP article exceeds the configured size limit")]
    ArticleTooLarge,
    #[error("NNTP transport error: {0}")]
    Io(io::ErrorKind),
    #[error("NNTP connection is closed")]
    Closed,
    #[error("NNTP operation timed out")]
    Timeout,
}

/// Provider login. Debug output redacts both fields.
pub struct Credentials {
    username: String,
    password: String,
}

impl Credentials {
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Result<Self, Error> {
        let credentials = Self {
            username: username.into(),
            password: password.into(),
        };
        for (command, argument) in [
            ("AUTHINFO USER ", &credentials.username),
            ("AUTHINFO PASS ", &credentials.password),
        ] {
            if argument.is_empty()
                || argument.bytes().any(|b| b.is_ascii_control())
                || command.len() + argument.len() + 2 > MAX_COMMAND_BYTES
            {
                return Err(Error::Configuration("invalid NNTP credentials"));
            }
        }
        Ok(credentials)
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Credentials([redacted])")
    }
}

/// Bounds the returned data from one pipeline to at most 32 MiB across all
/// article replies. Choose a smaller depth to allow larger articles.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pipeline_depth: usize,
    article_bytes: usize,
}

impl Limits {
    pub fn new(pipeline_depth: usize, article_bytes: usize) -> Result<Self, Error> {
        if !(1..=MAX_PIPELINE).contains(&pipeline_depth)
            || article_bytes == 0
            || article_bytes > MAX_BATCH_BYTES / pipeline_depth
        {
            return Err(Error::Configuration(
                "invalid pipeline depth or article limit",
            ));
        }
        Ok(Self {
            pipeline_depth,
            article_bytes,
        })
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            pipeline_depth: 4,
            article_bytes: 2 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Request<'a> {
    /// Message-ID arguments include angle brackets.
    Stat(&'a str),
    Article(&'a str),
    Body(&'a str),
}

impl Request<'_> {
    fn command(&self) -> (&'static str, &str, u16) {
        match self {
            Self::Stat(id) => ("STAT", id, 223),
            Self::Article(id) => ("ARTICLE", id, 220),
            Self::Body(id) => ("BODY", id, 222),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Response {
    Stat,
    Article(Vec<u8>),
    Body(Vec<u8>),
}

/// A client over an already connected stream. Production callers can use the
/// Workers connector to establish and verify TLS before starting NNTP.
pub struct Client<S> {
    wire: Option<Wire<S>>,
    limits: Limits,
    commands: Vec<u8>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    pub async fn connect(
        stream: S,
        credentials: Option<&Credentials>,
        limits: Limits,
    ) -> Result<Self, Error> {
        let mut wire = Wire(BufReader::with_capacity(READ_BUFFER, stream));
        let greeting = wire.status().await?;
        if !matches!(greeting, 200 | 201) {
            return Err(Error::Rejected(greeting));
        }

        let mode = wire.command("MODE READER", "").await?;
        let needs_auth = matches!(mode, 480 | 482) && credentials.is_some();
        if !needs_auth {
            check_reader_mode(mode)?;
        }
        if let Some(credentials) = credentials {
            let mut status = wire
                .command("AUTHINFO USER ", &credentials.username)
                .await?;
            if status == 381 {
                status = wire
                    .command("AUTHINFO PASS ", &credentials.password)
                    .await?;
            }
            if status != 281 {
                return Err(Error::Authentication(status));
            }
        }
        if needs_auth {
            check_reader_mode(wire.command("MODE READER", "").await?)?;
        }
        Ok(Self {
            wire: Some(wire),
            limits,
            commands: Vec::new(),
        })
    }

    /// Writes a complete batch before reading any response. Results are in
    /// request order. Article failures occupy their original slot. A fatal
    /// error or cancellation closes the session and discards the batch.
    pub async fn pipeline(
        &mut self,
        requests: &[Request<'_>],
    ) -> Result<Vec<Result<Response, Error>>, Error> {
        let mut results = Vec::with_capacity(requests.len().min(self.limits.pipeline_depth));
        self.pipeline_into(requests, &mut results).await?;
        Ok(results)
    }

    /// Appends complete replies in order, including any received before a fatal error.
    pub async fn pipeline_into(
        &mut self,
        requests: &[Request<'_>],
        results: &mut Vec<Result<Response, Error>>,
    ) -> Result<(), Error> {
        if requests.len() > self.limits.pipeline_depth {
            return Err(Error::BatchTooLarge);
        }
        // Keep the command buffer across batches on this connection. The depth
        // and line limits bound the serialized bytes, including on invalid input.
        let batch = &mut self.commands;
        batch.clear();
        for request in requests {
            let (command, id, _) = request.command();
            let valid_id = id.strip_prefix('<').and_then(|id| id.strip_suffix('>'));
            if !valid_id.is_some_and(|id| {
                !id.is_empty()
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_graphic() && !matches!(b, b'<' | b'>'))
            }) || command.len() + 1 + id.len() + 2 > MAX_COMMAND_BYTES
            {
                return Err(Error::InvalidMessageId);
            }

            batch.extend_from_slice(command.as_bytes());
            batch.push(b' ');
            batch.extend_from_slice(id.as_bytes());
            batch.extend_from_slice(b"\r\n");
        }
        let mut wire = self.wire.take().ok_or(Error::Closed)?;
        if !batch.is_empty() {
            wire.write(batch).await?;
            for request in requests {
                let (_, _, expected) = request.command();
                let code = wire.status().await?;
                let result = match code {
                    code if code == expected => Ok(match request {
                        Request::Stat(_) => Response::Stat,
                        Request::Article(_) => {
                            Response::Article(wire.article(self.limits.article_bytes).await?)
                        }
                        Request::Body(_) => {
                            Response::Body(wire.article(self.limits.article_bytes).await?)
                        }
                    }),
                    423 | 430 => Err(Error::Unavailable(code)),
                    400 | 502 => return Err(Error::Rejected(code)),
                    401..=599 => Err(Error::Rejected(code)),
                    _ => return Err(Error::Framing("unexpected command response")),
                };
                results.push(result);
            }
        }
        self.wire = Some(wire);
        Ok(())
    }

    /// Sends QUIT, reads its response, and shuts down the stream.
    pub async fn quit(mut self) -> Result<(), Error> {
        let mut wire = self.wire.take().ok_or(Error::Closed)?;
        let code = wire.command("QUIT", "").await?;
        if code != 205 {
            return Err(Error::Rejected(code));
        }
        wire.0.get_mut().shutdown().await.map_err(io_error)
    }
}

fn check_reader_mode(status: u16) -> Result<(), Error> {
    match status {
        200 | 201 | 500 | 501 => Ok(()),
        _ => Err(Error::Rejected(status)),
    }
}

fn io_error(error: io::Error) -> Error {
    Error::Io(error.kind())
}

struct Wire<S>(BufReader<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> Wire<S> {
    async fn write(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let stream = self.0.get_mut();
        stream.write_all(bytes).await.map_err(io_error)?;
        stream.flush().await.map_err(io_error)
    }

    async fn command(&mut self, name: &str, argument: &str) -> Result<u16, Error> {
        self.write(format!("{name}{argument}\r\n").as_bytes())
            .await?;
        self.status().await
    }

    async fn status(&mut self) -> Result<u16, Error> {
        let mut line = [0; MAX_STATUS_BYTES];
        let Some(len) = self
            .read_line(MAX_STATUS_BYTES, |offset, bytes| {
                line[offset..offset + bytes.len()].copy_from_slice(bytes);
            })
            .await?
        else {
            return Err(Error::Framing("status line too long"));
        };
        let (digits, text) = line_text(&mut line[..len])?
            .split_at_mut_checked(3)
            .ok_or(Error::Framing("invalid status"))?;
        if !(b'1'..=b'5').contains(&digits[0])
            || !digits.iter().all(u8::is_ascii_digit)
            || (!text.is_empty() && !text.starts_with(b" "))
        {
            return Err(Error::Framing("invalid status"));
        }
        let code = u16::from(digits[0] - b'0') * 100
            + u16::from(digits[1] - b'0') * 10
            + u16::from(digits[2] - b'0');
        if code >= 400 && is_connection_limit(text) {
            return Err(Error::ServerConnectionLimit(code));
        }
        Ok(code)
    }

    async fn article(&mut self, limit: usize) -> Result<Vec<u8>, Error> {
        let mut article = Vec::with_capacity(limit.min(ARTICLE_RESERVE));
        let mut line = Vec::new();
        loop {
            // Frame every complete line already buffered without another read. A line split
            // across reads takes the general path below.
            if let Some(done) = self.buffered_lines(&mut article, limit)? {
                if done {
                    break;
                }
            }
            // CRLF and an optional dot-stuffing byte are part of the wire frame.
            let remaining = limit - article.len();
            line.clear();
            if self
                .read_line(remaining + 3, |_, bytes| line.extend_from_slice(bytes))
                .await?
                .is_none()
            {
                return Err(Error::ArticleTooLarge);
            }
            let text = line_text(&mut line)?;
            if text == b"." {
                break;
            }
            let content = match text {
                [b'.', b'.', ..] => &text[1..],
                [b'.', ..] => return Err(Error::Framing("invalid dot-stuffing")),
                _ => text,
            };
            if content.len() + 2 > remaining {
                return Err(Error::ArticleTooLarge);
            }
            article.extend_from_slice(content);
            article.extend_from_slice(b"\r\n");
        }
        if article.len() <= COMPACT_ARTICLE_BYTES {
            article.shrink_to_fit();
        }
        Ok(article)
    }

    /// Appends each complete buffered line of an article body, applying the same limits and
    /// dot-stuffing rules as the line reader. Returns `Some(true)` at the terminating dot,
    /// `Some(false)` after framing at least one line, and `None` when no line is complete.
    fn buffered_lines(
        &mut self,
        article: &mut Vec<u8>,
        limit: usize,
    ) -> Result<Option<bool>, Error> {
        let bytes = self.0.buffer();
        let mut consumed = 0;
        let mut copy_start = 0;
        let mut remaining = limit - article.len();
        let mut done = false;
        for end in memchr::memchr_iter(b'\n', bytes) {
            let wire = &bytes[consumed..=end];
            if wire.len() > remaining + 3 {
                return Err(Error::ArticleTooLarge);
            }
            let Some(text) = wire.strip_suffix(b"\r\n") else {
                return Err(Error::Framing("missing CRLF"));
            };
            let size = match text {
                b"." => {
                    done = true;
                    break;
                }
                [b'.', b'.', ..] => {
                    // Copy the preceding validated lines and skip the stuffing byte.
                    article.extend_from_slice(&bytes[copy_start..consumed]);
                    copy_start = consumed + 1;
                    wire.len() - 1
                }
                [b'.', ..] => return Err(Error::Framing("invalid dot-stuffing")),
                _ => wire.len(),
            };
            remaining = remaining.checked_sub(size).ok_or(Error::ArticleTooLarge)?;
            consumed = end + 1;
        }
        if consumed == 0 && !done {
            return Ok(None);
        }
        article.extend_from_slice(&bytes[copy_start..consumed]);
        self.0
            .consume(consumed + if done { b".\r\n".len() } else { 0 });
        Ok(Some(done))
    }

    /// Copies one wire line, including its terminator. Returns `None` if it exceeds the limit.
    async fn read_line(
        &mut self,
        limit: usize,
        mut copy: impl FnMut(usize, &[u8]),
    ) -> Result<Option<usize>, Error> {
        let mut len = 0;
        loop {
            let bytes = self.0.fill_buf().await.map_err(io_error)?;
            if bytes.is_empty() {
                return Err(Error::Io(io::ErrorKind::UnexpectedEof));
            }
            let newline = memchr::memchr(b'\n', bytes);
            let count = newline.map_or(bytes.len(), |i| i + 1);
            if count > limit - len {
                return Ok(None);
            }
            copy(len, &bytes[..count]);
            self.0.consume(count);
            len += count;
            if newline.is_some() {
                return Ok(Some(len));
            }
        }
    }
}

fn line_text(line: &mut [u8]) -> Result<&mut [u8], Error> {
    if !line.ends_with(b"\r\n") {
        return Err(Error::Framing("missing CRLF"));
    }
    let len = line.len() - 2;
    Ok(&mut line[..len])
}

fn is_connection_limit(text: &mut [u8]) -> bool {
    text.make_ascii_lowercase();
    let phrases = [
        "too many connect",
        "too many simultaneous",
        "too many concurrent",
        "too many sessions",
        "simultaneous connections",
        "concurrent connections",
        "simultaneous ip",
        "connection limit",
        "session limit",
        "max connections",
        "maximum connections",
        "number of connections",
        "number of sessions",
        "number of simultaneous",
        "already connected",
    ];
    let contains = |phrase: &str| memchr::memmem::find(text, phrase.as_bytes()).is_some();
    !contains("quota") && !contains("attempt") && phrases.into_iter().any(contains)
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::io::{duplex, AsyncReadExt, DuplexStream};

    async fn expect(stream: &mut DuplexStream, expected: &[u8]) {
        let mut received = vec![0; expected.len()];
        stream.read_exact(&mut received).await.unwrap();
        assert_eq!(received, expected);
    }

    async fn open(stream: &mut DuplexStream) {
        stream.write_all(b"200 ready\r\n").await.unwrap();
        expect(stream, b"MODE READER\r\n").await;
        stream.write_all(b"500 unknown command\r\n").await.unwrap();
    }

    #[tokio::test]
    async fn writes_every_request_before_reading_ordered_replies() {
        let (stream, mut peer) = duplex(3);
        let server = async {
            peer.write_all(b"201 ready\r\n").await.unwrap();
            expect(&mut peer, b"MODE READER\r\n").await;
            peer.write_all(b"480 authenticate\r\n").await.unwrap();
            expect(&mut peer, b"AUTHINFO USER user\r\n").await;
            peer.write_all(b"381 send password\r\n").await.unwrap();
            expect(&mut peer, b"AUTHINFO PASS pass\r\n").await;
            peer.write_all(b"281 accepted\r\n").await.unwrap();
            expect(&mut peer, b"MODE READER\r\n").await;
            peer.write_all(b"201 reader mode\r\n").await.unwrap();
            expect(
                &mut peer,
                b"STAT <a>\r\nBODY <b>\r\nARTICLE <c>\r\nBODY <d>\r\n",
            )
            .await;
            peer.write_all(b"223 present\r\n430 missing\r\n220 article\r\nSubject: test\r\n\r\n..line\r\n.\r\n222 body\r\n...data\r\n.\r\n").await.unwrap();
            expect(&mut peer, b"QUIT\r\n").await;
            peer.write_all(b"205 goodbye\r\n").await.unwrap();
        };
        let client = async {
            let credentials = Credentials::new("user", "pass").unwrap();
            let mut client = Client::connect(stream, Some(&credentials), Limits::default())
                .await
                .unwrap();
            assert_eq!(
                client
                    .pipeline(&[Request::Stat("<a>"), Request::Body("<oops>\r\nQUIT")])
                    .await,
                Err(Error::InvalidMessageId)
            );
            assert_eq!(
                client
                    .pipeline(&[
                        Request::Stat("<a>"),
                        Request::Body("<b>"),
                        Request::Article("<c>"),
                        Request::Body("<d>")
                    ])
                    .await
                    .unwrap(),
                [
                    Ok(Response::Stat),
                    Err(Error::Unavailable(430)),
                    Ok(Response::Article(
                        b"Subject: test\r\n\r\n.line\r\n".to_vec()
                    )),
                    Ok(Response::Body(b"..data\r\n".to_vec())),
                ]
            );
            client.quit().await.unwrap();
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(server, client)
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn keeps_sixty_four_stat_replies_in_order() {
        let boundary = MAX_COMMAND_BYTES - "STAT <>\r\n".len();
        let mut ids: Vec<_> = (0..64).map(|index| format!("<{index}>")).collect();
        ids[MAX_PIPELINE] = format!("<{}>", "x".repeat(boundary));
        let overlong = format!("<{}>", "x".repeat(boundary + 1));
        let mut max_length = [b'x'; MAX_STATUS_BYTES];
        max_length[..4].copy_from_slice(b"223 ");
        max_length[MAX_STATUS_BYTES - 2..].copy_from_slice(b"\r\n");
        let replies: [&[u8]; 3] = [
            &max_length,
            b"423 Number of connections exceeds quota\r\n",
            b"430 No such article\r\n",
        ];
        let expected = [
            Ok(Response::Stat),
            Err(Error::Unavailable(423)),
            Err(Error::Unavailable(430)),
        ];
        for capacity in [READ_BUFFER, 1] {
            let (stream, mut peer) = duplex(capacity);
            let server = async {
                open(&mut peer).await;
                for (batch, ids) in ids.chunks(MAX_PIPELINE).enumerate() {
                    let commands: String = ids.iter().map(|id| format!("STAT {id}\r\n")).collect();
                    expect(&mut peer, commands.as_bytes()).await;
                    for index in 0..ids.len() {
                        peer.write_all(replies[(batch * MAX_PIPELINE + index) % replies.len()])
                            .await
                            .unwrap();
                    }
                }
            };
            let client = async {
                let mut client =
                    Client::connect(stream, None, Limits::new(MAX_PIPELINE, 1).unwrap())
                        .await
                        .unwrap();
                let mut results = Vec::with_capacity(ids.len());
                for (batch, ids) in ids.chunks(MAX_PIPELINE).enumerate() {
                    if batch == 1 {
                        assert_eq!(
                            client
                                .pipeline_into(
                                    &[Request::Stat("<valid>"), Request::Stat(&overlong)],
                                    &mut results,
                                )
                                .await,
                            Err(Error::InvalidMessageId)
                        );
                        assert_eq!(results.len(), MAX_PIPELINE);
                    }
                    let requests: Vec<_> = ids.iter().map(|id| Request::Stat(id)).collect();
                    client.pipeline_into(&requests, &mut results).await.unwrap();
                }
                assert_eq!(results.len(), ids.len());
                for (result, expected) in results.iter().zip(expected.iter().cycle()) {
                    assert_eq!(result, expected);
                }
            };
            tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(server, client)
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn status_limits_include_crlf_and_preserve_error_classification() {
        let mut over_limit = [b'x'; MAX_STATUS_BYTES + 1];
        over_limit[..4].copy_from_slice(b"223 ");
        over_limit[MAX_STATUS_BYTES - 1..].copy_from_slice(b"\r\n");
        for (reply, expected) in [
            (&over_limit[..], Err(Error::Framing("status line too long"))),
            (&b"223\r\n"[..], Ok(223)),
            (b"223\n", Err(Error::Framing("missing CRLF"))),
            (b"223\r", Err(Error::Io(io::ErrorKind::UnexpectedEof))),
            (b"22\r\n", Err(Error::Framing("invalid status"))),
            (b"2x3\r\n", Err(Error::Framing("invalid status"))),
            (b"623\r\n", Err(Error::Framing("invalid status"))),
            (b"223\tOK\r\n", Err(Error::Framing("invalid status"))),
            (
                b"482 \xffToO MaNy CONNections\r\n",
                Err(Error::ServerConnectionLimit(482)),
            ),
            (b"482 Connection Limit after an ATTEMPT\r\n", Ok(482)),
            (b"223 Too many connections\r\n", Ok(223)),
        ] {
            for capacity in [READ_BUFFER, 1] {
                let stream = tokio::io::join(reply, tokio::io::sink());
                let mut wire = Wire(BufReader::with_capacity(capacity, stream));
                assert_eq!(wire.status().await, expected);
            }
        }
    }

    #[tokio::test]
    async fn recognizes_server_limits_and_redacts_auth_errors() {
        for (reply, expected) in [
            (
                &b"482 Too many connections (user/pass)\r\n"[..],
                Error::ServerConnectionLimit(482),
            ),
            (
                b"481 Login failed for user/pass\r\n",
                Error::Authentication(481),
            ),
            (
                b"482 number of connections exceeds quota\r\n",
                Error::Authentication(482),
            ),
        ] {
            let (stream, mut peer) = duplex(128);
            let task = tokio::spawn(async move {
                open(&mut peer).await;
                expect(&mut peer, b"AUTHINFO USER user\r\n").await;
                peer.write_all(reply).await.unwrap();
            });
            let credentials = Credentials::new("user", "pass").unwrap();
            let err = Client::connect(stream, Some(&credentials), Limits::default())
                .await
                .err()
                .unwrap();
            assert_eq!(err, expected);
            assert!(!format!("{credentials:?} {err:?} {err}").contains("pass"));
            task.await.unwrap();
        }
        assert!(Credentials::new("user\nQUIT", "pass").is_err());
        assert!(Limits::new(0, 1).is_err());
        assert!(Limits::new(16, 32 * 1024 * 1024).is_err());
    }

    #[tokio::test]
    async fn frames_buffered_and_split_lines_alike() {
        let mut wire = b"222 body\r\n".to_vec();
        let mut body = Vec::new();
        for line in 0..3_000u32 {
            let text = format!("{}{line:0>120}", if line % 97 == 0 { "." } else { "x" });
            if text.starts_with('.') {
                wire.push(b'.');
            }
            wire.extend_from_slice(text.as_bytes());
            wire.extend_from_slice(b"\r\n");
            body.extend_from_slice(text.as_bytes());
            body.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b".\r\n");
        for (capacity, limit, expected) in [
            (64 * 1024, body.len(), Ok(Response::Body(body.clone()))),
            (5, body.len(), Ok(Response::Body(body.clone()))),
            (64 * 1024, body.len() - 1, Err(Error::ArticleTooLarge)),
            (5, body.len() - 1, Err(Error::ArticleTooLarge)),
        ] {
            let (stream, mut peer) = duplex(capacity);
            let reply = wire.clone();
            let task = tokio::spawn(async move {
                open(&mut peer).await;
                expect(&mut peer, b"BODY <a>\r\n").await;
                peer.write_all(&reply).await.unwrap();
            });
            let mut client = Client::connect(stream, None, Limits::new(1, limit).unwrap())
                .await
                .unwrap();
            let result = client.pipeline(&[Request::Body("<a>")]).await;
            match expected {
                Ok(response) => assert_eq!(result, Ok(vec![Ok(response)])),
                Err(error) => assert_eq!(result, Err(error)),
            }
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn retains_at_most_eight_mib_for_a_full_batch_of_small_bodies() {
        const BODY_BYTES: usize = 128 * 1024;
        let contents: Vec<_> = (0..MAX_PIPELINE)
            .map(|index| {
                let mut line = [b'a' + index as u8; 128];
                line[126..].copy_from_slice(b"\r\n");
                line.repeat(BODY_BYTES / line.len())
            })
            .collect();
        let ids: Vec<_> = (0..MAX_PIPELINE)
            .map(|index| format!("<{index}>"))
            .collect();
        let requests: Vec<_> = ids.iter().map(|id| Request::Body(id)).collect();
        let commands: String = ids.iter().map(|id| format!("BODY {id}\r\n")).collect();
        let (stream, mut peer) = duplex(READ_BUFFER);
        let server = async {
            open(&mut peer).await;
            expect(&mut peer, commands.as_bytes()).await;
            for body in &contents {
                peer.write_all(b"222 body\r\n").await.unwrap();
                peer.write_all(body).await.unwrap();
                peer.write_all(b".\r\n").await.unwrap();
            }
        };
        let client = async {
            let limits = Limits::new(MAX_PIPELINE, MAX_BATCH_BYTES / MAX_PIPELINE).unwrap();
            let mut client = Client::connect(stream, None, limits).await.unwrap();
            client.pipeline(&requests).await.unwrap()
        };
        let (_, replies) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(server, client)
        })
        .await
        .unwrap();
        assert_eq!(replies.len(), MAX_PIPELINE);
        let mut capacity = 0;
        for (reply, expected) in replies.into_iter().zip(contents) {
            let Response::Body(body) = reply.unwrap() else {
                panic!("expected BODY reply");
            };
            assert_eq!(body, expected);
            capacity += body.capacity();
        }
        assert!(capacity <= 8 * 1024 * 1024, "retained {capacity} bytes");
    }

    #[tokio::test]
    async fn drops_session_on_size_framing_or_eof_errors() {
        for (reply, expected) in [
            (&b"222 ok\r\nbody\r\n.\r\n"[..], Error::ArticleTooLarge),
            (
                b"222 ok\r\n.x\r\n.\r\n",
                Error::Framing("invalid dot-stuffing"),
            ),
            (b"222 ok\n", Error::Framing("missing CRLF")),
            (b"222 ok\r\n", Error::Io(io::ErrorKind::UnexpectedEof)),
            (
                b"220 wrong success\r\n",
                Error::Framing("unexpected command response"),
            ),
        ] {
            let (stream, mut peer) = duplex(128);
            let task = tokio::spawn(async move {
                open(&mut peer).await;
                expect(&mut peer, b"BODY <a>\r\n").await;
                peer.write_all(reply).await.unwrap();
            });
            let mut client = Client::connect(stream, None, Limits::new(1, 5).unwrap())
                .await
                .unwrap();
            let request = Request::Body("<a>");
            assert_eq!(
                client.pipeline(&[request, request]).await,
                Err(Error::BatchTooLarge)
            );
            assert_eq!(client.pipeline(&[request]).await, Err(expected));
            assert_eq!(client.pipeline(&[request]).await, Err(Error::Closed));
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn keeps_complete_replies_before_a_fatal_pipeline_error() {
        let (stream, mut peer) = duplex(128);
        let task = tokio::spawn(async move {
            open(&mut peer).await;
            expect(&mut peer, b"BODY <a>\r\nBODY <b>\r\nBODY <c>\r\n").await;
            peer.write_all(b"222 body\r\ndata\r\n.\r\n430 missing\r\n222 body\r\n")
                .await
                .unwrap();
        });
        let mut client = Client::connect(stream, None, Limits::default())
            .await
            .unwrap();
        let mut replies = Vec::new();
        assert_eq!(
            client
                .pipeline_into(
                    &[
                        Request::Body("<a>"),
                        Request::Body("<b>"),
                        Request::Body("<c>")
                    ],
                    &mut replies,
                )
                .await,
            Err(Error::Io(io::ErrorKind::UnexpectedEof)),
        );
        assert_eq!(
            replies,
            [
                Ok(Response::Body(b"data\r\n".to_vec())),
                Err(Error::Unavailable(430))
            ],
        );
        assert_eq!(
            client.pipeline(&[Request::Body("<c>")]).await,
            Err(Error::Closed)
        );
        task.await.unwrap();
    }

    #[tokio::test]
    async fn cancellation_drops_in_flight_session() {
        let (stream, mut peer) = duplex(128);
        let (seen, received) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            open(&mut peer).await;
            expect(&mut peer, b"BODY <a>\r\n").await;
            // Exceed the duplex buffer so the client has started framing the body.
            peer.write_all(b"222 body\r\n").await.unwrap();
            peer.write_all(&[b'x'; 256]).await.unwrap();
            seen.send(()).unwrap();
            let mut bytes = [0];
            assert_eq!(peer.read(&mut bytes).await.unwrap(), 0);
        });
        let mut client = Client::connect(stream, None, Limits::default())
            .await
            .unwrap();
        tokio::select! {
            _ = client.pipeline(&[Request::Body("<a>")]) => panic!("peer did not send a response"),
            result = received => result.unwrap(),
        }
        assert_eq!(
            client.pipeline(&[Request::Stat("<b>")]).await,
            Err(Error::Closed)
        );
        task.await.unwrap();
    }
}

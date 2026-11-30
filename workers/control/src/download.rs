use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    num::NonZeroU16,
    time::Duration,
};

use futures_util::future::{join_all, select, Either};
use nzb_index::NzbSegment;
use nzb_storage::{CancellationToken, StorageError, PART_SIZE};
use nzb_transport::{
    nntp::{Error as NntpError, Limits, Request as NntpRequest, Response as NntpResponse},
    workers::{Client, ConnectionLimit, Error as ConnectError},
    yenc,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use wasm_bindgen::prelude::*;
use worker::{
    durable_object, Delay, DurableObject, Env, Fetcher, Method, Request, RequestInit, Response,
    Result, State,
};

use crate::{
    bounded, config,
    db::{Db, ServerCounters},
    error,
};

const DEPTH: usize = 4;
const MAX_BATCH: usize = 16;
const MAX_WAVE: usize = 16;
const ARTICLE_BYTES: usize = 2 * 1024 * 1024;
const MAX_METADATA: usize = 16 * 1024;
const MAX_FRAME: usize = 4 + MAX_METADATA;

#[derive(Serialize, Deserialize)]
struct Batch {
    job: String,
    server: usize,
    ids: Vec<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ArticleMeta {
    pub name: String,
    pub offset: u64,
    pub size: u64,
    pub bytes: usize,
}

struct Article {
    meta: ArticleMeta,
    body: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    articles: Vec<Option<T>>,
    wire_bytes: u32,
    #[serde(default)]
    errors: Vec<usize>,
    #[serde(default)]
    blocked: bool,
}

#[derive(Serialize, Deserialize)]
struct RawEnvelope {
    batch: Envelope<usize>,
    counters: ServerCounters,
}

// This handler is exported by a service-only Worker with no public route.
#[wasm_bindgen]
#[derive(Default)]
pub struct ArticleService;

#[wasm_bindgen]
impl ArticleService {
    #[wasm_bindgen(constructor)]
    pub fn new() -> Self {
        Self
    }

    pub async fn fetch(
        &self,
        request: worker::web_sys::Request,
        env: Env,
    ) -> std::result::Result<worker::web_sys::Response, JsValue> {
        let mut request = Request::from(request);
        let response = match route_batch(&mut request, &env).await {
            Ok(response) => response,
            Err(_) => Response::error("Article batch unavailable", 502)?,
        };
        Ok(response.into())
    }
}

async fn route_batch(request: &mut Request, env: &Env) -> Result<Response> {
    if request.method() != Method::Post || request.path() != "/articles" {
        return Response::error("Unknown article route", 404);
    }
    let bytes = bounded(request.stream()?, MAX_METADATA).await?;
    let batch = parse_batch(&bytes)?;
    let db = Db::new(env)?;
    let settings = config::snapshot(env, &db, &batch.job).await?;
    let server = provider(&settings, batch.server)?;
    let group = server.connection_group();
    let stub = env
        .durable_object("PROVIDERS")?
        .id_from_name(&group)?
        .get_stub()?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post).with_body(Some(
        String::from_utf8(bytes)
            .map_err(|_| error("invalid article batch"))?
            .into(),
    ));
    let mut response = stub
        .fetch_with_request(Request::new_with_init(
            "https://provider.internal/articles",
            &init,
        )?)
        .await?;
    if response.status_code() != 200 {
        return Ok(response);
    }
    let bytes = bounded(
        response.stream()?,
        batch.ids.len() * ARTICLE_BYTES + MAX_FRAME,
    )
    .await?;
    drop(response);
    let (raw, mut payload) = unpack_batch::<RawEnvelope>(&bytes)?;
    if raw.batch.articles.len() != batch.ids.len() {
        return Err(error("invalid raw article count"));
    }
    let mut envelope = Envelope {
        articles: vec![None; batch.ids.len()],
        wire_bytes: raw.batch.wire_bytes,
        errors: raw.batch.errors,
        blocked: raw.batch.blocked,
    };
    let mut counters = raw.counters;
    let mut output = Vec::new();
    for (position, len) in raw.batch.articles.into_iter().enumerate() {
        if let Some(len) = len {
            let (body, remaining) = payload
                .split_at_checked(len)
                .ok_or_else(|| error("truncated raw article data"))?;
            payload = remaining;
            if let Some(article) = decode(body) {
                envelope.articles[position] = Some(article.meta);
                output.push(article.body);
                counters.articles_ok += 1;
            } else {
                counters.errors += 1;
            }
        }
    }
    if !payload.is_empty() {
        return Err(error("unexpected raw article data"));
    }
    // Release the wire buffer before assembling a second response of similar size.
    drop(bytes);
    if db.record_server_stats(server, &counters).await.is_err() {
        worker::console_warn!("Could not update per-server download counters");
    }
    encode_batch(&envelope, output)
}

fn parse_batch(bytes: &[u8]) -> Result<Batch> {
    let batch: Batch = serde_json::from_slice(bytes).map_err(|_| error("invalid article batch"))?;
    if batch.ids.is_empty() || batch.ids.len() > MAX_BATCH {
        return Err(error("invalid article batch size"));
    }
    Ok(batch)
}

fn provider(settings: &config::Settings, index: usize) -> Result<&config::Server> {
    settings
        .servers
        .get(index)
        .ok_or_else(|| error("no such provider"))
}

#[durable_object]
pub struct ProviderConnections {
    state: State,
    env: Env,
    connections: ConnectionLimit,
    in_flight: Cell<usize>,
    connection_peaks: RefCell<(String, [usize; config::MAX_SERVERS])>,
}

impl DurableObject for ProviderConnections {
    fn new(state: State, env: Env) -> Self {
        Self {
            state,
            env,
            connections: ConnectionLimit::new(NonZeroU16::new(4).unwrap()),
            in_flight: Cell::new(0),
            connection_peaks: RefCell::default(),
        }
    }

    async fn fetch(&self, mut request: Request) -> Result<Response> {
        if request.method() != Method::Post || request.path() != "/articles" {
            return Response::error("Unknown provider route", 404);
        }
        let batch = parse_batch(&bounded(request.stream()?, MAX_METADATA).await?)?;
        let db = Db::new(&self.env)?;
        let (snapshot, current) = futures_util::try_join!(
            config::snapshot(&self.env, &db, &batch.job),
            config::current(&self.env, &db),
        )?;
        let server = provider(&snapshot, batch.server)?;
        if !current.server_enabled(server) {
            return Ok(Response::empty()?.with_status(204));
        }
        let cap = NonZeroU16::new(u16::from(
            server.connection_cap(snapshot.servers.iter().chain(&current.servers)),
        ))
        .ok_or_else(|| error("invalid provider cap"))?;
        let storage = self.state.storage();
        let account = format!(
            "account:{}",
            crate::pipeline::hex_bytes(&Sha256::digest(server.login.username.as_bytes()))
        );
        let (provider_retry, account_retry) = futures_util::try_join!(
            storage.get::<u64>("retry_after"),
            storage.get::<u64>(&account),
        )?;
        if provider_retry
            .max(account_retry)
            .is_some_and(|until| until > worker::Date::now().as_millis())
        {
            return Response::error("Provider is cooling down", 503);
        }
        // Bound aggregate response memory across unrelated callers of this object.
        let count = batch.ids.len();
        if self.in_flight.get() + count > MAX_WAVE {
            return Response::error("Provider is busy", 429);
        }
        let _batch = InFlight::new(&self.in_flight, count);
        let limit = self.connections.capped(cap);
        let (envelope, output, failure) = read_articles(server, &batch.ids, &limit).await?;
        self.record_connection_peak(&batch, server, cap, limit.peak());
        if matches!(failure, Some(NntpError::LocalConnectionLimit)) {
            return Response::error("Provider is busy", 429);
        }
        let now = worker::Date::now().as_millis();
        match failure {
            Some(NntpError::ServerConnectionLimit(_)) => {
                storage.put("retry_after", now + 60_000).await?
            }
            Some(NntpError::Authentication(_)) => storage.put(&account, now + 300_000).await?,
            _ => {}
        }
        encode_batch(&envelope, output)
    }
}

impl ProviderConnections {
    fn record_connection_peak(
        &self,
        batch: &Batch,
        server: &config::Server,
        cap: NonZeroU16,
        peak: usize,
    ) {
        if peak == 0 {
            return;
        }
        let (job, peaks) = &mut *self.connection_peaks.borrow_mut();
        if *job != batch.job {
            job.clone_from(&batch.job);
            peaks.fill(0);
        }
        let Some(previous) = peaks.get_mut(batch.server) else {
            return;
        };
        if peak > *previous {
            *previous = peak;
            worker::console_log!(
                "NNTP connection peak job={} endpoint={}:{} peak={} cap={}",
                batch.job,
                server.host_key(),
                server.port,
                peak,
                cap,
            );
        }
    }
}

struct InFlight<'a>(&'a Cell<usize>, usize);

impl<'a> InFlight<'a> {
    fn new(counts: &'a Cell<usize>, count: usize) -> Self {
        counts.set(counts.get() + count);
        Self(counts, count)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() - self.1);
    }
}

async fn read_articles(
    server: &config::Server,
    ids: &[String],
    connections: &ConnectionLimit,
) -> Result<(RawEnvelope, Vec<Vec<u8>>, Option<NntpError>)> {
    let origin = server.origin().map_err(|e| error(e.to_string()))?;
    let route = server.route().map_err(|e| error(e.to_string()))?;
    let credentials = server.credentials().map_err(|e| error(e.to_string()))?;
    let limits = Limits::new(DEPTH, ARTICLE_BYTES).map_err(|e| error(e.to_string()))?;
    let mut envelope = Envelope {
        articles: vec![None; ids.len()],
        wire_bytes: 0,
        errors: Vec::new(),
        blocked: false,
    };
    let mut output = Vec::new();
    let mut counters = ServerCounters::default();
    let mut failure = None;
    match Client::connect(
        &origin,
        &route,
        credentials.as_ref(),
        connections,
        limits,
        Duration::from_secs(30),
    )
    .await
    {
        Ok(mut client) => {
            for (chunk, ids) in ids.chunks(DEPTH).enumerate() {
                let start = chunk * DEPTH;
                let requests: Vec<_> = ids.iter().map(|id| NntpRequest::Body(id)).collect();
                let mut replies = Vec::with_capacity(ids.len());
                let result = client.pipeline_into(&requests, &mut replies).await;
                let next = start + replies.len();
                for (position, reply) in (start..).zip(replies) {
                    match reply {
                        Ok(NntpResponse::Body(body)) => {
                            envelope.wire_bytes += body.len() as u32;
                            envelope.articles[position] = Some(body.len());
                            output.push(body);
                        }
                        Err(NntpError::Unavailable(_)) => counters.articles_missing += 1,
                        _ => {
                            counters.errors += 1;
                            envelope.errors.push(position);
                        }
                    }
                }
                if let Err(err) = result {
                    failure = Some(err);
                    envelope.errors.extend(next..envelope.articles.len());
                    counters.errors += 1;
                    break;
                }
            }
            if failure.is_none() && client.quit().await.is_err() {
                counters.errors += 1;
            }
        }
        Err(err) => {
            failure = Some(match err {
                ConnectError::Nntp(err) => err,
                _ => NntpError::Closed,
            });
            envelope.errors.extend(0..ids.len());
            counters.errors += 1;
        }
    }
    counters.bytes = envelope.wire_bytes;
    envelope.blocked = matches!(
        failure,
        Some(NntpError::ServerConnectionLimit(_) | NntpError::Authentication(_))
    );
    Ok((
        RawEnvelope {
            batch: envelope,
            counters,
        },
        output,
        failure,
    ))
}

fn encode_batch(envelope: &impl Serialize, output: Vec<Vec<u8>>) -> Result<Response> {
    let header = serde_json::to_vec(envelope).map_err(|_| error("invalid article metadata"))?;
    let mut bytes =
        Vec::with_capacity(4 + header.len() + output.iter().map(Vec::len).sum::<usize>());
    bytes.extend_from_slice(&(header.len() as u32).to_le_bytes());
    bytes.extend(header);
    for part in output {
        bytes.extend(part);
    }
    Response::from_bytes(bytes)
}

fn unpack_batch<T: DeserializeOwned>(bytes: &[u8]) -> Result<(T, &[u8])> {
    let (length, bytes) = bytes
        .split_first_chunk::<4>()
        .ok_or_else(|| error("truncated article batch"))?;
    let length = u32::from_le_bytes(*length) as usize;
    let (header, payload) = bytes
        .split_at_checked(length)
        .filter(|_| length <= MAX_METADATA)
        .ok_or_else(|| error("invalid article metadata size"))?;
    let envelope = serde_json::from_slice(header).map_err(|_| error("invalid article response"))?;
    Ok((envelope, payload))
}

fn decode(body: &[u8]) -> Option<Article> {
    let name = String::from_utf8_lossy(yenc::filename(body)?).into_owned();
    if name.len() > 240
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
        || matches!(name.as_str(), "." | "..")
    {
        return None;
    }
    let mut decoded = vec![0; body.len()];
    let info = yenc::decode(body, &mut decoded).ok()?;
    decoded.truncate(info.bytes_written);
    if info.file_size > (PART_SIZE as u64) * 10_000 {
        return None;
    }
    Some(Article {
        meta: ArticleMeta {
            name,
            offset: info.offset,
            size: info.file_size,
            bytes: info.bytes_written,
        },
        body: decoded,
    })
}

enum Reply {
    Received(Article),
    Missing,
    Error,
}

struct BatchResult {
    replies: Vec<Reply>,
    bytes: u64,
    blocked: bool,
}

async fn fetch_batch(
    source: &ArticleSource<'_>,
    server: usize,
    ids: &[&str],
) -> Result<BatchResult> {
    let batch = Batch {
        job: source.id.to_owned(),
        server,
        ids: ids.iter().map(|id| (*id).to_owned()).collect(),
    };
    let body = serde_json::to_string(&batch).map_err(|_| error("invalid article request"))?;
    let capacity_deadline = worker::Date::now().as_millis() + 180_000;
    let mut result = loop {
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_body(Some(body.as_str().into()));
        let result = source
            .service
            .fetch("https://articles.internal/articles", Some(init))
            .await?;
        if result.status_code() != 429 {
            break result;
        }
        if worker::Date::now().as_millis() >= capacity_deadline {
            return Err(error("provider connection capacity is busy"));
        }
        source
            .wait(1_000)
            .await
            .map_err(|err| error(err.to_string()))?;
    };
    if result.status_code() == 204 {
        return Ok(BatchResult {
            replies: (0..ids.len()).map(|_| Reply::Missing).collect(),
            bytes: 0,
            blocked: true,
        });
    }
    if result.status_code() == 503 {
        return Ok(BatchResult {
            replies: (0..ids.len()).map(|_| Reply::Error).collect(),
            bytes: 0,
            blocked: true,
        });
    }
    if result.status_code() != 200 {
        return Err(error("article service unavailable"));
    }
    let bytes = bounded(result.stream()?, ids.len() * ARTICLE_BYTES + MAX_FRAME).await?;
    let (envelope, mut payload) = unpack_batch::<Envelope<ArticleMeta>>(&bytes)?;
    if envelope.articles.len() != ids.len() {
        return Err(error("invalid article count"));
    }
    let mut articles = Vec::new();
    for (position, meta) in envelope.articles.into_iter().enumerate() {
        let article = if let Some(meta) = meta {
            let (body, remaining) = payload
                .split_at_checked(meta.bytes)
                .ok_or_else(|| error("truncated article data"))?;
            payload = remaining;
            Reply::Received(Article {
                meta,
                body: body.to_vec(),
            })
        } else if envelope.errors.contains(&position) {
            Reply::Error
        } else {
            Reply::Missing
        };
        articles.push(article);
    }
    if !payload.is_empty() {
        return Err(error("unexpected article data"));
    }
    Ok(BatchResult {
        replies: articles,
        bytes: u64::from(envelope.wire_bytes),
        blocked: envelope.blocked,
    })
}

async fn retry_batch(source: &ArticleSource<'_>, server: usize, ids: &[&str]) -> BatchResult {
    let fetch = |ids| async move {
        fetch_batch(source, server, ids)
            .await
            .unwrap_or_else(|_| BatchResult {
                replies: (0..ids.len()).map(|_| Reply::Error).collect(),
                bytes: (ids.len() * ARTICLE_BYTES) as u64,
                blocked: false,
            })
    };
    let mut batch = fetch(ids).await;
    if batch.blocked || source.cancel.is_cancelled() {
        return batch;
    }
    let (positions, pending): (Vec<_>, Vec<_>) = batch
        .replies
        .iter()
        .zip(ids)
        .enumerate()
        .filter_map(|(position, (reply, id))| {
            matches!(reply, Reply::Error).then_some((position, *id))
        })
        .unzip();
    if !pending.is_empty() && source.wait(250).await.is_ok() {
        let retry = fetch(&pending).await;
        batch.bytes += retry.bytes;
        for (position, reply) in positions.into_iter().zip(retry.replies) {
            batch.replies[position] = reply;
        }
    }
    batch
}

struct ArticleSource<'a> {
    service: Fetcher,
    env: &'a Env,
    db: &'a Db,
    id: &'a str,
    servers: &'a [config::Server],
    cancel: &'a CancellationToken,
    controls: Option<(u64, config::Bandwidth, [bool; config::MAX_SERVERS])>,
}

impl ArticleSource<'_> {
    async fn controls(&mut self) -> nzb_storage::Result<(u32, [bool; config::MAX_SERVERS])> {
        loop {
            if self.cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            let now = worker::Date::now().as_millis();
            let (bandwidth, available) = match self.controls {
                Some((at, state, available)) if now.saturating_sub(at) < 1_000 => {
                    (state, available)
                }
                _ => {
                    let (settings, limit) = futures_util::try_join!(
                        config::current(self.env, self.db),
                        self.db.speed_limit()
                    )
                    .map_err(|_| download_error("could not read the bandwidth limit"))?;
                    let state = settings.bandwidth(limit, now);
                    let mut available = [false; config::MAX_SERVERS];
                    for (enabled, server) in available.iter_mut().zip(self.servers) {
                        *enabled = settings.server_enabled(server);
                    }
                    self.controls = Some((now, state, available));
                    (state, available)
                }
            };
            if !bandwidth.paused && available.contains(&true) {
                return Ok((bandwidth.bytes_per_second, available));
            }
            self.wait(5_000).await?;
        }
    }

    async fn wait(&self, millis: u64) -> nzb_storage::Result<()> {
        let delay = Delay::from(Duration::from_millis(millis));
        if matches!(
            select(
                std::pin::pin!(self.cancel.cancelled()),
                std::pin::pin!(delay),
            )
            .await,
            Either::Left(_)
        ) {
            return Err(StorageError::Cancelled);
        }
        Ok(())
    }

    async fn fetch(
        &mut self,
        segments: &[NzbSegment],
        progress: u64,
    ) -> nzb_storage::Result<VecDeque<Option<Article>>> {
        let mut articles: Vec<_> = (0..segments.len()).map(|_| None).collect();
        let mut errors = vec![false; segments.len()];
        let mut tiers: Vec<_> = self.servers.iter().enumerate().collect();
        tiers.sort_by_key(|(_, server)| server.tier);
        for (index, server) in tiers {
            let pending: Vec<_> = articles
                .iter()
                .enumerate()
                .filter(|(_, article)| article.is_none())
                .map(|(position, _)| position)
                .collect();
            let connections = usize::from(server.connection_cap(self.servers));
            let lanes = connections.min(pending.len().div_ceil(DEPTH)).max(1);
            let batch = pending.len().div_ceil(lanes).min(MAX_WAVE / lanes).max(1);
            for wave in pending.chunks(batch * lanes) {
                let (global_limit, available) = self.controls().await?;
                if !available[index] {
                    break;
                }
                let start = worker::Date::now().as_millis();
                let source = &*self;
                let responses = join_all(wave.chunks(batch).map(|positions| async move {
                    let ids: Vec<_> = positions
                        .iter()
                        .map(|&position| segments[position].message_id.as_str())
                        .collect();
                    retry_batch(source, index, &ids).await
                }))
                .await;
                if self.cancel.is_cancelled() {
                    return Err(StorageError::Cancelled);
                }
                let mut wire_bytes = 0u64;
                for (positions, response) in wave.chunks(batch).zip(responses) {
                    wire_bytes += response.bytes;
                    for (&position, reply) in positions.iter().zip(response.replies) {
                        match reply {
                            Reply::Received(article) => articles[position] = Some(article),
                            Reply::Missing => {}
                            Reply::Error => errors[position] = true,
                        }
                    }
                }
                let elapsed = worker::Date::now().as_millis().saturating_sub(start).max(1);
                let sent = wire_bytes * 1_000;
                let provider = u64::from(server.bytes_per_second);
                let provider_delay = if provider == 0 {
                    0
                } else {
                    sent.div_ceil(provider).saturating_sub(elapsed)
                };
                let mut remaining = sent.saturating_sub(elapsed * u64::from(global_limit));
                let mut limit = global_limit;
                let deadline = worker::Date::now().as_millis() + provider_delay;
                loop {
                    let now = worker::Date::now().as_millis();
                    let global_delay = if limit == 0 {
                        0
                    } else {
                        remaining.div_ceil(u64::from(limit))
                    };
                    let delay = global_delay.max(deadline.saturating_sub(now));
                    if wire_bytes != 0 {
                        let rate = sent / now.saturating_sub(start).max(1).saturating_add(delay);
                        self.db
                            .download_sample(self.id, progress, rate)
                            .await
                            .map_err(|_| download_error("could not record download progress"))?;
                    }
                    if delay == 0 {
                        break;
                    }
                    let wait = delay.min(5_000);
                    self.wait(wait).await?;
                    remaining = if limit == 0 {
                        0
                    } else {
                        remaining.saturating_sub(wait * u64::from(limit))
                    };
                    limit = self.controls().await?.0;
                }
            }
        }
        if articles
            .iter()
            .zip(errors)
            .any(|(article, failed)| article.is_none() && failed)
        {
            return Err(download_error(
                "provider errors prevented confirming whether some articles are missing",
            ));
        }
        Ok(articles.into())
    }
}

fn download_error(message: &str) -> StorageError {
    StorageError::Backend {
        operation: "download articles",
        message: message.to_owned(),
    }
}

/// Position at a committed multipart boundary. The next step can refetch
/// an article split by that boundary without re-fetching preceding parts.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Cursor {
    segment: usize,
    consumed: usize,
    pub offset: u64,
    pub received: u64,
    pub meta: Option<ArticleMeta>,
    pub partial: bool,
}

pub struct Data {
    pub cursor: Cursor,
    pub body: Vec<u8>,
    pub done: bool,
}

struct FileStream<'a> {
    source: ArticleSource<'a>,
    file: &'a nzb_index::NzbFile,
    cursor: Cursor,
    buffered: VecDeque<Option<Article>>,
    max_size: u64,
    // Each service wave is bounded by both provider connections and body bytes.
    fetched: usize,
    wave_limit: usize,
    prior: u64,
}

impl FileStream<'_> {
    async fn append(&mut self, body: &mut Vec<u8>) -> nzb_storage::Result<bool> {
        let segments = self.file.segments();
        while body.len() < PART_SIZE {
            if self.source.cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            let remaining = PART_SIZE - body.len();
            if self.buffered.is_empty() {
                if self.cursor.segment == segments.len() {
                    if let Some(meta) = &self.cursor.meta {
                        self.fill_gap(meta.size, remaining, body);
                    }
                    break;
                }
                // Avoid speculative re-fetches at part boundaries. The NZB size is
                // only a hint, so the buffer and cursor also handle split articles.
                let expected = segments[self.cursor.segment].bytes.max(1);
                let count = remaining
                    .div_ceil(expected.min(PART_SIZE as u64) as usize)
                    .clamp(1, self.wave_limit);
                let end = (self.cursor.segment + count).min(segments.len());
                self.fetched += end - self.cursor.segment;
                if self.fetched > 1_024 {
                    return Err(download_error(
                        "too many segments in a single multipart part",
                    ));
                }
                self.buffered = self
                    .source
                    .fetch(
                        &segments[self.cursor.segment..end],
                        self.prior + self.cursor.received,
                    )
                    .await?;
            }

            let Some(article) = self.buffered.front().and_then(Option::as_ref) else {
                if self.cursor.consumed != 0 {
                    return Err(download_error(
                        "cannot resume the article at a multipart boundary",
                    ));
                }
                self.cursor.partial = true;
                self.advance();
                continue;
            };
            let meta = &article.meta;
            if let Some(first) = &self.cursor.meta {
                if first.name != meta.name || first.size != meta.size {
                    return Err(download_error(
                        "yEnc filename or size changed within a file",
                    ));
                }
            } else {
                if meta.size > self.max_size {
                    return Err(download_error(
                        "decoded file exceeds the size advertised by its index",
                    ));
                }
                self.cursor.meta = Some(meta.clone());
            }
            let accounted = meta.offset + self.cursor.consumed as u64;
            if accounted < self.cursor.offset || self.cursor.consumed > article.body.len() {
                return Err(download_error("overlapping or out-of-order yEnc segments"));
            }
            if accounted > self.cursor.offset {
                self.fill_gap(accounted, remaining, body);
                continue;
            }
            let start = self.cursor.consumed;
            let end = (start + remaining).min(article.body.len());
            body.extend_from_slice(&article.body[start..end]);
            let added = (end - start) as u64;
            self.cursor.offset += added;
            self.cursor.received += added;
            self.cursor.consumed = end;
            if end == article.body.len() {
                self.advance();
            }
        }
        Ok(self.cursor.segment == segments.len()
            && self
                .cursor
                .meta
                .as_ref()
                .is_none_or(|meta| self.cursor.offset == meta.size))
    }

    fn advance(&mut self) {
        self.buffered.pop_front();
        self.cursor.segment += 1;
        self.cursor.consumed = 0;
    }

    fn fill_gap(&mut self, end: u64, remaining: usize, body: &mut Vec<u8>) {
        let count = end.saturating_sub(self.cursor.offset).min(remaining as u64);
        self.cursor.partial |= count != 0;
        self.cursor.offset += count;
        body.resize(body.len() + count as usize, 0);
    }
}

pub async fn next_part(
    env: &Env,
    context: &crate::pipeline::Phase<'_>,
    file: &nzb_index::NzbFile,
    servers: &[config::Server],
    (cursor, prior): (Cursor, u64),
    concurrent: bool,
) -> Result<Data> {
    if servers.is_empty() {
        return Err(error("Configure a Usenet server before downloading"));
    }
    let mut download = FileStream {
        source: ArticleSource::new(env, context, servers)?,
        file,
        cursor,
        buffered: VecDeque::new(),
        max_size: file
            .total_bytes()
            .saturating_mul(4)
            .saturating_add(32 * 1024 * 1024),
        fetched: 0,
        prior,
        wave_limit: if concurrent { 4 } else { MAX_WAVE },
    };
    let mut body = Vec::with_capacity(PART_SIZE);
    let done = download
        .append(&mut body)
        .await
        .map_err(|err| error(err.to_string()))?;
    Ok(Data {
        cursor: download.cursor,
        body,
        done,
    })
}

impl<'a> ArticleSource<'a> {
    fn new(
        env: &'a Env,
        context: &'a crate::pipeline::Phase<'_>,
        servers: &'a [config::Server],
    ) -> Result<Self> {
        Ok(Self {
            service: env.service("ARTICLES")?,
            env,
            db: context.db,
            id: context.id,
            servers,
            cancel: &context.cancel,
            controls: None,
        })
    }
}

pub struct FileProbe {
    pub meta: ArticleMeta,
    pub parity_header: bool,
}

pub async fn probe_file(
    env: &Env,
    context: &crate::pipeline::Phase<'_>,
    file: &nzb_index::NzbFile,
    servers: &[config::Server],
    progress: u64,
) -> Option<FileProbe> {
    let first = file.segments().first()?;
    let mut source = ArticleSource::new(env, context, servers).ok()?;
    let article = source
        .fetch(std::slice::from_ref(first), progress)
        .await
        .ok()?
        .pop_front()??;
    if article.meta.offset != 0 || (article.body.len() < 64 && article.meta.size >= 64) {
        return None;
    }
    Some(FileProbe {
        meta: article.meta,
        parity_header: nzb_par2::probe_set_id(&article.body).is_some(),
    })
}

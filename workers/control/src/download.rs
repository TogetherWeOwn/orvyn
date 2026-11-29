use std::{collections::VecDeque, num::NonZeroU16, time::Duration};

use futures_util::future::{join_all, select, Either};
use nzb_index::NzbSegment;
use nzb_storage::{CancellationToken, StorageError, PART_SIZE};
use nzb_transport::{
    nntp::{Error as NntpError, Limits, Request as NntpRequest, Response as NntpResponse},
    workers::{Client, ConnectionLimit},
    yenc,
};
use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;
use worker::{Delay, Env, Fetcher, Method, Request, RequestInit, Response, Result};

use crate::{bounded, config, db::Db, error};

const DEPTH: usize = 4;
const MAX_BATCH: usize = 16;
const MAX_WAVE: usize = 16;
const ARTICLE_BYTES: usize = 2 * 1024 * 1024;
const MAX_METADATA: usize = 16 * 1024;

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
struct Envelope {
    articles: Vec<Option<ArticleMeta>>,
    wire_bytes: u32,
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
        let response = match read_batch(&mut request, &env).await {
            Ok(response) => response,
            Err(_) => Response::error("Article batch unavailable", 502)?,
        };
        Ok(response.into())
    }
}

async fn read_batch(request: &mut Request, env: &Env) -> Result<Response> {
    if request.method() != Method::Post || request.path() != "/articles" {
        return Response::error("Unknown article route", 404);
    }
    let batch: Batch = serde_json::from_slice(&bounded(request.stream()?, MAX_METADATA).await?)
        .map_err(|_| error("invalid article batch"))?;
    if batch.ids.is_empty() || batch.ids.len() > MAX_BATCH {
        return Err(error("invalid article batch size"));
    }
    let db = Db::new(env)?;
    let settings = config::snapshot(env, &db, &batch.job).await?;
    let server = settings
        .servers
        .get(batch.server)
        .ok_or_else(|| error("no such provider"))?;
    let origin = server.origin().map_err(|e| error(e.to_string()))?;
    let route = server.route().map_err(|e| error(e.to_string()))?;
    let credentials = server.credentials().map_err(|e| error(e.to_string()))?;
    let limits = Limits::new(DEPTH, ARTICLE_BYTES).map_err(|e| error(e.to_string()))?;
    let mut client = Client::connect(
        &origin,
        &route,
        credentials.as_ref(),
        &ConnectionLimit::new(NonZeroU16::MIN),
        limits,
        Duration::from_secs(30),
    )
    .await
    .map_err(|e| error(e.to_string()))?;
    let mut envelope = Envelope {
        articles: Vec::with_capacity(batch.ids.len()),
        wire_bytes: 0,
    };
    let mut output = Vec::new();
    // Pipeline several batches under one signed-in session. Limit each
    // NNTP pipeline separately from the bytes returned by the service call.
    for ids in batch.ids.chunks(DEPTH) {
        let requests: Vec<_> = ids.iter().map(|id| NntpRequest::Body(id)).collect();
        let replies = client
            .pipeline(&requests)
            .await
            .map_err(|e| error(e.to_string()))?;
        for reply in replies {
            match reply {
                Ok(NntpResponse::Body(body)) => {
                    envelope.wire_bytes += body.len() as u32;
                    let article = decode(&body);
                    envelope.articles.push(article.map(|article| {
                        output.push(article.body);
                        article.meta
                    }));
                }
                Err(NntpError::Unavailable(_)) => envelope.articles.push(None),
                _ => return Err(error("server rejected article batch")),
            }
        }
    }
    let _ = client.quit().await;

    let header = serde_json::to_vec(&envelope).map_err(|_| error("invalid article metadata"))?;
    let mut bytes =
        Vec::with_capacity(4 + header.len() + output.iter().map(Vec::len).sum::<usize>());
    bytes.extend_from_slice(&(header.len() as u32).to_le_bytes());
    bytes.extend(header);
    for part in output {
        bytes.extend(part);
    }
    Response::from_bytes(bytes)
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

async fn fetch_batch(
    service: &Fetcher,
    id: &str,
    server: usize,
    ids: &[&str],
) -> Result<(Vec<Option<Article>>, u32)> {
    let batch = Batch {
        job: id.to_owned(),
        server,
        ids: ids.iter().map(|id| (*id).to_owned()).collect(),
    };
    let body = serde_json::to_string(&batch).map_err(|_| error("invalid article request"))?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post).with_body(Some(body.into()));
    let mut result = service
        .fetch("https://articles.internal/articles", Some(init))
        .await?;
    if result.status_code() != 200 {
        return Err(error("article service unavailable"));
    }
    let bytes = bounded(result.stream()?, ids.len() * ARTICLE_BYTES + MAX_METADATA).await?;
    let (length, bytes) = bytes
        .split_first_chunk::<4>()
        .ok_or_else(|| error("truncated article batch"))?;
    let (header, mut payload) = bytes
        .split_at_checked(u32::from_le_bytes(*length) as usize)
        .ok_or_else(|| error("truncated article metadata"))?;
    let envelope: Envelope =
        serde_json::from_slice(header).map_err(|_| error("invalid article response"))?;
    if envelope.articles.len() != ids.len() {
        return Err(error("invalid article count"));
    }
    let mut articles = Vec::new();
    for meta in envelope.articles {
        let article = if let Some(meta) = meta {
            let (body, remaining) = payload
                .split_at_checked(meta.bytes)
                .ok_or_else(|| error("truncated article data"))?;
            payload = remaining;
            Some(Article {
                meta,
                body: body.to_vec(),
            })
        } else {
            None
        };
        articles.push(article);
    }
    if !payload.is_empty() {
        return Err(error("unexpected article data"));
    }
    Ok((articles, envelope.wire_bytes))
}

struct ArticleSource<'a> {
    service: Fetcher,
    env: &'a Env,
    db: &'a Db,
    id: &'a str,
    servers: &'a [config::Server],
    cancel: &'a CancellationToken,
    bandwidth: Option<(u64, config::Bandwidth)>,
}

impl ArticleSource<'_> {
    async fn limit(&mut self) -> nzb_storage::Result<u32> {
        loop {
            if self.cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            let now = worker::Date::now().as_millis();
            let bandwidth = match self.bandwidth {
                Some((at, state)) if now.saturating_sub(at) < 1_000 => state,
                _ => {
                    let state = config::live_bandwidth(self.env, self.db)
                        .await
                        .map_err(|_| download_error("could not read the bandwidth limit"))?;
                    self.bandwidth = Some((now, state));
                    state
                }
            };
            if !bandwidth.paused {
                return Ok(bandwidth.bytes_per_second);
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
            let connections = usize::from(server.connections);
            let lanes = connections.min(pending.len().div_ceil(DEPTH)).max(1);
            let batch = pending.len().div_ceil(lanes).min(MAX_WAVE / lanes).max(1);
            for wave in pending.chunks(batch * lanes) {
                let global_limit = self.limit().await?;
                let start = worker::Date::now().as_millis();
                let source = &*self;
                let responses = join_all(wave.chunks(batch).map(|positions| async move {
                    let ids: Vec<_> = positions
                        .iter()
                        .map(|&position| segments[position].message_id.as_str())
                        .collect();
                    match fetch_batch(&source.service, source.id, index, &ids).await {
                        Err(_) if !source.cancel.is_cancelled() => {
                            Delay::from(Duration::from_millis(250)).await;
                            fetch_batch(&source.service, source.id, index, &ids).await
                        }
                        result => result,
                    }
                }))
                .await;
                let mut wire_bytes = 0u64;
                for (positions, response) in wave.chunks(batch).zip(responses) {
                    match response {
                        Ok((replies, bytes)) => {
                            wire_bytes += u64::from(bytes);
                            for (&position, reply) in positions.iter().zip(replies) {
                                articles[position] = reply;
                            }
                        }
                        Err(_) => {
                            wire_bytes += (positions.len() * ARTICLE_BYTES) as u64;
                            for &position in positions {
                                errors[position] = true;
                            }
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
                    limit = self.limit().await?;
                }
            }
        }
        if articles
            .iter()
            .zip(errors)
            .any(|(article, failed)| article.is_none() && failed)
        {
            return Err(download_error("a provider could not finish the batch"));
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
        source: ArticleSource {
            service: env.service("ARTICLES")?,
            env,
            db: context.db,
            id: context.id,
            servers,
            cancel: &context.cancel,
            bandwidth: None,
        },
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

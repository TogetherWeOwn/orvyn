use std::{collections::VecDeque, num::NonZeroU16, time::Duration};

use futures_util::{future::join_all, stream};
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

const DEPTH: usize = 2;
const ARTICLE_BYTES: usize = 2 * 1024 * 1024;
const MAX_RESPONSE: usize = DEPTH * ARTICLE_BYTES + 4096;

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
    let batch: Batch = serde_json::from_slice(&bounded(request.stream()?, 4096).await?)
        .map_err(|_| error("invalid article batch"))?;
    if batch.ids.is_empty() || batch.ids.len() > DEPTH {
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
    let requests: Vec<_> = batch.ids.iter().map(|id| NntpRequest::Body(id)).collect();
    let replies = client
        .pipeline(&requests)
        .await
        .map_err(|e| error(e.to_string()))?;
    let _ = client.quit().await;

    let mut envelope = Envelope {
        articles: Vec::with_capacity(replies.len()),
        wire_bytes: 0,
    };
    let mut output = Vec::new();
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
    let bytes = bounded(result.stream()?, MAX_RESPONSE).await?;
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
    id: &'a str,
    servers: &'a [config::Server],
    cancel: &'a CancellationToken,
}

impl ArticleSource<'_> {
    async fn fetch(
        &self,
        segments: &[NzbSegment],
    ) -> nzb_storage::Result<VecDeque<Option<Article>>> {
        let mut articles: Vec<_> = (0..segments.len()).map(|_| None).collect();
        let mut errors = vec![false; segments.len()];
        for (index, server) in self.servers.iter().enumerate() {
            let pending: Vec<_> = articles
                .iter()
                .enumerate()
                .filter(|(_, article)| article.is_none())
                .map(|(position, _)| position)
                .collect();
            for wave in pending.chunks(DEPTH * usize::from(server.connections)) {
                if self.cancel.is_cancelled() {
                    return Err(StorageError::Cancelled);
                }
                let start = worker::Date::now().as_millis();
                let responses = join_all(wave.chunks(DEPTH).map(|positions| async move {
                    let ids: Vec<_> = positions
                        .iter()
                        .map(|&position| segments[position].message_id.as_str())
                        .collect();
                    fetch_batch(&self.service, self.id, index, &ids).await
                }))
                .await;
                let mut wire_bytes = 0u64;
                for (positions, response) in wave.chunks(DEPTH).zip(responses) {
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
                if server.bytes_per_second != 0 {
                    let elapsed = worker::Date::now().as_millis().saturating_sub(start);
                    let period = (wire_bytes * 1000).div_ceil(u64::from(server.bytes_per_second));
                    let delay = Delay::from(Duration::from_millis(period.saturating_sub(elapsed)));
                    futures_util::future::select(
                        std::pin::pin!(self.cancel.cancelled()),
                        std::pin::pin!(delay),
                    )
                    .await;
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

struct FileStream<'a> {
    source: ArticleSource<'a>,
    segments: &'a [NzbSegment],
    db: &'a Db,
    prior: u64,
    position: usize,
    buffered: VecDeque<Option<Article>>,
    offset: u64,
    received: u64,
    max_size: u64,
    meta: Option<ArticleMeta>,
    partial: bool,
}

impl FileStream<'_> {
    async fn next(&mut self) -> nzb_storage::Result<Option<Vec<u8>>> {
        loop {
            if self.source.cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            if let Some(item) = self.buffered.front() {
                let Some(article) = item else {
                    self.partial = true;
                    self.buffered.pop_front();
                    continue;
                };
                let meta = &article.meta;
                if let Some(first) = &self.meta {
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
                    self.meta = Some(meta.clone());
                }
                if meta.offset < self.offset {
                    return Err(download_error("overlapping or out-of-order yEnc segments"));
                }
                if meta.offset > self.offset {
                    return Ok(Some(self.fill_gap(meta.offset)));
                }
                let article = self
                    .buffered
                    .pop_front()
                    .flatten()
                    .expect("front article exists");
                self.offset += article.body.len() as u64;
                self.received += article.body.len() as u64;
                return Ok(Some(article.body));
            }
            if self.position == self.segments.len() {
                if let Some(meta) = &self.meta {
                    if self.offset < meta.size {
                        return Ok(Some(self.fill_gap(meta.size)));
                    }
                }
                return Ok(None);
            }
            let end = (self.position + DEPTH * 4).min(self.segments.len());
            self.buffered = self
                .source
                .fetch(&self.segments[self.position..end])
                .await?;
            if self.position.is_multiple_of(DEPTH * 4 * 8) {
                self.db
                    .progress(self.source.id, "Downloading", self.prior + self.received)
                    .await
                    .map_err(|_| download_error("could not persist progress"))?;
            }
            self.position = end;
        }
    }

    fn fill_gap(&mut self, end: u64) -> Vec<u8> {
        self.partial = true;
        let count = (end - self.offset).min(256 * 1024);
        self.offset += count;
        vec![0; count as usize]
    }
}

pub struct FileResult {
    pub bytes: u64,
    pub filename: Option<String>,
    pub complete: bool,
}

pub async fn stage_file(
    env: &Env,
    context: &crate::pipeline::Phase<'_>,
    job: &mut nzb_storage::StagingJob<'_, nzb_storage::workers::R2Store, crate::db::Journal<'_>>,
    prior: u64,
    file: &nzb_index::NzbFile,
    servers: &[config::Server],
) -> Result<FileResult> {
    if servers.is_empty() {
        return Err(error("Configure a Usenet server before downloading"));
    }
    let mut body = FileStream {
        source: ArticleSource {
            service: env.service("ARTICLES")?,
            id: context.id,
            servers,
            cancel: &context.cancel,
        },
        segments: file.segments(),
        db: context.db,
        prior,
        position: 0,
        buffered: VecDeque::new(),
        offset: 0,
        received: 0,
        max_size: file
            .total_bytes()
            .saturating_mul(4)
            .saturating_add(32 * 1024 * 1024),
        meta: None,
        partial: false,
    };
    let input = stream::try_unfold(&mut body, |body| async {
        Ok(body.next().await?.map(|chunk| (chunk, body)))
    });
    let artifact = job
        .stage("file", input)
        .await
        .map_err(|e| error(e.to_string()))?;
    Ok(FileResult {
        bytes: artifact.bytes(),
        complete: body.meta.is_some() && !body.partial,
        filename: body.meta.map(|meta| meta.name),
    })
}

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    num::NonZeroU16,
    pin::pin,
    rc::{Rc, Weak},
    time::Duration,
};

use futures_channel::{mpsc, oneshot};
use futures_util::{
    future::{join_all, select, Either},
    lock::{Mutex, MutexGuard},
    SinkExt, StreamExt,
};
pub use nzb_core::loss::Loss;
#[cfg(feature = "articles-worker")]
use nzb_core::observability::Observation;
use nzb_core::{
    article_batch::Batch,
    article_name::{ArticleName, FileMismatch},
    lane_slots::{Claim, Slots},
    observability, provider_shards as shards,
};
use nzb_index::NzbSegment;
use nzb_storage::{CancellationToken, StorageError, PART_SIZE};
use nzb_transport::{
    nntp::{Error as NntpError, Limits, Request as NntpRequest, Response as NntpResponse},
    workers::{Client, ConnectionLimit, Error as ConnectError},
    yenc,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[cfg(feature = "articles-worker")]
use wasm_bindgen::prelude::*;
#[cfg(feature = "articles-worker")]
use worker::{durable_object, DurableObject};
use worker::{Delay, Env, Fetcher, Method, Request, Response, Result, State};

mod provider_gate;

use crate::{
    bounded, config,
    db::{Db, PendingCounters, ServerCounters, ServerTotals},
    error,
    part_crc::PartCrc,
    pipeline::{DigestCheckpoint, DownloadHash, Phase},
};

const MAX_BATCH: usize = 16;
const MAX_WAVE: usize = 16;
const GROUPED_ARTICLE_SLOTS: usize = 12;
pub(crate) const PROOF_CONNECTIONS: usize = 4;
pub(crate) const ARTICLE_BYTES: usize = 2 * 1024 * 1024;
/// The JavaScript buffer of each response being read. Three lanes read nine at once, next to the unpacker.
const RESPONSE_READ: u32 = 256 * 1024;
const MAX_METADATA: usize = 16 * 1024;
const RAW_ARTICLES: &str = "x-raw-articles";
/// Set on every answer while a connection limit pauses the provider.
const CONNECTION_LIMIT: &str = "x-connection-limit";
const IDLE_SESSION_MS: u64 = 30_000;
const ACTIVE_SESSION_MS: u64 = 5_000;
const CAPACITY_WAIT_MS: u64 = 10_000;
const UNREAD_BATCH_SECONDS: u64 = 30;
/// Lanes ask the provider's original object here. An Articles version that never frees an unread batch does not know this route,
/// so it refuses a lane before it sets anything aside for it.
const LANE_ARTICLES: &str = "lane-articles";
pub(crate) const CAPACITY_POLL_MS: u64 = 20;
const RECLAIM_POLL_MS: u64 = 500;
const CLOSE_POLLS: usize = 25;
/// How long connections stay set aside for a reader, so that a batch that was refused finds
/// one when it is sent again.
const RESERVE_MS: u64 = 1_500;
/// How long a provider may take to notice that an object lost its sockets.
const SETTLE_MS: u64 = 1_000;
/// Storage key of what must outlive a restart: the original object's lease counts, and
/// `SOCKETS_OPEN` while an object may have sockets.
const LEDGER: &str = "leases";
const LIMITED: &str = "limited";
const SOCKETS_OPEN: u64 = 1 << 32;
/// Marks a real cooldown 503 reply so report callers do not retry it as a runtime error.
const COOLDOWN: &str = "x-provider-cooldown";
/// Marks a 500 settings-error reply whose versioned report was already handled (not retryable).
const REPORT_HANDLED: &str = "x-provider-report-handled";
/// Storage key of the cooldown after a connection limit, which holds back every account.
const RETRY_AFTER: &str = "retry_after";
/// How long a connection limit counts, as a cooldown or as a lower cap.
const LIMIT_MS: u64 = 60_000;
/// The answer to a lease request while the original object reads alone, because the provider
/// allows fewer connections than the cap.
const READ_ALONE: u16 = 421;
const CONTROL_REFRESH_MS: u64 = 5_000;
const RATE_SAMPLE_MS: u64 = 3_000;
const STATS_FLUSH_MS: u64 = 15_000;

thread_local! {
    static UNSAVED_COUNTERS: RefCell<PendingCounters> = const { RefCell::new(PendingCounters::new()) };
    static RATE_SAMPLED: RefCell<(String, u64)> = const { RefCell::new((String::new(), 0)) };
    static GROUPED_ARTICLES: Slots = const { Slots::new(GROUPED_ARTICLE_SLOTS) };
    /// The configuration key, read once. It keeps a stored digest from confirming a guessed password.
    static LOGIN_KEY: Cell<[u8; 32]> = const { Cell::new([0; 32]) };
}

/// Server counters one step has not written yet. Lanes share an isolate, so each step keeps its
/// own: no other lane can take them, and a checkpoint covers everything its step has read.
pub(crate) struct StepCounters {
    servers: RefCell<PendingCounters>,
    since: Cell<u64>,
    /// Held while counters are being written, so a checkpoint waits for a write that has them.
    writing: Mutex<()>,
}

impl StepCounters {
    /// Starts with what the last write of an earlier step could not save.
    pub(crate) fn begin() -> Self {
        Self {
            servers: RefCell::new(UNSAVED_COUNTERS.take()),
            since: Cell::new(worker::Date::now().as_millis()),
            writing: Mutex::new(()),
        }
    }

    fn add(&self, server: &config::Server, generation: u32, counters: &ServerCounters) {
        let mut servers = self.servers.borrow_mut();
        if servers.is_empty() {
            self.since.set(worker::Date::now().as_millis());
        }
        let mut totals = ServerTotals::default();
        totals.add(counters);
        servers.add((server.host_key(), server.port, Some(generation)), &totals);
    }

    /// Puts back counters that could not be written.
    pub(crate) fn restore(&self, unsaved: PendingCounters) {
        self.since.set(worker::Date::now().as_millis());
        self.servers.borrow_mut().append(unsaved);
    }

    async fn flush(&self, db: &Db) {
        let servers = self.servers.take();
        if db.add_server_stats(&servers).await.is_err() {
            observability::note("server_counters_write_failed");
            self.restore(servers);
        }
    }

    async fn flush_due(&self, db: &Db) {
        let age = worker::Date::now()
            .as_millis()
            .saturating_sub(self.since.get());
        if self.servers.borrow().is_empty() || age < STATS_FLUSH_MS {
            return;
        }
        if let Some(_writing) = self.writing.try_lock() {
            self.flush(db).await;
        }
    }

    pub(crate) async fn finish(self, db: &Db) {
        self.flush(db).await;
        UNSAVED_COUNTERS.with_borrow_mut(|unsaved| unsaved.append(self.servers.into_inner()));
    }

    /// Takes the counters to write together with a part checkpoint, once no other write has them.
    /// A resumed step does not read a checkpointed part again, so its counters must not live only
    /// in this isolate. Keep the guard until they are written or restored.
    pub(crate) async fn checkpoint(&self) -> (MutexGuard<'_, ()>, PendingCounters) {
        let writing = self.writing.lock().await;
        (writing, self.servers.take())
    }
}

fn rate_sample_due(id: &str, now: u64) -> bool {
    RATE_SAMPLED.with_borrow_mut(|(job, sampled)| {
        if job == id && now.saturating_sub(*sampled) < RATE_SAMPLE_MS {
            return false;
        }
        id.clone_into(job);
        *sampled = now;
        true
    })
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ProviderAction {
    Test { message_id: Option<String> },
    Block { seconds: u16 },
    Unblock,
    Disconnect,
}

#[derive(Deserialize, Serialize)]
struct ProviderCommand {
    host: String,
    port: u16,
    #[serde(flatten)]
    action: ProviderAction,
}

impl ProviderCommand {
    fn find<'a>(&self, settings: &'a config::ArticleSettings) -> Option<&'a config::Server> {
        settings
            .servers
            .iter()
            .find(|server| server.port == self.port && server.host_key() == self.host)
    }
}

/// What a lane object asks the provider's original object for: its connections, and
/// optionally the failure its last batch met, which the original object records.
#[derive(Serialize, Deserialize)]
struct LeaseRequest {
    job: String,
    server: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot: Option<String>,
    shard: u8,
    shards: u8,
    cap: u8,
    /// Sockets the object has open or is about to open.
    holding: u16,
    /// Both attempts at a report carry the same ID. Lanes that send it also
    /// know how to report a cooldown, so its absence is meaningful.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    report: Option<u64>,
    /// An outage, which every version of the original object records. Older lane objects name a
    /// refused login or connection limit here as well.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<FailureKind>,
    /// A refused login or connection limit. An original object from before `cooldown` may take the
    /// account from the job's present settings and holds back every account after a limit, so it
    /// must not find these in `failure`. It ignores this field and starts no cooldown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refused: Option<FailureKind>,
    /// The storage key and length of the failed account's or endpoint's own cooldown. It starts
    /// instead of the failure's when the job is not known to run with the settings that failed.
    /// The live policy can change the length of an outage's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cooldown: Option<(String, u64)>,
    /// After a connection limit, how many of the `holding` sockets are not connected. Older lane
    /// objects do not say, so their limit pauses the provider, and do not know `READ_ALONE`.
    #[serde(default)]
    limited: Option<usize>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum FailureKind {
    Limit,
    Auth,
    Other,
}

impl From<&NntpError> for FailureKind {
    fn from(error: &NntpError) -> Self {
        match error {
            NntpError::ServerConnectionLimit(_) => Self::Limit,
            NntpError::Authentication(_) => Self::Auth,
            _ => Self::Other,
        }
    }
}

pub use nzb_core::article_name::ArticleMeta;

struct Article {
    meta: ArticleMeta,
    body: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    articles: Vec<Option<T>>,
    wire_bytes: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wire_ms: Option<u32>,
    #[serde(default)]
    errors: Vec<usize>,
    #[serde(default)]
    blocked: bool,
    #[serde(default)]
    unavailable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    present: Vec<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    counters: Option<ServerCounters>,
}

#[derive(Serialize, Deserialize)]
struct RawEnvelope {
    batch: Envelope<usize>,
    counters: ServerCounters,
}

impl RawEnvelope {
    fn empty(count: usize) -> Self {
        Self {
            batch: Envelope {
                articles: vec![None; count],
                wire_bytes: 0,
                wire_ms: Some(0),
                errors: Vec::new(),
                blocked: false,
                unavailable: false,
                present: Vec::new(),
                counters: None,
            },
            counters: ServerCounters::default(),
        }
    }

    fn append(&mut self, lane: Self) {
        let offset = self.batch.articles.len();
        self.batch.articles.extend(lane.batch.articles);
        self.batch.wire_bytes += lane.batch.wire_bytes;
        self.batch.wire_ms = self
            .batch
            .wire_ms
            .zip(lane.batch.wire_ms)
            .map(|(total, ms)| total.saturating_add(ms));
        self.batch
            .errors
            .extend(lane.batch.errors.into_iter().map(|index| offset + index));
        self.batch
            .present
            .extend(lane.batch.present.into_iter().map(|index| offset + index));
        self.batch.blocked |= lane.batch.blocked;
        self.batch.unavailable |= lane.batch.unavailable;
        self.counters.bytes += lane.counters.bytes;
        self.counters.articles_ok += lane.counters.articles_ok;
        self.counters.articles_missing += lane.counters.articles_missing;
        self.counters.errors += lane.counters.errors;
    }

    fn decoded(&self) -> Envelope<ArticleMeta> {
        Envelope {
            articles: vec![None; self.batch.articles.len()],
            wire_bytes: self.batch.wire_bytes,
            wire_ms: self.batch.wire_ms,
            errors: self.batch.errors.clone(),
            blocked: self.batch.blocked,
            unavailable: self.batch.unavailable,
            present: self.batch.present.clone(),
            counters: None,
        }
    }

    fn outcome(&self) -> observability::ArticleBatchOutcome {
        let count = self.batch.articles.len();
        observability::ArticleBatchOutcome {
            missing: (self.counters.articles_missing as usize).min(count),
            provider_errors: self.batch.errors.len().min(count),
            ..observability::ArticleBatchOutcome::default()
        }
    }
}

#[cfg(feature = "articles-worker")]
#[wasm_bindgen]
#[derive(Default)]
pub struct ArticleService;

#[cfg(feature = "articles-worker")]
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
        let context = Observation::request("articles", article_route(&request), &request, true);
        let response = observability::http(context, async {
            let response = match route_batch(&mut request, &env).await {
                Ok(response) => Ok(response),
                Err(_) => Response::error("Article batch unavailable", 502),
            }?;
            let status = response.status_code();
            if status >= 500 && status != 503 {
                crate::analytics::record_failure(&env, "articles", status);
            }
            Ok(response)
        })
        .await?;
        Ok(response.into())
    }
}

fn article_route(request: &Request) -> &'static str {
    match request.path().as_str() {
        path if batch_route(path).is_some() => "/articles",
        "/lane" => "/lane",
        "/original" => "/original",
        "/provider" => "/provider",
        "/lease" => "/lease",
        "/lease-report" => "/lease-report",
        "/release" => "/release",
        "/satellite" => "/satellite",
        _ => "unknown",
    }
}

fn batch_route(path: &str) -> Option<&'static str> {
    match path {
        "/articles" => Some("articles"),
        "/lane-articles" => Some(LANE_ARTICLES),
        _ => None,
    }
}

async fn route_batch(request: &mut Request, env: &Env) -> Result<Response> {
    if request.method() == Method::Post && request.path() == "/provider" {
        let bytes = bounded(request.stream()?, 1024).await?;
        let command: ProviderCommand =
            serde_json::from_slice(&bytes).map_err(|_| error("invalid provider control"))?;
        let settings = config::ArticleSettings::current(env, &Db::new(env)?).await?;
        let Some(server) = command.find(&settings) else {
            return crate::api::failure("Saved server is unavailable", 404);
        };
        return provider_object(
            env,
            server,
            "provider",
            std::str::from_utf8(&bytes).map_err(|_| error("invalid provider control"))?,
            0,
        )
        .await;
    }
    let Some(route) = batch_route(&request.path()).filter(|_| request.method() == Method::Post)
    else {
        return Response::error("Unknown article route", 404);
    };
    let bytes = bounded(request.stream()?, MAX_METADATA).await?;
    let mut batch = parse_batch(&bytes)?;
    let db = Db::new(env)?;
    let Some(settings) =
        config::ArticleSettings::for_route(env, &db, &batch.job, &mut batch.snapshot).await?
    else {
        return job_stopped();
    };
    let server = provider(&settings, batch.server)?;
    provider_batch(
        env,
        server,
        route,
        &serde_json::to_string(&batch)?,
        batch.shard,
    )
    .await
}

/// A lane takes this as an error it may try again, not as an article its provider lacks.
fn job_stopped() -> Result<Response> {
    Response::error("Job stopped or has new settings", 409)
}

async fn decode_batch(
    env: &Env,
    payload: &mut BatchBody,
    count: usize,
    stat: bool,
) -> Result<(Envelope<ArticleMeta>, Vec<Vec<u8>>, ServerCounters)> {
    let raw = payload.header::<RawEnvelope>().await?;
    if raw.batch.articles.len() != count {
        return Err(error("invalid article response"));
    }
    let mut outcome = raw.outcome();
    let mut envelope = raw.decoded();
    let mut counters = raw.counters;
    let mut output = Vec::new();
    let mut scratch = if matches!(&payload.stream, BodyStream::Byob(_)) {
        let capacity = raw
            .batch
            .articles
            .iter()
            .flatten()
            .copied()
            .take_while(|&len| len <= ARTICLE_BYTES)
            .max()
            .unwrap_or(0);
        vec![0; capacity]
    } else {
        Vec::new()
    };
    for (position, len) in raw.batch.articles.into_iter().enumerate() {
        if let Some(len) = len {
            if len > ARTICLE_BYTES {
                return Err(error("invalid article response"));
            }
            let article = match &mut payload.stream {
                BodyStream::Byob(reader) => {
                    let body = &mut scratch[..len];
                    read_byob_part(reader, body).await?;
                    decode(body)
                }
                BodyStream::Chunks(_) => decode(&payload.part(len).await?),
            };
            match article {
                Ok(article) => {
                    envelope.articles[position] = Some(article.meta);
                    output.push(article.body);
                    counters.articles_ok += 1;
                }
                Err(reason) => {
                    counters.errors += 1;
                    outcome.record_rejection(reason);
                }
            }
        }
    }
    payload.finish().await?;
    if !stat {
        observability::article_batch_outcome(env, outcome);
    }
    Ok((envelope, output, counters))
}

async fn record_stats(db: &Db, server: &config::Server, counters: &ServerCounters) {
    if db.record_server_stats(server, counters).await.is_err() {
        observability::note("server_counters_write_failed");
    }
}

async fn provider_object(
    env: &Env,
    server: &config::Server,
    route: &str,
    body: &str,
    shard: u8,
) -> Result<Response> {
    let mut name = server.connection_group();
    if shard != 0 {
        name.extend(['#', char::from(b'0' + shard)]);
    }
    crate::runtime::object(env, "PROVIDERS", &name)?
        .fetch_with_request(Request::new_with_init(
            &format!("https://provider.internal/{route}"),
            &crate::runtime::post(body)?,
        )?)
        .await
}

/// Sends a batch to the provider object `shard`. An articles version without leases does not
/// know the first two routes, so it answers 404 before it opens a socket. Its original object
/// then reads alone on the caller's `route`, once no other object has a socket it cannot know
/// about.
async fn provider_batch(
    env: &Env,
    server: &config::Server,
    route: &str,
    body: &str,
    shard: u8,
) -> Result<Response> {
    const { assert!(shards::MAX_SHARDS == 4) };
    let routes = [
        ("lane", shard),
        ("original", 0),
        ("release", 1),
        ("release", 2),
        ("release", 3),
        ("release", 4),
    ];
    for (leased, to) in routes.into_iter().skip(usize::from(shard == 0)) {
        let reply = provider_object(env, server, leased, body, to).await?;
        match reply.status_code() {
            404 => {}
            200 if leased == "release" => {}
            _ => return Ok(reply),
        }
    }
    provider_object(env, server, route, body, 0).await
}

fn proof_host(env: &Env, server: &config::Server) -> bool {
    env.var("PROVIDER_SHARD_ZONE").is_ok_and(|value| {
        server
            .host_key()
            .split_once('.')
            .is_some_and(|(label, zone)| {
                zone == value.to_string()
                    && label.len() == 8
                    && label.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
    })
}

pub(crate) fn lane_provider<'a>(
    env: &Env,
    servers: &'a [config::Server],
) -> Option<&'a config::Server> {
    if !env
        .var("PROVIDER_LANE_SOCKET")
        .is_ok_and(|value| value.to_string() == "1")
    {
        return None;
    }
    let mut enabled = servers.iter().filter(|server| server.enabled);
    let server = enabled.next()?;
    (enabled.next().is_none()
        && usize::from(server.connection_cap(servers)) == PROOF_CONNECTIONS
        && server.policy.quota_bytes == 0
        && proof_host(env, server))
    .then_some(server)
}

pub async fn provider_command(
    env: &Env,
    server: &config::Server,
    action: ProviderAction,
) -> Result<Response> {
    let command = ProviderCommand {
        host: server.host_key(),
        port: server.port,
        action,
    };
    let body = serde_json::to_string(&command).map_err(|_| error("invalid provider control"))?;
    let init = crate::runtime::post(&body)?;
    let mut response = env
        .service("ARTICLES")?
        .fetch("https://articles.internal/provider", Some(init))
        .await?;
    let status = response.status_code();
    if status >= 400 {
        let body = response.json::<serde_json::Value>().await.ok();
        let message = body
            .as_ref()
            .and_then(|body| body["error"].as_str())
            .unwrap_or("Provider operation failed");
        return crate::api::failure(message, status);
    }
    // Service binding responses have immutable headers.
    let headers = response.headers().entries().collect();
    Ok(response.with_headers(headers))
}

fn parse_batch(bytes: &[u8]) -> Result<Batch> {
    let batch: Batch = serde_json::from_slice(bytes).map_err(|_| error("invalid article batch"))?;
    if batch.ids.is_empty() || batch.ids.len() > MAX_BATCH {
        return Err(error("invalid article batch size"));
    }
    if batch.shard > shards::MAX_SHARDS
        || batch.shards > shards::MAX_SHARDS
        || batch.shard > batch.shards
    {
        return Err(error("invalid provider shard"));
    }
    Ok(batch)
}

fn provider(settings: &config::ArticleSettings, index: usize) -> Result<&config::Server> {
    settings
        .servers
        .get(index)
        .ok_or_else(|| error("no such provider"))
}

#[cfg_attr(feature = "articles-worker", durable_object(alarm))]
pub struct ProviderConnections {
    state: State,
    env: Env,
    connections: ConnectionLimit,
    in_flight: Rc<Cell<usize>>,
    connection_peaks: RefCell<(String, [usize; config::MAX_SERVERS])>,
    /// A list, because an object has few endpoints and a map makes the Worker larger.
    sessions: RefCell<Vec<(String, u16, Weak<CancellationToken>)>>,
    idle: RefCell<Vec<IdleSession>>,
    idle_alarm: Mutex<IdleAlarm>,
    /// Connections the running batches may open or have open.
    promised: Rc<Cell<usize>>,
    /// The original object's ledger of connections leased to lane objects.
    leases: RefCell<shards::Leases>,
    /// A lane serializes its requests, so only its latest report can be retried.
    reported: [Cell<Option<u64>>; shards::MAX_SHARDS as usize],
    sockets_open: Cell<bool>,
    /// Until when the provider may still count sockets this object lost all at once.
    settled: Cell<u64>,
    /// The connections the provider accepted when it last refused one over its limit, and until
    /// when they are the cap. Without any the provider is paused. Lane objects only know that.
    limited: Cell<(usize, u64)>,
    /// The stored `LEDGER`, once read.
    saved: Cell<Option<u64>>,
    /// The sockets a lane object may have open, and until when it need not ask again.
    held: Cell<(u16, u64)>,
    /// The account and endpoint whose cooldowns the original object checked for `held`, and
    /// whether it ignored penalties.
    held_for: RefCell<Option<(Cooldown, bool)>>,
    /// How many requests for a lease got none, and how many commands came from the owner. What
    /// the original object answered before the last of them does not count any more.
    refusals: Cell<u32>,
    /// Until when the original object keeps a connection for its own reads, and until when it
    /// leaves the others to the lane objects because they have too few.
    reserved: Cell<u64>,
    short: Cell<u64>,
    asking: futures_util::lock::Mutex<()>,
    leasing: Rc<Cell<usize>>,
}

#[derive(Default)]
struct IdleAlarm {
    scheduled: Option<u64>,
    earliest: u64,
}

struct IdleSession {
    server: config::Server,
    client: Client,
    expires: u64,
}

#[cfg(feature = "articles-worker")]
impl DurableObject for ProviderConnections {
    fn new(state: State, env: Env) -> Self {
        LOGIN_KEY.set(config::config_key(&env).unwrap_or_default());
        Self {
            state,
            connections: ConnectionLimit::new(const { NonZeroU16::new(4).unwrap() })
                .with_byob_reads(crate::runtime::byob_reads(&env)),
            env,
            in_flight: Rc::new(Cell::new(0)),
            connection_peaks: RefCell::default(),
            sessions: RefCell::default(),
            idle: RefCell::default(),
            idle_alarm: Mutex::default(),
            promised: Rc::new(Cell::new(0)),
            leases: RefCell::default(),
            reported: Default::default(),
            sockets_open: Cell::new(false),
            settled: Cell::new(0),
            limited: Cell::default(),
            saved: Cell::new(None),
            held: Cell::default(),
            held_for: RefCell::default(),
            refusals: Cell::default(),
            reserved: Cell::default(),
            short: Cell::default(),
            asking: futures_util::lock::Mutex::new(()),
            leasing: Rc::new(Cell::new(0)),
        }
    }

    async fn fetch(&self, mut request: Request) -> Result<Response> {
        let operation = article_route(&request);
        let context = Observation::request("provider_connections", operation, &request, true);
        let mut response = observability::http(context, self.serve(&mut request)).await?;
        if self.allowed(1) == 0 {
            // Fails on an answer that another object gave, which has it already.
            let _ = response.headers_mut().set(CONNECTION_LIMIT, "1");
        }
        if let Ok(metrics) = self.env.analytics_engine(crate::analytics::METRICS) {
            let _ = worker::AnalyticsEngineDataPointBuilder::new()
                .indexes([operation])
                .add_blob("provider_request")
                .add_blob(operation)
                .add_double(response.status_code())
                .write_to(&metrics);
        }
        Ok(response)
    }

    async fn alarm(&self) -> Result<Response> {
        let context = Observation::background("provider_connections", "idle connections");
        observability::background(context, self.expire_idle()).await
    }
}

impl ProviderConnections {
    async fn serve(&self, request: &mut Request) -> Result<Response> {
        self.load().await?;
        let path = request.path();
        if self.settling()
            && !matches!(
                path.as_str(),
                "/provider" | "/satellite" | "/lease" | "/lease-report"
            )
        {
            return Response::error("Provider is busy", 429);
        }
        if request.method() == Method::Post && matches!(path.as_str(), "/provider" | "/satellite") {
            let bytes = bounded(request.stream()?, 1024).await?;
            let command =
                serde_json::from_slice(&bytes).map_err(|_| error("invalid provider control"))?;
            let forward = (path == "/provider").then_some(bytes.as_slice());
            return self.manage(command, forward).await;
        }
        if request.method() == Method::Post && matches!(path.as_str(), "/lease" | "/lease-report") {
            let bytes = bounded(request.stream()?, 1024).await?;
            let lease =
                serde_json::from_slice(&bytes).map_err(|_| error("invalid provider lease"))?;
            return self.lease(lease).await;
        }
        if request.method() == Method::Post && path == "/release" {
            if self.leasing.get() != 0 {
                return Response::error("Provider is busy", 429);
            }
            self.held.take();
            self.idle.borrow_mut().clear();
            if !self.closed_to(0).await || self.leasing.get() != 0 {
                return Response::error("Provider is busy", 429);
            }
            return Response::empty();
        }
        let known = batch_route(&path).is_some() || matches!(path.as_str(), "/original" | "/lane");
        if request.method() != Method::Post || !known {
            return Response::error("Unknown provider route", 404);
        }
        let mut batch = parse_batch(&bounded(request.stream()?, MAX_METADATA).await?)?;
        if path != "/lane" {
            (batch.shard, batch.shards) = (0, 0);
        }
        let db = Db::new(&self.env)?;
        let settings =
            config::ArticleSettings::for_batch(&self.env, &db, &batch.job, &mut batch.snapshot);
        let Some((snapshot, current)) = settings.await? else {
            return job_stopped();
        };
        let server = provider(&snapshot, batch.server)?;
        let live = current.saved_server(server).unwrap_or(server);
        let now = worker::Date::now().as_millis();
        if !live.enabled || !live.policy.eligible(batch.posted_at, now) {
            self.close_idle(server);
            return Ok(Response::empty()?.with_status(204));
        }
        let storage = self.state.storage();
        let keys = Cooldown::new(server);
        let first = StoredReads {
            db: &db,
            live,
            storage: &storage,
            keys: &keys,
            now: Some(now),
        };
        if provider_gate::quota(&first, live.policy.quota_bytes != 0)
            .await?
            .is_some()
        {
            self.close_idle(server);
            return Response::error("Provider transfer quota is reached", 423);
        }
        let cap_connections =
            server.connection_cap(snapshot.servers.iter().chain(&current.servers));
        let cap = NonZeroU16::new(u16::from(cap_connections))
            .ok_or_else(|| error("invalid provider cap"))?;
        if batch.shard != 0 {
            // The owner can lower the cap below the number of objects while they read.
            batch.shards = shards::count(batch.shards.into(), cap_connections);
            let moved = batch.shard > batch.shards;
            if moved {
                batch.shard = batch.shards.min(1);
            }
            if moved {
                return self.pass_on(&batch, server).await;
            }
        }
        // Until this batch's sockets are idle or closed, the original object may not take
        // the lease back.
        let leasing = InFlight::new(self.leasing.clone(), usize::from(batch.shard != 0));
        if batch.shard == 0 && provider_gate::cooldown(&first).await?.is_some() {
            self.close_idle(server);
            return Response::error("Provider is cooling down", 503);
        }
        let count = batch.ids.len();
        // The connections this object may open: what the original object did not lease out, or
        // the lease of a lane object, which can shrink while a batch waits.
        let pick = |cap: u8| {
            let usable = if self.settling() {
                0
            } else if batch.shard == 0 {
                let now = worker::Date::now().as_millis();
                self.reserved.set(now + RESERVE_MS);
                let free = self
                    .allowed(cap)
                    .saturating_sub(self.leases.borrow().total());
                if now < self.short.get() {
                    free.min(1)
                } else {
                    free
                }
            } else {
                self.held.get().0.min(cap.into())
            };
            let usable = NonZeroU16::new(usable)?;
            let limit = self.connections.capped(usable);
            let open = limit.occupancy().saturating_sub(self.idle.borrow().len());
            let share = batch.lanes.max(1);
            let share = usize::try_from(share).unwrap_or(usize::MAX);
            let lanes = limit
                .maximum()
                .saturating_sub(open.max(self.promised.get()))
                .min(count)
                .min(usize::from(usable.get()).div_ceil(share));
            (lanes != 0).then(|| (limit, InFlight::new(self.promised.clone(), lanes)))
        };
        let patience = now + CAPACITY_WAIT_MS;
        let mut checked = (0, 0);
        // Set when the batch waited for connections, in which time its job, the live settings,
        // the quota and the cooldown can change.
        let mut waited = false;
        let (mut limit, mut promise) = loop {
            if batch.shard != 0 {
                let lease = self.renew_lease(
                    &batch,
                    server,
                    live.policy.disable_penalties,
                    cap_connections,
                    &mut checked,
                );
                match lease.await {
                    Ok(delayed) => waited |= delayed,
                    Err(status) => {
                        self.close_idle(server);
                        if status == READ_ALONE {
                            // The original object takes this one's lease back first.
                            drop(leasing);
                            batch.shard = 0;
                            return self.pass_on(&batch, server).await;
                        }
                        return Response::error("Provider is busy", status);
                    }
                }
            } else if self.leases.borrow().total() != 0 {
                waited = true;
                self.reclaim(server).await?;
            }
            let picked = pick(cap_connections);
            let full = picked.is_none();
            if let Some(picked) = picked.filter(|_| self.in_flight.get() + count <= MAX_WAVE) {
                break picked;
            }
            if worker::Date::now().as_millis() >= patience {
                return Response::error("Provider is busy", 429);
            }
            waited = true;
            let poll = if full && self.leases.borrow().total() != 0 {
                RECLAIM_POLL_MS
            } else {
                CAPACITY_POLL_MS
            };
            Delay::from(Duration::from_millis(poll)).await;
        };
        let reservation = InFlight::new(self.in_flight.clone(), count);
        // Use the same live settings for the route, reuse and any later socket-close check.
        let current = if waited {
            let settings =
                config::ArticleSettings::for_batch(&self.env, &db, &batch.job, &mut batch.snapshot);
            let Some((_, fresh)) = settings.await? else {
                return job_stopped();
            };
            fresh
        } else {
            current
        };
        let selected = server;
        let server = server.with_proxy(current.outbound_proxy.as_ref());
        let server = server.as_ref();
        let saved = current.saved_server(server);
        let live = saved.unwrap_or(server);
        let now = worker::Date::now().as_millis();
        if !live.enabled || !live.policy.eligible(batch.posted_at, now) {
            self.close_idle(server);
            return Ok(Response::empty()?.with_status(204));
        }
        if waited {
            let now_cap = server.connection_cap(snapshot.servers.iter().chain(&current.servers));
            if usize::from(now_cap) < limit.maximum() {
                drop(promise);
                let Some(picked) = pick(now_cap) else {
                    return Response::error("Provider is busy", 429);
                };
                (limit, promise) = picked;
            }
        }
        let second = StoredReads {
            db: &db,
            live,
            storage: &storage,
            keys: &keys,
            now: None,
        };
        let refuse = |reason| {
            self.close_idle(server);
            match reason {
                provider_gate::Refusal::QuotaReached => {
                    Response::error("Provider transfer quota is reached", 423)
                }
                provider_gate::Refusal::CoolingDown => {
                    Response::error("Provider is cooling down", 503)
                }
                provider_gate::Refusal::JobChanged => job_stopped(),
            }
        };
        if let Some(reason) =
            provider_gate::recheck(&second, live.policy.quota_bytes != 0, waited).await?
        {
            return refuse(reason);
        }
        let session = self.session(server);
        let keep = saved.is_some_and(|live| {
            live.with_proxy(current.outbound_proxy.as_ref())
                .same_connection(server)
        });
        let hold_ms = if live.policy.reuse_connections {
            IDLE_SESSION_MS
        } else {
            ACTIVE_SESSION_MS
        };
        let lanes = promise.1;
        self.sockets_open.set(true);
        self.save().await?;
        // Last, because every read above can take long enough for the job to change.
        let settings =
            config::ArticleSettings::for_batch(&self.env, &db, &batch.job, &mut batch.snapshot);
        let settings = settings.await;
        // The last read also covers a kept socket, which skips the check
        // after waiting for a new connection. Retry with a consistent policy.
        let can_read = |next: &config::ArticleSettings| {
            current.same_batch(next, &snapshot, selected)
                && live
                    .policy
                    .eligible(batch.posted_at, worker::Date::now().as_millis())
        };
        if !matches!(&settings, Ok(Some((_, verified))) if can_read(verified)) {
            drop(promise);
            self.forget_sockets().await?;
            settings?;
            return job_stopped();
        }
        let charges = (0..lanes)
            .map(|_| Cell::new(crate::provider_usage::Transfer::default()))
            .collect::<Vec<_>>();
        let reused_peak = Cell::new(0);
        // The batch's answer once the check after a dead kept connection failed or found the job
        // stopped. The other lanes then ask the provider for nothing more, but a login already
        // under way ends, because its refusal still has to start a cooldown.
        let ended = RefCell::new(None::<Result<Response>>);
        let halted = || ended.borrow().is_some();
        let fetch = async {
            futures_util::future::try_join_all(charges.iter().enumerate().map(|(lane, charged)| {
                let ids = &batch.ids[count * lane / lanes..count * (lane + 1) / lanes];
                let limit = &limit;
                let reused_peak = &reused_peak;
                let (second, refuse) = (&second, &refuse);
                let (db, batch, ended, halted) = (&db, &batch, &ended, &halted);
                async move {
                    let limit = &limit.lane();
                    let client = self.take_idle(server, keep, limit.maximum());
                    let reused = client.is_some();
                    if reused {
                        reused_peak.set(reused_peak.get().max(limit.occupancy()));
                    } else if limit
                        .wait_for_slot(patience, CAPACITY_POLL_MS, halted)
                        .await
                        && !halted()
                    {
                        // take_idle may have retired an expired client whose socket is still closing.
                        let still_current = async {
                            let mut expected = batch.snapshot.clone();
                            let settings = config::ArticleSettings::for_batch(
                                &self.env,
                                db,
                                &batch.job,
                                &mut expected,
                            )
                            .await?;
                            // A lane shares its batch's cap, route, and accounting.
                            // Retry the whole batch if the live settings changed.
                            Ok(settings.is_some_and(|(_, refreshed)| can_read(&refreshed)))
                        };
                        match provider_gate::after_slot(
                            second,
                            live.policy.quota_bytes != 0,
                            still_current,
                        )
                        .await
                        {
                            Ok(None) => {}
                            Ok(Some(reason)) => {
                                ended.borrow_mut().get_or_insert_with(|| refuse(reason));
                            }
                            Err(err) => {
                                ended.borrow_mut().get_or_insert(Err(err));
                            }
                        }
                    }
                    let first = read_articles(
                        server, ids, batch.stat, limit, charged, client, keep, halted,
                    )
                    .await?;
                    if reused
                        && first.envelope.batch.errors.len() == ids.len()
                        && matches!(
                            first.failure,
                            Some(NntpError::Closed | NntpError::Io(_) | NntpError::Timeout)
                        )
                    {
                        if !halted() {
                            // The dead connection may have taken its whole timeout to fail.
                            let mut expected = batch.snapshot.clone();
                            let settings = config::ArticleSettings::for_batch(
                                &self.env,
                                db,
                                &batch.job,
                                &mut expected,
                            )
                            .await;
                            let answer = match settings {
                                Ok(Some((_, fresh))) if !halted() && can_read(&fresh) => {
                                    return read_articles(
                                        server, ids, batch.stat, limit, charged, None, keep, halted,
                                    )
                                    .await;
                                }
                                Ok(_) => job_stopped(),
                                Err(err) => Err(err),
                            };
                            ended.borrow_mut().get_or_insert(answer);
                        }
                        // A dead kept connection is no failure of the provider.
                        Ok(ReadBatch {
                            failure: None,
                            ..first
                        })
                    } else {
                        Ok(first)
                    }
                }
            }))
            .await
        };
        let result = match select(pin!(session.cancelled()), pin!(fetch)).await {
            Either::Left(_) => None,
            Either::Right((result, _)) => Some(result),
        };
        let mut transfer = crate::provider_usage::Transfer::default();
        for lane in charges {
            let lane = lane.get();
            transfer.bytes += lane.bytes;
            transfer.tried += lane.tried;
            transfer.failed += lane.failed;
        }
        // A failed write ends the batch only after a refused login has started its cooldown.
        let mut usage = Ok(());
        if !batch.stat && transfer.tried != 0 {
            let host = server.host_key();
            let port = server.port;
            let transfer_db = Db::new(&self.env)?;
            let record = async move {
                crate::provider_usage::record(&transfer_db, &host, port, transfer).await
            };
            if live.policy.quota_bytes != 0 {
                usage = record.await;
            } else {
                self.state.wait_until(observability::capture(async move {
                    if record.await.is_err() {
                        observability::note("provider_usage_write_failed");
                    }
                }));
            }
        }
        let Some(result) = result else {
            usage?;
            return Response::error("Provider sessions were disconnected", 409);
        };
        let results = result?;
        self.record_connection_peak(&batch, cap, limit.peak().max(reused_peak.get()));
        if results
            .iter()
            .all(|lane| matches!(lane.failure, Some(NntpError::LocalConnectionLimit)))
        {
            usage?;
            // Halted lanes also report a local capacity failure without dialing.
            // The idle alarm may have run while the replacement was reserved.
            drop(promise);
            self.forget_sockets().await?;
            return ended
                .into_inner()
                .unwrap_or_else(|| Response::error("Provider is busy", 429));
        }
        if let Some(class) = results.iter().find_map(|lane| lane.cause) {
            observability::note(class);
        }
        let mut combined = RawEnvelope::empty(0);
        let mut output = Vec::new();
        let mut idle = Vec::new();
        let mut failure = None;
        let mut refused = 0;
        for mut lane in results {
            if matches!(lane.failure, Some(NntpError::ServerConnectionLimit(_))) {
                refused += 1;
            }
            if matches!(lane.failure, Some(NntpError::LocalConnectionLimit)) {
                lane.envelope.batch.unavailable = false;
            }
            combined.append(lane.envelope);
            output.extend(lane.output);
            idle.extend(lane.idle);
            if lane.failure.as_ref().is_some_and(|err| match err {
                NntpError::LocalConnectionLimit => false,
                NntpError::ServerConnectionLimit(_) => true,
                NntpError::Authentication(_) => {
                    !matches!(failure, Some(NntpError::ServerConnectionLimit(_)))
                }
                _ => failure.is_none(),
            }) {
                failure = lane.failure;
            }
        }
        // After a connection limit, the connections that this batch does not have. One that died
        // counts too, because nothing shows that the provider would accept it again.
        let limited = if refused == 0 { 0 } else { lanes - idle.len() };
        // Whether the provider goes on with fewer connections after a limit.
        let mut lowered = false;
        if batch.shard == 0 {
            let failure = failure.as_ref().map(FailureKind::from);
            let mut scope = Some(LimitScope::Account);
            let open = limited != 0 && self.accepted(limited) != 0;
            if !open {
                // Saved first, so that the account waits however the next check ends.
                keys.record(&storage, &live.policy, failure, LimitScope::Account)
                    .await?;
                scope = None;
            }
            if limited != 0 && !halted() {
                let settings = config::ArticleSettings::for_batch(
                    &self.env,
                    &db,
                    &batch.job,
                    &mut batch.snapshot,
                );
                match settings.await {
                    Ok(Some(_)) => {
                        lowered = self.lower(cap_connections, limited) && open;
                        storage.put(LIMITED, self.limited.get()).await?;
                        scope = (!lowered).then_some(LimitScope::Host);
                    }
                    Ok(None) => {
                        ended.replace(Some(job_stopped()));
                    }
                    Err(_) => observability::note("provider_limit_scope_unknown"),
                }
            }
            if let Some(scope) = scope {
                keys.record(&storage, &live.policy, failure, scope).await?;
            }
        } else if let Some(failure) = &failure {
            // The original object owns the cooldowns. It records the failure and the next
            // lease tells every object about it.
            let reply = self
                .ask_lease(
                    &batch,
                    server,
                    (cap_connections, limited),
                    Some((failure.into(), &live.policy)),
                )
                .await;
            lowered = limited != 0 && matches!(reply, Ok(()) | Err(READ_ALONE | 429));
            if !matches!(reply, Ok(()) | Err(204 | 409 | READ_ALONE | 429 | 503)) {
                observability::note("provider_failure_report_lost");
            }
        }
        usage?;
        if let Some(answer) = ended.into_inner() {
            return answer;
        }
        if !idle.is_empty() {
            let mut alarm = self.idle_alarm.lock().await;
            let expires = worker::Date::now().as_millis() + hold_ms;
            if self.schedule_idle_alarm(&mut alarm, expires).await.is_ok()
                && !session.is_cancelled()
            {
                self.idle
                    .borrow_mut()
                    .extend(idle.into_iter().map(|client| IdleSession {
                        server: server.clone(),
                        client,
                        expires,
                    }));
            }
        }
        drop(promise);
        if lowered {
            // The refused logins only found every allowed connection taken.
            if refused == lanes {
                return Response::error("Provider is busy", 429);
            }
            combined.batch.blocked = false;
            combined.batch.unavailable = false;
        }
        let mut outcome = combined.outcome();
        if batch.send_raw(snapshot.download.direct_decode) {
            let mut response = self.send_batch(&combined, output, reservation)?;
            response.headers_mut().set(RAW_ARTICLES, "1")?;
            if batch.stat {
                observability::article_batch_outcome(&self.env, outcome);
            }
            return Ok(response);
        }
        let mut envelope = combined.decoded();
        let mut counters = combined.counters;
        let positions = combined
            .batch
            .articles
            .into_iter()
            .enumerate()
            .filter_map(|(index, len)| len.map(|_| index));
        let decoded = positions
            .zip(output)
            .filter_map(|(index, body)| match decode(&body) {
                Ok(article) => {
                    envelope.articles[index] = Some(article.meta);
                    counters.articles_ok += 1;
                    Some(article.body)
                }
                Err(reason) => {
                    counters.errors += 1;
                    outcome.record_rejection(reason);
                    None
                }
            })
            .collect();
        if batch.return_counters {
            envelope.counters = Some(counters);
        } else {
            record_stats(&db, server, &counters).await;
        }
        let response = self.send_batch(&envelope, decoded, reservation)?;
        observability::article_batch_outcome(&self.env, outcome);
        Ok(response)
    }

    /// A lane that stalls, or was aborted while its articles were on their way, neither reads nor
    /// cancels the body. The object writes the body itself, so it can free the articles and their
    /// room when nobody takes them.
    fn send_batch(
        &self,
        envelope: &impl Serialize,
        output: Vec<Vec<u8>>,
        reservation: InFlight,
    ) -> Result<Response> {
        let header = serde_json::to_vec(envelope).map_err(|_| error("invalid article metadata"))?;
        if header.len() > MAX_METADATA {
            return Err(error("article metadata exceeds size limit"));
        }
        let mut bytes = Vec::with_capacity(4 + header.len());
        bytes.extend_from_slice(&(header.len() as u32).to_le_bytes());
        bytes.extend(header);
        let length = bytes.len() + output.iter().map(Vec::len).sum::<usize>();
        let pipe = worker::worker_sys::FixedLengthStream::new(length as u32)?;
        let writer = pipe.writable().get_writer()?;
        let patience =
            crate::runtime::poll_interval(&self.env, Duration::from_secs(UNREAD_BATCH_SECONDS));
        self.state.wait_until(nzb_transport::workers::write_frames(
            writer,
            std::iter::once(bytes).chain(output),
            reservation,
            patience,
        ));
        Response::from_body(worker::ResponseBody::Stream(pipe.readable()))
    }

    /// Sends a lane object's batch to the object its `shard` now names.
    async fn pass_on(&self, batch: &Batch, server: &config::Server) -> Result<Response> {
        self.close_idle(server);
        let body = serde_json::to_string(batch)?;
        let route = if batch.shard == 0 { "original" } else { "lane" };
        provider_object(&self.env, server, route, &body, batch.shard).await
    }

    async fn expire_idle(&self) -> Result<Response> {
        self.load().await?;
        let mut alarm = self.idle_alarm.lock().await;
        let now = worker::Date::now().as_millis();
        // A late delivery can be just before the next tick. Keep this floor
        // even if the last socket closes and a later batch arms the alarm.
        alarm.scheduled = None;
        alarm.earliest = now.saturating_add(shards::IDLE_CLOSE_MS);
        let next = {
            let mut idle = self.idle.borrow_mut();
            idle.retain(|entry| entry.expires > now);
            idle.iter().map(|entry| entry.expires).min()
        };
        if let Some(next) = next {
            self.schedule_idle_alarm(&mut alarm, next).await?;
            return Response::empty();
        }
        drop(alarm);
        self.closed_to(0).await;
        self.forget_sockets().await?;
        Response::empty()
    }

    /// Clears `SOCKETS_OPEN`, unless this object has sockets, a running batch may open some, or
    /// the provider may still count lost ones.
    async fn forget_sockets(&self) -> Result<()> {
        if !self.settling() && self.holding() == 0 {
            self.sockets_open.set(false);
            self.save().await?;
        }
        Ok(())
    }

    async fn load(&self) -> Result<()> {
        if self.saved.get().is_none() {
            let saved = self.state.storage().get::<u64>(LEDGER).await?.unwrap_or(0);
            let limited = self
                .state
                .storage()
                .get::<(usize, u64)>(LIMITED)
                .await?
                .filter(|(_, until)| *until > worker::Date::now().as_millis())
                .unwrap_or_default();
            if self.saved.get().is_none() {
                self.saved.set(Some(saved));
                self.leases.replace(shards::Leases::restore(saved));
                self.limited.set(limited);
                self.sockets_open.set(saved & SOCKETS_OPEN != 0);
                if self.sockets_open.get() {
                    self.settle();
                }
            }
        }
        Ok(())
    }

    fn settle(&self) {
        self.settled
            .set(worker::Date::now().as_millis() + SETTLE_MS);
    }

    fn settling(&self) -> bool {
        worker::Date::now().as_millis() < self.settled.get()
    }

    async fn save(&self) -> Result<()> {
        let mut ledger = self.leases.borrow().counts();
        if self.sockets_open.get() {
            ledger |= SOCKETS_OPEN;
        }
        // Set first, so a change made during the write is written after it.
        if self.saved.replace(Some(ledger)) != Some(ledger) {
            self.state.storage().put(LEDGER, ledger).await?;
        }
        Ok(())
    }

    /// The most sockets this object has open, or may still open for its running batches.
    fn holding(&self) -> usize {
        let idle = self.idle.borrow().len();
        self.connections.occupancy().max(self.promised.get() + idle)
    }

    /// The connections that all objects have, without the `lost` ones.
    fn accepted(&self, lost: usize) -> usize {
        (self.holding() + usize::from(self.leases.borrow().total())).saturating_sub(lost)
    }

    /// The part of `cap` that the provider's own limit leaves.
    fn allowed(&self, cap: u8) -> u16 {
        let (limit, until) = self.limited.get();
        if worker::Date::now().as_millis() < until {
            limit.min(cap.into()) as u16
        } else {
            cap.into()
        }
    }

    /// Lowers the cap to the connections the provider accepted. Returns false when that leaves
    /// none. A lease can count more connections than are open, so each `lost` one lowers the cap.
    fn lower(&self, cap: u8, lost: usize) -> bool {
        let left = usize::from(self.allowed(cap))
            .saturating_sub(lost)
            .min(self.accepted(lost));
        self.limited
            .set((left, worker::Date::now().as_millis() + LIMIT_MS));
        left != 0
    }

    /// Waits briefly for dropped sockets to finish closing.
    async fn closed_to(&self, target: usize) -> bool {
        for _ in 0..CLOSE_POLLS {
            if self.connections.occupancy() <= target {
                return true;
            }
            Delay::from(Duration::from_millis(CAPACITY_POLL_MS)).await;
        }
        false
    }

    fn close_idle(&self, server: &config::Server) {
        self.idle
            .borrow_mut()
            .retain(|entry| !entry.server.same_endpoint(server));
    }

    fn take_idle(&self, server: &config::Server, keep: bool, cap: usize) -> Option<Client> {
        let now = worker::Date::now().as_millis();
        let mut idle = self.idle.borrow_mut();
        idle.retain(|entry| {
            entry.expires > now
                && (!entry.server.same_endpoint(server)
                    || keep && entry.server.same_connection(server))
        });
        if self.connections.occupancy() > cap {
            idle.clear();
            return None;
        }
        if let Some(index) = idle
            .iter()
            .rposition(|entry| entry.server.same_connection(server))
        {
            return Some(idle.swap_remove(index).client);
        }
        if self.connections.occupancy() == cap {
            idle.pop();
        }
        None
    }

    async fn schedule_idle_alarm(&self, alarm: &mut IdleAlarm, due: u64) -> Result<()> {
        // Coalesce close alarms while keeping the original per-connection expiry for reuse.
        let due = shards::idle_close_tick(due).max(alarm.earliest);
        if alarm.scheduled.is_some_and(|when| when <= due) {
            return Ok(());
        }
        let storage = self.state.storage();
        if let Some(when) = storage
            .get_alarm()
            .await?
            .filter(|when| (alarm.earliest as i64..=due as i64).contains(when))
        {
            alarm.scheduled = Some(when as u64);
            return Ok(());
        }
        storage
            .set_alarm(Duration::from_millis(
                due.saturating_sub(worker::Date::now().as_millis()),
            ))
            .await?;
        alarm.scheduled = Some(due);
        Ok(())
    }

    fn session(&self, server: &config::Server) -> Rc<CancellationToken> {
        let mut sessions = self.sessions.borrow_mut();
        sessions.retain(|(.., token)| token.strong_count() != 0);
        let host = server.host_key();
        let known = sessions
            .iter()
            .find(|(known, port, _)| *known == host && *port == server.port)
            .and_then(|(.., token)| token.upgrade());
        known.unwrap_or_else(|| {
            let token = Rc::new(CancellationToken::new());
            sessions.push((host, server.port, Rc::downgrade(&token)));
            token
        })
    }

    /// Asks the original object for this object's connections, unless it did so just now for the
    /// same account, endpoint and `unpenalized` policy, and returns whether that took any time.
    /// The batch's own last answer counts too, so that waiting batches of two accounts do not ask
    /// in turns: `checked` holds the `refusals` it came after and until when it counts. The error
    /// is the status to answer the batch with, which is 404 when the original object runs a
    /// version without leases.
    async fn renew_lease(
        &self,
        batch: &Batch,
        server: &config::Server,
        unpenalized: bool,
        cap: u8,
        checked: &mut (u32, u64),
    ) -> std::result::Result<bool, u16> {
        let keys = Cooldown::new(server);
        let mut waited = false;
        loop {
            // The answer that another batch waits for may do for this one too.
            if self.asking.try_lock().is_none() {
                drop(self.asking.lock().await);
                waited = true;
            }
            let now = worker::Date::now().as_millis();
            let same = self
                .held_for
                .borrow()
                .as_ref()
                .is_some_and(|(held, ignored)| {
                    held.account == keys.account
                        && held.endpoint == keys.endpoint
                        && *ignored == unpenalized
                });
            let refusals = self.refusals.get();
            let own = checked.0 == refusals && now < checked.1;
            if (same || own) && now < self.held.get().1 {
                return Ok(waited);
            }
            self.ask_lease(batch, server, (cap, 0), None).await?;
            self.held_for
                .replace(Some((Cooldown::new(server), unpenalized)));
            *checked = (refusals, worker::Date::now().as_millis() + shards::LEASE_MS);
            waited = true;
        }
    }

    /// `limited` is what `LeaseRequest` tells of it.
    async fn ask_lease(
        &self,
        batch: &Batch,
        server: &config::Server,
        (cap, limited): (u8, usize),
        failure: Option<(FailureKind, &config::ProviderPolicy)>,
    ) -> std::result::Result<(), u16> {
        // A later answer replaces the lease, so it must not overtake one still on its way.
        let _asking = self.asking.lock().await;
        // Until the answer is here this object opens no more sockets than it reports.
        let holding = self.holding() as u16;
        self.held.set((holding, 0));
        // This counts as refused until the lease is here, however it fails.
        let refusals = self.refusals.get();
        self.refusals.set(refusals + 1);
        let cooldown = failure.and_then(|(failure, policy)| {
            let keys = Cooldown::new(server);
            let (key, length) = keys.penalty(policy, failure, LimitScope::Account)?;
            Some((key.to_owned(), length))
        });
        let report =
            failure.map(|_| (js_sys::Math::random() * js_sys::Number::MAX_SAFE_INTEGER) as u64);
        let (refused, failure) = match failure.map(|(failure, _)| failure) {
            Some(FailureKind::Other) => (None, Some(FailureKind::Other)),
            refused => (refused, None),
        };
        let request = LeaseRequest {
            job: batch.job.clone(),
            server: batch.server,
            snapshot: batch.snapshot.clone(),
            shard: batch.shard,
            shards: batch.shards,
            cap,
            holding,
            report,
            failure,
            refused,
            cooldown,
            limited: Some(limited),
        };
        let body = serde_json::to_string(&request).map_err(|_| 500u16)?;
        // Send retryable reports to `/lease-report`, which older original objects reject
        // with 404 before applying anything. Retry once on transport or generic 5xx failure with
        // the same identity; never retry an application cooldown 503 or a handled settings-error 500.
        // On 404, fall back once to `/lease` without retrying so an older handler never applies
        // the same report twice.
        let is_app_reply = |reply: &Response| {
            reply.status_code() < 500
                || reply.headers().has(COOLDOWN).unwrap_or(false)
                || reply.headers().has(REPORT_HANDLED).unwrap_or(false)
        };
        let send = |route| provider_object(&self.env, server, route, &body, 0);
        let fallback_legacy = || async {
            match send("lease").await {
                Ok(reply) if is_app_reply(&reply) => Ok(reply),
                Ok(mut reply) if reply.status_code() == 503 => {
                    if reply
                        .text()
                        .await
                        .is_ok_and(|text| text == "Provider is cooling down")
                    {
                        Ok(reply)
                    } else {
                        Err(500u16)
                    }
                }
                Ok(_) | Err(_) => Err(500u16),
            }
        };
        let mut reply = if request.report.is_some() {
            match send("lease-report").await {
                Ok(reply) if reply.status_code() == 404 => fallback_legacy().await?,
                Ok(reply) if is_app_reply(&reply) => reply,
                Ok(_) | Err(_) => match send("lease-report").await {
                    Ok(reply) if reply.status_code() == 404 => fallback_legacy().await?,
                    Ok(reply) if is_app_reply(&reply) => reply,
                    Ok(_) | Err(_) => return Err(500),
                },
            }
        } else {
            send("lease").await.map_err(|_| 429u16)?
        };
        if reply.status_code() != 200 {
            if reply.headers().has(CONNECTION_LIMIT).unwrap_or(false) {
                // Only for the answer to this batch, because the next lease tells.
                self.limited
                    .set((0, worker::Date::now().as_millis() + shards::LEASE_MS));
            }
            if reply.headers().has(REPORT_HANDLED).unwrap_or(false) {
                return Err(204);
            }
            return Err(reply.status_code());
        }
        let granted = reply.json::<u16>().await.map_err(|_| 429u16)?;
        let mut renew = worker::Date::now().as_millis() + shards::LEASE_MS;
        if holding > granted {
            // Another object waits for these sockets, so close them and tell it now.
            let promised = self.promised.get();
            let kept = usize::from(granted).saturating_sub(promised);
            if self.idle.borrow().len() > kept {
                self.idle.borrow_mut().truncate(kept);
                self.closed_to(promised + kept).await;
                renew = 0;
            }
        }
        if self.refusals.get() == refusals + 1 {
            self.refusals.set(refusals);
        } else {
            // The original object may have answered before the owner's command.
            renew = 0;
        }
        self.held.set((granted, renew));
        // `renew_lease` notes whom it asked for. The answer to a report is for no other batch.
        self.held_for.take();
        Ok(())
    }

    /// The original object's side of a lease: record the reported failure, then grant the
    /// connections the cap leaves unless the provider is cooling down.
    async fn lease(&self, mut request: LeaseRequest) -> Result<Response> {
        if !(1..=shards::MAX_SHARDS).contains(&request.shard)
            || request.shards > shards::MAX_SHARDS
            || request.shard > request.shards
        {
            return Err(error("invalid provider lease"));
        }
        let db = Db::new(&self.env)?;
        let settings = config::ArticleSettings::for_report(
            &self.env,
            &db,
            &request.job,
            &mut request.snapshot,
        );
        let storage = self.state.storage();
        let reported_slot = &self.reported[usize::from(request.shard - 1)];
        let reported_key = request
            .report
            .map(|_| format!("reported:{}", request.shard));
        let mut duplicate = match (request.report, reported_key.as_deref()) {
            (Some(id), Some(key)) => {
                reported_slot.get() == Some(id) || storage.get::<u64>(key).await? == Some(id)
            }
            _ => false,
        };
        let clear_duplicate = |req: &mut LeaseRequest| {
            req.failure = None;
            req.refused = None;
            req.cooldown = None;
            req.limited = Some(0);
        };
        // Without its settings the job may have stopped or changed accounts, so nothing is granted.
        // The failure then needs its own `cooldown` or settings that are still cached to start one.
        let ((snapshot, current, active), refusal) = match settings.await {
            Ok(settings) => (settings, job_stopped()),
            // Never consult remembered outage policy for a versioned report when settings fail.
            Err(err) if request.report.is_some() => {
                if !duplicate
                    && request
                        .report
                        .is_some_and(|id| reported_slot.get() == Some(id))
                {
                    duplicate = true;
                }
                if !duplicate {
                    if let (Some(id), Some(key)) = (request.report, reported_key.as_deref()) {
                        let prev = reported_slot.replace(Some(id));
                        let saved = async {
                            if let Some((cooldown_key, length)) = &request.cooldown {
                                if *length != 0 {
                                    storage
                                        .put(cooldown_key, worker::Date::now().as_millis() + length)
                                        .await?;
                                }
                            }
                            storage.put(key, id).await
                        }
                        .await;
                        if let Err(write_err) = saved {
                            reported_slot.set(prev);
                            return Err(write_err);
                        }
                    }
                }
                let mut response = Response::error(err.to_string(), 500)?;
                response.headers_mut().set(REPORT_HANDLED, "1")?;
                return Ok(response);
            }
            Err(err) => (
                config::ArticleSettings::remembered(request.snapshot.as_deref()),
                Err(err),
            ),
        };
        // Re-check synchronously after settings.await so overlapping retries cannot double-apply.
        if !duplicate
            && request
                .report
                .is_some_and(|id| reported_slot.get() == Some(id))
        {
            duplicate = true;
        }
        if duplicate {
            clear_duplicate(&mut request);
        }
        let Some(snapshot) = snapshot.filter(|_| active || request.cooldown.is_none()) else {
            if !duplicate {
                let prev = request.report.map(|id| reported_slot.replace(Some(id)));
                let saved = async {
                    if let Some((cooldown_key, length)) = &request.cooldown {
                        // The remembered live settings may be old, so they count only after a read.
                        let length = if refusal.is_ok() {
                            Cooldown::live_length(&current, cooldown_key, *length)
                        } else {
                            *length
                        };
                        if length != 0 {
                            storage
                                .put(cooldown_key, worker::Date::now().as_millis() + length)
                                .await?;
                        }
                    }
                    if let (Some(id), Some(key)) = (request.report, reported_key.as_deref()) {
                        storage.put(key, id).await?;
                    }
                    Ok(())
                }
                .await;
                if let Err(write_err) = saved {
                    if let Some(prev) = prev {
                        reported_slot.set(prev);
                    }
                    return Err(write_err);
                }
            }
            return refusal;
        };
        let server =
            provider(&snapshot, request.server)?.with_proxy(current.outbound_proxy.as_ref());
        let server = server.as_ref();
        let live = current.saved_server(server).unwrap_or(server);
        let keys = Cooldown::new(server);
        let failure = request.failure.or(request.refused);
        let scope = if active {
            LimitScope::Host
        } else {
            LimitScope::Account
        };
        let limited = request.limited.unwrap_or(0);
        let prev_report = if !duplicate {
            request.report.map(|id| reported_slot.replace(Some(id)))
        } else {
            None
        };
        let claim_report = if !duplicate { request.report } else { None };
        let cap_checked = active && limited != 0;
        let lowered = cap_checked && {
            // The lease may be for more connections than the object has.
            let mut leases = self.leases.borrow_mut();
            leases.grant(request.shard, 0, request.holding, request.cap, 0);
            drop(leases);
            self.lower(request.cap, limited)
        };
        let recorded = async {
            if cap_checked {
                storage.put(LIMITED, self.limited.get()).await?;
            }
            if !lowered {
                keys.record(&storage, &live.policy, failure, scope).await?;
            }
            if let (Some(id), Some(key)) = (claim_report, reported_key.as_deref()) {
                storage.put(key, id).await?;
            }
            Ok(())
        }
        .await;
        if let Err(write_err) = recorded {
            if !cap_checked {
                if let Some(prev) = prev_report {
                    reported_slot.set(prev);
                }
            }
            return Err(write_err);
        }
        if !active {
            return refusal;
        }
        let now = worker::Date::now().as_millis();
        let cooling = keys.active(&storage, &live.policy, now).await?;
        if !cooling && self.allowed(request.cap) < request.cap.into() {
            let status = request.limited.map_or(429, |_| READ_ALONE);
            return Response::error("Provider is busy", status);
        }
        let own = self.promised.get() != 0 || now < self.reserved.get();
        let wanted = if cooling || self.settling() {
            0
        } else {
            shards::wanted(
                request.cap.saturating_sub(own.into()),
                request.shards,
                request.shard,
            )
        };
        let grant = || {
            let own = self.holding();
            let mut leases = self.leases.borrow_mut();
            leases.grant(request.shard, wanted, request.holding, request.cap, own)
        };
        let mut granted = grant();
        if granted < wanted {
            if self.promised.get() == 0 {
                self.idle.borrow_mut().clear();
                self.closed_to(0).await;
            }
            self.reclaim(server).await?;
            granted = grant();
            if granted < wanted {
                self.short.set(now + RESERVE_MS);
            }
        }
        self.save().await?;
        match granted {
            0 if cooling => {
                let mut response = Response::error("Provider is cooling down", 503)?;
                response.headers_mut().set(COOLDOWN, "1")?;
                Ok(response)
            }
            0 => Response::error("Provider is busy", 429),
            _ => Response::from_json(&granted),
        }
    }

    /// Takes back the connections of lane objects that read nothing. An object that does
    /// not know the route runs a version that opened none.
    async fn reclaim(&self, server: &config::Server) -> Result<()> {
        let held = self.leases.borrow().shards();
        for (shard, serial) in held {
            let reply = provider_object(&self.env, server, "release", "", shard).await;
            if matches!(reply, Ok(reply) if matches!(reply.status_code(), 200 | 404)) {
                self.leases.borrow_mut().release(shard, serial);
                if self.limited.get().0 != 0 {
                    // The provider may still count the connections that these had.
                    self.settle();
                }
            }
        }
        self.save().await
    }

    fn disconnect(&self, server: &config::Server) {
        if self.holding() != 0 {
            self.settle();
        }
        self.close_idle(server);
        let host = server.host_key();
        let mut sessions = self.sessions.borrow_mut();
        let known = sessions
            .iter()
            .position(|(known, port, _)| *known == host && *port == server.port)
            .map(|index| sessions.swap_remove(index));
        drop(sessions);
        if let Some(session) = known.and_then(|(.., token)| token.upgrade()) {
            session.cancel();
        }
    }

    /// Passes a command to every lane object that holds a lease.
    async fn forward(&self, server: &config::Server, body: Option<&[u8]>) {
        let Some(body) = body else {
            return;
        };
        let targets = self.leases.borrow().shards();
        let Ok(body) = std::str::from_utf8(body) else {
            return;
        };
        for (shard, _) in targets {
            let result = provider_object(&self.env, server, "satellite", body, shard).await;
            if !matches!(result, Ok(response) if (200..300).contains(&response.status_code())) {
                observability::note("provider_command_forward_failed");
            }
        }
    }

    /// Runs a provider command. `raw` is the command as the original object received it,
    /// which it passes on to the lane objects; a lane object gets `None`. The
    /// original object holds the cooldowns, so a lane object only drops its sockets and its
    /// lease.
    async fn manage(&self, command: ProviderCommand, raw: Option<&[u8]>) -> Result<Response> {
        use crate::api::{failure, success};

        let settings = config::ArticleSettings::current(&self.env, &Db::new(&self.env)?).await?;
        let Some(server) = command.find(&settings) else {
            return failure("Saved server is unavailable", 404);
        };
        let server = server.with_proxy(settings.outbound_proxy.as_ref());
        let server = server.as_ref();
        self.held.take();
        self.refusals.set(self.refusals.get() + 1);
        let storage = self.state.storage();
        let keys = Cooldown::new(server);
        let now = worker::Date::now().as_millis();
        match command.action {
            ProviderAction::Disconnect => {
                self.disconnect(server);
                self.forward(server, raw).await;
                success()
            }
            ProviderAction::Block {
                seconds: seconds @ 1..=3600,
            } => {
                self.close_idle(server);
                if raw.is_some() {
                    storage
                        .put(&keys.manual, now + u64::from(seconds) * 1000)
                        .await?;
                }
                self.forward(server, raw).await;
                success()
            }
            ProviderAction::Block { .. } => {
                failure("Choose a block between 1 and 3600 seconds", 400)
            }
            ProviderAction::Unblock => {
                storage
                    .delete_multiple(vec![keys.manual, keys.endpoint, keys.account])
                    .await?;
                let limits = vec![RETRY_AFTER, keys.limit.as_str()];
                let connection_limit_cooldown = Cooldown::any(&storage, limits, now).await?;
                self.forward(server, raw).await;
                Response::from_json(
                    &serde_json::json!({"status": true, "connection_limit_cooldown": connection_limit_cooldown}),
                )
            }
            ProviderAction::Test { message_id } => {
                if message_id.as_deref().is_some_and(|id| {
                    id.len() > 240
                        || !id
                            .strip_prefix('<')
                            .and_then(|id| id.strip_suffix('>'))
                            .is_some_and(|id| {
                                !id.is_empty()
                                    && id.bytes().all(|byte| {
                                        byte.is_ascii_graphic() && !matches!(byte, b'<' | b'>')
                                    })
                            })
                }) {
                    return failure("Provide a valid NNTP Message-ID in angle brackets", 400);
                }
                if keys.active(&storage, &server.policy, now).await? {
                    return failure("Provider is cooling down", 409);
                }
                let cap = server.connection_cap(&settings.servers);
                let spare = || {
                    self.allowed(cap)
                        .saturating_sub(self.leases.borrow().total())
                };
                self.reclaim(server).await?;
                let Some(limit) = NonZeroU16::new(spare())
                    .filter(|spare| usize::from(spare.get()) > self.holding())
                else {
                    return failure("Provider connection capacity is busy", 429);
                };
                let _promise = InFlight::new(self.promised.clone(), 1);
                let connections = self.connections.capped(limit);
                let origin = server
                    .origin()
                    .map_err(|_| error("invalid provider origin"))?;
                let route = server
                    .route()
                    .map_err(|_| error("invalid provider route"))?;
                let credentials = server
                    .credentials()
                    .map_err(|_| error("invalid provider credentials"))?;
                let timeout = Duration::from_secs(u64::from(server.policy.timeout_seconds.min(15)));
                let started = worker::Date::now().as_millis();
                let session = self.session(server);
                let test = async move {
                    match Client::connect(
                        &origin,
                        &route,
                        credentials.as_ref(),
                        &connections,
                        Limits::default(),
                        timeout,
                    )
                    .await
                    {
                        Ok(mut client) => {
                            let connected_ms =
                                worker::Date::now().as_millis().saturating_sub(started);
                            let transfer = if let Some(id) = message_id.as_deref() {
                                let started = worker::Date::now().as_millis();
                                let reply = client.pipeline(&[NntpRequest::Body(id)]).await;
                                let elapsed_ms =
                                    worker::Date::now().as_millis().saturating_sub(started);
                                match reply {
                                    Ok(replies) => {
                                        match replies.into_iter().next() {
                                            Some(Ok(NntpResponse::Body(body))) => {
                                                let bytes = body.len();
                                                Some(serde_json::json!({
                                                    "bytes": bytes, "elapsed_ms": elapsed_ms,
                                                    "mb_s": (elapsed_ms != 0).then_some(bytes as f64 / elapsed_ms as f64 / 1000.0),
                                                }))
                                            }
                                            Some(Err(NntpError::Unavailable(_))) => {
                                                return failure(
                                            "Sample article is unavailable on this provider",
                                            404,
                                        );
                                            }
                                            _ => return failure(
                                                "Provider did not return a bounded sample article",
                                                502,
                                            ),
                                        }
                                    }
                                    Err(_) => {
                                        return failure("Could not read the sample article", 502)
                                    }
                                }
                            } else {
                                None
                            };
                            let transport = match server.transport {
                                config::Transport::DirectTls => "direct_tls",
                                config::Transport::Socks5 { .. } => "socks5_tls",
                            };
                            let _ = client.quit().await;
                            Response::from_json(&serde_json::json!({
                                "status": true, "connected_ms": connected_ms, "transport": transport,
                                "connection_cap": cap, "transfer": transfer,
                            }))
                        }
                        Err(ConnectError::Nntp(NntpError::LocalConnectionLimit)) => {
                            failure("Provider connection capacity is busy", 429)
                        }
                        Err(err) => {
                            let secure_session_failed = "Could not establish a secure NNTP session";
                            let (message, class) = match &err {
                                ConnectError::Nntp(NntpError::Authentication(_)) => (
                                    "Provider rejected the saved credentials",
                                    "provider_test_authentication",
                                ),
                                ConnectError::Nntp(NntpError::ServerConnectionLimit(_)) => (
                                    "Provider reported its connection limit",
                                    "provider_test_connection_limit",
                                ),
                                ConnectError::Proxy(nzb_transport::Socks5Error::Tls) => {
                                    (secure_session_failed, "provider_test_tls")
                                }
                                _ => (secure_session_failed, "provider_test_connection"),
                            };
                            let reason = match err {
                                ConnectError::Nntp(reason) => reason,
                                _ => NntpError::Closed,
                            };
                            keys.record(
                                &storage,
                                &server.policy,
                                Some((&reason).into()),
                                LimitScope::Host,
                            )
                            .await?;
                            observability::deployed_failure(&self.env, 502, class);
                            failure(message, 502)
                        }
                    }
                };
                let cancelled = pin!(session.cancelled());
                let test = pin!(test);
                match select(cancelled, test).await {
                    Either::Left(_) => failure("Provider sessions were disconnected", 409),
                    Either::Right((result, _)) => result,
                }
            }
        }
    }

    fn record_connection_peak(&self, batch: &Batch, cap: NonZeroU16, peak: usize) {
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
            observability::connection_peak(batch.server, peak, cap.get());
        }
    }
}

/// Which accounts of a provider a connection limit holds back.
#[derive(Clone, Copy)]
enum LimitScope {
    /// The one that met it, when its job may have stopped or changed.
    Account,
    /// All of them.
    Host,
}

struct Cooldown {
    /// A refused login. It holds back only that password, so that a corrected one works at once.
    account: String,
    /// The connection limit of a job that stopped. Its account may have been replaced by one
    /// that has connections left, so this holds back only the account that met the limit.
    limit: String,
    endpoint: String,
    manual: String,
}

struct StoredReads<'a> {
    db: &'a Db,
    live: &'a config::Server,
    storage: &'a worker::Storage,
    keys: &'a Cooldown,
    now: Option<u64>,
}

impl provider_gate::Reads for StoredReads<'_> {
    type Error = worker::Error;

    async fn quota_reached(&self) -> Result<bool> {
        Ok(crate::provider_usage::quota_used(self.db, self.live).await?
            >= self.live.policy.quota_bytes)
    }

    async fn cooling_down(&self) -> Result<bool> {
        let now = self.now.unwrap_or_else(|| worker::Date::now().as_millis());
        self.keys.active(self.storage, &self.live.policy, now).await
    }
}

impl Cooldown {
    fn new(server: &config::Server) -> Self {
        let endpoint = format!("{}:{}", server.host_key(), server.port);
        let account = crate::pipeline::hex_bytes(&Sha256::digest(server.login.username.as_bytes()));
        let login = Sha256::new_with_prefix(LOGIN_KEY.get())
            .chain_update(&account)
            .chain_update(&server.login.password)
            .finalize();
        Self {
            account: format!("account:{}", crate::pipeline::hex_bytes(&login)),
            limit: format!("limit:{account}"),
            endpoint: format!("endpoint:{endpoint}"),
            manual: format!("manual:{endpoint}"),
        }
    }

    async fn active(
        &self,
        storage: &worker::Storage,
        policy: &config::ProviderPolicy,
        now: u64,
    ) -> Result<bool> {
        let mut keys = vec![RETRY_AFTER, &self.limit, &self.manual];
        if !policy.disable_penalties {
            keys.extend([self.account.as_str(), self.endpoint.as_str()]);
        }
        Self::any(storage, keys, now).await
    }

    async fn any(storage: &worker::Storage, keys: Vec<&str>, now: u64) -> Result<bool> {
        let values = storage.get_multiple(keys.clone()).await?;
        for key in keys {
            let value = values.get(&key.into());
            if !value.is_undefined() && serde_wasm_bindgen::from_value::<u64>(value)? > now {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The storage key and length of the cooldown that a failure starts.
    fn penalty(
        &self,
        policy: &config::ProviderPolicy,
        failure: FailureKind,
        scope: LimitScope,
    ) -> Option<(&str, u64)> {
        let backoff = u64::from(policy.outage_backoff_seconds) * 1000;
        match failure {
            FailureKind::Limit => Some(match scope {
                LimitScope::Account => (&self.limit, LIMIT_MS),
                LimitScope::Host => (RETRY_AFTER, LIMIT_MS),
            }),
            _ if policy.disable_penalties => None,
            FailureKind::Auth => Some((&self.account, 300_000)),
            FailureKind::Other => (backoff != 0).then_some((&self.endpoint, backoff)),
        }
    }

    /// How long the reported cooldown `key` lasts with the live policy. Its job's settings may be
    /// gone, but an outage's key names the endpoint. Other keys, and an endpoint that is no
    /// longer saved, keep the reported `length`.
    fn live_length(current: &config::ArticleSettings, key: &str, length: u64) -> u64 {
        current
            .servers
            .iter()
            .find_map(|server| {
                let keys = Self::new(server);
                (keys.endpoint == key).then(|| {
                    keys.penalty(&server.policy, FailureKind::Other, LimitScope::Account)
                        .map_or(0, |(_, length)| length)
                })
            })
            .unwrap_or(length)
    }

    async fn record(
        &self,
        storage: &worker::Storage,
        policy: &config::ProviderPolicy,
        failure: Option<FailureKind>,
        scope: LimitScope,
    ) -> Result<()> {
        if let Some((key, length)) =
            failure.and_then(|failure| self.penalty(policy, failure, scope))
        {
            storage
                .put(key, worker::Date::now().as_millis() + length)
                .await?;
        }
        Ok(())
    }
}

struct InFlight(Rc<Cell<usize>>, usize);

impl InFlight {
    fn new(counts: Rc<Cell<usize>>, count: usize) -> Self {
        counts.set(counts.get() + count);
        Self(counts, count)
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.set(self.0.get() - self.1);
    }
}

/// Reads `ids`, and asks for no more of them once the batch is `halted`.
#[allow(
    clippy::too_many_arguments,
    reason = "the connection, its limits and the batch's state are independent"
)]
async fn read_articles(
    server: &config::Server,
    ids: &[String],
    stat: bool,
    connections: &ConnectionLimit,
    charged: &Cell<crate::provider_usage::Transfer>,
    client: Option<Client>,
    keep: bool,
    halted: &dyn Fn() -> bool,
) -> Result<ReadBatch> {
    let origin = server.origin().map_err(|e| error(e.to_string()))?;
    let route = server.route().map_err(|e| error(e.to_string()))?;
    let credentials = server.credentials().map_err(|e| error(e.to_string()))?;
    let depth = usize::from(server.policy.pipeline_depth);
    let limits = Limits::new(depth, ARTICLE_BYTES).map_err(|e| error(e.to_string()))?;
    let mut raw = RawEnvelope::empty(ids.len());
    let envelope = &mut raw.batch;
    let mut output = Vec::new();
    let counters = &mut raw.counters;
    let mut failure = None;
    let mut cause = None;
    let mut idle = None;
    let connected = match client {
        Some(client) => Ok(client),
        None if halted() => Err(ConnectError::Nntp(NntpError::LocalConnectionLimit)),
        None => {
            Client::connect(
                &origin,
                &route,
                credentials.as_ref(),
                connections,
                limits,
                Duration::from_secs(u64::from(server.policy.timeout_seconds)),
            )
            .await
        }
    };
    match connected {
        Ok(mut client) => {
            let capacity = ids.len().min(depth);
            let mut requests = Vec::with_capacity(capacity);
            let mut replies = Vec::with_capacity(capacity);
            for (chunk, ids) in ids.chunks(depth).enumerate() {
                if halted() {
                    break;
                }
                let start = chunk * depth;
                requests.clear();
                requests.extend(ids.iter().map(|id| {
                    if stat {
                        NntpRequest::Stat(id)
                    } else {
                        NntpRequest::Body(id)
                    }
                }));
                let mut meter = charged.get();
                meter.tried += ids.len() as u32;
                meter.failed += ids.len() as u32;
                charged.set(meter);
                let reading = worker::Date::now().as_millis();
                let result = client.pipeline_into(&requests, &mut replies).await;
                let elapsed = worker::Date::now().as_millis().saturating_sub(reading);
                envelope.wire_ms = envelope
                    .wire_ms
                    .map(|ms| ms.saturating_add(u32::try_from(elapsed).unwrap_or(u32::MAX)));
                let next = start + replies.len();
                for (position, reply) in (start..).zip(replies.drain(..)) {
                    match reply {
                        Ok(NntpResponse::Body(body)) => {
                            envelope.wire_bytes += body.len() as u32;
                            let mut meter = charged.get();
                            meter.bytes += body.len() as u32;
                            meter.failed -= 1;
                            charged.set(meter);
                            envelope.articles[position] = Some(body.len());
                            output.push(body);
                        }
                        Ok(NntpResponse::Stat) => envelope.present.push(position),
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
            if failure.is_none() {
                if keep {
                    idle = Some(client);
                } else if client.quit().await.is_err() {
                    counters.errors += 1;
                }
            }
        }
        Err(err) => {
            cause = connect_failure(&err, server);
            failure = Some(match err {
                ConnectError::Nntp(err) => err,
                _ => NntpError::Closed,
            });
            envelope.errors.extend(0..ids.len());
            counters.errors += 1;
        }
    }
    counters.bytes = envelope.wire_bytes;
    envelope.unavailable = failure.is_some();
    envelope.blocked = matches!(
        failure,
        Some(NntpError::ServerConnectionLimit(_) | NntpError::Authentication(_))
    );
    Ok(ReadBatch {
        envelope: raw,
        output,
        failure,
        cause,
        idle,
    })
}

fn connect_failure(err: &ConnectError, server: &config::Server) -> Option<&'static str> {
    Some(match err {
        ConnectError::Nntp(NntpError::LocalConnectionLimit) => return None,
        ConnectError::Nntp(NntpError::Timeout) => "provider_connect_timeout",
        ConnectError::Nntp(_) => "provider_session_failed",
        ConnectError::Proxy(nzb_transport::Socks5Error::Tls) => "provider_tls_failed",
        ConnectError::Proxy(_) => "proxy_handshake_failed",
        _ if matches!(server.transport, config::Transport::Socks5 { .. }) => "proxy_connect_failed",
        _ => "provider_connect_failed",
    })
}

struct ReadBatch {
    envelope: RawEnvelope,
    output: Vec<Vec<u8>>,
    failure: Option<NntpError>,
    cause: Option<&'static str>,
    idle: Option<Client>,
}

struct BatchBody {
    stream: BodyStream,
    pending: Vec<u8>,
    offset: usize,
}

enum BodyStream {
    Chunks(worker::ByteStream),
    Byob(nzb_transport::workers::ByobReader),
}

async fn read_byob_part(
    reader: &mut nzb_transport::workers::ByobReader,
    part: &mut [u8],
) -> Result<()> {
    reader
        .read_exact(part)
        .await
        .map_err(|_| error("invalid article response"))
}

impl BatchBody {
    fn new(response: &mut Response, byob: bool) -> Result<Self> {
        let reader = match response.body() {
            worker::ResponseBody::Stream(stream) if byob => {
                nzb_transport::workers::ByobReader::new(stream, RESPONSE_READ).ok()
            }
            _ => None,
        };
        let stream = match reader {
            Some(reader) => BodyStream::Byob(reader),
            None => BodyStream::Chunks(response.stream()?),
        };
        Ok(Self {
            stream,
            pending: Vec::new(),
            offset: 0,
        })
    }

    async fn part(&mut self, length: usize) -> Result<Vec<u8>> {
        let stream = match &mut self.stream {
            BodyStream::Byob(reader) => {
                let mut part = nzb_unpack::passing_buffer(length);
                read_byob_part(reader, &mut part).await?;
                return Ok(part);
            }
            BodyStream::Chunks(stream) => stream,
        };
        let mut part = Vec::new();
        while part.len() < length {
            if self.offset == self.pending.len() {
                self.pending = stream
                    .next()
                    .await
                    .ok_or_else(|| error("invalid article response"))??;
                self.offset = 0;
            }
            let needed = length - part.len();
            if part.is_empty() && self.offset == 0 && self.pending.len() == length {
                return Ok(std::mem::take(&mut self.pending));
            }
            let count = needed.min(self.pending.len() - self.offset);
            part.extend_from_slice(&self.pending[self.offset..self.offset + count]);
            self.offset += count;
        }
        Ok(part)
    }

    async fn header<T: DeserializeOwned>(&mut self) -> Result<T> {
        let length =
            u32::from_le_bytes(self.part(4).await?.try_into().expect("frame length")) as usize;
        if length > MAX_METADATA {
            return Err(error("invalid article response"));
        }
        let header = self.part(length).await?;
        serde_json::from_slice(&header).map_err(|_| error("invalid article response"))
    }

    async fn article(&mut self, length: usize) -> Result<Vec<u8>> {
        if length > ARTICLE_BYTES {
            return Err(error("invalid article response"));
        }
        self.part(length).await
    }

    async fn finish(&mut self) -> Result<()> {
        if self.offset != self.pending.len() {
            return Err(error("invalid article response"));
        }
        let stream = match &mut self.stream {
            BodyStream::Byob(reader) => {
                return match reader.at_end().await {
                    Ok(true) => Ok(()),
                    _ => Err(error("invalid article response")),
                };
            }
            BodyStream::Chunks(stream) => stream,
        };
        while let Some(chunk) = stream.next().await {
            if !chunk?.is_empty() {
                return Err(error("invalid article response"));
            }
        }
        Ok(())
    }
}

fn decode(body: &[u8]) -> std::result::Result<Article, observability::ArticleRejection> {
    let begin = yenc::begin(body).ok_or(observability::ArticleRejection::Framing)?;
    let raw_name = begin.filename();
    let (decoded, info) = begin.decode_owned().map_err(|err| match err {
        yenc::Error::Checksum { .. } => observability::ArticleRejection::Checksum,
        yenc::Error::Size | yenc::Error::Output => observability::ArticleRejection::Size,
        yenc::Error::Framing(_) => observability::ArticleRejection::Framing,
    })?;
    if info.file_size > (PART_SIZE as u64) * 10_000 {
        return Err(observability::ArticleRejection::Size);
    }
    Ok(Article {
        meta: ArticleMeta {
            name: ArticleName::from_yenc(raw_name),
            offset: info.offset,
            size: info.file_size,
            bytes: info.bytes_written,
            crc32: Some(info.crc32),
            checked: info.checked,
            file_crc32: info.file_crc32,
        },
        body: decoded,
    })
}

enum Reply {
    Received(Fetched),
    Missing,
    Error,
}

enum Fetched {
    Body(Article),
    Present,
}

#[derive(Default)]
struct BatchResult {
    replies: Vec<Reply>,
    bytes: u64,
    blocked: bool,
    unavailable: bool,
    untested: bool,
    /// The provider's live settings kept it from reading: its quota is used up, it is switched
    /// off, or it does not keep articles this old.
    refused: bool,
}

struct LaneProvider {
    connections: ConnectionLimit,
    idle: RefCell<Option<(config::Server, Client)>>,
}

impl LaneProvider {
    async fn fetch(
        &self,
        source: &ArticleSource<'_>,
        index: usize,
        ids: &[&str],
    ) -> Result<BatchResult> {
        let now = worker::Date::now().as_millis();
        let current = match &source.controls {
            Some(controls)
                if now.saturating_sub(controls.checked_at) < source.control_refresh_ms() =>
            {
                controls.settings.clone()
            }
            _ => {
                let live = source.db.live_controls().await?;
                let mut generations = source.generations.borrow_mut();
                generations.observe(source.servers, &live);
                config::decode_cached(source.env, "live", live.sealed)?
            }
        };
        let server = &source.servers[index];
        let Some(live) =
            lane_provider(source.env, &current.servers).filter(|live| live.same_endpoint(server))
        else {
            self.idle.take();
            return Err(error("proof provider is unavailable"));
        };
        let server = server.with_proxy(current.outbound_proxy.as_ref());
        let server = server.as_ref();
        if !live
            .policy
            .eligible(source.posted_at, worker::Date::now().as_millis())
        {
            self.idle.take();
            return Ok(BatchResult {
                replies: (0..ids.len()).map(|_| Reply::Missing).collect(),
                bytes: 0,
                blocked: true,
                unavailable: false,
                untested: false,
                refused: false,
            });
        }
        let client = self
            .idle
            .take()
            .filter(|(saved, _)| saved.same_connection(server))
            .map(|(_, client)| client);
        let charged = Cell::new(crate::provider_usage::Transfer::default());
        let ids = ids.iter().map(|id| (*id).to_owned()).collect::<Vec<_>>();
        let generation = source.counter_generation(index).await;
        let ReadBatch {
            envelope,
            output,
            idle,
            ..
        } = match select(
            pin!(source.cancel.cancelled()),
            pin!(read_articles(
                server,
                &ids,
                false,
                &self.connections,
                &charged,
                client,
                true,
                &|| false,
            )),
        )
        .await
        {
            Either::Left(_) => return Err(error("download cancelled")),
            Either::Right((result, _)) => result?,
        };
        self.idle
            .replace(idle.map(|client| (server.clone(), client)));
        let transfer = charged.get();
        crate::provider_usage::record(source.db, &server.host_key(), server.port, transfer).await?;
        let mut counters = envelope.counters;
        let mut output = output.into_iter();
        let replies = envelope
            .batch
            .articles
            .iter()
            .enumerate()
            .map(|(index, len)| {
                if len.is_some() {
                    let article = output.next().and_then(|body| decode(&body).ok());
                    if let Some(article) = article {
                        counters.articles_ok += 1;
                        return Reply::Received(Fetched::Body(article));
                    }
                    counters.errors += 1;
                } else if envelope.batch.errors.contains(&index) {
                    return Reply::Error;
                }
                Reply::Missing
            })
            .collect();
        source.counters.add(server, generation, &counters);
        let bytes = u64::from(envelope.batch.wire_bytes);
        if let Some(ms) = envelope.batch.wire_ms {
            crate::meter::wire(bytes, u64::from(ms));
        }
        Ok(BatchResult {
            replies,
            bytes,
            blocked: envelope.batch.blocked,
            unavailable: envelope.batch.unavailable,
            untested: envelope.batch.blocked && envelope.batch.unavailable,
            refused: false,
        })
    }
}

async fn fetch_batch(
    source: &ArticleSource<'_>,
    server: usize,
    ids: &[&str],
    shard: u8,
    shards: u8,
) -> Result<BatchResult> {
    let target = &source.servers[server];
    if let Some(local) = &source.local {
        if target.enabled {
            return local.fetch(source, server, ids).await;
        }
    }
    let batch = Batch {
        job: source.id.to_owned(),
        server,
        ids: ids.iter().map(|id| (*id).to_owned()).collect(),
        posted_at: source.posted_at,
        stat: source.stat,
        snapshot: source.snapshot.clone(),
        return_counters: !source.stat,
        opaque_names: true,
        lanes: source.share,
        shard,
        shards,
    };
    let body = serde_json::to_string(&batch)?;
    let route = if source.share > 1 {
        LANE_ARTICLES
    } else {
        "articles"
    };
    let capacity_deadline = worker::Date::now().as_millis() + 180_000;
    let (mut result, generation) = loop {
        let generation = if batch.stat {
            0
        } else {
            source.counter_generation(server).await
        };
        crate::meter::service_call();
        let result = if source.providers {
            provider_batch(source.env, target, route, &body, batch.shard).await
        } else {
            source
                .service
                .fetch(
                    format!("https://articles.internal/{route}"),
                    Some(crate::runtime::post(&body)?),
                )
                .await
        }
        .map_err(|_| error("article service unavailable"))?;
        let waited = worker::Date::now().as_millis() >= capacity_deadline;
        match result.status_code() {
            429 if waited => return Err(error("provider connection capacity is busy")),
            429 => {}
            // Halfway through a deploy or a revert the provider object can be older than this lane.
            404 if source.share > 1 && !waited => {}
            _ => break (result, generation),
        }
        source
            .wait(1_000)
            .await
            .map_err(|err| error(err.to_string()))?;
    };
    if result.headers().has(CONNECTION_LIMIT)? {
        source.limited.set(true);
    }
    if result.status_code() == 204 {
        return Ok(BatchResult {
            replies: (0..ids.len()).map(|_| Reply::Missing).collect(),
            bytes: 0,
            blocked: true,
            unavailable: false,
            untested: false,
            refused: true,
        });
    }
    if matches!(result.status_code(), 409 | 423 | 503) {
        return Ok(BatchResult {
            replies: (0..ids.len()).map(|_| Reply::Error).collect(),
            bytes: 0,
            blocked: result.status_code() != 409,
            unavailable: result.status_code() == 503,
            untested: result.status_code() != 409,
            refused: result.status_code() == 423,
        });
    }
    if result.status_code() != 200 {
        return Err(error("article service unavailable"));
    }
    let raw = result.headers().get(RAW_ARTICLES)?.is_some();
    if batch.stat && !raw {
        return Err(error("invalid article response"));
    }
    let mut payload = BatchBody::new(&mut result, source.byob)?;
    let (envelope, mut bodies) = if raw {
        let (envelope, bodies, counters) =
            decode_batch(source.env, &mut payload, ids.len(), batch.stat).await?;
        if !batch.stat {
            source.counters.add(target, generation, &counters);
        }
        (envelope, bodies.into_iter())
    } else {
        let mut envelope = payload.header::<Envelope<ArticleMeta>>().await?;
        if let Some(counters) = envelope.counters.take() {
            source.counters.add(target, generation, &counters);
        }
        (envelope, Vec::new().into_iter())
    };
    if envelope.articles.len() != ids.len() {
        return Err(error("invalid article response"));
    }
    if let Some(ms) = envelope.wire_ms {
        crate::meter::wire(u64::from(envelope.wire_bytes), u64::from(ms));
    }
    let mut articles = Vec::new();
    for (position, meta) in envelope.articles.into_iter().enumerate() {
        let article = if let Some(mut meta) = meta {
            let body = if raw {
                bodies
                    .next()
                    .ok_or_else(|| error("invalid article response"))?
            } else {
                payload.article(meta.bytes).await?
            };
            // Older lanes can omit the article CRC. Cursor::record needs it to recognize
            // an article checksum repeated in the whole-file field.
            if meta.file_crc32.is_some() && meta.crc32.is_none() {
                meta.crc32 = Some(crc32fast::hash(&body));
                meta.checked |= meta.file_crc32 == meta.crc32;
            }
            Reply::Received(Fetched::Body(Article { meta, body }))
        } else if batch.stat && envelope.present.contains(&position) {
            Reply::Received(Fetched::Present)
        } else if envelope.errors.contains(&position) {
            Reply::Error
        } else {
            Reply::Missing
        };
        articles.push(article);
    }
    if !raw {
        payload.finish().await?;
    }
    Ok(BatchResult {
        replies: articles,
        bytes: u64::from(envelope.wire_bytes),
        blocked: envelope.blocked,
        unavailable: envelope.unavailable,
        untested: envelope.blocked && envelope.unavailable,
        refused: false,
    })
}

/// Reads a batch for a lane. Grouped lanes read through several provider objects, so one isolate
/// no longer carries every socket, its TLS and decoding. Each object reads a part of every batch,
/// so no connection waits for one lane. A lane with a socket of its own reads the batch alone.
async fn retry_batch(source: &ArticleSource<'_>, server: usize, ids: &[&str]) -> BatchResult {
    let cap = source.servers[server].connection_cap(source.servers);
    let shards = if source.local.is_some() {
        0
    } else {
        shards::count(source.share, cap)
    };
    let parts = shards::split(ids.len(), cap, shards)
        .map(|(shard, part)| retry_part(source, server, &ids[part], shard, shards));
    let mut batch = BatchResult::default();
    for part in join_all(parts).await {
        batch.replies.extend(part.replies);
        batch.bytes += part.bytes;
        batch.blocked |= part.blocked;
        batch.unavailable |= part.unavailable;
        batch.untested |= part.untested;
        batch.refused |= part.refused;
    }
    batch
}

/// Each new try goes to the next object, because the one that failed may be gone.
async fn retry_part(
    source: &ArticleSource<'_>,
    server: usize,
    ids: &[&str],
    mut shard: u8,
    shards: u8,
) -> BatchResult {
    let fetch = async |ids: &[&str], shard| {
        fetch_batch(source, server, ids, shard, shards)
            .await
            .inspect_err(|err| {
                if !source.cancel.is_cancelled() {
                    let cause = crate::failure::cause(&err.to_string());
                    observability::note(cause.unwrap_or("article_batch_failed"));
                }
            })
            .unwrap_or_else(|_| BatchResult {
                replies: (0..ids.len()).map(|_| Reply::Error).collect(),
                bytes: (ids.len() * ARTICLE_BYTES) as u64,
                unavailable: true,
                ..BatchResult::default()
            })
    };
    let mut batch = fetch(ids, shard).await;
    for _ in 1..source.servers[server].policy.article_attempts {
        if batch.blocked || source.cancel.is_cancelled() {
            break;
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
        if pending.is_empty()
            || source
                .wait(u64::from(source.policy.retry_delay_ms))
                .await
                .is_err()
        {
            break;
        }
        shard = shards::next(shard, shards);
        let retry = fetch(&pending, shard).await;
        batch.bytes += retry.bytes;
        batch.blocked = retry.blocked;
        batch.unavailable = retry.unavailable;
        batch.untested = retry.untested;
        batch.refused = retry.refused;
        for (position, reply) in positions.into_iter().zip(retry.replies) {
            batch.replies[position] = reply;
        }
    }
    batch
}

struct DownloadControls {
    checked_at: u64,
    bandwidth: config::Bandwidth,
    available: [bool; config::MAX_SERVERS],
    quota_reached: bool,
    settings: Rc<config::Settings>,
}

/// The counter reset generation of each server, as of `read_at`.
#[derive(Default)]
struct CounterGenerations {
    read_at: u64,
    servers: [u32; config::MAX_SERVERS],
}

impl CounterGenerations {
    fn observe(&mut self, servers: &[config::Server], live: &crate::db::LiveControls) {
        if live.read_at < self.read_at {
            return;
        }
        for (generation, server) in self.servers.iter_mut().zip(servers) {
            let name = format!("{}:{}", server.host_key(), server.port);
            *generation = live
                .counter_resets
                .lines()
                .filter_map(|line| line.rsplit_once('='))
                .find(|(reset, _)| *reset == name)
                .and_then(|(_, generation)| generation.parse().ok())
                .unwrap_or(0);
        }
        self.read_at = live.read_at;
    }
}

struct ArticleSource<'a> {
    counters: &'a StepCounters,
    generations: RefCell<CounterGenerations>,
    reading_generations: Mutex<()>,
    service: Fetcher,
    env: &'a Env,
    db: &'a Db,
    id: &'a str,
    attempt: u32,
    posted_at: u64,
    servers: &'a [config::Server],
    policy: &'a config::DownloadPolicy,
    stat: bool,
    cancel: &'a CancellationToken,
    controls: Option<DownloadControls>,
    next_peer: usize,
    snapshot: Option<String>,
    local: Option<LaneProvider>,
    seed: Option<crate::db::LiveControls>,
    share: u32,
    providers: bool,
    byob: bool,
    /// Whether a connection limit paused a provider since the last `fetch` began.
    limited: Cell<bool>,
}

/// How fast the articles of a download may come.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Pace {
    Free,
    Limited,
    /// The download is paused or so slow that R2 may give up an upload between two articles.
    Slow,
}

pub async fn pace(env: &Env, db: &Db) -> Result<Pace> {
    /// Below this limit, an article of the largest size takes more than two seconds.
    const SLOW: u32 = 1024 * 1024;
    let live = db.live_controls().await?;
    let settings = config::decode_cached(env, "live", live.sealed)?;
    let bandwidth = settings.bandwidth(live.speed_limit, worker::Date::now().as_millis());
    let servers = settings
        .servers
        .iter()
        .map(|server| server.bytes_per_second);
    let slowest = servers
        .chain([bandwidth.bytes_per_second])
        .filter(|&limit| limit != 0)
        .min();
    Ok(match slowest {
        _ if bandwidth.paused => Pace::Slow,
        Some(limit) if limit < SLOW => Pace::Slow,
        Some(_) => Pace::Limited,
        None => Pace::Free,
    })
}

fn shared_limit(limit: u32, share: u32) -> u32 {
    if limit == 0 {
        0
    } else {
        (limit / share.max(1)).max(1)
    }
}

impl ArticleSource<'_> {
    /// The generation to count a batch in, checked right before the batch is sent. It is read again
    /// once a control refresh (five seconds) has passed since the last successful read started. That
    /// is a refresh interval, not a bound on its age: after a reset, a slow answer or repeated errors
    /// can leave batches uncounted until a fresh read succeeds. Batches that wait together share one
    /// read.
    async fn counter_generation(&self, server: usize) -> u32 {
        let _reading = self.reading_generations.lock().await;
        let age = worker::Date::now()
            .as_millis()
            .saturating_sub(self.generations.borrow().read_at);
        if age >= self.control_refresh_ms() {
            match self.db.live_controls().await {
                Ok(live) => self.generations.borrow_mut().observe(self.servers, &live),
                Err(_) => observability::note("counter_generation_read_failed"),
            }
        }
        self.generations.borrow().servers[server]
    }

    fn control_refresh_ms(&self) -> u64 {
        let interval = Duration::from_millis(CONTROL_REFRESH_MS);
        crate::runtime::poll_interval(self.env, interval).as_millis() as u64
    }

    async fn refresh_controls(&mut self) -> nzb_storage::Result<&DownloadControls> {
        let now = worker::Date::now().as_millis();
        let live = match self.seed.take() {
            Some(seed) if now.saturating_sub(seed.read_at) < self.control_refresh_ms() => seed,
            _ => self
                .db
                .live_controls()
                .await
                .map_err(|_| download_error("could not read the bandwidth limit"))?,
        };
        self.generations.get_mut().observe(self.servers, &live);
        let settings = config::decode_cached(self.env, "live", live.sealed)
            .map_err(|_| download_error("could not read the bandwidth limit"))?;
        let bandwidth = settings.bandwidth(live.speed_limit, now);
        let mut available = [false; config::MAX_SERVERS];
        for (enabled, server) in available.iter_mut().zip(self.servers) {
            *enabled = settings.server_enabled(server);
        }
        let eligible = self
            .servers
            .iter()
            .zip(available)
            .filter_map(|(server, enabled)| {
                let live = settings.saved_server(server).unwrap_or(server);
                (enabled && live.policy.eligible(self.posted_at, now)).then_some(live)
            });
        let quota_reached = crate::provider_usage::all_exhausted(self.db, eligible)
            .await
            .map_err(|_| download_error("could not read provider transfer quotas"))?;
        let state = DownloadControls {
            checked_at: live.read_at,
            bandwidth,
            available,
            quota_reached,
            settings,
        };
        Ok(self.controls.insert(state))
    }

    async fn controls(&mut self) -> nzb_storage::Result<(u32, [bool; config::MAX_SERVERS])> {
        let share = self.share;
        loop {
            if self.cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            let now = worker::Date::now().as_millis();
            let state = match &self.controls {
                Some(state) if now.saturating_sub(state.checked_at) < self.control_refresh_ms() => {
                    state
                }
                _ => self.refresh_controls().await?,
            };
            if !state.quota_reached && !state.bandwidth.paused && state.available.contains(&true) {
                return Ok((
                    shared_limit(state.bandwidth.bytes_per_second, share),
                    state.available,
                ));
            }
            let wait = if state.quota_reached { 15_000 } else { 5_000 };
            self.wait(wait).await?;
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
    ) -> nzb_storage::Result<VecDeque<Option<Fetched>>> {
        self.limited.set(false);
        let mut articles: Vec<_> = (0..segments.len()).map(|_| None).collect();
        let mut remaining = articles.len();
        let mut rechecked = false;
        loop {
            let (errors, refused) = self
                .fetch_waves(segments, progress, &mut articles, &mut remaining)
                .await?;
            if refused && remaining != 0 {
                let state = self.refresh_controls().await?;
                if state.quota_reached || !state.available.contains(&true) {
                    self.controls().await?;
                    rechecked = false;
                    continue;
                }
                if !rechecked {
                    rechecked = true;
                    continue;
                }
            }
            if !articles
                .iter()
                .zip(errors)
                .any(|(article, failed)| article.is_none() && failed)
            {
                return Ok(articles.into());
            }
            return Err(download_error(self.unconfirmed()));
        }
    }

    fn unconfirmed(&self) -> &'static str {
        if self.limited.get() {
            "The provider refused logins over its connection limit. Lower Connections for this server"
        } else {
            "provider errors prevented confirming whether some articles are missing"
        }
    }

    async fn fetch_waves(
        &mut self,
        segments: &[NzbSegment],
        progress: u64,
        articles: &mut [Option<Fetched>],
        remaining: &mut usize,
    ) -> nzb_storage::Result<(Vec<bool>, bool)> {
        let mut errors = vec![false; segments.len()];
        let mut refused = false;
        let mut tiers: Vec<_> = self.servers.iter().enumerate().collect();
        tiers.sort_by_key(|(_, server)| server.tier);
        let mut attempted = vec![0u8; segments.len()];
        let mut blocked_peers = [false; config::MAX_SERVERS];
        for peers in tiers.chunk_by(|(_, a), (_, b)| a.tier == b.tier) {
            if *remaining == 0 {
                break;
            }
            if self.policy.parallel_peers && peers.len() > 1 {
                let (peer_refused, received) = self
                    .fetch_peers(
                        peers,
                        segments,
                        progress,
                        articles,
                        &mut errors,
                        &mut attempted,
                        &mut blocked_peers,
                    )
                    .await?;
                refused |= peer_refused;
                *remaining -= received;
            }
            for &(index, server) in peers {
                if *remaining == 0 {
                    break;
                }
                if blocked_peers[index] {
                    continue;
                }
                if !server
                    .policy
                    .eligible(self.posted_at, worker::Date::now().as_millis())
                {
                    continue;
                }
                let pending: Vec<_> = articles
                    .iter()
                    .enumerate()
                    .filter(|(position, article)| {
                        article.is_none() && attempted[*position] & (1 << index) == 0
                    })
                    .map(|(position, _)| position)
                    .collect();
                let wave_size = MAX_BATCH;
                for (group, wave) in pending.chunks(wave_size).enumerate() {
                    let (global_limit, available) = self.controls().await?;
                    if !available[index] {
                        break;
                    }
                    let start = worker::Date::now().as_millis();
                    let ids: Vec<_> = wave
                        .iter()
                        .map(|&position| segments[position].message_id.as_str())
                        .collect();
                    let response = retry_batch(self, index, &ids).await;
                    if self.cancel.is_cancelled() {
                        return Err(StorageError::Cancelled);
                    }
                    refused |= response.refused;
                    for (&position, reply) in wave.iter().zip(response.replies) {
                        match reply {
                            Reply::Received(article) => {
                                articles[position] = Some(article);
                                *remaining -= 1;
                            }
                            Reply::Missing => {}
                            Reply::Error => errors[position] = true,
                        }
                    }
                    let wire_bytes = response.bytes;
                    let provider_delay = provider_delay(
                        wire_bytes,
                        shared_limit(server.bytes_per_second, self.share),
                        start,
                    );
                    self.throttle(wire_bytes, global_limit, provider_delay, start, progress)
                        .await?;
                    if response.unavailable && server.policy.required {
                        return Err(download_error("a required provider is unavailable"));
                    }
                    if response.blocked {
                        if response.untested {
                            let next = group * wave_size + wave.len();
                            for &position in &pending[next..] {
                                errors[position] = true;
                            }
                        }
                        break;
                    }
                }
            }
        }
        Ok((errors, refused))
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "peer waves share ordered article and failure state"
    )]
    async fn fetch_peers(
        &mut self,
        peers: &[(usize, &config::Server)],
        segments: &[NzbSegment],
        progress: u64,
        articles: &mut [Option<Fetched>],
        errors: &mut [bool],
        attempted: &mut [u8],
        blocked: &mut [bool; config::MAX_SERVERS],
    ) -> nzb_storage::Result<(bool, usize)> {
        let mut refused = false;
        let mut received = 0;
        let pending: Vec<_> = articles
            .iter()
            .enumerate()
            .filter_map(|(position, article)| article.is_none().then_some(position))
            .collect();
        for wave in pending.chunks(MAX_WAVE) {
            let (global_limit, available) = self.controls().await?;
            let start = worker::Date::now().as_millis();
            let available: Vec<_> = peers
                .iter()
                .copied()
                .filter(|(index, server)| {
                    available[*index]
                        && !blocked[*index]
                        && server.policy.eligible(self.posted_at, start)
                })
                .collect();
            if available.len() < 2 {
                break;
            }
            let lanes = available.len().min(wave.len()).min(4);
            let first = self.next_peer % available.len();
            let groups: Vec<_> = wave
                .chunks(wave.len().div_ceil(lanes))
                .enumerate()
                .map(|(lane, positions)| (available[(first + lane) % available.len()], positions))
                .collect();
            self.next_peer = self.next_peer.wrapping_add(groups.len());
            let source = &*self;
            let responses = join_all(groups.iter().map(|&((index, _), positions)| async move {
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
            let mut bytes = [0; config::MAX_SERVERS];
            let mut required_failed = false;
            let mut untested = 0u8;
            for (((index, server), positions), response) in groups.into_iter().zip(responses) {
                required_failed |= response.unavailable && server.policy.required;
                refused |= response.refused;
                bytes[index] += response.bytes;
                blocked[index] |= response.blocked;
                if response.untested {
                    untested |= 1 << index;
                }
                for (&position, reply) in positions.iter().zip(response.replies) {
                    attempted[position] |= 1 << index;
                    match reply {
                        Reply::Received(article) => {
                            articles[position] = Some(article);
                            received += 1;
                        }
                        Reply::Missing => {}
                        Reply::Error => errors[position] = true,
                    }
                }
            }
            for (position, failed) in errors.iter_mut().enumerate() {
                *failed |= !attempted[position] & untested != 0;
            }
            let delay = peers
                .iter()
                .map(|(index, server)| {
                    provider_delay(
                        bytes[*index],
                        shared_limit(server.bytes_per_second, self.share),
                        start,
                    )
                })
                .max()
                .unwrap_or(0);
            self.throttle(
                bytes.into_iter().sum(),
                global_limit,
                delay,
                start,
                progress,
            )
            .await?;
            if required_failed {
                return Err(download_error("a required provider is unavailable"));
            }
        }
        Ok((refused, received))
    }

    async fn throttle(
        &mut self,
        wire_bytes: u64,
        global_limit: u32,
        provider_delay: u64,
        start: u64,
        progress: u64,
    ) -> nzb_storage::Result<()> {
        let elapsed = worker::Date::now().as_millis().saturating_sub(start).max(1);
        let sent = wire_bytes * 1_000;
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
            self.counters.flush_due(self.db).await;
            if wire_bytes != 0 && rate_sample_due(self.id, now) {
                let rate = sent / now.saturating_sub(start).max(1).saturating_add(delay)
                    * u64::from(self.share);
                if let Some(live) = self
                    .db
                    .sample_download_controls(self.id, self.attempt, progress, rate, now)
                    .await
                    .map_err(|_| download_error("could not record download progress"))?
                {
                    self.seed = Some(live);
                }
            }
            if delay == 0 {
                return Ok(());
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

    async fn fetch_bodies(
        &mut self,
        segments: &[NzbSegment],
        progress: u64,
    ) -> nzb_storage::Result<VecDeque<Option<Article>>> {
        Ok(self
            .fetch(segments, progress)
            .await?
            .into_iter()
            .map(|fetched| match fetched {
                Some(Fetched::Body(article)) => Some(article),
                _ => None,
            })
            .collect())
    }
}

fn provider_delay(bytes: u64, limit: u32, start: u64) -> u64 {
    let elapsed = worker::Date::now().as_millis().saturating_sub(start).max(1);
    if limit == 0 {
        0
    } else {
        (bytes * 1_000)
            .div_ceil(u64::from(limit))
            .saturating_sub(elapsed)
    }
}

fn download_error(message: &str) -> StorageError {
    StorageError::Backend {
        operation: "download articles",
        message: message.to_owned(),
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Cursor {
    segment: usize,
    consumed: usize,
    pub offset: u64,
    pub received: u64,
    pub meta: Option<ArticleMeta>,
    pub partial: bool,
    #[serde(default)]
    pub missing_articles: usize,
    /// The ranges that did not arrive, in order, each as `start end`. Between them are the ranges that
    /// had no checksum, each as `start?end`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    loss: Option<String>,
}

const MAX_LOSS_TEXT: usize = 64 * 1024;

impl Cursor {
    /// Missing and unchecked ranges, plus whole-file claims even when every article was checked.
    pub fn loss(&self) -> Option<String> {
        if self.loss.is_none() && self.meta.as_ref()?.file_crc32.is_none() {
            return None;
        }
        let mut text = self.loss.clone().unwrap_or_default() + "=";
        let checksums = self
            .meta
            .iter()
            .flat_map(|meta| [meta.file_crc32, meta.crc32]);
        for crc32 in checksums.flatten() {
            text.push_str(&format!(" {crc32}"));
        }
        Some(text)
    }

    /// Notes a range that arrived without a checksum. Many posters give none, so neighbours are joined.
    fn doubt(&mut self, start: u64, end: u64) {
        let loss = self.loss.get_or_insert_default();
        let joined = loss.strip_suffix(&format!("?{start} ")).map(str::len);
        match joined {
            Some(length) => loss.truncate(length),
            None if loss.len() < MAX_LOSS_TEXT => loss.push_str(&start.to_string()),
            None => return,
        }
        loss.push_str(&format!("?{end} "));
    }

    /// Keeps the checksum of the whole file that this article gives. Any article can have it, and
    /// articles can be lost before or after it.
    fn record(&mut self, article: &ArticleMeta) {
        // Some posters repeat the checksum of the article here.
        let Some(crc32) = article
            .file_crc32
            .filter(|_| article.file_crc32 != article.crc32)
        else {
            return;
        };
        if let Some(meta) = &mut self.meta {
            if *meta.file_crc32.get_or_insert(crc32) != crc32 {
                // The meta of a file has no checksum of an article, so the field has room for this.
                meta.crc32 = Some(crc32);
            }
        }
    }

    pub fn at_end(&self, file: &nzb_index::NzbFile) -> bool {
        self.segment == file.segments().len()
            && self.consumed == 0
            && self
                .meta
                .as_ref()
                .is_none_or(|meta| self.offset == meta.size)
    }
}

const UPLOAD_STOPPED: &str = "the upload of a file part stopped";

/// Whether a part failed only because its upload did. The upload has the cause.
pub fn upload_stopped(err: &worker::Error) -> bool {
    err.to_string().ends_with(UPLOAD_STOPPED)
}

/// Takes the bytes of a part while its articles arrive and passes them to an [ArrivingPart].
pub struct PartFeed {
    /// Takes the size of the whole file, and the upload begins.
    begin: Option<oneshot::Sender<u64>>,
    chunks: Option<mpsc::Sender<Vec<u8>>>,
    len: usize,
    collect: bool,
    whole_only: bool,
    thrown_away: Rc<Cell<bool>>,
}

/// The other end of a [PartFeed], for the upload.
pub struct ArrivingPart {
    pub size: oneshot::Receiver<u64>,
    pub chunks: nzb_storage::PartChunks,
    pub thrown_away: Rc<Cell<bool>>,
}

impl PartFeed {
    /// The upload begins with the first bytes, or once the part is whole when it has to `collect` it. With `whole_only`,
    /// a file that turns out to be damaged is thrown away.
    pub fn new(collect: bool, whole_only: bool) -> (Self, ArrivingPart) {
        /// The next articles are read while these wait for the upload.
        const WAITING_ARTICLES: usize = 3;
        let (begin, size) = oneshot::channel();
        let (sender, chunks) = mpsc::channel(if collect { PART_SIZE } else { WAITING_ARTICLES });
        let feed = Self {
            begin: Some(begin),
            chunks: Some(sender),
            len: 0,
            collect,
            whole_only,
            thrown_away: Rc::default(),
        };
        let arriving = ArrivingPart {
            size,
            chunks,
            thrown_away: feed.thrown_away.clone(),
        };
        (feed, arriving)
    }

    /// Takes `range` of an article, or all of it without a copy.
    async fn article(
        &mut self,
        body: &mut Vec<u8>,
        range: std::ops::Range<usize>,
        cursor: &Cursor,
    ) -> nzb_storage::Result<()> {
        let bytes = if range == (0..body.len()) {
            std::mem::take(body)
        } else {
            body[range].to_vec()
        };
        self.send(bytes, cursor).await
    }

    async fn zeros(&mut self, count: usize, cursor: &Cursor) -> nzb_storage::Result<()> {
        let end = self.len + count;
        while self.len < end {
            let bytes = vec![0; (end - self.len).min(ARTICLE_BYTES)];
            self.send(bytes, cursor).await?;
        }
        Ok(())
    }

    async fn send(&mut self, bytes: Vec<u8>, cursor: &Cursor) -> nzb_storage::Result<()> {
        self.len += bytes.len();
        if self.whole_only && cursor.partial {
            self.thrown_away.set(true);
            self.chunks = None;
        }
        if !self.collect {
            self.begin(cursor);
        }
        let Some(chunks) = &mut self.chunks else {
            return Ok(());
        };
        chunks
            .send(bytes)
            .await
            .map_err(|_| download_error(UPLOAD_STOPPED))
    }

    fn begin(&mut self, cursor: &Cursor) {
        if self.len == 0 || self.chunks.is_none() {
            return;
        }
        if let (Some(begin), Some(meta)) = (self.begin.take(), &cursor.meta) {
            let _ = begin.send(meta.size);
        }
    }
}

pub struct FileStream<'a> {
    source: ArticleSource<'a>,
    context: &'a Phase<'a>,
    file: &'a nzb_index::NzbFile,
    pub cursor: Cursor,
    buffered: VecDeque<Option<Article>>,
    grouped: bool,
    article_slots: Option<Rc<Claim>>,
    max_size: u64,
    fetched: usize,
    wave_limit: usize,
    prior: u64,
    hash: Option<DownloadHash>,
    output: &'a crate::output::Policy,
}

impl FileStream<'_> {
    /// Reads the next part into `feed`. Returns whether the file ends with it.
    pub async fn part(
        &mut self,
        more_parts: usize,
        tracked: bool,
        mut feed: PartFeed,
    ) -> Result<(bool, PartCrc)> {
        self.fetched = 0;
        let mut crc = PartCrc::new(tracked && !self.cursor.partial);
        let appended = self.append(&mut feed, &mut crc, more_parts).await;
        self.source.counters.flush_due(self.source.db).await;
        let done = appended.map_err(|err| error(err.to_string()))?;
        feed.begin(&self.cursor);
        Ok((done, crc))
    }

    pub fn checkpoint(&self) -> (Cursor, Option<DigestCheckpoint>) {
        let digest = self
            .hash
            .as_ref()
            .filter(|_| !self.cursor.partial && self.cursor.meta.is_some())
            .map(DownloadHash::checkpoint);
        (self.cursor.clone(), digest)
    }

    pub fn tail(&self) -> Option<&[u8]> {
        if self.cursor.consumed == 0 {
            return None;
        }
        self.buffered
            .front()?
            .as_ref()?
            .body
            .get(self.cursor.consumed..)
    }

    pub fn restore_tail(&mut self, tail: Option<Vec<u8>>) -> Result<()> {
        let cursor = &mut self.cursor;
        let segments = self.file.segments().len();
        let invalid = || error("invalid download checkpoint");
        if cursor.segment > segments || cursor.received > cursor.offset {
            return Err(invalid());
        }
        let body = match (cursor.consumed, tail) {
            (0, None) => return Ok(()),
            (0, Some(_)) | (_, None) => return Err(invalid()),
            (_, Some(body)) => body,
        };
        let meta = cursor.meta.as_ref().ok_or_else(invalid)?;
        if cursor.segment == segments
            || cursor.consumed as u64 > cursor.received
            || body.is_empty()
            || cursor.consumed.saturating_add(body.len()) > ARTICLE_BYTES
            || body.len() as u64 > meta.size.saturating_sub(cursor.offset)
        {
            return Err(invalid());
        }
        self.buffered.push_back(Some(Article {
            meta: ArticleMeta {
                offset: cursor.offset,
                bytes: body.len(),
                crc32: None,
                // The cursor already has what is known of this article.
                checked: true,
                ..meta.clone()
            },
            body,
        }));
        cursor.consumed = 0;
        Ok(())
    }

    async fn append(
        &mut self,
        feed: &mut PartFeed,
        crc: &mut PartCrc,
        more_parts: usize,
    ) -> nzb_storage::Result<bool> {
        let segments = self.file.segments();
        while feed.len < PART_SIZE {
            if self.source.cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            let remaining = PART_SIZE - feed.len;
            if self.buffered.is_empty() {
                if self.cursor.segment == segments.len() {
                    if let Some(meta) = &self.cursor.meta {
                        self.fill_gap(meta.size, remaining, feed, crc).await?;
                    }
                    break;
                }
                let expected = segments[self.cursor.segment].bytes.max(1);
                let count = (remaining + more_parts * PART_SIZE)
                    .div_ceil(expected.min(PART_SIZE as u64) as usize)
                    .clamp(1, self.wave_limit);
                let end = (self.cursor.segment + count).min(segments.len());
                self.fetched += end - self.cursor.segment;
                if self.fetched > 1_024 {
                    return Err(download_error(
                        "too many segments in a single multipart part",
                    ));
                }
                if self.grouped {
                    let count = end - self.cursor.segment;
                    self.article_slots =
                        Some(self.context.claim_slots(&GROUPED_ARTICLES, count).await?);
                }
                self.buffered = self
                    .source
                    .fetch_bodies(
                        &segments[self.cursor.segment..end],
                        self.prior + self.cursor.received,
                    )
                    .await?;
            }

            let Some(article) = self.buffered.front_mut().and_then(Option::as_mut) else {
                self.cursor.partial = true;
                crc.skip();
                self.cursor.missing_articles += 1;
                self.advance();
                continue;
            };
            let meta = &article.meta;
            if let Some(first) = &mut self.cursor.meta {
                match first.same_file(meta) {
                    Ok(()) => {}
                    Err(FileMismatch::Filename) => {
                        return Err(download_error(crate::failure::YENC_FILENAME_MISMATCH));
                    }
                    Err(FileMismatch::Size) => {
                        return Err(download_error(crate::failure::YENC_SIZE_MISMATCH));
                    }
                }
                first.checked &= meta.checked;
            } else {
                if meta.size > self.max_size {
                    return Err(download_error(
                        "decoded file exceeds the size advertised by its index",
                    ));
                }
                self.cursor.meta = Some(ArticleMeta {
                    crc32: None,
                    file_crc32: None,
                    ..meta.clone()
                });
                if meta.filename().is_some_and(|name| {
                    self.output.quick_verify_ignored(name)
                        || crate::pipeline::parity_name(name).is_some()
                }) {
                    self.hash = None;
                }
            }
            self.cursor.record(meta);
            let accounted = meta.offset + self.cursor.consumed as u64;
            if accounted < self.cursor.offset || self.cursor.consumed > article.body.len() {
                return Err(download_error("overlapping or out-of-order yEnc segments"));
            }
            if accounted > self.cursor.offset {
                self.fill_gap(accounted, remaining, feed, crc).await?;
                continue;
            }
            let start = self.cursor.consumed;
            if start == 0 && !meta.checked {
                let from = self.cursor.offset;
                self.cursor.doubt(from, from + article.body.len() as u64);
            }
            let len = article.body.len();
            let end = (start + remaining).min(len);
            let decoded = &article.body[start..end];
            if let Some(hash) = self.hash.as_mut().filter(|_| !self.cursor.partial) {
                hash.append(self.cursor.offset, decoded);
            }
            crc.article(&article.body, meta.crc32, start..end);
            feed.article(&mut article.body, start..end, &self.cursor)
                .await?;
            let added = (end - start) as u64;
            self.cursor.offset += added;
            self.cursor.received += added;
            self.cursor.consumed = end;
            if end == len {
                self.advance();
            }
        }
        Ok(self.cursor.at_end(self.file))
    }

    fn advance(&mut self) {
        self.buffered.pop_front();
        if let Some(slots) = &self.article_slots {
            slots.release(1);
        }
        self.cursor.segment += 1;
        self.cursor.consumed = 0;
    }

    async fn fill_gap(
        &mut self,
        end: u64,
        remaining: usize,
        feed: &mut PartFeed,
        crc: &mut PartCrc,
    ) -> nzb_storage::Result<()> {
        let count = end.saturating_sub(self.cursor.offset).min(remaining as u64);
        let start = self.cursor.offset;
        self.cursor.offset += count;
        if count != 0 {
            self.cursor.partial = true;
            let loss = self.cursor.loss.get_or_insert_default();
            if loss.len() < MAX_LOSS_TEXT {
                loss.push_str(&format!("{start} {} ", start + count));
            }
            crc.skip();
        }
        feed.zeros(count as usize, &self.cursor).await
    }
}

impl<'a> FileStream<'a> {
    pub fn new(
        env: &'a Env,
        context: &'a Phase<'_>,
        file: &'a nzb_index::NzbFile,
        settings: &'a config::Settings,
        (cursor, prior, digest): (Cursor, u64, Option<DigestCheckpoint>),
        (concurrent, share, local_provider): (bool, u32, bool),
    ) -> Result<Self> {
        if settings.servers.is_empty() {
            return Err(error("Configure a Usenet server before downloading"));
        }
        let hash = if settings.output.quick_verify && !cursor.partial {
            DownloadHash::resume(digest, cursor.offset)
        } else {
            None
        };
        let local =
            (local_provider && lane_provider(env, &settings.servers).is_some()).then(|| {
                LaneProvider {
                    connections: ConnectionLimit::new(NonZeroU16::MIN)
                        .with_byob_reads(crate::runtime::byob_reads(env)),
                    idle: RefCell::new(None),
                }
            });
        let lane_reads_here = local.is_some();
        let source = ArticleSource::new(env, context, settings, file.date, false)?;
        let grouped = share > 1 && source.providers && !lane_reads_here;
        Ok(Self {
            source: ArticleSource {
                share: share.max(1),
                local,
                ..source
            },
            context,
            file,
            cursor,
            buffered: VecDeque::new(),
            grouped,
            article_slots: None,
            max_size: file
                .total_bytes()
                .saturating_mul(4)
                .saturating_add(32 * 1024 * 1024),
            fetched: 0,
            prior,
            hash,
            output: &settings.output,
            wave_limit: (usize::from(settings.download.article_cache_mib) * 1024 * 1024
                / ARTICLE_BYTES)
                .min(if lane_reads_here || grouped {
                    MAX_WAVE / 2
                } else if share > 1 {
                    MAX_WAVE / 4
                } else if !concurrent && settings.download.direct_decode {
                    MAX_WAVE
                } else {
                    MAX_WAVE / 2
                }),
        })
    }
}

impl<'a> ArticleSource<'a> {
    fn new(
        env: &'a Env,
        context: &'a crate::pipeline::Phase<'_>,
        settings: &'a config::Settings,
        posted_at: u64,
        stat: bool,
    ) -> Result<Self> {
        Ok(Self {
            service: env.service("ARTICLES")?,
            env,
            db: context.db,
            id: context.id,
            attempt: context.attempt(),
            posted_at,
            servers: &settings.servers,
            policy: &settings.download,
            stat,
            cancel: &context.cancel,
            controls: None,
            counters: &context.counters,
            generations: RefCell::default(),
            reading_generations: Mutex::new(()),
            next_peer: 0,
            snapshot: context.snapshot_digest(),
            local: None,
            seed: if stat {
                context.preflight_live()
            } else {
                context.take_live()
            },
            share: 1,
            providers: worker::js_sys::Reflect::get(env, &"PROVIDERS".into())
                .is_ok_and(|binding| !binding.is_undefined() && !binding.is_null()),
            byob: crate::runtime::byob_reads(env),
            limited: Cell::default(),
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
    settings: &config::Settings,
    progress: u64,
) -> Option<FileProbe> {
    let first = file.segments().first()?;
    let mut source = ArticleSource::new(env, context, settings, file.date, false).ok()?;
    let article = source
        .fetch_bodies(std::slice::from_ref(first), progress)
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

pub async fn missing_articles(
    context: &crate::pipeline::Phase<'_>,
    env: &Env,
    settings: &config::Settings,
    file: &nzb_index::NzbFile,
    segments: &[NzbSegment],
) -> Result<usize> {
    let mut source = ArticleSource::new(env, context, settings, file.date, true)?;
    let mut missing = 0;
    for wave in segments.chunks(MAX_WAVE) {
        missing += source
            .fetch(wave, 0)
            .await
            .map_err(|err| error(err.to_string()))?
            .iter()
            .filter(|reply| reply.is_none())
            .count();
    }
    Ok(missing)
}

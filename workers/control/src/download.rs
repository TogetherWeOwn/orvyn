use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    num::NonZeroU16,
    pin::pin,
    rc::{Rc, Weak},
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

const MAX_BATCH: usize = 16;
const MAX_WAVE: usize = 16;
const ARTICLE_BYTES: usize = 2 * 1024 * 1024;
const MAX_METADATA: usize = 16 * 1024;
const MAX_FRAME: usize = 4 + MAX_METADATA;
const RAW_ARTICLES: &str = "x-raw-articles";
const IDLE_SESSION_MS: u64 = 30_000;
/// How long a download trusts its last read of the pause state, speed limit and
/// enabled servers before reading them again.
const CONTROL_REFRESH_MS: u64 = 5_000;
/// Minimum interval between download rate samples for one job. The queue
/// treats a sample as current for 10 seconds.
const RATE_SAMPLE_MS: u64 = 3_000;
/// Per-server counters are added up in the isolate and written at most this often,
/// and whenever a file finishes downloading.
const STATS_FLUSH_MS: u64 = 15_000;

#[derive(Default)]
struct PendingStats {
    servers: BTreeMap<(String, u16), crate::db::ServerTotals>,
    flushed_at: u64,
}

thread_local! {
    static PENDING_STATS: RefCell<PendingStats> = RefCell::new(PendingStats::default());
    static RATE_SAMPLED: RefCell<(String, u64)> = const { RefCell::new((String::new(), 0)) };
}

fn add_stats(server: &config::Server, counters: &ServerCounters) {
    PENDING_STATS.with_borrow_mut(|pending| {
        pending
            .servers
            .entry((server.host_key(), server.port))
            .or_default()
            .add(counters);
    });
}

/// Writes the counters added up in this isolate. Unless `force` is set, it only
/// writes once `STATS_FLUSH_MS` has passed since the last write.
pub(crate) async fn flush_stats(db: &Db, force: bool) {
    let now = worker::Date::now().as_millis();
    let servers = PENDING_STATS.with_borrow_mut(|pending| {
        if pending.servers.is_empty()
            || (!force && now.saturating_sub(pending.flushed_at) < STATS_FLUSH_MS)
        {
            return BTreeMap::new();
        }
        pending.flushed_at = now;
        std::mem::take(&mut pending.servers)
    });
    if servers.is_empty() {
        return;
    }
    if db.add_server_stats(&servers).await.is_err() {
        worker::console_warn!("Could not update per-server download counters");
        // Keep the counts for the next write.
        PENDING_STATS.with_borrow_mut(|pending| {
            for (key, totals) in servers {
                pending.servers.entry(key).or_default().merge(&totals);
            }
        });
    }
}

/// The caller's live-configuration digest, when its read is recent enough to
/// stand in for a fresh one. Batches retried for a long time read D1 again.
fn recent_live(batch: &Batch) -> Option<&str> {
    let age = worker::Date::now()
        .as_millis()
        .saturating_sub(batch.live_read_at);
    batch
        .live
        .as_deref()
        .filter(|_| batch.live_read_at != 0 && age < CONTROL_REFRESH_MS)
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
    fn find<'a>(&self, settings: &'a config::Settings) -> Option<&'a config::Server> {
        settings
            .servers
            .iter()
            .find(|server| server.port == self.port && server.host_key() == self.host)
    }
}

#[derive(Serialize, Deserialize)]
struct Batch {
    job: String,
    server: usize,
    ids: Vec<String>,
    #[serde(default)]
    posted_at: u64,
    #[serde(default)]
    stat: bool,
    /// Digest of the job snapshot the caller holds; lets the article service
    /// and the provider object reuse a configuration they already decoded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot: Option<String>,
    /// Digest of the live configuration the caller last read, and when it read it.
    /// A provider reuses its decoded copy only while that read is recent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    live: Option<String>,
    #[serde(default)]
    live_read_at: u64,
    /// The caller aggregates per-server counters itself and wants them returned.
    #[serde(default)]
    return_counters: bool,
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
    if request.method() == Method::Post && request.path() == "/provider" {
        let bytes = bounded(request.stream()?, 1024).await?;
        let command: ProviderCommand =
            serde_json::from_slice(&bytes).map_err(|_| error("invalid provider control"))?;
        let settings = config::current(env, &Db::new(env)?).await?;
        let Some(server) = command.find(&settings) else {
            return crate::api::failure("Saved server is unavailable", 404);
        };
        return provider_object(
            env,
            server,
            "provider",
            String::from_utf8(bytes).map_err(|_| error("invalid provider control"))?,
        )
        .await;
    }
    if request.method() != Method::Post || request.path() != "/articles" {
        return Response::error("Unknown article route", 404);
    }
    let bytes = bounded(request.stream()?, MAX_METADATA).await?;
    let batch = parse_batch(&bytes)?;
    let db = Db::new(env)?;
    let settings = config::cached_snapshot(env, &db, &batch.job, batch.snapshot.as_deref()).await?;
    let server = provider(&settings, batch.server)?;
    let mut response = provider_object(
        env,
        server,
        "articles",
        String::from_utf8(bytes).map_err(|_| error("invalid article batch"))?,
    )
    .await?;
    if response.status_code() != 200 {
        return Ok(response);
    }
    if batch.stat || !settings.download.direct_decode {
        let headers = response.headers().entries().collect();
        let mut response = response.with_headers(headers);
        response.headers_mut().set(RAW_ARTICLES, "1")?;
        return Ok(response);
    }
    let bytes = bounded(
        response.stream()?,
        batch.ids.len() * ARTICLE_BYTES + MAX_FRAME,
    )
    .await?;
    drop(response);
    let (mut envelope, output, counters) = decode_batch(&bytes, batch.ids.len())?;
    // Release the wire buffer before assembling a second response of similar size.
    drop(bytes);
    if batch.return_counters {
        envelope.counters = Some(counters);
    } else {
        record_stats(&db, server, &counters).await;
    }
    encode_batch(&envelope, output)
}

fn decode_batch(
    bytes: &[u8],
    count: usize,
) -> Result<(Envelope<ArticleMeta>, Vec<Vec<u8>>, ServerCounters)> {
    let (raw, mut payload) = unpack_batch::<RawEnvelope>(bytes)?;
    if raw.batch.articles.len() != count {
        return Err(error("invalid raw article count"));
    }
    let mut envelope = Envelope {
        articles: vec![None; count],
        wire_bytes: raw.batch.wire_bytes,
        errors: raw.batch.errors,
        blocked: raw.batch.blocked,
        unavailable: raw.batch.unavailable,
        present: raw.batch.present,
        counters: None,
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
    Ok((envelope, output, counters))
}

async fn record_stats(db: &Db, server: &config::Server, counters: &ServerCounters) {
    if db.record_server_stats(server, counters).await.is_err() {
        worker::console_warn!("Could not update per-server download counters");
    }
}

async fn provider_object(
    env: &Env,
    server: &config::Server,
    route: &str,
    body: String,
) -> Result<Response> {
    let stub = env
        .durable_object("PROVIDERS")?
        .id_from_name(&server.connection_group())?
        .get_stub()?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post).with_body(Some(body.into()));
    stub.fetch_with_request(Request::new_with_init(
        &format!("https://provider.internal/{route}"),
        &init,
    )?)
    .await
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
    let mut init = RequestInit::new();
    init.with_method(Method::Post).with_body(Some(body.into()));
    let response = env
        .service("ARTICLES")?
        .fetch("https://articles.internal/provider", Some(init))
        .await?;
    // Service binding responses have immutable headers. The public Worker adds
    // its security headers before returning this response.
    let headers = response.headers().entries().collect();
    Ok(response.with_headers(headers))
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
    sessions: RefCell<BTreeMap<(String, u16), Weak<CancellationToken>>>,
    idle: RefCell<Vec<IdleSession>>,
    /// Transfer counters for servers without a transfer quota, written at most
    /// every `STATS_FLUSH_MS`. Quota servers are written with every batch.
    transfers: RefCell<BTreeMap<TransferKey, crate::provider_usage::TransferTotals>>,
    transfers_flushed: Cell<u64>,
}

struct IdleSession {
    server: config::Server,
    client: Client,
    expires: u64,
}

impl DurableObject for ProviderConnections {
    fn new(state: State, env: Env) -> Self {
        Self {
            state,
            env,
            connections: ConnectionLimit::new(NonZeroU16::new(4).unwrap()),
            in_flight: Cell::new(0),
            connection_peaks: RefCell::default(),
            sessions: RefCell::default(),
            idle: RefCell::default(),
            transfers: RefCell::default(),
            transfers_flushed: Cell::new(0),
        }
    }

    async fn fetch(&self, mut request: Request) -> Result<Response> {
        if request.method() == Method::Post && request.path() == "/provider" {
            let bytes = bounded(request.stream()?, 1024).await?;
            let command =
                serde_json::from_slice(&bytes).map_err(|_| error("invalid provider control"))?;
            return self.manage(command).await;
        }
        if request.method() != Method::Post || request.path() != "/articles" {
            return Response::error("Unknown provider route", 404);
        }
        let batch = parse_batch(&bounded(request.stream()?, MAX_METADATA).await?)?;
        let db = Db::new(&self.env)?;
        let (snapshot, current) = futures_util::try_join!(
            config::cached_snapshot(&self.env, &db, &batch.job, batch.snapshot.as_deref()),
            config::cached_current(&self.env, &db, recent_live(&batch)),
        )?;
        let server = provider(&snapshot, batch.server)?.with_proxy(current.outbound_proxy.as_ref());
        let server = server.as_ref();
        let saved = current.saved_server(server);
        let live = saved.unwrap_or(server);
        let now = worker::Date::now().as_millis();
        if !live.enabled || !live.policy.eligible(batch.posted_at, now) {
            self.close_idle(server);
            return Ok(Response::empty()?.with_status(204));
        }
        if live.policy.quota_bytes != 0 {
            // Usage buffered while this server had no quota counts toward it now.
            let buffered = self
                .take_transfers(|(host, port, _)| *port == live.port && *host == live.host_key());
            record_transfers(&db, buffered).await?;
        }
        if live.policy.quota_bytes != 0
            && crate::provider_usage::quota_used(&db, live).await? >= live.policy.quota_bytes
        {
            self.close_idle(server);
            return Response::error("Provider transfer quota is reached", 423);
        }
        let cap = NonZeroU16::new(u16::from(
            server.connection_cap(snapshot.servers.iter().chain(&current.servers)),
        ))
        .ok_or_else(|| error("invalid provider cap"))?;
        let storage = self.state.storage();
        let keys = Cooldown::new(server);
        if keys.active(&storage, &live.policy, now).await? {
            self.close_idle(server);
            return Response::error("Provider is cooling down", 503);
        }
        // Bound aggregate response memory across unrelated callers of this object.
        let count = batch.ids.len();
        if self.in_flight.get() + count > MAX_WAVE {
            return Response::error("Provider is busy", 429);
        }
        let _batch = InFlight::new(&self.in_flight, count);
        let limit = self.connections.capped(cap);
        let session = self.session(server);
        let charged = Cell::new(crate::provider_usage::Transfer::default());
        let keep = saved.is_some_and(|live| {
            live.policy.reuse_connections
                && live
                    .with_proxy(current.outbound_proxy.as_ref())
                    .same_connection(server)
        });
        let client = self.take_idle(server, keep, limit.maximum());
        let peak = client.as_ref().map_or(0, |_| limit.occupancy());
        let fetch = async {
            let reused = client.is_some();
            let first = read_articles(server, &batch, &limit, &charged, client, keep).await?;
            if reused
                && first.envelope.batch.errors.len() == count
                && matches!(
                    first.failure,
                    Some(NntpError::Closed | NntpError::Io(_) | NntpError::Timeout)
                )
            {
                // Idle peers can close independently. Retry once on a fresh socket
                // only when the old connection returned no article results.
                read_articles(server, &batch, &limit, &charged, None, keep).await
            } else {
                Ok(first)
            }
        };
        let result = match select(pin!(session.cancelled()), pin!(fetch)).await {
            Either::Left(_) => None,
            Either::Right((result, _)) => Some(result),
        };
        let transfer = charged.get();
        if !batch.stat && transfer.tried != 0 {
            if live.policy.quota_bytes != 0 {
                crate::provider_usage::record(
                    &db,
                    &server.host_key(),
                    server.port,
                    crate::provider_usage::utc_day(worker::Date::now().as_millis()),
                    transfer.into(),
                )
                .await?;
            } else {
                self.add_transfer(server, transfer).await?;
            }
        }
        let Some(result) = result else {
            return Response::error("Provider sessions were disconnected", 409);
        };
        let ReadBatch {
            envelope,
            output,
            failure,
            idle,
        } = result?;
        self.record_connection_peak(&batch, server, cap, limit.peak().max(peak));
        if matches!(failure, Some(NntpError::LocalConnectionLimit)) {
            return Response::error("Provider is busy", 429);
        }
        keys.record(&storage, &live.policy, failure.as_ref())
            .await?;
        if let Some(client) = idle {
            let expires = worker::Date::now().as_millis() + IDLE_SESSION_MS;
            if self.schedule_idle_alarm(expires).await.is_ok() && !session.is_cancelled() {
                self.idle.borrow_mut().push(IdleSession {
                    server: server.clone(),
                    client,
                    expires,
                });
            }
        }
        encode_batch(&envelope, output)
    }

    async fn alarm(&self) -> Result<Response> {
        let pending = self.take_transfers(|_| true);
        if !pending.is_empty()
            && record_transfers(&Db::new(&self.env)?, pending)
                .await
                .is_err()
        {
            worker::console_warn!("Could not record provider transfer usage");
        }
        let now = worker::Date::now().as_millis();
        let next = {
            let mut idle = self.idle.borrow_mut();
            idle.retain(|entry| entry.expires > now);
            idle.iter().map(|entry| entry.expires).min()
        };
        if let Some(next) = next {
            self.schedule_idle_alarm(next).await?;
        }
        Response::empty()
    }
}

/// Server host key, port and the UTC day (Unix seconds) a transfer happened in.
type TransferKey = (String, u16, u64);

async fn record_transfers(
    db: &Db,
    pending: BTreeMap<TransferKey, crate::provider_usage::TransferTotals>,
) -> Result<()> {
    for ((host, port, day), totals) in pending {
        crate::provider_usage::record(db, &host, port, day, totals).await?;
    }
    Ok(())
}

impl ProviderConnections {
    /// Removes and returns the buffered transfer totals whose key matches.
    fn take_transfers(
        &self,
        matches: impl Fn(&TransferKey) -> bool,
    ) -> BTreeMap<TransferKey, crate::provider_usage::TransferTotals> {
        let mut transfers = self.transfers.borrow_mut();
        let (taken, kept) = std::mem::take(&mut *transfers)
            .into_iter()
            .partition(|(key, _)| matches(key));
        *transfers = kept;
        taken
    }

    async fn add_transfer(
        &self,
        server: &config::Server,
        transfer: crate::provider_usage::Transfer,
    ) -> Result<()> {
        let now = worker::Date::now().as_millis();
        let first = {
            let mut transfers = self.transfers.borrow_mut();
            let first = transfers.is_empty();
            transfers
                .entry((
                    server.host_key(),
                    server.port,
                    crate::provider_usage::utc_day(now),
                ))
                .or_default()
                .add(transfer);
            first
        };
        if now.saturating_sub(self.transfers_flushed.get()) >= STATS_FLUSH_MS {
            self.transfers_flushed.set(now);
            let pending = self.take_transfers(|_| true);
            if record_transfers(&Db::new(&self.env)?, pending)
                .await
                .is_err()
            {
                worker::console_warn!("Could not record provider transfer usage");
            }
        } else if first {
            // Write the remainder after the last batch even if no batch follows.
            self.schedule_idle_alarm(now + STATS_FLUSH_MS).await?;
        }
        Ok(())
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
            // Idle leases for a sibling endpoint must not block an active batch.
            idle.pop();
        }
        None
    }

    async fn schedule_idle_alarm(&self, due: u64) -> Result<()> {
        let storage = self.state.storage();
        if !storage
            .get_alarm()
            .await?
            .is_some_and(|when| when <= due as i64)
        {
            storage
                .set_alarm(Duration::from_millis(
                    due.saturating_sub(worker::Date::now().as_millis()),
                ))
                .await?;
        }
        Ok(())
    }

    fn session(&self, server: &config::Server) -> Rc<CancellationToken> {
        let mut sessions = self.sessions.borrow_mut();
        sessions.retain(|_, token| token.strong_count() != 0);
        let slot = sessions
            .entry((server.host_key(), server.port))
            .or_default();
        slot.upgrade().unwrap_or_else(|| {
            let token = Rc::new(CancellationToken::new());
            *slot = Rc::downgrade(&token);
            token
        })
    }

    async fn manage(&self, command: ProviderCommand) -> Result<Response> {
        use crate::api::{failure, success};

        let settings = config::current(&self.env, &Db::new(&self.env)?).await?;
        let Some(server) = command.find(&settings) else {
            return failure("Saved server is unavailable", 404);
        };
        let server = server.with_proxy(settings.outbound_proxy.as_ref());
        let server = server.as_ref();
        let storage = self.state.storage();
        let keys = Cooldown::new(server);
        let now = worker::Date::now().as_millis();
        match command.action {
            ProviderAction::Disconnect => {
                self.close_idle(server);
                if let Some(session) = self
                    .sessions
                    .borrow_mut()
                    .remove(&(server.host_key(), server.port))
                    .and_then(|token| token.upgrade())
                {
                    session.cancel();
                }
                success()
            }
            ProviderAction::Block {
                seconds: seconds @ 1..=3600,
            } => {
                self.close_idle(server);
                storage
                    .put(&keys.manual, now + u64::from(seconds) * 1000)
                    .await?;
                success()
            }
            ProviderAction::Block { .. } => {
                failure("Choose a block between 1 and 3600 seconds", 400)
            }
            ProviderAction::Unblock => {
                storage
                    .delete_multiple(vec![keys.manual, keys.endpoint, keys.account])
                    .await?;
                let connection_limit_cooldown = storage
                    .get::<u64>("retry_after")
                    .await?
                    .is_some_and(|until| now < until);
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
                let cap = NonZeroU16::new(u16::from(server.connection_cap(&settings.servers)))
                    .ok_or_else(|| error("invalid provider cap"))?;
                let connections = self.connections.capped(cap);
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
                                                    "mb_s": (elapsed_ms != 0).then(|| bytes as f64 / elapsed_ms as f64 / 1000.0),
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
                                "connection_cap": cap.get(), "transfer": transfer,
                            }))
                        }
                        Err(ConnectError::Nntp(NntpError::LocalConnectionLimit)) => {
                            failure("Provider connection capacity is busy", 429)
                        }
                        Err(err) => {
                            let reason = match err {
                                ConnectError::Nntp(reason) => reason,
                                _ => NntpError::Closed,
                            };
                            keys.record(&storage, &server.policy, Some(&reason)).await?;
                            let message = match reason {
                                NntpError::Authentication(_) => {
                                    "Provider rejected the saved credentials"
                                }
                                NntpError::ServerConnectionLimit(_) => {
                                    "Provider reported its connection limit"
                                }
                                _ => "Could not establish a secure NNTP session",
                            };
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

struct Cooldown {
    account: String,
    endpoint: String,
    manual: String,
}

impl Cooldown {
    fn new(server: &config::Server) -> Self {
        let endpoint = format!("{}:{}", server.host_key(), server.port);
        Self {
            account: format!(
                "account:{}",
                crate::pipeline::hex_bytes(&Sha256::digest(server.login.username.as_bytes()))
            ),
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
        let mut keys = vec!["retry_after", self.manual.as_str()];
        if !policy.disable_penalties {
            keys.extend([self.account.as_str(), self.endpoint.as_str()]);
        }
        let values = storage.get_multiple(keys.clone()).await?;
        for key in keys {
            let value = values.get(&key.into());
            if !value.is_undefined() && serde_wasm_bindgen::from_value::<u64>(value)? > now {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn record(
        &self,
        storage: &worker::Storage,
        policy: &config::ProviderPolicy,
        failure: Option<&NntpError>,
    ) -> Result<()> {
        let now = worker::Date::now().as_millis();
        match failure {
            Some(NntpError::ServerConnectionLimit(_)) => {
                storage.put("retry_after", now + 60_000).await?
            }
            Some(NntpError::Authentication(_)) if !policy.disable_penalties => {
                storage.put(&self.account, now + 300_000).await?
            }
            Some(_) if !policy.disable_penalties && policy.outage_backoff_seconds != 0 => {
                storage
                    .put(
                        &self.endpoint,
                        now + u64::from(policy.outage_backoff_seconds) * 1000,
                    )
                    .await?
            }
            _ => {}
        }
        Ok(())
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
    batch: &Batch,
    connections: &ConnectionLimit,
    charged: &Cell<crate::provider_usage::Transfer>,
    client: Option<Client>,
    keep: bool,
) -> Result<ReadBatch> {
    let ids = &batch.ids;
    let origin = server.origin().map_err(|e| error(e.to_string()))?;
    let route = server.route().map_err(|e| error(e.to_string()))?;
    let credentials = server.credentials().map_err(|e| error(e.to_string()))?;
    let depth = usize::from(server.policy.pipeline_depth);
    let limits = Limits::new(depth, ARTICLE_BYTES).map_err(|e| error(e.to_string()))?;
    let mut envelope = Envelope {
        articles: vec![None; ids.len()],
        wire_bytes: 0,
        errors: Vec::new(),
        blocked: false,
        unavailable: false,
        present: Vec::new(),
        counters: None,
    };
    let mut output = Vec::new();
    let mut counters = ServerCounters::default();
    let mut failure = None;
    let mut idle = None;
    let connected = match client {
        Some(client) => Ok(client),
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
            for (chunk, ids) in ids.chunks(depth).enumerate() {
                let start = chunk * depth;
                let requests: Vec<_> = ids
                    .iter()
                    .map(|id| {
                        if batch.stat {
                            NntpRequest::Stat(id)
                        } else {
                            NntpRequest::Body(id)
                        }
                    })
                    .collect();
                let mut meter = charged.get();
                meter.tried += ids.len() as u32;
                meter.failed += ids.len() as u32;
                charged.set(meter);
                let mut replies = Vec::with_capacity(ids.len());
                let result = client.pipeline_into(&requests, &mut replies).await;
                let next = start + replies.len();
                for (position, reply) in (start..).zip(replies) {
                    match reply {
                        Ok(NntpResponse::Body(body)) => {
                            envelope.wire_bytes += body.len() as u32;
                            let mut meter = charged.get();
                            meter.bytes = envelope.wire_bytes;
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
        envelope: RawEnvelope {
            batch: envelope,
            counters,
        },
        output,
        failure,
        idle,
    })
}

struct ReadBatch {
    envelope: RawEnvelope,
    output: Vec<Vec<u8>>,
    failure: Option<NntpError>,
    idle: Option<Client>,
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
    Received(Fetched),
    Missing,
    Error,
}

enum Fetched {
    Body(Article),
    Present,
}

struct BatchResult {
    replies: Vec<Reply>,
    bytes: u64,
    blocked: bool,
    unavailable: bool,
    untested: bool,
    quota: bool,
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
        posted_at: source.posted_at,
        stat: source.stat,
        snapshot: source.snapshot.clone(),
        live: source.live.clone(),
        live_read_at: source.live_read_at,
        return_counters: !source.stat,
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
            unavailable: false,
            untested: false,
            quota: false,
        });
    }
    if matches!(result.status_code(), 409 | 423 | 503) {
        return Ok(BatchResult {
            replies: (0..ids.len()).map(|_| Reply::Error).collect(),
            bytes: 0,
            blocked: result.status_code() != 409,
            unavailable: result.status_code() == 503,
            untested: result.status_code() != 409,
            quota: result.status_code() == 423,
        });
    }
    if result.status_code() != 200 {
        return Err(error("article service unavailable"));
    }
    let raw = result.headers().get(RAW_ARTICLES)?.is_some();
    if batch.stat && !raw {
        return Err(error("article availability response is missing"));
    }
    let bytes = bounded(result.stream()?, ids.len() * ARTICLE_BYTES + MAX_FRAME).await?;
    let (envelope, mut payload, mut bodies) = if raw {
        let (envelope, bodies, counters) = decode_batch(&bytes, ids.len())?;
        if !batch.stat {
            add_stats(&source.servers[server], &counters);
        }
        (envelope, &[][..], bodies.into_iter())
    } else {
        let (mut envelope, payload) = unpack_batch::<Envelope<ArticleMeta>>(&bytes)?;
        if let Some(counters) = envelope.counters.take() {
            add_stats(&source.servers[server], &counters);
        }
        (envelope, payload, Vec::new().into_iter())
    };
    if envelope.articles.len() != ids.len() {
        return Err(error("invalid article count"));
    }
    let mut articles = Vec::new();
    for (position, meta) in envelope.articles.into_iter().enumerate() {
        let article = if let Some(meta) = meta {
            let body = if raw {
                bodies.next().ok_or_else(|| error("missing article body"))?
            } else {
                let (body, remaining) = payload
                    .split_at_checked(meta.bytes)
                    .ok_or_else(|| error("truncated article data"))?;
                payload = remaining;
                body.to_vec()
            };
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
    if !payload.is_empty() {
        return Err(error("unexpected article data"));
    }
    Ok(BatchResult {
        replies: articles,
        bytes: u64::from(envelope.wire_bytes),
        blocked: envelope.blocked,
        unavailable: envelope.unavailable,
        untested: envelope.blocked && envelope.unavailable,
        quota: false,
    })
}

async fn retry_batch(source: &ArticleSource<'_>, server: usize, ids: &[&str]) -> BatchResult {
    let fetch = async |ids: &[&str]| {
        fetch_batch(source, server, ids)
            .await
            .unwrap_or_else(|_| BatchResult {
                replies: (0..ids.len()).map(|_| Reply::Error).collect(),
                bytes: (ids.len() * ARTICLE_BYTES) as u64,
                blocked: false,
                unavailable: true,
                untested: false,
                quota: false,
            })
    };
    let mut batch = fetch(ids).await;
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
        let retry = fetch(&pending).await;
        batch.bytes += retry.bytes;
        batch.blocked = retry.blocked;
        batch.unavailable = retry.unavailable;
        batch.untested = retry.untested;
        batch.quota = retry.quota;
        for (position, reply) in positions.into_iter().zip(retry.replies) {
            batch.replies[position] = reply;
        }
    }
    batch
}

#[derive(Clone, Copy)]
struct DownloadControls {
    checked_at: u64,
    bandwidth: config::Bandwidth,
    available: [bool; config::MAX_SERVERS],
    quota_reached: bool,
}

struct ArticleSource<'a> {
    service: Fetcher,
    env: &'a Env,
    db: &'a Db,
    id: &'a str,
    posted_at: u64,
    servers: &'a [config::Server],
    policy: &'a config::DownloadPolicy,
    stat: bool,
    cancel: &'a CancellationToken,
    controls: Option<DownloadControls>,
    next_peer: usize,
    /// Digest of the job snapshot, sent with each article batch.
    snapshot: Option<String>,
    /// Digest of the live configuration last read and when, sent with each article batch.
    live: Option<String>,
    live_read_at: u64,
    /// Controls read with the phase, used for the first check.
    seed: Option<crate::db::LiveControls>,
}

impl ArticleSource<'_> {
    async fn refresh_controls(&mut self) -> nzb_storage::Result<DownloadControls> {
        let now = worker::Date::now().as_millis();
        let live = match self.seed.take() {
            Some(seed) if now.saturating_sub(seed.read_at) < CONTROL_REFRESH_MS => seed,
            _ => self
                .db
                .live_controls()
                .await
                .map_err(|_| download_error("could not read the bandwidth limit"))?,
        };
        self.live = live.sealed.as_deref().map(config::digest);
        self.live_read_at = live.read_at;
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
            checked_at: now,
            bandwidth,
            available,
            quota_reached,
        };
        self.controls = Some(state);
        Ok(state)
    }

    async fn controls(&mut self) -> nzb_storage::Result<(u32, [bool; config::MAX_SERVERS])> {
        loop {
            if self.cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            let now = worker::Date::now().as_millis();
            let state = match self.controls {
                Some(state) if now.saturating_sub(state.checked_at) < CONTROL_REFRESH_MS => state,
                _ => self.refresh_controls().await?,
            };
            if !state.quota_reached && !state.bandwidth.paused && state.available.contains(&true) {
                return Ok((state.bandwidth.bytes_per_second, state.available));
            }
            self.wait(if state.quota_reached { 15_000 } else { 5_000 })
                .await?;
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
        let mut articles: Vec<_> = (0..segments.len()).map(|_| None).collect();
        let mut rechecked_open_quota = false;
        loop {
            let (errors, quota) = self.fetch_waves(segments, progress, &mut articles).await?;
            if !articles
                .iter()
                .zip(errors)
                .any(|(article, failed)| article.is_none() && failed)
            {
                return Ok(articles.into());
            }
            // The provider may spend its last available bytes after our cached
            // quota check. Preserve received articles and wait before retrying gaps.
            if quota {
                if self.refresh_controls().await?.quota_reached {
                    self.controls().await?;
                    rechecked_open_quota = false;
                    continue;
                }
                if !rechecked_open_quota {
                    // A reset may have landed between the denial and the read.
                    rechecked_open_quota = true;
                    continue;
                }
            }
            return Err(download_error(
                "provider errors prevented confirming whether some articles are missing",
            ));
        }
    }

    async fn fetch_waves(
        &mut self,
        segments: &[NzbSegment],
        progress: u64,
        articles: &mut [Option<Fetched>],
    ) -> nzb_storage::Result<(Vec<bool>, bool)> {
        let mut errors = vec![false; segments.len()];
        let mut quota = false;
        let mut tiers: Vec<_> = self.servers.iter().enumerate().collect();
        tiers.sort_by_key(|(_, server)| server.tier);
        let mut attempted = vec![0u8; segments.len()];
        let mut blocked_peers = [false; config::MAX_SERVERS];
        for peers in tiers.chunk_by(|(_, a), (_, b)| a.tier == b.tier) {
            if self.policy.parallel_peers && peers.len() > 1 {
                quota |= self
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
            }
            for &(index, server) in peers {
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
                let lanes = self.lanes(server, pending.len());
                let batch = pending.len().div_ceil(lanes).min(MAX_WAVE / lanes).max(1);
                let wave_size = batch * lanes;
                for (group, wave) in pending.chunks(wave_size).enumerate() {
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
                    let mut unavailable = false;
                    let mut blocked = false;
                    let mut untested = false;
                    for (positions, response) in wave.chunks(batch).zip(responses) {
                        wire_bytes += response.bytes;
                        unavailable |= response.unavailable;
                        blocked |= response.blocked;
                        untested |= response.untested;
                        quota |= response.quota;
                        for (&position, reply) in positions.iter().zip(response.replies) {
                            match reply {
                                Reply::Received(article) => articles[position] = Some(article),
                                Reply::Missing => {}
                                Reply::Error => errors[position] = true,
                            }
                        }
                    }
                    let provider_delay = provider_delay(wire_bytes, server.bytes_per_second, start);
                    self.throttle(wire_bytes, global_limit, provider_delay, start, progress)
                        .await?;
                    if unavailable && server.policy.required {
                        return Err(download_error("a required provider is unavailable"));
                    }
                    if blocked {
                        if untested {
                            // A block or quota leaves later waves untested.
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
        Ok((errors, quota))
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
    ) -> nzb_storage::Result<bool> {
        let mut quota = false;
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
            let shares: Vec<_> = wave
                .chunks(wave.len().div_ceil(lanes))
                .enumerate()
                .map(|(lane, positions)| (available[(first + lane) % available.len()], positions))
                .collect();
            self.next_peer = self.next_peer.wrapping_add(shares.len());
            let groups: Vec<_> = shares
                .into_iter()
                .flat_map(|(peer, positions)| {
                    let lanes = self.lanes(peer.1, positions.len());
                    positions
                        .chunks(positions.len().div_ceil(lanes))
                        .map(move |batch| (peer, batch))
                })
                .collect();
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
                quota |= response.quota;
                bytes[index] += response.bytes;
                blocked[index] |= response.blocked;
                if response.untested {
                    untested |= 1 << index;
                }
                for (&position, reply) in positions.iter().zip(response.replies) {
                    attempted[position] |= 1 << index;
                    match reply {
                        Reply::Received(article) => articles[position] = Some(article),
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
                    provider_delay(bytes[*index], server.bytes_per_second, start)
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
        Ok(quota)
    }

    fn lanes(&self, server: &config::Server, articles: usize) -> usize {
        let connections = usize::from(server.connection_cap(self.servers));
        connections
            .min(articles.div_ceil(usize::from(server.policy.pipeline_depth)))
            .max(1)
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
            flush_stats(self.db, false).await;
            if wire_bytes != 0 && rate_sample_due(self.id, now) {
                let rate = sent / now.saturating_sub(start).max(1).saturating_add(delay);
                self.db
                    .download_sample(self.id, progress, rate)
                    .await
                    .map_err(|_| download_error("could not record download progress"))?;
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
    #[serde(default)]
    pub missing_articles: usize,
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
                    .fetch_bodies(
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
                self.cursor.missing_articles += 1;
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
    settings: &config::Settings,
    (cursor, prior): (Cursor, u64),
    concurrent: bool,
) -> Result<Data> {
    if settings.servers.is_empty() {
        return Err(error("Configure a Usenet server before downloading"));
    }
    let mut download = FileStream {
        source: ArticleSource::new(env, context, settings, file.date, false)?,
        file,
        cursor,
        buffered: VecDeque::new(),
        max_size: file
            .total_bytes()
            .saturating_mul(4)
            .saturating_add(32 * 1024 * 1024),
        fetched: 0,
        prior,
        wave_limit: (usize::from(settings.download.article_cache_mib) * 1024 * 1024
            / ARTICLE_BYTES)
            .min(if concurrent {
                4
            } else if settings.download.direct_decode {
                MAX_WAVE
            } else {
                MAX_WAVE / 2
            }),
    };
    let mut body = Vec::with_capacity(PART_SIZE);
    let appended = download.append(&mut body).await;
    // A finished, failed or cancelled file writes its counters now; a later part
    // of the same file can still add to them.
    flush_stats(context.db, !matches!(appended, Ok(false))).await;
    let done = appended.map_err(|err| error(err.to_string()))?;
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
        settings: &'a config::Settings,
        posted_at: u64,
        stat: bool,
    ) -> Result<Self> {
        Ok(Self {
            service: env.service("ARTICLES")?,
            env,
            db: context.db,
            id: context.id,
            posted_at,
            servers: &settings.servers,
            policy: &settings.download,
            stat,
            cancel: &context.cancel,
            controls: None,
            next_peer: 0,
            snapshot: context.snapshot_digest(),
            live: None,
            live_read_at: 0,
            seed: context.take_live(),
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

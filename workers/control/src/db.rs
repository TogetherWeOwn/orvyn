use std::collections::BTreeMap;

use nzb_core::observability::{split_failure, Reference};
use nzb_storage::{CleanupJournal, PublicationJournal, StorageError};
use serde::{Deserialize, Serialize};
use worker::{wasm_bindgen::JsValue, D1Database, D1PreparedStatement, D1Result, Env, Result};

use crate::credentials::QueueReadGate;

pub const NEW_ATTEMPT_PHASE: &str = "Starting again";

#[derive(Clone, Deserialize, Serialize)]
pub struct Job {
    pub id: String,
    pub name: String,
    pub category: String,
    pub priority: i32,
    pub state: String,
    pub running: u8,
    pub started: u8,
    pub bytes: u64,
    pub done_bytes: u64,
    pub phase: String,
    #[serde(serialize_with = "serialize_failure")]
    pub failure: Option<String>,
    pub output: Option<String>,
    #[serde(default)]
    pub failed_output: u8,
    #[serde(default)]
    pub can_remove_output: u8,
    pub created: u64,
    pub finished: Option<u64>,
    pub started_at_ms: Option<u64>,
    #[serde(skip_serializing)]
    pub output_prefix: Option<String>,
    #[serde(default, rename(serialize = "output_prefix"))]
    pub folder: Option<String>,
    #[serde(skip_serializing)]
    pub folder_number: u32,
    pub attempt: u32,
    #[serde(skip_serializing)]
    pub ended_attempt: Option<u32>,
    pub post_processing: u8,
    #[serde(default, skip_serializing)]
    pub proof_fixture: Option<crate::failure::ProofFixture>,
    #[serde(default)]
    pub media_duplicate: u8,
    #[serde(default, skip_serializing)]
    pub nested_parent: Option<String>,
    #[serde(default, skip_serializing)]
    pub grab_index_key: Option<String>,
    #[serde(default, skip_serializing)]
    pub file_order: Option<String>,
    #[serde(default, skip_serializing)]
    pub history_stages: Option<String>,
    #[serde(default, skip_serializing)]
    pub single_output_key: Option<String>,
    #[serde(default, skip_serializing)]
    pub benchmark_download_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_index: Option<usize>,
}

impl Job {
    /// Ends the name of the folder that this attempt publishes to. An older version ends every folder
    /// with the job's ID, so it never builds this name.
    pub fn folder_suffix(&self) -> String {
        format!("{}-{}", self.id, self.folder_number)
    }

    /// The folder of a finished job. A late write of an older version can still change
    /// `output_prefix`, so that counts only when the older version finished the job.
    pub fn output_folder(&self) -> Option<&str> {
        let output = self.output.as_deref()?;
        let folder = self.folder.as_deref();
        folder
            .filter(|folder| output.ends_with(folder))
            .or(self.output_prefix.as_deref())
    }

    pub fn failure_message(&self) -> Option<&str> {
        self.failure
            .as_deref()
            .map(|message| split_failure(message).1)
    }

    pub fn failure_ref(&self) -> Option<Reference> {
        failure_ref(&self.id, &self.state, &self.phase, self.failure.as_deref())
    }

    pub fn duration_ms(&self, finished_ms: u64) -> u64 {
        finished_ms.saturating_sub(self.started_at_ms.unwrap_or(self.created * 1_000))
    }
}

pub fn failure_ref(id: &str, state: &str, phase: &str, failure: Option<&str>) -> Option<Reference> {
    if state != "failed" {
        return None;
    }
    let step = if phase == "Grab failed" {
        "grab NZB"
    } else {
        "download pipeline"
    };
    Some(
        failure
            .and_then(Reference::from_failure)
            .unwrap_or_else(|| Reference::job(id).step(step)),
    )
}

fn serialize_failure<S: serde::Serializer>(
    message: &Option<String>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    message
        .as_deref()
        .map(|message| split_failure(message).1)
        .serialize(serializer)
}

#[derive(Deserialize, Serialize)]
pub struct Audit {
    state: String,
    phase: String,
    at: u64,
}

#[derive(Deserialize)]
pub struct QueueStats {
    pub bytes: u64,
    pub left: u64,
    pub rate: u64,
    pub active_id: Option<String>,
    pub active_priority: Option<i32>,
    pub active: u64,
    pub running: u64,
    pub jobs: u64,
}

#[derive(Deserialize, Serialize)]
pub struct ServerStats {
    host: String,
    port: u16,
    bytes: u64,
    articles_ok: u64,
    articles_missing: u64,
    errors: u64,
}

#[derive(Default, Deserialize, Serialize)]
pub struct ServerCounters {
    pub bytes: u32,
    pub articles_ok: u32,
    pub articles_missing: u32,
    pub errors: u32,
}

#[derive(Clone, Copy, Default)]
pub struct ServerTotals {
    pub bytes: u64,
    pub articles_ok: u64,
    pub articles_missing: u64,
    pub errors: u64,
}

impl ServerTotals {
    pub fn add(&mut self, counters: &ServerCounters) {
        self.merge(&Self {
            bytes: counters.bytes.into(),
            articles_ok: counters.articles_ok.into(),
            articles_missing: counters.articles_missing.into(),
            errors: counters.errors.into(),
        });
    }

    pub fn merge(&mut self, other: &Self) {
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.articles_ok = self.articles_ok.saturating_add(other.articles_ok);
        self.articles_missing = self.articles_missing.saturating_add(other.articles_missing);
        self.errors = self.errors.saturating_add(other.errors);
    }
}

/// Counters by host, port and the reset generation their batches started in. Without a
/// generation they always count.
pub type CounterKey = (String, u16, Option<u32>);

/// A handful of servers at most, so a list keeps the Worker smaller than a map would.
#[derive(Default)]
pub struct PendingCounters(Vec<(CounterKey, ServerTotals)>);

impl PendingCounters {
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn add(&mut self, key: CounterKey, totals: &ServerTotals) {
        match self.0.iter_mut().find(|(known, _)| *known == key) {
            Some((_, sum)) => sum.merge(totals),
            None => self.0.push((key, *totals)),
        }
    }

    pub fn append(&mut self, other: Self) {
        for (key, totals) in other.0 {
            self.add(key, &totals);
        }
    }
}

pub struct Db(pub D1Database);

const QUEUE_CONTROLS: &str = "SELECT (SELECT sealed FROM configuration WHERE id = 1) AS sealed,
    (SELECT paused AND (pause_until IS NULL OR pause_until > unixepoch())
        FROM queue_control WHERE id = 1) AS paused,
    (SELECT pause_until FROM queue_control
        WHERE id = 1 AND paused = 1 AND pause_until > unixepoch()) AS pause_until,
    (SELECT dispatch_tag FROM queue_control WHERE id = 1) AS dispatch_tag,
    (SELECT speed_limit FROM queue_control WHERE id = 1) AS speed_limit";

const HISTORY_TOTALS: &str = "SELECT
    coalesce(sum(iif(finished >= unixepoch() - 86400, CAST(done_bytes AS REAL), 0)), 0) AS day,
    coalesce(sum(iif(finished >= unixepoch() - 604800, CAST(done_bytes AS REAL), 0)), 0) AS week,
    coalesce(sum(iif(finished >= unixepoch() - 2592000, CAST(done_bytes AS REAL), 0)), 0) AS month,
    coalesce(sum(CAST(done_bytes AS REAL)), 0) AS total
 FROM jobs WHERE state = 'completed' AND finished IS NOT NULL";

const QUEUE_STATS: &str = "coalesce(sum(CAST(bytes AS REAL)), 0) AS bytes,
    coalesce(sum(CAST(bytes - done_bytes AS REAL)), 0) AS left,
    coalesce(max(CASE WHEN running = 1 AND state = 'active' AND rate_updated_ms >= ?2
                 THEN download_rate END), 0) AS rate,
    max(CASE WHEN running = 1 AND state = 'active' THEN id END) AS active_id,
    max(CASE WHEN running = 1 AND state = 'active' THEN priority END) AS active_priority,
    count(*) FILTER (WHERE running = 1 AND state = 'active') AS active,
    count(*) FILTER (WHERE running = 1) AS running,
    count(*) AS jobs";

#[derive(Deserialize)]
pub struct QueueControls {
    pub sealed: Option<String>,
    pub paused: Option<u8>,
    pub speed_limit: Option<i64>,
    pause_until: Option<u64>,
    dispatch_tag: Option<String>,
}

#[derive(Deserialize)]
pub struct StatusControls {
    pub paused: u8,
    pub pause_until: Option<u64>,
    pub dispatch_tag: Option<String>,
    pub speed_limit: Option<i64>,
    pub post_processing_paused: u8,
    pub quota_enabled: u8,
}

#[derive(Deserialize)]
struct JobCount {
    total: u64,
}

pub struct QueuePage {
    pub slots: Vec<Job>,
    pub stats: QueueStats,
    pub controls: QueueControls,
    pub total: u64,
}

pub struct HistoryPage {
    pub slots: Vec<Job>,
    pub total: u64,
    pub controls: QueueControls,
    pub totals: HistoryTotals,
}

pub struct Dashboard {
    pub sealed: Option<String>,
    pub paused: bool,
    pub pause_until: Option<u64>,
    pub dispatch_tag: Option<String>,
    pub speed_limit: Option<i64>,
    pub queue: Vec<Job>,
    pub queue_total: u64,
    pub history: Vec<Job>,
    pub history_total: u64,
    pub stats: QueueStats,
    pub recent_completed: u64,
}

#[derive(Clone)]
pub struct LiveControls {
    pub sealed: Option<String>,
    pub speed_limit: Option<i64>,
    /// A `host:port=generation` line for each server whose counters were reset.
    pub counter_resets: String,
    pub read_at: u64,
}

const LIVE_CONTROLS: &str = "(SELECT sealed FROM configuration WHERE id = 1) AS sealed,
    (SELECT speed_limit FROM queue_control WHERE id = 1) AS speed_limit,
    (SELECT coalesce(group_concat(host || ':' || port || '=' || generation, char(10)), '') FROM server_counters_reset) AS counter_resets";

#[derive(Deserialize)]
struct LiveControlsRow {
    sealed: Option<String>,
    speed_limit: Option<i64>,
    counter_resets: String,
}

impl LiveControlsRow {
    fn observed(self, read_at: u64) -> LiveControls {
        LiveControls {
            sealed: self.sealed,
            speed_limit: self.speed_limit,
            counter_resets: self.counter_resets,
            read_at,
        }
    }
}

pub struct ClaimedPhase {
    pub job: Job,
    pub snapshot: Option<String>,
    pub live: LiveControls,
    pub post_processing_paused: bool,
}

pub enum HistoryDeletion {
    Removed(Vec<String>),
    TooMany,
    UnknownDestination,
}

pub const QUEUE_ORDER: &str = "priority DESC, queue_position IS NULL, queue_position, sequence";
const CANCEL_QUEUE: &str = "hidden = 1, state = iif(running = 1, 'cancelling', 'deleted'),
    grab_payload = NULL, cleanup = iif(running = 1, 0, 1),
    finished = iif(running = 1, NULL, unixepoch())";

#[derive(Default, Deserialize, Serialize)]
pub struct JobFilters {
    pub search: String,
    pub categories: Vec<String>,
    pub statuses: Vec<String>,
    pub priorities: Vec<i32>,
    pub ids: Vec<String>,
    pub archive: bool,
}

impl JobFilters {
    pub fn has_conditions(&self) -> bool {
        !self.search.is_empty()
            || !self.categories.is_empty()
            || !self.statuses.is_empty()
            || !self.priorities.is_empty()
            || !self.ids.is_empty()
    }
}

const FILTER_JOBS: &str = "
    (json_extract(?1, '$.search') = '' OR instr(lower(name), lower(json_extract(?1, '$.search'))) > 0)
    AND (json_array_length(?1, '$.categories') = 0 OR category IN (SELECT value FROM json_each(?1, '$.categories')))
    AND (json_array_length(?1, '$.statuses') = 0 OR state IN (SELECT value FROM json_each(?1, '$.statuses')))
    AND (json_array_length(?1, '$.priorities') = 0 OR priority IN (SELECT value FROM json_each(?1, '$.priorities')))
    AND (json_array_length(?1, '$.ids') = 0 OR id IN (SELECT value FROM json_each(?1, '$.ids')))";

#[derive(Clone, Copy, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueSort {
    #[default]
    Manual,
    Name,
    Size,
    Remaining,
    Age,
    Eta,
}

impl QueueSort {
    pub fn order(self, descending: bool) -> String {
        let column = match self {
            Self::Manual => return format!("running DESC, {QUEUE_ORDER}"),
            Self::Name => "name COLLATE NOCASE",
            Self::Size => "bytes",
            Self::Remaining => "max(0, bytes - done_bytes)",
            Self::Age => "CASE WHEN posted_at = 0 THEN NULL ELSE -posted_at END",
            Self::Eta => "max(0, bytes - done_bytes)",
        };
        let direction = if descending { "DESC" } else { "ASC" };
        format!("{column} {direction} NULLS LAST, {QUEUE_ORDER}")
    }
}

#[derive(Deserialize, Serialize)]
pub struct HistoryTotals {
    pub day: u64,
    pub week: u64,
    pub month: u64,
    pub total: u64,
}

impl Db {
    pub fn new(env: &Env) -> Result<Self> {
        Ok(Self(env.d1("DB")?))
    }

    pub fn prepare(&self, query: impl Into<String>) -> D1PreparedStatement {
        crate::meter::d1_query();
        self.0.prepare(query)
    }

    pub fn sql(&self, query: &str, args: &[JsValue]) -> Result<D1PreparedStatement> {
        self.prepare(query).bind(args)
    }

    fn read_statement(
        &self,
        query: &str,
        args: &[JsValue],
        gate: Option<&QueueReadGate>,
    ) -> Result<D1PreparedStatement> {
        match gate {
            Some(gate) => gate.statement(self, query, args),
            None => self.sql(query, args),
        }
    }

    pub async fn job(&self, id: &str) -> Result<Option<Job>> {
        self.sql("SELECT * FROM jobs WHERE id = ?", &[id.into()])?
            .first(None)
            .await
    }

    pub async fn job_state(&self, id: &str) -> Result<Option<String>> {
        self.sql("SELECT state FROM jobs WHERE id = ?", &[id.into()])?
            .first(Some("state"))
            .await
    }

    pub async fn claim_phase(
        &self,
        id: &str,
        attempt: Option<u32>,
        phase: Option<&str>,
        post_processing: bool,
    ) -> Result<Option<ClaimedPhase>> {
        #[derive(Deserialize)]
        struct Extra {
            snapshot: Option<String>,
            live_sealed: Option<String>,
            live_speed_limit: Option<i64>,
            live_counter_resets: String,
            post_processing_paused: Option<u8>,
        }
        let read_at = worker::Date::now().as_millis();
        let result = self
            .sql(
                "UPDATE jobs SET phase = CASE WHEN ?2 IS NOT NULL AND running = 1
                    AND state <> 'cancelling' AND attempt = coalesce(?4, attempt)
                    AND (NOT ?3 OR (SELECT post_processing_paused FROM queue_control WHERE id = 1) IS NOT 1)
                    THEN ?2 ELSE phase END
                 WHERE id = ?1
                 RETURNING *, (SELECT sealed FROM configuration WHERE id = 1) AS live_sealed,
                    (SELECT speed_limit FROM queue_control WHERE id = 1) AS live_speed_limit,
                    (SELECT coalesce(group_concat(host || ':' || port || '=' || generation, char(10)), '') FROM server_counters_reset) AS live_counter_resets,
                    (SELECT post_processing_paused FROM queue_control WHERE id = 1) AS post_processing_paused",
                &[id.into(), phase.map_or(JsValue::NULL, Into::into), u8::from(post_processing).into(),
                    attempt.map_or(JsValue::NULL, Into::into)],
            )?
            .all()
            .await?;
        let (Some(job), Some(extra)) = (
            result.results::<Job>()?.pop(),
            result.results::<Extra>()?.pop(),
        ) else {
            return Ok(None);
        };
        Ok(Some(ClaimedPhase {
            job,
            snapshot: extra.snapshot,
            post_processing_paused: extra.post_processing_paused == Some(1),
            live: LiveControls {
                sealed: extra.live_sealed,
                speed_limit: extra.live_speed_limit,
                counter_resets: extra.live_counter_resets,
                read_at,
            },
        }))
    }

    pub async fn live_controls(&self) -> Result<LiveControls> {
        let now = worker::Date::now().as_millis();
        let row: Option<LiveControlsRow> = self
            .prepare(format!("SELECT {LIVE_CONTROLS}"))
            .first(None)
            .await?;
        row.map(|row| row.observed(now))
            .ok_or_else(|| crate::error("missing download controls"))
    }

    pub async fn active(&self) -> Result<Option<Job>> {
        self.prepare("SELECT * FROM jobs WHERE running = 1")
            .first(None)
            .await
    }

    pub async fn status_controls(&self) -> Result<StatusControls> {
        self.prepare(
            "SELECT paused AND (pause_until IS NULL OR pause_until > unixepoch()) AS paused,
                    CASE WHEN paused = 1 AND pause_until > unixepoch() THEN pause_until END AS pause_until,
                    dispatch_tag, speed_limit, post_processing_paused, quota_enabled
             FROM queue_control WHERE id = 1",
        )
        .first(None)
        .await?
        .ok_or_else(|| crate::error("missing queue controls"))
    }

    pub async fn paused(&self) -> Result<bool> {
        let paused: Option<u8> = self
            .prepare(
                "SELECT paused AND (pause_until IS NULL OR pause_until > unixepoch()) AS paused
                FROM queue_control WHERE id = 1",
            )
            .first(Some("paused"))
            .await?;
        Ok(paused == Some(1))
    }

    pub async fn pause_until(&self) -> Result<Option<u64>> {
        self.prepare("SELECT pause_until FROM queue_control WHERE id = 1 AND paused = 1 AND pause_until > unixepoch()")
            .first(Some("pause_until")).await
    }

    pub async fn retryable_grab(&self, id: &str) -> Result<bool> {
        Ok(self
            .sql(
                "SELECT 1 AS retryable FROM jobs WHERE id = ? AND grab_payload IS NOT NULL",
                &[id.into()],
            )?
            .first::<u8>(Some("retryable"))
            .await?
            .is_some())
    }

    pub async fn speed_limit(&self) -> Result<Option<i64>> {
        #[derive(Deserialize)]
        struct Limit {
            speed_limit: Option<i64>,
        }
        Ok(self
            .prepare("SELECT speed_limit FROM queue_control WHERE id = 1")
            .first::<Limit>(None)
            .await?
            .and_then(|row| row.speed_limit))
    }

    pub async fn record_server_stats(
        &self,
        server: &crate::config::Server,
        counters: &ServerCounters,
    ) -> Result<()> {
        let mut totals = ServerTotals::default();
        totals.add(counters);
        let mut servers = PendingCounters::new();
        servers.add((server.host_key(), server.port, None), &totals);
        self.add_server_stats(&servers).await
    }

    pub async fn add_server_stats(&self, servers: &PendingCounters) -> Result<()> {
        if !servers.is_empty() {
            self.server_stats_statement(servers)?.run().await?;
        }
        Ok(())
    }

    /// Leaves out counters whose batch started before the server's last counter reset.
    fn server_stats_statement(&self, servers: &PendingCounters) -> Result<D1PreparedStatement> {
        let rows: Vec<_> = servers
            .0
            .iter()
            .map(|((host, port, generation), totals)| {
                serde_json::json!([
                    host,
                    port,
                    totals.bytes,
                    totals.articles_ok,
                    totals.articles_missing,
                    totals.errors,
                    generation
                ])
            })
            .collect();
        self.sql(
            "INSERT INTO server_stats (host, port, bytes, articles_ok, articles_missing, errors)
             SELECT value ->> 0, value ->> 1, value ->> 2, value ->> 3, value ->> 4, value ->> 5
             FROM json_each(?1) WHERE value ->> 6 IS NULL OR value ->> 6 = coalesce(
                (SELECT generation FROM server_counters_reset WHERE host = value ->> 0 AND port = value ->> 1), 0)
             ON CONFLICT (host, port) DO UPDATE SET
             bytes = bytes + excluded.bytes, articles_ok = articles_ok + excluded.articles_ok,
             articles_missing = articles_missing + excluded.articles_missing, errors = errors + excluded.errors",
            &[serde_json::to_string(&rows)?.into()],
        )
    }

    pub async fn server_stats(&self) -> Result<Vec<ServerStats>> {
        self.prepare("SELECT * FROM server_stats ORDER BY host, port")
            .all()
            .await?
            .results()
    }

    pub async fn queue_stats(&self, filters: &JobFilters) -> Result<QueueStats> {
        self.queue_stats_statement(filters, None)?
            .first(None)
            .await?
            .ok_or_else(|| crate::error("missing queue metrics"))
    }

    fn queue_stats_statement(
        &self,
        filters: &JobFilters,
        gate: Option<&QueueReadGate>,
    ) -> Result<D1PreparedStatement> {
        self.bind_queue_stats(
            &format!(
                "SELECT {QUEUE_STATS} FROM jobs
                 WHERE finished IS NULL AND hidden = 0 AND (?1 IS NULL OR ({FILTER_JOBS}))"
            ),
            filters,
            gate,
        )
    }

    fn bind_queue_stats(
        &self,
        query: &str,
        filters: &JobFilters,
        gate: Option<&QueueReadGate>,
    ) -> Result<D1PreparedStatement> {
        let filters = if filters.has_conditions() {
            serde_json::to_string(filters)?.into()
        } else {
            JsValue::NULL
        };
        self.read_statement(
            query,
            &[
                filters,
                (worker::Date::now().as_millis().saturating_sub(10_000) as f64).into(),
            ],
            gate,
        )
    }

    pub fn list_statement(
        &self,
        history: bool,
        (start, limit): (u32, u32),
        filters: &JobFilters,
        sort: QueueSort,
        descending: bool,
        gate: Option<&QueueReadGate>,
    ) -> Result<D1PreparedStatement> {
        let query = if history {
            // Two keys suffice to distinguish a single file from a directory.
            // Use the committed publication record, even after an import moves the file.
            format!("SELECT jobs.*, (publication_destination IS NOT NULL AND output IS NOT NULL) AS can_remove_output,
                (SELECT min(object_key) FROM (
                    SELECT object_key FROM completed_objects WHERE job_id = jobs.id
                    AND (jobs.folder IS NULL OR substr(object_key, 1, length(jobs.folder) + 1) = jobs.folder || '/')
                    LIMIT 2
                ) HAVING count(*) = 1) AS single_output_key,
                (SELECT json_group_array(json_object('name', phase, 'actions', json_array(state)))
                FROM (SELECT phase, iif(state LIKE 'notice:%', 'notice', state) AS state
                      FROM job_audit WHERE job_id = jobs.id
                      AND (state NOT LIKE 'notice:%' OR state = 'notice:' || jobs.attempt)
                      ORDER BY job_audit.state LIKE 'notice:%' DESC, sequence DESC LIMIT 20)) AS history_stages
             FROM jobs WHERE finished IS NOT NULL AND state IN ('completed', 'failed') AND history_removed = 0
             AND hidden = json_extract(?1, '$.archive') AND {FILTER_JOBS}
             ORDER BY finished DESC, sequence DESC LIMIT ?2 OFFSET ?3")
        } else {
            let order = sort.order(descending);
            format!("SELECT * FROM (
                SELECT jobs.*, row_number() OVER (ORDER BY running DESC, {QUEUE_ORDER}) - 1 AS queue_index
                FROM jobs WHERE finished IS NULL AND hidden = 0
             ) WHERE {FILTER_JOBS} ORDER BY {order} LIMIT ?2 OFFSET ?3")
        };
        self.read_statement(
            &query,
            &[
                serde_json::to_string(filters)?.into(),
                limit.into(),
                start.into(),
            ],
            gate,
        )
    }

    pub async fn count(&self, history: bool, filters: &JobFilters) -> Result<u64> {
        self.count_statement(history, filters, None)?
            .first(Some("total"))
            .await?
            .ok_or_else(|| crate::error("missing job count"))
    }

    pub fn count_statement(
        &self,
        history: bool,
        filters: &JobFilters,
        gate: Option<&QueueReadGate>,
    ) -> Result<D1PreparedStatement> {
        self.read_statement(
            &format!(
                "SELECT count(*) AS total FROM jobs WHERE (finished IS NOT NULL) = ?2
                AND hidden = iif(?2 = 0, 0, json_extract(?1, '$.archive'))
                AND (?2 = 0 OR (state IN ('completed', 'failed') AND history_removed = 0)) AND {FILTER_JOBS}"
            ),
            &[
                serde_json::to_string(filters)?.into(),
                u8::from(history).into(),
            ],
            gate,
        )
    }

    pub fn queue_page_statements(
        &self,
        list: D1PreparedStatement,
        filters: &JobFilters,
        gate: Option<&QueueReadGate>,
    ) -> Result<Vec<D1PreparedStatement>> {
        let mut statements = vec![
            list,
            self.queue_stats_statement(filters, gate)?,
            self.read_statement(QUEUE_CONTROLS, &[], gate)?,
        ];
        if filters.has_conditions() {
            statements.push(self.count_statement(false, &JobFilters::default(), gate)?);
        }
        Ok(statements)
    }

    pub async fn queue_page(
        &self,
        statements: Vec<D1PreparedStatement>,
        filtered: bool,
    ) -> Result<QueuePage> {
        let batch = self.0.batch(statements);
        let results = crate::meter::route_io(crate::meter::Binding::D1, batch).await?;
        Self::queue_page_from_results(results.into_iter(), filtered)
    }

    pub fn queue_page_from_results(
        mut results: impl Iterator<Item = D1Result>,
        filtered: bool,
    ) -> Result<QueuePage> {
        let missing = || crate::error("missing queue result");
        let slots = results.next().ok_or_else(missing)?.results()?;
        let stats = results
            .next()
            .ok_or_else(missing)?
            .results::<QueueStats>()?
            .pop()
            .ok_or_else(missing)?;
        let controls = results
            .next()
            .ok_or_else(missing)?
            .results()?
            .pop()
            .ok_or_else(missing)?;
        let total = if filtered {
            results
                .next()
                .ok_or_else(missing)?
                .results::<JobCount>()?
                .pop()
                .ok_or_else(missing)?
                .total
        } else {
            stats.jobs
        };
        Ok(QueuePage {
            slots,
            stats,
            controls,
            total,
        })
    }

    pub fn history_page_statements(
        &self,
        [list, count]: [D1PreparedStatement; 2],
        gate: Option<&QueueReadGate>,
    ) -> Result<Vec<D1PreparedStatement>> {
        Ok(vec![
            list,
            count,
            self.read_statement(QUEUE_CONTROLS, &[], gate)?,
            self.read_statement(HISTORY_TOTALS, &[], gate)?,
        ])
    }

    pub async fn history_page(&self, statements: Vec<D1PreparedStatement>) -> Result<HistoryPage> {
        let batch = self.0.batch(statements);
        let results = crate::meter::route_io(crate::meter::Binding::D1, batch).await?;
        Self::history_page_from_results(results.into_iter())
    }

    pub fn history_page_from_results(
        mut results: impl Iterator<Item = D1Result>,
    ) -> Result<HistoryPage> {
        let missing = || crate::error("missing history result");
        let mut next = || results.next().ok_or_else(missing);
        let slots = next()?.results()?;
        let total = next()?
            .results::<JobCount>()?
            .pop()
            .ok_or_else(missing)?
            .total;
        let controls = next()?.results()?.pop().ok_or_else(missing)?;
        let totals = next()?.results()?.pop().ok_or_else(missing)?;
        Ok(HistoryPage {
            slots,
            total,
            controls,
            totals,
        })
    }

    /// Keep a verification note visible across later stage changes, scoped to this attempt.
    pub async fn recovery_note(&self, id: &str, attempt: u32, note: &str) -> Result<()> {
        self.sql(
            "INSERT INTO job_audit(job_id, state, phase)
             SELECT id, 'notice:' || attempt, ?3 FROM jobs WHERE id = ?1 AND attempt = ?2
             AND NOT EXISTS (SELECT 1 FROM job_audit WHERE job_id = ?1
                 AND state = 'notice:' || jobs.attempt AND phase = ?3)",
            &[id.into(), attempt.into(), note.into()],
        )?
        .run()
        .await?;
        Ok(())
    }

    pub async fn audit(&self, id: &str) -> Result<Vec<Audit>> {
        self.sql(
            "SELECT iif(state LIKE 'notice:%', 'notice', state) AS state, phase, at
            FROM job_audit WHERE job_id = ?1 AND (state NOT LIKE 'notice:%'
                OR state = 'notice:' || (SELECT attempt FROM jobs WHERE id = ?1))
            ORDER BY job_audit.state LIKE 'notice:%' DESC, sequence DESC LIMIT 100",
            &[id.into()],
        )?
        .all()
        .await?
        .results()
    }

    /// Asks the queue to end this attempt and start a new one. An older version that takes over
    /// drops the request, because it writes its own phase. Returns false once the attempt is over.
    pub async fn request_new_attempt(&self, id: &str, attempt: u32) -> Result<bool> {
        let result = self
            .sql(
                "UPDATE jobs SET phase = iif(running = 1, ?3, phase)
                 WHERE id = ?1 AND attempt = ?2 AND state IN ('active', 'paused', 'queued')",
                &[id.into(), attempt.into(), NEW_ATTEMPT_PHASE.into()],
            )?
            .run()
            .await?;
        Ok(result.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0)
    }

    /// Rejects an end that an older version recorded while the attempt still ran. The files of the
    /// attempt are gone by then, so the queue must start a new one.
    pub async fn reject_end(&self, id: &str, attempt: u32) -> Result<()> {
        self.sql(
            "UPDATE jobs SET state = 'failed', phase = ?3, output = NULL
             WHERE id = ?1 AND attempt = ?2 AND cleanup = 1 AND finished IS NULL",
            &[id.into(), attempt.into(), NEW_ATTEMPT_PHASE.into()],
        )?
        .run()
        .await?;
        Ok(())
    }

    /// Returns a job that is not in history yet to the queue as a new attempt, after a cleanup of its
    /// published files. The attempt that it had must have ended, or an older version could go on with
    /// it. Nested NZBs that were staged but never released are withdrawn, or they would count as
    /// duplicates of the ones that the new attempt stages. Without its NZB the job cannot run again,
    /// so it fails.
    pub async fn start_over(&self, id: &str, attempt: u32, has_index: bool) -> Result<()> {
        let update = |changes: &str| {
            self.sql(
                &format!(
                    "WITH ended AS (SELECT id FROM jobs WHERE id = ?1 AND attempt = ?2
                         AND (running = 1 AND state IN ('active', 'paused')
                             OR state IN ('completed', 'failed') AND finished IS NULL))
                     {changes}"
                ),
                &[id.into(), attempt.into()],
            )
        };
        let nested = update(
            "UPDATE jobs SET state = 'deleted', hidden = 1, phase = 'Intake failed', cleanup = 1
             WHERE state = 'ingesting' AND nested_parent IN ended",
        )?;
        let published = update(
            "INSERT OR IGNORE INTO final_objects (job_id, object_key)
             SELECT job_id, object_key FROM completed_objects WHERE job_id IN ended",
        )?;
        let kept = update("DELETE FROM completed_objects WHERE job_id IN ended")?;
        let parent = update(if has_index {
            "UPDATE jobs SET state = iif(state = 'paused', state, 'queued'), phase = 'Waiting',
                running = 0, started = 0, attempt = attempt + 1, started_at_ms = NULL, done_bytes = 0,
                download_rate = 0, rate_updated_ms = 0, output = NULL, output_prefix = NULL, failure = NULL,
                publication_destination = NULL, failed_output = 1, cleanup = 1, quota_charged_at = NULL,
                restarted = 1
             WHERE id IN ended"
        } else {
            "UPDATE jobs SET state = 'failed', output = NULL, output_prefix = NULL, cleanup = 1,
                ended_attempt = attempt, failure = 'The files were not checked before an update. Add the NZB again'
             WHERE id IN ended"
        })?;
        self.0.batch(vec![nested, published, kept, parent]).await?;
        Ok(())
    }

    /// Moves the job to its next folder, because a write that is still on its way to this one must not
    /// reach the files that replace it. The files in this one are then removed.
    pub async fn leave_folder(&self, id: &str, number: u32) -> Result<()> {
        self.sql(
            "UPDATE jobs SET folder = NULL, folder_number = folder_number + 1, output_prefix = NULL
             WHERE id = ? AND folder_number = ?",
            &[id.into(), number.into()],
        )?
        .run()
        .await?;
        Ok(())
    }

    /// Returns false once the job has left the folder that has the file.
    pub async fn set_upload(&self, id: &str, key: &str, upload_id: Option<&str>) -> Result<bool> {
        let result = self
            .sql(
                "UPDATE folder_objects SET upload_id = ?3 WHERE job_id = ?1 AND object_key = ?2",
                &[
                    id.into(),
                    key.into(),
                    upload_id.map_or(JsValue::NULL, Into::into),
                ],
            )?
            .run()
            .await?;
        Ok(result.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0)
    }

    /// Whether ended attempts or older versions left files outside the job's folder.
    pub async fn has_other_files(&self, id: &str) -> Result<bool> {
        let others: Option<u8> = self
            .sql(
                "SELECT EXISTS (SELECT 1 FROM final_objects WHERE job_id = ?1) AS others",
                &[id.into()],
            )?
            .first(Some("others"))
            .await?;
        Ok(others != Some(0))
    }

    pub async fn progress(&self, id: &str, phase: &str, bytes: u64) -> Result<()> {
        self.sql("UPDATE jobs SET phase = ?, done_bytes = max(done_bytes, min(bytes, ?)) WHERE id = ? AND running = 1",
            &[phase.into(), (bytes.min(9_007_199_254_740_991) as f64).into(), id.into()])?
            .run().await?;
        Ok(())
    }

    pub async fn file_progress(
        &self,
        id: &str,
        file: &crate::queue_files::FileProgress,
        step_total: Option<u64>,
        checkpoint: &str,
        counters: &PendingCounters,
    ) -> Result<()> {
        let progress = self.sql(
            "INSERT INTO job_file_progress (job_id, file_id, attempt, position, name, posted_at, bytes, done_bytes, complete, download_checkpoint, checkpoint_version)
             SELECT id, ?2, attempt, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 1 FROM jobs WHERE id = ?1 AND running = 1
             ON CONFLICT (job_id, file_id) DO UPDATE SET
               attempt = excluded.attempt, position = excluded.position, name = excluded.name,
               posted_at = excluded.posted_at, bytes = excluded.bytes,
               done_bytes = CASE WHEN excluded.attempt = job_file_progress.attempt
                  AND excluded.done_bytes < job_file_progress.done_bytes
                  AND json_extract(excluded.download_checkpoint, '$.upload') = json_extract(job_file_progress.download_checkpoint, '$.upload')
                  THEN job_file_progress.done_bytes ELSE excluded.done_bytes END,
               complete = CASE WHEN excluded.attempt = job_file_progress.attempt
                  THEN coalesce(excluded.complete, job_file_progress.complete) ELSE excluded.complete END,
               download_checkpoint = excluded.download_checkpoint,
               checkpoint_version = excluded.checkpoint_version, rollback_checkpoint = NULL",
            &[
                id.into(), (file.file_id as u32).into(), (file.position as u32).into(),
                file.name.as_str().into(), (file.posted_at as f64).into(),
                (file.bytes as f64).into(), (file.done_bytes as f64).into(),
                file.complete.map_or(JsValue::NULL, Into::into),
                checkpoint.into(),
            ],
        )?;
        let mut writes = Vec::new();
        if let Some(total) = step_total {
            writes.push(self.sql(
                "UPDATE jobs SET phase = 'Downloading', done_bytes = max(done_bytes, min(bytes, ?2)) WHERE id = ?1 AND running = 1",
                &[id.into(), (total.min(crate::api::MAX_SAFE_INTEGER) as f64).into()],
            )?);
        }
        if !counters.is_empty() {
            writes.push(self.server_stats_statement(counters)?);
        }
        if writes.is_empty() {
            progress.run().await?;
        } else {
            writes.insert(0, progress);
            self.0.batch(writes).await?;
        }
        Ok(())
    }

    /// Whether a checkpoint is stored. Its write can commit and still return an error.
    pub async fn has_checkpoint(&self, id: &str, file_id: usize, checkpoint: &str) -> Result<bool> {
        let found = self
            .sql(
                "SELECT 1 AS found FROM job_file_progress WHERE job_id = ?1 AND file_id = ?2 AND download_checkpoint = ?3",
                &[id.into(), (file_id as u32).into(), checkpoint.into()],
            )?
            .first::<u8>(Some("found"))
            .await?;
        Ok(found.is_some())
    }

    pub async fn file_committed(
        &self,
        id: &str,
        file_id: usize,
        name: &str,
        complete: bool,
        total: u64,
    ) -> Result<()> {
        let progress = self.sql(
            "UPDATE job_file_progress SET name = coalesce(nullif(?3, ''), name), complete = ?4
             WHERE job_id = ?1 AND file_id = ?2 AND attempt = (SELECT attempt FROM jobs WHERE id = ?1 AND running = 1)",
            &[id.into(), (file_id as u32).into(), name.into(), u8::from(complete).into()],
        )?;
        let job = self.sql(
            "UPDATE jobs SET phase = 'Downloading', done_bytes = max(done_bytes, min(bytes, ?2)) WHERE id = ?1 AND running = 1",
            &[id.into(), (total.min(crate::api::MAX_SAFE_INTEGER) as f64).into()],
        )?;
        self.0.batch(vec![progress, job]).await?;
        Ok(())
    }

    pub async fn begin_publication(&self, env: &Env, id: &str) -> Result<bool> {
        let result = self
            .sql(
                &format!(
                    "UPDATE jobs SET phase = 'Publishing' WHERE id = ? AND running = 1 AND {}",
                    crate::hold::WANTED
                ),
                &[id.into()],
            )?
            .run()
            .await?;
        let begun = result.meta()?.and_then(|meta| meta.changes).unwrap_or(0) != 0;
        crate::hold::may_publish(env, self, begun).await
    }

    pub async fn clear_download_rate(&self, id: &str) -> Result<()> {
        self.sql(
            "UPDATE jobs SET download_rate = 0, rate_updated_ms = ?2 WHERE id = ?1 AND running = 1",
            &[id.into(), (worker::Date::now().as_millis() as f64).into()],
        )?
        .run()
        .await?;
        Ok(())
    }

    pub async fn sample_download_controls(
        &self,
        id: &str,
        attempt: u32,
        bytes: u64,
        rate: u64,
        now: u64,
    ) -> Result<Option<LiveControls>> {
        let result = self
            .sql(
                &format!(
                    "UPDATE jobs SET done_bytes = max(done_bytes, min(bytes, ?2)),
                 download_rate = CASE WHEN ?4 >= rate_updated_ms THEN ?3 ELSE download_rate END,
                 rate_updated_ms = max(rate_updated_ms, ?4)
                 WHERE id = ?1 AND attempt = ?5 AND running = 1 AND state <> 'cancelling'
                 RETURNING {LIVE_CONTROLS}"
                ),
                &[
                    id.into(),
                    (bytes.min(crate::api::MAX_SAFE_INTEGER) as f64).into(),
                    (rate as f64).into(),
                    (now as f64).into(),
                    attempt.into(),
                ],
            )?
            .all()
            .await?;
        Ok(result
            .results::<LiveControlsRow>()?
            .pop()
            .map(|row| row.observed(now)))
    }

    pub async fn archive_password(&self, env: &Env, id: &str) -> Result<Option<String>> {
        #[derive(Deserialize)]
        struct Password {
            sealed_password: Option<String>,
        }
        let row: Option<Password> = self
            .sql(
                "SELECT sealed_password FROM jobs WHERE id = ?",
                &[id.into()],
            )?
            .first(None)
            .await?;
        row.and_then(|row| row.sealed_password)
            .map(|value| {
                String::from_utf8(crate::config::unseal(env, &value, id.as_bytes())?)
                    .map_err(|_| crate::error("invalid stored archive password"))
            })
            .transpose()
    }

    pub async fn dashboard(
        &self,
        queue_list: D1PreparedStatement,
        queue_filters: &JobFilters,
        history: [D1PreparedStatement; 2],
    ) -> Result<Dashboard> {
        #[derive(Deserialize)]
        struct Totals {
            #[serde(flatten)]
            stats: QueueStats,
            queue_total: u64,
            recent_completed: u64,
        }
        let [history_list, history_count] = history;
        let control = self.prepare(QUEUE_CONTROLS);
        let totals = self.bind_queue_stats(
            &format!(
                "SELECT {QUEUE_STATS},
                    count(*) FILTER (WHERE ?1 IS NULL OR ({FILTER_JOBS})) AS queue_total,
                    (SELECT count(*) FROM jobs WHERE state = 'completed' AND hidden = 0
                        AND finished >= unixepoch() - 86400) AS recent_completed
                 FROM jobs WHERE finished IS NULL AND hidden = 0"
            ),
            queue_filters,
            None,
        )?;
        let results = self
            .0
            .batch(vec![
                control,
                queue_list,
                history_list,
                history_count,
                totals,
            ])
            .await?;
        let missing = || crate::error("missing dashboard result");
        let [control, queue_list, history_list, history_count, totals] =
            <[worker::D1Result; 5]>::try_from(results).map_err(|_| missing())?;
        let control = control
            .results::<QueueControls>()?
            .pop()
            .ok_or_else(missing)?;
        let totals = totals.results::<Totals>()?.pop().ok_or_else(missing)?;
        Ok(Dashboard {
            sealed: control.sealed,
            paused: control.paused == Some(1),
            pause_until: control.pause_until,
            dispatch_tag: control.dispatch_tag,
            speed_limit: control.speed_limit,
            queue: queue_list.results()?,
            queue_total: totals.queue_total,
            history: history_list.results()?,
            history_total: history_count
                .results::<JobCount>()?
                .pop()
                .ok_or_else(missing)?
                .total,
            stats: totals.stats,
            recent_completed: totals.recent_completed,
        })
    }

    pub async fn selection(
        &self,
        history: bool,
        filters: &JobFilters,
        limit: u32,
    ) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Selected {
            id: String,
        }
        let membership = if history {
            "finished IS NOT NULL AND state IN ('completed', 'failed')"
        } else {
            "finished IS NULL"
        };
        let rows: Vec<Selected> = self.sql(
            &format!("SELECT id FROM jobs WHERE {membership} AND hidden = 0 AND {FILTER_JOBS} LIMIT ?2"),
            &[serde_json::to_string(filters)?.into(), limit.into()],
        )?.all().await?.results()?;
        Ok(rows.into_iter().map(|row| row.id).collect())
    }

    pub async fn purge(&self, history: bool, filters: &JobFilters) -> Result<()> {
        let (membership, update) = if history {
            (
                "finished IS NOT NULL AND state IN ('completed', 'failed')",
                "hidden = 1, history_pinned = 0, cleanup = max(cleanup, failed_output)",
            )
        } else {
            ("finished IS NULL", CANCEL_QUEUE)
        };
        self.sql(
            &format!(
                "UPDATE jobs SET {update} WHERE {membership} AND hidden = 0 AND {FILTER_JOBS}"
            ),
            &[serde_json::to_string(filters)?.into()],
        )?
        .run()
        .await?;
        Ok(())
    }

    pub async fn delete_history(
        &self,
        filters: &JobFilters,
        files: bool,
    ) -> Result<HistoryDeletion> {
        #[derive(Deserialize)]
        struct Selection {
            count: u32,
            unsupported: u8,
        }
        #[derive(Deserialize)]
        struct Removed {
            id: String,
        }
        let selected = format!(
            "WITH selected AS MATERIALIZED (
               SELECT id, output IS NOT NULL AS has_output,
                   (?2 AND output IS NOT NULL AND publication_destination IS NULL) AS unsupported
               FROM jobs WHERE finished IS NOT NULL AND running = 0 AND history_removed = 0
               AND state IN ('completed', 'failed') AND hidden = json_extract(?1, '$.archive')
               AND {FILTER_JOBS} LIMIT 2001
             ), selection AS (
               SELECT count(*) AS count, coalesce(max(unsupported), 0) AS unsupported FROM selected
             )"
        );
        let allowed = "(SELECT count <= 2000 AND unsupported = 0 FROM selection)";
        let args = &[
            serde_json::to_string(filters)?.into(),
            u8::from(files).into(),
        ];
        let summary = self.sql(&format!("{selected} SELECT * FROM selection"), args)?;
        let discard = self.sql(
            &format!(
                "{selected} DELETE FROM completed_objects
             WHERE job_id IN (SELECT id FROM selected WHERE NOT (?2 AND has_output) AND {allowed})"
            ),
            args,
        )?;
        // A write that an older version began before the job was done can be recorded after it.
        let late = self.sql(
            &format!(
                "{selected} INSERT OR IGNORE INTO completed_objects (job_id, object_key)
             SELECT job_id, object_key FROM final_objects
             WHERE job_id IN (SELECT id FROM selected WHERE ?2 AND has_output AND {allowed})"
            ),
            args,
        )?;
        // Once completed job tombstones are handed off to completed_objects (or discarded when
        // keeping files), drop obsolete journal rows unless failed-output or upload cleanup needs them.
        let retire_final = self.sql(
            &format!(
                "{selected} DELETE FROM final_objects
             WHERE job_id IN (SELECT id FROM selected WHERE {allowed})
             AND NOT EXISTS (
                 SELECT 1 FROM jobs WHERE jobs.id = final_objects.job_id AND state = 'failed'
             )
             AND NOT EXISTS (
                 SELECT 1 FROM final_uploads
                 WHERE final_uploads.job_id = final_objects.job_id
                   AND final_uploads.object_key = final_objects.object_key
             )"
            ),
            args,
        )?;
        let update = self.sql(&format!(
            "{selected} UPDATE jobs SET hidden = 1, history_removed = 1, history_pinned = 0,
               grab_payload = NULL, cleanup = max(cleanup, state = 'failed'),
               remove_output_after = CASE WHEN ?2 AND output IS NOT NULL THEN unixepoch() END,
               publication_destination = CASE WHEN ?2 AND output IS NOT NULL THEN publication_destination END
             WHERE id IN (SELECT id FROM selected WHERE {allowed})
             RETURNING id"
        ), args)?;
        let batch = self
            .0
            .batch(vec![summary, discard, late, retire_final, update]);
        let results = crate::meter::route_io(crate::meter::Binding::D1, batch).await?;
        let missing = || crate::error("missing history deletion result");
        let [summary, _, _, _, update] =
            <[worker::D1Result; 5]>::try_from(results).map_err(|_| missing())?;
        let summary = summary.results::<Selection>()?.pop().ok_or_else(missing)?;
        if summary.count > 2000 {
            return Ok(HistoryDeletion::TooMany);
        }
        if summary.unsupported != 0 {
            return Ok(HistoryDeletion::UnknownDestination);
        }
        Ok(HistoryDeletion::Removed(
            update
                .results::<Removed>()?
                .into_iter()
                .map(|job| job.id)
                .collect(),
        ))
    }

    pub async fn cancel_queue(&self, ids: Option<&[String]>) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        struct Cancelled {
            id: String,
        }
        let rows: Vec<Cancelled> = self
            .sql(
                &format!(
                    "UPDATE jobs SET {CANCEL_QUEUE} WHERE finished IS NULL AND hidden = 0
                AND (?1 IS NULL OR id IN (SELECT value FROM json_each(?1))) RETURNING id"
                ),
                &[ids
                    .map(serde_json::to_string)
                    .transpose()?
                    .map_or(JsValue::NULL, Into::into)],
            )?
            .all()
            .await?
            .results()?;
        Ok(rows.into_iter().map(|row| row.id).collect())
    }

    pub async fn retain_history(&self, limit: u32) -> Result<()> {
        self.sql(
            "UPDATE jobs SET hidden = 1, cleanup = max(cleanup, failed_output) WHERE id IN (
                SELECT id FROM jobs WHERE finished IS NOT NULL AND hidden = 0
                   AND history_pinned = 0 AND state IN ('completed', 'failed')
                ORDER BY finished DESC, sequence DESC LIMIT -1 OFFSET ?
             )",
            &[limit.into()],
        )?
        .run()
        .await?;
        Ok(())
    }

    pub async fn sort_queue(&self, sort: QueueSort, descending: bool) -> Result<()> {
        let order = sort.order(descending);
        self.prepare(format!(
            "WITH ranked AS MATERIALIZED (
            SELECT id, row_number() OVER (PARTITION BY priority ORDER BY {order}) AS position
            FROM jobs WHERE hidden = 0 AND finished IS NULL AND running = 0
        ) UPDATE jobs SET queue_position = ranked.position FROM ranked WHERE jobs.id = ranked.id"
        ))
        .run()
        .await?;
        Ok(())
    }

    pub async fn queue_position(&self, id: &str) -> Result<Option<u32>> {
        self.sql(
            &format!(
                "SELECT position FROM (
                SELECT id, row_number() OVER (ORDER BY running DESC, {QUEUE_ORDER}) - 1 AS position
                FROM jobs WHERE hidden = 0 AND finished IS NULL
            ) WHERE id = ?"
            ),
            &[id.into()],
        )?
        .first(Some("position"))
        .await
    }

    pub async fn move_job(&self, id: &str, target: &str, position: Option<u32>) -> Result<bool> {
        let result = self.sql(
            &format!("WITH ranked AS MATERIALIZED (
                SELECT id, priority, state, running, row_number() OVER (
                    ORDER BY running DESC, {QUEUE_ORDER}
                ) - 1 AS position FROM jobs WHERE hidden = 0 AND finished IS NULL
             ), origin AS (SELECT position FROM ranked WHERE id = ?1 AND running = 0 AND state IN ('queued', 'paused')),
             target AS (SELECT position, priority FROM ranked WHERE (id = ?2 OR ?3 IS NOT NULL)
                        AND running = 0 AND state IN ('queued', 'paused') ORDER BY abs(position - ?3), position LIMIT 1),
             route AS MATERIALIZED (SELECT origin.position AS source, target.position AS destination,
                                     target.priority FROM origin CROSS JOIN target),
             moved AS (SELECT ranked.id, CASE
                  WHEN ranked.id = ?1 THEN route.destination
                  WHEN route.source < route.destination AND ranked.position BETWEEN route.source AND route.destination THEN ranked.position - 1
                  WHEN route.source > route.destination AND ranked.position BETWEEN route.destination AND route.source THEN ranked.position + 1
                  ELSE ranked.position END AS position, route.priority
                FROM ranked CROSS JOIN route WHERE ranked.running = 0 AND ranked.state IN ('queued', 'paused'))
             UPDATE jobs SET queue_position = moved.position,
                  priority = CASE WHEN jobs.id = ?1 THEN moved.priority ELSE jobs.priority END,
                  state = CASE WHEN jobs.id <> ?1 THEN jobs.state
                      WHEN jobs.phase IN ('Waiting for archive password', 'Waiting for extension policy', 'Possible media duplicate') THEN jobs.state
                      WHEN moved.priority = -2 THEN 'paused'
                      WHEN jobs.priority = -2 AND jobs.state = 'paused' THEN 'queued'
                      ELSE jobs.state END
             FROM moved WHERE jobs.id = moved.id
                AND (jobs.id = ?1 OR jobs.queue_position IS NOT moved.position)"),
            &[id.into(), target.into(), position.map_or(JsValue::NULL, Into::into)],
        )?.run().await?;
        Ok(result.meta()?.and_then(|meta| meta.changes).unwrap_or(0) > 0)
    }
}

pub struct Journal<'a> {
    pub db: &'a Db,
    pub job_id: &'a str,
}

impl Journal<'_> {
    pub async fn track_objects(&self, keys: &[String]) -> nzb_storage::Result<()> {
        let keys = serde_json::to_string(keys).map_err(|err| journal_error(err.into()))?;
        self.db
            .sql(
                "INSERT INTO staging_uploads (job_id, object_key, upload_id)
                 SELECT ?1, value, NULL FROM json_each(?2) WHERE true
                 ON CONFLICT(job_id, object_key) DO UPDATE SET upload_id = excluded.upload_id",
                &[self.job_id.into(), keys.into()],
            )
            .map_err(journal_error)?
            .run()
            .await
            .map_err(journal_error)?;
        Ok(())
    }
}

fn journal_error(_: worker::Error) -> StorageError {
    StorageError::Backend {
        operation: "access staging journal",
        message: "D1 journal unavailable".into(),
    }
}

#[derive(Deserialize)]
pub struct Upload {
    pub object_key: String,
    pub upload_id: Option<String>,
}

impl Journal<'_> {
    pub async fn stage(&self, key: &str) -> nzb_storage::Result<Option<String>> {
        #[derive(Deserialize)]
        struct Live {
            upload_id: String,
        }
        let args = [self.job_id.into(), key.into()];
        let track = self
            .db
            .sql(
                "INSERT INTO staging_uploads VALUES (?, ?, NULL) ON CONFLICT(job_id, object_key) DO NOTHING",
                &args,
            )
            .map_err(journal_error)?;
        let read = self
            .db
            .sql(
                "SELECT upload_id FROM staging_uploads WHERE job_id = ? AND object_key = ? AND upload_id IS NOT NULL",
                &args,
            )
            .map_err(journal_error)?;
        let results = self
            .db
            .0
            .batch(vec![track, read])
            .await
            .map_err(journal_error)?;
        let [_, live] = <[_; 2]>::try_from(results)
            .map_err(|_| journal_error(crate::error("missing staging journal result")))?;
        Ok(live
            .results::<Live>()
            .map_err(journal_error)?
            .pop()
            .map(|row| row.upload_id))
    }
}

impl CleanupJournal for Journal<'_> {
    async fn pending(&self, prefix: &str) -> nzb_storage::Result<BTreeMap<String, Option<String>>> {
        let mut end = prefix.to_owned();
        end.push(char::MAX);
        let mut cursor = prefix.to_owned();
        let mut pending = BTreeMap::new();
        loop {
            let rows: Vec<Upload> = self
                .db
                .sql(
                    "SELECT object_key, upload_id FROM staging_uploads
                 WHERE job_id = ? AND object_key > ? AND object_key < ?
                 ORDER BY object_key LIMIT 100",
                    &[
                        self.job_id.into(),
                        cursor.as_str().into(),
                        end.as_str().into(),
                    ],
                )
                .map_err(journal_error)?
                .all()
                .await
                .map_err(journal_error)?
                .results()
                .map_err(journal_error)?;
            let count = rows.len();
            for row in rows {
                cursor.clone_from(&row.object_key);
                pending.insert(row.object_key, row.upload_id);
            }
            if count < 100 {
                return Ok(pending);
            }
        }
    }

    async fn track(&self, key: &str, upload: Option<&str>) -> nzb_storage::Result<()> {
        self.db.sql(
            "INSERT INTO staging_uploads VALUES (?, ?, ?) ON CONFLICT(job_id, object_key) DO UPDATE SET upload_id = excluded.upload_id",
            &[self.job_id.into(), key.into(), upload.map_or(JsValue::NULL, JsValue::from)],
        ).map_err(journal_error)?.run().await.map_err(journal_error)?;
        Ok(())
    }

    async fn records(
        &self,
        keys: &[String],
    ) -> nzb_storage::Result<BTreeMap<String, Option<String>>> {
        let mut records = BTreeMap::new();
        // D1 binds at most 100 parameters per statement.
        for batch in keys.chunks(99) {
            let mut args = vec![JsValue::from(self.job_id)];
            args.extend(batch.iter().map(|key| JsValue::from(key.as_str())));
            let marks = vec!["?"; batch.len()].join(", ");
            let rows: Vec<Upload> = self
                .db
                .sql(
                    &format!(
                        "SELECT object_key, upload_id FROM staging_uploads
                         WHERE job_id = ? AND object_key IN ({marks})"
                    ),
                    &args,
                )
                .map_err(journal_error)?
                .all()
                .await
                .map_err(journal_error)?
                .results()
                .map_err(journal_error)?;
            records.extend(rows.into_iter().map(|row| (row.object_key, row.upload_id)));
        }
        Ok(records)
    }

    async fn forget(&self, key: &str) -> nzb_storage::Result<()> {
        self.db
            .sql(
                "DELETE FROM staging_uploads WHERE job_id = ? AND object_key = ?",
                &[self.job_id.into(), key.into()],
            )
            .map_err(journal_error)?
            .run()
            .await
            .map_err(journal_error)?;
        Ok(())
    }
}

const FOLDER_CLOSED: &str = "the job no longer publishes to this folder";

pub struct FinalJournal<'a> {
    pub db: &'a Db,
    pub job: &'a Job,
}

impl PublicationJournal for FinalJournal<'_> {
    async fn reserve(&self, key: &str) -> nzb_storage::Result<Option<String>> {
        #[derive(Deserialize)]
        struct Previous {
            upload_id: Option<String>,
        }
        // No row means that the job has left the folder or that its run is over. The files have moved
        // on by then, so nothing would find one that is added now.
        let previous: Option<Previous> = self
            .db
            .sql(
                "INSERT INTO folder_objects (job_id, object_key)
                 SELECT id, ?2 FROM jobs
                 WHERE id = ?1 AND folder_number = ?3 AND running = 1 AND cleanup = 0
                 ON CONFLICT (job_id, object_key) DO UPDATE SET upload_id = upload_id
                 RETURNING upload_id",
                &[
                    self.job.id.as_str().into(),
                    key.into(),
                    self.job.folder_number.into(),
                ],
            )
            .map_err(journal_error)?
            .first(None)
            .await
            .map_err(journal_error)?;
        previous
            .map(|row| row.upload_id)
            .ok_or_else(|| journal_error(crate::error(FOLDER_CLOSED)))
    }

    async fn record_upload(&self, key: &str, upload_id: &str) -> nzb_storage::Result<()> {
        let recorded = self
            .db
            .set_upload(&self.job.id, key, Some(upload_id))
            .await
            .map_err(journal_error)?;
        if recorded {
            Ok(())
        } else {
            Err(journal_error(crate::error(FOLDER_CLOSED)))
        }
    }
}

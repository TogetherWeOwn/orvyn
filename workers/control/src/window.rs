use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io,
    sync::LazyLock,
    time::Duration,
};

#[cfg(feature = "archive-worker")]
use futures_util::lock::Mutex;
use futures_util::{stream, StreamExt, TryStreamExt};
use js_sys::{Function, Promise, Reflect, Uint8Array};
use nzb_core::observability;
#[cfg(feature = "archive-worker")]
use nzb_core::observability::Observation;
use nzb_unpack::WindowPool;
use nzb_window::{FRAGMENT_BYTES, MAX_FRAGMENTS, MAX_WINDOW_BYTES, PAGE_BYTES};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;
use worker::{
    ByteStream, Env, Method, ObjectNamespace, Request, RequestInit, Response, Result, State, Stub,
};

use crate::{bounded, error};

const PAGES_PER_SHARD: usize = 32;
const LEGACY_CHUNK_BYTES: usize = PAGE_BYTES / 2;
const WIDE_CHUNK_BYTES: usize = 64 * 1024;
// One SQLite row per history fragment, so a cold fragment read loads only its
// own blob. Older writers left 64 KiB and 1 MiB rows, which reads still accept.
const SQL_CHUNK_BYTES: usize = FRAGMENT_BYTES;
const ROWS_PER_STATEMENT: usize = 64;
const MAX_WRITE_PAGES: usize = 2;
const LOCAL_FRAGMENT_BATCH: usize = 512 * 1024 / FRAGMENT_BYTES;
const WINDOW_PAGES: usize = MAX_WINDOW_BYTES / PAGE_BYTES;
const SHARDS: usize = WINDOW_PAGES / PAGES_PER_SHARD;
const FRAGMENTS_PER_PAGE: usize = PAGE_BYTES / FRAGMENT_BYTES;
const FRAGMENTS_PER_SHARD: usize = PAGES_PER_SHARD * PAGE_BYTES / FRAGMENT_BYTES;
const LIFETIME: Duration = Duration::from_secs(3 * 60 * 60);
const CHECKPOINT_LIFETIME: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const CHECKPOINT_HEADER: &str = "x-dictionary-checkpoint";
const PACKED_CHECKPOINT_VERSION: u8 = 1;
const WIDE_CHECKPOINT_VERSION: u8 = 2;
const COLUMN_CHECKPOINT_VERSION: u8 = 3;
const CHECKPOINT_COLUMN_BYTES: usize = 8 * 1024;
const CREATE_PAGES: &str = "CREATE TABLE IF NOT EXISTS pages (
    page INTEGER, chunk INTEGER, data BLOB NOT NULL,
    PRIMARY KEY (page, chunk)
) WITHOUT ROWID";
// Encode the slot, page and fragment in SQLite's rowid so a write updates
// just one row without maintaining a separate composite index.
const CREATE_CHECKPOINT_FRAGMENTS: &str = "CREATE TABLE IF NOT EXISTS checkpoint_fragments (
    address INTEGER PRIMARY KEY,
    data BLOB NOT NULL
)";
const READ_PAGE: &str = "SELECT data FROM pages WHERE page = ? ORDER BY chunk";
static READ_CHECKPOINT_PAGE: LazyLock<String> =
    LazyLock::new(|| read_checkpoint_page("checkpoint_fragments", FRAGMENTS_PER_PAGE));
static PACKED_CHECKPOINT: LazyLock<CheckpointQueries> =
    LazyLock::new(|| CheckpointQueries::new("checkpoint_chunks", 16 * 1024));
// Store 16 history fragments per row while preserving fragment-sized reads
// across the Wasm boundary. Keep the 16 KiB table for in-flight checkpoints.
static WIDE_CHECKPOINT: LazyLock<CheckpointQueries> =
    LazyLock::new(|| CheckpointQueries::new("checkpoint_blocks", WIDE_CHUNK_BYTES));
static COLUMN_CHECKPOINT: LazyLock<CheckpointQueries> = LazyLock::new(CheckpointQueries::columns);

struct CheckpointQueries {
    create: String,
    read_page: String,
    read_fragments: String,
    write_page: String,
}

impl CheckpointQueries {
    fn new(table: &str, chunk_bytes: usize) -> Self {
        let chunks_per_page = PAGE_BYTES / chunk_bytes;
        let fragments_per_chunk = chunk_bytes / FRAGMENT_BYTES;
        Self {
            create: format!(
                "CREATE TABLE IF NOT EXISTS {table} (address INTEGER PRIMARY KEY, data BLOB NOT NULL)"
            ),
            read_page: read_checkpoint_page(table, chunks_per_page),
            read_fragments: local_fragment_query(
                &format!(
                    "{table} AS pages ON pages.address = requested.value / {fragments_per_chunk}"
                ),
                &format!(
                    "substr(pages.data,
                            requested.value % {fragments_per_chunk} * {FRAGMENT_BYTES} + 1,
                            {FRAGMENT_BYTES})"
                ),
                chunk_bytes,
            ),
            write_page: local_write_query(
                &format!("{table} (address, data)"),
                &format!("?1 * {chunks_per_page} + n"),
                chunk_bytes,
            ),
        }
    }

    fn columns() -> Self {
        // Keep 64 KiB writes while SQLite loads only the 8 KiB column
        // containing each history fragment.
        let table = "checkpoint_columns";
        let columns_per_row = WIDE_CHUNK_BYTES / CHECKPOINT_COLUMN_BYTES;
        let fragments_per_column = CHECKPOINT_COLUMN_BYTES / FRAGMENT_BYTES;
        let fragments_per_row = WIDE_CHUNK_BYTES / FRAGMENT_BYTES;
        let rows_per_page = PAGE_BYTES / WIDE_CHUNK_BYTES;
        let columns: Vec<_> = (0..columns_per_row).map(|i| format!("f{i}")).collect();
        let definitions = columns
            .iter()
            .map(|name| format!("{name} BLOB NOT NULL"))
            .collect::<Vec<_>>()
            .join(", ");
        let select = columns
            .iter()
            .enumerate()
            .map(|(i, name)| format!("WHEN {i} THEN pages.{name}"))
            .collect::<Vec<_>>()
            .join(" ");
        let row_data = format!("CAST({} AS BLOB)", columns.join(" || "));
        let read_page = checkpoint_page_query(table, &row_data, rows_per_page);
        let read_fragments = format!(
            "SELECT CAST(group_concat(substr(
                CASE requested.value / {fragments_per_column} % {columns_per_row} {select} END,
                requested.value % {fragments_per_column} * {FRAGMENT_BYTES} + 1,
                {FRAGMENT_BYTES}), '' ORDER BY CAST(requested.key AS INTEGER)) AS BLOB)
             FROM json_each(?1) AS requested
             JOIN {table} AS pages ON pages.address = requested.value / {fragments_per_row}"
        );
        let half = LEGACY_CHUNK_BYTES / WIDE_CHUNK_BYTES;
        let write_columns = (0..columns_per_row)
            .map(|column| {
                let offset = column * CHECKPOINT_COLUMN_BYTES + 1;
                format!(
                    "substr(CASE WHEN n < {half} THEN ?2 ELSE ?3 END,
                    (n % {half}) * {WIDE_CHUNK_BYTES} + {offset}, {CHECKPOINT_COLUMN_BYTES})"
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let column_list = columns.join(", ");
        Self {
            create: format!(
                "CREATE TABLE IF NOT EXISTS {table} (address INTEGER PRIMARY KEY, {definitions})"
            ),
            read_page,
            read_fragments,
            write_page: format!(
                "WITH RECURSIVE chunks(n) AS (
                    SELECT 0 UNION ALL SELECT n + 1 FROM chunks WHERE n + 1 < {rows_per_page}
                 )
                 INSERT OR REPLACE INTO {table} (address, {column_list})
                 SELECT ?1 * {rows_per_page} + n, {write_columns} FROM chunks"
            ),
        }
    }
}

fn read_checkpoint_page(table: &str, chunks_per_page: usize) -> String {
    checkpoint_page_query(table, "data", chunks_per_page)
}

fn checkpoint_page_query(table: &str, data: &str, chunks_per_page: usize) -> String {
    format!(
        "SELECT {data} FROM {table}
         WHERE address >= ?1 * {chunks_per_page}
           AND address < (?1 + 1) * {chunks_per_page}
         ORDER BY address"
    )
}
static LOCAL_FRAGMENT_QUERY: LazyLock<String> = LazyLock::new(|| {
    local_fragment_query(
        &format!(
            "pages ON pages.page = requested.value / {FRAGMENTS_PER_PAGE}
                   AND pages.chunk = requested.value % {FRAGMENTS_PER_PAGE}"
        ),
        "pages.data",
        FRAGMENT_BYTES,
    )
});
static READ_CHECKPOINT_FRAGMENTS: LazyLock<String> = LazyLock::new(|| {
    local_fragment_query(
        "checkpoint_fragments AS pages ON pages.address = requested.value",
        "pages.data",
        FRAGMENT_BYTES,
    )
});

fn local_fragment_query(join: &str, fragment: &str, chunk_bytes: usize) -> String {
    // Keep the requested order and cross the Wasm boundary once per batch.
    format!(
        "SELECT CAST(group_concat({fragment}, '' ORDER BY CAST(requested.key AS INTEGER)) AS BLOB)
         FROM json_each(?1) AS requested
         JOIN {join}
         WHERE length(pages.data) = {chunk_bytes}"
    )
}

static LOCAL_WRITE_PAGE: LazyLock<String> =
    LazyLock::new(|| local_write_query("pages (page, chunk, data)", "?1, n", FRAGMENT_BYTES));
static WRITE_CHECKPOINT_PAGE: LazyLock<String> = LazyLock::new(|| {
    local_write_query(
        "checkpoint_fragments (address, data)",
        &format!("?1 * {FRAGMENTS_PER_PAGE} + n"),
        FRAGMENT_BYTES,
    )
});

fn local_write_query(target: &str, key: &str, chunk_bytes: usize) -> String {
    // Split each pair of 1 MiB bindings in SQLite instead of crossing the
    // Wasm boundary once per row.
    format!(
        "WITH RECURSIVE chunks(n) AS (
             SELECT 0 UNION ALL SELECT n + 1 FROM chunks WHERE n + 1 < {chunks_per_page}
         )
         INSERT OR REPLACE INTO {target}
         SELECT {key}, substr(
             CASE WHEN n < {half} THEN ?2 ELSE ?3 END,
             (n % {half}) * {chunk_bytes} + 1, {chunk_bytes}
         )
         FROM chunks",
        chunks_per_page = PAGE_BYTES / chunk_bytes,
        half = LEGACY_CHUNK_BYTES / chunk_bytes,
    )
}
static FRAGMENT_QUERY: LazyLock<String> = LazyLock::new(|| {
    let rows = [SQL_CHUNK_BYTES, WIDE_CHUNK_BYTES, LEGACY_CHUNK_BYTES].map(|bytes| {
        format!(
            "requested.value % {FRAGMENTS_PER_PAGE} / {}",
            bytes / FRAGMENT_BYTES
        )
    });
    let [row, wide, legacy] = &rows;
    format!(
        "SELECT CASE WHEN length(pages.data) = {FRAGMENT_BYTES} THEN pages.data
                     ELSE substr(pages.data, requested.value % (length(pages.data) / {FRAGMENT_BYTES}) * {FRAGMENT_BYTES} + 1, {FRAGMENT_BYTES}) END
         FROM json_each(?1) AS requested
         JOIN pages ON pages.page = requested.value / {FRAGMENTS_PER_PAGE}
                   AND pages.chunk IN ({row}, {wide}, {legacy})
                   AND ((length(pages.data) = {SQL_CHUNK_BYTES} AND pages.chunk = {row})
                     OR (length(pages.data) = {WIDE_CHUNK_BYTES} AND pages.chunk = {wide})
                     OR (length(pages.data) = {LEGACY_CHUNK_BYTES} AND pages.chunk = {legacy}))
         ORDER BY CAST(requested.key AS INTEGER)"
    )
});
// Each statement binds the page and ROWS_PER_STATEMENT rows starting at `?2`.
static WRITE_ROWS: LazyLock<Vec<String>> = LazyLock::new(|| {
    (0..PAGE_BYTES / SQL_CHUNK_BYTES)
        .step_by(ROWS_PER_STATEMENT)
        .map(|first| {
            let values = (0..ROWS_PER_STATEMENT)
                .map(|index| format!("(?1, {}, ?{})", first + index, index + 2))
                .collect::<Vec<_>>()
                .join(", ");
            format!("INSERT INTO pages VALUES {values}")
        })
        .collect()
});

/// Each object retains the last page batch in RAM. Its private SQLite spill
/// survives idle eviction, which can occur while later volumes download.
#[cfg(feature = "archive-worker")]
#[worker::durable_object]
pub struct DictionaryShard {
    state: State,
    hot: RefCell<Vec<HotPage>>,
    env: Env,
    continuation: Mutex<()>,
}

/// A page held in RAM. The pages of one PUT share its request body.
#[cfg(feature = "archive-worker")]
struct HotPage {
    index: usize,
    body: std::rc::Rc<Vec<u8>>,
    start: usize,
}

#[cfg(feature = "archive-worker")]
impl HotPage {
    fn bytes(&self) -> &[u8] {
        &self.body[self.start..self.start + PAGE_BYTES]
    }
}

#[cfg(feature = "archive-worker")]
impl worker::DurableObject for DictionaryShard {
    fn new(state: State, env: Env) -> Self {
        Self {
            state,
            hot: RefCell::new(Vec::new()),
            env,
            continuation: Mutex::new(()),
        }
    }

    async fn fetch(&self, mut request: Request) -> Result<Response> {
        let path = request.path();
        let route = match path.as_str() {
            "/extract-slice" => "/extract-slice",
            "/extract-cleanup" => "/extract-cleanup",
            "/window" => "/window",
            "/fragments" => "/fragments",
            path if path.starts_with("/pages/") => "/pages/:id",
            path if path.starts_with("/chunked-pages/") => "/chunked-pages/:id",
            _ => "unknown",
        };
        let extract = matches!(route, "/extract-slice" | "/extract-cleanup");
        let component = if extract {
            "rar5_extractor"
        } else {
            "dictionary_shard"
        };
        let context = Observation::request(component, route, &request, true);
        observability::http(context, async {
            if extract && request.method() == Method::Post {
                let _guard = self.continuation.lock().await;
                let body = bounded(request.stream()?, 1024).await?;
                return crate::pipeline::extract_rar5_slice(
                    &self.env,
                    &self.state,
                    &body,
                    route == "/extract-cleanup",
                )
                .await;
            }
            self.serve(&mut request).await
        })
        .await
    }

    async fn alarm(&self) -> Result<Response> {
        let context = Observation::background("dictionary_shard", "expire dictionary");
        observability::background(context, async {
            let _guard = self.continuation.lock().await;
            self.hot.take();
            self.state.storage().delete_all().await?;
            Response::empty()
        })
        .await
    }
}

#[cfg(feature = "archive-worker")]
impl DictionaryShard {
    async fn serve(&self, request: &mut Request) -> Result<Response> {
        let storage = self.state.storage();
        if request.path() == "/window" && request.method() == Method::Delete {
            self.hot.take();
            storage.delete_all().await?;
            storage.delete_alarm().await?;
            return Response::empty();
        }
        if request.path() == "/fragments" && request.method() == Method::Post {
            let body = bounded(request.stream()?, 16 * 1024).await?;
            let fragments: Vec<usize> =
                serde_json::from_slice(&body).map_err(|_| error("invalid dictionary fragments"))?;
            if fragments.is_empty()
                || fragments.len() > MAX_FRAGMENTS
                || fragments.iter().any(|&index| index >= FRAGMENTS_PER_SHARD)
            {
                return Response::error("Invalid dictionary fragments", 400);
            }
            return self.fragments(&fragments);
        }
        let path = request.path();
        // The pool chooses one write format for its fresh, per-attempt shards.
        // Existing callers still write and read the original layout.
        let chunked = path.starts_with("/chunked-pages/");
        let Some(pages) = path
            .strip_prefix(if chunked {
                "/chunked-pages/"
            } else {
                "/pages/"
            })
            .and_then(|pages| {
                pages
                    .split(',')
                    .take(MAX_WRITE_PAGES + 1)
                    .map(|page| {
                        page.parse::<usize>()
                            .ok()
                            .filter(|&page| page < PAGES_PER_SHARD)
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .filter(|pages| match pages.as_slice() {
                [_] => true,
                [first, second] => chunked && first != second && request.method() == Method::Put,
                _ => false,
            })
        else {
            return Response::error("Unknown dictionary page", 404);
        };
        let sql = storage.sql();
        match request.method() {
            Method::Get => {
                let page = pages[0];
                if let Some(hot) = self.hot.borrow().iter().find(|hot| hot.index == page) {
                    return Response::from_bytes(hot.bytes().to_vec());
                }
                let Some(bytes) = read_page(&sql, READ_PAGE, page)? else {
                    return Response::error("Dictionary page lost", 410);
                };
                self.remember(page, std::rc::Rc::new(bytes.clone()), 0);
                Response::from_bytes(bytes)
            }
            Method::Put => {
                let length = pages.len() * PAGE_BYTES;
                let bytes = whole_body(request.inner(), length).await?;
                if bytes.len() != length {
                    return Response::error("Invalid dictionary page length", 400);
                }
                if self.hot.borrow().is_empty() {
                    if storage.get_alarm().await?.is_none() {
                        let lifetime = if request.headers().has(CHECKPOINT_HEADER)? {
                            CHECKPOINT_LIFETIME
                        } else {
                            LIFETIME
                        };
                        storage.set_alarm(lifetime).await?;
                    }
                    sql.exec(CREATE_PAGES, None)?;
                }
                let bytes = std::rc::Rc::new(bytes);
                let written = bytes.clone();
                let replaced = pages.clone();
                // Replace each page's rows atomically, so a page never mixes
                // row sizes and a failed write keeps the previous version.
                transaction(&self.state, move || {
                    for (page, data) in replaced
                        .into_iter()
                        .zip(written.as_chunks::<PAGE_BYTES>().0)
                    {
                        write_page(&sql, page, data, chunked)?;
                    }
                    Ok(())
                })?;
                for (position, page) in pages.into_iter().enumerate() {
                    self.remember(page, bytes.clone(), position * PAGE_BYTES);
                }
                Response::empty()
            }
            _ => Response::error("Invalid dictionary page operation", 405),
        }
    }

    fn remember(&self, page: usize, body: std::rc::Rc<Vec<u8>>, start: usize) {
        let mut hot = self.hot.borrow_mut();
        if let Some(position) = hot.iter().position(|hot| hot.index == page) {
            hot.remove(position);
        } else if hot.len() == MAX_WRITE_PAGES {
            hot.remove(0);
        }
        hot.push(HotPage {
            index: page,
            body,
            start,
        });
    }

    fn fragments(&self, indices: &[usize]) -> Result<Response> {
        let mut bytes = vec![0; indices.len() * FRAGMENT_BYTES];
        let mut cold = Vec::new();
        let hot = self.hot.borrow();
        for (index, destination) in indices
            .iter()
            .copied()
            .zip(bytes.as_chunks_mut::<FRAGMENT_BYTES>().0)
        {
            let offset = index * FRAGMENT_BYTES;
            let page = offset / PAGE_BYTES;
            let within = offset % PAGE_BYTES;
            if let Some(hot) = hot.iter().find(|hot| hot.index == page) {
                destination.copy_from_slice(&hot.bytes()[within..within + FRAGMENT_BYTES]);
            } else {
                cold.push((index, destination));
            }
        }
        if !cold.is_empty() {
            // One SQLite query handles all cold fragments in request order.
            // Current writers store one row per fragment. Shards written by
            // older versions hold 64 KiB or 1 MiB rows.
            let requested: Vec<_> = cold.iter().map(|(index, _)| *index).collect();
            let storage = self.state.storage();
            let mut destinations = cold.into_iter().map(|(_, destination)| destination);
            if !read_fragments(&storage.sql(), &FRAGMENT_QUERY, &requested, |data| {
                destinations
                    .next()
                    .expect("one destination per fragment")
                    .copy_from_slice(&data);
            })? {
                return Response::error("Dictionary fragment lost", 410);
            }
        }
        Response::from_bytes(bytes)
    }
}

pub struct DictionaryPool {
    namespace: ObjectNamespace,
    attempt: String,
    direct: bool,
    live: RefCell<BTreeSet<(u32, usize)>>,
}

impl DictionaryPool {
    pub fn new(env: &Env, direct: bool) -> Result<Self> {
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|_| error("could not initialize dictionary pool"))?;
        let attempt = random.iter().map(|byte| format!("{byte:02x}")).collect();
        Self::named(env, attempt, direct)
    }

    fn named(env: &Env, attempt: String, direct: bool) -> Result<Self> {
        Ok(Self {
            namespace: env.durable_object("DICTIONARIES")?,
            attempt,
            direct,
            live: RefCell::new(BTreeSet::new()),
        })
    }

    fn stub(&self, window: u32, shard: usize) -> Result<Stub> {
        self.namespace
            .get_by_name(&format!("{}-{window}-{shard}", self.attempt))
    }

    fn write_headers(&self) -> Result<worker::Headers> {
        let headers = observability::headers()?;
        if self.attempt.starts_with("rar5-pages-") {
            headers.set(CHECKPOINT_HEADER, "1")?;
        }
        Ok(headers)
    }

    async fn request(
        &self,
        window: u32,
        page: usize,
        method: Method,
        body: Option<&[u8]>,
    ) -> Result<Response> {
        let shard = page / PAGES_PER_SHARD;
        if shard >= SHARDS {
            return Err(error("dictionary page exceeds the window limit"));
        }
        let mut init = RequestInit::new();
        init.with_method(method.clone())
            .with_headers(self.write_headers()?);
        let path = if let Some(body) = body {
            self.live.borrow_mut().insert((window, shard));
            init.with_body(Some(Uint8Array::from(body).into()));
            "chunked-pages"
        } else {
            "pages"
        };
        let url = format!(
            "https://dictionary.internal/{path}/{}",
            page % PAGES_PER_SHARD
        );
        self.stub(window, shard)?
            .fetch_with_request(Request::new_with_init(&url, &init)?)
            .await
    }

    async fn discard(&self, window: u32, shard: usize) -> Result<()> {
        let mut init = RequestInit::new();
        init.with_method(Method::Delete)
            .with_headers(observability::headers()?);
        let request = Request::new_with_init("https://dictionary.internal/window", &init)?;
        let response = self
            .stub(window, shard)?
            .fetch_with_request(request)
            .await?;
        if response.status_code() != 200 {
            return Err(error("dictionary shard cleanup failed"));
        }
        self.live.borrow_mut().remove(&(window, shard));
        Ok(())
    }

    async fn shard_fragments(
        &self,
        window: u32,
        shard: usize,
        indices: Vec<(usize, usize)>,
    ) -> Result<Vec<(usize, Vec<u8>)>> {
        let local: Vec<_> = indices.iter().map(|(_, index)| *index).collect();
        let body =
            serde_json::to_string(&local).map_err(|_| error("invalid dictionary fragments"))?;
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(observability::headers()?)
            .with_body(Some(body.into()));
        let request = Request::new_with_init("https://dictionary.internal/fragments", &init)?;
        let response = self
            .stub(window, shard)?
            .fetch_with_request(request)
            .await?;
        if response.status_code() != 200 {
            return Err(error("dictionary fragments unavailable"));
        }
        let length = indices.len() * FRAGMENT_BYTES;
        let bytes = whole_body(&web_sys::Response::from(response), length).await?;
        if bytes.len() != length {
            return Err(error("short dictionary fragment response"));
        }
        Ok(indices
            .into_iter()
            .zip(bytes.as_chunks::<FRAGMENT_BYTES>().0)
            .map(|((position, _), bytes)| (position, bytes.to_vec()))
            .collect())
    }

    async fn read_sharded_fragments(
        &self,
        indices: &[usize],
        window_for: impl Fn(usize) -> io::Result<u32>,
    ) -> io::Result<Vec<Vec<u8>>> {
        if indices.len() > MAX_FRAGMENTS
            || indices.iter().any(|&i| i >= SHARDS * FRAGMENTS_PER_SHARD)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "too many dictionary fragments",
            ));
        }
        let mut shards = BTreeMap::<_, Vec<_>>::new();
        for (position, &index) in indices.iter().enumerate() {
            let window = window_for(index)?;
            shards
                .entry((window, index / FRAGMENTS_PER_SHARD))
                .or_default()
                .push((position, index % FRAGMENTS_PER_SHARD));
        }
        // Checkpoint slots are separate windows, but share the same RPC budget.
        let mut requests = stream::iter(
            shards
                .into_iter()
                .map(|((window, shard), indices)| self.shard_fragments(window, shard, indices)),
        )
        .buffer_unordered(4);
        let mut fragments = vec![Vec::new(); indices.len()];
        while let Some(batch) = requests.try_next().await.map_err(pool_error)? {
            for (position, bytes) in batch {
                fragments[position] = bytes;
            }
        }
        Ok(fragments)
    }

    pub async fn close(&self) {
        let live: Vec<_> = self.live.borrow().iter().copied().collect();
        for (window, shard) in live {
            // The shard's alarm covers a lost request or interrupted extraction.
            let _ = self.discard(window, shard).await;
        }
    }
}

/// Each page has two durable slots. A slice writes the opposite of the
/// committed slot, so a failed callback can retry from the same checkpoint.
pub(crate) struct CheckpointPool {
    backing: CheckpointBacking,
    committed: Vec<u8>,
    slots: RefCell<Vec<u8>>,
}

enum CheckpointBacking {
    Sharded(DictionaryPool),
    Local {
        storage: worker::Storage,
        layout: CheckpointLayout,
    },
}

#[derive(Clone, Copy)]
enum CheckpointLayout {
    Legacy,
    Rowid,
    Packed,
    Wide,
    Columns,
}

impl CheckpointLayout {
    fn from_version(version: u8) -> Result<Self> {
        match version {
            PACKED_CHECKPOINT_VERSION => Ok(Self::Packed),
            WIDE_CHECKPOINT_VERSION => Ok(Self::Wide),
            COLUMN_CHECKPOINT_VERSION => Ok(Self::Columns),
            _ => Err(error("invalid dictionary checkpoint version")),
        }
    }

    fn version(self) -> Option<u8> {
        match self {
            Self::Legacy | Self::Rowid => None,
            Self::Packed => Some(PACKED_CHECKPOINT_VERSION),
            Self::Wide => Some(WIDE_CHECKPOINT_VERSION),
            Self::Columns => Some(COLUMN_CHECKPOINT_VERSION),
        }
    }

    fn open_legacy(sql: &worker::SqlStorage) -> Result<Self> {
        // Earlier Workers store the committed slots in pages. Keep using
        // that table for existing jobs.
        let tables = sql
            .exec(
                "SELECT name FROM sqlite_schema
                 WHERE type = 'table' AND name IN ('pages', 'checkpoint_fragments')
                 ORDER BY name DESC",
                None,
            )?
            .raw()
            .collect::<Result<Vec<_>>>()?;
        let first = tables.first().and_then(|row| row.first());
        if matches!(first, Some(worker::SqlStorageValue::String(name)) if name == "pages") {
            if tables.len() == 1 {
                return Ok(Self::Legacy);
            }
            // An older Worker can create an empty table before a failed
            // resume. If it wrote any pages, neither table alone can prove
            // that it holds every page named by the committed slots.
            if sql
                .exec("SELECT 1 FROM pages LIMIT 1", None)?
                .raw()
                .next()
                .transpose()?
                .is_some()
            {
                return Err(error("dictionary checkpoint was written in both layouts"));
            }
        }
        sql.exec(CREATE_CHECKPOINT_FRAGMENTS, None)?;
        Ok(Self::Rowid)
    }

    fn read_page(self) -> &'static str {
        match self {
            Self::Legacy => READ_PAGE,
            Self::Rowid => &READ_CHECKPOINT_PAGE,
            Self::Packed => &PACKED_CHECKPOINT.read_page,
            Self::Wide => &WIDE_CHECKPOINT.read_page,
            Self::Columns => &COLUMN_CHECKPOINT.read_page,
        }
    }

    fn read_fragments(self) -> &'static str {
        match self {
            Self::Legacy => &LOCAL_FRAGMENT_QUERY,
            Self::Rowid => &READ_CHECKPOINT_FRAGMENTS,
            Self::Packed => &PACKED_CHECKPOINT.read_fragments,
            Self::Wide => &WIDE_CHECKPOINT.read_fragments,
            Self::Columns => &COLUMN_CHECKPOINT.read_fragments,
        }
    }

    fn write_page(self) -> &'static str {
        match self {
            Self::Legacy => &LOCAL_WRITE_PAGE,
            Self::Rowid => &WRITE_CHECKPOINT_PAGE,
            Self::Packed => &PACKED_CHECKPOINT.write_page,
            Self::Wide => &WIDE_CHECKPOINT.write_page,
            Self::Columns => &COLUMN_CHECKPOINT.write_page,
        }
    }
}

impl CheckpointPool {
    pub(crate) async fn new(
        env: &Env,
        scope: &str,
        slots: Option<Vec<u8>>,
        local: Option<&State>,
    ) -> Result<Self> {
        let fresh = slots.is_none();
        let mut slots = slots.unwrap_or_else(|| vec![0; WINDOW_PAGES]);
        // Store the layout version with the committed slots. An older Worker
        // rejects this longer vector before it can write to a committed slot.
        let versioned = (slots.len() == WINDOW_PAGES + 1 && local.is_some())
            .then(|| CheckpointLayout::from_version(slots.pop().expect("layout byte")))
            .transpose()?;
        if slots.len() != WINDOW_PAGES || slots.iter().any(|&slot| slot > 1) {
            return Err(error("invalid dictionary checkpoint slots"));
        }
        let backing = if let Some(state) = local {
            let storage = state.storage();
            if storage.get_alarm().await?.is_none() {
                storage.set_alarm(CHECKPOINT_LIFETIME).await?;
            }
            let layout = if fresh {
                storage.sql().exec(&COLUMN_CHECKPOINT.create, None)?;
                CheckpointLayout::Columns
            } else if let Some(layout) = versioned {
                layout
            } else {
                CheckpointLayout::open_legacy(&storage.sql())?
            };
            CheckpointBacking::Local { storage, layout }
        } else {
            CheckpointBacking::Sharded(DictionaryPool::named(
                env,
                format!("rar5-pages-{scope}"),
                false,
            )?)
        };
        Ok(Self {
            backing,
            committed: slots.clone(),
            slots: RefCell::new(slots),
        })
    }

    pub(crate) async fn commit(self) -> Result<Vec<u8>> {
        let mut slots = self.slots.into_inner();
        if let CheckpointBacking::Local { storage, layout } = &self.backing {
            // The R2 checkpoint must never reference unconfirmed SQLite writes.
            storage.sync().await?;
            if let Some(version) = layout.version() {
                slots.push(version);
            }
        }
        Ok(slots)
    }

    pub(crate) async fn discard_all(env: &Env, scope: &str) -> Result<()> {
        let pool = DictionaryPool::named(env, format!("rar5-pages-{scope}"), false)?;
        // A slice can be interrupted before its slot changes are journaled.
        // Delete both slots for every shard in the job-owned namespace.
        stream::iter((0..=1).flat_map(|slot| (0..SHARDS).map(move |shard| (slot, shard))))
            .map(|(slot, shard)| pool.discard(slot, shard))
            .buffer_unordered(4)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }

    fn slot(&self, page: usize, write: bool) -> io::Result<u32> {
        let slot = if write {
            self.committed.get(page).map(|&slot| slot ^ 1)
        } else {
            self.slots.borrow().get(page).copied()
        };
        slot.map(u32::from)
            .ok_or_else(|| io::Error::other("dictionary page exceeds window"))
    }
}

impl WindowPool for CheckpointPool {
    fn batches_reads(&self) -> bool {
        true
    }

    async fn read(&self, _: u32, page: usize) -> io::Result<Vec<u8>> {
        let slot = self.slot(page, false)?;
        match &self.backing {
            CheckpointBacking::Sharded(pool) => pool.read(slot, page).await,
            CheckpointBacking::Local { storage, layout } => read_page(
                &storage.sql(),
                layout.read_page(),
                slot as usize * WINDOW_PAGES + page,
            )
            .map_err(pool_error)?
            .ok_or_else(|| io::Error::other("dictionary page lost")),
        }
    }

    async fn read_fragments(&self, _: u32, indices: &[usize]) -> io::Result<Vec<Vec<u8>>> {
        if let CheckpointBacking::Local { storage, layout } = &self.backing {
            if indices.len() > MAX_FRAGMENTS {
                return Err(io::Error::other("too many dictionary fragments"));
            }
            let addressed = indices
                .iter()
                .map(|&index| {
                    let slot = self.slot(index / FRAGMENTS_PER_PAGE, false)?;
                    Ok(slot as usize * WINDOW_PAGES * FRAGMENTS_PER_PAGE + index)
                })
                .collect::<io::Result<Vec<_>>>()?;
            let mut buffers = Vec::with_capacity(indices.len().div_ceil(LOCAL_FRAGMENT_BATCH));
            let sql = storage.sql();
            for batch in addressed.chunks(LOCAL_FRAGMENT_BATCH) {
                let requested = serde_json::to_string(batch).map_err(io::Error::other)?;
                let cursor = sql
                    .exec(layout.read_fragments(), vec![requested.into()])
                    .map_err(pool_error)?;
                let Some(worker::SqlStorageValue::Blob(bytes)) = cursor
                    .raw()
                    .next()
                    .transpose()
                    .map_err(pool_error)?
                    .and_then(|row| row.into_iter().next())
                else {
                    return Err(io::Error::other("invalid local dictionary fragments"));
                };
                if bytes.len() != batch.len() * FRAGMENT_BYTES {
                    return Err(io::Error::other("dictionary fragment lost"));
                }
                buffers.push(bytes);
            }
            return Ok(buffers);
        }
        let CheckpointBacking::Sharded(pool) = &self.backing else {
            unreachable!();
        };
        pool.read_sharded_fragments(indices, |index| {
            self.slot(index / FRAGMENTS_PER_PAGE, false)
        })
        .await
    }

    async fn write(&self, _: u32, page: usize, bytes: &[u8]) -> io::Result<()> {
        let slot = self.slot(page, true)?;
        match &self.backing {
            CheckpointBacking::Sharded(pool) => pool.write(slot, page, bytes).await?,
            CheckpointBacking::Local { storage, layout } => {
                if bytes.len() != PAGE_BYTES {
                    return Err(io::Error::other("invalid dictionary page length"));
                }
                // Only the alternate slot is touched. If any row write fails,
                // the R2 checkpoint still names the previous complete page.
                let (first, second) = bytes.split_at(LEGACY_CHUNK_BYTES);
                storage
                    .sql()
                    .exec(
                        layout.write_page(),
                        vec![
                            ((slot as usize * WINDOW_PAGES + page) as i32).into(),
                            first.to_vec().into(),
                            second.to_vec().into(),
                        ],
                    )
                    .map_err(pool_error)?;
            }
        }
        self.slots.borrow_mut()[page] = slot as u8;
        Ok(())
    }

    async fn write_pair(&self, _: u32, pages: [(usize, &[u8]); 2]) -> io::Result<()> {
        let first = pages[0].0;
        let second = pages[1].0;
        let slot = self.slot(first, true)?;
        if let CheckpointBacking::Sharded(pool) = &self.backing {
            if slot == self.slot(second, true)? {
                pool.write_pair(slot, pages).await?;
                let mut slots = self.slots.borrow_mut();
                slots[first] = slot as u8;
                slots[second] = slot as u8;
                return Ok(());
            }
        }
        let [(first, first_bytes), (second, second_bytes)] = pages;
        let (left, right) = futures_util::future::join(
            self.write(0, first, first_bytes),
            self.write(0, second, second_bytes),
        )
        .await;
        left.and(right)
    }

    async fn release(&self, _: u32) {}
}

fn read_page(sql: &worker::SqlStorage, query: &str, page: usize) -> Result<Option<Vec<u8>>> {
    let rows = sql.exec(query, vec![(page as i32).into()])?;
    let mut bytes = Vec::with_capacity(PAGE_BYTES);
    for row in rows.raw() {
        let Some(worker::SqlStorageValue::Blob(chunk)) = row?.into_iter().next() else {
            return Err(error("invalid dictionary spill row"));
        };
        bytes.extend(chunk);
    }
    Ok((bytes.len() == PAGE_BYTES).then_some(bytes))
}

fn read_fragments(
    sql: &worker::SqlStorage,
    query: &str,
    indices: &[usize],
    mut accept: impl FnMut(Vec<u8>),
) -> Result<bool> {
    let requested =
        serde_json::to_string(indices).map_err(|_| error("invalid dictionary fragments"))?;
    let cursor = sql.exec(query, vec![requested.into()])?;
    let mut rows = cursor.raw();
    for _ in indices {
        let Some(row) = rows.next().transpose()? else {
            return Ok(false);
        };
        let Some(worker::SqlStorageValue::Blob(data)) = row.into_iter().next() else {
            return Err(error("invalid dictionary spill row"));
        };
        if data.len() != FRAGMENT_BYTES {
            return Ok(false);
        }
        accept(data);
    }
    Ok(rows.next().transpose()?.is_none())
}

fn write_page(sql: &worker::SqlStorage, page: usize, data: &[u8], chunked: bool) -> Result<()> {
    sql.exec(
        "DELETE FROM pages WHERE page = ?",
        vec![(page as i32).into()],
    )?;
    if chunked {
        for (statement, rows) in WRITE_ROWS.iter().zip(
            data.as_chunks::<{ ROWS_PER_STATEMENT * SQL_CHUNK_BYTES }>()
                .0,
        ) {
            let parameters = std::iter::once((page as i32).into())
                .chain(
                    rows.as_chunks::<SQL_CHUNK_BYTES>()
                        .0
                        .iter()
                        .map(|row| row.to_vec().into()),
                )
                .collect::<Vec<worker::SqlStorageValue>>();
            sql.exec(statement, parameters)?;
        }
    } else {
        let parameters = std::iter::once((page as i32).into())
            .chain(
                data.as_chunks::<LEGACY_CHUNK_BYTES>()
                    .0
                    .iter()
                    .map(|chunk| chunk.to_vec().into()),
            )
            .collect::<Vec<worker::SqlStorageValue>>();
        sql.exec(
            "INSERT INTO pages VALUES (?1, 0, ?2), (?1, 1, ?3)",
            parameters,
        )?;
    }
    Ok(())
}

/// Run synchronous storage writes in `transactionSync`, which rolls all of
/// them back if `body` fails.
fn transaction(state: &State, body: impl FnOnce() -> Result<()> + 'static) -> Result<()> {
    let storage = Reflect::get(state.as_raw(), &"storage".into())?;
    let run: Function = Reflect::get(&storage, &"transactionSync".into())?.dyn_into()?;
    let callback =
        wasm_bindgen::closure::Closure::once(move || -> std::result::Result<(), JsValue> {
            body().map_err(|failure| JsValue::from_str(&failure.to_string()))
        });
    run.call1(&storage, callback.as_ref().unchecked_ref())?;
    Ok(())
}

/// Read a sized internal body with one copy into Wasm memory. Stream an
/// unsized body so the limit applies before the entire body is buffered.
async fn whole_body(body: &JsValue, limit: usize) -> Result<Vec<u8>> {
    let headers: web_sys::Headers = Reflect::get(body, &"headers".into())?.unchecked_into();
    let Some(length) = headers.get("content-length")? else {
        let stream = Reflect::get(body, &"body".into())?;
        if stream.is_null() {
            return Ok(Vec::new());
        }
        return bounded(
            ByteStream::from(stream.dyn_into::<web_sys::ReadableStream>()?),
            limit,
        )
        .await;
    };
    if length
        .parse::<usize>()
        .map_or(true, |length| length > limit)
    {
        return Err(error("body exceeds size limit"));
    }
    let read: Function = Reflect::get(body, &"arrayBuffer".into())?.dyn_into()?;
    let buffer = JsFuture::from(read.call0(body)?.dyn_into::<Promise>()?).await?;
    let bytes = Uint8Array::new(&buffer);
    if bytes.length() as usize > limit {
        return Err(error("body exceeds size limit"));
    }
    Ok(bytes.to_vec())
}

fn pool_error(_: worker::Error) -> io::Error {
    io::Error::other("dictionary shard unavailable")
}

impl WindowPool for DictionaryPool {
    fn heap_limit(&self) -> usize {
        if self.direct {
            16 * 1024 * 1024
        } else {
            nzb_unpack::MAX_DICTIONARY_BYTES as usize
        }
    }

    fn batches_reads(&self) -> bool {
        true
    }

    async fn read_fragments(&self, window: u32, indices: &[usize]) -> io::Result<Vec<Vec<u8>>> {
        self.read_sharded_fragments(indices, |_| Ok(window)).await
    }

    async fn read(&self, window: u32, page: usize) -> io::Result<Vec<u8>> {
        let response = self
            .request(window, page, Method::Get, None)
            .await
            .map_err(pool_error)?;
        if response.status_code() != 200 {
            return Err(io::Error::other("dictionary page unavailable"));
        }
        whole_body(&web_sys::Response::from(response), PAGE_BYTES)
            .await
            .map_err(pool_error)
    }

    async fn write(&self, window: u32, page: usize, bytes: &[u8]) -> io::Result<()> {
        let response = self
            .request(window, page, Method::Put, Some(bytes))
            .await
            .map_err(pool_error)?;
        if response.status_code() != 200 {
            return Err(io::Error::other("dictionary shard refused page"));
        }
        Ok(())
    }

    async fn write_pair(&self, window: u32, pages: [(usize, &[u8]); 2]) -> io::Result<()> {
        let [(first, first_bytes), (second, second_bytes)] = pages;
        if first / PAGES_PER_SHARD != second / PAGES_PER_SHARD {
            let (first, second) = futures_util::future::join(
                self.write(window, first, first_bytes),
                self.write(window, second, second_bytes),
            )
            .await;
            return first.and(second);
        }
        let shard = first / PAGES_PER_SHARD;
        if shard >= SHARDS
            || first == second
            || first_bytes.len() != PAGE_BYTES
            || second_bytes.len() != PAGE_BYTES
        {
            return Err(io::Error::other("invalid dictionary page batch"));
        }
        let bytes = Uint8Array::new_with_length((2 * PAGE_BYTES) as u32);
        bytes.subarray(0, PAGE_BYTES as u32).copy_from(first_bytes);
        bytes
            .subarray(PAGE_BYTES as u32, (2 * PAGE_BYTES) as u32)
            .copy_from(second_bytes);
        self.live.borrow_mut().insert((window, shard));
        let mut init = RequestInit::new();
        init.with_method(Method::Put)
            .with_headers(self.write_headers().map_err(pool_error)?)
            .with_body(Some(bytes.into()));
        let url = format!(
            "https://dictionary.internal/chunked-pages/{},{}",
            first % PAGES_PER_SHARD,
            second % PAGES_PER_SHARD,
        );
        let response = self
            .stub(window, shard)
            .map_err(pool_error)?
            .fetch_with_request(Request::new_with_init(&url, &init).map_err(pool_error)?)
            .await
            .map_err(pool_error)?;
        if response.status_code() != 200 {
            return Err(io::Error::other("dictionary shard refused page batch"));
        }
        Ok(())
    }

    async fn release(&self, window: u32) {
        let shards: Vec<_> = self
            .live
            .borrow()
            .range((window, 0)..=(window, SHARDS))
            .copied()
            .collect();
        for (window, shard) in shards {
            let _ = self.discard(window, shard).await;
        }
    }
}

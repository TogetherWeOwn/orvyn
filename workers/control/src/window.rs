use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io,
    sync::LazyLock,
    time::Duration,
};

use futures_util::{stream, StreamExt, TryStreamExt};
use js_sys::Uint8Array;
use nzb_core::observability;
#[cfg(not(feature = "articles-worker"))]
use nzb_core::observability::Observation;
use nzb_unpack::WindowPool;
use nzb_window::{FRAGMENT_BYTES, MAX_FRAGMENTS, MAX_WINDOW_BYTES, PAGE_BYTES};
use worker::{Env, Method, ObjectNamespace, Request, RequestInit, Response, Result, State, Stub};

use crate::{bounded, error};

const PAGES_PER_SHARD: usize = 32;
const LEGACY_CHUNK_BYTES: usize = PAGE_BYTES / 2;
const SQL_CHUNK_BYTES: usize = 64 * 1024;
const MAX_WRITE_PAGES: usize = 2;
const SHARDS: usize = MAX_WINDOW_BYTES / PAGE_BYTES / PAGES_PER_SHARD;
const FRAGMENTS_PER_SHARD: usize = PAGES_PER_SHARD * PAGE_BYTES / FRAGMENT_BYTES;
const LIFETIME: Duration = Duration::from_secs(3 * 60 * 60);
static FRAGMENT_QUERY: LazyLock<String> = LazyLock::new(|| {
    let fragments_per_page = PAGE_BYTES / FRAGMENT_BYTES;
    let fragments_per_chunk = SQL_CHUNK_BYTES / FRAGMENT_BYTES;
    let chunks_per_page = PAGE_BYTES / SQL_CHUNK_BYTES;
    let legacy_fragments = LEGACY_CHUNK_BYTES / FRAGMENT_BYTES;
    format!(
        "SELECT substr(pages.data, requested.value % (length(pages.data) / {FRAGMENT_BYTES}) * {FRAGMENT_BYTES} + 1, {FRAGMENT_BYTES})
         FROM json_each(?1) AS requested
         JOIN pages ON pages.page = requested.value / {fragments_per_page}
                   AND pages.chunk IN (requested.value / {fragments_per_chunk} % {chunks_per_page},
                                       requested.value / {legacy_fragments} % 2)
                   AND ((length(pages.data) = {SQL_CHUNK_BYTES} AND
                         pages.chunk = requested.value / {fragments_per_chunk} % {chunks_per_page})
                     OR (length(pages.data) = {LEGACY_CHUNK_BYTES} AND
                         pages.chunk = requested.value / {legacy_fragments} % 2))
         ORDER BY CAST(requested.key AS INTEGER)"
    )
});
static WRITE_CHUNKS: LazyLock<String> = LazyLock::new(|| {
    let values = (0..PAGE_BYTES / SQL_CHUNK_BYTES)
        .map(|index| format!("(?1, {index}, ?{})", index + 2))
        .collect::<Vec<_>>()
        .join(", ");
    format!("INSERT OR REPLACE INTO pages VALUES {values}")
});

/// Each object retains the last page batch in RAM. Its private SQLite spill
/// survives idle eviction, which can occur while later volumes download.
#[cfg_attr(not(feature = "articles-worker"), worker::durable_object)]
pub struct DictionaryShard {
    state: State,
    hot: RefCell<Vec<(usize, Vec<u8>)>>,
}

#[cfg(not(feature = "articles-worker"))]
impl worker::DurableObject for DictionaryShard {
    fn new(state: State, _: Env) -> Self {
        Self {
            state,
            hot: RefCell::new(Vec::new()),
        }
    }

    async fn fetch(&self, mut request: Request) -> Result<Response> {
        let path = request.path();
        let route = match path.as_str() {
            "/window" => "/window",
            "/fragments" => "/fragments",
            path if path.starts_with("/pages/") => "/pages/:id",
            path if path.starts_with("/chunked-pages/") => "/chunked-pages/:id",
            _ => "unknown",
        };
        let context = Observation::request("dictionary_shard", route, &request, true);
        observability::http(context, self.serve(&mut request)).await
    }

    async fn alarm(&self) -> Result<Response> {
        let context = Observation::background("dictionary_shard", "expire dictionary");
        observability::background(context, async {
            self.hot.take();
            self.state.storage().delete_all().await?;
            Response::empty()
        })
        .await
    }
}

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
            let body = bounded(request.stream()?, 4096).await?;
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
                if let Some((_, bytes)) = self.hot.borrow().iter().find(|(index, _)| *index == page)
                {
                    return Response::from_bytes(bytes.clone());
                }
                let rows = sql.exec(
                    "SELECT data FROM pages WHERE page = ? ORDER BY chunk",
                    vec![(page as i32).into()],
                )?;
                let mut bytes = Vec::with_capacity(PAGE_BYTES);
                for row in rows.raw() {
                    let row = row?;
                    let Some(worker::SqlStorageValue::Blob(chunk)) = row.into_iter().next() else {
                        return Err(error("invalid dictionary spill row"));
                    };
                    bytes.extend(chunk);
                }
                if bytes.len() != PAGE_BYTES {
                    return Response::error("Dictionary page lost", 410);
                }
                self.remember(page, bytes.clone());
                Response::from_bytes(bytes)
            }
            Method::Put => {
                let length = pages.len() * PAGE_BYTES;
                let bytes = bounded(request.stream()?, length).await?;
                if bytes.len() != length {
                    return Response::error("Invalid dictionary page length", 400);
                }
                if self.hot.borrow().is_empty() {
                    if storage.get_alarm().await?.is_none() {
                        storage.set_alarm(LIFETIME).await?;
                    }
                    sql.exec(
                        "CREATE TABLE IF NOT EXISTS pages (
                            page INTEGER, chunk INTEGER, data BLOB NOT NULL,
                            PRIMARY KEY (page, chunk)
                        ) WITHOUT ROWID",
                        None,
                    )?;
                }
                let (statement, chunk_bytes) = if chunked {
                    (WRITE_CHUNKS.as_str(), SQL_CHUNK_BYTES)
                } else {
                    (
                        "INSERT OR REPLACE INTO pages VALUES (?1, 0, ?2), (?1, 1, ?3)",
                        LEGACY_CHUNK_BYTES,
                    )
                };
                for (page, data) in pages.into_iter().zip(bytes.as_chunks::<PAGE_BYTES>().0) {
                    let parameters = std::iter::once((page as i32).into())
                        .chain(
                            data.chunks_exact(chunk_bytes)
                                .map(|chunk| chunk.to_vec().into()),
                        )
                        .collect::<Vec<worker::SqlStorageValue>>();
                    sql.exec(statement, parameters)?;
                    self.remember(page, data.to_vec());
                }
                Response::empty()
            }
            _ => Response::error("Invalid dictionary page operation", 405),
        }
    }

    fn remember(&self, page: usize, bytes: Vec<u8>) {
        let mut hot = self.hot.borrow_mut();
        if let Some(position) = hot.iter().position(|(index, _)| *index == page) {
            hot.remove(position);
        } else if hot.len() == MAX_WRITE_PAGES {
            hot.remove(0);
        }
        hot.push((page, bytes));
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
            if let Some((_, data)) = hot.iter().find(|(cached, _)| *cached == page) {
                destination.copy_from_slice(&data[within..within + FRAGMENT_BYTES]);
            } else {
                cold.push((index, destination));
            }
        }
        if !cold.is_empty() {
            // One SQLite query handles all cold fragments in request order.
            // Older shards store two large chunks, and new writers use
            // smaller rows so SQLite only reads a bounded blob per fragment.
            let requested: Vec<_> = cold.iter().map(|(index, _)| *index).collect();
            let requested = serde_json::to_string(&requested)
                .map_err(|_| error("invalid dictionary fragments"))?;
            let storage = self.state.storage();
            let sql = storage.sql();
            let cursor = sql.exec(&FRAGMENT_QUERY, vec![requested.into()])?;
            let mut rows = cursor.raw();
            for (_, destination) in cold {
                let Some(row) = rows.next().transpose()? else {
                    return Response::error("Dictionary fragment lost", 410);
                };
                let Some(worker::SqlStorageValue::Blob(data)) = row.into_iter().next() else {
                    return Err(error("invalid dictionary spill row"));
                };
                if data.len() != FRAGMENT_BYTES {
                    return Response::error("Dictionary fragment lost", 410);
                }
                destination.copy_from_slice(&data);
            }
            if rows.next().transpose()?.is_some() {
                return Response::error("Unexpected dictionary fragments", 410);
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

    async fn request(
        &self,
        window: u32,
        page: usize,
        method: Method,
        body: Option<Vec<u8>>,
    ) -> Result<Response> {
        let shard = page / PAGES_PER_SHARD;
        if shard >= SHARDS {
            return Err(error("dictionary page exceeds the window limit"));
        }
        let mut init = RequestInit::new();
        init.with_method(method.clone())
            .with_headers(observability::headers()?);
        let path = if let Some(body) = body {
            self.live.borrow_mut().insert((window, shard));
            init.with_body(Some(Uint8Array::from(body.as_slice()).into()));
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
        let mut response = self
            .stub(window, shard)?
            .fetch_with_request(request)
            .await?;
        if response.status_code() != 200 {
            return Err(error("dictionary fragments unavailable"));
        }
        let length = indices.len() * FRAGMENT_BYTES;
        let bytes = bounded(response.stream()?, length).await?;
        if bytes.len() != length {
            return Err(error("short dictionary fragment response"));
        }
        Ok(indices
            .into_iter()
            .zip(bytes.as_chunks::<FRAGMENT_BYTES>().0)
            .map(|((position, _), bytes)| (position, bytes.to_vec()))
            .collect())
    }

    pub async fn close(&self) {
        let live: Vec<_> = self.live.borrow().iter().copied().collect();
        for (window, shard) in live {
            // The shard's alarm covers a lost request or interrupted extraction.
            let _ = self.discard(window, shard).await;
        }
    }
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
            shards
                .entry(index / FRAGMENTS_PER_SHARD)
                .or_default()
                .push((position, index % FRAGMENTS_PER_SHARD));
        }
        let batches: Vec<_> = stream::iter(
            shards
                .into_iter()
                .map(|(shard, indices)| self.shard_fragments(window, shard, indices)),
        )
        .buffer_unordered(4)
        .try_collect()
        .await
        .map_err(pool_error)?;
        let mut fragments = vec![Vec::new(); indices.len()];
        for (position, bytes) in batches.into_iter().flatten() {
            fragments[position] = bytes;
        }
        Ok(fragments)
    }

    async fn read(&self, window: u32, page: usize) -> io::Result<Vec<u8>> {
        let mut response = self
            .request(window, page, Method::Get, None)
            .await
            .map_err(pool_error)?;
        if response.status_code() != 200 {
            return Err(io::Error::other("dictionary page unavailable"));
        }
        bounded(response.stream().map_err(pool_error)?, PAGE_BYTES)
            .await
            .map_err(pool_error)
    }

    async fn write(&self, window: u32, page: usize, bytes: Vec<u8>) -> io::Result<()> {
        let response = self
            .request(window, page, Method::Put, Some(bytes))
            .await
            .map_err(pool_error)?;
        if response.status_code() != 200 {
            return Err(io::Error::other("dictionary shard refused page"));
        }
        Ok(())
    }

    async fn write_pair(&self, window: u32, pages: [(usize, Vec<u8>); 2]) -> io::Result<()> {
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
        bytes.subarray(0, PAGE_BYTES as u32).copy_from(&first_bytes);
        bytes
            .subarray(PAGE_BYTES as u32, (2 * PAGE_BYTES) as u32)
            .copy_from(&second_bytes);
        self.live.borrow_mut().insert((window, shard));
        let mut init = RequestInit::new();
        init.with_method(Method::Put)
            .with_headers(observability::headers().map_err(pool_error)?)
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

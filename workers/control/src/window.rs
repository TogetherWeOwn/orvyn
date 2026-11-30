use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    io,
    time::Duration,
};

use futures_util::{stream, StreamExt, TryStreamExt};
use js_sys::Uint8Array;
use nzb_unpack::WindowPool;
use nzb_window::{FRAGMENT_BYTES, MAX_FRAGMENTS, MAX_WINDOW_BYTES, PAGE_BYTES};
use worker::{
    durable_object, DurableObject, Env, Method, ObjectNamespace, Request, RequestInit, Response,
    Result, State, Stub,
};

use crate::{bounded, error};

const PAGES_PER_SHARD: usize = 32;
const SQL_CHUNK_BYTES: usize = PAGE_BYTES / 2;
const SHARDS: usize = MAX_WINDOW_BYTES / PAGE_BYTES / PAGES_PER_SHARD;
const FRAGMENTS_PER_SHARD: usize = PAGES_PER_SHARD * PAGE_BYTES / FRAGMENT_BYTES;
const LIFETIME: Duration = Duration::from_secs(3 * 60 * 60);

/// Each object retains its most-recent page in RAM. Its private SQLite spill
/// survives idle eviction, which can occur while later volumes download.
#[durable_object]
pub struct DictionaryShard {
    state: State,
    hot: RefCell<Option<(usize, Vec<u8>)>>,
}

impl DurableObject for DictionaryShard {
    fn new(state: State, _: Env) -> Self {
        Self {
            state,
            hot: RefCell::new(None),
        }
    }

    async fn fetch(&self, mut request: Request) -> Result<Response> {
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
        let Some(page) = request
            .path()
            .strip_prefix("/pages/")
            .and_then(|p| p.parse::<usize>().ok())
            .filter(|&p| p < PAGES_PER_SHARD)
        else {
            return Response::error("Unknown dictionary page", 404);
        };
        let sql = storage.sql();
        match request.method() {
            Method::Get => {
                if let Some((_, bytes)) = self
                    .hot
                    .borrow()
                    .as_ref()
                    .filter(|(index, _)| *index == page)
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
                self.hot.replace(Some((page, bytes.clone())));
                Response::from_bytes(bytes)
            }
            Method::Put => {
                let bytes = bounded(request.stream()?, PAGE_BYTES).await?;
                if bytes.len() != PAGE_BYTES {
                    return Response::error("Invalid dictionary page length", 400);
                }
                if self.hot.borrow().is_none() {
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
                sql.exec(
                    "INSERT OR REPLACE INTO pages VALUES (?1, 0, ?2), (?1, 1, ?3)",
                    vec![
                        (page as i32).into(),
                        bytes[..SQL_CHUNK_BYTES].to_vec().into(),
                        bytes[SQL_CHUNK_BYTES..].to_vec().into(),
                    ],
                )?;
                self.hot.replace(Some((page, bytes)));
                Response::empty()
            }
            _ => Response::error("Invalid dictionary page operation", 405),
        }
    }

    async fn alarm(&self) -> Result<Response> {
        self.hot.take();
        self.state.storage().delete_all().await?;
        Response::empty()
    }
}

impl DictionaryShard {
    fn fragments(&self, indices: &[usize]) -> Result<Response> {
        let mut bytes = Vec::with_capacity(indices.len() * FRAGMENT_BYTES);
        let storage = self.state.storage();
        let sql = storage.sql();
        let hot = self.hot.borrow();
        for &index in indices {
            let offset = index * FRAGMENT_BYTES;
            let page = offset / PAGE_BYTES;
            let within = offset % PAGE_BYTES;
            if let Some((_, data)) = hot.as_ref().filter(|(cached, _)| *cached == page) {
                bytes.extend_from_slice(&data[within..within + FRAGMENT_BYTES]);
                continue;
            }
            let mut rows = sql
                .exec(
                    "SELECT substr(data, ?, ?) FROM pages WHERE page = ? AND chunk = ?",
                    vec![
                        ((within % SQL_CHUNK_BYTES + 1) as i32).into(),
                        (FRAGMENT_BYTES as i32).into(),
                        (page as i32).into(),
                        ((within / SQL_CHUNK_BYTES) as i32).into(),
                    ],
                )?
                .raw();
            let Some(row) = rows.next().transpose()? else {
                return Response::error("Dictionary fragment lost", 410);
            };
            let Some(worker::SqlStorageValue::Blob(data)) = row.into_iter().next() else {
                return Err(error("invalid dictionary spill row"));
            };
            if data.len() != FRAGMENT_BYTES {
                return Response::error("Dictionary fragment lost", 410);
            }
            bytes.extend(data);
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
        init.with_method(method.clone());
        if let Some(body) = body {
            self.live.borrow_mut().insert((window, shard));
            init.with_body(Some(Uint8Array::from(body.as_slice()).into()));
        }
        let url = format!(
            "https://dictionary.internal/pages/{}",
            page % PAGES_PER_SHARD
        );
        self.stub(window, shard)?
            .fetch_with_request(Request::new_with_init(&url, &init)?)
            .await
    }

    async fn discard(&self, window: u32, shard: usize) -> Result<()> {
        let mut init = RequestInit::new();
        init.with_method(Method::Delete);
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
        init.with_method(Method::Post).with_body(Some(body.into()));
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

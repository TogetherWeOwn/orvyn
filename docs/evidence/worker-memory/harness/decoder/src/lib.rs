//! Calls the archive decoder the way the control Worker does, with the storage bindings replaced by a
//! JavaScript host. Every buffer that crosses the boundary is copied where the Worker's R2 and Durable
//! Object bindings copy it, so linear memory grows as it does in the Worker.
use std::{
    alloc::{GlobalAlloc, Layout},
    collections::{BTreeMap, BTreeSet},
    io,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

use js_sys::{Array, ArrayBuffer, Promise, Uint8Array};
use nzb_storage::{
    ByteStream, CancellationToken, CleanupJournal, Destination, MultipartStore, Part,
    PublicationJournal, RangeStore, Result, StagedArtifact, StagingJob, StagingStore, StorageError, PART_SIZE,
};
use nzb_unpack::WindowPool;
use nzb_window::PAGE_BYTES;
use wasm_bindgen::{prelude::*, JsCast};
use wasm_bindgen_futures::JsFuture;

#[cfg(feature = "archive-heap")]
use nzb_unpack::ArchiveHeap as Heap;
#[cfg(not(feature = "archive-heap"))]
use std::alloc::System as Heap;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

struct Counting;

fn grew(size: usize) {
    PEAK.fetch_max(LIVE.fetch_add(size, Relaxed) + size, Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        Heap.alloc(layout)
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        Heap.alloc_zeroed(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        Heap.dealloc(pointer, layout);
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        LIVE.fetch_sub(layout.size(), Relaxed);
        grew(size);
        Heap.realloc(pointer, layout, size)
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

#[wasm_bindgen]
extern "C" {
    pub type Host;
    #[wasm_bindgen(method)]
    fn read(this: &Host, id: u32, volume: u32, offset: f64, length: u32) -> Promise;
    #[wasm_bindgen(method)]
    fn taken(this: &Host, id: u32);
    #[wasm_bindgen(method)]
    fn lanes(this: &Host) -> u32;
    #[wasm_bindgen(method)]
    fn upload(this: &Host, bytes: Uint8Array) -> Promise;
    #[wasm_bindgen(method, js_name = readPage)]
    fn read_page(this: &Host, window: u32, page: u32) -> Promise;
    #[wasm_bindgen(method, js_name = readFragments)]
    fn read_fragments(this: &Host, window: u32, indices: Vec<u32>) -> Promise;
    #[wasm_bindgen(method, js_name = writePages)]
    fn write_pages(this: &Host, window: u32, pages: Vec<u32>, bytes: Uint8Array) -> Promise;
    #[wasm_bindgen(method)]
    fn release(this: &Host, window: u32);
}

fn failed(_: JsValue) -> StorageError {
    StorageError::Configuration("fixture storage failed")
}

struct Store<'a>(&'a Host);

/// A response body, which JavaScript holds until it is copied or the read is dropped.
struct Body<'a>(&'a Host, u32);

impl<'a> Body<'a> {
    fn request(host: &'a Host) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        Self(host, NEXT.fetch_add(1, Relaxed) as u32)
    }
}

impl Drop for Body<'_> {
    fn drop(&mut self) {
        self.0.taken(self.1);
    }
}

/// The same two copies as `worker::ObjectBody::bytes`.
fn copied(buffer: JsValue) -> Vec<u8> {
    let view = Uint8Array::new(&buffer);
    let mut bytes = vec![0; view.length() as usize];
    view.copy_to(&mut bytes);
    bytes
}

impl RangeStore for Store<'_> {
    async fn read_range(&self, key: &str, offset: u64, length: usize) -> Result<Vec<u8>> {
        let volume = key
            .rsplit('/')
            .next()
            .and_then(|name| name.parse().ok())
            .ok_or(StorageError::InvalidKey)?;
        let body = Body::request(self.0);
        let request = self.0.read(body.1, volume, offset as f64, length as u32);
        let buffer = JsFuture::from(request).await.map_err(failed)?;
        Ok(copied(buffer))
    }
}

impl MultipartStore for Store<'_> {
    async fn begin(&self, _: &str) -> Result<String> {
        Ok("fixture".into())
    }
    async fn upload_part(&self, _: &str, _: &str, _: u16, bytes: &[u8]) -> Result<String> {
        JsFuture::from(self.0.upload(Uint8Array::from(bytes)))
            .await
            .map_err(failed)?;
        Ok("fixture".into())
    }
    /// `R2Store` turns the part into a JavaScript array and frees it before the request starts.
    async fn upload_owned_part(
        &self,
        _: &str,
        _: &str,
        _: u16,
        bytes: Vec<u8>,
    ) -> (Option<Vec<u8>>, Result<String>) {
        let array = Uint8Array::from(bytes.as_slice());
        drop(bytes);
        let sent = JsFuture::from(self.0.upload(array)).await.map_err(failed);
        (None, sent.map(|_| "fixture".into()))
    }
    async fn complete(&self, _: &str, _: &str, _: &[Part]) -> Result<String> {
        Ok("fixture".into())
    }
    async fn abort(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
    async fn put_empty(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

/// `S3Store` borrows the part, so its buffer stays in linear memory during the request.
struct External<'a>(Store<'a>);

impl MultipartStore for External<'_> {
    async fn begin(&self, key: &str) -> Result<String> {
        self.0.begin(key).await
    }
    async fn upload_part(&self, key: &str, id: &str, number: u16, bytes: &[u8]) -> Result<String> {
        self.0.upload_part(key, id, number, bytes).await
    }
    async fn complete(&self, _: &str, _: &str, _: &[Part]) -> Result<String> {
        Ok("fixture".into())
    }
    async fn abort(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
    async fn put_empty(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

impl StagingStore for Store<'_> {
    async fn read(&self, _: &str) -> Result<(String, ByteStream<'_>)> {
        Err(StorageError::MissingObject)
    }
    async fn delete(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

struct Journal(BTreeMap<String, Option<String>>);

impl CleanupJournal for Journal {
    async fn pending(&self, _: &str) -> Result<BTreeMap<String, Option<String>>> {
        Ok(self.0.clone())
    }
    async fn track(&self, _: &str, _: Option<&str>) -> Result<()> {
        Ok(())
    }
    async fn forget(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

impl PublicationJournal for Journal {
    async fn reserve(&self, _: &str) -> Result<Option<String>> {
        Ok(None)
    }
    async fn record_upload(&self, _: &str, _: &str) -> Result<()> {
        Ok(())
    }
}

struct Pool<'a> {
    host: &'a Host,
    heap: usize,
}

fn lost(_: JsValue) -> io::Error {
    io::Error::other("fixture dictionary failed")
}

impl WindowPool for Pool<'_> {
    fn heap_limit(&self) -> usize {
        self.heap
    }
    fn batches_reads(&self) -> bool {
        true
    }
    async fn read(&self, window: u32, page: usize) -> io::Result<Vec<u8>> {
        let buffer = JsFuture::from(self.host.read_page(window, page as u32))
            .await
            .map_err(lost)?;
        Ok(Uint8Array::new(&buffer).to_vec())
    }
    async fn read_fragments(&self, window: u32, indices: &[usize]) -> io::Result<Vec<Vec<u8>>> {
        let wanted = indices.iter().map(|&index| index as u32).collect();
        let buffers = JsFuture::from(self.host.read_fragments(window, wanted))
            .await
            .map_err(lost)?;
        Ok(Array::from(&buffers)
            .iter()
            .map(|buffer| Uint8Array::new(buffer.unchecked_ref::<ArrayBuffer>()).to_vec())
            .collect())
    }
    async fn write(&self, window: u32, page: usize, bytes: &[u8]) -> io::Result<()> {
        let array = Uint8Array::from(bytes);
        JsFuture::from(self.host.write_pages(window, vec![page as u32], array))
            .await
            .map_err(lost)?;
        Ok(())
    }
    async fn write_pair(&self, window: u32, pages: [(usize, &[u8]); 2]) -> io::Result<()> {
        let [(first, head), (second, tail)] = pages;
        let array = Uint8Array::new_with_length((2 * PAGE_BYTES) as u32);
        array.subarray(0, PAGE_BYTES as u32).copy_from(head);
        array
            .subarray(PAGE_BYTES as u32, (2 * PAGE_BYTES) as u32)
            .copy_from(tail);
        let pages = vec![first as u32, second as u32];
        JsFuture::from(self.host.write_pages(window, pages, array))
            .await
            .map_err(lost)?;
        Ok(())
    }
    async fn release(&self, window: u32) {
        self.host.release(window);
    }
}

struct Volumes<'a>(&'a StagingJob<'a, Store<'a>, Journal>, Vec<f64>);

impl nzb_unpack::VolumeSource for Volumes<'_> {
    fn volume_count(&self) -> usize {
        self.1.len()
    }
    async fn volume(&self, index: usize) -> nzb_unpack::Result<StagedArtifact> {
        Ok(self.0.artifact(&index.to_string(), self.1[index] as u64)?)
    }
}

/// Later volumes download while the first ones decode, and each download lane fills one part. The lanes are
/// Durable Objects of their own, so the host decides whether any of them share this isolate.
fn download(host: &Host) -> Vec<Vec<u8>> {
    (0..host.lanes()).map(|_| vec![0; PART_SIZE]).collect()
}

/// `pipeline/rar5.rs`: a slice starts from the checkpoint and the output tail that the one before it stored,
/// and collects chunks into parts, which it streams to R2.
async fn slices(
    store: &Store<'_>,
    cancel: &CancellationToken,
    pool: &Pool<'_>,
    member: nzb_unpack::Rar5Member,
    part: usize,
) -> nzb_unpack::Result<()> {
    let mut progress: Option<nzb_unpack::Rar5Progress> = None;
    let mut stored: Vec<Uint8Array> = Vec::new();
    while !progress
        .as_ref()
        .is_some_and(|progress| progress.finished())
    {
        let mut chunks: Vec<Vec<u8>> = stored.drain(..).map(|chunk| copied(chunk.into())).collect();
        let mut held: usize = chunks.iter().map(Vec::len).sum();
        let next = nzb_unpack::decode_rar5_range(
            store,
            cancel,
            pool,
            member.clone(),
            progress.take(),
            async |mut bytes| {
                while !bytes.is_empty() {
                    let rest = bytes.split_off(bytes.len().min(part - held));
                    held += bytes.len();
                    chunks.push(std::mem::replace(&mut bytes, rest));
                    if held == part {
                        for chunk in chunks.drain(..) {
                            store.upload_owned_part("", "", 0, chunk).await.1?;
                        }
                        held = 0;
                    }
                }
                Ok(())
            },
        )
        .await?;
        if !next.finished() {
            stored = chunks
                .drain(..)
                .map(|chunk| Uint8Array::from(&chunk[..]))
                .collect();
        }
        progress = Some(next);
    }
    Ok(())
}

/// Runs one of the Worker's archive routes over the host's volumes and returns `null` or the error text.
#[wasm_bindgen]
pub async fn run(
    host: Host,
    sizes: Vec<f64>,
    route: String,
    password: Option<String>,
) -> Option<String> {
    let store = Store(&host);
    let cancel = CancellationToken::new();
    let staged = (0..sizes.len())
        .map(|index| (format!("_staging/in/{index}"), None))
        .collect();
    let journal = Journal(staged);
    let outputs = Journal(BTreeMap::new());
    let result = async {
        let inputs = StagingJob::resume(&store, &journal, "in", &cancel).await?;
        let volumes = sizes
            .iter()
            .enumerate()
            .map(|(index, &size)| inputs.artifact(&index.to_string(), size as u64))
            .collect::<Result<Vec<_>>>()?;
        let volumes: Vec<_> = volumes.iter().collect();
        let mut job = StagingJob::resume(&store, &outputs, "out", &cancel).await?;
        let pool = Pool {
            host: &host,
            heap: if route == "direct" {
                16 << 20
            } else {
                nzb_unpack::MAX_DICTIONARY_BYTES as usize
            },
        };
        let secret = |_| password.clone();
        match route.as_str() {
            "stage" => {
                nzb_unpack::stage_archive_with_pool(
                    &store,
                    &mut job,
                    &volumes,
                    "out",
                    secret,
                    &cancel,
                    Some(&pool),
                )
                .await?;
            }
            "r2" | "s3" => {
                let external = External(Store(&host));
                let destination = if route == "r2" {
                    Destination::R2(&store)
                } else {
                    Destination::ExternalS3(&external)
                };
                // `pipeline/publication.rs` keeps every published name.
                let mut names = BTreeSet::new();
                nzb_unpack::decode_outputs(
                    &store,
                    &volumes,
                    "out",
                    secret,
                    &cancel,
                    Some(&pool),
                    async |path: &str, size, bytes| {
                        names.insert(path.to_lowercase());
                        Ok(destination
                            .upload(path, bytes, size, &cancel, &outputs)
                            .await?)
                    },
                )
                .await?;
            }
            "verify" => {
                nzb_unpack::verify_archive(&store, &volumes, secret, &cancel, Some(&pool)).await?
            }
            "direct" => {
                let _parts = download(&host);
                nzb_unpack::stage_streaming_rar(
                    &store,
                    &mut job,
                    &Volumes(&inputs, sizes.clone()),
                    "out",
                    password.clone(),
                    &cancel,
                    &pool,
                )
                .await?;
            }
            "catalog" => {
                nzb_unpack::catalog_paths(&store, &volumes, &cancel).await?;
            }
            "stored" => {
                nzb_unpack::stored_zip(&store, &volumes, "out", &cancel).await?;
            }
            "opaque" => {
                nzb_unpack::opaque_rar_sets(&store, &volumes, &cancel).await?;
            }
            "large" => {
                nzb_unpack::large_rar5_member(&store, &volumes, &cancel).await?;
            }
            "slices" | "overlap" => {
                // The version before the fix collects 32 MiB during the download as well.
                let (part, _parts) = match route.as_str() {
                    "overlap" if cfg!(feature = "archive-heap") => (PART_SIZE, download(&host)),
                    "overlap" => (2 * PART_SIZE, download(&host)),
                    _ => (2 * PART_SIZE, Vec::new()),
                };
                let member = nzb_unpack::large_rar5_member(&store, &volumes, &cancel)
                    .await?
                    .ok_or(nzb_unpack::Error::Format)?;
                slices(&store, &cancel, &pool, member, part).await?;
            }
            _ => return Err(nzb_unpack::Error::Format),
        }
        Ok(())
    }
    .await;
    result
        .err()
        .map(|error: nzb_unpack::Error| error.to_string())
}

/// NZB bundle intake: `ArchiveIntakeDecoder::unpack` with the limits from `api.rs` and `pipeline.rs`.
#[wasm_bindgen]
pub async fn intake(
    bytes: Vec<u8>,
    entries: usize,
    index: usize,
    expanded: usize,
) -> Option<String> {
    match nzb_unpack::index_bundle(&bytes, None, entries, index, expanded).await {
        Ok(_) => None,
        Err(error) => Some(error.to_string()),
    }
}

/// The most bytes Rust had allocated at one time.
#[wasm_bindgen]
pub fn peak() -> usize {
    PEAK.load(Relaxed)
}

//! Bounded write-back cache for a decoder's logical history window.

use std::{borrow::Cow, io, sync::Arc};

mod history;

use history::{History, Operation};

pub use history::{FRAGMENT_BYTES, MAX_FRAGMENTS};

pub const PAGE_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_WINDOW_BYTES: usize = 1024 * 1024 * 1024;
const CACHE_PAGES: usize = 4;
pub const CACHE_BYTES: usize = CACHE_PAGES * PAGE_BYTES;
// History deferred before one batched fragment read.
const BATCH_BYTES: usize = 2 * PAGE_BYTES;
// Pages a batch can write when it starts inside a page.
const BATCH_PAGES: usize = BATCH_BYTES / PAGE_BYTES + 1;

/// A fresh store belongs to exactly one decoder window.
pub trait PageStore: Send {
    /// Replace all bytes in a previously written page.
    fn read(&mut self, page: usize, destination: &mut [u8]) -> io::Result<()>;
    fn write(&mut self, page: usize, bytes: &[u8]) -> io::Result<()>;

    fn write_pair(&mut self, first: (usize, &[u8]), second: (usize, &[u8])) -> io::Result<()> {
        self.write(first.0, first.1)?;
        self.write(second.0, second.1)
    }

    /// Return a whole previously written page. `spare` is a page-sized buffer
    /// the store may fill; a store that receives pages as owned buffers can
    /// return its own and drop `spare` instead of copying.
    fn read_owned(&mut self, page: usize, spare: Option<Vec<u8>>) -> io::Result<Vec<u8>> {
        let mut bytes = spare.unwrap_or_else(|| vec![0; PAGE_BYTES]);
        self.read(page, &mut bytes)?;
        Ok(bytes)
    }

    /// Write a page the window no longer needs. Returns the buffer when the
    /// store did not keep it, so the window can reuse it.
    fn write_owned(&mut self, page: usize, bytes: Vec<u8>) -> io::Result<Option<Vec<u8>>> {
        self.write(page, &bytes)?;
        Ok(Some(bytes))
    }

    /// Owned form of `write_pair`. Returns one buffer for reuse when the
    /// store did not keep both.
    fn write_pair_owned(
        &mut self,
        first: (usize, Vec<u8>),
        second: (usize, Vec<u8>),
    ) -> io::Result<Option<Vec<u8>>> {
        self.write_pair((first.0, &first.1), (second.0, &second.1))?;
        Ok(Some(second.1))
    }

    /// Return the requested history fragments in the supplied order. Each
    /// buffer may contain several whole fragments.
    fn read_fragments(&mut self, _: &[usize]) -> io::Result<Vec<Vec<u8>>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "batched history",
        ))
    }
}

pub type WindowFactory = Arc<dyn Fn(usize) -> io::Result<PagedWindow> + Send + Sync>;

enum Source {
    Resident,
    Cached,
    // Resident now but possibly evicted while the batch is applied.
    Copy,
    Fetch,
}

struct Page {
    index: usize,
    dirty: bool,
    // Bytes from `fresh` to the end still live only in the store. The decoder
    // writes history sequentially, so a page it wraps into need not be read
    // until something asks for its older tail.
    fresh: usize,
    // Batched history copied fragments from this resident page, so a later
    // write must invalidate them.
    shared: bool,
    bytes: Vec<u8>,
}

impl Page {
    fn holds(&self, end: usize) -> bool {
        end <= self.fresh
    }
}

pub struct PagedWindow {
    len: usize,
    store: Box<dyn PageStore>,
    // The most recently accessed page stays at index zero.
    cache: Vec<Page>,
    resident: Vec<Option<usize>>,
    capacity: usize,
    pending_spill: Option<Page>,
    written: Vec<bool>,
    failure: Option<io::Error>,
    history: Option<History>,
}

impl PagedWindow {
    pub fn new(len: usize, store: Box<dyn PageStore>) -> io::Result<Self> {
        if len == 0 || len > MAX_WINDOW_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid dictionary size",
            ));
        }
        Ok(Self {
            len,
            store,
            cache: Vec::with_capacity(CACHE_PAGES),
            resident: vec![None; len.div_ceil(PAGE_BYTES)],
            capacity: CACHE_PAGES,
            pending_spill: None,
            written: vec![false; len.div_ceil(PAGE_BYTES)],
            failure: None,
            history: None,
        })
    }

    /// Keep `pages` resident pages instead of `CACHE_BYTES`. Callers that
    /// budget several windows in one isolate keep the default.
    pub fn with_cache_pages(mut self, pages: usize) -> Self {
        self.capacity = pages.max(1);
        self
    }

    pub fn with_batched_history(mut self) -> Self {
        self.history = Some(History::new(self.len));
        self
    }

    pub fn status(&self) -> io::Result<()> {
        match &self.failure {
            Some(error) => Err(io::Error::new(error.kind(), error.to_string())),
            None => Ok(()),
        }
    }

    /// Persist the dirty tail before recording a decoder's progress. The page
    /// store must preserve this version until the next checkpoint commits.
    pub fn checkpoint(&mut self) -> io::Result<Vec<bool>> {
        self.flush_history();
        self.status()?;
        for position in 0..self.cache.len() {
            self.complete(position)?;
        }
        for page in self.pending_spill.iter_mut().chain(&mut self.cache) {
            if page.dirty {
                self.store.write(page.index, &page.bytes)?;
                self.written[page.index] = true;
                page.dirty = false;
            }
        }
        Ok(self.written.clone())
    }

    /// Reopen a fresh cache over the pages named by a committed checkpoint.
    pub fn restore(&mut self, written: Vec<bool>) -> io::Result<()> {
        if written.len() != self.written.len() || !self.cache.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid dictionary checkpoint",
            ));
        }
        self.written = written;
        Ok(())
    }

    /// Make `index` the active page with `start..end` readable, or writable
    /// when `write` is set.
    fn load_range(
        &mut self,
        index: usize,
        start: usize,
        end: usize,
        write: bool,
    ) -> io::Result<()> {
        if let Some(hit) = self.resident[index] {
            if hit != 0 {
                self.cache[..=hit].rotate_right(1);
                for (position, page) in self.cache[..=hit].iter().enumerate() {
                    self.resident[page.index] = Some(position);
                }
            }
            let page = &self.cache[0];
            if write && start <= page.fresh {
                self.grow(end);
            } else if !page.holds(end) {
                self.complete(0)?;
            }
            if write {
                self.modify();
            }
            return Ok(());
        }
        let queued = self.pending_spill.take_if(|page| page.index == index);
        let spare = if self.cache.len() >= self.capacity {
            let page = self.cache.pop().expect("full page cache");
            self.resident[page.index] = None;
            if page.dirty {
                self.spill(page)?
            } else {
                Some(page.bytes)
            }
        } else {
            None
        };
        // Cached fragments describe the page as it was last spilled. Once it
        // is resident again it can change. A partial page keeps them for its
        // stored tail until the head reaches the end or the tail is read.
        if let Some(page) = queued {
            self.invalidate(index);
            self.insert(page);
            return Ok(());
        }
        let mut fresh = PAGE_BYTES;
        let bytes = if !self.written[index] {
            let mut bytes = spare.unwrap_or_else(|| vec![0; PAGE_BYTES]);
            bytes.fill(0);
            bytes
        } else if write && start == 0 {
            // The tail is read from the store only if older history is needed
            // before the decoder overwrites it.
            fresh = end;
            spare.unwrap_or_else(|| vec![0; PAGE_BYTES])
        } else {
            self.store.read_owned(index, spare)?
        };
        if bytes.len() != PAGE_BYTES {
            return Err(short_page());
        }
        if fresh == PAGE_BYTES {
            self.invalidate(index);
        }
        self.insert(Page {
            index,
            bytes,
            dirty: false,
            fresh,
            shared: false,
        });
        Ok(())
    }

    fn insert(&mut self, page: Page) {
        self.cache.insert(0, page);
        for (position, page) in self.cache.iter().enumerate() {
            self.resident[page.index] = Some(position);
        }
    }

    /// Read the stored tail of a partially rewritten page.
    fn complete(&mut self, position: usize) -> io::Result<()> {
        let page = &mut self.cache[position];
        if page.fresh == PAGE_BYTES {
            return Ok(());
        }
        merge_tail(&mut *self.store, page)?;
        // Fragments read while the page was partial may predate its new head.
        let index = page.index;
        self.invalidate(index);
        Ok(())
    }

    /// Invalidate fragments copied from the active page before it changes.
    fn modify(&mut self) {
        let page = &mut self.cache[0];
        if std::mem::take(&mut page.shared) {
            let index = page.index;
            self.invalidate(index);
        }
    }

    /// Extend the rewritten prefix of the active page.
    fn grow(&mut self, end: usize) {
        let page = &mut self.cache[0];
        if end <= page.fresh {
            return;
        }
        let completed = page.fresh < PAGE_BYTES && end == PAGE_BYTES;
        page.fresh = end;
        if completed {
            // Fragments read from the store for the old tail are now stale.
            let index = page.index;
            self.invalidate(index);
        }
    }

    fn invalidate(&mut self, page: usize) {
        if let Some(history) = &mut self.history {
            history.invalidate_page(page);
        }
    }

    fn spill(&mut self, mut page: Page) -> io::Result<Option<Vec<u8>>> {
        if page.fresh < PAGE_BYTES {
            merge_tail(&mut *self.store, &mut page)?;
            self.invalidate(page.index);
        }
        let spare = if self.history.is_some() {
            let Some(first) = self.pending_spill.take() else {
                self.pending_spill = Some(page);
                return Ok(None);
            };
            let first_index = first.index;
            let spare = self
                .store
                .write_pair_owned((first.index, first.bytes), (page.index, page.bytes))?;
            self.written[first_index] = true;
            spare
        } else {
            self.store.write_owned(page.index, page.bytes)?
        };
        self.written[page.index] = true;
        Ok(spare.filter(|bytes| bytes.len() == PAGE_BYTES))
    }

    fn chunks(
        &mut self,
        start: usize,
        len: usize,
        write: bool,
        mut access: impl FnMut(&mut Page, usize, usize, usize),
    ) {
        assert!(start <= self.len && len <= self.len - start);
        if self.failure.is_some() {
            return;
        }
        let mut done = 0;
        while done < len {
            let offset = start + done;
            let in_page = offset % PAGE_BYTES;
            let count = (PAGE_BYTES - in_page).min(len - done);
            if let Err(error) =
                self.load_range(offset / PAGE_BYTES, in_page, in_page + count, write)
            {
                self.failure = Some(error);
                return;
            }
            access(&mut self.cache[0], in_page, done, count);
            done += count;
        }
    }

    pub fn byte(&mut self, offset: usize) -> u8 {
        assert!(offset < self.len);
        self.flush_history();
        let page = offset / PAGE_BYTES;
        if self
            .cache
            .first()
            .is_some_and(|cached| cached.index == page && offset % PAGE_BYTES < cached.fresh)
        {
            return self.cache[0].bytes[offset % PAGE_BYTES];
        }
        let mut value = [0];
        self.read(offset, &mut value);
        value[0]
    }

    pub fn put(&mut self, offset: usize, byte: u8) {
        assert!(offset < self.len);
        if self.defer_literals(offset, &[byte]) || self.failure.is_some() {
            return;
        }
        let page = offset / PAGE_BYTES;
        if self
            .cache
            .first()
            .is_some_and(|cached| cached.index == page && offset % PAGE_BYTES < cached.fresh)
        {
            self.modify();
            self.cache[0].bytes[offset % PAGE_BYTES] = byte;
            self.cache[0].dirty = true;
        } else {
            self.write(offset, &[byte]);
        }
    }

    pub fn read(&mut self, offset: usize, out: &mut [u8]) {
        self.flush_history();
        self.read_now(offset, out);
    }

    pub fn write_to<W: io::Write + ?Sized>(
        &mut self,
        start: usize,
        len: usize,
        writer: &mut W,
    ) -> io::Result<()> {
        assert!(start <= self.len && len <= self.len - start);
        self.flush_history();
        self.status()?;
        let mut offset = start;
        let end = start + len;
        while offset < end {
            let page = offset / PAGE_BYTES;
            let within = offset % PAGE_BYTES;
            let count = (end - offset).min(PAGE_BYTES - within);
            if let Some(resident) = self
                .cache
                .iter()
                .chain(self.pending_spill.iter())
                .find(|resident| resident.index == page && resident.holds(within + count))
            {
                writer.write_all(&resident.bytes[within..within + count])?;
            } else {
                let mut buffer = [0; 16 * 1024];
                for done in (0..count).step_by(buffer.len()) {
                    let size = (count - done).min(buffer.len());
                    self.read_now(offset + done, &mut buffer[..size]);
                    self.status()?;
                    writer.write_all(&buffer[..size])?;
                }
            }
            offset += count;
        }
        Ok(())
    }

    fn read_now(&mut self, offset: usize, out: &mut [u8]) {
        if self.history.is_some() {
            self.read_history(offset, out);
            return;
        }
        self.chunks(offset, out.len(), false, |page, start, done, count| {
            out[done..done + count].copy_from_slice(&page.bytes[start..start + count]);
        });
    }

    pub fn write(&mut self, offset: usize, bytes: &[u8]) {
        if !self.defer_literals(offset, bytes) {
            self.write_now(offset, bytes);
        }
    }

    fn write_now(&mut self, offset: usize, bytes: &[u8]) {
        self.chunks(offset, bytes.len(), true, |page, start, done, count| {
            page.bytes[start..start + count].copy_from_slice(&bytes[done..done + count]);
            page.dirty = true;
        });
    }

    pub fn fill(&mut self, offset: usize, len: usize, value: u8) {
        assert!(offset <= self.len && len <= self.len - offset);
        if self.deferring(len) {
            self.history
                .as_mut()
                .expect("batched history")
                .fill(offset, len, value);
        } else {
            self.fill_now(offset, len, value);
        }
    }

    fn fill_now(&mut self, offset: usize, len: usize, value: u8) {
        self.chunks(offset, len, true, |page, start, _, count| {
            page.bytes[start..start + count].fill(value);
            page.dirty = true;
        });
    }

    /// Forward LZ copy. Repeated matches can read bytes just produced.
    pub fn copy_forward(&mut self, source: usize, dest: usize, len: usize) {
        if source == dest || len == 0 || self.failure.is_some() {
            return;
        }
        if self.history.is_some() {
            self.defer_copy(source, dest, len);
        } else {
            self.copy_now(source, dest, len);
        }
    }

    fn copy_now(&mut self, source: usize, dest: usize, len: usize) {
        if self.copy_hot(source, dest, len)
            || (self.history.is_some() && self.copy_from_history(source, dest, len))
        {
            return;
        }
        let period = dest.checked_sub(source).unwrap_or(usize::MAX);
        if len <= 32 && len <= period {
            let mut buffer = [0; 32];
            self.read_now(source, &mut buffer[..len]);
            self.write_now(dest, &buffer[..len]);
            return;
        }
        if period == 1 {
            let mut byte = [0];
            self.read_now(source, &mut byte);
            self.fill_now(dest, len, byte[0]);
            return;
        }
        let mut buffer = [0; 4096];
        let chunk = len.min(period).min(buffer.len());
        self.read_now(source, &mut buffer[..chunk]);
        if period <= chunk {
            let mut filled = chunk;
            let target = (buffer.len() / period * period).min(len);
            while filled < target {
                let n = filled.min(target - filled);
                buffer.copy_within(..n, filled);
                filled += n;
            }
            for offset in (0..len).step_by(target) {
                self.write_now(dest + offset, &buffer[..target.min(len - offset)]);
            }
        } else {
            self.write_now(dest, &buffer[..chunk]);
            for offset in (chunk..len).step_by(chunk) {
                let count = chunk.min(len - offset);
                self.read_now(source + offset, &mut buffer[..count]);
                self.write_now(dest + offset, &buffer[..count]);
            }
        }
    }

    /// Copy a match from a different page straight into the active page.
    /// Only use a single contiguous source region here. The general copy
    /// handles matches spanning pages, fragments or an unhydrated tail.
    fn copy_from_history(&mut self, source: usize, dest: usize, len: usize) -> bool {
        let Some((active, rest)) = self.cache.split_first_mut() else {
            return false;
        };
        let source_page = source / PAGE_BYTES;
        let start = source % PAGE_BYTES;
        let end = start + len;
        let write = dest % PAGE_BYTES;
        if dest / PAGE_BYTES != active.index
            || source_page == active.index
            || end > PAGE_BYTES
            || write + len > PAGE_BYTES
            || write > active.fresh
        {
            return false;
        }
        let resident = self.resident[source_page]
            .map(|hit| &rest[hit - 1])
            .or_else(|| {
                self.pending_spill
                    .as_ref()
                    .filter(|page| page.index == source_page)
            });
        let data = match resident {
            Some(page) if page.holds(end) => Some(&page.bytes[start..end]),
            Some(page) if start < page.fresh => None,
            _ => {
                let index = source / FRAGMENT_BYTES;
                let within = source % FRAGMENT_BYTES;
                self.history
                    .as_ref()
                    .and_then(|history| history.fragment(index))
                    .and_then(|fragment| fragment.get(within..within + len))
            }
        };
        let Some(data) = data else {
            return false;
        };
        active.bytes[write..write + len].copy_from_slice(data);
        self.grow(write + len);
        self.modify();
        self.cache[0].dirty = true;
        true
    }

    /// Apply matches entirely inside the active page without a temporary
    /// buffer or a cache lookup for each half of the copy.
    fn copy_hot(&mut self, source: usize, dest: usize, len: usize) -> bool {
        let Some(page) = self.cache.first_mut() else {
            return false;
        };
        let start = page.index * PAGE_BYTES;
        let end = start + PAGE_BYTES;
        if source < start || dest < start || source + len > end || dest + len > end {
            return false;
        }
        let source = source - start;
        let dest = dest - start;
        let period = dest.checked_sub(source).unwrap_or(usize::MAX);
        let first = len.min(period);
        if source + first > page.fresh || dest > page.fresh {
            return false;
        }
        self.grow(dest + len);
        self.modify();
        let page = &mut self.cache[0];
        page.bytes.copy_within(source..source + first, dest);
        if first == 1 && len > 1 {
            let byte = page.bytes[dest];
            page.bytes[dest + 1..dest + len].fill(byte);
        } else {
            let mut copied = first;
            while copied < len {
                let count = copied.min(len - copied);
                page.bytes.copy_within(dest..dest + count, dest + copied);
                copied += count;
            }
        }
        page.dirty = true;
        true
    }

    fn deferring(&mut self, bytes: usize) -> bool {
        if self.failure.is_some() {
            return false;
        }
        let Some(history) = &self.history else {
            return false;
        };
        if history.operations.is_empty() {
            return false;
        }
        if history.pending_bytes + bytes > BATCH_BYTES || history.operations.len() >= 32_768 {
            self.flush_history();
            return false;
        }
        true
    }

    fn defer_literals(&mut self, offset: usize, bytes: &[u8]) -> bool {
        assert!(offset <= self.len && bytes.len() <= self.len - offset);
        if self.deferring(bytes.len()) {
            self.history
                .as_mut()
                .expect("batched history")
                .write(offset, bytes);
            return true;
        }
        false
    }

    fn defer_copy(&mut self, source: usize, dest: usize, len: usize) {
        assert!(source <= self.len && dest <= self.len && len <= self.len - dest);
        let source_len = dest
            .checked_sub(source)
            .map_or(len, |period| len.min(period));
        assert!(source_len <= self.len - source);
        let deferring = self.deferring(len);
        if self.failure.is_some() || (!deferring && self.copy_hot(source, dest, len)) {
            return;
        }
        let fragments = source / FRAGMENT_BYTES..(source + source_len).div_ceil(FRAGMENT_BYTES);
        if len > PAGE_BYTES || fragments.len() > MAX_FRAGMENTS {
            self.flush_history();
            if self.failure.is_none() {
                self.copy_now(source, dest, len);
            }
            return;
        }

        let history = self.history.as_ref().expect("batched history");
        // Every fragment this copy adds ends up either read or pinned. Keep
        // their sum within one request, because copying a resident fragment
        // can recycle the cache slot of one counted as cached.
        if history.queued_count() + fragments.len() > MAX_FRAGMENTS {
            let added = fragments
                .clone()
                .filter(|&index| !history.queued(index))
                .filter(|&index| !matches!(self.source(index), Source::Resident))
                .count();
            if history.queued_count() + added > MAX_FRAGMENTS {
                self.flush_history();
                if self.failure.is_some() {
                    return;
                }
            }
        }
        for index in fragments {
            if self
                .history
                .as_ref()
                .expect("batched history")
                .queued(index)
            {
                continue;
            }
            let source = self.source(index);
            let history = self.history.as_mut().expect("batched history");
            match source {
                Source::Fetch => {
                    history.queue_read(index);
                }
                // A later fetch in this batch must not recycle its slot.
                Source::Cached => {
                    history.pin(index);
                }
                Source::Copy => {
                    let start = index * FRAGMENT_BYTES % PAGE_BYTES;
                    let page = index * FRAGMENT_BYTES / PAGE_BYTES;
                    let resident = match self.resident[page] {
                        Some(hit) => &mut self.cache[hit],
                        None => self.pending_spill.as_mut().expect("resident page"),
                    };
                    resident.shared = true;
                    let history = self.history.as_mut().expect("batched history");
                    history.remember(
                        index,
                        Cow::Borrowed(&resident.bytes[start..start + FRAGMENT_BYTES]),
                    );
                    history.pin(index);
                }
                Source::Resident => {}
            }
        }
        let history = self.history.as_mut().expect("batched history");
        history.pending_bytes += len;
        history
            .operations
            .push(Operation::Copy { source, dest, len });
    }

    /// Where a deferred copy will find a fragment when the batch is applied.
    /// Applying a batch loads at most `BATCH_PAGES` pages, so it can evict
    /// that many least recently used pages and the queued spill.
    fn source(&self, index: usize) -> Source {
        let page = index * FRAGMENT_BYTES / PAGE_BYTES;
        let within = index * FRAGMENT_BYTES % PAGE_BYTES;
        let end = within + FRAGMENT_BYTES;
        let resident = self.resident[page].filter(|&hit| self.cache[hit].holds(end));
        if resident.is_some_and(|hit| hit < self.capacity.saturating_sub(BATCH_PAGES)) {
            return Source::Resident;
        }
        let history = self.history.as_ref().expect("batched history");
        if history.fragment(index).is_some() {
            Source::Cached
        } else if resident.is_some()
            || self
                .pending_spill
                .as_ref()
                .is_some_and(|entry| entry.index == page && entry.holds(end))
        {
            Source::Copy
        } else if self.written[page] {
            Source::Fetch
        } else {
            // Never-written history reads as zeroes.
            Source::Resident
        }
    }

    fn flush_history(&mut self) {
        let Some(history) = &mut self.history else {
            return;
        };
        if history.operations.is_empty() || self.failure.is_some() {
            return;
        }
        let mut reads = std::mem::take(&mut history.reads);
        reads.sort_unstable();
        let mut operations = std::mem::take(&mut history.operations);
        let mut literals = std::mem::take(&mut history.literals);
        history.pending_bytes = 0;
        if let Err(error) = self.fetch_fragments(&reads) {
            self.failure = Some(error);
            self.history
                .as_mut()
                .expect("batched history")
                .clear_queue(reads);
            return;
        }

        for operation in operations.drain(..) {
            if self.failure.is_some() {
                break;
            }
            match operation {
                Operation::Literals { offset, start, len } => {
                    self.write_now(offset, &literals[start..start + len])
                }
                Operation::Fill { offset, len, value } => self.fill_now(offset, len, value),
                Operation::Copy { source, dest, len } => self.copy_now(source, dest, len),
            }
        }
        literals.clear();
        let history = self.history.as_mut().expect("batched history");
        history.clear_queue(reads);
        history.operations = operations;
        history.literals = literals;
    }

    fn fetch_fragments(&mut self, indices: &[usize]) -> io::Result<()> {
        if indices.is_empty() {
            return Ok(());
        }
        let buffers = self.store.read_fragments(indices)?;
        if buffers.iter().map(Vec::len).sum::<usize>() != indices.len() * FRAGMENT_BYTES
            || buffers
                .iter()
                .any(|buffer| !buffer.len().is_multiple_of(FRAGMENT_BYTES))
        {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short dictionary fragment",
            ));
        }
        let history = self.history.as_mut().expect("batched history");
        let mut indices = indices.iter().copied();
        for buffer in buffers {
            if buffer.len() == FRAGMENT_BYTES {
                history.remember(indices.next().expect("fragment index"), Cow::Owned(buffer));
                continue;
            }
            for bytes in buffer.as_chunks::<FRAGMENT_BYTES>().0 {
                history.remember(
                    indices.next().expect("fragment index"),
                    Cow::Borrowed(bytes),
                );
            }
        }
        Ok(())
    }

    fn read_history(&mut self, offset: usize, out: &mut [u8]) {
        assert!(offset <= self.len && out.len() <= self.len - offset);
        let mut done = 0;
        while done < out.len() && self.failure.is_none() {
            let position = offset + done;
            let page = position / PAGE_BYTES;
            let within = position % PAGE_BYTES;
            let count = (out.len() - done).min(PAGE_BYTES - within);
            if let Some(hit) = self.resident[page].filter(|&hit| within < self.cache[hit].fresh) {
                let count = count.min(self.cache[hit].fresh - within);
                out[done..done + count]
                    .copy_from_slice(&self.cache[hit].bytes[within..within + count]);
                done += count;
                continue;
            }
            if let Some(spill) = self
                .pending_spill
                .as_ref()
                .filter(|spill| spill.index == page)
            {
                out[done..done + count].copy_from_slice(&spill.bytes[within..within + count]);
                done += count;
                continue;
            }
            if !self.written[page] {
                out[done..done + count].fill(0);
                done += count;
                continue;
            }
            let index = position / FRAGMENT_BYTES;
            let within = position % FRAGMENT_BYTES;
            let count = count.min(FRAGMENT_BYTES - within);
            if let Some(fragment) = self
                .history
                .as_ref()
                .and_then(|history| history.fragment(index))
            {
                out[done..done + count].copy_from_slice(&fragment[within..within + count]);
                done += count;
                continue;
            }
            // Fetch the rest of a cold read in the same request.
            let last = (offset + out.len()).div_ceil(FRAGMENT_BYTES);
            let indices: Vec<_> = std::iter::once(index)
                .chain(
                    (index + 1..last)
                        .filter(|&next| matches!(self.source(next), Source::Fetch))
                        .take(MAX_FRAGMENTS - 1),
                )
                .collect();
            if let Err(error) = self.fetch_fragments(&indices) {
                self.failure = Some(error);
                return;
            }
            let fragment = self
                .history
                .as_ref()
                .and_then(|history| history.fragment(index))
                .expect("fragment fetched");
            out[done..done + count].copy_from_slice(&fragment[within..within + count]);
            done += count;
        }
    }

    pub fn reset(&mut self) {
        self.cache.clear();
        self.resident.fill(None);
        self.pending_spill = None;
        self.written.fill(false);
        if let Some(history) = &mut self.history {
            history.clear();
        }
    }
}

fn short_page() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "short dictionary page")
}

/// Fill the stored tail of a partially rewritten page, copying whichever of
/// the new head or the stored tail is smaller.
fn merge_tail(store: &mut dyn PageStore, page: &mut Page) -> io::Result<()> {
    let mut stored = store.read_owned(page.index, None)?;
    if stored.len() != PAGE_BYTES {
        return Err(short_page());
    }
    if page.fresh <= PAGE_BYTES / 2 {
        stored[..page.fresh].copy_from_slice(&page.bytes[..page.fresh]);
        page.bytes = stored;
    } else {
        page.bytes[page.fresh..].copy_from_slice(&stored[page.fresh..]);
    }
    page.fresh = PAGE_BYTES;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct SparsePages(BTreeMap<usize, u8>);

    impl PageStore for SparsePages {
        fn read(&mut self, page: usize, destination: &mut [u8]) -> io::Result<()> {
            destination.fill(0);
            destination[PAGE_BYTES - 1] = *self.0.get(&page).expect("previously evicted page");
            Ok(())
        }

        fn write(&mut self, page: usize, bytes: &[u8]) -> io::Result<()> {
            self.0.insert(page, bytes[PAGE_BYTES - 1]);
            Ok(())
        }
    }

    #[test]
    fn simulates_fifty_gib_of_history_addresses_with_a_bounded_cache() {
        const PAGES: usize = MAX_WINDOW_BYTES / PAGE_BYTES;
        let mut window = PagedWindow::new(MAX_WINDOW_BYTES, Box::<SparsePages>::default()).unwrap();
        for step in 0..PAGES * 50 {
            let page = step % PAGES;
            let position = (page + 1) * PAGE_BYTES - 1;
            if step >= PAGES {
                assert_eq!(window.byte(position), pattern(step - PAGES));
            }
            window.put(position, pattern(step));
            assert!(window.cache.len() <= CACHE_PAGES);
        }
        assert_eq!(window.byte(MAX_WINDOW_BYTES - 1), pattern(PAGES * 50 - 1));
        assert!(window.status().is_ok());
    }

    fn pattern(step: usize) -> u8 {
        (step ^ (step >> 9)) as u8
    }

    #[test]
    fn overlapping_match_crosses_a_page_boundary() {
        let mut window = PagedWindow::new(PAGE_BYTES * 2, Box::<SparsePages>::default()).unwrap();
        window.write(PAGE_BYTES - 4, b"abc");
        window.copy_forward(PAGE_BYTES - 4, PAGE_BYTES - 1, 9000);
        let mut output = vec![0; 9003];
        window.read(PAGE_BYTES - 4, &mut output);
        assert!(output
            .as_chunks::<3>()
            .0
            .iter()
            .all(|chunk| chunk == b"abc"));
    }

    #[test]
    fn batched_history_keeps_dirty_evictions_readable() {
        let pages = CACHE_PAGES + 4;
        let mut window = PagedWindow::new(PAGE_BYTES * pages, Box::<SparsePages>::default())
            .unwrap()
            .with_batched_history();
        for page in 0..=CACHE_PAGES {
            window.put((page + 1) * PAGE_BYTES - 1, page as u8 + 1);
        }
        assert_eq!(window.byte(PAGE_BYTES - 1), 1);
        window.put(PAGE_BYTES - 1, 42);
        for page in CACHE_PAGES + 1..pages {
            window.put((page + 1) * PAGE_BYTES - 1, page as u8 + 1);
        }
        assert_eq!(window.byte(PAGE_BYTES - 1), 42);
        assert!(window.status().is_ok());
    }

    #[test]
    fn batched_history_copies_repeated_matches_inside_the_active_page() {
        let mut window = PagedWindow::new(PAGE_BYTES, Box::<SparsePages>::default())
            .unwrap()
            .with_batched_history();
        window.write(0, b"abc");
        window.copy_forward(0, 3, 10);
        window.copy_forward(12, 13, 4);
        assert!(window.history.as_ref().unwrap().operations.is_empty());
        let mut bytes = [0; 17];
        window.read(0, &mut bytes);
        assert_eq!(&bytes, b"abcabcabcabcaaaaa");
    }

    #[derive(Default)]
    struct FullPages {
        pages: BTreeMap<usize, Vec<u8>>,
        reads: Arc<std::sync::atomic::AtomicUsize>,
        fragment_reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl PageStore for FullPages {
        fn read(&mut self, page: usize, out: &mut [u8]) -> io::Result<()> {
            self.reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            out.copy_from_slice(&self.pages[&page]);
            Ok(())
        }

        fn write(&mut self, page: usize, bytes: &[u8]) -> io::Result<()> {
            self.pages.insert(page, bytes.to_vec());
            Ok(())
        }

        fn read_fragments(&mut self, indices: &[usize]) -> io::Result<Vec<Vec<u8>>> {
            assert!(indices.len() <= MAX_FRAGMENTS);
            self.fragment_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(indices
                .iter()
                .map(|index| {
                    let offset = index * FRAGMENT_BYTES;
                    self.pages[&(offset / PAGE_BYTES)][offset % PAGE_BYTES..][..FRAGMENT_BYTES]
                        .to_vec()
                })
                .collect())
        }
    }

    fn lap(window: &mut PagedWindow, pages: usize, value: u8) {
        for page in 0..pages {
            let bytes = vec![value.wrapping_add(page as u8); PAGE_BYTES];
            window.write(page * PAGE_BYTES, &bytes);
        }
    }

    #[test]
    fn wrapping_into_history_defers_reading_the_old_tail() {
        for batched in [false, true] {
            let store = FullPages::default();
            let reads = store.reads.clone();
            let pages = CACHE_PAGES + 2;
            let mut window = PagedWindow::new(PAGE_BYTES * pages, Box::new(store)).unwrap();
            if batched {
                window = window.with_batched_history();
            }
            lap(&mut window, pages, 1);
            // The second lap overwrites each page from its start.
            window.write(0, b"new");
            window.write(3, b"er");
            assert_eq!(reads.load(std::sync::atomic::Ordering::Relaxed), 0);
            let mut head = [0; 6];
            window.read(0, &mut head);
            assert_eq!(&head, b"newer\x01");
            // A match from the old tail still sees the previous lap.
            window.copy_forward(PAGE_BYTES - 2, 5, 2);
            assert_eq!(window.byte(5), 1);
            assert_eq!(window.byte(PAGE_BYTES - 1), 1);
            let written = window.checkpoint().unwrap();
            assert!(written.iter().all(|&page| page));
            lap(&mut window, pages, 7);
            window.checkpoint().unwrap();
            let mut out = [0; 2];
            window.read(PAGE_BYTES - 1, &mut out);
            assert_eq!(out, [7, 8]);
            assert!(window.status().is_ok());
        }
    }

    #[test]
    fn batched_copies_from_evicted_pages_need_no_single_reads() {
        use std::sync::atomic::Ordering;

        let store = FullPages::default();
        let batches = store.fragment_reads.clone();
        let reads = store.reads.clone();
        let pages = CACHE_PAGES * 3;
        let mut window = PagedWindow::new(PAGE_BYTES * pages, Box::new(store))
            .unwrap()
            .with_batched_history();
        lap(&mut window, pages, 0);
        let before = batches.load(Ordering::Relaxed);
        // Copy from every page while writing two more pages of history, so
        // applying the batch evicts the least recently used page and spills
        // the queued page.
        let mut dest = 0;
        for source in 0..pages {
            window.copy_forward(source * PAGE_BYTES + 7, dest, 1);
            dest += 1;
        }
        window.write(dest, &vec![0xAA; PAGE_BYTES + 3]);
        let mut out = vec![0; pages];
        window.read(0, &mut out);
        let expected: Vec<_> = (0..pages).map(|page| page as u8).collect();
        assert_eq!(out, expected);
        assert_eq!(batches.load(Ordering::Relaxed) - before, 1);
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert!(window.status().is_ok());
    }

    /// Replays a decoder's sequential history writes and long matches against
    /// a flat buffer over several laps of a small window.
    #[test]
    fn batched_history_matches_a_flat_window() {
        let pages = CACHE_PAGES * 2 + 3;
        let len = pages * PAGE_BYTES;
        for (seed, batched) in [(1, true), (2, true), (3, true), (4, false)] {
            let mut window = PagedWindow::new(len, Box::<FullPages>::default())
                .unwrap()
                .with_cache_pages(CACHE_PAGES * (1 + seed as usize % 2));
            if batched {
                window = window.with_batched_history();
            }
            let mut flat = vec![0u8; len];
            let mut state = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(seed);
            let mut next = |bound: usize| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state % bound as u64) as usize
            };
            let mut head = 0;
            let mut total = 0usize;
            while total < len * 3 {
                let kind = next(8);
                let run = 1 + next(if kind == 0 { 40_000 } else { 300 });
                let run = run.min(len - head);
                if kind < 3 || total < PAGE_BYTES {
                    let bytes: Vec<u8> = (0..run).map(|_| next(256) as u8).collect();
                    window.write(head, &bytes);
                    flat[head..head + run].copy_from_slice(&bytes);
                } else {
                    let limit = total.min(len - 1);
                    let distance = 1 + match kind {
                        3 => next(64),
                        4 => next(PAGE_BYTES * 3),
                        _ => next(limit),
                    }
                    .min(limit - 1);
                    let source = (head + len - distance) % len;
                    let run = run.min(len - source);
                    window.copy_forward(source, head, run);
                    for i in 0..run {
                        flat[head + i] = flat[(source + i) % len];
                    }
                }
                head = (head + run) % len;
                total += run;
                if next(64) == 0 {
                    let at = next(len - 64);
                    let mut out = [0; 64];
                    window.read(at, &mut out);
                    assert_eq!(&out[..], &flat[at..at + 64], "read at {at}");
                }
                if next(512) == 0 {
                    window.checkpoint().unwrap();
                }
                // Rewrite older history too, which a decoder never does.
                if next(32) == 0 {
                    let at = next(total.min(len));
                    let byte = next(256) as u8;
                    window.put(at, byte);
                    flat[at] = byte;
                }
            }
            let mut out = vec![0; len];
            window.read(0, &mut out);
            assert!(out == flat, "batched={batched}");
            assert!(window.status().is_ok());
        }
    }

    #[test]
    fn wrapping_keeps_fragments_of_the_old_tail() {
        use std::sync::atomic::Ordering;

        let store = FullPages::default();
        let batches = store.fragment_reads.clone();
        let pages = CACHE_PAGES * 2;
        let len = pages * PAGE_BYTES;
        let mut window = PagedWindow::new(len, Box::new(store))
            .unwrap()
            .with_batched_history();
        lap(&mut window, pages, 1);
        window.checkpoint().unwrap();
        // Queue a write that wraps into page 0, then a match from the old
        // tail of page 0.
        // A match from another resident page starts the batch.
        window.copy_forward(len - 3 * PAGE_BYTES, len - 16, 8);
        window.write(len - 8, &[7; 8]);
        window.write(0, &[9; 8]);
        window.copy_forward(PAGE_BYTES - 100, 8, 50);
        let mut out = [0; 58];
        window.read(0, &mut out);
        assert_eq!(out[..8], [9; 8]);
        assert_eq!(out[8..], [1; 50]);
        assert_eq!(batches.load(Ordering::Relaxed), 1);
        assert!(window.status().is_ok());
    }

    #[test]
    fn a_cold_read_fetches_its_fragments_together() {
        use std::sync::atomic::Ordering;

        let store = FullPages::default();
        let batches = store.fragment_reads.clone();
        let pages = CACHE_PAGES * 3;
        let mut window = PagedWindow::new(PAGE_BYTES * pages, Box::new(store))
            .unwrap()
            .with_batched_history();
        lap(&mut window, pages, 1);
        window.checkpoint().unwrap();
        let mut out = vec![0; 1024 * 1024];
        window.read(PAGE_BYTES / 2, &mut out);
        assert!(out.iter().all(|&byte| byte == 1));
        assert_eq!(batches.load(Ordering::Relaxed), 1);
        assert!(window.status().is_ok());
    }

    #[test]
    fn rewriting_a_page_drops_fragments_copied_from_it() {
        let pages = CACHE_PAGES * 3;
        let mut window = PagedWindow::new(PAGE_BYTES * pages, Box::<FullPages>::default())
            .unwrap()
            .with_batched_history();
        lap(&mut window, CACHE_PAGES, 1);
        window.checkpoint().unwrap();
        // The batch copies a fragment from the least recently used page.
        let dest = (CACHE_PAGES - 1) * PAGE_BYTES + 12;
        window.copy_forward(7, dest, 1);
        assert_eq!(window.byte(dest), 1);
        window.put(7, 99);
        for page in CACHE_PAGES..pages {
            window.put(page * PAGE_BYTES, 0xAA);
        }
        assert_eq!(window.byte(7), 99);
        assert!(window.status().is_ok());
    }

    struct LostPages;
    impl PageStore for LostPages {
        fn read(&mut self, _: usize, _: &mut [u8]) -> io::Result<()> {
            Err(io::Error::other("page lost"))
        }

        fn read_fragments(&mut self, _: &[usize]) -> io::Result<Vec<Vec<u8>>> {
            Err(io::Error::other("page lost"))
        }

        fn write(&mut self, _: usize, _: &[u8]) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn unavailable_page_is_a_sticky_error() {
        let mut window = PagedWindow::new(MAX_WINDOW_BYTES, Box::new(LostPages)).unwrap();
        for page in 0..=CACHE_PAGES {
            window.put(page * PAGE_BYTES, 42);
        }
        assert!(window.status().is_ok());
        window.byte(0);
        assert!(window.status().is_err());
        window.reset();
        assert!(window.status().is_err());
    }

    #[test]
    fn failed_fragment_read_discards_deferred_work() {
        let mut window = PagedWindow::new(PAGE_BYTES * 2, Box::new(LostPages))
            .unwrap()
            .with_batched_history();
        window.restore(vec![true, false]).unwrap();
        window.copy_forward(0, PAGE_BYTES, 1);
        window.fill(PAGE_BYTES, PAGE_BYTES, 0);
        assert_eq!(window.history.as_ref().unwrap().queued_count(), 1);

        // The next copy flushes the existing batch and the backend read fails.
        window.copy_forward(0, PAGE_BYTES, PAGE_BYTES);
        assert_eq!(window.status().unwrap_err().to_string(), "page lost");
        assert!(!window.history.as_ref().unwrap().queued(0));

        window.put(PAGE_BYTES, 1);
        window.write(PAGE_BYTES, &[2]);
        window.fill(PAGE_BYTES, 3, 0);
        let history = window.history.as_ref().unwrap();
        assert_eq!(history.queued_count(), 0);
        assert!(history.operations.is_empty());
    }

    #[test]
    fn batches_cold_matches_and_reads_overwritten_history() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct FragmentPages {
            pages: BTreeMap<usize, u8>,
            batches: Arc<AtomicUsize>,
        }

        impl PageStore for FragmentPages {
            fn read(&mut self, page: usize, out: &mut [u8]) -> io::Result<()> {
                out.fill(0);
                out[0] = self.pages[&page];
                Ok(())
            }

            fn write(&mut self, page: usize, data: &[u8]) -> io::Result<()> {
                self.pages.insert(page, data[0]);
                Ok(())
            }

            fn read_fragments(&mut self, indices: &[usize]) -> io::Result<Vec<Vec<u8>>> {
                self.batches.fetch_add(1, Ordering::Relaxed);
                let mut packed = vec![0; indices.len() * FRAGMENT_BYTES];
                let (fragments, _) = packed.as_chunks_mut::<FRAGMENT_BYTES>();
                for (&index, fragment) in indices.iter().zip(fragments) {
                    let offset = index * FRAGMENT_BYTES;
                    if offset.is_multiple_of(PAGE_BYTES) {
                        fragment[0] = self.pages[&(offset / PAGE_BYTES)];
                    }
                }
                Ok(vec![packed])
            }
        }

        let batches = Arc::new(AtomicUsize::new(0));
        let written = CACHE_PAGES + 2;
        let mut window = PagedWindow::new(
            PAGE_BYTES * (written + 2),
            Box::new(FragmentPages {
                pages: BTreeMap::new(),
                batches: batches.clone(),
            }),
        )
        .unwrap()
        .with_batched_history();
        for page in 0..written {
            window.put(page * PAGE_BYTES, page as u8 + 1);
        }

        let dest = written * PAGE_BYTES;
        window.copy_forward(0, dest, 1);
        window.copy_forward(PAGE_BYTES, dest + 1, 1);
        window.put(dest + 2, 42);
        window.copy_forward(dest, dest + 3, 6);
        let mut out = [0; 9];
        window.read(dest, &mut out);
        assert_eq!(out, [1, 2, 42, 1, 2, 42, 1, 2, 42]);
        assert_eq!(batches.load(Ordering::Relaxed), 1);

        window.put(0, 9);
        for page in 2..written {
            window.put(page * PAGE_BYTES, 0);
        }
        window.copy_forward(0, dest, 1);
        assert_eq!(window.byte(dest), 9);
        assert_eq!(batches.load(Ordering::Relaxed), 2);
        assert!(window.status().is_ok());
    }
}

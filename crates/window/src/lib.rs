//! Bounded write-back cache for a decoder's logical history window.

use std::{io, sync::Arc};

mod history;

use history::{History, Operation};

pub use history::{FRAGMENT_BYTES, MAX_FRAGMENTS};

pub const PAGE_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_WINDOW_BYTES: usize = 1024 * 1024 * 1024;
const CACHE_PAGES: usize = 4;
pub const CACHE_BYTES: usize = CACHE_PAGES * PAGE_BYTES;

/// A fresh store belongs to exactly one decoder window.
pub trait PageStore: Send {
    /// Replace all bytes in a previously written page.
    fn read(&mut self, page: usize, destination: &mut [u8]) -> io::Result<()>;
    fn write(&mut self, page: usize, bytes: &[u8]) -> io::Result<()>;

    fn write_pair(&mut self, first: (usize, &[u8]), second: (usize, &[u8])) -> io::Result<()> {
        self.write(first.0, first.1)?;
        self.write(second.0, second.1)
    }

    /// Return the requested, aligned history fragments in the supplied order.
    fn read_fragments(&mut self, _: &[usize]) -> io::Result<Vec<Vec<u8>>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "batched history",
        ))
    }
}

pub type WindowFactory = Arc<dyn Fn(usize) -> io::Result<PagedWindow> + Send + Sync>;

struct Page {
    index: usize,
    dirty: bool,
    bytes: Vec<u8>,
}

pub struct PagedWindow {
    len: usize,
    store: Box<dyn PageStore>,
    // The most recently accessed page stays at index zero.
    cache: Vec<Page>,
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
            pending_spill: None,
            written: vec![false; len.div_ceil(PAGE_BYTES)],
            failure: None,
            history: None,
        })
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

    fn load(&mut self, index: usize) -> io::Result<()> {
        if self.cache.first().is_some_and(|page| page.index == index) {
            return Ok(());
        }
        if let Some(hit) = self.cache.iter().position(|page| page.index == index) {
            self.cache[..=hit].rotate_right(1);
            return Ok(());
        }
        let queued = self.pending_spill.take_if(|page| page.index == index);
        let spare = if self.cache.len() == CACHE_PAGES {
            let page = self.cache.pop().expect("full page cache");
            if page.dirty {
                self.spill(page)?
            } else {
                Some(page.bytes)
            }
        } else {
            None
        };
        if let Some(page) = queued {
            self.cache.insert(0, page);
            return Ok(());
        }
        let mut bytes = spare.unwrap_or_else(|| vec![0; PAGE_BYTES]);
        if self.written[index] {
            self.store.read(index, &mut bytes)?;
        } else {
            bytes.fill(0);
        }
        self.cache.insert(
            0,
            Page {
                index,
                bytes,
                dirty: false,
            },
        );
        Ok(())
    }

    fn spill(&mut self, page: Page) -> io::Result<Option<Vec<u8>>> {
        if let Some(history) = &mut self.history {
            history.invalidate_page(page.index);
            let Some(first) = self.pending_spill.take() else {
                self.pending_spill = Some(page);
                return Ok(None);
            };
            self.store
                .write_pair((first.index, &first.bytes), (page.index, &page.bytes))?;
            self.written[first.index] = true;
        } else {
            self.store.write(page.index, &page.bytes)?;
        }
        self.written[page.index] = true;
        Ok(Some(page.bytes))
    }

    fn chunks(
        &mut self,
        start: usize,
        len: usize,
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
            if let Err(error) = self.load(offset / PAGE_BYTES) {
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
            .is_some_and(|cached| cached.index == page)
        {
            return self.cache[0].bytes[offset % PAGE_BYTES];
        }
        let mut value = [0];
        self.read(offset, &mut value);
        value[0]
    }

    pub fn put(&mut self, offset: usize, byte: u8) {
        assert!(offset < self.len);
        if self.defer_literals(offset, &[byte]) {
            return;
        }
        let page = offset / PAGE_BYTES;
        if self
            .cache
            .first()
            .is_some_and(|cached| cached.index == page)
        {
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
                .find(|resident| resident.index == page)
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
        self.chunks(offset, out.len(), |page, start, done, count| {
            out[done..done + count].copy_from_slice(&page.bytes[start..start + count]);
        });
    }

    pub fn write(&mut self, offset: usize, bytes: &[u8]) {
        if !self.defer_literals(offset, bytes) {
            self.write_now(offset, bytes);
        }
    }

    fn write_now(&mut self, offset: usize, bytes: &[u8]) {
        self.chunks(offset, bytes.len(), |page, start, done, count| {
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
        self.chunks(offset, len, |page, start, _, count| {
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
        if self.copy_hot(source, dest, len) {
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
        let Some(history) = &self.history else {
            return false;
        };
        if history.operations.is_empty() {
            return false;
        }
        if history.pending_bytes + bytes > PAGE_BYTES || history.operations.len() >= 32_768 {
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
        if !self.deferring(len) && self.failure.is_none() && self.copy_hot(source, dest, len) {
            return;
        }
        let fragments = source / FRAGMENT_BYTES..(source + source_len).div_ceil(FRAGMENT_BYTES);
        if len > PAGE_BYTES || fragments.len() > MAX_FRAGMENTS {
            self.flush_history();
            self.copy_now(source, dest, len);
            return;
        }

        let history = self.history.as_ref().expect("batched history");
        if history.reads.len() + fragments.len() > MAX_FRAGMENTS
            && history.reads.len()
                + fragments
                    .clone()
                    .filter(|&index| {
                        Self::needs_fragment(
                            &self.cache,
                            self.pending_spill.as_ref(),
                            &self.written,
                            index,
                            history,
                        ) && !history.reads.contains(&index)
                    })
                    .count()
                > MAX_FRAGMENTS
        {
            self.flush_history();
        }
        let history = self.history.as_mut().expect("batched history");
        for index in fragments {
            if Self::needs_fragment(
                &self.cache,
                self.pending_spill.as_ref(),
                &self.written,
                index,
                history,
            ) {
                history.reads.insert(index);
            }
        }
        history.pending_bytes += len;
        history
            .operations
            .push(Operation::Copy { source, dest, len });
    }

    fn needs_fragment(
        cache: &[Page],
        pending: Option<&Page>,
        written: &[bool],
        index: usize,
        history: &History,
    ) -> bool {
        let page = index * FRAGMENT_BYTES / PAGE_BYTES;
        written[page]
            && !cache.iter().any(|resident| resident.index == page)
            && !pending.is_some_and(|resident| resident.index == page)
            && history.fragment(index).is_none()
    }

    fn flush_history(&mut self) {
        let Some(history) = &mut self.history else {
            return;
        };
        if history.operations.is_empty() || self.failure.is_some() {
            return;
        }
        let reads: Vec<_> = std::mem::take(&mut history.reads).into_iter().collect();
        let mut operations = std::mem::take(&mut history.operations);
        let mut literals = std::mem::take(&mut history.literals);
        history.pending_bytes = 0;
        if let Err(error) = self.fetch_fragments(&reads) {
            self.failure = Some(error);
            return;
        }

        for operation in operations.drain(..) {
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
        history.operations = operations;
        history.literals = literals;
    }

    fn fetch_fragments(&mut self, indices: &[usize]) -> io::Result<()> {
        if indices.is_empty() {
            return Ok(());
        }
        let bytes = self.store.read_fragments(indices)?;
        if bytes.len() != indices.len() || bytes.iter().any(|piece| piece.len() != FRAGMENT_BYTES) {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short dictionary fragment",
            ));
        }
        let history = self.history.as_mut().expect("batched history");
        for (&index, bytes) in indices.iter().zip(bytes) {
            history.remember(index, bytes);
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
            if let Some(hit) = self.cache.iter().position(|entry| entry.index == page) {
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
            if let Err(error) = self.fetch_fragments(&[index]) {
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
        self.pending_spill = None;
        self.written.fill(false);
        if let Some(history) = &mut self.history {
            history.clear();
        }
    }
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
        let mut window = PagedWindow::new(PAGE_BYTES * 8, Box::<SparsePages>::default())
            .unwrap()
            .with_batched_history();
        for page in 0..=CACHE_PAGES {
            window.put((page + 1) * PAGE_BYTES - 1, page as u8 + 1);
        }
        assert_eq!(window.byte(PAGE_BYTES - 1), 1);
        window.put(PAGE_BYTES - 1, 42);
        for page in 5..8 {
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

    #[test]
    fn unavailable_page_is_a_sticky_error() {
        struct LostPages;
        impl PageStore for LostPages {
            fn read(&mut self, _: usize, _: &mut [u8]) -> io::Result<()> {
                Err(io::Error::other("page lost"))
            }

            fn write(&mut self, _: usize, _: &[u8]) -> io::Result<()> {
                Ok(())
            }
        }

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
                Ok(indices
                    .iter()
                    .map(|index| {
                        let offset = index * FRAGMENT_BYTES;
                        let mut fragment = vec![0; FRAGMENT_BYTES];
                        if offset.is_multiple_of(PAGE_BYTES) {
                            fragment[0] = self.pages[&(offset / PAGE_BYTES)];
                        }
                        fragment
                    })
                    .collect())
            }
        }

        let batches = Arc::new(AtomicUsize::new(0));
        let mut window = PagedWindow::new(
            PAGE_BYTES * 8,
            Box::new(FragmentPages {
                pages: BTreeMap::new(),
                batches: batches.clone(),
            }),
        )
        .unwrap()
        .with_batched_history();
        for page in 0..6 {
            window.put(page * PAGE_BYTES, page as u8 + 1);
        }

        let dest = 6 * PAGE_BYTES;
        window.copy_forward(0, dest, 1);
        window.copy_forward(PAGE_BYTES, dest + 1, 1);
        window.put(dest + 2, 42);
        window.copy_forward(dest, dest + 3, 6);
        let mut out = [0; 9];
        window.read(dest, &mut out);
        assert_eq!(out, [1, 2, 42, 1, 2, 42, 1, 2, 42]);
        assert_eq!(batches.load(Ordering::Relaxed), 1);

        window.put(0, 9);
        for page in 2..6 {
            window.put(page * PAGE_BYTES, 0);
        }
        window.copy_forward(0, dest, 1);
        assert_eq!(window.byte(dest), 9);
        assert_eq!(batches.load(Ordering::Relaxed), 2);
        assert!(window.status().is_ok());
    }
}

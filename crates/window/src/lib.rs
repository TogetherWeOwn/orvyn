//! Bounded write-back cache for a decoder's logical history window.

use std::{io, sync::Arc};

pub const PAGE_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_WINDOW_BYTES: usize = 1024 * 1024 * 1024;
const CACHE_PAGES: usize = 4;
pub const CACHE_BYTES: usize = CACHE_PAGES * PAGE_BYTES;

/// A fresh store belongs to exactly one decoder window.
pub trait PageStore: Send {
    /// Replace all bytes in a previously written page.
    fn read(&mut self, page: usize, destination: &mut [u8]) -> io::Result<()>;
    fn write(&mut self, page: usize, bytes: &[u8]) -> io::Result<()>;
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
    written: Vec<bool>,
    failure: Option<io::Error>,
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
            written: vec![false; len.div_ceil(PAGE_BYTES)],
            failure: None,
        })
    }

    pub fn status(&self) -> io::Result<()> {
        match &self.failure {
            Some(error) => Err(io::Error::new(error.kind(), error.to_string())),
            None => Ok(()),
        }
    }

    fn load(&mut self, index: usize) -> io::Result<()> {
        if let Some(hit) = self.cache.iter().position(|page| page.index == index) {
            self.cache[..=hit].rotate_right(1);
            return Ok(());
        }
        let mut bytes = if self.cache.len() == CACHE_PAGES {
            let page = self.cache.pop().expect("full page cache");
            if page.dirty {
                self.store.write(page.index, &page.bytes)?;
                self.written[page.index] = true;
            }
            page.bytes
        } else {
            vec![0; PAGE_BYTES]
        };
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
        self.chunks(offset, out.len(), |page, start, done, count| {
            out[done..done + count].copy_from_slice(&page.bytes[start..start + count]);
        });
    }

    pub fn write(&mut self, offset: usize, bytes: &[u8]) {
        self.chunks(offset, bytes.len(), |page, start, done, count| {
            page.bytes[start..start + count].copy_from_slice(&bytes[done..done + count]);
            page.dirty = true;
        });
    }

    pub fn fill(&mut self, offset: usize, len: usize, value: u8) {
        self.chunks(offset, len, |page, start, _, count| {
            page.bytes[start..start + count].fill(value);
            page.dirty = true;
        });
    }

    /// Forward LZ copy. Repeated matches can read bytes just produced.
    pub fn copy_forward(&mut self, source: usize, dest: usize, len: usize) {
        if source == dest || len == 0 {
            return;
        }
        let period = dest.checked_sub(source).unwrap_or(usize::MAX);
        if period == 1 {
            let byte = self.byte(source);
            self.fill(dest, len, byte);
            return;
        }
        let mut buffer = [0; 4096];
        let chunk = len.min(period).min(buffer.len());
        self.read(source, &mut buffer[..chunk]);
        if period <= chunk {
            let mut filled = chunk;
            let target = (buffer.len() / period * period).min(len);
            while filled < target {
                let n = filled.min(target - filled);
                buffer.copy_within(..n, filled);
                filled += n;
            }
            for offset in (0..len).step_by(target) {
                self.write(dest + offset, &buffer[..target.min(len - offset)]);
            }
        } else {
            self.write(dest, &buffer[..chunk]);
            for offset in (chunk..len).step_by(chunk) {
                let count = chunk.min(len - offset);
                self.read(source + offset, &mut buffer[..count]);
                self.write(dest + offset, &buffer[..count]);
            }
        }
    }

    pub fn reset(&mut self) {
        self.cache.clear();
        self.written.fill(false);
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
}

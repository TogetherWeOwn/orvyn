//! Count the bytes a page store bridge allocates or copies in the decoder's
//! thread when the window evicts, reloads or completes a page.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
};

use nzb_window::{PageStore, PagedWindow, PAGE_BYTES};

struct Counting;

thread_local! {
    static ALLOCATED: Cell<usize> = const { Cell::new(0) };
    static PAUSED: Cell<bool> = const { Cell::new(false) };
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size());
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count(size);
        System.realloc(ptr, layout, size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn count(bytes: usize) {
    let _ = PAUSED.try_with(|paused| {
        if !paused.get() {
            let _ = ALLOCATED.try_with(|total| total.set(total.get() + bytes));
        }
    });
}

/// Run `work` on the pool's side of the bridge, outside the window's count.
fn remote<T>(work: impl FnOnce() -> T) -> T {
    PAUSED.with(|paused| paused.set(true));
    let value = work();
    PAUSED.with(|paused| paused.set(false));
    value
}

#[derive(Default)]
struct Pool {
    pages: HashMap<usize, Vec<u8>>,
    // Bytes the bridge copied in the decoder's thread without allocating.
    copied: usize,
}

/// A bridge whose pool returns each page as a freshly received buffer and
/// copies written pages into its own transport body.
struct Bridge {
    pool: Arc<Mutex<Pool>>,
    owned: bool,
}

impl Bridge {
    fn fetch(&self, page: usize) -> io::Result<Vec<u8>> {
        remote(|| self.pool.lock().unwrap().pages.get(&page).cloned())
            .ok_or_else(|| io::Error::other("missing page"))
    }

    fn store(&self, page: usize, bytes: &[u8]) {
        remote(|| self.pool.lock().unwrap().pages.insert(page, bytes.to_vec()));
    }
}

impl PageStore for Bridge {
    fn read(&mut self, page: usize, destination: &mut [u8]) -> io::Result<()> {
        let bytes = self.fetch(page)?;
        destination.copy_from_slice(&bytes);
        self.pool.lock().unwrap().copied += bytes.len();
        Ok(())
    }

    fn write(&mut self, page: usize, bytes: &[u8]) -> io::Result<()> {
        let sent = bytes.to_vec();
        self.store(page, &sent);
        Ok(())
    }

    fn read_owned(&mut self, page: usize, spare: Option<Vec<u8>>) -> io::Result<Vec<u8>> {
        if !self.owned {
            let mut bytes = spare.unwrap_or_else(|| vec![0; PAGE_BYTES]);
            self.read(page, &mut bytes)?;
            return Ok(bytes);
        }
        self.fetch(page)
    }

    fn write_owned(&mut self, page: usize, bytes: Vec<u8>) -> io::Result<Option<Vec<u8>>> {
        if self.owned {
            self.store(page, &bytes);
        } else {
            self.write(page, &bytes)?;
        }
        Ok(Some(bytes))
    }
}

fn page(value: u8) -> Vec<u8> {
    (0..PAGE_BYTES)
        .map(|offset| value ^ (offset % 251) as u8)
        .collect()
}

/// Returns the bytes the bridge allocated or copied during `work`.
fn measure(pool: &Mutex<Pool>, work: impl FnOnce()) -> usize {
    let copied = pool.lock().unwrap().copied;
    let start = ALLOCATED.with(Cell::get);
    work();
    ALLOCATED.with(Cell::get) - start + pool.lock().unwrap().copied - copied
}

struct Costs {
    write: usize,
    read: usize,
    complete: usize,
}

fn run(owned: bool) -> Costs {
    let pool = Arc::new(Mutex::new(Pool::default()));
    let mut window = PagedWindow::new(
        3 * PAGE_BYTES,
        Box::new(Bridge {
            pool: pool.clone(),
            owned,
        }),
    )
    .unwrap()
    .with_cache_pages(1);
    let (first, second, third) = remote(|| (page(1), page(2), page(3)));
    window.write(0, &first);
    window.write(PAGE_BYTES, &second);
    window.write(2 * PAGE_BYTES, &third);
    window.checkpoint().unwrap();

    // The resident page is dirty, so loading another spills it.
    let head = remote(|| page(4));
    window.write(2 * PAGE_BYTES, &head[..PAGE_BYTES / 2]);
    let write = measure(&pool, || window.write(0, &head[..16]));

    // The resident page is clean after a checkpoint, so its buffer is spare.
    window.checkpoint().unwrap();
    let mut out = [0; 16];
    let read = measure(&pool, || window.read(PAGE_BYTES, &mut out));
    assert_eq!(out, second[..16]);

    // A rewritten head leaves the stored tail to be read on demand.
    window.write(2 * PAGE_BYTES, &head[..16]);
    let complete = measure(&pool, || {
        window.read(2 * PAGE_BYTES + PAGE_BYTES - 16, &mut out)
    });
    assert_eq!(out, third[PAGE_BYTES - 16..]);
    window.status().unwrap();

    let mut whole = remote(|| vec![0; 3 * PAGE_BYTES]);
    window.read(0, &mut whole);
    assert_eq!(whole[..16], head[..16]);
    assert_eq!(whole[16..PAGE_BYTES], first[16..]);
    assert_eq!(whole[PAGE_BYTES..2 * PAGE_BYTES], second);
    assert_eq!(
        whole[2 * PAGE_BYTES..5 * PAGE_BYTES / 2],
        head[..PAGE_BYTES / 2]
    );
    assert_eq!(whole[5 * PAGE_BYTES / 2..], third[PAGE_BYTES / 2..]);
    Costs {
        write,
        read,
        complete,
    }
}

#[test]
fn owned_pages_cross_the_bridge_without_a_copy() {
    let copied = run(false);
    let owned = run(true);
    assert_eq!(copied.write, owned.write + PAGE_BYTES, "write");
    assert_eq!(copied.read, owned.read + PAGE_BYTES, "read");
    assert_eq!(copied.complete, owned.complete + 2 * PAGE_BYTES, "complete");
}

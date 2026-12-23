//! One region of linear memory for every large buffer of the archive Worker.
//!
//! WebAssembly memory never shrinks. A larger window can't take the space of the one before it once another
//! buffer sits right behind that space, so an isolate would need room for all the windows it ever held.
//! Windows fill the region from its start and storage parts from its end, so the two never split each
//! other's space.

#[cfg(target_arch = "wasm32")]
pub use region::ArchiveHeap;
#[cfg(target_arch = "wasm32")]
pub(crate) use region::{pause, resume, start};

/// Puts every buffer of the running decoder from `bytes` up into the region. They have to fit there together.
pub(crate) fn gather(bytes: usize) {
    #[cfg(target_arch = "wasm32")]
    resume(bytes);
    #[cfg(not(target_arch = "wasm32"))]
    let _ = bytes;
}

/// Puts every buffer of the running decoder from `bytes` up behind the pages that hold its window. Among the
/// pages, the smaller buffers would leave gaps that no page fits in.
pub(crate) fn gather_behind_pages(bytes: usize) {
    #[cfg(target_arch = "wasm32")]
    region::gather_behind_pages(bytes);
    #[cfg(not(target_arch = "wasm32"))]
    let _ = bytes;
}

/// Keeps the reads of the running decoder out of the region when a window of `bytes` needs their space.
pub(crate) fn make_room(bytes: u64) {
    #[cfg(target_arch = "wasm32")]
    region::make_room(bytes);
    #[cfg(not(target_arch = "wasm32"))]
    let _ = bytes;
}

/// A zeroed buffer that is gone before a decoder runs, so it can borrow the region.
pub fn passing_buffer(bytes: usize) -> Vec<u8> {
    #[cfg(target_arch = "wasm32")]
    let _borrowed = region::Borrowed::new();
    vec![0; bytes]
}

#[cfg(target_arch = "wasm32")]
#[expect(unsafe_code, reason = "an allocator hands out raw memory")]
mod region {
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::{Cell, UnsafeCell},
        ptr,
    };

    use nzb_storage::PART_SIZE;
    use nzb_window::PAGE_BYTES;

    use crate::MAX_DICTIONARY_BYTES;

    /// The window that RAR4 keeps next to a PPMd arena. The literal tables of a 7z block need less.
    const RAR4_WINDOW: usize = 4 * 1024 * 1024;
    /// What a reader asks for once a whole part no longer fits in JavaScript.
    const SMALLEST_READ: usize = 4 * 1024 * 1024;
    /// The slots of the region are for buffers worth keeping together.
    const SMALLEST_PASSING: usize = 128 * 1024;
    /// Lists of members and the smallest arenas stay below this.
    const SMALLEST_WINDOW: usize = 2 * 1024 * 1024;
    const BYTES: usize = MAX_DICTIONARY_BYTES as usize + RAR4_WINDOW + PART_SIZE;
    const REGION: Layout = match Layout::from_size_align(BYTES, 16) {
        Ok(layout) => layout,
        Err(_) => panic!("region size"),
    };

    struct Region {
        start: *mut u8,
        /// Where each block starts and ends, in order.
        used: [(usize, usize); 256],
        count: usize,
    }

    impl Region {
        /// Where the gap in front of block `index` starts and ends.
        fn gap(&self, index: usize) -> (usize, usize) {
            let start = index.checked_sub(1).map_or(0, |before| self.used[before].1);
            let end = if index == self.count {
                BYTES
            } else {
                self.used[index].0
            };
            (start, end)
        }

        /// The first gap that fits for a window, the last one for a part, or null.
        fn take(&mut self, layout: Layout, window: bool) -> *mut u8 {
            if self.start.is_null() {
                // SAFETY: the region has a size.
                self.start = unsafe { System.alloc(REGION) };
            }
            if self.start.is_null()
                || layout.align() > REGION.align()
                || self.count == self.used.len()
            {
                return ptr::null_mut();
            }
            let size = layout.size().next_multiple_of(REGION.align());
            let fits = |&index: &usize| {
                let (start, end) = self.gap(index);
                end - start >= size
            };
            let index = if window {
                (0..=self.count).find(fits)
            } else {
                (0..=self.count).rev().find(fits)
            };
            let Some(index) = index else {
                return ptr::null_mut();
            };
            let (start, end) = self.gap(index);
            let offset = if window { start } else { end - size };
            self.used.copy_within(index..self.count, index + 1);
            self.used[index] = (offset, offset + size);
            self.count += 1;
            // SAFETY: `offset + size` is within the region.
            unsafe { self.start.add(offset) }
        }

        fn find(&self, block: *mut u8) -> Option<usize> {
            let offset = (block as usize).wrapping_sub(self.start as usize);
            if offset >= BYTES {
                return None;
            }
            self.used[..self.count]
                .iter()
                .position(|used| used.0 == offset)
        }

        fn give(&mut self, index: usize) {
            self.used.copy_within(index + 1..self.count, index);
            self.count -= 1;
        }
    }

    struct Shared {
        region: UnsafeCell<Region>,
        /// The smallest request of the running decoder that is a window, or 0 while none runs.
        window: Cell<usize>,
        /// The smallest request of the rest of the Worker that is a part.
        part: Cell<usize>,
    }

    // SAFETY: a Worker runs one thread, and nothing here calls out while it holds the region.
    unsafe impl Sync for Shared {}

    static SHARED: Shared = Shared {
        region: UnsafeCell::new(Region {
            start: ptr::null_mut(),
            used: [(0, 0); 256],
            count: 0,
        }),
        window: Cell::new(0),
        part: Cell::new(SMALLEST_READ + 1),
    };

    /// A decoder runs next.
    pub(crate) fn start() {
        SHARED.part.set(SMALLEST_READ);
        resume(SMALLEST_WINDOW);
    }

    pub(crate) fn gather_behind_pages(bytes: usize) {
        SHARED.window.set(0);
        SHARED.part.set(bytes);
    }

    pub(crate) fn make_room(window: u64) {
        /// One read is on its way while the decoder still holds the one before.
        const READS: usize = 2 * SMALLEST_READ;
        if window > MAX_DICTIONARY_BYTES - READS as u64 {
            SHARED.part.set(SMALLEST_READ + 1);
        }
    }

    /// The rest of the Worker runs next. Pass the result to [`resume`].
    pub(crate) fn pause() -> usize {
        SHARED.window.replace(0)
    }

    pub(crate) fn resume(window: usize) {
        SHARED.window.set(window);
    }

    /// Counts smaller requests as parts until it is dropped.
    pub(crate) struct Borrowed(usize);

    impl Borrowed {
        pub(crate) fn new() -> Self {
            Self(SHARED.part.replace(SMALLEST_PASSING))
        }
    }

    impl Drop for Borrowed {
        fn drop(&mut self) {
            SHARED.part.set(self.0);
        }
    }

    /// The archive Worker's allocator.
    pub struct ArchiveHeap;

    impl ArchiveHeap {
        #[expect(
            clippy::mut_from_ref,
            reason = "one thread, and no caller keeps the borrow"
        )]
        fn region(&self) -> &mut Region {
            // SAFETY: see `Shared`.
            unsafe { &mut *SHARED.region.get() }
        }

        fn large(&self, layout: Layout) -> *mut u8 {
            let window = SHARED.window.get();
            // Pages take the place of a window that is too large, and both sides allocate them.
            let page = layout.size() == PAGE_BYTES;
            let smallest = if window == 0 {
                SHARED.part.get()
            } else {
                window
            };
            if layout.size() < smallest && !page {
                return ptr::null_mut();
            }
            self.region().take(layout, window != 0 || page)
        }
    }

    // SAFETY: a block comes from `System` or from a gap of the region that no other block overlaps, and
    // `dealloc` returns it to where it came from.
    unsafe impl GlobalAlloc for ArchiveHeap {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let block = self.large(layout);
            if block.is_null() {
                return System.alloc(layout);
            }
            block
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let block = self.large(layout);
            if block.is_null() {
                return System.alloc_zeroed(layout);
            }
            ptr::write_bytes(block, 0, layout.size());
            block
        }

        unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
            match self.region().find(block) {
                Some(index) => self.region().give(index),
                None => System.dealloc(block, layout),
            }
        }

        unsafe fn realloc(&self, block: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            let grown = Layout::from_size_align_unchecked(size, layout.align());
            let mut moved = self.large(grown);
            if moved.is_null() {
                if self.region().find(block).is_none() {
                    return System.realloc(block, layout, size);
                }
                moved = System.alloc(grown);
            }
            if !moved.is_null() {
                ptr::copy_nonoverlapping(block, moved, layout.size().min(size));
                self.dealloc(block, layout);
            }
            moved
        }
    }
}

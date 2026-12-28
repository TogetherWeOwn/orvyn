use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// Hard ceiling above Cloudflare's 128 MB isolate limit so runaway allocations fail
/// inside the harness instead of triggering the host OOM killer.
const EMERGENCY_LIVE_BYTES: usize = 256 * 1024 * 1024;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static TOTAL_ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static EMERGENCY_TRIPPED: AtomicBool = AtomicBool::new(false);

pub struct CountingAlloc;

fn record_alloc(size: usize) -> bool {
    ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
    TOTAL_ALLOCATED.fetch_add(size, Ordering::Relaxed);
    let prev = LIVE.fetch_add(size, Ordering::Relaxed);
    let current = prev.saturating_add(size);
    PEAK.fetch_max(current, Ordering::Relaxed);
    if current > EMERGENCY_LIVE_BYTES {
        EMERGENCY_TRIPPED.store(true, Ordering::Relaxed);
        LIVE.fetch_sub(size, Ordering::Relaxed);
        return false;
    }
    true
}

fn record_dealloc(size: usize) {
    let _ = LIVE.try_update(Ordering::Relaxed, Ordering::Relaxed, |live| {
        Some(live.saturating_sub(size))
    });
}

#[allow(unsafe_code, reason = "GlobalAlloc is an unsafe trait")]
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if !record_alloc(layout.size()) {
            return std::ptr::null_mut();
        }
        let ptr = System.alloc(layout);
        if ptr.is_null() {
            record_dealloc(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if !record_alloc(layout.size()) {
            return std::ptr::null_mut();
        }
        let ptr = System.alloc_zeroed(layout);
        if ptr.is_null() {
            record_dealloc(layout.size());
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size > layout.size() {
            let extra = new_size - layout.size();
            if !record_alloc(extra) {
                return std::ptr::null_mut();
            }
        } else {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            record_dealloc(layout.size() - new_size);
        }
        let out = System.realloc(ptr, layout, new_size);
        if out.is_null() {
            if new_size > layout.size() {
                record_dealloc(new_size - layout.size());
            } else {
                let _ = record_alloc(layout.size() - new_size);
            }
        }
        out
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record_dealloc(layout.size());
        System.dealloc(ptr, layout);
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MemoryUsage {
    pub peak_delta: usize,
    pub total_allocated: usize,
    pub allocations: usize,
}

pub struct MemoryGuard {
    target: &'static str,
    base_live: usize,
    base_total: usize,
    base_allocs: usize,
    limit_bytes: usize,
}

impl MemoryGuard {
    pub fn start(target: &'static str, limit_bytes: usize) -> Self {
        EMERGENCY_TRIPPED.store(false, Ordering::Relaxed);
        let base_live = LIVE.load(Ordering::Acquire);
        PEAK.store(base_live, Ordering::Release);
        Self {
            target,
            base_live,
            base_total: TOTAL_ALLOCATED.load(Ordering::Relaxed),
            base_allocs: ALLOCATIONS.load(Ordering::Relaxed),
            limit_bytes,
        }
    }

    pub fn finish(self) -> MemoryUsage {
        let peak = PEAK.load(Ordering::Acquire);
        let peak_delta = peak.saturating_sub(self.base_live);
        let total_allocated = TOTAL_ALLOCATED
            .load(Ordering::Relaxed)
            .saturating_sub(self.base_total);
        let allocations = ALLOCATIONS
            .load(Ordering::Relaxed)
            .saturating_sub(self.base_allocs);
        assert!(
            !EMERGENCY_TRIPPED.load(Ordering::Relaxed),
            "{}: emergency heap ceiling ({EMERGENCY_LIVE_BYTES} bytes) tripped",
            self.target
        );
        assert!(
            peak_delta <= self.limit_bytes,
            "{}: peak heap delta {peak_delta} bytes exceeded Worker budget {} bytes (total allocated {total_allocated}, allocs {allocations})",
            self.target,
            self.limit_bytes
        );
        MemoryUsage {
            peak_delta,
            total_allocated,
            allocations,
        }
    }
}

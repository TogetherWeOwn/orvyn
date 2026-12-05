//! `NzbXmlFiles::parse` only validates, so it must not build per-segment
//! strings or collect segments the way a full `NzbDocument` does.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    fmt::Write,
};

use nzb_index::{NzbDocument, NzbXmlFiles};

struct Counting;

thread_local! {
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
    static LIVE: Cell<usize> = const { Cell::new(0) };
    static PEAK: Cell<usize> = const { Cell::new(0) };
}

fn grow(bytes: usize) {
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + bytes);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(live.get())));
    });
}

fn shrink(bytes: usize) {
    let _ = LIVE.try_with(|live| live.set(live.get().saturating_sub(bytes)));
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        grow(layout.size());
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        grow(layout.size());
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        shrink(layout.size());
        grow(size);
        System.realloc(ptr, layout, size)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        shrink(layout.size());
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

struct Costs {
    allocations: usize,
    peak: usize,
}

fn measure<T>(work: impl FnOnce() -> T) -> (T, Costs) {
    ALLOCATIONS.with(|count| count.set(0));
    let base = LIVE.with(Cell::get);
    PEAK.with(|peak| peak.set(base));
    let value = work();
    let costs = Costs {
        allocations: ALLOCATIONS.with(Cell::get),
        peak: PEAK.with(Cell::get) - base,
    };
    (value, costs)
}

const FILES: usize = 10;
const SEGMENTS_PER_FILE: usize = 2_800;

fn nzb() -> String {
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
         <nzb xmlns=\"http://www.newzbin.com/DTD/2003/nzb\">\n\
         <head><meta type=\"password\">secret</meta></head>\n",
    );
    for file in 0..FILES {
        write!(
            xml,
            "<file poster=\"poster@example.invalid\" date=\"1700000000\" \
             subject=\"&quot;archive-{file}.rar&quot; yEnc (1/{SEGMENTS_PER_FILE})\">\
             <groups><group>alt.binaries.test</group></groups><segments>"
        )
        .unwrap();
        for segment in 1..=SEGMENTS_PER_FILE {
            write!(
                xml,
                "<segment bytes=\"768000\" number=\"{segment}\">\
                 part{segment}of{SEGMENTS_PER_FILE}.file{file}.0123456789abcdef@news.example.invalid\
                 </segment>"
            )
            .unwrap();
        }
        xml.push_str("</segments></file>\n");
    }
    xml.push_str("</nzb>\n");
    xml
}

#[test]
fn validation_does_not_collect_segments() {
    let xml = nzb();
    // Warm one-time thread state outside the measured windows.
    drop(NzbXmlFiles::parse(&xml).unwrap());

    let (files, validated) = measure(|| NzbXmlFiles::parse(&xml).unwrap());
    let (document, full) = measure(|| NzbDocument::parse(&xml).unwrap());

    assert_eq!(files.file_count(), FILES);
    assert_eq!(document.segment_count(), FILES * SEGMENTS_PER_FILE);
    assert!(
        validated.allocations <= 64,
        "validation allocated {} times",
        validated.allocations
    );
    assert!(
        full.allocations >= FILES * SEGMENTS_PER_FILE,
        "full parse allocated {} times",
        full.allocations
    );
    assert!(
        full.peak >= validated.peak + 2 * 1024 * 1024,
        "peak heap fell only from {} to {} bytes",
        full.peak,
        validated.peak
    );
}

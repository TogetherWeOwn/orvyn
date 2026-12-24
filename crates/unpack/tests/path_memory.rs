#![cfg(not(target_arch = "wasm32"))]
#![expect(unsafe_code, reason = "a counting allocator wraps the system one")]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
};

use futures_util::stream;
use nzb_storage::{run_job, CancellationToken};
use nzb_unpack::stage_archive;

#[path = "../../storage/test_support.rs"]
mod support;

struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to the system allocator unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let held = HELD.fetch_add(layout.size(), Relaxed) + layout.size();
        MOST.fetch_max(held, Relaxed);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Relaxed);
        System.dealloc(block, layout);
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

const FILES: u16 = 4096;
const PATH_BYTES: usize = 900;

/// Empty files. The second volume holds the directory.
fn split_zip() -> [Vec<u8>; 2] {
    let (mut files, mut directory) = (Vec::new(), Vec::new());
    for index in 0..FILES {
        let path = format!("{index:0>PATH_BYTES$}");
        directory.extend(b"PK\x01\x02\x14\x00\x14\x00");
        directory.extend([0; 20]);
        directory.extend((PATH_BYTES as u16).to_le_bytes());
        directory.extend([0; 12]);
        directory.extend((files.len() as u32).to_le_bytes());
        directory.extend(path.bytes());
        files.extend(b"PK\x03\x04\x14\x00");
        files.extend([0; 24]);
    }
    let size = directory.len() as u32;
    directory.extend(b"PK\x05\x06\x01\x00\x01\x00");
    directory.extend(FILES.to_le_bytes());
    directory.extend(FILES.to_le_bytes());
    directory.extend(size.to_le_bytes());
    directory.extend([0; 6]);
    [files, directory]
}

/// Empty files in one RAR5 volume.
fn rar5() -> Vec<u8> {
    let mut archive = b"Rar!\x1a\x07\x01\x00".to_vec();
    let mut block = |fields: &[u8], name: &str| {
        let size = (fields.len() + name.len()) as u16;
        let mut block = vec![size as u8 | 0x80, (size >> 7) as u8];
        block.extend(fields);
        block.extend(name.bytes());
        archive.extend(crc32fast::hash(&block).to_le_bytes());
        archive.extend(block);
    };
    block(&[1, 0, 0], "");
    for index in 0..FILES {
        let length = [PATH_BYTES as u8 | 0x80, (PATH_BYTES >> 7) as u8];
        let fields = [&[2, 0, 0, 0, 0, 0, 1][..], &length].concat();
        block(&fields, &format!("{index:0>PATH_BYTES$}"));
    }
    block(&[5, 0, 0], "");
    archive
}

/// How often the most memory that staging `volumes` takes would hold every path.
fn copies(volumes: impl IntoIterator<Item = Vec<u8>>) -> f64 {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let mut copies = 0.0;
    futures_executor::block_on(run_job(&storage, &storage, "job", &cancel, async |job| {
        let mut staged = Vec::new();
        for (index, volume) in volumes.into_iter().enumerate() {
            staged.push(
                job.stage(&index.to_string(), stream::iter([Ok(volume)]))
                    .await?,
            );
        }
        let volumes: Vec<_> = staged.iter().collect();
        let before = HELD.load(Relaxed);
        MOST.store(before, Relaxed);
        let outputs = stage_archive(&storage, job, &volumes, "", |_| None, &cancel)
            .await
            .expect("the archive is valid");
        assert_eq!(outputs.len(), usize::from(FILES));
        copies = (MOST.load(Relaxed) - before) as f64 / (outputs.len() * PATH_BYTES) as f64;
        Ok(())
    }))
    .expect("the job succeeds");
    copies
}

// One test, because the counters see every thread.
#[test]
fn each_path_is_held_only_where_it_is_needed() {
    // The archive's own list, the job's keys, and this store's objects and records. ZIP adds its directory.
    let (zip, rar) = (copies(split_zip()), copies([rar5()]));
    assert!(zip < 6.5, "ZIP holds {zip} copies of every path");
    assert!(rar < 6.5, "RAR holds {rar} copies of every path");
}

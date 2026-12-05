use std::{
    io,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
};

use nzb_window::{PageStore, PagedWindow, WindowFactory};
use unrar_rs::{WindowAllocator, WindowMemory};

use crate::bridge::{Bridge, Event};

/// Transport used by one extraction. IDs are local to the extraction attempt.
#[allow(async_fn_in_trait)]
pub trait WindowPool {
    fn heap_limit(&self) -> usize {
        crate::MAX_DICTIONARY_BYTES as usize
    }

    fn batches_reads(&self) -> bool {
        false
    }

    async fn read(&self, window: u32, page: usize) -> io::Result<Vec<u8>>;
    /// Return ordered buffers, each containing one or more complete fragments.
    async fn read_fragments(&self, _: u32, _: &[usize]) -> io::Result<Vec<Vec<u8>>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "batched history",
        ))
    }
    async fn write(&self, window: u32, page: usize, bytes: Vec<u8>) -> io::Result<()>;
    async fn write_pair(&self, window: u32, pages: [(usize, Vec<u8>); 2]) -> io::Result<()> {
        for (page, bytes) in pages {
            self.write(window, page, bytes).await?;
        }
        Ok(())
    }

    async fn release(&self, window: u32);
}

/// Provide a volume once its durable staging object has committed.
#[allow(async_fn_in_trait)]
pub trait VolumeSource {
    fn volume_count(&self) -> usize;

    async fn volume(&self, index: usize) -> crate::Result<nzb_storage::StagedArtifact>;
}

impl WindowPool for () {
    async fn read(&self, _: u32, _: usize) -> io::Result<Vec<u8>> {
        Err(io::Error::other("no history pool"))
    }

    async fn write(&self, _: u32, _: usize, _: Vec<u8>) -> io::Result<()> {
        Err(io::Error::other("no history pool"))
    }

    async fn release(&self, _: u32) {}
}

pub(crate) fn factory(bridge: Bridge, batch_reads: bool) -> WindowFactory {
    factory_with_pages(bridge, batch_reads, None)
}

/// `pages` overrides the page cache for a decoder that owns the isolate's
/// dictionary budget.
pub(crate) fn factory_with_pages(
    bridge: Bridge,
    batch_reads: bool,
    pages: Option<usize>,
) -> WindowFactory {
    let next = AtomicU32::new(0);
    Arc::new(move |bytes| {
        let window = next.fetch_add(1, Ordering::Relaxed);
        let window = PagedWindow::new(
            bytes,
            Box::new(Remote {
                bridge: bridge.clone(),
                window,
            }),
        )?;
        let window = match pages {
            Some(pages) => window.with_cache_pages(pages),
            None => window,
        };
        Ok(if batch_reads {
            window.with_batched_history()
        } else {
            window
        })
    })
}

struct Remote {
    bridge: Bridge,
    window: u32,
}

impl PageStore for Remote {
    fn read(&mut self, page: usize, destination: &mut [u8]) -> io::Result<()> {
        let bytes = self
            .bridge
            .call(|reply| Event::ReadPage(self.window, page, reply))?;
        if bytes.len() != destination.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "short dictionary page",
            ));
        }
        destination.copy_from_slice(&bytes);
        Ok(())
    }

    fn write(&mut self, page: usize, bytes: &[u8]) -> io::Result<()> {
        self.bridge
            .call(|reply| Event::WritePage(self.window, page, bytes.to_vec(), reply))
    }

    fn write_pair(&mut self, first: (usize, &[u8]), second: (usize, &[u8])) -> io::Result<()> {
        self.bridge.call(|reply| {
            Event::WritePagePair(
                self.window,
                [first, second].map(|(page, bytes)| (page, bytes.to_vec())),
                reply,
            )
        })
    }

    fn read_fragments(&mut self, indices: &[usize]) -> io::Result<Vec<Vec<u8>>> {
        self.bridge
            .call(|reply| Event::ReadFragments(self.window, indices.to_vec(), reply))
    }
}

impl Drop for Remote {
    fn drop(&mut self) {
        self.bridge.release_window(self.window);
    }
}

pub(crate) struct RarAllocator(pub WindowFactory);

impl WindowAllocator for RarAllocator {
    fn allocate(&self, _: usize) -> io::Result<Box<dyn WindowMemory>> {
        Err(io::Error::other(
            "this allocator requires paged dictionary access",
        ))
    }

    fn allocate_paged(&self, len: usize) -> io::Result<Option<PagedWindow>> {
        (self.0)(len).map(Some)
    }
}

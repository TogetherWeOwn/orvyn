use std::{
    io::{self, Read, Seek, SeekFrom},
    sync::{Arc, Mutex},
};

use nzb_storage::MAX_RANGE_BYTES;

use crate::{
    bridge::{Bridge, Event},
    Error, Result,
};

struct Cache {
    volume: usize,
    offset: u64,
    bytes: Vec<u8>,
    catalog_budget: Option<(usize, usize)>,
}

struct Input {
    bridge: Bridge,
    offsets: Vec<u64>,
    cache: Mutex<Cache>,
}

pub(crate) struct Reader {
    input: Arc<Input>,
    start: u64,
    size: u64,
    position: u64,
}

impl Reader {
    pub(crate) fn new(bridge: Bridge, sizes: &[u64]) -> Result<Self> {
        let mut offsets = Vec::with_capacity(sizes.len() + 1);
        let mut size = 0u64;
        offsets.push(size);
        for &volume_size in sizes {
            size = size
                .checked_add(volume_size)
                .ok_or(Error::Invalid("archive size overflow"))?;
            offsets.push(size);
        }
        Ok(Self {
            input: Arc::new(Input {
                bridge,
                offsets,
                cache: Mutex::new(Cache {
                    volume: usize::MAX,
                    offset: 0,
                    bytes: Vec::new(),
                    catalog_budget: None,
                }),
            }),
            start: 0,
            size,
            position: 0,
        })
    }

    pub(crate) fn set_catalog_budget(&self, budget: Option<(usize, usize)>) -> io::Result<()> {
        self.input
            .cache
            .lock()
            .map_err(|_| io::Error::other("archive range cache poisoned"))?
            .catalog_budget = budget;
        Ok(())
    }

    pub(crate) fn volumes(&self) -> impl Iterator<Item = Self> + '_ {
        self.input.offsets.windows(2).map(|range| Self {
            input: self.input.clone(),
            start: range[0],
            size: range[1] - range[0],
            position: 0,
        })
    }

    pub(crate) fn volume_offsets(&self) -> &[u64] {
        &self.input.offsets
    }
}

impl Read for Reader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.position >= self.size || out.is_empty() {
            return Ok(0);
        }
        let absolute = self.start + self.position;
        let volume = self
            .input
            .offsets
            .partition_point(|&offset| offset <= absolute)
            - 1;
        let relative = absolute - self.input.offsets[volume];
        let mut cache = self
            .input
            .cache
            .lock()
            .map_err(|_| io::Error::other("archive range cache poisoned"))?;
        if let Some((calls, bytes)) = &mut cache.catalog_budget {
            *calls = calls.checked_sub(1).ok_or_else(catalog_limit)?;
            if *bytes == 0 {
                return Err(catalog_limit());
            }
        }
        let cached_offset = relative
            .checked_sub(cache.offset)
            .filter(|&offset| offset < cache.bytes.len() as u64);
        let start = match (cache.volume == volume, cached_offset) {
            (true, Some(offset)) => offset as usize,
            _ => {
                let length = (self.input.offsets[volume + 1] - absolute).min(MAX_RANGE_BYTES as u64)
                    as usize;
                // Only the decoder uses this cache. Storage replies never acquire the lock.
                let bytes = self
                    .input
                    .bridge
                    .call(|reply| Event::Read(volume, relative, length, reply))?;
                if bytes.len() != length {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                cache.volume = volume;
                cache.offset = relative;
                cache.bytes = bytes;
                0
            }
        };
        let count = (self.size - self.position)
            .min(out.len() as u64)
            .min((cache.bytes.len() - start) as u64) as usize;
        if let Some((_, budget)) = &mut cache.catalog_budget {
            *budget = budget.checked_sub(count).ok_or_else(catalog_limit)?;
        }
        out[..count].copy_from_slice(&cache.bytes[start..start + count]);
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for Reader {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let position = match from {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::Current(n) => self.position.checked_add_signed(n),
            SeekFrom::End(n) => self.size.checked_add_signed(n),
        };
        self.position = position.ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.position)
    }
}

fn catalog_limit() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "RAR catalog exceeds metadata limit",
    )
}

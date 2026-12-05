use std::{
    io::{self, Read, Seek, SeekFrom},
    sync::{Arc, Mutex},
};

use nzb_storage::part_range;

use crate::{
    bridge::{Bridge, Event, ReadRange},
    Error, Result,
};

pub(crate) const CATALOG_RANGE_BYTES: u64 = 64 * 1024;

struct CachedRange {
    volume: usize,
    offset: u64,
    bytes: Vec<u8>,
}

impl CachedRange {
    fn start(&self, volume: usize, offset: u64) -> Option<usize> {
        if self.volume != volume {
            return None;
        }
        offset
            .checked_sub(self.offset)
            .filter(|&offset| offset < self.bytes.len() as u64)
            .map(|offset| offset as usize)
    }

    fn new(range: ReadRange, bytes: Vec<u8>) -> Self {
        Self {
            volume: range.volume,
            offset: range.offset,
            bytes,
        }
    }
}

struct StoredPart {
    volume: usize,
    start: u64,
    end: u64,
}

impl StoredPart {
    fn range(&self, offset: u64) -> ReadRange {
        // Bound speculative memory independently from downloader range sizes.
        const READ_AHEAD_BYTES: u64 = 1024 * 1024;
        ReadRange {
            volume: self.volume,
            offset,
            length: (self.end - offset).min(READ_AHEAD_BYTES) as usize,
        }
    }
}

/// Catalog ranges read while a budget is set. Ordering the volumes of a set and
/// then opening them parse the same head and tail ranges, but the cache holds
/// one range. The first ranges stay so the second, in-order pass finds them.
#[derive(Default)]
struct Memo {
    ranges: Vec<CachedRange>,
    bytes: usize,
}

impl Memo {
    const MAX_RANGES: usize = 64;
    const MAX_BYTES: usize = 4 * 1024 * 1024;

    fn get(&self, volume: usize, offset: u64, length: usize) -> Option<&CachedRange> {
        self.ranges.iter().find(|range| {
            range.volume == volume && range.offset == offset && range.bytes.len() == length
        })
    }

    /// Only a complete range is remembered; a failed or short read never is.
    fn insert(&mut self, range: &CachedRange) {
        if self.ranges.len() < Self::MAX_RANGES
            && self.bytes + range.bytes.len() <= Self::MAX_BYTES
            && self
                .get(range.volume, range.offset, range.bytes.len())
                .is_none()
        {
            self.bytes += range.bytes.len();
            self.ranges.push(CachedRange {
                volume: range.volume,
                offset: range.offset,
                bytes: range.bytes.clone(),
            });
        }
    }
}

struct Cache {
    current: CachedRange,
    ahead: Option<CachedRange>,
    stored: Vec<StoredPart>,
    catalog_budget: Option<(usize, usize)>,
    memo: Memo,
    packed: bool,
}

// Two packed ranges can be live while the decoder fills an R2 multipart part.
// Bound them separately from the multipart and dictionary buffers.
pub(crate) fn packed_range(position: u64, size: u64) -> (u64, usize) {
    const BYTES: u64 = 4 * 1024 * 1024;
    let start = position / BYTES * BYTES;
    (start, size.saturating_sub(start).min(BYTES) as usize)
}

impl Cache {
    fn refill(
        &mut self,
        bridge: &Bridge,
        volume: usize,
        position: u64,
        volume_size: u64,
    ) -> io::Result<usize> {
        self.ahead = None;
        self.current.bytes = Vec::new();
        let part = self
            .stored
            .iter()
            .position(|part| part.volume == volume && (part.start..part.end).contains(&position));
        if let Some(index) = part {
            let part = &self.stored[index];
            let first = part.range(position);
            let next_offset = first.offset + first.length as u64;
            let second = if next_offset < part.end {
                Some(part.range(next_offset))
            } else {
                self.stored
                    .get(index + 1)
                    .map(|next| next.range(next.start))
            };
            if let Some(second) = second {
                let (bytes, ahead) = bridge.call(|reply| Event::ReadAhead(first, second, reply))?;
                if bytes.len() != first.length {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                self.current = CachedRange::new(first, bytes);
                self.ahead = ahead
                    .filter(|bytes| bytes.len() == second.length)
                    .map(|bytes| CachedRange::new(second, bytes));
                return Ok(0);
            }
        }
        let (offset, length) = if self.catalog_budget.is_some() {
            let offset = position / CATALOG_RANGE_BYTES * CATALOG_RANGE_BYTES;
            let length = (volume_size - offset).min(CATALOG_RANGE_BYTES) as usize;
            if let Some(range) = self.memo.get(volume, offset, length) {
                self.current = CachedRange {
                    volume,
                    offset,
                    bytes: range.bytes.clone(),
                };
                return Ok((position - offset) as usize);
            }
            (offset, length)
        } else if self.packed {
            packed_range(position, volume_size)
        } else {
            part_range(position, volume_size)
        };
        let bytes = bridge.call(|reply| Event::Read(volume, offset, length, reply))?;
        if bytes.len() != length {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.current = CachedRange::new(
            ReadRange {
                volume,
                offset,
                length,
            },
            bytes,
        );
        if self.catalog_budget.is_some() {
            self.memo.insert(&self.current);
        }
        Ok((position - offset) as usize)
    }
}

struct Input {
    bridge: Bridge,
    offsets: Vec<u64>,
    cache: Arc<Mutex<Cache>>,
    volume_base: usize,
}

#[derive(Clone)]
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
                volume_base: 0,
                cache: Arc::new(Mutex::new(Cache {
                    current: CachedRange {
                        volume: usize::MAX,
                        offset: 0,
                        bytes: Vec::new(),
                    },
                    ahead: None,
                    stored: Vec::new(),
                    catalog_budget: None,
                    memo: Memo::default(),
                    packed: false,
                })),
            }),
            start: 0,
            size,
            position: 0,
        })
    }

    pub(crate) fn await_volume(&self, index: usize) -> Result<Self> {
        let bridge = self.input.bridge.clone();
        let size = bridge.call(|reply| Event::VolumeSize(index, reply))?;
        if size == 0 {
            return Err(Error::Invalid("empty RAR volume"));
        }
        Ok(Self {
            input: Arc::new(Input {
                bridge,
                offsets: vec![0, size],
                cache: self.input.cache.clone(),
                volume_base: index,
            }),
            start: 0,
            size,
            position: 0,
        })
    }

    pub(crate) fn set_catalog_budget(
        &self,
        budget: Option<(usize, usize)>,
    ) -> io::Result<Option<(usize, usize)>> {
        let mut cache = self
            .input
            .cache
            .lock()
            .map_err(|_| io::Error::other("archive range cache poisoned"))?;
        if budget.is_none() {
            cache.memo = Memo::default();
        }
        Ok(std::mem::replace(&mut cache.catalog_budget, budget))
    }

    pub(crate) fn volumes(&self) -> impl Iterator<Item = Self> + '_ {
        self.input.offsets.windows(2).map(|range| Self {
            input: self.input.clone(),
            start: range[0],
            size: range[1] - range[0],
            position: 0,
        })
    }

    pub(crate) fn set_packed_reads(&self) -> io::Result<()> {
        self.input
            .cache
            .lock()
            .map_err(|_| io::Error::other("archive range cache poisoned"))?
            .packed = true;
        Ok(())
    }

    pub(crate) fn volume_offsets(&self) -> &[u64] {
        &self.input.offsets
    }

    pub(crate) fn volume_index(&self) -> usize {
        self.input.volume_base
            + self
                .input
                .offsets
                .partition_point(|&offset| offset <= self.start)
            - 1
    }

    pub(crate) fn set_stored_read_ahead(
        &self,
        segments: &[unrar_rs::DataSegment],
        volume_index: impl Fn(usize) -> Option<usize>,
    ) -> io::Result<()> {
        let mut cache = self
            .input
            .cache
            .lock()
            .map_err(|_| io::Error::other("archive range cache poisoned"))?;
        cache.ahead = None;
        cache.stored.clear();
        for segment in segments.iter().filter(|segment| segment.data_size != 0) {
            cache.stored.push(StoredPart {
                volume: volume_index(segment.volume_index).ok_or(io::ErrorKind::InvalidData)?,
                start: segment.data_offset,
                end: segment
                    .data_offset
                    .checked_add(segment.data_size)
                    .ok_or(io::ErrorKind::InvalidData)?,
            });
        }
        Ok(())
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
        let volume_id = self.input.volume_base + volume;
        let start = if let Some(start) = cache.current.start(volume_id, relative) {
            start
        } else if let Some(start) = cache
            .ahead
            .as_ref()
            .and_then(|ahead| ahead.start(volume_id, relative))
        {
            cache.current = cache.ahead.take().expect("prefetched range");
            start
        } else {
            // Only the decoder uses this cache. Storage replies never acquire the lock.
            cache.refill(
                &self.input.bridge,
                volume_id,
                relative,
                self.input.offsets[volume + 1] - self.input.offsets[volume],
            )?
        };
        let count = (self.size - self.position)
            .min(out.len() as u64)
            .min((cache.current.bytes.len() - start) as u64) as usize;
        if let Some((_, budget)) = &mut cache.catalog_budget {
            *budget = budget.checked_sub(count).ok_or_else(catalog_limit)?;
        }
        out[..count].copy_from_slice(&cache.current.bytes[start..start + count]);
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

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use futures_executor::block_on;
    use futures_util::StreamExt;

    use super::*;
    use crate::bridge;

    const VOLUME: u64 = 200 * 1024;
    const HEAD: (u64, usize) = (0, CATALOG_RANGE_BYTES as usize);
    // The last 8 KiB of a volume.
    const TAIL: (u64, usize) = (3 * CATALOG_RANGE_BYTES, 8 * 1024);

    type Fetch = (usize, u64, usize);

    fn content(volume: usize, offset: u64, length: usize) -> Vec<u8> {
        (offset..offset + length as u64)
            .map(|at| (at as usize).wrapping_mul(31).wrapping_add(volume) as u8)
            .collect()
    }

    /// Run `body` as the decoder and answer its range reads. `answer` returns
    /// `None` to serve the true bytes.
    fn serve(
        volumes: usize,
        body: impl FnOnce(Reader) -> io::Result<()> + Send + 'static,
        mut answer: impl FnMut(&Fetch, usize) -> Option<io::Result<Vec<u8>>>,
    ) -> Vec<Fetch> {
        let mut events = bridge::start(move |bridge| {
            let reader = Reader::new(bridge, &vec![VOLUME; volumes])?;
            body(reader).map_err(Error::Io)
        })
        .unwrap();
        let mut reads = Vec::new();
        block_on(async {
            loop {
                match events.next().await {
                    Some(Event::Read(volume, offset, length, reply)) => {
                        let read = (volume, offset, length);
                        let reply_with = answer(&read, reads.len())
                            .unwrap_or_else(|| Ok(content(volume, offset, length)));
                        reads.push(read);
                        let _ = reply.send(reply_with);
                    }
                    Some(Event::Done(result)) => break result.unwrap(),
                    _ => panic!("unexpected decoder event"),
                }
            }
        });
        reads
    }

    fn read_at(volume: &Reader, offset: u64) -> io::Result<u8> {
        let mut volume = volume.clone();
        volume.seek(SeekFrom::Start(offset))?;
        let mut byte = [0];
        volume.read_exact(&mut byte)?;
        Ok(byte[0])
    }

    fn expect_at(index: usize, offset: u64) -> u8 {
        content(index, offset, 1)[0]
    }

    /// Read the first and last bytes of every volume, as a parser does.
    fn walk(reader: &Reader) -> io::Result<()> {
        for (index, volume) in reader.volumes().enumerate() {
            assert_eq!(read_at(&volume, 0)?, expect_at(index, 0));
            let last = VOLUME - 1;
            assert_eq!(read_at(&volume, last)?, expect_at(index, last));
        }
        Ok(())
    }

    fn budget() -> Option<(usize, usize)> {
        Some((1 << 16, 1 << 24))
    }

    #[test]
    fn memo_bounds_fit_the_catalog_range() {
        assert_eq!(Memo::MAX_RANGES as u64 * CATALOG_RANGE_BYTES, 4 << 20);
        assert_eq!(Memo::MAX_BYTES, 4 << 20);
    }

    #[test]
    fn second_catalog_pass_reuses_ranges_and_replacing_the_budget_keeps_them() {
        let reads = serve(
            2,
            |reader| {
                reader.set_catalog_budget(budget())?;
                walk(&reader)?;
                // Replacing the budget starts the second pass with the memo intact.
                reader.set_catalog_budget(budget())?;
                walk(&reader)?;
                walk(&reader)?;
                // Dropping the budget ends the catalog phase and forgets the ranges.
                reader.set_catalog_budget(None)?;
                reader.set_catalog_budget(budget())?;
                walk(&reader)
            },
            |_, _| None,
        );
        let ranges = |volume| [(volume, HEAD.0, HEAD.1), (volume, TAIL.0, TAIL.1)];
        let once: Vec<_> = (0..2).flat_map(ranges).collect();
        assert_eq!(reads, [once.clone(), once].concat());
    }

    #[test]
    fn ranges_are_not_remembered_without_a_budget() {
        let reads = serve(
            2,
            |reader| {
                let volumes: Vec<_> = reader.volumes().collect();
                for _ in 0..2 {
                    read_at(&volumes[0], 0)?;
                    read_at(&volumes[1], 0)?;
                }
                Ok(())
            },
            |_, _| None,
        );
        // Whole-volume reads of the non-catalog path, one per alternation.
        assert_eq!(reads.len(), 4, "{reads:?}");
        assert!(reads
            .iter()
            .all(|&(_, _, length)| length == VOLUME as usize));
    }

    #[test]
    fn failed_and_short_reads_are_never_remembered() {
        let reads = serve(
            2,
            |reader| {
                reader.set_catalog_budget(budget())?;
                let volumes: Vec<_> = reader.volumes().collect();
                // The store fails the first attempt at volume 0's head.
                assert!(read_at(&volumes[0], 0).is_err());
                // It serves volume 1's head one byte short.
                let short = read_at(&volumes[1], 0).unwrap_err();
                assert_eq!(short.kind(), io::ErrorKind::UnexpectedEof);
                // Each retry reaches the store and then succeeds.
                assert_eq!(read_at(&volumes[0], 0)?, expect_at(0, 0));
                assert_eq!(read_at(&volumes[1], 0)?, expect_at(1, 0));
                // Only the complete retries are remembered.
                assert_eq!(read_at(&volumes[1], VOLUME - 1)?, expect_at(1, VOLUME - 1));
                assert_eq!(read_at(&volumes[0], 0)?, expect_at(0, 0));
                assert_eq!(read_at(&volumes[1], 0)?, expect_at(1, 0));
                Ok(())
            },
            |read, count| match count {
                0 => Some(Err(io::Error::other("store unavailable"))),
                1 => Some(Ok(content(read.0, read.1, read.2 - 1))),
                _ => None,
            },
        );
        assert_eq!(
            reads,
            [
                (0, HEAD.0, HEAD.1),
                (1, HEAD.0, HEAD.1),
                (0, HEAD.0, HEAD.1),
                (1, HEAD.0, HEAD.1),
                (1, TAIL.0, TAIL.1),
            ]
        );
    }

    #[test]
    fn memo_keeps_the_first_sixty_four_ranges() {
        const VOLUMES: usize = 40;
        let reads = serve(
            VOLUMES,
            |reader| {
                reader.set_catalog_budget(budget())?;
                walk(&reader)?;
                walk(&reader)
            },
            |_, _| None,
        );
        // Volumes 0..32 hold the 64 remembered ranges. The rest are read twice.
        assert_eq!(reads.len(), 2 * VOLUMES + 2 * (VOLUMES - 32), "{reads:?}");
        assert_eq!(
            reads[2 * VOLUMES..2 * VOLUMES + 2],
            reads[2 * 32..2 * 32 + 2]
        );
    }
}

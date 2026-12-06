use std::{
    cell::OnceCell,
    collections::BTreeMap,
    io::{self, Read, Seek, SeekFrom, Write},
    pin::pin,
    sync::Arc,
};

use crc32fast::Hasher;
use serde::{Deserialize, Serialize};
use unrar_rs::{
    crypto::KdfCache, decode_rar5_slice, header::parse_all_headers_with_kdf_cache,
    rar5_prefix_budget, signature::read_signature, ArchiveFormat, CompressionMethod, Limits,
    Rar5Checkpoint, Rar5SliceOptions, RarArchive,
};

use crate::{
    bridge::{self, Bridge, Event},
    codecs,
    input::{Reader, CATALOG_RANGE_BYTES},
    validate_path, window, Error, Events, Result, StreamingVolumes, VolumeSource, Volumes,
    WindowPool, MAX_VOLUMES,
};
use futures_util::{
    future::{select, Either},
    stream, StreamExt,
};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact, StorageError, PART_SIZE};

const SLICE_BYTES: u64 = 128 * 1024 * 1024;
const SLICE_CACHE_PAGES: usize = 8;
// Each chunk suspends the decoder once to hand output to the multipart writer.
const OUTPUT_CHUNK: usize = 1024 * 1024;
const MIN_MEMBER_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Clone, Deserialize, Serialize)]
pub struct Rar5Member {
    pub path: String,
    pub size: u64,
    dictionary: usize,
    version: u8,
    crc32: u32,
    packed: Vec<Segment>,
    volumes: Vec<Volume>,
    #[serde(default)]
    incomplete: bool,
}

impl Rar5Member {
    pub fn volume_count(&self) -> usize {
        self.volumes.len()
    }

    pub fn extends(&self, prefix: &Self) -> bool {
        self.path == prefix.path
            && self.size == prefix.size
            && self.dictionary == prefix.dictionary
            && self.version == prefix.version
            && self.volumes.starts_with(&prefix.volumes)
            && self.packed.starts_with(&prefix.packed)
            && (prefix.incomplete || (!self.incomplete && self.crc32 == prefix.crc32))
    }

    pub fn can_decode(&self, progress: Option<&Rar5Progress>) -> bool {
        let budget = self.input_budget(progress);
        // Avoid another checkpoint for a small remainder when a larger prefix will follow.
        budget >= PART_SIZE as u64 || (progress.is_none() && budget != 0)
    }

    pub fn is_prefix(&self) -> bool {
        self.incomplete
    }

    fn input_budget(&self, progress: Option<&Rar5Progress>) -> u64 {
        if !self.incomplete {
            return SLICE_BYTES;
        }
        let offset = progress
            .and_then(|state| state.decoder.as_ref())
            .map_or(0, Rar5Checkpoint::input_offset);
        let received = self.packed.last().map_or(0, |segment| segment.end);
        rar5_prefix_budget(received.saturating_sub(offset)).min(SLICE_BYTES)
    }
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
struct Volume {
    key: String,
    bytes: u64,
}

impl Volumes for &[Volume] {
    async fn locate(&mut self, index: usize) -> Result<(&str, u64)> {
        let volume = self
            .get(index)
            .ok_or(Error::Invalid("missing packed volume"))?;
        Ok((&volume.key, volume.bytes))
    }
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
struct Segment {
    start: u64,
    end: u64,
    volume: usize,
    offset: u64,
    crc32: Option<u32>,
}

#[derive(Deserialize, Serialize)]
pub struct Rar5Progress {
    pub output_bytes: u64,
    crc32: u32,
    verified_input: u64,
    input_crc32: u32,
    decoder: Option<Rar5Checkpoint>,
}

impl Rar5Progress {
    pub fn finished(&self) -> bool {
        self.decoder.is_none()
    }
}

pub(crate) fn may_slice(archive: &RarArchive) -> bool {
    eligible(archive, MIN_MEMBER_BYTES)
}

fn eligible(archive: &RarArchive, minimum: u64) -> bool {
    archive.format() == ArchiveFormat::Rar5
        && archive.len() == 1
        && archive.member_info(0).is_some_and(|info| {
            info.unpacked_size.is_some_and(|size| size >= minimum)
                && !info.is_directory
                && !info.is_encrypted
                && !info.compression.solid
                && info.compression.method != CompressionMethod::Store
                && info.compression.dict_size > crate::MAX_DICTIONARY_BYTES
                && info.compression.dict_size <= nzb_window::MAX_WINDOW_BYTES as u64
        })
}

/// Catalog an independently decodable, checksummed member. Other archives
/// continue through the existing extractor with their existing checksum rules.
pub async fn large_rar5_member<B: RangeStore>(
    store: &B,
    volumes: &[&StagedArtifact],
    cancel: &CancellationToken,
) -> Result<Option<Rar5Member>> {
    match catalog_member(store, volumes, cancel, MIN_MEMBER_BYTES).await {
        // The regular extractor retains its existing archive and password rules.
        Err(Error::Rar(unrar_rs::RarError::Io(error))) => Err(Error::Io(error)),
        Err(
            Error::Format
            | Error::Invalid(_)
            | Error::PasswordRequired
            | Error::PasswordRejected
            | Error::DictionaryTooLarge { .. }
            | Error::Rar(_),
        ) => Ok(None),
        result => result,
    }
}

pub(crate) struct CatalogInput<'a, B> {
    store: &'a B,
    volumes: BTreeMap<&'a str, CatalogVolume>,
}

struct CatalogVolume {
    header: CatalogRange,
    tail: Option<CatalogRange>,
}

struct CatalogRange {
    offset: u64,
    length: usize,
    bytes: OnceCell<Vec<u8>>,
}

impl CatalogRange {
    fn new(offset: u64, size: u64) -> Self {
        Self {
            offset,
            length: (size - offset).min(CATALOG_RANGE_BYTES) as usize,
            bytes: OnceCell::new(),
        }
    }

    async fn prefetch(&self, store: &impl RangeStore, key: &str) {
        if let Ok(bytes) = store.read_range(key, self.offset, self.length).await {
            if bytes.len() == self.length {
                let _ = self.bytes.set(bytes);
            }
        }
    }
}

// Let the existing volume parser walk the prefetched bytes and report the
// first unavailable read. The full catalog still owns validation and retries.
struct CatalogHeader<'a> {
    prefix: io::Cursor<&'a [u8]>,
    size: u64,
    missing_at: Option<u64>,
}

impl Read for CatalogHeader<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let position = self.prefix.position();
        if position >= self.size || out.is_empty() {
            return Ok(0);
        }
        if position >= self.prefix.get_ref().len() as u64 {
            self.missing_at.get_or_insert(position);
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.prefix.read(out)
    }
}

impl Seek for CatalogHeader<'_> {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let from = match from {
            SeekFrom::End(delta) => SeekFrom::Start(
                self.size
                    .checked_add_signed(delta)
                    .ok_or(io::ErrorKind::InvalidInput)?,
            ),
            _ => from,
        };
        self.prefix.seek(from)
    }
}

impl<B: RangeStore> RangeStore for CatalogInput<'_, B> {
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        let Some(range) = self
            .volumes
            .get(key)
            .and_then(|volume| match offset {
                0 => Some(&volume.header),
                _ => volume.tail.as_ref().filter(|tail| tail.offset == offset),
            })
            .filter(|range| range.length == length)
        else {
            return self.store.read_range(key, offset, length).await;
        };
        if let Some(bytes) = range.bytes.get() {
            return Ok(bytes.clone());
        }
        let bytes = self.store.read_range(key, offset, length).await?;
        if bytes.len() == length {
            let _ = range.bytes.set(bytes.clone());
        }
        Ok(bytes)
    }
}

pub(crate) async fn prefetch_catalog<'a, B: RangeStore>(
    store: &'a B,
    volumes: &[&'a StagedArtifact],
    cancel: &CancellationToken,
    minimum: u64,
) -> Result<CatalogInput<'a, B>> {
    // At most 2 MiB of headers and 2 MiB of demanded tails. Walk each prefix
    // independently so split archives can keep four storage reads in flight.
    let packed = volumes
        .iter()
        .fold(0u64, |total, volume| total.saturating_add(volume.bytes()));
    if !(2..=32).contains(&volumes.len()) || packed < minimum {
        return Ok(CatalogInput {
            store,
            volumes: BTreeMap::new(),
        });
    }
    let volumes: BTreeMap<_, _> = volumes
        .iter()
        .filter(|volume| volume.bytes() != 0)
        .map(|volume| {
            let size = volume.bytes();
            let tail = (size - 1) / CATALOG_RANGE_BYTES * CATALOG_RANGE_BYTES;
            (
                volume.key(),
                CatalogVolume {
                    header: CatalogRange::new(0, size),
                    tail: (tail != 0).then(|| CatalogRange::new(tail, size)),
                },
            )
        })
        .collect();
    let cache = KdfCache::new();
    let reads = stream::iter(&volumes)
        .map(|(&key, volume)| {
            let cache = &cache;
            async move {
                volume.header.prefetch(store, key).await;
                if let (Some(bytes), Some(tail)) = (volume.header.bytes.get(), &volume.tail) {
                    let mut probe = CatalogHeader {
                        prefix: io::Cursor::new(bytes.as_slice()),
                        size: tail.offset + tail.length as u64,
                        missing_at: None,
                    };
                    if matches!(read_signature(&mut probe), Ok(ArchiveFormat::Rar5)) {
                        let _ = parse_all_headers_with_kdf_cache(&mut probe, None, cache);
                        if probe.missing_at.is_some_and(|offset| offset >= tail.offset) {
                            tail.prefetch(store, key).await;
                        }
                    }
                }
            }
        })
        .buffer_unordered(4)
        .collect::<()>();
    match select(pin!(cancel.cancelled()), pin!(reads)).await {
        Either::Left(_) => return Err(StorageError::Cancelled.into()),
        Either::Right(_) => {}
    }
    Ok(CatalogInput { store, volumes })
}

pub(crate) async fn catalog_member<B: RangeStore>(
    store: &B,
    volumes: &[&StagedArtifact],
    cancel: &CancellationToken,
    minimum: u64,
) -> Result<Option<Rar5Member>> {
    if volumes.is_empty() || volumes.len() > MAX_VOLUMES {
        return Err(Error::Invalid("invalid RAR volume count"));
    }
    let catalog_store = prefetch_catalog(store, volumes, cancel, minimum).await?;
    let sources = volumes
        .iter()
        .map(|volume| Volume {
            key: volume.key().into(),
            bytes: volume.bytes(),
        })
        .collect::<Vec<_>>();
    let receiver = bridge::start(move |bridge| {
        let sizes = sources
            .iter()
            .map(|volume| volume.bytes)
            .collect::<Vec<_>>();
        let catalog = catalog(Reader::new(bridge.clone(), &sizes)?, minimum, sources)?;
        bridge.emit(Event::Rar5Catalog(catalog))
    })?;
    let mut events = Events {
        store: &catalog_store,
        volumes,
        receiver,
        cancel,
        pool: None::<&()>,
        ahead: None,
        last_read: None,
        packed_volumes: 0,
    };
    match events.next().await? {
        Event::Rar5Catalog(catalog) => Ok(catalog),
        Event::Done(Err(error)) => Err(error),
        _ => Err(Error::Runtime),
    }
}

fn catalog(reader: Reader, minimum: u64, sources: Vec<Volume>) -> Result<Option<Rar5Member>> {
    reader.set_catalog_budget(Some((64 * 1024, 4 * 1024 * 1024)))?;
    let mut volumes = reader.volumes().collect::<Vec<_>>();
    let cache = Arc::new(KdfCache::new());
    if volumes.len() > 1 {
        codecs::order_rar_volumes(&mut volumes, None, &cache)?;
    }
    let order = volumes.iter().map(Reader::volume_index).collect::<Vec<_>>();
    let mut volumes = volumes.into_iter();
    let first = volumes
        .next()
        .ok_or(Error::Invalid("missing first RAR volume"))?;
    let mut archive = codecs::rar_open(first, None, None, cache, crate::MAX_DICTIONARY_BYTES)?;
    if archive.format() != ArchiveFormat::Rar5 || archive.len() != 1 {
        return Ok(None);
    }
    for (index, volume) in volumes.enumerate() {
        archive
            .add_volume(index + 1, Box::new(volume))
            .map_err(Error::Rar)?;
        if archive.len() != 1 {
            return Ok(None);
        }
    }
    if archive.more_volumes() || !archive.is_index_extractable(0) {
        return Err(Error::Invalid("missing RAR volumes"));
    }
    member(&archive, minimum, sources, &order, false)
}

fn member(
    archive: &RarArchive,
    minimum: u64,
    sources: Vec<Volume>,
    order: &[usize],
    incomplete: bool,
) -> Result<Option<Rar5Member>> {
    let info = archive
        .member_info(0)
        .ok_or(Error::Invalid("missing RAR member"))?;
    let Some(size) = info.unpacked_size else {
        return Ok(None);
    };
    if !eligible(archive, minimum)
        || (!incomplete && info.crc32.is_none())
        || info.hash.is_some()
        || info.data_hash_uses_mac
    {
        return Ok(None);
    }
    if info.is_symlink || info.is_hardlink || info.is_file_copy {
        return Err(Error::Invalid("RAR link entry"));
    }
    let path = info.raw_name.replace('\\', "/");
    validate_path(&path)?;
    let mut packed = Vec::new();
    let mut start = 0u64;
    for segment in archive
        .member_segments(0)
        .ok_or(Error::Invalid("missing packed member"))?
    {
        let Some(crc32) = segment.plain_packed_crc32() else {
            return Ok(None);
        };
        let end = start
            .checked_add(segment.data_size)
            .ok_or(Error::Invalid("packed member size"))?;
        let volume = *order
            .get(segment.volume_index)
            .ok_or(Error::Invalid("packed member volume"))?;
        if start != end {
            packed.push(Segment {
                start,
                end,
                volume,
                offset: segment.data_offset,
                crc32,
            });
        } else if crc32.is_some_and(|crc| crc != 0) {
            return Err(Error::Invalid("packed segment checksum mismatch"));
        }
        start = end;
    }
    Ok(Some(Rar5Member {
        path,
        size,
        dictionary: info.compression.dict_size as usize,
        version: info.compression.version,
        crc32: info.crc32.unwrap_or_default(),
        packed,
        volumes: sources,
        incomplete,
    }))
}

/// Report the checked catalog prefix as each volume becomes available. The final
/// update supplies the whole-member CRC and checks the full archive structure.
pub async fn stream_rar5_catalog<B: RangeStore>(
    store: &B,
    source: &impl VolumeSource,
    cancel: &CancellationToken,
    mut update: impl AsyncFnMut(Rar5Member) -> Result<bool>,
) -> Result<bool> {
    let count = source.volume_count();
    if !(2..=MAX_VOLUMES).contains(&count) {
        return Ok(false);
    }
    let receiver = bridge::start(move |bridge| stream_catalog(bridge, count))?;
    let mut events = Events {
        store,
        volumes: StreamingVolumes {
            source,
            ready: vec![None; count],
        },
        receiver,
        cancel,
        pool: None::<&()>,
        ahead: None,
        last_read: None,
        packed_volumes: 0,
    };
    let mut complete = false;
    loop {
        match events.next().await? {
            Event::Rar5Prefix(mut member, received, ack) => {
                for entry in &events.volumes.ready[..received] {
                    let (key, bytes) = entry.as_ref().ok_or(Error::Runtime)?;
                    member.volumes.push(Volume {
                        key: key.clone(),
                        bytes: *bytes,
                    });
                }
                if !update(member).await? {
                    return Ok(false);
                }
                complete = received == count;
                let _ = ack.send(Ok(()));
            }
            Event::Done(result) => return result.map(|()| complete),
            _ => return Err(Error::Runtime),
        }
    }
}

fn stream_catalog(bridge: Bridge, count: usize) -> Result<()> {
    let reader = Reader::new(bridge.clone(), &[])?;
    reader.set_catalog_budget(Some((64 * 1024, 4 * 1024 * 1024)))?;
    let cache = Arc::new(KdfCache::new());
    let mut archive = codecs::rar_open(
        reader.await_volume(0)?,
        None,
        None,
        cache,
        crate::MAX_DICTIONARY_BYTES,
    )?;
    let order: Vec<_> = (0..count).collect();
    for index in 0..count {
        if index != 0 {
            archive
                .add_volume(index, Box::new(reader.await_volume(index)?))
                .map_err(Error::Rar)?;
        }
        let incomplete = index + 1 != count;
        if !eligible(&archive, MIN_MEMBER_BYTES)
            || !archive.has_volume(index)
            || archive.more_volumes() != incomplete
            || archive.is_index_extractable(0) == incomplete
        {
            return Ok(());
        }
        let Some(member) = member(&archive, MIN_MEMBER_BYTES, Vec::new(), &order, incomplete)?
        else {
            return Ok(());
        };
        bridge.call(|ack| Event::Rar5Prefix(member, index + 1, ack))?;
    }
    Ok(())
}

/// A separate invocation reopens the input and dictionary from a committed
/// checkpoint. The sink owns commit and cleanup of the output parts.
pub async fn decode_rar5_range<B: RangeStore>(
    store: &B,
    cancel: &CancellationToken,
    pool: &impl WindowPool,
    member: Rar5Member,
    progress: Option<Rar5Progress>,
    write: impl AsyncFnMut(Vec<u8>) -> Result<()>,
) -> Result<Rar5Progress> {
    decode_rar5_range_with_budget(store, cancel, pool, member, progress, SLICE_BYTES, write).await
}

pub(crate) async fn decode_rar5_range_with_budget<B: RangeStore>(
    store: &B,
    cancel: &CancellationToken,
    pool: &impl WindowPool,
    mut member: Rar5Member,
    progress: Option<Rar5Progress>,
    output_budget: u64,
    mut write: impl AsyncFnMut(Vec<u8>) -> Result<()>,
) -> Result<Rar5Progress> {
    let volumes = std::mem::take(&mut member.volumes);
    let sizes: Vec<_> = volumes.iter().map(|volume| volume.bytes).collect();
    let batches = pool.batches_reads();
    let receiver = bridge::start(move |bridge| {
        let progress = decode(
            bridge.clone(),
            &sizes,
            member,
            progress,
            output_budget,
            batches,
        )?;
        bridge.emit(Event::Rar5Progress(progress))
    })?;
    let mut events = Events {
        store,
        volumes: volumes.as_slice(),
        receiver,
        cancel,
        pool: Some(pool),
        ahead: None,
        last_read: None,
        packed_volumes: volumes.len(),
    };
    loop {
        match events.next().await? {
            Event::Write(bytes, ack) => {
                write(bytes).await?;
                let _ = ack.send(Ok(()));
            }
            Event::Rar5Progress(progress) => return Ok(progress),
            Event::Done(Err(error)) => return Err(error),
            _ => return Err(Error::Runtime),
        }
    }
}

fn decode(
    bridge: Bridge,
    sizes: &[u64],
    member: Rar5Member,
    progress: Option<Rar5Progress>,
    output_budget: u64,
    batches: bool,
) -> Result<Rar5Progress> {
    let input_budget = member.input_budget(progress.as_ref());
    let Rar5Progress {
        output_bytes,
        crc32,
        verified_input,
        input_crc32,
        decoder,
    } = progress.unwrap_or(Rar5Progress {
        output_bytes: 0,
        crc32: 0,
        verified_input: 0,
        input_crc32: 0,
        decoder: None,
    });
    let reader = Reader::new(bridge.clone(), sizes)?;
    reader.set_packed_reads()?;
    let mut input = Packed {
        volumes: reader.volumes().collect(),
        segments: member.packed,
        offset: 0,
        verified: verified_input,
        crc: Hasher::new_with_initial(input_crc32),
    };
    // The resumable extractor decodes a single member, so its one window can
    // use a larger page cache than the per-coder default.
    let allocator = window::RarAllocator(window::factory_with_pages(
        bridge.clone(),
        batches,
        Some(SLICE_CACHE_PAGES),
    ));
    let mut limits = Limits::default();
    limits.max_dict_size = 0;
    let limits = limits
        .with_window_allocator(Arc::new(allocator))
        .with_max_allocated_dict_size(nzb_window::MAX_WINDOW_BYTES as u64);
    let mut output = Output::new(bridge, crc32, output_bytes, member.size);
    let options = Rar5SliceOptions {
        dictionary: member.dictionary,
        version: member.version,
        unpacked: member.size,
        input_budget,
        // Stop just after a multipart boundary when the decoder reaches its
        // output budget. A match can cross the boundary, and a pending filter
        // or the input budget can still leave a larger tail for the caller.
        output_budget: output_budget.saturating_sub(output_bytes % PART_SIZE as u64),
    };
    let slice = decode_rar5_slice(&mut input, &mut output, options, &limits, decoder)
        .map_err(Error::Rar)?;
    output.finish()?;
    let crc32 = output.crc.finalize();
    if slice.emitted != output.written {
        return Err(Error::Invalid("RAR5 output length differs from checkpoint"));
    }
    if slice.checkpoint.is_none()
        && (member.incomplete
            || crc32 != member.crc32
            || input
                .segments
                .iter()
                .any(|segment| segment.end > input.verified && segment.crc32.is_some()))
    {
        return Err(Error::Invalid("RAR5 member checksum mismatch"));
    }
    Ok(Rar5Progress {
        output_bytes: slice.emitted,
        crc32,
        verified_input: input.verified,
        input_crc32: input.crc.finalize(),
        decoder: slice.checkpoint,
    })
}

struct Packed {
    volumes: Vec<Reader>,
    segments: Vec<Segment>,
    offset: u64,
    // The compressed decoder can read ahead of its checkpoint cursor. Skip
    // the already-verified prefix when the next slice fetches it again.
    verified: u64,
    crc: Hasher,
}

impl Packed {
    fn len(&self) -> u64 {
        self.segments.last().map_or(0, |segment| segment.end)
    }
}

impl Read for Packed {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let index = self
            .segments
            .partition_point(|segment| segment.end <= self.offset);
        let Some(segment) = self.segments.get(index) else {
            return Ok(0);
        };
        let volume = self
            .volumes
            .get_mut(segment.volume)
            .ok_or(io::ErrorKind::InvalidData)?;
        let start = segment
            .offset
            .checked_add(self.offset - segment.start)
            .ok_or(io::ErrorKind::InvalidData)?;
        let read = (segment.end - self.offset).min(out.len() as u64) as usize;
        if read == 0 {
            return Ok(0);
        }
        // The decoder refills its bitstream in smaller increments than an R2
        // part. Reuse the reader's aligned cache across those refills so the
        // next range can be fetched while the current range is decoded.
        volume.seek(SeekFrom::Start(start))?;
        volume.read_exact(&mut out[..read])?;
        let end = self.offset + read as u64;
        if end > self.verified {
            let unread = self
                .verified
                .checked_sub(self.offset)
                .ok_or(io::ErrorKind::InvalidData)? as usize;
            if let Some(expected) = segment.crc32 {
                self.crc.update(&out[unread..read]);
                if end == segment.end && std::mem::take(&mut self.crc).finalize() != expected {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "packed segment checksum mismatch",
                    ));
                }
            }
            self.verified = end;
        }
        self.offset = end;
        Ok(read)
    }
}

impl Seek for Packed {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let position = match from {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::Current(delta) => self.offset.checked_add_signed(delta),
            SeekFrom::End(delta) => self.len().checked_add_signed(delta),
        }
        .filter(|&position| position <= self.verified && position <= self.len())
        .ok_or(io::ErrorKind::InvalidInput)?;
        self.offset = position;
        Ok(position)
    }
}

struct Output {
    bridge: Bridge,
    bytes: Vec<u8>,
    crc: Hasher,
    written: u64,
    limit: u64,
}

/// Buffer capacity for the next chunk when `remaining` bytes can still be
/// written: a short tail must not reserve a full chunk, and a member with
/// nothing left needs no buffer at all.
fn output_capacity(remaining: u64) -> usize {
    remaining.min(OUTPUT_CHUNK as u64) as usize
}

impl Output {
    fn new(bridge: Bridge, crc32: u32, written: u64, limit: u64) -> Self {
        Self {
            bridge,
            bytes: Vec::with_capacity(output_capacity(limit.saturating_sub(written))),
            crc: Hasher::new_with_initial(crc32),
            written,
            limit,
        }
    }

    /// Send the last chunk of the slice without allocating a replacement.
    fn finish(&mut self) -> io::Result<()> {
        let bytes = std::mem::take(&mut self.bytes);
        if !bytes.is_empty() {
            self.bridge.call(|ack| Event::Write(bytes, ack))?;
        }
        Ok(())
    }
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = bytes.len().min(OUTPUT_CHUNK - self.bytes.len());
        self.written = self
            .written
            .checked_add(count as u64)
            .filter(|&size| size <= self.limit)
            .ok_or(io::ErrorKind::InvalidData)?;
        self.crc.update(&bytes[..count]);
        self.bytes.extend_from_slice(&bytes[..count]);
        if self.bytes.len() == OUTPUT_CHUNK {
            self.flush()?;
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.bytes.is_empty() {
            let next = Vec::with_capacity(output_capacity(self.limit.saturating_sub(self.written)));
            let bytes = std::mem::replace(&mut self.bytes, next);
            self.bridge.call(|ack| Event::Write(bytes, ack))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prefix(bytes: u64) -> Rar5Member {
        Rar5Member {
            path: "disk.img".into(),
            size: MIN_MEMBER_BYTES,
            dictionary: 128 * 1024 * 1024,
            version: 0,
            crc32: 0,
            packed: vec![Segment {
                start: 0,
                end: bytes,
                volume: 0,
                offset: 64,
                crc32: Some(1),
            }],
            volumes: vec![Volume {
                key: "first".into(),
                bytes: bytes + 64,
            }],
            incomplete: true,
        }
    }

    #[test]
    fn partial_input_leaves_room_for_a_decoder_refill() {
        let refill = 4 * 1024 * 1024;
        assert!(!prefix(refill - 1).can_decode(None));
        assert!(!prefix(refill).can_decode(None));
        assert_eq!(prefix(refill + 1).input_budget(None), 1);
        assert!(prefix(refill + 1).can_decode(None));
        assert_eq!(prefix(SLICE_BYTES * 2).input_budget(None), SLICE_BYTES);
    }

    #[test]
    fn completed_catalog_must_extend_the_decoded_prefix() {
        let first = prefix(32 * 1024 * 1024);
        let mut complete = first.clone();
        complete.volumes.push(Volume {
            key: "second".into(),
            bytes: 256,
        });
        complete.packed.push(Segment {
            start: first.packed[0].end,
            end: first.packed[0].end + 128,
            volume: 1,
            offset: 64,
            crc32: None,
        });
        complete.incomplete = false;
        complete.crc32 = 2;
        assert!(complete.extends(&first));
        assert!(!first.extends(&complete));

        let mut modified = complete.clone();
        modified.crc32 = 3;
        assert!(!modified.extends(&complete));
        let mut modified = complete.clone();
        modified.packed[0].crc32 = Some(3);
        assert!(!modified.extends(&first));
        complete.volumes[0].key = "repaired-first".into();
        assert!(!complete.extends(&first));
    }

    #[cfg(not(target_arch = "wasm32"))]
    mod output_capacity {
        use std::sync::Mutex;

        use super::*;

        // The slice writer sizes each chunk by what its member still has to emit:
        // the tail of a member does not reserve a full chunk, and the end of a
        // slice sends its last chunk without allocating a replacement.
        fn run_output(
            written: u64,
            limit: u64,
            bytes: usize,
            end: impl FnOnce(&mut Output) -> io::Result<()> + Send + 'static,
        ) -> (usize, Vec<usize>) {
            use crate::tests::counting;
            use futures_util::StreamExt;

            let tally = Arc::new(Mutex::new(0));
            let measured = tally.clone();
            let data = vec![7; bytes];
            let mut events = bridge::start(move |bridge| {
                let (result, tally) = counting::measure(|| {
                    let mut output = Output::new(bridge, 0, written, limit);
                    output.write_all(&data)?;
                    end(&mut output)
                });
                *measured.lock().unwrap() = tally.bytes;
                result.map_err(Error::Io)
            })
            .unwrap();
            let mut writes = Vec::new();
            futures_executor::block_on(async {
                loop {
                    match events.next().await.unwrap() {
                        Event::Write(bytes, reply) => {
                            writes.push(bytes.len());
                            reply.send(Ok(())).unwrap();
                        }
                        Event::Done(result) => {
                            result.unwrap();
                            break;
                        }
                        _ => panic!("unexpected RAR5 output event"),
                    }
                }
            });
            let requested = *tally.lock().unwrap();
            (requested, writes)
        }

        #[test]
        fn short_member_tail_requests_only_the_bytes_it_has_left() {
            let (requested, writes) = run_output(0, 4096, 4096, |output| output.finish());
            assert_eq!(writes, [4096]);
            assert_eq!(requested, 4096, "one exact buffer and no replacement");

            // A final flush of a finished member sends its bytes and allocates nothing.
            let (requested, writes) = run_output(0, 4096, 4096, |output| output.flush());
            assert_eq!(writes, [4096]);
            assert_eq!(requested, 4096);
        }

        #[test]
        fn slice_end_does_not_replace_the_last_chunk() {
            // A slice that stops with its member unfinished sends the partial
            // chunk and allocates nothing further.
            let limit = 8 * OUTPUT_CHUNK as u64;
            let (requested, writes) = run_output(0, limit, 4096, |output| output.finish());
            assert_eq!(writes, [4096]);
            assert_eq!(requested, OUTPUT_CHUNK);
        }

        #[test]
        fn full_chunks_keep_their_boundaries_and_size_the_tail() {
            let tail = 4096;
            let limit = (OUTPUT_CHUNK + tail) as u64;
            let (requested, writes) =
                run_output(0, limit, limit as usize, |output| output.finish());
            assert_eq!(writes, [OUTPUT_CHUNK, tail]);
            assert_eq!(requested, OUTPUT_CHUNK + tail);

            // A slice resumed late in a member only reserves what is left.
            let (requested, writes) =
                run_output(limit - 4096, limit, 4096, |output| output.finish());
            assert_eq!(writes, [4096]);
            assert_eq!(requested, 4096);
        }
    }
}

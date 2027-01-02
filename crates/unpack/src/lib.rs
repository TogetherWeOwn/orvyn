mod bridge;
mod codecs;
mod heap;
mod input;
mod output_paths;
mod rar5;
mod window;

use std::{collections::BTreeSet, future::Future, io, ops::AsyncFnMut, pin::pin, pin::Pin};

use futures_channel::{mpsc, oneshot};
use futures_util::{
    future::{select, Either},
    stream, StreamExt,
};
use nzb_storage::{
    fits_in_isolate, part_range, ByteStream, CancellationToken, CleanupJournal, Destination,
    MultipartStore, RangeStore, StagedArtifact, StagingJob, StagingStore, StorageError, PART_SIZE,
};

use bridge::Event;

pub use heap::passing_buffer;
#[cfg(target_arch = "wasm32")]
pub use heap::ArchiveHeap;
pub use output_paths::publication_paths;
pub use rar5::{
    decode_rar5_range, large_rar5_member, stream_rar5_catalog, Rar5Member, Rar5Progress,
};
pub use window::{VolumeSource, WindowPool};

pub type Result<T> = std::result::Result<T, Error>;

pub const MAX_DICTIONARY_BYTES: u64 = 48 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;
const MAX_VOLUMES: usize = 1024;
const OUTPUT_CHUNK: usize = 128 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Rar,
    SevenZip,
    Zip,
    Tar,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("archive I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("invalid archive: {0}")]
    Invalid(&'static str),
    #[error("archive format is unsupported")]
    Format,
    #[error("an archive password is required")]
    PasswordRequired,
    #[error("the archive rejected the supplied password")]
    PasswordRejected,
    #[error("7z password could not be verified or encrypted data is damaged: {0}")]
    EncryptedSevenZip(#[source] sevenz_rust2::Error),
    #[error("archive dictionary or decoder memory requires {required} bytes (limit {limit})")]
    DictionaryTooLarge { required: u64, limit: u64 },
    #[error("RAR extraction failed: {0}")]
    Rar(#[source] unrar_rs::RarError),
    #[error("7z extraction failed: {0}")]
    SevenZip(#[source] sevenz_rust2::Error),
    #[error("ZIP extraction failed: {0}")]
    Zip(#[source] zip::result::ZipError),
    #[error("archive decoder runtime failed")]
    Runtime,
    #[error("large RAR5 member requires staged volumes")]
    RequiresCheckpoint,
}

impl Error {
    pub fn is_password_error(&self) -> bool {
        matches!(
            self,
            Self::PasswordRequired
                | Self::PasswordRejected
                | Self::EncryptedSevenZip(_)
                | Self::Rar(
                    unrar_rs::RarError::InvalidPassword | unrar_rs::RarError::WrongPassword { .. }
                )
                | Self::SevenZip(sevenz_rust2::Error::MaybeBadPassword(_))
                | Self::Zip(zip::result::ZipError::InvalidPassword)
        )
    }
}

/// The password provider is called once after format detection. Supply volumes
/// in logical order where their headers do not identify their position.
pub async fn extract<B: StagingStore + RangeStore, J: CleanupJournal>(
    store: &B,
    job: &mut StagingJob<'_, B, J>,
    volumes: &[&StagedArtifact],
    destination: &Destination<'_, impl MultipartStore, impl MultipartStore>,
    prefix: &str,
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
) -> Result<usize> {
    let staged = stage_archive(store, job, volumes, prefix, password, cancel).await?;
    let paths = staged
        .iter()
        .map(|(path, _)| path.as_str())
        .collect::<Vec<_>>();
    let paths = publication_paths(prefix, &paths)?;
    for (index, key) in &paths {
        job.publish(&staged[*index].1, key, destination).await?;
    }
    Ok(paths.len())
}

/// Decode and validate an entire archive group before returning any publishable outputs.
pub async fn stage_archive<B: StagingStore + RangeStore, J: CleanupJournal>(
    store: &B,
    job: &mut StagingJob<'_, B, J>,
    volumes: &[&StagedArtifact],
    prefix: &str,
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
) -> Result<Vec<(String, StagedArtifact)>> {
    stage_archive_with_pool(store, job, volumes, prefix, password, cancel, None::<&()>).await
}

pub async fn stage_archive_with_pool<B: StagingStore + RangeStore, J: CleanupJournal>(
    store: &B,
    job: &mut StagingJob<'_, B, J>,
    volumes: &[&StagedArtifact],
    prefix: &str,
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
    pool: Option<&impl WindowPool>,
) -> Result<Vec<(String, StagedArtifact)>> {
    decode_outputs(
        store,
        volumes,
        prefix,
        password,
        cancel,
        pool,
        async |key: &str, size, output| stage_entry(job, key, size, output).await,
    )
    .await
    .map(with_paths)
}

/// Send each entry to a caller-selected sink. The stream ends successfully
/// only after the decoder has checked that entry's checksum. The sink refuses
/// repeated paths, because a list of them here would hold every path once more.
pub async fn decode_outputs<T>(
    store: &impl RangeStore,
    volumes: &[&StagedArtifact],
    prefix: &str,
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
    pool: Option<&impl WindowPool>,
    sink: impl for<'a> AsyncFnMut(&'a str, u64, ByteStream<'a>) -> Result<T>,
) -> Result<Vec<T>> {
    if !prefix.is_empty() {
        validate_path(prefix)?;
    }
    let mut volumes = volumes.to_vec();
    let events = archive_events(store, &mut volumes, password, cancel, pool).await?;
    write_output(events, prefix, sink).await
}

/// Check the decoded bytes and paths without writing any extracted objects.
pub async fn verify_archive<B: RangeStore>(
    store: &B,
    volumes: &[&StagedArtifact],
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
    pool: Option<&impl WindowPool>,
) -> Result<()> {
    let mut volumes = volumes.to_vec();
    let mut events = archive_events(store, &mut volumes, password, cancel, pool).await?;
    let mut paths = BTreeSet::new();
    loop {
        match events.next().await? {
            Event::Begin(path, _, ack) => {
                check_path(&mut paths, &path)?;
                let _ = ack.send(Ok(()));
            }
            Event::Write(_, ack) | Event::End(ack) => {
                let _ = ack.send(Ok(()));
            }
            Event::Done(result) => return result,
            _ => return Err(Error::Invalid("unexpected decoder output")),
        }
    }
}

/// Find complete, unambiguous numbered sets among otherwise ungrouped RAR
/// volumes. A set still goes through ordinary extraction and checksum checks.
pub async fn opaque_rar_sets<B: RangeStore>(
    store: &B,
    volumes: &[&StagedArtifact],
    cancel: &CancellationToken,
) -> Result<Vec<Vec<usize>>> {
    if volumes.len() < 2 || volumes.len() > MAX_VOLUMES {
        return Ok(Vec::new());
    }
    let sizes = volumes.iter().map(|file| file.bytes()).collect::<Vec<_>>();
    let catalog_store = rar5::prefetch_catalog(store, volumes, cancel, 0).await?;
    let (send, receive) = oneshot::channel();
    let receiver = bridge::start(move |bridge| {
        let reader = input::Reader::new(bridge, &sizes)?;
        let mut probes = Vec::with_capacity(sizes.len());
        for mut volume in reader.volumes() {
            volume.set_catalog_budget(Some((64 * 1024, 256 * 1024)))?;
            probes.push(unrar_rs::probe_volume(&mut volume).ok());
        }
        let _ = send.send(codecs::opaque_rar_sets(&probes));
        Ok(())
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
    let Event::Done(result) = events.next().await? else {
        return Err(Error::Runtime);
    };
    result?;
    receive.await.map_err(|_| Error::Runtime)
}

async fn archive_events<'a, B: RangeStore, P: WindowPool>(
    store: &'a B,
    volumes: &'a mut [&'a StagedArtifact],
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &'a CancellationToken,
    pool: Option<&'a P>,
) -> Result<Events<'a, B, P, &'a [&'a StagedArtifact]>> {
    if volumes.is_empty()
        || volumes.len() > MAX_VOLUMES
        || volumes.iter().any(|volume| volume.bytes() == 0)
    {
        return Err(Error::Invalid("invalid archive volume list"));
    }
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    let format = identify(volumes, store, cancel).await?;
    let password = password(format).filter(|value| !value.is_empty());
    let sizes: Vec<_> = volumes.iter().map(|volume| volume.bytes()).collect();
    let paged = pool.map(|pool| (pool.heap_limit(), pool.batches_reads()));
    let receiver = bridge::start(move |bridge| {
        codecs::decode(
            format,
            sizes,
            password.as_deref(),
            bridge,
            paged,
            MAX_DICTIONARY_BYTES,
        )
    })?;
    Ok(Events {
        store,
        volumes: &*volumes,
        receiver,
        cancel,
        pool,
        ahead: None,
        last_read: None,
        packed_volumes: 0,
    })
}

/// List ZIP or 7z member paths from the catalog without decoding entries.
pub async fn catalog_paths(
    store: &impl RangeStore,
    volumes: &[&StagedArtifact],
    cancel: &CancellationToken,
) -> Result<Vec<String>> {
    let mut volumes = volumes.to_vec();
    let format = identify(&mut volumes, store, cancel).await?;
    let sizes = volumes
        .iter()
        .map(|volume| volume.bytes())
        .collect::<Vec<_>>();
    let (send, receive) = oneshot::channel();
    let receiver = bridge::start(move |bridge| {
        let _ = send.send(codecs::catalog_paths(format, &sizes, &bridge));
        Ok(())
    })?;
    let mut events = Events {
        store,
        volumes: volumes.as_slice(),
        receiver,
        cancel,
        pool: None::<&()>,
        ahead: None,
        last_read: None,
        packed_volumes: 0,
    };
    let Event::Done(result) = events.next().await? else {
        return Err(Error::Runtime);
    };
    result?;
    receive.await.map_err(|_| Error::Runtime)?
}

/// A ZIP member stored without compression or encryption. Its body is the
/// byte range `offset..offset + size` of the archive's concatenated volumes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMember {
    pub path: String,
    pub offset: u64,
    pub size: u64,
    pub crc32: u32,
}

#[derive(Debug)]
pub struct StoredZip {
    volumes: Vec<(String, u64)>,
    volume_offsets: Vec<u64>,
    /// Members in catalog order, with the output prefix applied to each path.
    pub members: Vec<StoredMember>,
}

impl StoredZip {
    fn new(volumes: Vec<(String, u64)>, members: Vec<StoredMember>) -> Self {
        let mut volume_offsets = Vec::with_capacity(volumes.len() + 1);
        let mut end = 0u64;
        volume_offsets.push(end);
        for (_, size) in &volumes {
            end = end.saturating_add(*size);
            volume_offsets.push(end);
        }
        Self {
            volumes,
            volume_offsets,
            members,
        }
    }

    /// Staged volume keys and sizes in archive order.
    pub fn volumes(&self) -> &[(String, u64)] {
        &self.volumes
    }

    fn volume_pieces(
        &self,
        offset: u64,
        length: u64,
    ) -> impl Iterator<Item = (usize, u64, u64)> + '_ {
        let end = offset.saturating_add(length);
        let first = self.volume_offsets[1..].partition_point(|&stop| stop <= offset);
        let mut position = offset;
        self.volume_offsets[first..]
            .windows(2)
            .enumerate()
            .map_while(move |(index, bounds)| {
                if position == end {
                    return None;
                }
                let next = end.min(bounds[1]);
                let piece = (first + index, position - bounds[0], next - position);
                position = next;
                Some(piece)
            })
            .filter(|&(_, _, length)| length != 0)
    }

    /// Split `length` bytes at logical `offset` of the concatenated volumes
    /// into `(key, offset, length)` ranges of at most `limit` bytes that do
    /// not cross a volume boundary.
    pub fn ranges(&self, offset: u64, length: u64, limit: u64) -> Vec<(String, u64, usize)> {
        let mut ranges = Vec::new();
        let limit = limit.max(1);
        for (index, mut start, mut remaining) in self.volume_pieces(offset, length) {
            while remaining != 0 {
                let length = remaining.min(limit);
                ranges.push((self.volumes[index].0.clone(), start, length as usize));
                start += length;
                remaining -= length;
            }
        }
        ranges
    }

    /// Split `length` bytes at logical `offset` of the concatenated volumes
    /// into one `(volume index, offset, length)` piece per volume they touch.
    pub fn pieces(&self, offset: u64, length: u64) -> Vec<(usize, u64, u64)> {
        self.volume_pieces(offset, length).collect()
    }

    /// Return the single volume range that satisfies an S3 `UploadPartCopy` for a
    /// multipart slice of `length` bytes, or `None` if the slice spans volumes or
    /// its source volume is at or below `min_copy_source`.
    pub fn copyable_part(
        &self,
        offset: u64,
        length: u64,
        min_copy_source: u64,
    ) -> Option<(usize, u64, u64)> {
        let pieces = self.pieces(offset, length);
        match pieces.as_slice() {
            [(volume, start, copied)]
                if *copied == length && self.volumes[*volume].1 > min_copy_source =>
            {
                Some((*volume, *start, *copied))
            }
            _ => None,
        }
    }

    /// Return whether at least one multipart slice of the selected members can be
    /// satisfied by `UploadPartCopy`.
    pub fn has_copyable_part<'a>(
        &self,
        members: impl IntoIterator<Item = &'a StoredMember>,
        min_copy_source: u64,
    ) -> bool {
        if self
            .volumes
            .iter()
            .all(|(_, size)| *size <= min_copy_source)
        {
            return false;
        }
        let part_size = nzb_storage::PART_SIZE as u64;
        let max_parts = nzb_storage::MAX_PARTS as u64;
        let members: Vec<_> = members.into_iter().collect();
        if members
            .iter()
            .any(|member| member.size.div_ceil(part_size) > max_parts)
        {
            return false;
        }
        members.into_iter().any(|member| {
            let mut offset = 0u64;
            while offset < member.size {
                let length = (member.size - offset).min(part_size);
                if self
                    .copyable_part(member.offset + offset, length, min_copy_source)
                    .is_some()
                {
                    return true;
                }
                offset += length;
            }
            false
        })
    }
}

#[cfg(test)]
mod copy_plan_tests {
    use super::*;

    const MIN_COPY_SOURCE: u64 = 5 * 1024 * 1024;

    fn member(offset: u64, size: u64) -> StoredMember {
        StoredMember {
            path: "sample.bin".into(),
            offset,
            size,
            crc32: 0,
        }
    }

    #[test]
    fn skips_composition_when_16_mib_member_spans_two_8_mib_volumes() {
        let half = 8 * 1024 * 1024;
        let layout = StoredZip::new(
            vec![("vol0".into(), half), ("vol1".into(), half)],
            vec![member(0, nzb_storage::PART_SIZE as u64)],
        );
        assert!(!layout.has_copyable_part(&layout.members, MIN_COPY_SOURCE));
    }

    #[test]
    fn skips_composition_when_volumes_are_small_or_members_are_empty() {
        let small = StoredZip::new(
            vec![("vol0".into(), MIN_COPY_SOURCE)],
            vec![member(0, MIN_COPY_SOURCE)],
        );
        assert!(!small.has_copyable_part(&small.members, MIN_COPY_SOURCE));

        let empty = StoredZip::new(
            vec![("vol0".into(), MIN_COPY_SOURCE + 1)],
            vec![member(0, 0)],
        );
        assert!(!empty.has_copyable_part(&empty.members, MIN_COPY_SOURCE));

        let too_many_parts = nzb_storage::PART_SIZE as u64 * (nzb_storage::MAX_PARTS as u64 + 1);
        let oversized = StoredZip::new(
            vec![("vol0".into(), too_many_parts)],
            vec![member(0, too_many_parts)],
        );
        assert!(!oversized.has_copyable_part(&oversized.members, MIN_COPY_SOURCE));
    }

    #[test]
    fn allows_composition_when_a_later_part_fits_inside_one_large_volume() {
        let vol_size = 10 * 1024 * 1024;
        let member_size = 2 * vol_size;
        let layout = StoredZip::new(
            vec![("vol0".into(), vol_size), ("vol1".into(), vol_size)],
            vec![member(0, member_size)],
        );
        let second_len = member_size - nzb_storage::PART_SIZE as u64;
        assert_eq!(
            layout.copyable_part(nzb_storage::PART_SIZE as u64, second_len, MIN_COPY_SOURCE),
            Some((1, nzb_storage::PART_SIZE as u64 - vol_size, second_len))
        );
        assert!(layout.has_copyable_part(&layout.members, MIN_COPY_SOURCE));
    }
}

/// CRC-32 of a stored member's bytes. Where `part_crcs` knows the CRC-32 of
/// every `PART_SIZE` slice of a volume, whole slices inside the member are
/// combined without reading them; only the member's unaligned ends and
/// volumes without such checksums are read.
pub async fn stored_member_crc<'a>(
    store: &impl RangeStore,
    layout: &StoredZip,
    member: &StoredMember,
    part_crcs: impl Fn(&str) -> Option<&'a [u32]>,
    cancel: &CancellationToken,
) -> Result<u32> {
    let slice = nzb_storage::PART_SIZE as u64;
    let pieces = layout.pieces(member.offset, member.size);
    if pieces.iter().map(|piece| piece.2).sum::<u64>() != member.size {
        return Err(Error::Invalid("ZIP member extends past its volumes"));
    }
    let mut runs = Vec::new();
    for (index, start, length) in pieces {
        let (key, size) = &layout.volumes[index];
        let crcs = part_crcs(key).filter(|crcs| crcs.len() as u64 == size.div_ceil(slice));
        let (mut position, end) = (start, start + length);
        while position < end {
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled.into());
            }
            let first = position / slice * slice;
            let stop = (first + slice).min(*size);
            match crcs {
                Some(crcs) if position == first && stop <= end => {
                    runs.push((crcs[(first / slice) as usize], stop - first));
                    position = stop;
                }
                _ => {
                    let until = stop.min(end);
                    let length = (until - position) as usize;
                    let bytes = store.read_range(key, position, length).await?;
                    if bytes.len() != length {
                        return Err(StorageError::SizeMismatch {
                            expected: length as u64,
                            actual: bytes.len() as u64,
                        }
                        .into());
                    }
                    runs.push((crc32fast::hash(&bytes), length as u64));
                    position = until;
                }
            }
        }
    }
    Ok(combine_crc32(&runs))
}

/// The CRC-32 of consecutive byte runs from each run's CRC-32 and length.
pub fn combine_crc32(parts: &[(u32, u64)]) -> u32 {
    let mut whole = crc32fast::Hasher::new();
    for &(crc, length) in parts {
        whole.combine(&crc32fast::Hasher::new_with_initial_len(crc, length));
    }
    whole.finalize()
}

/// Locate the member bodies of a ZIP archive whose members are all stored
/// without compression or encryption. Returns `None` for any other archive.
/// Callers copy the ranges and must check each member's CRC-32.
pub async fn stored_zip(
    store: &impl RangeStore,
    volumes: &[&StagedArtifact],
    prefix: &str,
    cancel: &CancellationToken,
) -> Result<Option<StoredZip>> {
    if !prefix.is_empty() {
        validate_path(prefix)?;
    }
    let mut volumes = volumes.to_vec();
    if volumes.is_empty()
        || volumes.len() > MAX_VOLUMES
        || volumes.iter().any(|volume| volume.bytes() == 0)
    {
        return Err(Error::Invalid("invalid archive volume list"));
    }
    if identify(&mut volumes, store, cancel).await? != Format::Zip {
        return Ok(None);
    }
    let sizes = volumes
        .iter()
        .map(|volume| volume.bytes())
        .collect::<Vec<_>>();
    let total = sizes.iter().sum::<u64>();
    let (send, receive) = oneshot::channel();
    let receiver = bridge::start(move |bridge| {
        let _ = send.send(codecs::stored_zip(&sizes, &bridge));
        Ok(())
    })?;
    let mut events = Events {
        store,
        volumes: volumes.as_slice(),
        receiver,
        cancel,
        pool: None::<&()>,
        ahead: None,
        last_read: None,
        packed_volumes: 0,
    };
    let Event::Done(result) = events.next().await? else {
        return Err(Error::Runtime);
    };
    result?;
    let Some(mut members) = receive.await.map_err(|_| Error::Runtime)?? else {
        return Ok(None);
    };
    let mut paths = BTreeSet::new();
    for member in &mut members {
        check_path(&mut paths, &member.path)?;
        if member
            .offset
            .checked_add(member.size)
            .is_none_or(|end| end > total)
        {
            return Err(Error::Invalid("ZIP member extends beyond input"));
        }
        if !prefix.is_empty() {
            member.path = format!("{prefix}/{}", member.path);
        }
    }
    Ok(Some(StoredZip::new(
        volumes
            .iter()
            .map(|volume| (volume.key().to_owned(), volume.bytes()))
            .collect(),
        members,
    )))
}

fn signature_format(signature: &[u8]) -> Option<Format> {
    match signature {
        [b'R', b'a', b'r', b'!', 0x1a, 7, 0 | 1, ..] => Some(Format::Rar),
        [b'7', b'z', 0xbc, 0xaf, 0x27, 0x1c, ..] => Some(Format::SevenZip),
        [b'P', b'K', 3, 4, ..] | [b'P', b'K', 7, 8, ..] | [b'P', b'K', 5, 6, ..] => {
            Some(Format::Zip)
        }
        _ => None,
    }
}

pub fn is_index_bundle(input: &[u8]) -> bool {
    signature_format(input).is_some()
}

/// Read a single-volume bundle of NZBs without writing archive members to R2.
/// Discard other members within the same aggregate expansion budget.
pub async fn index_bundle(
    input: &[u8],
    password: Option<String>,
    entry_limit: usize,
    index_limit: usize,
    total_limit: usize,
) -> Result<Option<Vec<(String, Vec<u8>)>>> {
    let Some(format) = signature_format(input) else {
        return Ok(None);
    };
    const MAX_INTAKE_DICTIONARY: u64 = 8 * 1024 * 1024;
    let size = input.len() as u64;
    let mut decoder = bridge::start(move |bridge| {
        codecs::decode(
            format,
            vec![size],
            password.as_deref(),
            bridge,
            None,
            MAX_INTAKE_DICTIONARY,
        )
    })?;
    let mut entries = Vec::new();
    let mut paths = BTreeSet::new();
    let mut remaining = total_limit as u64;
    let mut current: Option<(String, u64, Option<Vec<u8>>)> = None;
    while let Some(event) = decoder.next().await {
        match event {
            Event::VolumeSize(0, reply) => {
                let _ = reply.send(Ok(size));
            }
            Event::Read(0, offset, length, reply)
                if offset <= size && length as u64 <= size - offset =>
            {
                let offset = offset as usize;
                let _ = reply.send(Ok(input[offset..offset + length].to_vec()));
            }
            Event::Begin(path, size, reply) if current.is_none() => {
                validate_path(&path)?;
                if paths.len() >= entry_limit || !paths.insert(path.clone()) || size > remaining {
                    return Err(Error::Invalid("bundle exceeds member or expansion limits"));
                }
                remaining -= size;
                let name = path.rsplit('/').next().unwrap_or(&path);
                let bytes = if name.to_ascii_lowercase().ends_with(".nzb") {
                    if size == 0 || size > index_limit as u64 {
                        return Err(Error::Invalid("NZB in bundle exceeds size limits"));
                    }
                    Some(Vec::new())
                } else {
                    None
                };
                current = Some((name.to_owned(), size, bytes));
                let _ = reply.send(Ok(()));
            }
            Event::Write(chunk, reply) => {
                let (_, remaining, output) = current
                    .as_mut()
                    .ok_or(Error::Invalid("missing bundle member"))?;
                if chunk.len() as u64 > *remaining {
                    return Err(Error::Invalid(
                        "decoded bundle member exceeds its declared size",
                    ));
                }
                *remaining -= chunk.len() as u64;
                if let Some(output) = output {
                    output.extend_from_slice(&chunk);
                }
                let _ = reply.send(Ok(()));
            }
            Event::End(reply) => {
                let (name, remaining, output) = current
                    .take()
                    .ok_or(Error::Invalid("missing bundle member"))?;
                if remaining != 0 {
                    return Err(Error::Invalid("decoded bundle member size mismatch"));
                }
                if let Some(output) = output {
                    entries.push((name, output));
                }
                let _ = reply.send(Ok(()));
            }
            Event::Done(result) => {
                result?;
                if current.is_some() || entries.is_empty() {
                    return Err(Error::Invalid("bundle contains no complete NZB"));
                }
                return Ok(Some(entries));
            }
            _ => return Err(Error::Invalid("unexpected bundle decoder event")),
        }
    }
    Err(Error::Runtime)
}

async fn identify(
    volumes: &mut [&StagedArtifact],
    store: &impl RangeStore,
    cancel: &CancellationToken,
) -> Result<Format> {
    for (index, volume) in volumes.iter().enumerate() {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let signature = store
            .read_range(volume.key(), 0, volume.bytes().min(512) as usize)
            .await?;
        if signature.starts_with(b"PK\x05\x06") && volumes.len() != 1 {
            continue;
        }
        let Some(format) = signature_format(&signature).or_else(|| {
            (volumes.len() == 1 && codecs::is_tar_header(&signature)).then_some(Format::Tar)
        }) else {
            continue;
        };
        volumes[..=index].rotate_right(1);
        return Ok(format);
    }
    Err(Error::Format)
}

/// Open each RAR volume when its download commits. One decoder and its solid
/// history are retained across the group. Output remains staged until verified.
pub async fn stage_streaming_rar<B: StagingStore + RangeStore, J: CleanupJournal>(
    store: &B,
    job: &mut StagingJob<'_, B, J>,
    source: &impl VolumeSource,
    prefix: &str,
    password: Option<String>,
    cancel: &CancellationToken,
    pool: &impl WindowPool,
) -> Result<Vec<(String, StagedArtifact)>> {
    let count = source.volume_count();
    if count == 0 || count > MAX_VOLUMES {
        return Err(Error::Invalid("invalid archive volume count"));
    }
    validate_path(prefix)?;
    let heap = pool.heap_limit();
    let batch_reads = pool.batches_reads();
    let password = password.filter(|value| !value.is_empty());
    let receiver = bridge::start(move |bridge| {
        codecs::decode_streaming_rar(count, password.as_deref(), bridge, heap, batch_reads)
    })?;
    let events = Events {
        store,
        volumes: StreamingVolumes {
            source,
            ready: vec![None; count],
        },
        receiver,
        cancel,
        pool: Some(pool),
        ahead: None,
        last_read: None,
        packed_volumes: 0,
    };
    write_output(events, prefix, async |key: &str, size, output| {
        stage_entry(job, key, size, output).await
    })
    .await
    .map(with_paths)
}

/// Reads each path back from the object key that ends with it. While the decoder runs, a second copy of every
/// path would take its memory.
fn with_paths(outputs: Vec<(usize, StagedArtifact)>) -> Vec<(String, StagedArtifact)> {
    outputs
        .into_iter()
        .map(|(length, artifact)| {
            let key = artifact.key();
            (key[key.len() - length..].to_owned(), artifact)
        })
        .collect()
}

async fn stage_entry(
    job: &mut StagingJob<'_, impl StagingStore, impl CleanupJournal>,
    key: &str,
    size: u64,
    output: ByteStream<'_>,
) -> Result<(usize, StagedArtifact)> {
    let artifact = job
        .stage_sized(&format!("unpacked/{key}"), size, output)
        .await
        .map_err(|error| match error {
            StorageError::SizeMismatch { .. } => Error::Invalid("decoded entry size mismatch"),
            error => error.into(),
        })?;
    Ok((key.len(), artifact))
}

async fn write_output<T>(
    mut events: Events<'_, impl RangeStore, impl WindowPool, impl Volumes>,
    prefix: &str,
    mut sink: impl for<'a> AsyncFnMut(&'a str, u64, ByteStream<'a>) -> Result<T>,
) -> Result<Vec<T>> {
    let mut outputs = Vec::new();

    loop {
        match events.next().await? {
            Event::Begin(path, size, ack) => {
                validate_path(&path)?;
                let key = if prefix.is_empty() {
                    path
                } else {
                    format!("{prefix}/{path}")
                };
                if outputs.len() == MAX_ENTRIES {
                    return Err(Error::Invalid("too many archive entries"));
                }
                let _ = ack.send(Ok(()));
                let mut end = None;
                let mut decode_error = None;
                let output = stream::unfold(
                    (&mut events, &mut end, &mut decode_error),
                    |(events, end, decode_error)| async move {
                        match events.next().await {
                            Ok(Event::Write(bytes, ack)) => {
                                let _ = ack.send(Ok(()));
                                Some((Ok(bytes), (events, end, decode_error)))
                            }
                            Ok(Event::End(ack)) => {
                                *end = Some(ack);
                                None
                            }
                            event => {
                                let error = match event {
                                    Ok(Event::Done(Err(error))) | Err(error) => error,
                                    _ => Error::Invalid("entry ended before checksum verification"),
                                };
                                let message = error.to_string();
                                *decode_error = Some(error);
                                Some((
                                    Err(StorageError::Backend {
                                        operation: "extract archive",
                                        message,
                                    }),
                                    (events, end, decode_error),
                                ))
                            }
                        }
                    },
                );
                match sink(&key, size, Box::pin(output)).await {
                    Ok(output) => {
                        outputs.push(output);
                        let ack = end.ok_or(Error::Invalid("entry ended without verification"))?;
                        let _ = ack.send(Ok(()));
                    }
                    Err(error) => return Err(decode_error.unwrap_or(error)),
                }
            }
            Event::Done(result) => {
                result?;
                return Ok(outputs);
            }
            _ => return Err(Error::Invalid("unexpected decoder output")),
        }
    }
}

fn check_path(paths: &mut BTreeSet<String>, path: &str) -> Result<()> {
    validate_path(path)?;
    if paths.len() == MAX_ENTRIES || !paths.insert(path.to_owned()) {
        return Err(Error::Invalid("duplicate path or too many entries"));
    }
    Ok(())
}

/// The key, size and ETag of one archive volume.
type Located<'a> = (&'a str, u64, Option<&'a str>);

trait Volumes {
    async fn locate(&mut self, index: usize) -> Result<Located<'_>>;
}

impl Volumes for &[&StagedArtifact] {
    async fn locate(&mut self, index: usize) -> Result<Located<'_>> {
        let artifact = self
            .get(index)
            .ok_or(Error::Invalid("missing archive volume"))?;
        Ok((artifact.key(), artifact.bytes(), artifact.etag()))
    }
}

struct StreamingVolumes<'a, V> {
    source: &'a V,
    ready: Vec<Option<StagedArtifact>>,
}

impl<V: VolumeSource> Volumes for StreamingVolumes<'_, V> {
    async fn locate(&mut self, index: usize) -> Result<Located<'_>> {
        let current = self
            .ready
            .get_mut(index)
            .ok_or(Error::Invalid("unexpected archive volume"))?;
        if current.is_none() {
            *current = Some(self.source.volume(index).await?);
        }
        let artifact = current.as_ref().expect("volume is ready");
        Ok((artifact.key(), artifact.bytes(), artifact.etag()))
    }
}

struct Events<'a, S, P, V> {
    store: &'a S,
    volumes: V,
    receiver: mpsc::UnboundedReceiver<Event>,
    cancel: &'a CancellationToken,
    pool: Option<&'a P>,
    ahead: Option<Ahead<'a>>,
    last_read: Option<(usize, u64)>,
    packed_volumes: usize,
}

type RangeRead<'a> = Pin<Box<dyn Future<Output = nzb_storage::Result<Vec<u8>>> + 'a>>;

struct Ahead<'a> {
    volume: usize,
    offset: u64,
    length: usize,
    read: RangeRead<'a>,
    bytes: Option<nzb_storage::Result<Vec<u8>>>,
}

impl<'a, S: RangeStore, P: WindowPool, V: Volumes> Events<'a, S, P, V> {
    async fn receive(&mut self) -> Result<Event> {
        loop {
            let pending = self.ahead.as_mut().filter(|ahead| ahead.bytes.is_none());
            let event = match pending {
                Some(ahead) => {
                    let incoming = select(self.receiver.next(), ahead.read.as_mut());
                    match select(pin!(self.cancel.cancelled()), incoming).await {
                        Either::Left(_) => return Err(StorageError::Cancelled.into()),
                        Either::Right((Either::Left((event, _)), _)) => event,
                        Either::Right((Either::Right((bytes, _)), _)) => {
                            ahead.bytes = Some(bytes);
                            continue;
                        }
                    }
                }
                None => match select(pin!(self.cancel.cancelled()), self.receiver.next()).await {
                    Either::Left(_) => return Err(StorageError::Cancelled.into()),
                    Either::Right((event, _)) => event,
                },
            };
            return event.ok_or(Error::Runtime);
        }
    }

    async fn read(&mut self, volume: usize, offset: u64, length: usize) -> Result<Vec<u8>> {
        let ahead = self
            .ahead
            .take()
            .filter(|ahead| (ahead.volume, ahead.offset, ahead.length) == (volume, offset, length));
        let sequential = self.packed_volumes != 0 || self.last_read == Some((volume, offset));
        self.last_read = Some((volume, offset + length as u64));
        let bytes = match ahead {
            Some(Ahead {
                bytes: Some(Ok(bytes)),
                ..
            }) => bytes,
            Some(Ahead {
                read, bytes: None, ..
            }) => match select(pin!(self.cancel.cancelled()), read).await {
                Either::Left(_) => return Err(StorageError::Cancelled.into()),
                Either::Right((Ok(bytes), _)) => bytes,
                Either::Right((Err(_), _)) => self.read_now(volume, offset, length).await?,
            },
            _ => self.read_now(volume, offset, length).await?,
        };
        if sequential {
            let (key, size, etag) = locate(&mut self.volumes, self.cancel, volume).await?;
            let packed = input::packed_range(offset, size) == (offset, length);
            let range = if packed {
                input::packed_range
            } else {
                part_range
            };
            // Memory may still have to grow for a packed read. Whole parts have their place in the region.
            let room = if packed { 2 * length } else { length };
            if range(offset, size) != (offset, length) || !fits_in_isolate(PART_SIZE + room) {
                return Ok(bytes);
            }
            let mut next = offset + length as u64;
            let mut next_volume = volume;
            let (mut key, mut size) = (key.to_owned(), size);
            let mut etag = etag.map(str::to_owned);
            if next == size && volume + 1 < self.packed_volumes {
                next_volume += 1;
                next = 0;
                let (next_key, next_size, next_etag) =
                    locate(&mut self.volumes, self.cancel, next_volume).await?;
                key = next_key.to_owned();
                size = next_size;
                etag = next_etag.map(str::to_owned);
            }
            let (start, length) = range(next, size);
            if start == next && length > 0 {
                let store = self.store;
                self.ahead = Some(Ahead {
                    volume: next_volume,
                    offset: start,
                    length,
                    read: Box::pin(async move {
                        store
                            .read_staged(&key, etag.as_deref(), start, length)
                            .await
                    }),
                    bytes: None,
                });
            }
        }
        Ok(bytes)
    }

    async fn read_now(&mut self, volume: usize, offset: u64, length: usize) -> Result<Vec<u8>> {
        let (key, size, etag) = locate(&mut self.volumes, self.cancel, volume).await?;
        if offset > size || length as u64 > size - offset {
            return Err(Error::Invalid("range exceeds archive volume"));
        }
        match select(
            pin!(self.cancel.cancelled()),
            pin!(self.store.read_staged(key, etag, offset, length)),
        )
        .await
        {
            Either::Left(_) => Err(StorageError::Cancelled.into()),
            Either::Right((bytes, _)) => Ok(bytes?),
        }
    }

    async fn next(&mut self) -> Result<Event> {
        loop {
            let event = self.receive().await?;
            match event {
                Event::VolumeSize(volume, reply) => {
                    let (_, size, _) = locate(&mut self.volumes, self.cancel, volume).await?;
                    let _ = reply.send(Ok(size));
                }
                Event::Read(volume, offset, length, reply) => {
                    let bytes = self.read(volume, offset, length).await?;
                    let _ = reply.send(Ok(bytes));
                }
                Event::ReadAhead(first, second, reply) => {
                    let (key, size, etag) =
                        locate(&mut self.volumes, self.cancel, first.volume).await?;
                    if first.offset > size || first.length as u64 > size - first.offset {
                        return Err(Error::Invalid("range exceeds archive volume"));
                    }
                    let (first_key, first_etag) = (key.to_owned(), etag.map(str::to_owned));
                    let (key, size, etag) =
                        locate(&mut self.volumes, self.cancel, second.volume).await?;
                    if second.offset > size || second.length as u64 > size - second.offset {
                        return Err(Error::Invalid("range exceeds archive volume"));
                    }
                    let (bytes, ahead) = futures_util::future::join(
                        self.store.read_staged(
                            &first_key,
                            first_etag.as_deref(),
                            first.offset,
                            first.length,
                        ),
                        self.store
                            .read_staged(key, etag, second.offset, second.length),
                    )
                    .await;
                    let _ = reply.send(Ok((bytes?, ahead.ok())));
                }
                Event::ReadPage(window, page, reply) => {
                    let pool = self.pool.ok_or(Error::Runtime)?;
                    let _ = reply.send(pool.read(window, page).await);
                }
                Event::ReadFragments(window, fragments, reply) => {
                    let pool = self.pool.ok_or(Error::Runtime)?;
                    let _ = reply.send(pool.read_fragments(window, &fragments).await);
                }
                Event::WritePage(window, page, bytes, reply) => {
                    let pool = self.pool.ok_or(Error::Runtime)?;
                    let written = pool.write(window, page, &bytes).await;
                    let _ = reply.send(written.map(|()| bytes));
                }
                Event::WritePagePair(window, pages, reply) => {
                    let pool = self.pool.ok_or(Error::Runtime)?;
                    let [(first, first_bytes), (second, second_bytes)] = pages;
                    let written = pool
                        .write_pair(window, [(first, &first_bytes), (second, &second_bytes)])
                        .await;
                    let _ = reply.send(written.map(|()| second_bytes));
                }
                Event::ReleaseWindow(window) => {
                    let pool = self.pool.ok_or(Error::Runtime)?;
                    pool.release(window).await;
                }
                event => return Ok(event),
            }
        }
    }
}

async fn locate<'a>(
    volumes: &'a mut impl Volumes,
    cancel: &CancellationToken,
    index: usize,
) -> Result<Located<'a>> {
    match select(pin!(cancel.cancelled()), pin!(volumes.locate(index))).await {
        Either::Left(_) => Err(StorageError::Cancelled.into()),
        Either::Right((volume, _)) => volume,
    }
}

fn validate_path(path: &str) -> Result<()> {
    if path.len() > 1024
        || path.contains(['\\', ':'])
        || path.chars().any(char::is_control)
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        || path.starts_with("_staging/")
        || path == "_staging"
    {
        return Err(Error::Invalid("unsafe output path"));
    }
    Ok(())
}

struct Output<'a> {
    bridge: &'a bridge::Bridge,
    buffer: Vec<u8>,
    remaining: u64,
}

impl<'a> Output<'a> {
    fn begin(bridge: &'a bridge::Bridge, path: String, size: u64) -> io::Result<Self> {
        bridge.call(|reply| Event::Begin(path, size, reply))?;
        Ok(Self {
            bridge,
            buffer: Vec::with_capacity(output_capacity(size)),
            remaining: size,
        })
    }

    fn finish(mut self) -> io::Result<()> {
        if self.remaining != 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "decoded entry was shorter than declared",
            ));
        }
        let bytes = std::mem::take(&mut self.buffer);
        if !bytes.is_empty() {
            self.bridge.call(|reply| Event::Write(bytes, reply))?;
        }
        self.bridge.call(Event::End)
    }
}

fn output_capacity(remaining: u64) -> usize {
    remaining.min(OUTPUT_CHUNK as u64) as usize
}

impl io::Write for Output<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.remaining {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "decoded entry exceeded declared size",
            ));
        }
        let count = bytes.len().min(OUTPUT_CHUNK - self.buffer.len());
        self.buffer.extend_from_slice(&bytes[..count]);
        self.remaining -= count as u64;
        if self.buffer.len() == OUTPUT_CHUNK {
            self.flush()?;
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let next = Vec::with_capacity(output_capacity(self.remaining));
            let bytes = std::mem::replace(&mut self.buffer, next);
            self.bridge.call(|reply| Event::Write(bytes, reply))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

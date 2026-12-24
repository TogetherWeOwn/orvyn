use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

use md5::{Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact, StorageError, MAX_RANGE_BYTES};

use crate::{Digest, Error, Result, Window, MAX_BLOCKS, MAX_FILES};

pub(crate) const MAGIC: &[u8; 8] = b"PAR2\0PKT";
const MAIN: &[u8; 16] = b"PAR 2.0\0Main\0\0\0\0";
const FILE_DESC: &[u8; 16] = b"PAR 2.0\0FileDesc";
const IFSC: &[u8; 16] = b"PAR 2.0\0IFSC\0\0\0\0";
const CREATOR: &[u8; 16] = b"PAR 2.0\0Creator\0";
pub(crate) const RECOVERY: &[u8; 16] = b"PAR 2.0\0RecvSlic";
const HEADER: usize = 64;
const MAX_NAME: usize = 4096;
const MAX_CREATOR: usize = 4096;

/// Identify a set from the first packet header. Full packet checksums
/// must still be verified by `RecoverySet::read`.
pub fn probe_set_id(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() < HEADER || !bytes.starts_with(MAGIC) {
        return None;
    }
    let length = u64_at(bytes, 8);
    if length < HEADER as u64 || !length.is_multiple_of(4) || !bytes[48..].starts_with(b"PAR 2.0\0")
    {
        return None;
    }
    Some(array_at(bytes, 32))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct SliceChecksum {
    pub md5: Digest,
    pub crc32: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct File {
    pub id: Digest,
    /// Original PAR2 filename bytes, without alignment padding.
    pub name: Vec<u8>,
    pub length: u64,
    pub md5: Digest,
    pub first_16k_md5: Digest,
    pub slices: Vec<SliceChecksum>,
}

/// The file each filename describes across the recovery sets of one job.
/// Verified and repaired files are kept by name, so two descriptions sharing
/// a name would let one output replace the other.
#[derive(Debug, Default)]
pub struct FileNames(BTreeMap<Vec<u8>, (Digest, Digest)>);

impl FileNames {
    /// Records each file's ID and whole-file MD5 under its name; false when a
    /// name already describes other contents, in this set or an earlier one.
    /// The ID covers only the name, length and first 16 KiB, so sets can
    /// share an ID for files that differ after that.
    pub fn claim(&mut self, files: &[File]) -> bool {
        files.iter().all(|file| {
            let described = (file.id, file.md5);
            *self.0.entry(file.name.clone()).or_insert(described) == described
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Main {
    block_size: u64,
    recoverable: usize,
    files: Vec<Digest>,
}

/// A recovery slice whose packet matched its checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RecoverySlice {
    pub(crate) volume: usize,
    pub(crate) offset: u64,
}

/// Hashes a range of a staged file. True when all its bytes are zero.
pub(crate) async fn hash_range(
    store: &impl RangeStore,
    artifact: &StagedArtifact,
    range: std::ops::Range<u64>,
    checksum: &mut Md5,
    cancel: &CancellationToken,
) -> Result<bool> {
    let mut position = range.start;
    let mut blank = true;
    while position < range.end {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let length = (range.end - position).min(MAX_RANGE_BYTES as u64) as usize;
        let bytes = store.read_range(artifact.key(), position, length).await?;
        if bytes.len() != length {
            return Err(StorageError::SizeMismatch {
                expected: length as u64,
                actual: bytes.len() as u64,
            }
            .into());
        }
        blank &= bytes.iter().all(|&byte| byte == 0);
        checksum.update(&bytes);
        position += length as u64;
    }
    Ok(blank)
}

#[derive(Debug)]
pub struct RecoverySet<'a> {
    id: Digest,
    block_size: u64,
    recoverable: usize,
    files: Vec<File>,
    creator: Option<Vec<u8>>,
    pub(crate) recovery: BTreeMap<u16, RecoverySlice>,
    pub(crate) volumes: &'a [&'a StagedArtifact],
    /// The volume and range of an intact copy of each packet but the recovery slices, by checksum.
    pub(crate) copies: BTreeMap<Digest, (usize, Range<u64>)>,
    layouts: Vec<Layout>,
}

/// What the headers in a volume say about a range that no packet checksum proves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Claim {
    /// No header covers it.
    Nothing,
    Slice,
    /// Another packet with this checksum.
    Packet(Digest),
}

/// A range of a volume that is not inside a packet with a matching checksum.
#[derive(Debug, PartialEq, Eq)]
pub struct Unproven {
    pub(crate) range: Range<u64>,
    pub(crate) claim: Claim,
    /// Recovery slices whose header is before the range.
    pub(crate) slices: u32,
}

/// How the packets of a set cover one volume.
#[derive(Debug, Default)]
struct Layout {
    unproven: Vec<Unproven>,
    /// Recovery slices so far.
    slices: u32,
    /// End of the last well-formed packet.
    end: u64,
}

impl Layout {
    fn unproven(&mut self, range: Range<u64>, claim: Claim) {
        self.unproven.push(Unproven {
            range,
            claim,
            slices: self.slices,
        });
    }

    fn gap(&mut self, end: u64) {
        if end > self.end {
            self.unproven(self.end..end, Claim::Nothing);
        }
    }
}

#[derive(Default)]
struct Index {
    id: Option<Digest>,
    main: Option<Main>,
    files: BTreeMap<Digest, File>,
    checksums: BTreeMap<Digest, Vec<SliceChecksum>>,
    slice_count: usize,
    creator: Option<Vec<u8>>,
    recovery: BTreeMap<u16, RecoverySlice>,
    copies: BTreeMap<Digest, (usize, Range<u64>)>,
    layouts: Vec<Layout>,
}

impl<'a> RecoverySet<'a> {
    /// Index ordered PAR2 volumes. The first valid Main packet selects the recovery set.
    pub async fn read(
        store: &impl RangeStore,
        volumes: &'a [&'a StagedArtifact],
        cancel: &CancellationToken,
    ) -> Result<Self> {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let mut index = Index::default();
        let mut first_reader = None;
        for (number, volume) in volumes.iter().enumerate() {
            let mut reader = Window::new(store, volume);
            match index.read_volume(&mut reader, number, cancel, true).await {
                Err(Error::Storage(error)) if !matches!(error, StorageError::Cancelled) => {}
                result => result?,
            }
            if index.main.is_some() {
                if number == 0 {
                    first_reader = Some(reader);
                }
                break;
            }
        }
        if index.main.is_none() {
            return Err(Error::MissingIndex("missing main packet"));
        }
        for (number, volume) in volumes.iter().enumerate() {
            let mut reader = first_reader
                .take()
                .unwrap_or_else(|| Window::new(store, volume));
            let result = index.read_volume(&mut reader, number, cancel, false).await;
            match result {
                Err(Error::Storage(error)) if !matches!(error, StorageError::Cancelled) => {
                    index.layouts.push(Layout::default());
                    index.recovery.retain(|_, slice| slice.volume != number);
                    index.copies.retain(|_, copy| copy.0 != number);
                }
                result => result?,
            }
        }
        index.finish(volumes)
    }

    pub fn id(&self) -> Digest {
        self.id
    }

    pub fn block_size(&self) -> u64 {
        self.block_size
    }

    pub fn files(&self) -> &[File] {
        &self.files
    }

    pub fn recoverable_files(&self) -> usize {
        self.recoverable
    }

    pub fn creator(&self) -> Option<&[u8]> {
        self.creator.as_deref()
    }

    /// The ranges of a volume that no packet checksum proves, in order. `gaps` are the ranges that
    /// did not arrive, in order. None if bytes that arrived whole are not of this set, so that the
    /// volume is another file.
    ///
    /// A packet header proves nothing about the bytes after it, and neither does the length of a
    /// range. Only `RepairPlan::accounts_for` can prove that these ranges hold packets.
    pub fn unproven(&self, volume: usize, gaps: &[(u64, u64)]) -> Option<&[Unproven]> {
        let layout = &self.layouts[volume];
        let damaged = |part: &Unproven| {
            gaps.iter()
                .any(|&(start, end)| start < part.range.end && part.range.start < end)
        };
        (layout.end + layout.unproven.len() as u64 != 0 && layout.unproven.iter().all(damaged))
            .then_some(&layout.unproven)
    }

    /// Recovery slices whose packets match their checksums.
    pub fn recovery_slices(&self) -> usize {
        self.recovery.len()
    }
}

impl Index {
    async fn read_volume(
        &mut self,
        reader: &mut Window<'_, impl RangeStore>,
        volume: usize,
        cancel: &CancellationToken,
        find_main: bool,
    ) -> Result<()> {
        let size = reader.artifact.bytes();
        let mut layout = Layout::default();
        self.layouts.truncate(volume);
        let mut position = 0;
        let mut hash_budget = size.saturating_mul(2);
        while let Some(candidate) = find_packet(reader, position, cancel).await? {
            position = candidate + 1;
            let mut header = [0; HEADER];
            reader.fill(candidate, &mut header).await?;
            let length = u64_at(&header, 8);
            let Some(end) = candidate.checked_add(length).filter(|&end| end <= size) else {
                continue;
            };
            if length < HEADER as u64 || !length.is_multiple_of(4) || length > hash_budget {
                continue;
            }

            let set_id = array_at(&header, 32);
            if self.id.is_some_and(|id| id != set_id) {
                continue;
            }
            let packet_type: &[u8; 16] = &array_at(&header, 48);
            if find_main && packet_type != MAIN {
                continue;
            }
            let start = candidate + HEADER as u64;
            let body_size = end - start;
            if packet_type == RECOVERY
                && self
                    .main
                    .as_ref()
                    .is_none_or(|main| body_size.checked_sub(4) != Some(main.block_size))
            {
                continue;
            }
            let retained = match packet_type {
                MAIN => 12 + 16 * MAX_FILES,
                FILE_DESC => 56 + MAX_NAME,
                IFSC => 16 + 20 * MAX_BLOCKS,
                CREATOR => MAX_CREATOR,
                RECOVERY => 4,
                _ => 0,
            };
            hash_budget -= length;
            let mut body = vec![0; body_size.min(retained as u64) as usize];
            let mut checksum = Md5::new();
            checksum.update(&header[32..]);
            let mut offset = start;
            let mut copied = 0;
            while offset < end {
                if cancel.is_cancelled() {
                    return Err(StorageError::Cancelled.into());
                }
                let bytes = reader
                    .at(offset, (end - offset).min(MAX_RANGE_BYTES as u64) as usize)
                    .await?;
                checksum.update(bytes);
                let count = bytes.len().min(body.len() - copied);
                body[copied..copied + count].copy_from_slice(&bytes[..count]);
                copied += count;
                offset += bytes.len() as u64;
            }
            let expected = array_at(&header, 16);
            let intact = checksum.finalize()[..] == expected;
            if !intact && !packet_type.starts_with(b"PAR 2.0\0") {
                continue;
            }
            layout.gap(candidate);
            layout.end = layout.end.max(end);
            if !intact {
                let claim = if packet_type == RECOVERY {
                    Claim::Slice
                } else {
                    Claim::Packet(expected)
                };
                layout.unproven(candidate..end, claim);
            }
            layout.slices += u32::from(packet_type == RECOVERY);
            if !intact {
                continue;
            }
            position = end;
            if packet_type != RECOVERY {
                self.copies
                    .entry(expected)
                    .or_insert((volume, candidate..end));
            }
            if retained == 0 {
                continue;
            }
            if packet_type != RECOVERY && body_size > retained as u64 {
                return Err(Error::Limit("packet metadata"));
            }
            self.id = Some(set_id);
            match packet_type {
                MAIN => {
                    self.add_main(set_id, &body)?;
                    if find_main {
                        return Ok(());
                    }
                }
                FILE_DESC => self.add_file(&body)?,
                IFSC => self.add_checksums(&body)?,
                CREATOR => {
                    self.creator
                        .get_or_insert_with(|| trim_padding(&body).to_vec());
                }
                RECOVERY => {
                    // GF(2^16) coefficients repeat with period 65535.
                    let exponent = (u32_at(&body, 0) % 65_535) as u16;
                    self.recovery.entry(exponent).or_insert(RecoverySlice {
                        volume,
                        offset: start + 4,
                    });
                }
                _ => unreachable!(),
            }
        }
        layout.gap(size);
        self.layouts.push(layout);
        Ok(())
    }

    fn add_main(&mut self, id: Digest, body: &[u8]) -> Result<()> {
        if body.len() < 12 || !(body.len() - 12).is_multiple_of(16) || Md5::digest(body)[..] != id {
            return Err(Error::Invalid("main packet"));
        }
        let block_size = u64_at(body, 0);
        let recoverable = u32_at(body, 8) as usize;
        let files = body[12..].as_chunks::<16>().0.to_vec();
        if block_size == 0 || !block_size.is_multiple_of(4) || recoverable > files.len() {
            return Err(Error::Invalid("main packet layout"));
        }
        if files.iter().collect::<BTreeSet<_>>().len() != files.len() {
            return Err(Error::Invalid("duplicate file ID in main packet"));
        }
        let main = Main {
            block_size,
            recoverable,
            files,
        };
        if self.main.as_ref().is_some_and(|old| old != &main) {
            return Err(Error::Invalid("conflicting main packets"));
        }
        self.main = Some(main);
        Ok(())
    }

    fn add_file(&mut self, body: &[u8]) -> Result<()> {
        if body.len() <= 56 {
            return Err(Error::Invalid("file description length"));
        }
        let name = trim_padding(&body[56..]);
        if name.is_empty() || name.contains(&0) {
            return Err(Error::Invalid("file description name"));
        }
        let id = array_at(body, 0);
        if Md5::digest(&body[32..56 + name.len()])[..] != id {
            return Err(Error::Invalid("file description ID"));
        }
        let file = File {
            id,
            name: name.to_vec(),
            length: u64_at(body, 48),
            md5: array_at(body, 16),
            first_16k_md5: array_at(body, 32),
            slices: Vec::new(),
        };
        if let Some(old) = self.files.get(&id) {
            if old != &file {
                return Err(Error::Invalid("conflicting file descriptions"));
            }
            return Ok(());
        }
        if self.files.len() == MAX_FILES {
            return Err(Error::Limit("file descriptions"));
        }
        self.files.insert(id, file);
        Ok(())
    }

    fn add_checksums(&mut self, body: &[u8]) -> Result<()> {
        if body.len() < 16 || !(body.len() - 16).is_multiple_of(20) {
            return Err(Error::Invalid("slice checksum layout"));
        }
        let id = array_at(body, 0);
        let checksums = body[16..]
            .as_chunks::<20>()
            .0
            .iter()
            .map(|entry| SliceChecksum {
                md5: array_at(entry, 0),
                crc32: u32_at(entry, 16),
            });
        if let Some(old) = self.checksums.get(&id) {
            if !checksums.eq(old.iter().copied()) {
                return Err(Error::Invalid("conflicting slice checksums"));
            }
            return Ok(());
        }
        if self.checksums.len() == MAX_FILES || self.slice_count + checksums.len() > MAX_BLOCKS {
            return Err(Error::Limit("slice checksums"));
        }
        self.slice_count += checksums.len();
        self.checksums.insert(id, checksums.collect());
        Ok(())
    }

    fn finish<'a>(mut self, volumes: &'a [&'a StagedArtifact]) -> Result<RecoverySet<'a>> {
        let (Some(main), Some(id)) = (self.main, self.id) else {
            return Err(Error::MissingIndex("missing main packet"));
        };
        let mut files = Vec::with_capacity(main.files.len());
        let mut blocks = 0;
        for (index, id) in main.files.into_iter().enumerate() {
            let mut file = self
                .files
                .remove(&id)
                .ok_or(Error::MissingIndex("missing file description"))?;
            let checksums = self.checksums.remove(&id);
            if index < main.recoverable {
                let count = file.length.div_ceil(main.block_size);
                if count > 0 && checksums.is_none() {
                    return Err(Error::MissingIndex("missing slice checksums"));
                }
                if count != checksums.as_ref().map_or(0, Vec::len) as u64 {
                    return Err(Error::Invalid("mismatched slice checksums"));
                }
                blocks += count as usize;
            }
            file.slices = checksums.unwrap_or_default();
            files.push(file);
        }
        if blocks > MAX_BLOCKS {
            return Err(Error::Limit("source blocks"));
        }
        Ok(RecoverySet {
            id,
            block_size: main.block_size,
            recoverable: main.recoverable,
            files,
            creator: self.creator,
            recovery: self.recovery,
            volumes,
            copies: self.copies,
            layouts: self.layouts,
        })
    }
}

async fn find_packet(
    reader: &mut Window<'_, impl RangeStore>,
    mut position: u64,
    cancel: &CancellationToken,
) -> Result<Option<u64>> {
    let mut boundary = [0; 2 * (MAGIC.len() - 1)];
    let mut carry = 0;
    let size = reader.artifact.bytes();
    while size.saturating_sub(position.saturating_sub(carry as u64)) >= HEADER as u64 {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let bytes = reader.at(position, MAX_RANGE_BYTES).await?;
        if bytes.is_empty() {
            break;
        }
        let head = bytes.len().min(MAGIC.len() - 1);
        boundary[carry..carry + head].copy_from_slice(&bytes[..head]);
        if let Some(offset) = memchr::memmem::find(&boundary[..carry + head], MAGIC) {
            let candidate = position - carry as u64 + offset as u64;
            return Ok((size - candidate >= HEADER as u64).then_some(candidate));
        }
        if let Some(offset) = memchr::memmem::find(bytes, MAGIC) {
            let candidate = position + offset as u64;
            return Ok((size - candidate >= HEADER as u64).then_some(candidate));
        }
        carry = head;
        boundary[..carry].copy_from_slice(&bytes[bytes.len() - carry..]);
        position += bytes.len() as u64;
    }
    Ok(None)
}

fn trim_padding(bytes: &[u8]) -> &[u8] {
    let length = bytes
        .iter()
        .rposition(|&byte| byte != 0)
        .map_or(0, |last| last + 1);
    &bytes[..length]
}

fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> [u8; N] {
    let mut array = [0; N];
    array.copy_from_slice(&bytes[offset..offset + N]);
    array
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(array_at(bytes, offset))
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(array_at(bytes, offset))
}

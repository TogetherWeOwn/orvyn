use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
};

use md5::{Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact, StorageError, MAX_RANGE_BYTES};

use crate::{Digest, Error, Result, Window, MAX_BLOCKS, MAX_FILES};

pub(crate) const MAGIC: &[u8; 8] = b"PAR2\0PKT";
pub(crate) const MAIN: &[u8; 16] = b"PAR 2.0\0Main\0\0\0\0";
pub(crate) const FILE_DESC: &[u8; 16] = b"PAR 2.0\0FileDesc";
const IFSC: &[u8; 16] = b"PAR 2.0\0IFSC\0\0\0\0";
const CREATOR: &[u8; 16] = b"PAR 2.0\0Creator\0";
pub(crate) const RECOVERY: &[u8; 16] = b"PAR 2.0\0RecvSlic";
pub(crate) const HEADER: usize = 64;
const MAX_NAME: usize = 4096;
const MAX_CREATOR: usize = 4096;
const MAX_BLOCK_BYTES: u64 = 512 * 1024 * 1024;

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
    /// PAR2 filename as UTF-8, without alignment padding. Older tools wrote other encodings,
    /// so each invalid sequence is U+FFFD, as in the yEnc name of the same file.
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
        let bytes = store
            .read_staged(artifact.key(), artifact.etag(), position, length)
            .await?;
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
    layouts: Vec<Vec<Part>>,
}

/// What the packet header at the start of a range says that the range is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Claim {
    /// It has no header.
    Nothing,
    /// The recovery slice with this exponent.
    Slice(u32),
    /// Another packet, with this checksum.
    Packet(Digest),
}

/// A range of a volume. The parts of a volume are in order and cover all of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Part {
    pub(crate) range: Range<u64>,
    pub(crate) claim: Claim,
    /// Whether it is a packet that matches its checksum.
    pub(crate) intact: bool,
}

/// The most parts that are listed for one volume. A set has at most 65,535 slices.
const MAX_PARTS: usize = 1 << 18;

/// Stands for the start and for the end of a volume in the order of its packets.
pub(crate) const EDGE: Digest = [0; 16];

/// Adds the unclaimed range before `end`.
fn gap(parts: &mut Vec<Part>, covered: u64, end: u64) {
    if covered < end {
        parts.push(Part {
            range: covered..end,
            claim: Claim::Nothing,
            intact: false,
        });
    }
}

/// Which packet comes after which in the volumes of a set, without the slices.
pub(crate) struct Order {
    /// The pairs of neighbours, in order.
    pub(crate) pairs: Vec<(Digest, Digest)>,
    /// The packets of which a volume shows the next one, and those of which it shows the one before.
    /// The other pairs follow from how programs repeat packets.
    pub(crate) followed: BTreeSet<Digest>,
    pub(crate) preceded: BTreeSet<Digest>,
}

/// Which packet comes after which in the intact parts of the volumes, without the slices.
///
/// Programs repeat these packets in the same order, so the first one also comes after the last one.
/// The last one of a volume can be a packet that is not repeated, so the first one also comes after
/// the one before that. If no volume shows its start or its end, the first or the last packet that
/// is left of each volume stands for it.
fn order(layouts: &[Vec<Part>]) -> Order {
    let mut pairs = Vec::new();
    for parts in layouts.iter().filter(|parts| !parts.is_empty()) {
        let mut last = Some(EDGE);
        for part in parts {
            match part.claim {
                Claim::Slice(_) => {}
                Claim::Packet(packet) if part.intact => {
                    pairs.extend(last.map(|last| (last, packet)));
                    last = Some(packet);
                }
                _ => last = None,
            }
        }
        pairs.extend(last.map(|last| (last, EDGE)));
    }
    let known = |parts: &Vec<Part>, last: bool| {
        let mut packets = parts.iter().filter_map(|part| match part.claim {
            Claim::Packet(packet) if part.intact => Some(packet),
            _ => None,
        });
        if last {
            packets.next_back()
        } else {
            packets.next()
        }
    };
    let followed = pairs.iter().map(|pair| pair.0).collect();
    let preceded = pairs.iter().map(|pair| pair.1).collect();
    if pairs.iter().all(|pair| pair.0 != EDGE) {
        pairs.extend(
            layouts
                .iter()
                .filter_map(|parts| Some((EDGE, known(parts, false)?))),
        );
    }
    if pairs.iter().all(|pair| pair.1 != EDGE) {
        pairs.extend(
            layouts
                .iter()
                .filter_map(|parts| Some((known(parts, true)?, EDGE))),
        );
    }
    pairs.sort_unstable();
    pairs.dedup();
    let mut ends: Vec<_> = before(&pairs, EDGE);
    ends.extend(
        ends.clone()
            .into_iter()
            .flat_map(|packet| before(&pairs, packet)),
    );
    let starts: Vec<_> = after(&pairs, EDGE).map(|pair| pair.1).collect();
    for end in ends.into_iter().filter(|end| *end != EDGE) {
        pairs.extend(starts.iter().map(|&start| (end, start)));
    }
    pairs.sort_unstable();
    pairs.dedup();
    Order {
        pairs,
        followed,
        preceded,
    }
}

fn before(pairs: &[(Digest, Digest)], packet: Digest) -> Vec<Digest> {
    pairs
        .iter()
        .filter(|pair| pair.1 == packet)
        .map(|pair| pair.0)
        .collect()
}

fn after(
    pairs: &[(Digest, Digest)],
    packet: Digest,
) -> impl Iterator<Item = &(Digest, Digest)> + '_ {
    pairs[pairs.partition_point(|pair| pair.0 < packet)..]
        .iter()
        .take_while(move |pair| pair.0 == packet)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    Full,
    FindMain,
    Described,
}

#[derive(Default)]
struct Index {
    id: Option<Digest>,
    main: Option<Main>,
    files: BTreeMap<Digest, File>,
    described: Vec<File>,
    checksums: BTreeMap<Digest, Vec<SliceChecksum>>,
    slice_count: usize,
    creator: Option<Vec<u8>>,
    recovery: BTreeMap<u16, RecoverySlice>,
    copies: BTreeMap<Digest, (usize, Range<u64>)>,
    layouts: Vec<Vec<Part>>,
}

impl<'a> RecoverySet<'a> {
    /// Index ordered PAR2 volumes. The first valid Main packet selects the recovery set.
    /// An unreadable volume is skipped, unless a packet is missing: it may hold that
    /// packet, so the caller gets the storage error and can try again.
    pub async fn read(
        store: &impl RangeStore,
        volumes: &'a [&'a StagedArtifact],
        cancel: &CancellationToken,
    ) -> Result<Self> {
        Self::read_index(store, Index::default(), volumes, cancel).await
    }

    /// Like `read`, for the set with this ID. The volumes can also hold packets of other sets.
    pub async fn read_set(
        store: &impl RangeStore,
        id: Digest,
        volumes: &'a [&'a StagedArtifact],
        cancel: &CancellationToken,
    ) -> Result<Self> {
        let index = Index {
            id: Some(id),
            ..Index::default()
        };
        Self::read_index(store, index, volumes, cancel).await
    }

    async fn read_index(
        store: &impl RangeStore,
        mut index: Index,
        volumes: &'a [&'a StagedArtifact],
        cancel: &CancellationToken,
    ) -> Result<Self> {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let mut first_reader = None;
        let mut unread = None;
        for (number, volume) in volumes.iter().enumerate() {
            let mut reader = Window::new(store, volume);
            match index
                .read_volume(&mut reader, number, cancel, ReadMode::FindMain)
                .await
            {
                Err(Error::Storage(error)) if !matches!(error, StorageError::Cancelled) => {
                    unread = Some(error);
                }
                result => result?,
            }
            if index.main.is_some() {
                if number == 0 {
                    first_reader = Some(reader);
                }
                break;
            }
        }
        if index.main.is_some() {
            unread = None;
            for (number, volume) in volumes.iter().enumerate() {
                let mut reader = first_reader
                    .take()
                    .unwrap_or_else(|| Window::new(store, volume));
                let result = index
                    .read_volume(&mut reader, number, cancel, ReadMode::Full)
                    .await;
                match result {
                    Err(Error::Storage(error)) if !matches!(error, StorageError::Cancelled) => {
                        index.layouts.push(Vec::new());
                        index.recovery.retain(|_, slice| slice.volume != number);
                        index.copies.retain(|_, copy| copy.0 != number);
                        unread = Some(error);
                    }
                    result => result?,
                }
            }
        }
        match (index.finish(volumes), unread) {
            (Err(Error::MissingIndex(_)), Some(error)) => Err(error.into()),
            (result, _) => result,
        }
    }

    /// The ID in the first valid Main packet; `None` when no volume holds one.
    /// An unreadable volume is an error only when no other volume holds a Main packet,
    /// and then the storage error is the one returned.
    pub async fn find_id(
        store: &impl RangeStore,
        volumes: impl IntoIterator<Item = &StagedArtifact>,
        cancel: &CancellationToken,
    ) -> Result<Option<Digest>> {
        let mut result = Ok(None);
        for volume in volumes {
            let mut index = Index::default();
            let mut reader = Window::new(store, volume);
            match index
                .read_volume(&mut reader, 0, cancel, ReadMode::FindMain)
                .await
            {
                Ok(()) if index.main.is_some() => return Ok(index.id),
                Err(error @ Error::Storage(StorageError::Cancelled)) => return Err(error),
                Err(error) if !matches!(result, Err(Error::Storage(_))) => result = Err(error),
                Ok(()) | Err(_) => {}
            }
        }
        result
    }

    /// The files that the intact file description packets of a set describe, also when the set has
    /// no Main packet or is refused for another reason.
    pub async fn described(
        store: &impl RangeStore,
        id: Digest,
        volumes: &[&StagedArtifact],
        cancel: &CancellationToken,
    ) -> Result<Vec<File>> {
        let mut index = Index {
            id: Some(id),
            ..Index::default()
        };
        for (number, volume) in volumes.iter().enumerate() {
            let mut reader = Window::new(store, volume);
            index
                .read_volume(&mut reader, number, cancel, ReadMode::Described)
                .await?;
        }
        Ok(index.described)
    }

    pub fn id(&self) -> Digest {
        self.id
    }

    /// Whether a volume has a packet of this set, or `None` if it could not be read.
    pub fn holds(&self, volume: usize) -> Option<bool> {
        let parts = &self.layouts[volume];
        (!parts.is_empty()).then(|| parts.iter().any(|part| part.intact))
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

    /// Whether a volume can hold packets of this set and nothing else. `gaps` are the ranges that did
    /// not arrive. False if bytes that arrived whole are not of this set, so that the volume is
    /// another file.
    ///
    /// A packet header proves nothing about the bytes after it, and neither does the length of a
    /// range. Only `RepairPlan::accounts_for` can prove that a volume with gaps is one of the set.
    pub fn may_hold(&self, volume: usize, gaps: &[(u64, u64)]) -> bool {
        let parts = &self.layouts[volume];
        !parts.is_empty()
            && parts.iter().all(|part| {
                part.intact
                    || gaps
                        .iter()
                        .any(|&(start, end)| start < part.range.end && part.range.start < end)
            })
    }

    pub(crate) fn parts(&self, volume: usize) -> &[Part] {
        &self.layouts[volume]
    }

    /// Which packet comes after which, without the slices, in order.
    pub(crate) fn order(&self) -> Order {
        order(&self.layouts)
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
        mode: ReadMode,
    ) -> Result<()> {
        let size = reader.artifact.bytes();
        let mut parts: Vec<Part> = Vec::new();
        let mut covered = 0;
        self.layouts.truncate(volume);
        let mut position = 0;
        let mut hash_budget = size.saturating_mul(2);
        while let Some(candidate) = find_packet(reader, position, cancel).await? {
            position = candidate + 1;
            let mut header = [0; HEADER];
            reader.fill(candidate, &mut header).await?;
            let set_id = array_at(&header, 32);
            let same_set = self.id.is_none_or(|id| id == set_id);
            let packet_type: &[u8; 16] = &array_at(&header, 48);
            let length = u64_at(&header, 8);
            let Some(end) = candidate.checked_add(length).filter(|&end| end <= size) else {
                if mode == ReadMode::Described && same_set && packet_type == FILE_DESC {
                    return Err(Error::Invalid("damaged file description"));
                }
                continue;
            };
            if length < HEADER as u64 || !length.is_multiple_of(4) {
                if mode == ReadMode::Described && same_set && packet_type == FILE_DESC {
                    return Err(Error::Invalid("damaged file description"));
                }
                continue;
            }
            if length > hash_budget {
                if mode == ReadMode::Described {
                    return Err(Error::Limit("packet scan"));
                }
                continue;
            }
            if !same_set && mode != ReadMode::Described {
                continue;
            }
            if mode == ReadMode::FindMain && packet_type != MAIN {
                continue;
            }
            let start = candidate + HEADER as u64;
            let body_size = end - start;
            if mode == ReadMode::Full
                && packet_type == RECOVERY
                && self
                    .main
                    .as_ref()
                    .is_none_or(|main| body_size.checked_sub(4) != Some(main.block_size))
            {
                continue;
            }
            let retained = if mode == ReadMode::Described {
                if same_set && packet_type == FILE_DESC {
                    56 + MAX_NAME
                } else {
                    0
                }
            } else {
                match packet_type {
                    MAIN => 12 + 16 * MAX_FILES,
                    FILE_DESC => 56 + MAX_NAME,
                    IFSC => 16 + 20 * MAX_BLOCKS,
                    CREATOR => MAX_CREATOR,
                    RECOVERY => 4,
                    _ => 0,
                }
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
            if mode == ReadMode::Described {
                if !intact {
                    if same_set && packet_type == FILE_DESC {
                        return Err(Error::Invalid("damaged file description"));
                    }
                    continue;
                }
                position = end;
                if !same_set || packet_type != FILE_DESC {
                    continue;
                }
                if body_size > retained as u64 {
                    return Err(Error::Limit("packet metadata"));
                }
                self.add_described(&body)?;
                continue;
            }
            if !intact && !packet_type.starts_with(b"PAR 2.0\0") {
                continue;
            }
            if parts.len() >= MAX_PARTS {
                return Err(Error::Limit("packets in one volume"));
            }
            gap(&mut parts, covered, candidate);
            covered = covered.max(end);
            parts.push(Part {
                range: candidate..end,
                claim: if packet_type == RECOVERY {
                    Claim::Slice(u32_at(&body, 0))
                } else {
                    Claim::Packet(expected)
                },
                intact,
            });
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
                    if mode == ReadMode::FindMain {
                        return Ok(());
                    }
                }
                FILE_DESC => {
                    if mode == ReadMode::Described {
                        self.add_described(&body)?;
                    } else {
                        self.add_file(&body)?;
                    }
                }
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
        gap(&mut parts, covered, size);
        self.layouts.push(parts);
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
        if block_size > MAX_BLOCK_BYTES {
            return Err(Error::Limit("block size"));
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

    fn parse_file(body: &[u8]) -> Result<File> {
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
        Ok(File {
            id,
            name: String::from_utf8_lossy(name).into_owned().into_bytes(),
            length: u64_at(body, 48),
            md5: array_at(body, 16),
            first_16k_md5: array_at(body, 32),
            slices: Vec::new(),
        })
    }

    fn add_file(&mut self, body: &[u8]) -> Result<()> {
        let file = Self::parse_file(body)?;
        if let Some(old) = self.files.get(&file.id) {
            if old != &file {
                return Err(Error::Invalid("conflicting file descriptions"));
            }
            return Ok(());
        }
        if self.files.len() == MAX_FILES {
            return Err(Error::Limit("file descriptions"));
        }
        self.files.insert(file.id, file);
        Ok(())
    }

    fn add_described(&mut self, body: &[u8]) -> Result<()> {
        let file = Self::parse_file(body)?;
        if self.described.contains(&file) {
            return Ok(());
        }
        if self.described.len() == MAX_FILES {
            return Err(Error::Limit("file descriptions"));
        }
        self.described.push(file);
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

pub(crate) async fn find_packet(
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

pub(crate) fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> [u8; N] {
    let mut array = [0; N];
    array.copy_from_slice(&bytes[offset..offset + N]);
    array
}

pub(crate) fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(array_at(bytes, offset))
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(array_at(bytes, offset))
}

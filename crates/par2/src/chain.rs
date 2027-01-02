//! Follows the packets of a file from its start. This tells which sets an intact volume holds, and
//! whether a damaged file is PAR2 when no set can be read to compare it with.

use std::collections::BTreeSet;
use std::ops::Range;

use md5::{Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact, StorageError};

use crate::packets::{array_at, find_packet, hash_range, u64_at, FILE_DESC, HEADER, MAGIC, MAIN};
use crate::{Digest, RecoverySet, Result, Window, MAX_FILES};

const KIND: &[u8; 8] = b"PAR 2.0\0";

/// A packet header. A field is None if it did not arrive.
struct Header {
    magic: Option<bool>,
    kind: Option<bool>,
    set: Option<Digest>,
    checksum: Option<Digest>,
    length: Option<u64>,
}

impl Header {
    async fn read(
        reader: &mut Window<'_, impl RangeStore>,
        at: u64,
        gaps: &[(u64, u64)],
    ) -> Result<Self> {
        let mut bytes = [0; HEADER];
        if reader.artifact.bytes().saturating_sub(at) >= HEADER as u64 {
            reader.fill(at, &mut bytes).await?;
        }
        let came = |start: usize, end: usize| arrived(gaps, at + start as u64..at + end as u64);
        let matches = |start: usize, expected: &[u8; 8]| {
            (came(start, start + 8) != 0).then(|| {
                (0..8).all(|byte| {
                    came(start + byte, start + byte + 1) == 0
                        || bytes[start + byte] == expected[byte]
                })
            })
        };
        Ok(Self {
            magic: matches(0, MAGIC),
            kind: matches(48, KIND),
            set: (came(32, 48) == 16).then(|| array_at(&bytes, 32)),
            checksum: (came(16, 32) == 16).then(|| array_at(&bytes, 16)),
            length: (came(8, 16) == 8).then(|| u64_at(&bytes, 8)),
        })
    }

    /// The set, if nothing in the header is damaged that shows that it is one.
    fn names_set(&self) -> Option<Digest> {
        self.set
            .filter(|_| self.magic == Some(true) && self.kind == Some(true))
    }

    /// Whether what arrived is the header of a packet of this set. One field can be damaged.
    fn fits(&self, set: Digest) -> bool {
        let fields = [self.magic, self.kind, self.set.map(|found| found == set)];
        let count = |state| fields.iter().filter(|field| **field == Some(state)).count();
        count(false) == 0 || (count(false) == 1 && count(true) == 2)
    }
}

/// How many bytes of a range arrived.
fn arrived(gaps: &[(u64, u64)], range: Range<u64>) -> u64 {
    let lost =
        |&(start, end): &(u64, u64)| end.min(range.end).saturating_sub(start.max(range.start));
    range.end - range.start - gaps.iter().map(lost).sum::<u64>()
}

/// The set that a damaged first header names. It counts only if another file has that set, or if
/// `only_packets` confirms the rest of this one.
pub fn probe_damaged_set(bytes: &[u8]) -> Option<Digest> {
    let header = bytes.get(..HEADER)?;
    let shown = header.starts_with(MAGIC) || header[48..].starts_with(KIND);
    shown.then(|| array_at(header, 32))
}

/// Whether everything that arrived of a file is PAR2 packets. `set` is the one that its first header
/// names, and `gaps` are the ranges that did not arrive. This says nothing about what was lost, or
/// about damage inside a packet.
///
/// Each packet must begin where the one before it ends, from the start of the file. What is left of a
/// packet without its length counts only if another packet of the set comes after it: at the end of a
/// file it can be other data.
pub async fn only_packets(
    store: &impl RangeStore,
    artifact: &StagedArtifact,
    mut set: Digest,
    gaps: &[(u64, u64)],
    cancel: &CancellationToken,
) -> Result<bool> {
    let size = artifact.bytes();
    let mut reader = Window::new(store, artifact);
    if arrived(gaps, 0..size.min(HEADER as u64)) < HEADER as u64 {
        return Ok(false);
    }
    let mut position = 0;
    while position < size {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled.into());
        }
        let header = Header::read(&mut reader, position, gaps).await?;
        if size - position < HEADER as u64 || !header.fits(set) {
            return Ok(false);
        }
        set = header.names_set().unwrap_or(set);
        let end = header
            .length
            .filter(|length| *length >= HEADER as u64 && length.is_multiple_of(4))
            .and_then(|length| position.checked_add(length))
            .filter(|&end| end <= size);
        if let Some(end) = end {
            if end == size || Header::read(&mut reader, end, gaps).await?.fits(set) {
                position = end;
                continue;
            }
        }
        let mut next = size;
        let mut from = position + 1;
        while let Some(candidate) = find_packet(&mut reader, from, cancel).await? {
            let found = Header::read(&mut reader, candidate, gaps).await?;
            if found.names_set() == Some(set) {
                next = candidate;
                break;
            }
            from = candidate + 1;
        }
        let ends_there = if header.length.is_none() {
            next < size || arrived(gaps, position + 16..size) == 0
        } else if arrived(gaps, position..next) == next - position {
            // The checksum of a packet does not cover its length.
            let mut checksum = Md5::new();
            hash_range(store, artifact, position + 32..next, &mut checksum, cancel).await?;
            header.checksum == Some(checksum.finalize().into())
        } else {
            false
        };
        if !ends_there {
            return Ok(false);
        }
        position = next;
    }
    Ok(true)
}

/// The sets that a volume has packets of, by following its packets from its start to its end.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct VolumeSets {
    /// The set of the first intact Main packet.
    pub main: Option<Digest>,
    /// The sets with an intact Main or file description packet.
    pub shown: BTreeSet<Digest>,
    /// The sets that any packet header names. No checksum proves them, so they only tell which known
    /// sets the volume can have packets of, such as a recovery slice.
    pub named: BTreeSet<Digest>,
}

impl RecoverySet<'_> {
    /// The sets of a volume whose packet lengths lead from its first byte exactly to its last, or
    /// `None` for any other volume.
    ///
    /// Only these packets are proven to be of the volume. A recovery slice can be a copy of a file
    /// that holds PAR2 packets, and what is left of a damaged one can be the same bytes as a damaged
    /// volume of the set in that file.
    pub async fn framed_sets(
        store: &impl RangeStore,
        volume: &StagedArtifact,
        cancel: &CancellationToken,
    ) -> Result<Option<VolumeSets>> {
        let size = volume.bytes();
        let mut reader = Window::new(store, volume);
        let mut sets = VolumeSets::default();
        let mut position = 0;
        while position < size {
            if size - position < HEADER as u64 {
                return Ok(None);
            }
            let mut header = [0; HEADER];
            reader.fill(position, &mut header).await?;
            let length = u64_at(&header, 8);
            let end = position.checked_add(length).filter(|&end| end <= size);
            let (Some(end), true) = (
                end,
                header.starts_with(MAGIC)
                    && length >= HEADER as u64
                    && length.is_multiple_of(4)
                    && sets.named.len() < MAX_FILES,
            ) else {
                return Ok(None);
            };
            let id = array_at(&header, 32);
            sets.named.insert(id);
            let packet_type: &[u8; 16] = &array_at(&header, 48);
            let main = packet_type == MAIN && sets.main.is_none();
            if main || [MAIN, FILE_DESC].contains(&packet_type) && !sets.shown.contains(&id) {
                let mut checksum = Md5::new();
                hash_range(store, volume, position + 32..end, &mut checksum, cancel).await?;
                if checksum.finalize()[..] == header[16..32] {
                    sets.shown.insert(id);
                    if main {
                        sets.main = Some(id);
                    }
                }
            }
            position = end;
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled.into());
            }
        }
        Ok(Some(sets))
    }
}

//! Proves that a volume of which parts did not arrive holds packets of its set and nothing else.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use futures_util::future::try_join_all;
use md5::{Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact};

use crate::packets::{Claim, Part, EDGE, MAGIC, RECOVERY};
use crate::repair::{
    stripe, stripe_ranges, stripe_width, ReadRange, FIELD_ORDER, IN_FLIGHT, MAX_STRIPE_BYTES,
    OUTPUTS_PER_JOB,
};
use crate::{Digest, RecoverySet, RepairPlan, Result, StripeExecutor};

/// The packet header of a recovery slice, and its exponent.
const SLICE_HEADER: u64 = 64 + 4;
/// The fewest bytes other than zero that identify a packet.
const MIN_PROOF: usize = 16;
/// The most ways to fill a range without a header that are compared, the most steps to find them,
/// and the most packets that are read for it. A volume that needs more is not accounted for.
const MAX_FILLINGS: usize = 4096;
const MAX_COPIES: usize = 256;
const MAX_STEPS: usize = 1 << 16;

/// A volume of which parts did not arrive.
pub struct Damaged {
    /// Its number in the set.
    pub volume: usize,
    /// The ranges that did not arrive.
    pub gaps: Vec<(u64, u64)>,
    /// The exponent of its first slice, if no slice shows it.
    pub exponent: u32,
    /// The checksum that the poster gave for the whole file.
    pub crc32: Option<u32>,
}

/// A packet that belongs at a place of a volume.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Packet {
    /// The recovery slice with this exponent. While a volume is laid out, its number in the volume.
    Slice(u32),
    /// Another packet of the set, with this checksum.
    Copy(Digest),
}

/// The packets that fill a range of a volume, each with its start.
struct Filling {
    packets: Vec<(u64, Packet)>,
    slices: u32,
    /// The last packet that is not a slice, in it or before it.
    last: Digest,
}

/// What a comparison shows if all that arrived of a packet is equal.
#[derive(Clone, Copy, Default)]
struct Match {
    /// How many bytes identify the packet.
    proof: usize,
    /// What its lost bytes change in the checksum of a volume that has zeros there.
    crc32: u32,
}

/// The comparisons of all volumes, by the number of the volume, the start and the packet. None if
/// something else arrived.
type Matches = BTreeMap<(usize, u64, Packet), Option<Match>>;

/// What is known around a range without a header.
struct Around {
    /// The packets before and after it that are not slices.
    last: Digest,
    next: Option<Digest>,
    /// The number of the next slice.
    number: u32,
    /// How many slices the exponents before and after it leave.
    slices: Option<u32>,
}

impl Damaged {
    /// How many bytes of a range did not arrive.
    fn lost(&self, range: &Range<u64>) -> u64 {
        self.gaps
            .iter()
            .map(|&(start, end)| end.min(range.end).saturating_sub(start.max(range.start)))
            .sum()
    }

    /// Whether nothing can be compared: no byte arrived, and there is no checksum.
    fn unknown(&self, range: &Range<u64>) -> bool {
        self.crc32.is_none() && self.lost(range) == range.end - range.start
    }

    /// What the header of a part says, if enough of it arrived.
    fn claim(&self, part: &Part) -> Claim {
        let kind = part.range.start + 48..part.range.start + 64;
        if part.intact || self.lost(&kind) == 0 {
            part.claim
        } else {
            Claim::Nothing
        }
    }

    /// Whether the header of a slice has its exponent.
    fn names_slice(&self, part: &Part) -> bool {
        part.intact || self.lost(&(part.range.start + 64..part.range.start + SLICE_HEADER)) == 0
    }

    /// Compares what arrived of a range with the bytes that belong there.
    async fn compare(
        &self,
        artifact: &StagedArtifact,
        store: &impl RangeStore,
        start: u64,
        expected: &[u8],
        cancel: &CancellationToken,
    ) -> Result<Option<Match>> {
        let arrived = ReadRange {
            key: artifact.key(),
            offset: start,
            length: expected.len(),
        }
        .read(store, cancel)
        .await?;
        let end = start + expected.len() as u64;
        let mut found = Match::default();
        let mut at = start;
        for &(gap, resume) in self.gaps.iter().chain([&(end, end)]) {
            let (gap, resume) = (gap.clamp(at, end), resume.clamp(at, end));
            let part = (at - start) as usize..(gap - start) as usize;
            if arrived[part.clone()] != expected[part.clone()] {
                return Ok(None);
            }
            found.proof += arrived[part].iter().filter(|&&byte| byte != 0).count();
            if gap < resume && self.crc32.is_some() {
                let lost = &expected[(gap - start) as usize..(resume - start) as usize];
                found.crc32 ^= crc32_change(lost, artifact.bytes() - resume);
            }
            at = resume;
        }
        Ok(Some(found))
    }

    /// The first packet after a range that is not a slice, and the exponent of the first slice.
    /// Another range without a header hides both.
    fn ahead(&self, parts: &[Part]) -> (Option<Digest>, Option<u32>) {
        let (mut packet, mut exponent, mut slices) = (None, None, 0);
        for part in parts {
            match self.claim(part) {
                Claim::Nothing => return (packet, exponent),
                Claim::Packet(found) => {
                    packet.get_or_insert(found);
                }
                Claim::Slice(found) => {
                    if exponent.is_none() && self.names_slice(part) {
                        exponent = found.checked_sub(slices);
                    }
                    slices += 1;
                }
            }
            if packet.is_some() && exponent.is_some() {
                break;
            }
        }
        (packet.or(Some(EDGE)), exponent)
    }
}

/// How the CRC-32 of a file changes when these bytes replace zeros, `after` bytes before its end.
fn crc32_change(bytes: &[u8], after: u64) -> u32 {
    let mut checksum = crc32fast::Hasher::new_with_initial(u32::MAX);
    checksum.update(bytes);
    let mut change = crc32fast::Hasher::new_with_initial(!checksum.finalize());
    change.combine(&crc32fast::Hasher::new_with_initial_len(0, after));
    change.finalize()
}

impl RepairPlan<'_> {
    /// Whether each of these volumes holds packets of this set and nothing else, although parts of
    /// it did not arrive.
    ///
    /// Every byte that arrived must be in a packet that matches its checksum, or equal to the byte
    /// that belongs there: in a recovery slice, the one computed from verified blocks and intact
    /// slices, and in another packet, the one in an intact copy. A header, the length of a range
    /// and a gap prove nothing about other bytes.
    ///
    /// The lost bytes put back must also give the checksum of the whole file, if the poster gave
    /// one. Without it, nothing that arrived shows what a wholly lost packet was. It is then
    /// accounted for only if its gap also took a part of a packet that is proven, and if the gap
    /// has the length of the packets that the set has there.
    pub async fn accounts_for(
        &self,
        executor: &impl StripeExecutor,
        store: &impl RangeStore,
        damaged: &[Damaged],
        cancel: &CancellationToken,
    ) -> Result<Vec<bool>> {
        let set = self.set();
        let order = set.order();
        let mut matches = Matches::new();
        let mut filled = Vec::with_capacity(damaged.len());
        for (number, volume) in damaged.iter().enumerate() {
            filled.push(
                fill_volume(set, store, (number, volume), &order, &mut matches, cancel).await?,
            );
        }
        self.compare_slices(executor, store, damaged, &filled, &mut matches, cancel)
            .await?;
        let mut proven = Vec::with_capacity(damaged.len());
        for ((number, volume), ranges) in damaged.iter().enumerate().zip(&filled) {
            proven.push(match ranges {
                Some(ranges) => {
                    proves(set, store, (number, volume), ranges, &matches, cancel).await?
                }
                None => false,
            });
        }
        Ok(proven)
    }

    /// Computes the slices in these fillings and compares them with what arrived.
    async fn compare_slices(
        &self,
        executor: &impl StripeExecutor,
        store: &impl RangeStore,
        damaged: &[Damaged],
        filled: &[Option<Vec<Vec<Filling>>>],
        matches: &mut Matches,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let set = self.set();
        let block_size = set.block_size();
        let mut places = BTreeSet::new();
        for (number, ranges) in filled.iter().enumerate() {
            for filling in ranges.iter().flatten().flatten() {
                for &(start, packet) in &filling.packets {
                    if let Packet::Slice(exponent) = packet {
                        let range = start..start + SLICE_HEADER + block_size;
                        if damaged[number].unknown(&range) {
                            matches.insert((number, start, packet), Some(Match::default()));
                        } else {
                            places.insert((exponent, number, start));
                        }
                    }
                }
            }
        }
        let places: Vec<_> = places.into_iter().collect();
        let slices: Vec<_> = places.chunk_by(|one, next| one.0 == next.0).collect();
        for group in slices.chunks(OUTPUTS_PER_JOB) {
            let exponents: Vec<_> = group
                .iter()
                .map(|places| (places[0].0 % FIELD_ORDER) as u16)
                .collect();
            let terms = self.slice_terms(&exponents);
            let mut checksums: Vec<_> = group
                .iter()
                .map(|places| {
                    let mut checksum = Md5::new();
                    checksum.update(set.id());
                    checksum.update(RECOVERY);
                    checksum.update(places[0].0.to_le_bytes());
                    checksum
                })
                .collect();
            let members: Vec<_> = group
                .iter()
                .enumerate()
                .flat_map(|(slice, places)| places.iter().map(move |place| (slice, place)))
                .collect();
            let mut found = vec![Some(Match::default()); members.len()];
            for (offset, length) in stripe_ranges(block_size, stripe_width(block_size, group.len()))
            {
                let bytes = stripe(
                    executor,
                    &terms,
                    group.len(),
                    offset,
                    length,
                    IN_FLIGHT,
                    cancel,
                )
                .await?;
                for (checksum, part) in checksums.iter_mut().zip(bytes.chunks_exact(length)) {
                    checksum.update(part);
                }
                for (members, found) in members
                    .chunks(OUTPUTS_PER_JOB)
                    .zip(found.chunks_mut(OUTPUTS_PER_JOB))
                {
                    let compared =
                        try_join_all(members.iter().map(|&(slice, &(_, number, start))| {
                            let volume = &damaged[number];
                            let part = &bytes[slice * length..(slice + 1) * length];
                            let artifact = set.volumes[volume.volume];
                            let start = start + SLICE_HEADER + offset;
                            volume.compare(artifact, store, start, part, cancel)
                        }))
                        .await?;
                    for (found, part) in found.iter_mut().zip(compared) {
                        *found = found.zip(part).map(|(found, part)| Match {
                            proof: found.proof + part.proof,
                            crc32: found.crc32 ^ part.crc32,
                        });
                    }
                }
                if found.iter().all(Option::is_none) {
                    break;
                }
            }
            let checksums: Vec<_> = checksums.into_iter().map(Md5::finalize).collect();
            for (&(slice, &(exponent, number, start)), found) in members.iter().zip(found) {
                let volume = &damaged[number];
                let mut header = MAGIC.to_vec();
                header.extend((SLICE_HEADER + block_size).to_le_bytes());
                header.extend(checksums[slice]);
                header.extend(set.id());
                header.extend(RECOVERY);
                header.extend(exponent.to_le_bytes());
                let compared = volume
                    .compare(set.volumes[volume.volume], store, start, &header, cancel)
                    .await?;
                // Of the header, only the checksum tells one slice from another.
                let checksum = volume.lost(&(start + 16..start + 32)) == 0;
                let found = found.zip(compared).map(|(body, header)| Match {
                    proof: body.proof + if checksum { MIN_PROOF } else { 0 },
                    crc32: body.crc32 ^ header.crc32,
                });
                matches.insert((number, start, Packet::Slice(exponent)), found);
            }
        }
        Ok(())
    }
}

/// Whether the packets of these fillings are proven to be all that the volume holds.
async fn proves(
    set: &RecoverySet<'_>,
    store: &impl RangeStore,
    (number, volume): (usize, &Damaged),
    ranges: &[Vec<Filling>],
    matches: &Matches,
    cancel: &CancellationToken,
) -> Result<bool> {
    let mut anchored: Vec<_> = volume
        .gaps
        .iter()
        .map(|&(start, end)| {
            set.parts(volume.volume)
                .iter()
                .any(|part| part.intact && start < part.range.end && part.range.start < end)
        })
        .collect();
    let mut changes = BTreeSet::from([0]);
    for fillings in ranges {
        let mut found = Vec::new();
        for filling in fillings {
            let packets: Option<Vec<_>> = filling
                .packets
                .iter()
                .map(|&(start, packet)| {
                    let found = matches.get(&(number, start, packet)).copied().flatten()?;
                    Some((start..start + length_of(set, packet), found))
                })
                .collect();
            let Some(packets) = packets else {
                continue;
            };
            if found.is_empty() {
                for (anchored, &(start, end)) in anchored.iter_mut().zip(&volume.gaps) {
                    *anchored |= packets.iter().any(|(range, found)| {
                        found.proof >= MIN_PROOF && start < range.end && range.start < end
                    });
                }
            }
            found.push(packets.iter().fold(0, |sum, (_, found)| sum ^ found.crc32));
        }
        if found.is_empty() {
            return Ok(false);
        }
        changes = changes
            .iter()
            .flat_map(|change| found.iter().map(move |found| change ^ found))
            .take(MAX_FILLINGS)
            .collect();
    }
    let Some(crc32) = volume.crc32 else {
        return Ok(!anchored.contains(&false));
    };
    let artifact = set.volumes[volume.volume];
    let mut checksum = crc32fast::Hasher::new();
    for (offset, length) in stripe_ranges(artifact.bytes(), MAX_STRIPE_BYTES) {
        let part = ReadRange {
            key: artifact.key(),
            offset,
            length,
        };
        checksum.update(&part.read(store, cancel).await?);
    }
    Ok(changes.contains(&(checksum.finalize() ^ crc32)))
}

fn length_of(set: &RecoverySet<'_>, packet: Packet) -> u64 {
    match packet {
        Packet::Slice(_) => SLICE_HEADER + set.block_size(),
        Packet::Copy(checksum) => set
            .copies
            .get(&checksum)
            .map_or(0, |(_, range)| range.end - range.start),
    }
}

/// Compares what arrived of a packet that is not a slice with an intact copy. False if it is not
/// that packet.
async fn is_copy(
    set: &RecoverySet<'_>,
    store: &impl RangeStore,
    (number, volume): (usize, &Damaged),
    (start, checksum): (u64, Digest),
    matches: &mut Matches,
    cancel: &CancellationToken,
) -> Result<bool> {
    let place = (number, start, Packet::Copy(checksum));
    if let Some(found) = matches.get(&place) {
        return Ok(found.is_some());
    }
    let Some((copy, range)) = set.copies.get(&checksum) else {
        return Ok(false);
    };
    let length = range.end - range.start;
    let mut found = Some(Match::default());
    if !volume.unknown(&(start..start + length)) {
        for (offset, length) in stripe_ranges(length, MAX_STRIPE_BYTES) {
            let expected = ReadRange {
                key: set.volumes[*copy].key(),
                offset: range.start + offset,
                length,
            }
            .read(store, cancel)
            .await?;
            let artifact = set.volumes[volume.volume];
            let part = volume
                .compare(artifact, store, start + offset, &expected, cancel)
                .await?;
            found = found.zip(part).map(|(found, part)| Match {
                proof: found.proof + part.proof,
                crc32: found.crc32 ^ part.crc32,
            });
        }
    }
    matches.insert(place, found);
    Ok(found.is_some())
}

/// Lists for each range of a volume that no checksum proves which packets can fill it. None if
/// nothing can.
async fn fill_volume(
    set: &RecoverySet<'_>,
    store: &impl RangeStore,
    (number, volume): (usize, &Damaged),
    order: &[(Digest, Digest)],
    matches: &mut Matches,
    cancel: &CancellationToken,
) -> Result<Option<Vec<Vec<Filling>>>> {
    if !set.may_hold(volume.volume, &volume.gaps) {
        return Ok(None);
    }
    let parts = set.parts(volume.volume);
    let mut ranges = Vec::new();
    // The numbers and exponents of the slices that have a header.
    let mut named: Vec<(u32, u32)> = Vec::new();
    // The last packet that is not a slice, the exponent of the next slice, and its number.
    let (mut last, mut first, mut slices) = (Some(EDGE), None, 0u32);
    for (position, part) in parts.iter().enumerate() {
        let start = part.range.start;
        let packet = match volume.claim(part) {
            Claim::Packet(checksum) => {
                last = Some(checksum);
                let packet = Packet::Copy(checksum);
                if !part.intact
                    && (length_of(set, packet) != part.range.end - start
                        || !is_copy(
                            set,
                            store,
                            (number, volume),
                            (start, checksum),
                            matches,
                            cancel,
                        )
                        .await?)
                {
                    return Ok(None);
                }
                packet
            }
            Claim::Slice(exponent) => {
                if volume.names_slice(part) {
                    named.push((slices, exponent));
                    first = Some(exponent);
                }
                first = first.map(|first| first.wrapping_add(1));
                slices += 1;
                Packet::Slice(slices - 1)
            }
            Claim::Nothing => {
                let Some(before) = last else {
                    return Ok(None);
                };
                let (next, after) = volume.ahead(&parts[position + 1..]);
                let count = match (first, after) {
                    (Some(first), Some(after)) if after < first => return Ok(None),
                    (Some(first), Some(after)) => Some(after - first),
                    _ => None,
                };
                let around = Around {
                    last: before,
                    next,
                    number: slices,
                    slices: count,
                };
                let range = &part.range;
                let fillings = fill_range(
                    set,
                    store,
                    (number, volume),
                    order,
                    (range, around),
                    matches,
                    cancel,
                )
                .await?;
                let Some(one) = fillings.first() else {
                    return Ok(None);
                };
                // What comes after it depends on how many slices are in it.
                if position + 1 < parts.len()
                    && fillings.iter().any(|other| other.slices != one.slices)
                {
                    return Ok(None);
                }
                last =
                    Some(one.last).filter(|last| fillings.iter().all(|other| other.last == *last));
                first = first.map(|first| first.wrapping_add(one.slices));
                slices += one.slices;
                ranges.push(fillings);
                continue;
            }
        };
        if !part.intact {
            ranges.push(vec![Filling {
                packets: vec![(start, packet)],
                slices: 0,
                last: EDGE,
            }]);
        }
    }
    // The slices of a volume have consecutive exponents.
    for (_, packet) in ranges
        .iter_mut()
        .flatten()
        .flat_map(|filling| &mut filling.packets)
    {
        if let Packet::Slice(number) = packet {
            let before = named.partition_point(|slice| slice.0 <= *number);
            let (known, exponent) = named
                .get(before.saturating_sub(1))
                .copied()
                .unwrap_or((0, volume.exponent));
            *number = exponent.wrapping_add(number.wrapping_sub(known));
        }
    }
    Ok(Some(ranges))
}

/// One step into a range that is being filled.
struct Step {
    start: u64,
    last: Digest,
    slices: u32,
    options: Vec<Packet>,
    fits: bool,
}

/// Lists the packets that can fill a range without a header: slices with the exponents that the
/// slices around it leave, and the other packets in the order that the set has them.
async fn fill_range(
    set: &RecoverySet<'_>,
    store: &impl RangeStore,
    (number, volume): (usize, &Damaged),
    order: &[(Digest, Digest)],
    (range, around): (&Range<u64>, Around),
    matches: &mut Matches,
    cancel: &CancellationToken,
) -> Result<Vec<Filling>> {
    let step = |start, last, slices| {
        let from = order.partition_point(|pair| pair.0 < last);
        let mut options: Vec<_> = order[from..]
            .iter()
            .take_while(|pair| pair.0 == last)
            .filter(|pair| pair.1 != EDGE)
            .map(|pair| Packet::Copy(pair.1))
            .collect();
        options.push(Packet::Slice(around.number + slices));
        Step {
            start,
            last,
            slices,
            options,
            fits: false,
        }
    };
    let mut fillings: Vec<Filling> = Vec::new();
    let mut dead = BTreeSet::new();
    let mut packets: Vec<(u64, Packet)> = Vec::new();
    let mut steps = vec![step(range.start, around.last, 0)];
    let (mut taken, mut copies) = (0, 0);
    while let Some(current) = steps.last_mut() {
        let Some(packet) = current.options.pop() else {
            let place = (current.start, current.last, current.slices);
            let fits = current.fits;
            steps.pop();
            packets.pop();
            match steps.last_mut() {
                Some(previous) => previous.fits |= fits,
                None => break,
            }
            if !fits {
                dead.insert(place);
            }
            continue;
        };
        let start = current.start;
        let end = start + length_of(set, packet);
        let (last, slices) = match packet {
            Packet::Slice(_) => (current.last, current.slices + 1),
            Packet::Copy(checksum) => (checksum, current.slices),
        };
        if end == start || end > range.end || dead.contains(&(end, last, slices)) {
            continue;
        }
        taken += 1;
        if taken > MAX_STEPS || fillings.len() == MAX_FILLINGS {
            break;
        }
        // The search leaves out what cannot be compared: a packet of which nothing arrived.
        if let Packet::Copy(checksum) = packet {
            if volume.lost(&(start..end)) < end - start {
                copies += usize::from(!matches.contains_key(&(number, start, packet)));
                if copies > MAX_COPIES {
                    break;
                }
                if !is_copy(
                    set,
                    store,
                    (number, volume),
                    (start, checksum),
                    matches,
                    cancel,
                )
                .await?
                {
                    continue;
                }
            }
        }
        packets.push((start, packet));
        if end < range.end {
            steps.push(step(end, last, slices));
            continue;
        }
        if around.slices.is_none_or(|count| count == slices)
            && around
                .next
                .is_none_or(|next| order.binary_search(&(last, next)).is_ok())
        {
            current.fits = true;
            fillings.push(Filling {
                packets: packets.clone(),
                slices,
                last,
            });
        }
        packets.pop();
    }
    let lost: BTreeSet<_> = fillings
        .iter()
        .flat_map(|filling| &filling.packets)
        .collect();
    if volume.crc32.is_some() && lost.len() > MAX_COPIES {
        return Ok(Vec::new());
    }
    for &&(start, packet) in &lost {
        if let Packet::Copy(checksum) = packet {
            is_copy(
                set,
                store,
                (number, volume),
                (start, checksum),
                matches,
                cancel,
            )
            .await?;
        }
    }
    Ok(fillings)
}

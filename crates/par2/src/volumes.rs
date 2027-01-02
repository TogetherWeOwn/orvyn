//! Proves that a volume of which parts did not arrive holds packets of its set and nothing else.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use futures_util::future::try_join_all;
use md5::{Digest as _, Md5};
use nzb_storage::{CancellationToken, RangeStore, StagedArtifact};

use crate::packets::{Claim, Order, Part, EDGE, HEADER, MAGIC, RECOVERY};
use crate::repair::{
    stripe, stripe_ranges, stripe_width, ReadRange, FIELD_ORDER, IN_FLIGHT, MAX_STRIPE_BYTES,
    OUTPUTS_PER_JOB,
};
use crate::{Digest, RecoverySet, RepairPlan, Result, StripeExecutor};

/// The packet header of a recovery slice, and its exponent.
const SLICE_HEADER: u64 = 64 + 4;
/// The most ways to fill a range without a header that are compared, the most steps to find them,
/// and the most packets that are read for it. A volume that needs more is not accounted for.
const MAX_FILLINGS: usize = 4096;
const MAX_COPIES: usize = 256;
const MAX_STEPS: usize = 1 << 16;
/// The most exponents after a known slice that are tried for the first slice of a volume when nothing
/// shows it.
const MAX_STARTS: usize = 8;

/// A volume of which parts did not arrive.
pub struct Damaged {
    /// Its number in the set.
    pub volume: usize,
    /// The ranges that did not arrive.
    pub gaps: Vec<(u64, u64)>,
    /// The exponent that its name gives for the first slice. It is tried if no slice shows it.
    pub exponent: Option<u32>,
    /// The checksum that the poster gave for the whole file.
    pub crc32: Option<u32>,
}

/// A packet that belongs at a place of a volume.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Packet {
    /// The recovery slice with this exponent. In a filling, one of the starts of the volume comes on
    /// top of it.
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

/// How a volume can be laid out.
struct Layout {
    /// For each range that no checksum proves, the packets that can fill it.
    ranges: Vec<Vec<Filling>>,
    /// The exponents that its first slice can have, or 0 if the fillings have the right ones.
    starts: Vec<u32>,
}

/// The comparisons of all volumes, by the number of the volume, the start and the packet: what the
/// lost bytes of the packet change in the checksum of a volume that has zeros there. None if
/// something else arrived.
type Matches = BTreeMap<(usize, u64, Packet), Option<u32>>;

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

    /// What the header of a part says, if enough of it arrived.
    fn claim(&self, part: &Part) -> Claim {
        let start = part.range.start;
        let kind = self.lost(&(start + 48..start + 64)) == 0;
        let checksum = self.lost(&(start + 16..start + 32)) == 0;
        match part.claim {
            _ if part.intact => part.claim,
            Claim::Slice(_) if kind => part.claim,
            // Its checksum tells which packet it is.
            Claim::Packet(_) if kind && checksum => part.claim,
            _ => Claim::Nothing,
        }
    }

    /// The exponents that its first slice can have if no slice shows it: the one in its name, those
    /// after the slices of another volume, and those where programs start a volume that has twice as
    /// many slices as the one before it. The bytes that arrived decide, because a name can be wrong.
    fn starts(&self, set: &RecoverySet<'_>) -> Vec<u32> {
        let after = set.recovery.keys().map(|exponent| exponent + 1);
        let mut starts: BTreeSet<_> = after
            .filter(|exponent| !set.recovery.contains_key(exponent))
            .take(MAX_STARTS)
            .map(u32::from)
            .collect();
        starts.extend((0..16).map(|volume| (1 << volume) - 1));
        starts.extend(self.exponent);
        starts.into_iter().collect()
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
    ) -> Result<Option<u32>> {
        let arrived = ReadRange {
            key: artifact.key(),
            etag: artifact.etag(),
            offset: start,
            length: expected.len(),
        }
        .read(store, cancel)
        .await?;
        let end = start + expected.len() as u64;
        let mut change = 0;
        let mut at = start;
        for &(gap, resume) in self.gaps.iter().chain([&(end, end)]) {
            let (gap, resume) = (gap.clamp(at, end), resume.clamp(at, end));
            let part = (at - start) as usize..(gap - start) as usize;
            if arrived[part.clone()] != expected[part.clone()] {
                return Ok(None);
            }
            if gap < resume {
                let lost = &expected[(gap - start) as usize..(resume - start) as usize];
                change ^= crc32_change(lost, artifact.bytes() - resume);
            }
            at = resume;
        }
        Ok(Some(change))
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
    /// If supplied, the whole-file checksum must match after filling the gaps. Without
    /// it, success describes the surviving bytes only, not the contents of the gaps.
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
        let mut layouts = Vec::with_capacity(damaged.len());
        for (number, volume) in damaged.iter().enumerate() {
            layouts.push(
                fill_volume(set, store, (number, volume), &order, &mut matches, cancel).await?,
            );
        }
        let mut proven = vec![false; damaged.len()];
        let first_starts: Vec<Vec<u32>> = damaged
            .iter()
            .zip(&layouts)
            .map(|(volume, layout)| {
                let Some(layout) = layout else {
                    return Vec::new();
                };
                if layout.starts.len() == 1 {
                    layout.starts.clone()
                } else if let Some(hint) = volume.exponent.filter(|h| layout.starts.contains(h)) {
                    vec![hint]
                } else {
                    Vec::new()
                }
            })
            .collect();
        self.try_starts(
            executor,
            store,
            damaged,
            &layouts,
            &first_starts,
            &mut matches,
            &mut proven,
            cancel,
        )
        .await?;
        let rest_starts: Vec<Vec<u32>> = layouts
            .iter()
            .enumerate()
            .map(|(number, layout)| {
                let Some(layout) = layout.as_ref().filter(|_| !proven[number]) else {
                    return Vec::new();
                };
                layout
                    .starts
                    .iter()
                    .copied()
                    .filter(|start| !first_starts[number].contains(start))
                    .collect()
            })
            .collect();
        self.try_starts(
            executor,
            store,
            damaged,
            &layouts,
            &rest_starts,
            &mut matches,
            &mut proven,
            cancel,
        )
        .await?;
        Ok(proven)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "internal pass helper sharing accounts_for state"
    )]
    async fn try_starts(
        &self,
        executor: &impl StripeExecutor,
        store: &impl RangeStore,
        damaged: &[Damaged],
        layouts: &[Option<Layout>],
        candidate_starts: &[Vec<u32>],
        matches: &mut Matches,
        proven: &mut [bool],
        cancel: &CancellationToken,
    ) -> Result<()> {
        if candidate_starts.iter().all(Vec::is_empty) {
            return Ok(());
        }
        self.compare_slices(
            executor,
            store,
            damaged,
            layouts,
            candidate_starts,
            matches,
            cancel,
        )
        .await?;
        let set = self.set();
        for ((number, volume), (layout, starts)) in damaged
            .iter()
            .enumerate()
            .zip(layouts.iter().zip(candidate_starts))
        {
            if proven[number] || starts.is_empty() {
                continue;
            }
            let Some(layout) = layout else { continue };
            for &start in starts {
                let ranges = (&layout.ranges[..], start);
                if proves(set, store, (number, volume), ranges, matches, cancel).await? {
                    proven[number] = true;
                    break;
                }
            }
        }
        Ok(())
    }

    /// Computes the slices in these fillings and compares them with what arrived.
    #[allow(
        clippy::too_many_arguments,
        reason = "internal slice helper sharing accounts_for state"
    )]
    async fn compare_slices(
        &self,
        executor: &impl StripeExecutor,
        store: &impl RangeStore,
        damaged: &[Damaged],
        layouts: &[Option<Layout>],
        candidate_starts: &[Vec<u32>],
        matches: &mut Matches,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let set = self.set();
        let block_size = set.block_size();
        let mut places = BTreeSet::new();
        for (number, (layout, starts)) in layouts.iter().zip(candidate_starts).enumerate() {
            let Some(layout) = layout.as_ref().filter(|_| !starts.is_empty()) else {
                continue;
            };
            for filling in layout.ranges.iter().flatten() {
                for &(start, packet) in &filling.packets {
                    if let Packet::Slice(slice) = packet {
                        for &first in starts {
                            let exponent = first.wrapping_add(slice);
                            if !matches.contains_key(&(number, start, Packet::Slice(exponent))) {
                                places.insert((exponent, number, start));
                            }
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
            let mut found = vec![Some(0); members.len()];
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
                        *found = found.zip(part).map(|(found, part)| found ^ part);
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
                let found = found.zip(compared).map(|(body, header)| body ^ header);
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
    (ranges, first): (&[Vec<Filling>], u32),
    matches: &Matches,
    cancel: &CancellationToken,
) -> Result<bool> {
    let mut changes = BTreeSet::from([0]);
    for fillings in ranges {
        let found: Vec<_> = fillings
            .iter()
            .filter_map(|filling| {
                filling.packets.iter().try_fold(0, |sum, &(start, packet)| {
                    let packet = match packet {
                        Packet::Slice(slice) => Packet::Slice(first.wrapping_add(slice)),
                        copy => copy,
                    };
                    Some(sum ^ matches.get(&(number, start, packet)).copied().flatten()?)
                })
            })
            .collect();
        if found.is_empty() {
            return Ok(false);
        }
        changes = changes
            .iter()
            .flat_map(|change| found.iter().map(move |found| change ^ found))
            .take(MAX_FILLINGS)
            .collect();
    }
    // With no whole-file claim this only establishes agreement of the surviving
    // bytes. The caller must report the missing data and omit this volume.
    let Some(crc32) = volume.crc32 else {
        return Ok(true);
    };
    let artifact = set.volumes[volume.volume];
    let mut checksum = crc32fast::Hasher::new();
    for (offset, length) in stripe_ranges(artifact.bytes(), MAX_STRIPE_BYTES) {
        let part = ReadRange {
            key: artifact.key(),
            etag: artifact.etag(),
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
    let mut found = Some(0);
    for (offset, length) in stripe_ranges(length, MAX_STRIPE_BYTES) {
        let expected = ReadRange {
            key: set.volumes[*copy].key(),
            etag: set.volumes[*copy].etag(),
            offset: range.start + offset,
            length,
        }
        .read(store, cancel)
        .await?;
        let artifact = set.volumes[volume.volume];
        let part = volume
            .compare(artifact, store, start + offset, &expected, cancel)
            .await?;
        found = found.zip(part).map(|(found, part)| found ^ part);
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
    order: &Order,
    matches: &mut Matches,
    cancel: &CancellationToken,
) -> Result<Option<Layout>> {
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
                // Nothing can show what else was in the only copy of a packet.
                if !part.intact && volume.crc32.is_none() && !set.copies.contains_key(&checksum) {
                    continue;
                }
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
                let mut fillings = Vec::new();
                for open in [false, true] {
                    if fillings.is_empty() {
                        fillings = fill_range(
                            set,
                            store,
                            (number, volume),
                            (order, open),
                            (&part.range, &around),
                            matches,
                            cancel,
                        )
                        .await?;
                    }
                }
                let Some(one) = fillings.first() else {
                    return Ok(None);
                };
                // The exponents of the slices after it depend on how many slices are in it.
                let numbered = |part| !matches!(volume.claim(part), Claim::Packet(_));
                if parts[position + 1..].iter().any(numbered)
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
            if let Some(&(known, exponent)) = named.get(before.saturating_sub(1)) {
                *number = exponent.wrapping_add(number.wrapping_sub(known));
            }
        }
    }
    let starts = if named.is_empty() {
        volume.starts(set)
    } else {
        vec![0]
    };
    Ok(Some(Layout { ranges, starts }))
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
///
/// If it is `open`, any packet of the set can follow one of which no volume shows the next one. And if
/// no volume shows what comes before the packet after the range, what is lost whole at the end of the
/// range can be a packet that nothing else shows.
async fn fill_range(
    set: &RecoverySet<'_>,
    store: &impl RangeStore,
    (number, volume): (usize, &Damaged),
    (order, open): (&Order, bool),
    (range, around): (&Range<u64>, &Around),
    matches: &mut Matches,
    cancel: &CancellationToken,
) -> Result<Vec<Filling>> {
    let step = |start, last, slices| {
        let from = order.pairs.partition_point(|pair| pair.0 < last);
        let mut options: Vec<_> = order.pairs[from..]
            .iter()
            .take_while(|pair| pair.0 == last)
            .filter(|pair| pair.1 != EDGE)
            .map(|pair| Packet::Copy(pair.1))
            .collect();
        if open && !order.followed.contains(&last) {
            options = set.copies.keys().copied().map(Packet::Copy).collect();
        }
        options.push(Packet::Slice(around.number + slices));
        Step {
            start,
            last,
            slices,
            options,
            fits: false,
        }
    };
    let open_end = open
        && around
            .next
            .is_some_and(|next| !order.preceded.contains(&next));
    let unseen = |from| {
        let length = range.end - from;
        let packet = length >= HEADER as u64 && volume.lost(&(from..range.end)) == length;
        open_end && volume.crc32.is_none() && packet
    };
    if unseen(range.start) {
        return Ok(vec![Filling {
            packets: Vec::new(),
            slices: 0,
            last: around.last,
        }]);
    }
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
        if end < range.end && !unseen(end) {
            steps.push(step(end, last, slices));
            continue;
        }
        if around.slices.is_none_or(|count| count == slices)
            && around
                .next
                .is_none_or(|next| open_end || order.pairs.binary_search(&(last, next)).is_ok())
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
    if lost.len() > MAX_COPIES {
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

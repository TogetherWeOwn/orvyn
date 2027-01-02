use std::{collections::BTreeSet, io, sync::Arc};

use nzb_window::{WindowFactory, CACHE_BYTES, MAX_WINDOW_BYTES};

use sevenz_rust2::{Archive, ArchiveReader, EncoderMethod, Password};
use unrar_rs::{
    crypto::KdfCache, probe_volume, ArchiveFormat, CompressionMethod, DecodeMode, LimitKind,
    Limits, RarArchive, RarError, VolumeProbe,
};
use zip::{result::ZipError, ZipArchive};

use crate::{
    bridge::Bridge, heap, input::Reader, Error, Format, Output, Result, StoredMember,
    MAX_DICTIONARY_BYTES, MAX_ENTRIES,
};

mod split_zip;
mod tar;

pub(super) use tar::is_tar_header;

pub(crate) fn decode(
    format: Format,
    sizes: Vec<u64>,
    password: Option<&str>,
    bridge: Bridge,
    paged: Option<(usize, bool)>,
    local_heap: u64,
) -> Result<()> {
    let reader = Reader::new(bridge.clone(), &sizes)?;
    let pool = paged.map(|(heap, batch_reads)| {
        (
            heap,
            crate::window::factory(bridge.clone(), batch_reads && format == Format::Rar),
        )
    });
    match format {
        Format::Rar => rar(reader, password, &bridge, pool, local_heap),
        Format::SevenZip => seven_zip(reader, password, &bridge, pool, local_heap),
        Format::Zip => zip(reader, password, &bridge),
        Format::Tar => tar::decode(reader, &bridge),
    }
}

fn rar(
    reader: Reader,
    password: Option<&str>,
    bridge: &Bridge,
    pool: Option<(usize, WindowFactory)>,
    local_heap: u64,
) -> Result<()> {
    let budget = Some((64 * 1024, 4 * 1024 * 1024));
    let cache = Arc::new(KdfCache::new());
    let mut volumes = reader.volumes().collect::<Vec<_>>();
    if volumes.len() > 1 {
        reader.set_catalog_budget(budget)?;
        order_rar_volumes(&mut volumes, password, &cache)?;
    }
    reader.set_catalog_budget(budget)?;
    let order: Vec<_> = volumes.iter().map(Reader::volume_index).collect();
    let mut volumes = volumes.into_iter();
    let first = volumes
        .next()
        .ok_or(Error::Invalid("missing first RAR volume"))?;
    let heap = pool.as_ref().map_or(local_heap, |(heap, _)| *heap as u64);
    let mut archive = rar_open(first, password, pool, cache, local_heap)?;
    let mut count = 1;
    for (index, volume) in volumes.enumerate() {
        archive
            .add_volume(index + 1, Box::new(volume))
            .map_err(rar_error)?;
        check_rar_entries(&archive)?;
        count += 1;
    }
    if archive.more_volumes() || archive.present_volumes().into_iter().ne(0..count) {
        return Err(Error::Invalid("missing RAR volumes"));
    }
    reader.set_catalog_budget(None)?;
    check_rar_entries(&archive)?;
    leave_room_for_window(&archive, &reader, heap)?;
    for index in 0..archive.len() {
        if !archive.is_index_extractable(index) {
            return Err(Error::Invalid("missing RAR volumes"));
        }
        rar_entry(&mut archive, index, bridge, &reader, |volume| {
            order.get(volume).copied()
        })?;
    }
    Ok(())
}

pub(crate) fn order_rar_volumes(
    volumes: &mut [Reader],
    password: Option<&str>,
    cache: &Arc<KdfCache>,
) -> Result<()> {
    let mut numbered = vec![None; volumes.len()];
    let mut unknown = Vec::new();
    let mut first = None;
    let mut possible_firsts = 0;
    let mut format = None;
    for (index, volume) in volumes.iter().enumerate() {
        let probe = probe_volume(&mut volume.clone()).map_err(rar_error)?;
        if format
            .replace(probe.format)
            .is_some_and(|format| format != probe.format)
        {
            return Err(Error::Invalid("RAR volume format changed"));
        }
        let number = if probe.is_header_encrypted {
            let password = password.ok_or(Error::PasswordRequired)?;
            let facts = RarArchive::parse_volume_facts_with_shared_kdf_cache(
                volume.clone(),
                Some(password),
                cache.clone(),
            )
            .map_err(rar_error)?;
            if !facts.is_volume {
                return Err(Error::Invalid("standalone RAR in a split archive"));
            }
            facts.volume_number.map(|number| number as usize)
        } else {
            if !probe.is_multi_volume {
                return Err(Error::Invalid("standalone RAR in a split archive"));
            }
            if probe.is_first_volume {
                first = Some(index);
                possible_firsts += 1;
            }
            probe.volume_number
        };
        match number.or_else(|| (probe.format == ArchiveFormat::Rar5).then_some(0)) {
            Some(number) => {
                let slot = numbered
                    .get_mut(number)
                    .ok_or(Error::Invalid("missing RAR volumes"))?;
                if slot.replace(index).is_some() {
                    return Err(Error::Invalid("duplicate RAR volume number"));
                }
            }
            None => unknown.push(index),
        }
    }
    if let Some(first) = first.filter(|_| possible_firsts == 1 && numbered[0].is_none()) {
        if let Some(position) = unknown.iter().position(|&index| index == first) {
            numbered[0] = Some(first);
            unknown.remove(position);
        }
    }
    let mut unknown = unknown.into_iter();
    let ordered = numbered
        .into_iter()
        .map(|index| {
            index
                .or_else(|| unknown.next())
                .map(|index| volumes[index].clone())
        })
        .collect::<Option<Vec<_>>>()
        .ok_or(Error::Invalid("missing RAR volumes"))?;
    volumes.clone_from_slice(&ordered);
    Ok(())
}

pub(super) fn opaque_rar_sets(probes: &[Option<VolumeProbe>]) -> Vec<Vec<usize>> {
    let candidates: Vec<_> = probes
        .iter()
        .enumerate()
        .filter_map(|(index, probe)| {
            let probe = probe.as_ref()?;
            (probe.is_multi_volume && !probe.is_header_encrypted).then_some((index, probe))
        })
        .collect();
    let mut groups = Vec::new();
    for &(first, head) in &candidates {
        if !head.is_first_volume || !head.has_next_volume || head.volume_number.unwrap_or(0) != 0 {
            continue;
        }
        let sole_start = candidates
            .iter()
            .filter(|(_, probe)| probe.is_first_volume && probe.format == head.format)
            .count()
            == 1;
        let mut group = vec![first];
        let mut seen = vec![false; probes.len()];
        seen[first] = true;
        let mut previous = head;
        while previous.has_next_volume {
            let mut matching = candidates.iter().filter(|(index, candidate)| {
                candidate.format == head.format
                    && !candidate.is_first_volume
                    && !seen[*index]
                    && candidate
                        .volume_number
                        .is_none_or(|number| number == group.len())
                    && match (previous.files.last(), candidate.files.first()) {
                        (Some(end), Some(start)) if end.split_after && start.split_before => {
                            end.name == start.name
                        }
                        (Some(end), Some(start)) => {
                            sole_start
                                && !end.split_after
                                && !start.split_before
                                && candidate.volume_number.is_some()
                        }
                        _ => false,
                    }
            });
            let Some(&(index, next)) = matching.next() else {
                break;
            };
            if matching.next().is_some() {
                break;
            }
            group.push(index);
            seen[index] = true;
            previous = next;
        }
        if !previous.has_next_volume {
            groups.push(group);
        }
    }
    let mut uses = vec![0usize; probes.len()];
    for &index in groups.iter().flatten() {
        uses[index] += 1;
    }
    groups.retain(|group| group.iter().all(|&index| uses[index] == 1));
    groups
}

pub(crate) fn decode_streaming_rar(
    count: usize,
    password: Option<&str>,
    bridge: Bridge,
    heap: usize,
    batch_reads: bool,
) -> Result<()> {
    let pool = Some((heap, crate::window::factory(bridge.clone(), batch_reads)));
    let reader = Reader::new(bridge.clone(), &[])?;
    let first = reader.await_volume(0)?;
    reader.set_catalog_budget(Some((64 * 1024, 4 * 1024 * 1024)))?;
    let mut archive = rar_open(
        first,
        password,
        pool,
        Arc::new(KdfCache::new()),
        MAX_DICTIONARY_BYTES,
    )?;
    let mut budget = reader.set_catalog_budget(None)?;
    let mut decoded = 0;
    for volume in 0..count {
        if volume != 0 {
            if !archive.more_volumes() {
                return Err(Error::Invalid("unexpected extra RAR volume"));
            }
            let input = reader.await_volume(volume)?;
            reader.set_catalog_budget(budget)?;
            archive
                .add_volume(volume, Box::new(input))
                .map_err(rar_error)?;
            budget = reader.set_catalog_budget(None)?;
        }
        if !archive.has_volume(volume) {
            return Err(Error::Invalid("RAR volumes are out of order"));
        }
        check_rar_entries(&archive)?;
        leave_room_for_window(&archive, &reader, heap as u64)?;
        if crate::rar5::may_slice(&archive) {
            return Err(Error::RequiresCheckpoint);
        }
        // Keep the solid decoder in order. A split member is ready once its
        // final segment is registered in a committed volume.
        while decoded < archive.len() && archive.is_index_extractable(decoded) {
            rar_entry(&mut archive, decoded, &bridge, &reader, Some)?;
            decoded += 1;
        }
    }
    if archive.more_volumes() || decoded != archive.len() {
        return Err(Error::Invalid("missing RAR volumes"));
    }
    Ok(())
}

fn check_rar_entries(archive: &RarArchive) -> Result<()> {
    if archive.len() > MAX_ENTRIES {
        return Err(Error::Invalid("too many RAR entries"));
    }
    Ok(())
}

/// A window doesn't fit beside two whole parts.
fn leave_room_for_window(archive: &RarArchive, reader: &Reader, window: u64) -> Result<()> {
    let stored = |index| archive.member_compression(index) == Some(CompressionMethod::Store);
    if !(0..archive.len()).all(stored) {
        reader.set_packed_reads(window)?;
    }
    Ok(())
}

pub(crate) fn rar_open(
    first: Reader,
    password: Option<&str>,
    pool: Option<(usize, WindowFactory)>,
    cache: Arc<KdfCache>,
    local_heap: u64,
) -> Result<RarArchive> {
    let mut archive = match password {
        Some(password) => {
            RarArchive::open_with_password_and_shared_kdf_cache(first, password, cache)
        }
        None => RarArchive::open_with_shared_kdf_cache(first, cache),
    }
    .map_err(rar_error)?;
    if !matches!(archive.format(), ArchiveFormat::Rar4 | ArchiveFormat::Rar5) {
        return Err(Error::Format);
    }
    // Metadata parsing tolerates EOF between headers. Require a physical
    // end for an empty catalog without spending the budget twice.
    if archive.is_empty() && !archive.saw_end_of_archive() {
        return Err(Error::Invalid("truncated RAR archive"));
    }
    let mut limits = Limits::default();
    let heap = pool.as_ref().map_or(local_heap, |(heap, _)| *heap as u64);
    limits.max_dict_size = heap;
    limits.max_ppmd_arena_size = heap;
    if let Some((_, pool)) = pool {
        limits = limits
            .with_window_allocator(Arc::new(crate::window::RarAllocator(pool)))
            .with_max_allocated_dict_size(MAX_WINDOW_BYTES as u64);
    }
    archive.set_limits(limits);
    archive.set_decode_mode(DecodeMode::Serial);
    archive.set_verify(true);
    Ok(archive)
}

fn rar_entry(
    archive: &mut RarArchive,
    index: usize,
    bridge: &Bridge,
    reader: &Reader,
    volume_index: impl Fn(usize) -> Option<usize>,
) -> Result<()> {
    let stored = archive
        .member_segments(index)
        .filter(|segments| {
            segments.len() > 1
                && archive.member_compression(index) == Some(CompressionMethod::Store)
                && !archive.member_is_encrypted(index)
        })
        .unwrap_or_default();
    reader.set_stored_read_ahead(stored, volume_index)?;
    let entry = archive.by_index(index).map_err(rar_error)?;
    let metadata = entry.info();
    if metadata.is_directory {
        return Ok(());
    }
    if metadata.is_symlink || metadata.is_hardlink || metadata.is_file_copy {
        return Err(Error::Invalid("RAR link entry"));
    }
    let size = entry
        .size()
        .ok_or(Error::Invalid("unknown RAR entry size"))?;
    let path = metadata.raw_name.replace('\\', "/");
    let mut output = Output::begin(bridge, path, size)?;
    entry.copy_to(&mut output).map_err(rar_error)?;
    output.finish()?;
    Ok(())
}

fn rar_error(error: RarError) -> Error {
    match error {
        RarError::DictionaryTooLarge { size, max } => Error::DictionaryTooLarge {
            required: size,
            limit: max,
        },
        RarError::ResourceLimit {
            kind: LimitKind::PpmdArena,
            requested,
            max,
            ..
        } => Error::DictionaryTooLarge {
            required: requested,
            limit: max,
        },
        RarError::EncryptedArchive | RarError::EncryptedMember { .. } => Error::PasswordRequired,
        RarError::InvalidPassword | RarError::WrongPassword { .. } => Error::PasswordRejected,
        other => Error::Rar(other),
    }
}

fn seven_zip(
    mut reader: Reader,
    password: Option<&str>,
    bridge: &Bridge,
    pool: Option<(usize, WindowFactory)>,
    local_heap: u64,
) -> Result<()> {
    /// Room for the literal tables of coders whose windows already reach the limit.
    const TABLE_BYTES: u64 = 1024 * 1024;
    let password = password.map_or_else(Password::empty, Password::from);
    let catalog = seven_zip_catalog(&mut reader, &password)?;
    let encrypted = catalog
        .files
        .iter()
        .enumerate()
        .filter(|(index, _)| catalog.is_file_encrypted(*index))
        .map(|(_, file)| file.name().to_owned())
        .collect::<BTreeSet<_>>();
    if !encrypted.is_empty() && password.is_empty() {
        return Err(Error::PasswordRequired);
    }
    let heap = pool.as_ref().map_or(local_heap, |(heap, _)| *heap as u64);
    let mut decodes_from_history = false;
    for block in &catalog.blocks {
        let mut decoder_bytes = 0;
        for coder in &block.coders {
            let props = coder.properties();
            let dictionary = match coder.encoder_method_id() {
                EncoderMethod::ID_LZMA | EncoderMethod::ID_PPMD => {
                    let size = props
                        .get(1..)
                        .and_then(<[u8]>::first_chunk)
                        .ok_or(Error::Invalid("incomplete 7z coder properties"))?;
                    u64::from(u32::from_le_bytes(*size))
                }
                EncoderMethod::ID_LZMA2 => match props.first().copied() {
                    Some(value @ 0..=39) => u64::from(2 | (value & 1)) << (value / 2 + 11),
                    Some(40) => u64::from(u32::MAX),
                    _ => return Err(Error::Invalid("invalid 7z LZMA2 dictionary property")),
                },
                _ => 0,
            };
            let lz = coder.encoder_method_id() != EncoderMethod::ID_PPMD;
            let limit = if lz && pool.is_some() {
                MAX_WINDOW_BYTES as u64
            } else {
                heap
            };
            if dictionary > limit {
                return Err(Error::DictionaryTooLarge {
                    required: dictionary,
                    limit,
                });
            }
            let window = if lz {
                dictionary.min(block.get_unpack_size_for_coder(coder))
            } else {
                dictionary
            };
            // The decoder rounds up to a 16-byte boundary and uses at least 4 KiB.
            decoder_bytes += if window > heap {
                CACHE_BYTES as u64
            } else if dictionary != 0 {
                window.max(4096).next_multiple_of(16)
            } else {
                0
            };
            if coder.encoder_method_id() == EncoderMethod::ID_LZMA {
                decoder_bytes += literal_model_bytes(props[0]);
            }
            if decoder_bytes > heap + TABLE_BYTES {
                return Err(Error::DictionaryTooLarge {
                    required: decoder_bytes,
                    limit: heap,
                });
            }
        }
        decodes_from_history |= decoder_bytes != 0;
    }
    if decodes_from_history {
        reader.set_packed_reads(heap)?;
    }
    // A block frees all its buffers before the next one starts.
    heap::gather(64 * 1024);
    let mut archive = ArchiveReader::from_archive(catalog, reader, password);
    archive.set_thread_count(1);
    if let Some((heap, pool)) = pool {
        archive.set_paged_window(heap, pool);
    }
    archive
        .for_each_entries(|entry, input| {
            if entry.is_directory() {
                return Ok(true);
            }
            if seven_zip_link(entry.windows_attributes()) {
                return Err(sevenz_rust2::Error::Other("7z link entry".into()));
            }
            let output_error = |error| sevenz_rust2::Error::Io(error, "stage 7z entry".into());
            let mut output = Output::begin(bridge, entry.name().to_owned(), entry.size())
                .map_err(output_error)?;
            io::copy(input, &mut output).map_err(|error| {
                if encrypted.contains(entry.name()) {
                    sevenz_rust2::Error::MaybeBadPassword(error)
                } else {
                    sevenz_rust2::Error::Io(error, "decode unencrypted 7z entry".into())
                }
            })?;
            output.finish().map_err(output_error)?;
            Ok(true)
        })
        .map_err(seven_zip_error)?;
    Ok(())
}

/// LZMA keeps 0x300 two-byte probabilities for each literal context its property byte asks for.
fn literal_model_bytes(property: u8) -> u64 {
    let (context_bits, position_bits) = (property % 9, property / 9 % 5);
    (2 * 0x300) << (context_bits + position_bits)
}

fn seven_zip_catalog(reader: &mut Reader, password: &Password) -> Result<Archive> {
    const HEADER_LIMIT_KIB: usize = 512;
    let catalog =
        match Archive::read_with_memory_limit(reader, &Password::empty(), HEADER_LIMIT_KIB) {
            Err(sevenz_rust2::Error::PasswordRequired) if !password.is_empty() => {
                Archive::read_with_memory_limit(reader, password, HEADER_LIMIT_KIB)
            }
            result => result,
        }
        .map_err(seven_zip_error)?;
    if catalog.files.len() > MAX_ENTRIES {
        return Err(Error::Invalid("too many 7z entries"));
    }
    Ok(catalog)
}

fn seven_zip_paths(mut reader: Reader) -> Result<Vec<String>> {
    let catalog = seven_zip_catalog(&mut reader, &Password::empty())?;
    let mut paths = Vec::new();
    for (index, entry) in catalog.files.iter().enumerate() {
        if entry.is_directory() {
            continue;
        }
        if catalog.is_file_encrypted(index) || seven_zip_link(entry.windows_attributes()) {
            return Err(Error::Invalid("7z requires full output planning"));
        }
        paths.push(entry.name().to_owned());
    }
    Ok(paths)
}

fn seven_zip_link(attributes: u32) -> bool {
    attributes & 0x400 != 0 || (attributes >> 16) & 0o170000 == 0o120000
}

fn seven_zip_error(error: sevenz_rust2::Error) -> Error {
    match error {
        sevenz_rust2::Error::PasswordRequired => Error::PasswordRequired,
        error @ sevenz_rust2::Error::MaybeBadPassword(_) => Error::EncryptedSevenZip(error),
        sevenz_rust2::Error::MaxMemLimited { actaul_kb, .. }
            if actaul_kb as u64 * 1024 > MAX_DICTIONARY_BYTES =>
        {
            Error::DictionaryTooLarge {
                required: actaul_kb as u64 * 1024,
                limit: MAX_DICTIONARY_BYTES,
            }
        }
        sevenz_rust2::Error::MaxMemLimited { .. } => {
            Error::Invalid("7z catalog exceeds metadata limit")
        }
        other => Error::SevenZip(other),
    }
}

fn open_zip(reader: Reader) -> Result<ZipArchive<split_zip::Normalized>> {
    reader.set_catalog_budget(Some((64 * 1024, 16 * 1024 * 1024)))?;
    open_normalized(split_zip::normalize(reader)?)
}

fn open_normalized(reader: split_zip::Normalized) -> Result<ZipArchive<split_zip::Normalized>> {
    let archive = ZipArchive::new(reader).map_err(zip_error)?;
    if archive.len() > MAX_ENTRIES {
        return Err(Error::Invalid("too many ZIP entries"));
    }
    Ok(archive)
}

pub(crate) fn catalog_paths(format: Format, sizes: &[u64], bridge: &Bridge) -> Result<Vec<String>> {
    let reader = Reader::new(bridge.clone(), sizes)?;
    match format {
        Format::Zip => zip_paths(reader),
        Format::SevenZip => seven_zip_paths(reader),
        _ => Err(Error::Format),
    }
}

fn zip_paths(reader: Reader) -> Result<Vec<String>> {
    let archive = open_zip(reader)?;
    let mut paths = Vec::new();
    for index in 0..archive.len() {
        let entry = archive.by_index_data(index).map_err(zip_error)?;
        if !entry.is_dir() {
            if entry.is_symlink() || entry.encrypted() {
                return Err(Error::Invalid("ZIP requires full output planning"));
            }
            paths.push(entry.name().map_err(zip_error)?.into_owned());
        }
    }
    Ok(paths)
}

pub(crate) fn stored_zip(sizes: &[u64], bridge: &Bridge) -> Result<Option<Vec<StoredMember>>> {
    let reader = Reader::new(bridge.clone(), sizes)?;
    reader.set_catalog_budget(Some((64 * 1024, 16 * 1024 * 1024)))?;
    let reader = split_zip::normalize(reader)?;
    let body_limit = reader.body_limit;
    let mut archive = open_normalized(reader)?;
    let body_limit = body_limit.min(archive.central_directory_start());
    let mut members = Vec::new();
    let mut previous_end = 0;
    for index in 0..archive.len() {
        let entry = archive.by_index_data(index).map_err(zip_error)?;
        if entry.is_dir() {
            continue;
        }
        if entry.header_start() < previous_end {
            return Ok(None);
        }
        if entry.is_symlink()
            || entry.encrypted()
            || entry.compression() != zip::CompressionMethod::Stored
            || entry.compressed_size() != entry.size()
        {
            return Ok(None);
        }
        let path = entry.name().map_err(zip_error)?.into_owned();
        let (size, crc32) = (entry.size(), entry.crc32());
        // Apply the decoder's own entry checks, such as AES metadata on an
        // entry without the encryption flag.
        let Ok(opened) = archive.by_index(index) else {
            return Ok(None);
        };
        drop(opened);
        let offset = archive
            .by_index_raw(index)
            .map_err(zip_error)?
            .data_start()
            .ok_or(Error::Invalid("ZIP member offset"))?;
        if offset.checked_add(size).is_none_or(|end| end > body_limit) {
            return Err(Error::Invalid("ZIP member overlaps its directory"));
        }
        previous_end = offset + size;
        members.push(StoredMember {
            path,
            offset,
            size,
            crc32,
        });
    }
    Ok(Some(members))
}

fn zip(reader: Reader, password: Option<&str>, bridge: &Bridge) -> Result<()> {
    let reader_budget = reader.clone();
    let mut archive = open_zip(reader)?;
    reader_budget.set_catalog_budget(None)?;
    for index in 0..archive.len() {
        let entry = archive.by_index_data(index).map_err(zip_error)?;
        if entry.is_dir() {
            continue;
        }
        if entry.is_symlink() {
            return Err(Error::Invalid("ZIP link entry"));
        }
        let encrypted = entry.encrypted();
        let path = entry.name().map_err(zip_error)?.into_owned();
        let mut entry = if encrypted {
            archive.by_index_decrypt(index, password.ok_or(Error::PasswordRequired)?.as_bytes())
        } else {
            archive.by_index(index)
        }
        .map_err(zip_error)?;
        let mut output = Output::begin(bridge, path, entry.size())?;
        io::copy(&mut entry, &mut output)?;
        output.finish()?;
    }
    Ok(())
}

fn zip_error(error: ZipError) -> Error {
    match error {
        ZipError::UnsupportedArchive(ZipError::PASSWORD_REQUIRED) => Error::PasswordRequired,
        ZipError::InvalidPassword => Error::PasswordRejected,
        error => Error::Zip(error),
    }
}

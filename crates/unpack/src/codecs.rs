use std::{io, sync::Arc};

use nzb_window::{WindowFactory, CACHE_BYTES, MAX_WINDOW_BYTES};

use sevenz_rust2::{Archive, ArchiveReader, EncoderMethod, Password};
use unrar_rs::{ArchiveFormat, DecodeMode, LimitKind, Limits, RarArchive, RarError};
use zip::{result::ZipError, ZipArchive};

use crate::{
    bridge::Bridge, input::Reader, Error, Format, Output, Result, MAX_DICTIONARY_BYTES, MAX_ENTRIES,
};

mod split_zip;

pub(crate) fn decode(
    format: Format,
    sizes: Vec<u64>,
    password: Option<&str>,
    bridge: Bridge,
    paged: Option<usize>,
) -> Result<()> {
    let reader = Reader::new(bridge.clone(), &sizes)?;
    let pool = paged.map(|heap| (heap, crate::window::factory(bridge.clone())));
    match format {
        Format::Rar => rar(reader, password, &bridge, pool),
        Format::SevenZip => seven_zip(reader, password, &bridge, pool),
        Format::Zip => zip(reader, password, &bridge),
    }
}

fn rar(
    reader: Reader,
    password: Option<&str>,
    bridge: &Bridge,
    pool: Option<(usize, WindowFactory)>,
) -> Result<()> {
    reader.set_catalog_budget(Some((64 * 1024, 4 * 1024 * 1024)))?;
    let mut volumes = reader.volumes();
    let first = volumes
        .next()
        .ok_or(Error::Invalid("missing first RAR volume"))?;
    let mut archive = rar_open(first, password, pool)?;
    for (index, volume) in volumes.enumerate() {
        archive
            .add_volume(index + 1, Box::new(volume))
            .map_err(rar_error)?;
        check_rar_entries(&archive)?;
    }
    if archive.more_volumes() {
        return Err(Error::Invalid("missing RAR volumes"));
    }
    reader.set_catalog_budget(None)?;
    check_rar_entries(&archive)?;
    for index in 0..archive.len() {
        rar_entry(&mut archive, index, bridge)?;
    }
    Ok(())
}

pub(crate) fn decode_streaming_rar(
    count: usize,
    password: Option<&str>,
    bridge: Bridge,
    heap: usize,
) -> Result<()> {
    let pool = Some((heap, crate::window::factory(bridge.clone())));
    let reader = Reader::new(bridge.clone(), &[])?;
    let first = reader.await_volume(0)?;
    reader.set_catalog_budget(Some((64 * 1024, 4 * 1024 * 1024)))?;
    let mut archive = rar_open(first, password, pool)?;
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
        // Keep the solid decoder in order. A split member is ready once its
        // final segment is registered in a committed volume.
        while decoded < archive.len() && archive.is_index_extractable(decoded) {
            rar_entry(&mut archive, decoded, &bridge)?;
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

fn rar_open(
    first: Reader,
    password: Option<&str>,
    pool: Option<(usize, WindowFactory)>,
) -> Result<RarArchive> {
    let mut archive = match password {
        Some(password) => RarArchive::open_with_password(first, password),
        None => RarArchive::open(first),
    }
    .map_err(rar_error)?;
    if !matches!(archive.format(), ArchiveFormat::Rar4 | ArchiveFormat::Rar5) {
        return Err(Error::Format);
    }
    let mut limits = Limits::default();
    let heap = pool
        .as_ref()
        .map_or(MAX_DICTIONARY_BYTES as usize, |(heap, _)| *heap);
    limits.max_dict_size = heap as u64;
    limits.max_ppmd_arena_size = heap as u64;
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

fn rar_entry(archive: &mut RarArchive, index: usize, bridge: &Bridge) -> Result<()> {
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
        other => Error::Rar(other),
    }
}

fn seven_zip(
    mut reader: Reader,
    password: Option<&str>,
    bridge: &Bridge,
    pool: Option<(usize, WindowFactory)>,
) -> Result<()> {
    // Bound both the raw and decoded catalog before allocating payload decoders.
    const HEADER_LIMIT_KIB: usize = 512;
    let password = password.map_or_else(Password::empty, Password::from);
    let catalog = Archive::read_with_memory_limit(&mut reader, &password, HEADER_LIMIT_KIB)
        .map_err(seven_zip_error)?;
    if catalog.files.len() > MAX_ENTRIES {
        return Err(Error::Invalid("too many 7z entries"));
    }
    let heap = pool
        .as_ref()
        .map_or(MAX_DICTIONARY_BYTES, |(heap, _)| *heap as u64);
    for block in &catalog.blocks {
        let mut window_bytes = 0;
        for coder in &block.coders {
            let props = coder.properties();
            let dictionary = match coder.encoder_method_id() {
                EncoderMethod::ID_LZMA | EncoderMethod::ID_PPMD => {
                    let size = props
                        .get(1..5)
                        .ok_or(Error::Invalid("incomplete 7z coder properties"))?;
                    u64::from(u32::from_le_bytes(size.try_into().unwrap()))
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
            // The decoder rounds up to a 16-byte boundary and uses at least 4 KiB.
            let dictionary = if lz && dictionary > heap {
                CACHE_BYTES as u64
            } else if dictionary != 0 {
                dictionary.max(4096).next_multiple_of(16)
            } else {
                0
            };
            window_bytes += dictionary;
            if window_bytes > heap {
                return Err(Error::DictionaryTooLarge {
                    required: window_bytes,
                    limit: heap,
                });
            }
        }
    }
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
            // Windows reparse points and Unix symbolic links carry special data.
            let attributes = entry.windows_attributes();
            if attributes & 0x400 != 0 || (attributes >> 16) & 0o170000 == 0o120000 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "7z link entry").into());
            }
            let mut output = Output::begin(bridge, entry.name().to_owned(), entry.size())?;
            io::copy(input, &mut output)?;
            output.finish()?;
            Ok(true)
        })
        .map_err(seven_zip_error)?;
    Ok(())
}

fn seven_zip_error(error: sevenz_rust2::Error) -> Error {
    match error {
        sevenz_rust2::Error::PasswordRequired => Error::PasswordRequired,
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

fn zip(reader: Reader, password: Option<&str>, bridge: &Bridge) -> Result<()> {
    let reader = split_zip::normalize(reader)?;
    let mut archive = ZipArchive::new(reader).map_err(zip_error)?;
    if archive.len() > MAX_ENTRIES {
        return Err(Error::Invalid("too many ZIP entries"));
    }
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
    if matches!(
        error,
        ZipError::UnsupportedArchive(ZipError::PASSWORD_REQUIRED)
    ) {
        Error::PasswordRequired
    } else {
        Error::Zip(error)
    }
}

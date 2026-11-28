use std::io;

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
) -> Result<()> {
    let reader = Reader::new(bridge.clone(), &sizes)?;
    match format {
        Format::Rar => rar(reader, password, &bridge),
        Format::SevenZip => seven_zip(reader, password, &bridge),
        Format::Zip => zip(reader, password, &bridge),
    }
}

fn rar(reader: Reader, password: Option<&str>, bridge: &Bridge) -> Result<()> {
    reader.set_catalog_budget(Some((64 * 1024, 4 * 1024 * 1024)))?;
    let mut volumes = reader.volumes();
    let first = volumes
        .next()
        .ok_or(Error::Invalid("missing first RAR volume"))?;
    let mut archive = match password {
        Some(password) => RarArchive::open_with_password(first, password),
        None => RarArchive::open(first),
    }
    .map_err(rar_error)?;
    if !matches!(archive.format(), ArchiveFormat::Rar4 | ArchiveFormat::Rar5) {
        return Err(Error::Format);
    }
    for (index, volume) in volumes.enumerate() {
        archive
            .add_volume(index + 1, Box::new(volume))
            .map_err(rar_error)?;
        if archive.len() > MAX_ENTRIES {
            return Err(Error::Invalid("too many RAR entries"));
        }
    }
    if archive.more_volumes() {
        return Err(Error::Invalid("missing RAR volumes"));
    }
    reader.set_catalog_budget(None)?;
    let mut limits = Limits::default();
    limits.max_dict_size = MAX_DICTIONARY_BYTES;
    limits.max_ppmd_arena_size = MAX_DICTIONARY_BYTES;
    archive.set_limits(limits);
    archive.set_decode_mode(DecodeMode::Serial);
    archive.set_verify(true);
    if archive.len() > MAX_ENTRIES {
        return Err(Error::Invalid("too many RAR entries"));
    }
    for index in 0..archive.len() {
        let entry = archive.by_index(index).map_err(rar_error)?;
        let metadata = entry.info();
        if metadata.is_directory {
            continue;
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
    }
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

fn seven_zip(mut reader: Reader, password: Option<&str>, bridge: &Bridge) -> Result<()> {
    // Bound both the raw and decoded catalog before allocating payload decoders.
    const HEADER_LIMIT_KIB: usize = 512;
    let password = password.map_or_else(Password::empty, Password::from);
    let catalog = Archive::read_with_memory_limit(&mut reader, &password, HEADER_LIMIT_KIB)
        .map_err(seven_zip_error)?;
    if catalog.files.len() > MAX_ENTRIES {
        return Err(Error::Invalid("too many 7z entries"));
    }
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
            window_bytes += dictionary;
            if window_bytes > MAX_DICTIONARY_BYTES {
                return Err(Error::DictionaryTooLarge {
                    required: window_bytes,
                    limit: MAX_DICTIONARY_BYTES,
                });
            }
        }
    }
    let mut archive = ArchiveReader::from_archive(catalog, reader, password);
    archive.set_thread_count(1);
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

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufReader, Read, Seek, SeekFrom};

use zip::HasZipMetadata;

use crate::{input::Reader, Error, Result, MAX_ENTRIES};

const CENTRAL_LIMIT: u64 = 8 * 1024 * 1024;
const DIRECTORY_BUFFER_BYTES: usize = 64 * 1024;
const EOCD: &[u8; 4] = b"PK\x05\x06";
const ZIP64_END: &[u8; 4] = b"PK\x06\x06";
const ZIP64_LOCATOR: &[u8; 4] = b"PK\x06\x07";
const CENTRAL: &[u8; 4] = b"PK\x01\x02";

struct CentralName {
    local_offset: u64,
    flags: u16,
    name: Vec<u8>,
    unicode: UnicodePath,
}

#[derive(PartialEq)]
enum UnicodePath {
    Absent,
    Invalid,
    Valid,
}

pub(super) struct Names {
    reader: Reader,
    entries: BTreeMap<u64, CentralName>,
}

pub(super) struct Normalized {
    reader: Reader,
    position: u64,
    size: u64,
    directory: Vec<u8>,
    pub(super) body_limit: u64,
}

struct Directory {
    offset: u64,
    size: u64,
    entries: u64,
    split: bool,
}

pub(super) fn normalize(mut reader: Reader) -> Result<(Normalized, Names)> {
    let end = read_end(&mut reader)?;
    if end.size > CENTRAL_LIMIT || end.entries > MAX_ENTRIES as u64 {
        return Err(Error::Invalid("ZIP directory exceeds metadata limit"));
    }
    let archive_size = reader.seek(SeekFrom::End(0))?;
    if end
        .offset
        .checked_add(end.size)
        .is_none_or(|last| last > archive_size)
    {
        return Err(Error::Invalid("ZIP directory extends beyond input"));
    }
    let mut names = Names {
        reader: reader.clone(),
        entries: BTreeMap::new(),
    };
    reader.seek(SeekFrom::Start(end.offset))?;
    let mut directory = Vec::with_capacity(end.size as usize);
    let mut scan = BufReader::with_capacity(DIRECTORY_BUFFER_BYTES, reader.by_ref().take(end.size));
    let mut remaining = end.size;
    for _ in 0..end.entries {
        let central_offset = end.offset + directory.len() as u64;
        let mut entry = [0; 46];
        scan.read_exact(&mut entry)?;
        if &entry[..4] != CENTRAL {
            return Err(Error::Invalid("ZIP central header signature"));
        }
        let name_len = u16_at(&entry, 28) as usize;
        let extra_len = u16_at(&entry, 30) as usize;
        let comment_len = u16_at(&entry, 32) as usize;
        remaining = remaining
            .checked_sub((46 + name_len + extra_len + comment_len) as u64)
            .ok_or(Error::Invalid("truncated ZIP directory"))?;
        let mut variable = vec![0; name_len + extra_len + comment_len];
        scan.read_exact(&mut variable)?;
        let (name, rest) = variable.split_at(name_len);
        let (extra, comment) = rest.split_at(extra_len);
        let local_offset = if end.split {
            let (rebased, offset) =
                rebase_entry(scan.get_ref().get_ref(), &mut entry, extra, end.offset)?;
            directory.extend(entry);
            directory.extend(name);
            directory.extend(rebased);
            directory.extend(comment);
            offset
        } else {
            // Serve this same directory to ZipArchive without another storage pass.
            directory.extend(entry);
            directory.extend(&variable);
            local_offset(&entry, extra)?
        };
        let (name, unicode) = effective_name(name, extra);
        names.entries.insert(
            central_offset,
            CentralName {
                local_offset,
                flags: u16_at(&entry, 8),
                name: name.to_vec(),
                unicode,
            },
        );
    }
    drop(scan);
    let size = if end.split {
        append_end(&mut directory, &end);
        end.offset + directory.len() as u64
    } else {
        archive_size
    };
    Ok((
        Normalized {
            reader,
            position: 0,
            size,
            directory,
            body_limit: end.offset,
        },
        names,
    ))
}

fn append_end(directory: &mut Vec<u8>, end: &Directory) {
    let directory_size = directory.len() as u64;
    directory.extend(ZIP64_END);
    directory.extend(44u64.to_le_bytes());
    directory.extend(45u16.to_le_bytes());
    directory.extend(45u16.to_le_bytes());
    directory.extend([0; 8]);
    directory.extend(end.entries.to_le_bytes());
    directory.extend(end.entries.to_le_bytes());
    directory.extend(directory_size.to_le_bytes());
    directory.extend(end.offset.to_le_bytes());
    directory.extend(ZIP64_LOCATOR);
    directory.extend(0u32.to_le_bytes());
    directory.extend((end.offset + directory_size).to_le_bytes());
    directory.extend(1u32.to_le_bytes());
    directory.extend(EOCD);
    directory.extend([0; 4]);
    directory.extend([0xff; 12]);
    directory.extend(0u16.to_le_bytes());
}

fn local_offset(entry: &[u8], extra: &[u8]) -> Result<u64> {
    let relative = u32_at(entry, 42);
    if relative != u32::MAX {
        return Ok(u64::from(relative));
    }
    let sizes = zip64_size_bytes(entry);
    extra_fields(extra, 1)
        .next()
        .and_then(|field| field.get(sizes..sizes + 8))
        .map(|bytes| u64_at(bytes, 0))
        .ok_or(Error::Invalid("missing ZIP64 entry offset"))
}

fn zip64_size_bytes(entry: &[u8]) -> usize {
    8 * (usize::from(u32_at(entry, 24) == u32::MAX) + usize::from(u32_at(entry, 20) == u32::MAX))
}

fn extra_fields(mut extra: &[u8], id: u16) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        while extra.len() >= 4 {
            let kind = u16_at(extra, 0);
            let (field, rest) = extra[4..].split_at_checked(usize::from(u16_at(extra, 2)))?;
            extra = rest;
            if kind == id {
                return Some(field);
            }
        }
        None
    })
}

fn effective_name<'a>(name: &'a [u8], extra: &'a [u8]) -> (&'a [u8], UnicodePath) {
    // Like ZipArchive, apply the last valid override, always checking the
    // checksum against the original header bytes before separator folding.
    let mut fields = extra_fields(extra, 0x7075).peekable();
    if fields.peek().is_none() {
        return (name, UnicodePath::Absent);
    }
    let crc = crc32fast::hash(name);
    let mut result = (name, UnicodePath::Invalid);
    for field in fields {
        if field.len() >= 5
            && field[0] == 1
            && u32_at(field, 1) == crc
            && std::str::from_utf8(&field[5..]).is_ok()
        {
            result = (&field[5..], UnicodePath::Valid);
        }
    }
    result
}

impl Names {
    // ZipArchive keeps only one entry per name. Check discarded headers here,
    // and the others immediately before opening them to reuse the storage range.
    pub(super) fn check_duplicates(&mut self, archive: &zip::ZipArchive<Normalized>) -> Result<()> {
        if !archive.has_duplicate_names() && archive.len() == self.entries.len() {
            return Ok(());
        }
        let mut indexed = BTreeSet::new();
        for index in 0..archive.len() {
            let entry = archive.by_index_data(index).map_err(super::zip_error)?;
            indexed.insert(entry.central_header_start());
        }
        for (offset, central) in &self.entries {
            if !indexed.contains(offset) {
                check_local(&mut self.reader, central)?;
            }
        }
        Ok(())
    }

    /// Return the verified file path, or None for a directory.
    pub(super) fn check(&mut self, entry: &zip::read::ZipFileEntry<'_>) -> Result<Option<String>> {
        let central = self
            .entries
            .get(&entry.central_header_start())
            .ok_or(Error::Invalid("missing ZIP central header"))?;
        if central.local_offset != entry.header_start() || central.name != entry.name_raw() {
            return Err(Error::Invalid("inconsistent ZIP central header"));
        }
        let (start, local_path) = check_local(&mut self.reader, central)?;
        // Reuse the validated header even if its variable fields crossed a range
        // boundary and evicted the fixed header from the reader cache.
        if *entry.get_metadata().data_start.get_or_init(|| start) != start {
            return Err(Error::Invalid("inconsistent ZIP data offset"));
        }
        // A Shift-JIS trail byte can look like a directory separator in CP437.
        if let Some(path) = local_path {
            return Ok((!path.ends_with(['/', '\\'])).then_some(path));
        }
        if entry.is_dir() {
            return Ok(None);
        }
        Ok(Some(entry.name().map_err(super::zip_error)?.into_owned()))
    }
}

fn same_path(left: &[u8], right: &[u8]) -> bool {
    left.split(|b| matches!(b, b'/' | b'\\'))
        .eq(right.split(|b| matches!(b, b'/' | b'\\')))
}

fn matches_legacy_path(raw: &[u8], path: &[u8]) -> bool {
    // ZipArchive's CP437 decoder is private, and discarded duplicates have
    // no ZipFileEntry from which to retrieve a decoded name.
    const HIGH: [char; 128] = [
        'Ç', 'ü', 'é', 'â', 'ä', 'à', 'å', 'ç', 'ê', 'ë', 'è', 'ï', 'î', 'ì', 'Ä', 'Å', 'É', 'æ',
        'Æ', 'ô', 'ö', 'ò', 'û', 'ù', 'ÿ', 'Ö', 'Ü', '¢', '£', '¥', '₧', 'ƒ', 'á', 'í', 'ó', 'ú',
        'ñ', 'Ñ', 'ª', 'º', '¿', '⌐', '¬', '½', '¼', '¡', '«', '»', '░', '▒', '▓', '│', '┤', '╡',
        '╢', '╖', '╕', '╣', '║', '╗', '╝', '╜', '╛', '┐', '└', '┴', '┬', '├', '─', '┼', '╞', '╟',
        '╚', '╔', '╩', '╦', '╠', '═', '╬', '╧', '╨', '╤', '╥', '╙', '╘', '╒', '╓', '╫', '╪', '┘',
        '┌', '█', '▄', '▌', '▐', '▀', 'α', 'ß', 'Γ', 'π', 'Σ', 'σ', 'µ', 'τ', 'Φ', 'Θ', 'Ω', 'δ',
        '∞', 'φ', 'ε', '∩', '≡', '±', '≥', '≤', '⌠', '⌡', '÷', '≈', '°', '∙', '·', '√', 'ⁿ', '²',
        '■', '\u{a0}',
    ];
    let cp437: String = raw
        .iter()
        .map(|&b| {
            if b.is_ascii() {
                char::from(b)
            } else {
                HIGH[usize::from(b - 128)]
            }
        })
        .collect();
    // Decode before folding separators: 0x5c can be a Shift-JIS trail byte.
    same_path(cp437.as_bytes(), path)
        || encoding_rs::SHIFT_JIS
            .decode_without_bom_handling_and_without_replacement(raw)
            .is_some_and(|decoded| same_path(decoded.as_bytes(), path))
}

fn check_local(reader: &mut Reader, central: &CentralName) -> Result<(u64, Option<String>)> {
    reader.seek(SeekFrom::Start(central.local_offset))?;
    let mut header = [0; 30];
    reader.read_exact(&mut header)?;
    if &header[..4] != b"PK\x03\x04" {
        return Err(Error::Invalid("ZIP local header signature"));
    }
    const MASKED: u16 = 1 << 13;
    const UTF8: u16 = 1 << 11;
    let flags = u16_at(&header, 6);
    let len = usize::from(u16_at(&header, 26));
    let variable_len = len + usize::from(u16_at(&header, 28));
    let start = reader
        .stream_position()?
        .checked_add(variable_len as u64)
        .ok_or(Error::Invalid("ZIP local header overflow"))?;
    if len == 0 || flags & MASKED != 0 {
        return Ok((start, None));
    }
    let mut variable = vec![0; variable_len];
    reader.read_exact(&mut variable)?;
    let (name, extra) = variable.split_at(len);
    let (local, unicode) = effective_name(name, extra);
    if (central.unicode == UnicodePath::Valid && unicode != UnicodePath::Valid)
        || ((flags ^ central.flags) & UTF8 != 0 && (!local.is_ascii() || !central.name.is_ascii()))
    {
        return Ok((start, None));
    }
    let matches = match (&central.unicode, &unicode) {
        (UnicodePath::Invalid, UnicodePath::Valid) => false,
        (UnicodePath::Absent, UnicodePath::Valid) if central.flags & UTF8 == 0 => {
            same_path(&central.name, local)
                || (same_path(&central.name, name) && matches_legacy_path(&central.name, local))
        }
        _ => same_path(&central.name, local),
    };
    if !matches {
        return Err(Error::Invalid("ZIP local and central filenames differ"));
    }
    let local_path = if central.unicode == UnicodePath::Absent && unicode == UnicodePath::Valid {
        Some(String::from_utf8(local.to_vec()).map_err(|_| Error::Invalid("ZIP Unicode path"))?)
    } else {
        None
    };
    Ok((start, local_path))
}

fn rebase_entry(
    reader: &Reader,
    entry: &mut [u8; 46],
    mut extra: &[u8],
    directory_start: u64,
) -> Result<(Vec<u8>, u64)> {
    let disk = u16_at(entry, 34);
    let relative = u32_at(entry, 42);
    let mut disk_number = u32::from(disk);
    let mut offset = u64::from(relative);
    let mut zip64_sizes = Vec::new();
    let mut rebuilt = Vec::new();
    let mut saw_zip64 = false;
    while !extra.is_empty() {
        if extra.len() < 4 {
            return Err(Error::Invalid("short ZIP extra field"));
        }
        let kind = u16_at(extra, 0);
        let length = 4 + u16_at(extra, 2) as usize;
        let (field, rest) = extra
            .split_at_checked(length)
            .ok_or(Error::Invalid("short ZIP extra field"))?;
        extra = rest;
        if kind != 1 {
            rebuilt.extend(field);
            continue;
        }
        if saw_zip64 {
            return Err(Error::Invalid("duplicate ZIP64 extra field"));
        }
        saw_zip64 = true;
        let size_bytes = zip64_size_bytes(entry);
        let (sizes, values) = field[4..]
            .split_at_checked(size_bytes)
            .ok_or(Error::Invalid("short ZIP64 size field"))?;
        zip64_sizes.extend(sizes);
        let mut values = values;
        if relative == u32::MAX {
            let (bytes, rest) = values
                .split_at_checked(8)
                .ok_or(Error::Invalid("short ZIP64 entry offset"))?;
            offset = u64_at(bytes, 0);
            values = rest;
        }
        if disk == u16::MAX {
            disk_number = values
                .get(..4)
                .map(|value| u32_at(value, 0))
                .ok_or(Error::Invalid("short ZIP64 disk number"))?;
        }
    }
    if !saw_zip64
        && (disk == u16::MAX
            || relative == u32::MAX
            || u32_at(entry, 24) == u32::MAX
            || u32_at(entry, 20) == u32::MAX)
    {
        return Err(Error::Invalid("missing ZIP64 entry data"));
    }
    let offset = absolute(reader, disk_number, offset)?;
    if offset >= directory_start {
        return Err(Error::Invalid("ZIP entry offset overlaps directory"));
    }
    entry[34..36].copy_from_slice(&0u16.to_le_bytes());
    entry[42..46].copy_from_slice(&u32::try_from(offset).unwrap_or(u32::MAX).to_le_bytes());
    if offset >= u32::MAX as u64 {
        zip64_sizes.extend(offset.to_le_bytes());
    }
    if !zip64_sizes.is_empty() {
        rebuilt.extend(1u16.to_le_bytes());
        rebuilt.extend((zip64_sizes.len() as u16).to_le_bytes());
        rebuilt.extend(zip64_sizes);
    }
    let extra_len = u16::try_from(rebuilt.len())
        .map_err(|_| Error::Invalid("ZIP extra fields exceed limit"))?;
    entry[30..32].copy_from_slice(&extra_len.to_le_bytes());
    Ok((rebuilt, offset))
}

fn read_end(reader: &mut Reader) -> Result<Directory> {
    let size = reader.seek(SeekFrom::End(0))?;
    let tail_size = size.min(22 + u64::from(u16::MAX));
    let mut tail = vec![0; tail_size as usize];
    reader.seek(SeekFrom::Start(size - tail_size))?;
    reader.read_exact(&mut tail)?;
    let position = tail
        .windows(4)
        .enumerate()
        .rev()
        .find_map(|(index, candidate)| {
            let bytes = &tail[index..];
            (candidate == EOCD
                && bytes.len() >= 22
                && usize::from(u16_at(bytes, 20)) == bytes.len() - 22)
                .then_some(index)
        })
        .ok_or(Error::Invalid("ZIP end record missing"))?;
    let record = &tail[position..];
    let main_position = size - tail_size + position as u64;
    let end_disk = u16_at(record, 4);
    let start_disk = u16_at(record, 6);
    let count = u16_at(record, 10);
    let central_size = u32_at(record, 12);
    let offset = u32_at(record, 16);
    if main_position >= 20 {
        let mut locator = [0; 20];
        reader.seek(SeekFrom::Start(main_position - 20))?;
        reader.read_exact(&mut locator)?;
        if &locator[..4] == ZIP64_LOCATOR {
            let last_disk = u32_at(&locator, 4);
            let disks = u32_at(&locator, 16);
            let split = disks > 1;
            check_disks(reader, disks, last_disk, split)?;
            let offset64 = u64_at(&locator, 8);
            let zip64_offset = if split {
                absolute(reader, last_disk, offset64)?
            } else {
                offset64
            };
            let mut record64 = [0; 56];
            reader.seek(SeekFrom::Start(zip64_offset))?;
            reader.read_exact(&mut record64)?;
            if &record64[..4] != ZIP64_END {
                return Err(Error::Invalid("ZIP64 end record missing"));
            }
            let start_disk = u32_at(&record64, 20);
            let offset = u64_at(&record64, 48);
            return Ok(Directory {
                offset: if split {
                    absolute(reader, start_disk, offset)?
                } else {
                    offset
                },
                size: u64_at(&record64, 40),
                entries: u64_at(&record64, 32),
                split,
            });
        }
    }
    let split = end_disk > 0;
    check_disks(reader, u32::from(end_disk) + 1, u32::from(end_disk), split)?;
    Ok(Directory {
        offset: if split {
            absolute(reader, u32::from(start_disk), u64::from(offset))?
        } else {
            u64::from(offset)
        },
        size: u64::from(central_size),
        entries: u64::from(count),
        split,
    })
}

fn check_disks(reader: &Reader, total: u32, end: u32, split: bool) -> Result<()> {
    if end.checked_add(1) != Some(total)
        || (split && total as usize != reader.volume_offsets().len() - 1)
    {
        return Err(Error::Invalid("missing or out-of-order ZIP volumes"));
    }
    Ok(())
}

fn absolute(reader: &Reader, disk: u32, offset: u64) -> Result<u64> {
    let ranges = reader.volume_offsets();
    let disk = disk as usize;
    let end = ranges
        .get(disk + 1)
        .ok_or(Error::Invalid("missing ZIP volume"))?;
    ranges[disk]
        .checked_add(offset)
        .filter(|absolute| absolute <= end)
        .ok_or(Error::Invalid("ZIP volume offset"))
}

fn u16_at(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(array_at(bytes, offset))
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(array_at(bytes, offset))
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(array_at(bytes, offset))
}

fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> [u8; N] {
    let mut array = [0; N];
    array.copy_from_slice(&bytes[offset..offset + N]);
    array
}

impl Read for Normalized {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let count = if self.position >= self.size {
            return Ok(0);
        } else if (self.body_limit..self.body_limit + self.directory.len() as u64)
            .contains(&self.position)
        {
            let offset = (self.position - self.body_limit) as usize;
            (&self.directory[offset..]).read(out)?
        } else {
            let end = if self.position < self.body_limit {
                self.body_limit
            } else {
                self.size
            };
            let limit = (end - self.position).min(out.len() as u64) as usize;
            self.reader.seek(SeekFrom::Start(self.position))?;
            self.reader.read(&mut out[..limit])?
        };
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for Normalized {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let position = match from {
            SeekFrom::Start(pos) => Some(pos),
            SeekFrom::Current(delta) => self.position.checked_add_signed(delta),
            SeekFrom::End(delta) => self.size.checked_add_signed(delta),
        };
        self.position = position.ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.position)
    }
}

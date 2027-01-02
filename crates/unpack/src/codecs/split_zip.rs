use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use zip::HasZipMetadata;

use crate::{input::Reader, Error, Result, MAX_ENTRIES};

const CENTRAL_LIMIT: u64 = 8 * 1024 * 1024;
const DIRECTORY_BUFFER_BYTES: usize = 64 * 1024;
/// The ZIP64 field that an entry gets when its volume starts beyond 4 GiB.
const OFFSET_FIELD_BYTES: usize = 4 + 8;
/// The ZIP64 end record, its locator and the end record.
const END_BYTES: usize = 56 + 20 + 22;
const EOCD: &[u8; 4] = b"PK\x05\x06";
const ZIP64_END: &[u8; 4] = b"PK\x06\x06";
const ZIP64_LOCATOR: &[u8; 4] = b"PK\x06\x07";
const CENTRAL: &[u8; 4] = b"PK\x01\x02";

struct CentralName {
    local_offset: u64,
    flags: u16,
    raw: Range<usize>,
    name: Range<usize>,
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
    directory: Arc<[u8]>,
    entries: BTreeMap<u64, CentralName>,
}

pub(super) struct Normalized {
    reader: Reader,
    position: u64,
    size: u64,
    directory: Arc<[u8]>,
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
    let mut entries = BTreeMap::new();
    reader.seek(SeekFrom::Start(end.offset))?;
    let mut directory = Vec::with_capacity(
        end.size as usize + end.entries as usize * OFFSET_FIELD_BYTES + END_BYTES,
    );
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
        let (local_offset, raw_range, extra_range) = if end.split {
            let (rebased, offset) =
                rebase_entry(scan.get_ref().get_ref(), &mut entry, extra, end.offset)?;
            directory.extend(entry);
            let raw_start = directory.len();
            directory.extend(name);
            let raw_end = directory.len();
            let extra_start = directory.len();
            directory.extend(rebased);
            let extra_end = directory.len();
            directory.extend(comment);
            (offset, raw_start..raw_end, extra_start..extra_end)
        } else {
            // Serve this same directory to ZipArchive without another storage pass.
            directory.extend(entry);
            let raw_start = directory.len();
            directory.extend(&variable);
            let raw_end = raw_start + name_len;
            let extra_end = raw_end + extra_len;
            (
                local_offset(&entry, extra)?,
                raw_start..raw_end,
                raw_end..extra_end,
            )
        };
        let (effective, unicode) = effective_name_range(&directory, raw_range.clone(), extra_range);
        entries.insert(
            central_offset,
            CentralName {
                local_offset,
                flags: u16_at(&entry, 8),
                raw: raw_range,
                name: effective,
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
    let directory: Arc<[u8]> = directory.into();
    let names = Names {
        reader: reader.clone(),
        directory: Arc::clone(&directory),
        entries,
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

fn effective_name_range(
    directory: &[u8],
    raw: Range<usize>,
    extra: Range<usize>,
) -> (Range<usize>, UnicodePath) {
    let mut extra_pos = extra.start;
    let raw_bytes = &directory[raw.clone()];
    let mut crc = None;
    let mut result = (raw, UnicodePath::Invalid);
    let mut saw_field = false;
    while extra_pos + 4 <= extra.end {
        let kind = u16_at(&directory[extra_pos..], 0);
        let len = usize::from(u16_at(&directory[extra_pos..], 2));
        let field_start = extra_pos + 4;
        let Some(field_end) = field_start.checked_add(len).filter(|&end| end <= extra.end) else {
            break;
        };
        extra_pos = field_end;
        if kind != 0x7075 {
            continue;
        }
        saw_field = true;
        let field = &directory[field_start..field_end];
        if field.len() >= 5
            && field[0] == 1
            && u32_at(field, 1) == *crc.get_or_insert_with(|| crc32fast::hash(raw_bytes))
            && std::str::from_utf8(&field[5..]).is_ok()
        {
            result = (field_start + 5..field_end, UnicodePath::Valid);
        }
    }
    if !saw_field {
        return (result.0, UnicodePath::Absent);
    }
    result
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
                check_local(&mut self.reader, &self.directory, central)?;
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
        if central.local_offset != entry.header_start()
            || &self.directory[central.name.clone()] != entry.name_raw()
        {
            return Err(Error::Invalid("inconsistent ZIP central header"));
        }
        let (start, local_path) = check_local(&mut self.reader, &self.directory, central)?;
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

fn cp437_char(byte: u8) -> char {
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
    if byte.is_ascii() {
        char::from(byte)
    } else {
        HIGH[usize::from(byte - 128)]
    }
}

fn same_sep(left: char, right: char) -> bool {
    left == right || (matches!(left, '/' | '\\') && matches!(right, '/' | '\\'))
}

fn cp437_matches(raw: &[u8], utf8: &str) -> bool {
    let mut raw_chars = raw.iter().map(|&b| cp437_char(b));
    let mut utf8_chars = utf8.chars();
    loop {
        match (raw_chars.next(), utf8_chars.next()) {
            (Some(a), Some(b)) if same_sep(a, b) => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn is_sjis_lead(byte: u8) -> bool {
    matches!(byte, 0x81..=0x9f | 0xe0..=0xfc)
}

fn is_sjis_trail(byte: u8) -> bool {
    matches!(byte, 0x40..=0x7e | 0x80..=0xfc)
}

fn shift_jis_compatible(mut raw: &[u8], utf8: &str) -> bool {
    let mut chars = utf8.chars();
    while let Some((&b, rest)) = raw.split_first() {
        let Some(ch) = chars.next() else {
            return false;
        };
        if is_sjis_lead(b) {
            let Some((&trail, tail)) = rest.split_first() else {
                return false;
            };
            if !is_sjis_trail(trail) || ch.is_ascii() {
                return false;
            }
            raw = tail;
        } else if (0xa1..=0xdf).contains(&b) {
            if ch.is_ascii() {
                return false;
            }
            raw = rest;
        } else if b.is_ascii() {
            if !same_sep(char::from(b), ch) {
                return false;
            }
            raw = rest;
        } else {
            return false;
        }
    }
    chars.next().is_none()
}

fn same_legacy_raw(mut left: &[u8], mut right: &[u8]) -> bool {
    if left == right {
        return true;
    }
    while let (Some((&a, a_rest)), Some((&b, b_rest))) = (left.split_first(), right.split_first()) {
        if is_sjis_lead(a) && is_sjis_lead(b) {
            if let (Some((&at, a_tail)), Some((&bt, b_tail))) =
                (a_rest.split_first(), b_rest.split_first())
            {
                if a == b && at == bt && is_sjis_trail(at) {
                    left = a_tail;
                    right = b_tail;
                    continue;
                }
            }
        }
        if a == b || (matches!(a, b'/' | b'\\') && matches!(b, b'/' | b'\\')) {
            left = a_rest;
            right = b_rest;
        } else {
            return false;
        }
    }
    left.is_empty() && right.is_empty()
}

fn matches_legacy_path(raw: &[u8], path: &[u8]) -> bool {
    let Ok(utf8) = std::str::from_utf8(path) else {
        return false;
    };
    // Decode before folding separators so a Shift-JIS 0x5c trail byte is never
    // confused with a path separator.
    cp437_matches(raw, utf8) || shift_jis_compatible(raw, utf8)
}

fn check_local(
    reader: &mut Reader,
    directory: &[u8],
    central: &CentralName,
) -> Result<(u64, Option<String>)> {
    let central_raw = &directory[central.raw.clone()];
    let central_name = &directory[central.name.clone()];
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
    let central_utf8_override = central.unicode == UnicodePath::Valid;
    let local_utf8_override = unicode == UnicodePath::Valid;
    // Per APPNOTE §4.6.9, an invalid Unicode Path extra field (e.g. stale CRC)
    // is ignored and falls back to the standard raw filename field.
    let matches = match (central_utf8_override, local_utf8_override) {
        (true, true) => same_path(central_name, local),
        (true, false) => {
            if flags & UTF8 != 0 {
                same_path(central_name, local)
            } else {
                matches_legacy_path(local, central_name)
                    && (central.flags & UTF8 != 0 || same_legacy_raw(central_raw, local))
            }
        }
        (false, true) => {
            if central.flags & UTF8 != 0 {
                same_path(central_raw, local)
            } else {
                matches_legacy_path(central_raw, local)
                    && (flags & UTF8 != 0 || same_legacy_raw(central_raw, name))
            }
        }
        (false, false) => match (central.flags & UTF8 != 0, flags & UTF8 != 0) {
            (true, true) | (false, false) => same_path(central_raw, name),
            (true, false) => matches_legacy_path(name, central_raw),
            (false, true) => matches_legacy_path(central_raw, name),
        },
    };
    if !matches {
        return Err(Error::Invalid("ZIP local and central filenames differ"));
    }
    let local_path = if !central_utf8_override && local_utf8_override {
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
            let record64_disk = u32_at(&locator, 4);
            let disks = u32_at(&locator, 16);
            let split = disks > 1;
            check_zip64_disks(reader, disks, record64_disk, split)?;
            let offset64 = u64_at(&locator, 8);
            let zip64_offset = if split {
                absolute(reader, record64_disk, offset64)?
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

fn check_zip64_disks(reader: &Reader, total: u32, record_disk: u32, split: bool) -> Result<()> {
    if record_disk >= total || (split && total as usize != reader.volume_offsets().len() - 1) {
        return Err(Error::Invalid("missing or out-of-order ZIP volumes"));
    }
    Ok(())
}

fn absolute(reader: &Reader, disk: u32, offset: u64) -> Result<u64> {
    absolute_from(reader.volume_offsets(), disk, offset)
}

fn absolute_from(ranges: &[u64], disk: u32, offset: u64) -> Result<u64> {
    let disk = disk as usize;
    let end = disk
        .checked_add(1)
        .and_then(|next| ranges.get(next))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absolute_rejects_max_disk_number_without_overflow() {
        assert!(matches!(
            absolute_from(&[0, 16, 32], u32::MAX, 0),
            Err(Error::Invalid("missing ZIP volume"))
        ));
        assert_eq!(absolute_from(&[0, 16, 32], 1, 8).ok(), Some(24));
    }
}

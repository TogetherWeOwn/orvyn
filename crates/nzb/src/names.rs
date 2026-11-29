use nzb_unpack::Format;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArchiveVolume<'a> {
    pub base: &'a str,
    pub format: Format,
    /// Zero for a standalone archive or the first old-style RAR volume.
    /// The terminal .zip of a .z01 set sorts after its numbered disks.
    pub index: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParityName<'a> {
    pub base: &'a str,
    /// First recovery exponent and advertised recovery count.
    pub range: Option<(u32, u32)>,
}

/// Interpret conventional archive suffixes without changing the original name.
pub fn archive_volume(name: &str) -> Option<ArchiveVolume<'_>> {
    let (base, ext) = name.rsplit_once('.')?;
    let (base, format, index) = match ext {
        ext if ext.eq_ignore_ascii_case("rar") => {
            let part = base.rsplit_once('.').and_then(|(stem, part)| {
                let (prefix, number) = part.split_at_checked(4)?;
                if !prefix.eq_ignore_ascii_case("part") {
                    return None;
                }
                decimal(number)
                    .filter(|&index| index > 0)
                    .map(|index| (stem, index))
            });
            let (base, index) = part.unwrap_or((base, 0));
            (base, Format::Rar, index)
        }
        ext if ext.eq_ignore_ascii_case("7z") => (base, Format::SevenZip, 0),
        ext if ext.eq_ignore_ascii_case("zip") => (base, Format::Zip, u32::MAX),
        ext if ext.len() == 3 => {
            let (prefix, number) = ext.split_at_checked(1)?;
            match prefix.as_bytes()[0].to_ascii_lowercase() {
                b'r' => (base, Format::Rar, decimal(number)? + 1),
                b'z' => (base, Format::Zip, decimal(number)?),
                _ => {
                    let (base, kind) = base.rsplit_once('.')?;
                    let format = if kind.eq_ignore_ascii_case("7z") {
                        Format::SevenZip
                    } else if kind.eq_ignore_ascii_case("zip") {
                        Format::Zip
                    } else {
                        return None;
                    };
                    (base, format, decimal(ext)?)
                }
            }
        }
        _ => return None,
    };
    (!base.is_empty()).then_some(ArchiveVolume {
        base,
        format,
        index,
    })
}

pub fn parity_name(name: &str) -> Option<ParityName<'_>> {
    let (base, ext) = name.rsplit_once('.')?;
    if base.is_empty() || !ext.eq_ignore_ascii_case("par2") {
        return None;
    }
    let range = base.rsplit_once('.').and_then(|(stem, volume)| {
        let (prefix, suffix) = volume.split_at_checked(3)?;
        if stem.is_empty() || !prefix.eq_ignore_ascii_case("vol") {
            return None;
        }
        let (start, count) = suffix.split_once('+')?;
        Some(ParityName {
            base: stem,
            range: Some((decimal(start)?, decimal(count)?)),
        })
    });
    Some(range.unwrap_or(ParityName { base, range: None }))
}

/// Find a posting's filename hint. An article's yEnc name and PAR2 metadata
/// remain authoritative when the hint is absent or ambiguous.
pub fn subject_filename(subject: &str) -> Option<&str> {
    let quoted = || subject.split(['"', '“', '”']);
    let explicit = || quoted().skip(1).step_by(2).map(trim_posting);
    let fields = || {
        quoted()
            .flat_map(|field| field.split(" - "))
            .map(trim_posting)
    };
    let is_volume = |name: &&str| {
        safe_name(name) && (archive_volume(name).is_some() || parity_name(name).is_some())
    };
    explicit()
        .find(is_volume)
        .or_else(|| fields().find(is_volume))
        .or_else(|| explicit().find(|name| is_filename(name)))
        .or_else(|| fields().find(|name| is_filename(name)))
        .or_else(|| explicit().find(|name| safe_name(name)))
        .or_else(|| {
            let subject = trim_posting(subject);
            (safe_name(subject)
                && subject.len() >= 24
                && subject.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then_some(subject)
        })
}

fn is_filename(name: &str) -> bool {
    safe_name(name)
        && name.rsplit_once('.').is_some_and(|(stem, ext)| {
            !stem.is_empty()
                && [
                    "mkv", "mp4", "avi", "m4v", "mov", "webm", "ts", "m2ts", "flac", "mp3", "m4a",
                    "aac", "wav", "ogg", "srt", "ass", "nfo", "sfv", "txt", "pdf", "epub", "iso",
                    "jpg", "jpeg", "png",
                ]
                .iter()
                .any(|known| ext.eq_ignore_ascii_case(known))
        })
}

fn trim_posting(mut name: &str) -> &str {
    name = name.trim();
    loop {
        if let Some(inner) = name
            .strip_prefix('\'')
            .and_then(|inner| inner.strip_suffix('\''))
        {
            name = inner.trim();
            continue;
        }
        if let Some((_, rest)) = name
            .strip_prefix('[')
            .and_then(|rest| rest.split_once(']'))
            .or_else(|| name.strip_prefix('(').and_then(|rest| rest.split_once(')')))
            .filter(|(tag, _)| part_indicator(tag))
        {
            name = rest.trim_start();
            continue;
        }
        if let Some((rest, _)) = name
            .strip_suffix(']')
            .and_then(|rest| rest.rsplit_once('['))
            .or_else(|| {
                name.strip_suffix(')')
                    .and_then(|rest| rest.rsplit_once('('))
            })
            .filter(|(_, tag)| part_indicator(tag))
        {
            name = rest.trim_end();
            continue;
        }
        let position = name.rfind(char::is_whitespace);
        if let Some(position) = position {
            if name[position..].trim_start().eq_ignore_ascii_case("yenc") {
                name = name[..position].trim_end();
                continue;
            }
        }
        return name;
    }
}

fn part_indicator(tag: &str) -> bool {
    tag.split_once('/').is_some_and(|(part, total)| {
        decimal(part.trim())
            .zip(decimal(total.trim()))
            .is_some_and(|(part, total)| part <= total && total != 0)
    })
}

fn decimal(value: &str) -> Option<u32> {
    if value.bytes().all(|byte| byte.is_ascii_digit()) {
        value.parse().ok()
    } else {
        None
    }
}

fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 240
        && !matches!(name, "." | "..")
        && !name.contains(['/', '\\', ':', '"', '“', '”'])
        && !name.chars().any(char::is_control)
}

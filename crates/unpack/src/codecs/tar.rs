use std::io::{self, Read};

use crate::{bridge::Bridge, Error, Output, Result, MAX_ENTRIES};

const BLOCK: usize = 512;
const MAX_METADATA: u64 = 8192;

pub(crate) fn is_tar_header(header: &[u8]) -> bool {
    header.len() == BLOCK && valid_checksum(header)
}

fn valid_checksum(header: &[u8]) -> bool {
    let sum = header
        .iter()
        .enumerate()
        .map(|(offset, &byte)| {
            u64::from(if (148..156).contains(&offset) {
                b' '
            } else {
                byte
            })
        })
        .sum::<u64>();
    number(&header[148..156]) == Ok(sum)
}

fn number(bytes: &[u8]) -> std::result::Result<u64, ()> {
    if bytes[0] == 0x80 {
        return bytes[1..].iter().try_fold(0u64, |acc, &byte| {
            acc.checked_mul(256)
                .and_then(|acc| acc.checked_add(u64::from(byte)))
                .ok_or(())
        });
    }
    let bytes = std::str::from_utf8(bytes).map_err(|_| ())?;
    let value = bytes.trim_matches([' ', '\0']);
    if value.is_empty() {
        Ok(0)
    } else {
        u64::from_str_radix(value, 8).map_err(|_| ())
    }
}

fn text(bytes: &[u8]) -> Result<&str> {
    let end = bytes
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(bytes.len());
    std::str::from_utf8(&bytes[..end]).map_err(|_| Error::Invalid("invalid TAR path encoding"))
}

fn pax_path(mut metadata: &[u8]) -> Result<Option<String>> {
    let mut path = None;
    let invalid = || Error::Invalid("invalid TAR extended metadata");
    while !metadata.is_empty() {
        let space = metadata
            .iter()
            .position(|&byte| byte == b' ')
            .ok_or_else(invalid)?;
        let len = std::str::from_utf8(&metadata[..space])
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|&len| len > space + 2 && len <= metadata.len())
            .ok_or_else(invalid)?;
        let record = metadata[space + 1..len]
            .strip_suffix(b"\n")
            .ok_or_else(invalid)?;
        if let Some(value) = record.strip_prefix(b"path=") {
            path = Some(
                std::str::from_utf8(value)
                    .map_err(|_| invalid())?
                    .to_owned(),
            );
        } else if record.starts_with(b"size=") || record.starts_with(b"GNU.sparse") {
            return Err(Error::Invalid(
                "unsupported TAR size override or sparse file",
            ));
        }
        metadata = &metadata[len..];
    }
    Ok(path)
}

pub(super) fn decode(mut reader: impl Read, bridge: &Bridge) -> Result<()> {
    let mut header = [0u8; BLOCK];
    let mut next_path = None;
    // Bound metadata and directory records as well as the number of files.
    for _ in 0..=MAX_ENTRIES * 2 {
        reader.read_exact(&mut header)?;
        if header.iter().all(|&byte| byte == 0) {
            reader.read_exact(&mut header)?;
            if next_path.is_some() || header.iter().any(|&byte| byte != 0) {
                return Err(Error::Invalid("invalid TAR end marker"));
            }
            return Ok(());
        }
        if !valid_checksum(&header) {
            return Err(Error::Invalid("TAR header checksum mismatch"));
        }
        let size =
            number(&header[124..136]).map_err(|_| Error::Invalid("invalid TAR entry size"))?;
        match header[156] {
            kind @ (b'L' | b'x' | b'g') if size <= MAX_METADATA => {
                let mut metadata = vec![0; size as usize];
                reader.read_exact(&mut metadata)?;
                if kind == b'L' {
                    next_path = Some(text(&metadata)?.to_owned());
                } else if let Some(path) = pax_path(&metadata)? {
                    if kind == b'g' {
                        return Err(Error::Invalid("unsupported global TAR path override"));
                    }
                    next_path = Some(path);
                }
            }
            b'5' if size == 0 => {
                next_path.take();
            }
            0 | b'0' | b'7' => {
                let path = match next_path.take() {
                    Some(path) => path,
                    None => {
                        let leaf = text(&header[..100])?;
                        let prefix = if &header[257..263] == b"ustar\0" {
                            text(&header[345..500])?
                        } else {
                            ""
                        };
                        if prefix.is_empty() {
                            leaf.to_owned()
                        } else {
                            format!("{prefix}/{leaf}")
                        }
                    }
                };
                // Some TAR writers prefix relative member names with "./".
                let mut path = path.as_str();
                while let Some(relative) = path.strip_prefix("./") {
                    path = relative;
                }
                let mut output = Output::begin(bridge, path.to_owned(), size)?;
                io::copy(&mut (&mut reader).take(size), &mut output)?;
                output.finish()?;
            }
            _ => return Err(Error::Invalid("unsupported TAR entry type")),
        }
        let padding = ((BLOCK as u64 - size % BLOCK as u64) % BLOCK as u64) as usize;
        reader.read_exact(&mut header[..padding])?;
    }
    Err(Error::Invalid("too many TAR records"))
}

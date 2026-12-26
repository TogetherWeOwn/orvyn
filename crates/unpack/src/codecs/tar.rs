#![warn(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap
)]

use std::io::{Read, Write};

use crate::{bridge::Bridge, Error, Output, Result, MAX_ENTRIES};

const BLOCK: usize = 512;
const MAX_METADATA: u64 = 8192;
const COPY_BYTES: usize = 128 * 1024;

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
    let mut copy_buffer = vec![0; COPY_BYTES];
    let mut next_path = None;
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
                let metadata_len =
                    usize::try_from(size).map_err(|_| Error::Invalid("invalid TAR entry size"))?;
                let mut metadata = vec![0; metadata_len];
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
                let mut remaining = size;
                while remaining != 0 {
                    let chunk = usize::try_from(remaining)
                        .unwrap_or(copy_buffer.len())
                        .min(copy_buffer.len());
                    reader.read_exact(&mut copy_buffer[..chunk])?;
                    output.write_all(&copy_buffer[..chunk])?;
                    remaining -= chunk as u64;
                }
                output.finish()?;
            }
            _ => return Err(Error::Invalid("unsupported TAR entry type")),
        }
        let padding = usize::try_from((BLOCK as u64 - size % BLOCK as u64) % BLOCK as u64)
            .map_err(|_| Error::Invalid("invalid TAR entry size"))?;
        reader.read_exact(&mut header[..padding])?;
    }
    Err(Error::Invalid("too many TAR records"))
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::{
        io,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };

    use futures_util::StreamExt;
    use nzb_storage::PART_SIZE;

    use super::*;
    use crate::{
        bridge::{self, Event},
        input::Reader,
    };

    const MEMBER_SIZE: usize = 16 * 1024 * 1024;
    const MEMBERS: usize = 4;
    const RECORD_SIZE: usize = BLOCK + MEMBER_SIZE;

    fn header(name: &str, size: usize) -> [u8; BLOCK] {
        let mut header = [0; BLOCK];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
        header[148..156].fill(b' ');
        header[156] = b'0';
        let checksum: u64 = header.iter().copied().map(u64::from).sum();
        header[148..156].copy_from_slice(format!("{checksum:06o}\0 ").as_bytes());
        header
    }

    struct CountPayloadReads<'a> {
        reader: Reader,
        calls: &'a AtomicUsize,
        position: usize,
    }

    impl Read for CountPayloadReads<'_> {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            if self.position < MEMBERS * RECORD_SIZE && self.position % RECORD_SIZE >= BLOCK {
                self.calls.fetch_add(1, Ordering::Relaxed);
            }
            let count = self.reader.read(out)?;
            self.position += count;
            Ok(count)
        }
    }

    #[test]
    fn large_members_use_fewer_payload_reads_without_extra_ranges() {
        let mut archive = vec![0; MEMBERS * RECORD_SIZE + 2 * BLOCK];
        for index in 0..MEMBERS {
            let offset = index * RECORD_SIZE;
            archive[offset..offset + BLOCK]
                .copy_from_slice(&header(&format!("member-{index}"), MEMBER_SIZE));
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let size = archive.len() as u64;
        let mut events = bridge::start(move |bridge| {
            let reader = Reader::new(bridge.clone(), &[size])?;
            decode(
                CountPayloadReads {
                    reader,
                    calls: &counted,
                    position: 0,
                },
                &bridge,
            )
        })
        .unwrap();

        futures_executor::block_on(async {
            let mut ranges = 0;
            let mut members = 0;
            let mut written = 0;
            loop {
                match events.next().await.unwrap() {
                    Event::Read(0, offset, length, reply) => {
                        let offset = usize::try_from(offset).unwrap();
                        ranges += 1;
                        reply
                            .send(Ok(archive[offset..offset + length].to_vec()))
                            .unwrap();
                    }
                    Event::Begin(path, len, reply) => {
                        assert_eq!(path, format!("member-{members}"));
                        assert_eq!(len, MEMBER_SIZE as u64);
                        written = 0;
                        reply.send(Ok(())).unwrap();
                    }
                    Event::Write(bytes, reply) => {
                        written += bytes.len();
                        reply.send(Ok(())).unwrap();
                    }
                    Event::End(reply) => {
                        assert_eq!(written, MEMBER_SIZE);
                        members += 1;
                        reply.send(Ok(())).unwrap();
                    }
                    Event::Done(result) => {
                        result.unwrap();
                        break;
                    }
                    _ => panic!("unexpected TAR decoder event"),
                }
            }
            assert_eq!(members, MEMBERS);
            assert_eq!(ranges, archive.len().div_ceil(PART_SIZE));
        });
        let baseline = MEMBERS * MEMBER_SIZE / (8 * 1024);
        let actual = calls.load(Ordering::Relaxed);
        assert!(actual <= baseline / 4, "{actual} payload reads");
    }
}

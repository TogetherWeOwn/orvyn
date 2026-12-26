use std::{
    io::{Cursor, Write},
    sync::OnceLock,
};

use md5::{Digest as _, Md5};
use zip::{write::SimpleFileOptions, CompressionMethod, ZipWriter};

const PAR2_MAGIC: &[u8; 8] = b"PAR2\0PKT";
const PAR2_MAIN: &[u8; 16] = b"PAR 2.0\0Main\0\0\0\0";
const PAR2_FILE_DESC: &[u8; 16] = b"PAR 2.0\0FileDesc";
const PAR2_IFSC: &[u8; 16] = b"PAR 2.0\0IFSC\0\0\0\0";
const PAR2_CREATOR: &[u8; 16] = b"PAR 2.0\0Creator\0";
const PAR2_RECOVERY: &[u8; 16] = b"PAR 2.0\0RecvSlic";
const GF_POLY: u32 = 0x1100b;
const GF_ORDER: u32 = 65_535;

pub fn build_par2_packet(set_id: [u8; 16], kind: &[u8; 16], body: &[u8]) -> Vec<u8> {
    let padded_len = body.len().next_multiple_of(4);
    let total_len = 64u64 + padded_len as u64;
    let mut packet = Vec::with_capacity(64 + padded_len);
    packet.extend_from_slice(PAR2_MAGIC);
    packet.extend_from_slice(&total_len.to_le_bytes());
    packet.extend_from_slice(&[0u8; 16]);
    packet.extend_from_slice(&set_id);
    packet.extend_from_slice(kind);
    packet.extend_from_slice(body);
    packet.resize(64 + padded_len, 0);
    let digest = Md5::digest(&packet[32..]);
    packet[16..32].copy_from_slice(&digest);
    packet
}

/// Build a valid PAR2 index volume and optional recovery volume for `files` with
/// the given `block_size` (must be a positive multiple of 4) and `recovery_exponents`.
pub fn build_par2_set(
    files: &[(&[u8], &[u8])],
    block_size: usize,
    recovery_exponents: &[u32],
) -> (Vec<u8>, Vec<u8>) {
    assert!(block_size > 0 && block_size.is_multiple_of(4));

    struct Entry {
        id: [u8; 16],
        desc_body: Vec<u8>,
        ifsc_body: Vec<u8>,
        blocks: Vec<Vec<u8>>,
    }

    let mut entries = Vec::with_capacity(files.len());
    for &(name, data) in files {
        let full_md5: [u8; 16] = Md5::digest(data).into();
        let prefix_len = data.len().min(16 * 1024);
        let first_16k_md5: [u8; 16] = Md5::digest(&data[..prefix_len]).into();
        let length = data.len() as u64;

        let mut id_hasher = Md5::new();
        id_hasher.update(first_16k_md5);
        id_hasher.update(length.to_le_bytes());
        id_hasher.update(name);
        let id: [u8; 16] = id_hasher.finalize().into();

        let mut desc_body = Vec::with_capacity(56 + name.len());
        desc_body.extend_from_slice(&id);
        desc_body.extend_from_slice(&full_md5);
        desc_body.extend_from_slice(&first_16k_md5);
        desc_body.extend_from_slice(&length.to_le_bytes());
        desc_body.extend_from_slice(name);

        let block_count = data.len().div_ceil(block_size);
        let mut ifsc_body = Vec::with_capacity(16 + block_count * 20);
        ifsc_body.extend_from_slice(&id);
        let mut blocks = Vec::with_capacity(block_count);
        for index in 0..block_count {
            let start = index * block_size;
            let end = (start + block_size).min(data.len());
            let mut slice = vec![0u8; block_size];
            slice[..end - start].copy_from_slice(&data[start..end]);
            let md5: [u8; 16] = Md5::digest(&slice).into();
            let crc = crc32fast::hash(&slice);
            ifsc_body.extend_from_slice(&md5);
            ifsc_body.extend_from_slice(&crc.to_le_bytes());
            blocks.push(slice);
        }

        entries.push(Entry {
            id,
            desc_body,
            ifsc_body,
            blocks,
        });
    }

    entries.sort_by_key(|entry| entry.id);

    let mut main_body = Vec::with_capacity(12 + entries.len() * 16);
    main_body.extend_from_slice(&(block_size as u64).to_le_bytes());
    main_body.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for entry in &entries {
        main_body.extend_from_slice(&entry.id);
    }
    let set_id: [u8; 16] = Md5::digest(&main_body).into();

    let mut index_vol = Vec::new();
    index_vol.extend_from_slice(&build_par2_packet(set_id, PAR2_MAIN, &main_body));
    for entry in &entries {
        index_vol.extend_from_slice(&build_par2_packet(set_id, PAR2_FILE_DESC, &entry.desc_body));
        index_vol.extend_from_slice(&build_par2_packet(set_id, PAR2_IFSC, &entry.ifsc_body));
    }
    index_vol.extend_from_slice(&build_par2_packet(
        set_id,
        PAR2_CREATOR,
        b"nzb-fuzz-builder",
    ));

    let mut recovery_vol = Vec::new();
    if !recovery_exponents.is_empty() {
        let field = Gf16::get();
        let mut logs =
            (1..GF_ORDER).filter(|log| [3, 5, 17, 257].iter().all(|factor| log % factor != 0));
        let mut all_blocks: Vec<(u16, &[u8])> = Vec::new();
        for entry in &entries {
            for block in &entry.blocks {
                if let Some(log) = logs.next() {
                    all_blocks.push((log as u16, block.as_slice()));
                }
            }
        }
        for &exp in recovery_exponents {
            let mut body = vec![0u8; 4 + block_size];
            body[..4].copy_from_slice(&exp.to_le_bytes());
            let exp_mod = (exp % GF_ORDER) as u16;
            for &(log, block) in &all_blocks {
                let coeff = field.power(log, exp_mod);
                if coeff == 0 {
                    continue;
                }
                for (dst, src) in body[4..]
                    .as_chunks_mut::<2>()
                    .0
                    .iter_mut()
                    .zip(block.as_chunks::<2>().0)
                {
                    let word = u16::from_le_bytes(*src);
                    let prod = field.mul(word, coeff);
                    *dst = (u16::from_le_bytes(*dst) ^ prod).to_le_bytes();
                }
            }
            recovery_vol.extend_from_slice(&build_par2_packet(set_id, PAR2_RECOVERY, &body));
        }
        recovery_vol.extend_from_slice(&index_vol);
    }

    (index_vol, recovery_vol)
}

/// Rewrite packet checksums, set_id, FileDesc IDs, and Main/IFSC file-ID links in a
/// fuzzer-mutated PAR2 stream so mutated packet bodies pass MD5 validation and reach
/// deeper parser, verification, and repair logic.
pub fn repair_par2_packets(raw: &[u8]) -> Vec<u8> {
    let mut out = raw.to_vec();
    let mut packets: Vec<(usize, usize, [u8; 16])> = Vec::new();
    let mut pos = 0usize;
    while out.len().saturating_sub(pos) >= 64 && packets.len() < 64 {
        let Some(rel) = out[pos..].windows(8).position(|w| w == PAR2_MAGIC) else {
            break;
        };
        let start = pos + rel;
        if out.len().saturating_sub(start) < 64 {
            break;
        }
        let mut len_bytes = [0u8; 8];
        len_bytes.copy_from_slice(&out[start + 8..start + 16]);
        let declared_len = u64::from_le_bytes(len_bytes);
        let available = (out.len() - start) as u64;
        let len =
            if declared_len >= 64 && declared_len <= available && declared_len.is_multiple_of(4) {
                declared_len as usize
            } else {
                let clamped = (available / 4) * 4;
                if clamped < 64 {
                    break;
                }
                out[start + 8..start + 16].copy_from_slice(&clamped.to_le_bytes());
                clamped as usize
            };
        let end = start + len;
        let kind: [u8; 16] = match out[start + 48..start + 64].try_into() {
            Ok(kind) => kind,
            Err(_) => break,
        };
        packets.push((start, end, kind));
        pos = end;
    }

    // First pass: repair FileDesc file_ids and collect them in order.
    let mut file_ids: Vec<[u8; 16]> = Vec::new();
    for &(start, end, kind) in &packets {
        if &kind == PAR2_FILE_DESC && end - (start + 64) > 56 {
            let body = &mut out[start + 64..end];
            let name_len = body[56..]
                .iter()
                .rposition(|&b| b != 0)
                .map_or(0, |last| last + 1);
            if name_len > 0 {
                let file_id: [u8; 16] = Md5::digest(&body[32..56 + name_len]).into();
                body[0..16].copy_from_slice(&file_id);
                file_ids.push(file_id);
            }
        }
    }

    // Second pass: sync IFSC file_ids and Main's file list (when file_ids exist), compute set_id.
    let mut set_id: Option<[u8; 16]> = None;
    let mut ifsc_idx = 0usize;
    for &(start, end, kind) in &packets {
        if &kind == PAR2_IFSC && end - (start + 64) >= 16 {
            if let Some(&fid) = file_ids.get(ifsc_idx) {
                out[start + 64..start + 80].copy_from_slice(&fid);
                ifsc_idx += 1;
            }
        } else if &kind == PAR2_MAIN && end - (start + 64) >= 12 {
            let body = &mut out[start + 64..end];
            let slots = (body.len() - 12) / 16;
            for (slot, fid) in (0..slots).zip(&file_ids) {
                body[12 + slot * 16..12 + (slot + 1) * 16].copy_from_slice(fid);
            }
            let id: [u8; 16] = Md5::digest(&*body).into();
            out[start + 32..start + 48].copy_from_slice(&id);
            set_id = Some(id);
        }
    }

    // Third pass: stamp set_id and recompute every packet MD5.
    for &(start, end, kind) in &packets {
        if &kind != PAR2_MAIN {
            if let Some(id) = set_id {
                out[start + 32..start + 48].copy_from_slice(&id);
            }
        }
        let pkt_md5 = Md5::digest(&out[start + 32..end]);
        out[start + 16..start + 32].copy_from_slice(&pkt_md5);
    }
    out
}

/// Build a valid 512-byte ustar TAR header for `name` and `size`.
pub fn build_tar_header(name: &str, size: u64, kind: u8) -> [u8; 512] {
    let mut header = [0u8; 512];
    let name_bytes = name.as_bytes();
    let copy_len = name_bytes.len().min(100);
    header[..copy_len].copy_from_slice(&name_bytes[..copy_len]);
    header[100..108].copy_from_slice(b"0000644\0");
    header[108..116].copy_from_slice(b"0000000\0");
    header[116..124].copy_from_slice(b"0000000\0");
    let size_field = format!("{size:011o}\0");
    header[124..136].copy_from_slice(&size_field.as_bytes()[..12]);
    header[136..148].copy_from_slice(b"00000000000\0");
    header[148..156].fill(b' ');
    header[156] = kind;
    header[257..263].copy_from_slice(b"ustar\0");
    header[263..265].copy_from_slice(b"00");
    write_tar_checksum(&mut header);
    header
}

pub fn write_tar_checksum(header: &mut [u8; 512]) {
    header[148..156].fill(b' ');
    let sum: u64 = header.iter().copied().map(u64::from).sum();
    let encoded = format!("{sum:06o}\0 ");
    header[148..156].copy_from_slice(&encoded.as_bytes()[..8]);
}

/// Build a complete TAR archive from `(name, payload)` pairs.
pub fn build_tar_archive(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for &(name, data) in entries {
        out.extend_from_slice(&build_tar_header(name, data.len() as u64, b'0'));
        out.extend_from_slice(data);
        let pad = (512 - (data.len() % 512)) % 512;
        out.resize(out.len() + pad, 0);
    }
    out.resize(out.len() + 1024, 0);
    out
}

/// Fix TAR checksums on each 512-byte header block whose payload size parses cleanly,
/// letting the fuzzer mutate TAR fields and PAX/GNU metadata past the checksum gate.
pub fn repair_tar_checksums(raw: &[u8]) -> Vec<u8> {
    let mut out = raw.to_vec();
    let mut offset = 0usize;
    let mut blocks = 0usize;
    while out.len().saturating_sub(offset) >= 512 && blocks < 64 {
        let block = &mut out[offset..offset + 512];
        if block.iter().all(|&b| b == 0) {
            break;
        }
        let mut hdr = [0u8; 512];
        hdr.copy_from_slice(block);
        write_tar_checksum(&mut hdr);
        block.copy_from_slice(&hdr);

        let size = parse_tar_size(&hdr[124..136]).unwrap_or(0);
        let padded = size.min((out.len() - offset - 512) as u64);
        let step = 512usize.saturating_add((padded as usize).next_multiple_of(512));
        offset = offset.saturating_add(step);
        blocks += 1;
    }
    out
}

fn parse_tar_size(bytes: &[u8]) -> Option<u64> {
    if bytes.first() == Some(&0x80) {
        return bytes[1..].iter().try_fold(0u64, |acc, &b| {
            acc.checked_mul(256)?.checked_add(u64::from(b))
        });
    }
    let s = std::str::from_utf8(bytes).ok()?.trim_matches([' ', '\0']);
    if s.is_empty() {
        Some(0)
    } else {
        u64::from_str_radix(s, 8).ok()
    }
}

/// Encode `payload` into a valid yEnc article (single-part or multipart).
pub fn encode_yenc(name: &str, payload: &[u8], part: Option<(u64, u64, u64, u64)>) -> Vec<u8> {
    let crc = crc32fast::hash(payload);
    let mut out = Vec::with_capacity(payload.len() + 128);
    if let Some((part_num, total_parts, begin_1based, file_size)) = part {
        let end_1based = begin_1based + payload.len() as u64 - 1;
        out.extend_from_slice(
            format!(
                "=ybegin part={part_num} total={total_parts} line=128 size={file_size} name={name}\r\n\
                 =ypart begin={begin_1based} end={end_1based}\r\n"
            )
            .as_bytes(),
        );
    } else {
        out.extend_from_slice(
            format!("=ybegin line=128 size={} name={name}\r\n", payload.len()).as_bytes(),
        );
    }
    for chunk in payload.chunks(128) {
        for &byte in chunk {
            let enc = byte.wrapping_add(42);
            if matches!(enc, 0 | b'\r' | b'\n' | b'=') {
                out.push(b'=');
                out.push(enc.wrapping_add(64));
            } else {
                out.push(enc);
            }
        }
        out.extend_from_slice(b"\r\n");
    }
    if let Some((part_num, _, _, _)) = part {
        out.extend_from_slice(
            format!(
                "=yend size={} part={part_num} pcrc32={crc:08x}\r\n",
                payload.len()
            )
            .as_bytes(),
        );
    } else {
        out.extend_from_slice(
            format!("=yend size={} crc32={crc:08x}\r\n", payload.len()).as_bytes(),
        );
    }
    out
}

/// Build a valid ZIP archive (stored or deflated).
pub fn build_zip_archive(entries: &[(&str, &[u8])], deflate: bool) -> Option<Vec<u8>> {
    let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
    let method = if deflate {
        CompressionMethod::Deflated
    } else {
        CompressionMethod::Stored
    };
    let options = SimpleFileOptions::default().compression_method(method);
    for &(name, data) in entries {
        writer.start_file(name, options).ok()?;
        writer.write_all(data).ok()?;
    }
    Some(writer.finish().ok()?.into_inner())
}

/// Repair the 32-byte 7z StartHeader CRC (bytes 8..12) and NextHeader CRC (bytes 28..32)
/// so mutated 7z headers pass header CRC checks and reach deeper `sevenz-rust2` / `lzma-rust2` logic.
pub fn repair_sevenz_crcs(raw: &[u8]) -> Vec<u8> {
    let mut out = raw.to_vec();
    if out.len() < 32 {
        return out;
    }
    out[0..6].copy_from_slice(b"7z\xbc\xaf\x27\x1c");
    let next_offset = u64::from_le_bytes([
        out[12], out[13], out[14], out[15], out[16], out[17], out[18], out[19],
    ]);
    let next_size = u64::from_le_bytes([
        out[20], out[21], out[22], out[23], out[24], out[25], out[26], out[27],
    ]);
    let avail = (out.len() - 32) as u64;
    let clamped_offset = next_offset.min(avail);
    let clamped_size = next_size.min(avail - clamped_offset);
    if clamped_offset != next_offset {
        out[12..20].copy_from_slice(&clamped_offset.to_le_bytes());
    }
    if clamped_size != next_size {
        out[20..28].copy_from_slice(&clamped_size.to_le_bytes());
    }
    let start = 32 + clamped_offset as usize;
    let end = start + clamped_size as usize;
    let next_crc = crc32fast::hash(&out[start..end]);
    out[28..32].copy_from_slice(&next_crc.to_le_bytes());
    let start_crc = crc32fast::hash(&out[12..32]);
    out[8..12].copy_from_slice(&start_crc.to_le_bytes());
    out
}

/// Repair RAR5 (4-byte CRC-32 per block) or RAR4 (2-byte CRC-16 per block) header checksums
/// so mutated RAR headers pass CRC checks and reach deeper `unrar-rs` parsing and decoding.
pub fn repair_rar_crcs(raw: &[u8]) -> Vec<u8> {
    let mut out = raw.to_vec();
    if out.starts_with(b"Rar!\x1a\x07\x01\x00") {
        let mut pos = 8usize;
        let mut blocks = 0usize;
        while out.len().saturating_sub(pos) >= 7 && blocks < 64 {
            let Some((hdr_size, vlen)) = read_rar5_vint(&out[pos + 4..]) else {
                break;
            };
            let body_start = pos + 4 + vlen;
            let Ok(hdr_len) = usize::try_from(hdr_size) else {
                break;
            };
            let Some(hdr_end) = body_start.checked_add(hdr_len) else {
                break;
            };
            if hdr_len == 0 || hdr_end > out.len() {
                break;
            }
            let crc = crc32fast::hash(&out[pos + 4..hdr_end]);
            out[pos..pos + 4].copy_from_slice(&crc.to_le_bytes());

            // Advance past header + optional data area if flag 0x02 is set.
            let mut cursor = body_start;
            let Some((_, tlen)) = read_rar5_vint(&out[cursor..hdr_end]) else {
                break;
            };
            cursor += tlen;
            let Some((flags, flen)) = read_rar5_vint(&out[cursor..hdr_end]) else {
                break;
            };
            cursor += flen;
            if flags & 0x01 != 0 {
                let Some((_, elen)) = read_rar5_vint(&out[cursor..hdr_end]) else {
                    break;
                };
                cursor += elen;
            }
            let data_size = if flags & 0x02 != 0 {
                read_rar5_vint(&out[cursor..hdr_end])
                    .and_then(|(d, _)| usize::try_from(d).ok())
                    .unwrap_or(0)
            } else {
                0
            };
            let Some(next) = hdr_end.checked_add(data_size) else {
                break;
            };
            pos = next;
            blocks += 1;
        }
    } else if out.starts_with(b"Rar!\x1a\x07\x00") {
        let mut pos = 7usize;
        let mut blocks = 0usize;
        while out.len().saturating_sub(pos) >= 7 && blocks < 64 {
            let flags = u16::from_le_bytes([out[pos + 3], out[pos + 4]]);
            let size = u16::from_le_bytes([out[pos + 5], out[pos + 6]]) as usize;
            let Some(hdr_end) = pos.checked_add(size) else {
                break;
            };
            if size < 7 || hdr_end > out.len() {
                break;
            }
            let crc = crc32fast::hash(&out[pos + 2..hdr_end]) as u16;
            out[pos..pos + 2].copy_from_slice(&crc.to_le_bytes());
            let add_size = if flags & 0x8000 != 0 && size >= 11 {
                u32::from_le_bytes([out[pos + 7], out[pos + 8], out[pos + 9], out[pos + 10]])
                    as usize
            } else {
                0
            };
            let Some(next) = hdr_end.checked_add(add_size) else {
                break;
            };
            pos = next;
            blocks += 1;
        }
    }
    out
}

fn read_rar5_vint(bytes: &[u8]) -> Option<(u64, usize)> {
    let mut val = 0u64;
    for (i, &b) in bytes.iter().take(10).enumerate() {
        val |= u64::from(b & 0x7f) << (i * 7);
        if b & 0x80 == 0 {
            return Some((val, i + 1));
        }
    }
    None
}

/// Build a valid split ZIP64 archive (2 volumes) to exercise ZIP64 EOCD, locator,
/// and extra-field rebasing in `crates/unpack/src/codecs/split_zip.rs`.
pub fn build_split_zip64(name: &str, payload: &[u8]) -> [Vec<u8>; 2] {
    let crc = crc32fast::hash(payload);
    let mut vol0 = Vec::new();
    // Local file header on disk 0 at offset 0.
    vol0.extend_from_slice(b"PK\x03\x04");
    vol0.extend_from_slice(&45u16.to_le_bytes()); // version needed (4.5 for ZIP64)
    vol0.extend_from_slice(&0u16.to_le_bytes()); // flags
    vol0.extend_from_slice(&0u16.to_le_bytes()); // stored
    vol0.extend_from_slice(&0u32.to_le_bytes()); // mod time/date
    vol0.extend_from_slice(&crc.to_le_bytes());
    vol0.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    vol0.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    vol0.extend_from_slice(&(name.len() as u16).to_le_bytes());
    vol0.extend_from_slice(&0u16.to_le_bytes()); // extra len
    vol0.extend_from_slice(name.as_bytes());
    vol0.extend_from_slice(payload);

    // Disk 1 holds the central directory + ZIP64 EOCD + ZIP64 locator + EOCD.
    let mut vol1 = Vec::new();
    let cd_offset_in_disk1 = 0u64;
    let mut extra = Vec::new();
    // ZIP64 extra field (kind=1): uncompressed(8) + compressed(8) + rel_offset(8) + disk(4) = 28 bytes
    extra.extend_from_slice(&1u16.to_le_bytes());
    extra.extend_from_slice(&28u16.to_le_bytes());
    extra.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    extra.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    extra.extend_from_slice(&0u64.to_le_bytes()); // local header offset on disk 0
    extra.extend_from_slice(&0u32.to_le_bytes()); // disk 0

    vol1.extend_from_slice(b"PK\x01\x02");
    vol1.extend_from_slice(&45u16.to_le_bytes()); // version made by
    vol1.extend_from_slice(&45u16.to_le_bytes()); // version needed
    vol1.extend_from_slice(&0u16.to_le_bytes()); // flags
    vol1.extend_from_slice(&0u16.to_le_bytes()); // method stored
    vol1.extend_from_slice(&0u32.to_le_bytes()); // time/date
    vol1.extend_from_slice(&crc.to_le_bytes());
    vol1.extend_from_slice(&u32::MAX.to_le_bytes()); // zip64 compressed size sentinel
    vol1.extend_from_slice(&u32::MAX.to_le_bytes()); // zip64 uncompressed size sentinel
    vol1.extend_from_slice(&(name.len() as u16).to_le_bytes());
    vol1.extend_from_slice(&(extra.len() as u16).to_le_bytes());
    vol1.extend_from_slice(&0u16.to_le_bytes()); // comment len
    vol1.extend_from_slice(&u16::MAX.to_le_bytes()); // zip64 disk sentinel
    vol1.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
    vol1.extend_from_slice(&0u32.to_le_bytes()); // external attrs
    vol1.extend_from_slice(&u32::MAX.to_le_bytes()); // zip64 offset sentinel
    vol1.extend_from_slice(name.as_bytes());
    vol1.extend_from_slice(&extra);

    let cd_size = vol1.len() as u64;
    let zip64_eocd_offset = vol1.len() as u64;
    // ZIP64 End of Central Directory Record (56 bytes)
    vol1.extend_from_slice(b"PK\x06\x06");
    vol1.extend_from_slice(&44u64.to_le_bytes());
    vol1.extend_from_slice(&45u16.to_le_bytes());
    vol1.extend_from_slice(&45u16.to_le_bytes());
    vol1.extend_from_slice(&1u32.to_le_bytes()); // this disk (1)
    vol1.extend_from_slice(&1u32.to_le_bytes()); // cd start disk (1)
    vol1.extend_from_slice(&1u64.to_le_bytes()); // entries on disk
    vol1.extend_from_slice(&1u64.to_le_bytes()); // total entries
    vol1.extend_from_slice(&cd_size.to_le_bytes());
    vol1.extend_from_slice(&cd_offset_in_disk1.to_le_bytes());

    // ZIP64 EOCD Locator (20 bytes)
    vol1.extend_from_slice(b"PK\x06\x07");
    vol1.extend_from_slice(&1u32.to_le_bytes()); // disk with zip64 eocd (1)
    vol1.extend_from_slice(&zip64_eocd_offset.to_le_bytes());
    vol1.extend_from_slice(&2u32.to_le_bytes()); // total disks (2)

    // Standard EOCD (22 bytes)
    vol1.extend_from_slice(b"PK\x05\x06");
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&u32::MAX.to_le_bytes());
    vol1.extend_from_slice(&u32::MAX.to_le_bytes());
    vol1.extend_from_slice(&0u16.to_le_bytes());

    [vol0, vol1]
}

struct Gf16 {
    exp: Vec<u16>,
    log: Vec<u16>,
}

impl Gf16 {
    fn get() -> &'static Self {
        static FIELD: OnceLock<Gf16> = OnceLock::new();
        FIELD.get_or_init(Self::new)
    }

    fn new() -> Self {
        let mut exp = Vec::with_capacity(GF_ORDER as usize);
        let mut log = vec![0u16; GF_ORDER as usize + 1];
        let mut value = 1u32;
        for power in 0..GF_ORDER {
            exp.push(value as u16);
            log[value as usize] = power as u16;
            value <<= 1;
            if value > GF_ORDER {
                value ^= GF_POLY;
            }
        }
        Self { exp, log }
    }

    fn mul(&self, a: u16, b: u16) -> u16 {
        if a == 0 || b == 0 {
            return 0;
        }
        let idx =
            (u32::from(self.log[usize::from(a)]) + u32::from(self.log[usize::from(b)])) % GF_ORDER;
        self.exp[idx as usize]
    }

    fn power(&self, log: u16, exponent: u16) -> u16 {
        let idx = (u32::from(log) * u32::from(exponent)) % GF_ORDER;
        self.exp[idx as usize]
    }
}

//! Decode a yEnc article into borrowed or owned storage.

use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("invalid yEnc framing: {0}")]
    Framing(&'static str),
    #[error("yEnc decoded size does not match its metadata")]
    Size,
    #[error("yEnc output buffer is too small")]
    Output,
    #[error("yEnc checksum mismatch (expected {expected:08x}, got {actual:08x})")]
    Checksum { expected: u32, actual: u32 },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Decoded {
    pub bytes_written: usize,
    pub file_size: u64,
    /// Zero-based offset in the full file.
    pub offset: u64,
    pub part: Option<u64>,
}

struct Header {
    length: usize,
    file_size: u64,
    offset: u64,
    part: Option<u64>,
}

/// Return the original filename, including embedded spaces, from the yEnc header.
pub fn filename(article: &[u8]) -> Option<&[u8]> {
    let header = lines(article).find_map(|line| line.strip_prefix(b"=ybegin "))?;
    let position = header
        .windows(6)
        .position(|bytes| bytes[0].is_ascii_whitespace() && &bytes[1..] == b"name=")?;
    let name = &header[position + 6..];
    (!name.is_empty()).then_some(name)
}

/// Decodes one article or body after NNTP dot-unstuffing. Accepts CRLF and LF
/// input. Verifies the decoded size and any applicable CRC32, using the part
/// checksum for multipart bodies. Output can be partially written on error.
pub fn decode(article: &[u8], output: &mut [u8]) -> Result<Decoded, Error> {
    let (header, lines) = parse_header(article)?;
    let output = output.get_mut(..header.length).ok_or(Error::Output)?;
    decode_body(header, lines, output)
}

/// Decodes with a buffer sized from the single-part header or multipart range.
/// Each decoded byte uses at least one input byte, so reject larger lengths
/// before allocating. The body and trailer must still agree with that length.
pub fn decode_owned(article: &[u8]) -> Result<(Vec<u8>, Decoded), Error> {
    let (header, lines) = parse_header(article)?;
    if header.length > article.len() {
        return Err(Error::Output);
    }
    let mut output = vec![0; header.length];
    let decoded = decode_body(header, lines, &mut output)?;
    Ok((output, decoded))
}

fn parse_header(article: &[u8]) -> Result<(Header, impl Iterator<Item = &[u8]>), Error> {
    let mut lines = lines(article);

    let header = lines
        .find_map(|line| line.strip_prefix(b"=ybegin "))
        .ok_or(Error::Framing("missing =ybegin"))?;
    // The filename can include spaces and strings that resemble fields.
    let header = header
        .split(|b| b.is_ascii_whitespace())
        .take_while(|token| !token.starts_with(b"name="));
    let file_size = number(
        header
            .clone()
            .find_map(|token| token.strip_prefix(b"size=")),
    )?;
    let part = header
        .filter_map(|token| token.strip_prefix(b"part="))
        .next()
        .map(|token| number(Some(token)))
        .transpose()?;
    let (offset, length) = if let Some(part) = part {
        let range = lines
            .next()
            .and_then(|line| line.strip_prefix(b"=ypart "))
            .ok_or(Error::Framing("missing =ypart"))?;
        let begin = number(field(range, b"begin="))?;
        let end = number(field(range, b"end="))?;
        if part == 0 || begin == 0 || end < begin || end > file_size {
            return Err(Error::Framing("invalid part range"));
        }
        (begin - 1, end - begin + 1)
    } else {
        (0, file_size)
    };
    let length = usize::try_from(length).map_err(|_| Error::Output)?;
    Ok((
        Header {
            length,
            file_size,
            offset,
            part,
        },
        lines,
    ))
}

fn decode_body<'a>(
    Header {
        length,
        file_size,
        offset,
        part,
    }: Header,
    mut lines: impl Iterator<Item = &'a [u8]>,
    output: &mut [u8],
) -> Result<Decoded, Error> {
    let mut bytes_written = 0;
    let mut crc = crc32fast::Hasher::new();
    let mut checksummed = 0;
    let trailer = loop {
        let line = lines.next().ok_or(Error::Framing("missing =yend"))?;
        if let Some(trailer) = line.strip_prefix(b"=yend ") {
            break trailer;
        }
        if line.starts_with(b"=ypart ") {
            return Err(Error::Framing("unexpected =ypart"));
        }
        bytes_written += decode_line(line, &mut output[bytes_written..])?;
        if bytes_written - checksummed >= 16 * 1024 {
            crc.update(&output[checksummed..bytes_written]);
            checksummed = bytes_written;
        }
    };
    if bytes_written != length || number(field(trailer, b"size="))? != bytes_written as u64 {
        return Err(Error::Size);
    }
    if let Some(trailer_part) = field(trailer, b"part=") {
        if Some(number(Some(trailer_part))?) != part {
            return Err(Error::Framing("part numbers disagree"));
        }
    }
    let part_crc = field(trailer, b"pcrc32=");
    let checksum = if part.is_some() {
        part_crc
    } else {
        field(trailer, b"crc32=").or(part_crc)
    };
    if let Some(checksum) = checksum {
        let expected = std::str::from_utf8(checksum)
            .ok()
            .filter(|s| s.len() == 8 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .and_then(|s| u32::from_str_radix(s, 16).ok())
            .ok_or(Error::Framing("invalid CRC32"))?;
        crc.update(&output[checksummed..]);
        let actual = crc.finalize();
        if expected != actual {
            return Err(Error::Checksum { expected, actual });
        }
    }
    Ok(Decoded {
        bytes_written,
        file_size,
        offset,
        part,
    })
}

fn lines(article: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut start = 0;
    memchr::memchr_iter(b'\n', article)
        .chain(std::iter::once(article.len()))
        .map(move |end| {
            let line = &article[start..end];
            start = end + 1;
            line.strip_suffix(b"\r").unwrap_or(line)
        })
}

fn field<'a>(line: &'a [u8], key: &[u8]) -> Option<&'a [u8]> {
    line.split(|b| b.is_ascii_whitespace())
        .find_map(|token| token.strip_prefix(key))
}

fn number(token: Option<&[u8]>) -> Result<u64, Error> {
    token
        .and_then(|s| std::str::from_utf8(s).ok())
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse().ok())
        .ok_or(Error::Framing("missing or invalid numeric field"))
}

fn decode_line(mut input: &[u8], output: &mut [u8]) -> Result<usize, Error> {
    let mut written = 0;
    while !input.is_empty() {
        #[cfg(all(target_arch = "wasm32", target_feature = "simd128"))]
        if let (Some(block), Some(dest)) = (
            input.first_chunk::<16>(),
            output[written..].first_chunk_mut::<16>(),
        ) {
            let plain = decode_block(block, dest);
            input = &input[plain..];
            written += plain;
            if plain == 16 {
                continue;
            }
        }
        let mut byte = input[0];
        input = &input[1..];
        if byte == b'=' {
            let (escaped, rest) = input
                .split_first()
                .ok_or(Error::Framing("dangling escape"))?;
            byte = escaped.wrapping_sub(64);
            input = rest;
        }
        *output.get_mut(written).ok_or(Error::Size)? = byte.wrapping_sub(42);
        written += 1;
    }
    Ok(written)
}

#[cfg(all(target_arch = "wasm32", target_feature = "simd128"))]
fn decode_block(input: &[u8; 16], output: &mut [u8; 16]) -> usize {
    use core::arch::wasm32::{
        i8x16_bitmask, u8x16_eq, u8x16_splat, u8x16_sub, v128_load, v128_store,
    };
    // Both references cover a full vector. Bytes from the first escape onward are
    // overwritten by subsequent iterations before they enter the checksum.
    unsafe {
        let bytes = v128_load(input.as_ptr().cast());
        let escapes = i8x16_bitmask(u8x16_eq(bytes, u8x16_splat(b'=')));
        v128_store(
            output.as_mut_ptr().cast(),
            u8x16_sub(bytes, u8x16_splat(42)),
        );
        (u32::from(escapes) | (1 << 16)).trailing_zeros() as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn owned_buffer_retains_at_least_forty_percent_less_capacity() {
        let expected = [214, 224, 227, 19].repeat(16 * 1024);
        let checksum = crc32fast::hash(&expected);
        for (header, range, trailer_fields, offset, part, file_size) in [
            ("size=65536", "", "crc32", 0, None, 65_536),
            (
                "part=2 total=3 size=196608",
                "=ypart begin=65537 end=131072\r\n",
                "part=2 pcrc32",
                65_536,
                Some(2),
                196_608,
            ),
        ] {
            let mut article =
                format!("=ybegin line=128 {header} name=test file\r\n{range}").into_bytes();
            let line = b"=@=J=M=}".repeat(16);
            for _ in expected.chunks(64) {
                article.extend_from_slice(&line);
                article.extend_from_slice(b"\r\n");
            }
            article.extend_from_slice(
                format!("=yend size=65536 {trailer_fields}={checksum:08x}\r\n").as_bytes(),
            );

            let mut previous = vec![0; article.len()];
            let previous_info = decode(&article, &mut previous).unwrap();
            previous.truncate(previous_info.bytes_written);
            let (output, info) = decode_owned(&article).unwrap();
            assert_eq!(output, previous);
            assert_eq!(output, expected);
            assert_eq!(info, previous_info);
            assert_eq!(info.file_size, file_size);
            assert_eq!(info.offset, offset);
            assert_eq!(info.part, part);
            assert_eq!(filename(&article), Some(b"test file".as_slice()));
            assert_eq!(output.capacity(), output.len());
            assert!(output.capacity() * 5 <= previous.capacity() * 3);
            println!(
                "part {part:?}: {} to {} bytes of retained capacity",
                previous.capacity(),
                output.capacity()
            );
        }
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn owned_buffer_rejects_malformed_sizes() {
        let oversized: &[&[u8]] = &[
            b"=ybegin size=4294967295 name=x\nA\n=yend size=1",
            b"=ybegin part=1 size=18446744073709551615 name=x\n=ypart begin=1 end=18446744073709551615\nA\n=yend size=1",
        ];
        for article in oversized {
            assert_eq!(decode_owned(article), Err(Error::Output));
        }
        let invalid_range = b"=ybegin part=1 size=1 name=x\n=ypart begin=1 end=2\nA\n=yend size=1";
        assert_eq!(
            decode_owned(invalid_range),
            Err(Error::Framing("invalid part range"))
        );
        let wrong_trailer = b"=ybegin size=1 name=x\nA\n=yend size=18446744073709551615";
        assert_eq!(decode_owned(wrong_trailer), Err(Error::Size));
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn full_byte_range_vector() {
        let expected: Vec<u8> = (0..=255).collect();
        let mut input =
            b"Subject: article\r\n\r\n=ybegin line=128 size=256 name=test part=80\r\n".to_vec();
        for group in expected.chunks(43) {
            for &byte in group {
                let encoded = byte.wrapping_add(42);
                if matches!(encoded, 0 | b'\r' | b'\n' | b'=') {
                    input.push(b'=');
                    input.push(encoded.wrapping_add(64));
                } else {
                    input.push(encoded);
                }
            }
            input.extend_from_slice(b"\r\n");
        }
        // CRC32 of the byte sequence 0 through 255.
        input.extend_from_slice(b"=yend size=256 crc32=29058c73\r\n");
        let mut output = [0; 258];
        assert_eq!(
            decode(&input, &mut output).unwrap(),
            Decoded {
                bytes_written: 256,
                file_size: 256,
                offset: 0,
                part: None
            }
        );
        assert_eq!(output[..256], expected);
        assert_eq!(output[256..], [0, 0]);
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn escape_can_cross_a_simd_lane_boundary() {
        for offset in 0..16 {
            let mut input = [b'A'; 49];
            input[offset..offset + 4].copy_from_slice(b"=}=@");
            let mut output = [0; 47];
            assert_eq!(decode_line(&input, &mut output), Ok(47));
            let mut expected = [23; 47];
            expected[offset..offset + 2].copy_from_slice(&[19, 214]);
            assert_eq!(output, expected);
        }
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn multipart_checks_the_part_size_and_crc() {
        let input = b"=ybegin part=2 total=3 line=128 size=900 name=test\n=ypart begin=10 end=18\n[\\]^_`abc\n=yend size=9 part=2 pcrc32=cbf43926 crc32=00000000";
        let mut output = [0; 9];
        assert_eq!(
            decode(input, &mut output).unwrap(),
            Decoded {
                bytes_written: 9,
                file_size: 900,
                offset: 9,
                part: Some(2)
            }
        );
        assert_eq!(&output, b"123456789");
        assert_eq!(decode(input, &mut output[..8]), Err(Error::Output));
        let bad_crc = b"=ybegin size=1 name=x\nA\n=yend size=1 crc32=00000000";
        assert!(matches!(
            decode(bad_crc, &mut output),
            Err(Error::Checksum { .. })
        ));
        let dangling = b"=ybegin size=1 name=x\n=\n=yend size=1";
        assert_eq!(
            decode(dangling, &mut output),
            Err(Error::Framing("dangling escape"))
        );
        let underflow = b"=ybegin size=2 name=x\nA\n=yend size=1";
        assert_eq!(decode(underflow, &mut output), Err(Error::Size));
    }
}

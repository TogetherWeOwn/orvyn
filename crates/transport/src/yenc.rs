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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    Checksum,
    Size,
    Framing,
    Name,
}

#[derive(Debug, PartialEq, Eq)]
pub struct DecodedArticle {
    pub name: String,
    pub body: Vec<u8>,
    pub info: Decoded,
}

/// Decode a yEnc article and enforce the filename and whole-file size rules used for downloads.
pub fn decode_article(article: &[u8], max_file_size: u64) -> Result<DecodedArticle, Rejection> {
    let begin = begin(article).ok_or(Rejection::Framing)?;
    let name = String::from_utf8_lossy(begin.filename().ok_or(Rejection::Name)?).into_owned();
    if name.len() > 240
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
        || matches!(name.as_str(), "." | "..")
    {
        return Err(Rejection::Name);
    }
    let (body, info) = begin.decode_owned().map_err(|err| match err {
        Error::Checksum { .. } => Rejection::Checksum,
        Error::Size | Error::Output => Rejection::Size,
        Error::Framing(_) => Rejection::Framing,
    })?;
    if info.file_size > max_file_size {
        return Err(Rejection::Size);
    }
    Ok(DecodedArticle { name, body, info })
}

#[derive(Debug, PartialEq, Eq)]
pub struct Decoded {
    pub bytes_written: usize,
    pub file_size: u64,
    /// Zero-based offset in the full file.
    pub offset: u64,
    pub part: Option<u64>,
    /// CRC32 of the decoded bytes, computed whether or not the trailer carries one.
    pub crc32: u32,
    /// The trailer carries that CRC32, or the poster gave it as the one of the file.
    pub checked: bool,
    /// CRC32 of the whole file, when a multipart trailer has it.
    pub file_crc32: Option<u32>,
}

struct Header {
    length: usize,
    file_size: u64,
    offset: u64,
    part: Option<u64>,
}

pub struct Begin<'a> {
    fields: &'a [u8],
    lines: Lines<'a>,
}

pub fn begin(article: &[u8]) -> Option<Begin<'_>> {
    let mut lines = lines(article);
    let fields = lines.find_map(|line| line.strip_prefix(b"=ybegin "))?;
    Some(Begin { fields, lines })
}

impl<'a> Begin<'a> {
    /// Return the original filename, including embedded spaces.
    pub fn filename(&self) -> Option<&'a [u8]> {
        let position = self
            .fields
            .windows(6)
            .position(|bytes| bytes[0].is_ascii_whitespace() && &bytes[1..] == b"name=")?;
        let name = &self.fields[position + 6..];
        (!name.is_empty()).then_some(name)
    }

    /// Decode from this cursor, allocating only the length declared for the body.
    pub fn decode_owned(self) -> Result<(Vec<u8>, Decoded), Error> {
        let article_len = self.lines.article.len();
        let (header, lines) = parse_header(self)?;
        if header.length > article_len {
            return Err(Error::Output);
        }
        let mut output = vec![0; header.length];
        let decoded = decode_body(header, lines, &mut output)?;
        Ok((output, decoded))
    }
}

/// Return the original filename, including embedded spaces, from the yEnc header.
pub fn filename(article: &[u8]) -> Option<&[u8]> {
    begin(article)?.filename()
}

/// Decodes one article or body after NNTP dot-unstuffing. Accepts CRLF and LF
/// input. Verifies the decoded size and any applicable CRC32, using the part
/// checksum for multipart bodies. Output can be partially written on error.
pub fn decode(article: &[u8], output: &mut [u8]) -> Result<Decoded, Error> {
    let begin = begin(article).ok_or(Error::Framing("missing =ybegin"))?;
    let (header, lines) = parse_header(begin)?;
    let output = output.get_mut(..header.length).ok_or(Error::Output)?;
    decode_body(header, lines, output)
}

/// Decodes with a buffer sized from the single-part header or multipart range.
/// Each decoded byte uses at least one input byte, so reject larger lengths
/// before allocating. The body and trailer must still agree with that length.
pub fn decode_owned(article: &[u8]) -> Result<(Vec<u8>, Decoded), Error> {
    begin(article)
        .ok_or(Error::Framing("missing =ybegin"))?
        .decode_owned()
}

fn parse_header(Begin { fields, mut lines }: Begin<'_>) -> Result<(Header, Lines<'_>), Error> {
    // The filename can include spaces and strings that resemble fields.
    let header = fields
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
    crc.update(&output[checksummed..bytes_written]);
    let actual = crc.finalize();
    if let Some(checksum) = checksum {
        let expected = crc32(checksum).ok_or(Error::Framing("invalid CRC32"))?;
        if expected != actual {
            return Err(Error::Checksum { expected, actual });
        }
    }
    let file_crc32 = part.and(field(trailer, b"crc32=")).and_then(crc32);
    Ok(Decoded {
        bytes_written,
        file_size,
        offset,
        part,
        crc32: actual,
        checked: checksum.is_some() || file_crc32 == Some(actual),
        file_crc32,
    })
}

fn crc32(checksum: &[u8]) -> Option<u32> {
    std::str::from_utf8(checksum)
        .ok()
        .filter(|s| s.len() == 8 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .and_then(|s| u32::from_str_radix(s, 16).ok())
}

struct Lines<'a> {
    article: &'a [u8],
    start: usize,
    ends: std::iter::Chain<memchr::Memchr<'a>, std::iter::Once<usize>>,
}

fn lines(article: &[u8]) -> Lines<'_> {
    Lines {
        article,
        start: 0,
        ends: memchr::memchr_iter(b'\n', article).chain(std::iter::once(article.len())),
    }
}

impl<'a> Iterator for Lines<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        let end = self.ends.next()?;
        let line = &self.article[self.start..end];
        self.start = end + 1;
        Some(line.strip_suffix(b"\r").unwrap_or(line))
    }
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
#[expect(unsafe_code, reason = "v128 loads and stores take raw pointers")]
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
    fn located_begin_reuses_the_body_cursor() {
        let name = "test file size=999 part=9 name=extra";
        for newline in ["\r\n", "\n"] {
            for (fields, range, trailer, offset, part, file_size) in [
                ("size=9", "", "crc32", 0, None, 9),
                (
                    "part=2 size=900",
                    "=ypart begin=10 end=18",
                    "part=2 pcrc32",
                    9,
                    Some(2),
                    900,
                ),
            ] {
                let mut lines = vec![
                    "Subject: article".into(),
                    "Quoted =ybegin size=0 name=ignored".into(),
                    String::new(),
                    format!("=ybegin {fields} name={name}"),
                ];
                if part.is_some() {
                    lines.push(range.into());
                }
                lines.extend([
                    "[\\]^_`abc".into(),
                    format!("=yend size=9 {trailer}=cbf43926"),
                ]);
                let article = lines.join(newline);
                let begin = begin(article.as_bytes()).unwrap();
                assert_eq!(begin.filename(), Some(name.as_bytes()));
                let (output, info) = begin.decode_owned().unwrap();
                assert_eq!(output, b"123456789");
                assert_eq!(
                    info,
                    Decoded {
                        bytes_written: 9,
                        file_size,
                        offset,
                        part,
                        crc32: 0xcbf4_3926,
                        checked: true,
                        file_crc32: None,
                    }
                );
            }
        }
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn standalone_decoders_keep_filename_optional() {
        let article = b"=ybegin size=1\nA\n=yend size=1";
        assert_eq!(filename(article), None);
        let mut output = [0];
        let info = decode(article, &mut output).unwrap();
        assert_eq!(info.crc32, crc32fast::hash(&output));
        assert_eq!(decode_owned(article).unwrap(), (output.to_vec(), info));
        assert_eq!(
            decode_owned(b"preamble only"),
            Err(Error::Framing("missing =ybegin"))
        );
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    #[allow(clippy::print_stdout, reason = "reports the capacity each part keeps")]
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
            assert_eq!(info.crc32, checksum);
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
        input.extend_from_slice(b"=yend size=256 crc32=29058c73\r\n");
        let mut output = [0; 258];
        assert_eq!(
            decode(&input, &mut output).unwrap(),
            Decoded {
                bytes_written: 256,
                file_size: 256,
                offset: 0,
                part: None,
                crc32: 0x2905_8c73,
                checked: true,
                file_crc32: None,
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
        let input = b"=ybegin part=2 total=3 line=128 size=900 name=test\n=ypart begin=10 end=18\n[\\]^_`abc\n=yend size=9 part=2 pcrc32=cbf43926 crc32=0badcafe";
        let mut output = [0; 9];
        assert_eq!(
            decode(input, &mut output).unwrap(),
            Decoded {
                bytes_written: 9,
                file_size: 900,
                offset: 9,
                part: Some(2),
                crc32: 0xcbf4_3926,
                checked: true,
                file_crc32: Some(0x0bad_cafe),
            }
        );
        assert_eq!(&output, b"123456789");
        // Only the checksum of the part decides whether the article is damaged.
        let odd = String::from_utf8(input.to_vec())
            .unwrap()
            .replace("0badcafe", "none");
        let (_, info) = decode_owned(odd.as_bytes()).unwrap();
        assert_eq!((info.crc32, info.file_crc32), (0xcbf4_3926, None));
        // The checksum of the whole file does not check the part.
        let bare = String::from_utf8(input.to_vec())
            .unwrap()
            .replace("pcrc32=cbf43926 ", "");
        assert!(!decode_owned(bare.as_bytes()).unwrap().1.checked);
        // Some posters give the checksum of the part in its place.
        let own = bare.replace("0badcafe", "cbf43926");
        assert!(decode_owned(own.as_bytes()).unwrap().1.checked);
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

    #[test]
    fn decode_article_classifies_each_rejection_reason() {
        const MAX_FILE_SIZE: u64 = 1024;
        // Byte 0x01 encoded in yEnc is (0x01 + 42) = 0x2b = '+'.
        let valid = decode_article(
            b"=ybegin size=1 name=sample.bin\n+\n=yend size=1\n",
            MAX_FILE_SIZE,
        )
        .unwrap();
        assert_eq!(valid.name, "sample.bin");
        assert_eq!(valid.body, vec![1]);

        let framing_cases: &[&[u8]] = &[
            b"preamble only",
            b"=ybegin size=1 name=sample.bin\n+\n",
            b"=ybegin size=1 name=sample.bin\n=\n=yend size=1\n",
            b"=ybegin part=1 size=2 name=sample.bin\n=ypart begin=1 end=3\n+\n=yend size=2\n",
        ];
        for case in framing_cases {
            assert_eq!(
                decode_article(case, MAX_FILE_SIZE).err(),
                Some(Rejection::Framing)
            );
        }

        let name_cases: &[&[u8]] = &[
            b"=ybegin size=1\n+\n=yend size=1\n",
            b"=ybegin size=1 name=../sample.bin\n+\n=yend size=1\n",
            b"=ybegin size=1 name=dir:sample.bin\n+\n=yend size=1\n",
            b"=ybegin size=1 name=..\n+\n=yend size=1\n",
        ];
        for case in name_cases {
            assert_eq!(
                decode_article(case, MAX_FILE_SIZE).err(),
                Some(Rejection::Name)
            );
        }

        let bad_crc = b"=ybegin size=1 name=sample.bin\n+\n=yend size=1 crc32=00000000\n";
        assert_eq!(
            decode_article(bad_crc, MAX_FILE_SIZE).err(),
            Some(Rejection::Checksum)
        );

        let size_cases: &[&[u8]] = &[
            b"=ybegin size=2 name=sample.bin\n+\n=yend size=1\n",
            b"=ybegin size=1 name=sample.bin\n+\n=yend size=2\n",
            b"=ybegin size=2000 name=sample.bin\n+\n=yend size=2000\n",
        ];
        for case in size_cases {
            assert_eq!(
                decode_article(case, MAX_FILE_SIZE).err(),
                Some(Rejection::Size)
            );
        }

        assert_eq!(
            decode_article(b"=ybegin size=1 name=sample.bin\n+\n=yend size=1\n", 0).err(),
            Some(Rejection::Size)
        );
    }
}

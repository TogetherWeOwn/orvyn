use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

/// A validated single-component filename that cannot represent a path or control sequence.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SafeName(String);

impl SafeName {
    pub const MAX_BYTES: usize = 240;

    pub fn is_safe(name: &str) -> bool {
        name.len() <= Self::MAX_BYTES
            && !name.contains(['/', '\\', ':'])
            && !name.chars().any(char::is_control)
            && !matches!(name.trim(), "" | "." | "..")
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Self::is_safe(raw).then(|| Self(raw.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl AsRef<str> for SafeName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SafeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A yEnc `name=` header parsed into two roles: an optional safe filename and a file identity
/// used to keep articles of different files apart.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArticleName {
    Safe(SafeName),
    Empty,
    Unsafe([u8; 32]),
}

impl ArticleName {
    pub fn from_yenc(raw: Option<&[u8]>) -> Self {
        let Some(bytes) = raw.filter(|bytes| !bytes.is_empty()) else {
            return Self::Empty;
        };
        let lossy = String::from_utf8_lossy(bytes);
        match SafeName::parse(&lossy) {
            Some(safe) => Self::Safe(safe),
            None => Self::Unsafe(Sha256::digest(bytes).into()),
        }
    }

    pub fn filename(&self) -> Option<&SafeName> {
        match self {
            Self::Safe(name) => Some(name),
            Self::Empty | Self::Unsafe(_) => None,
        }
    }

    pub fn filename_str(&self) -> Option<&str> {
        self.filename().map(SafeName::as_str)
    }

    pub fn same_file(&self, other: &Self) -> bool {
        self == other
    }

    pub fn wire_name(&self) -> &str {
        match self {
            Self::Safe(name) => name.as_str(),
            Self::Empty | Self::Unsafe(_) => "",
        }
    }

    pub fn wire_digest(&self) -> Option<&[u8; 32]> {
        match self {
            Self::Unsafe(digest) => Some(digest),
            Self::Safe(_) | Self::Empty => None,
        }
    }

    pub fn from_wire(name: String, digest: Option<&str>) -> Result<Self, &'static str> {
        if let Some(hex) = digest {
            if !name.is_empty() {
                return Err("article metadata cannot carry both a filename and a digest");
            }
            let digest = parse_digest(hex).ok_or("invalid article name digest")?;
            return Ok(Self::Unsafe(digest));
        }
        if name.is_empty() {
            return Ok(Self::Empty);
        }
        if SafeName::is_safe(&name) {
            Ok(Self::Safe(SafeName(name)))
        } else {
            Ok(Self::Unsafe(Sha256::digest(name.as_bytes()).into()))
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileMismatch {
    Filename,
    Size,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArticleMeta {
    pub name: ArticleName,
    pub offset: u64,
    pub size: u64,
    pub bytes: usize,
    pub crc32: Option<u32>,
    /// The checksum of the whole file, when the poster gave it.
    pub file_crc32: Option<u32>,
}

impl ArticleMeta {
    pub fn filename(&self) -> Option<&str> {
        self.name.filename_str()
    }

    pub fn same_file(&self, other: &Self) -> Result<(), FileMismatch> {
        if !self.name.same_file(&other.name) {
            return Err(FileMismatch::Filename);
        }
        if self.size != other.size {
            return Err(FileMismatch::Size);
        }
        Ok(())
    }
}

struct HexDigest<'a>(&'a [u8; 32]);

impl Serialize for HexDigest<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(64);
        for &byte in self.0 {
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        serializer.serialize_str(&out)
    }
}

#[derive(Serialize)]
struct WireArticleMetaRef<'a> {
    name: &'a str,
    offset: u64,
    size: u64,
    bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    crc32: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    file_crc32: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name_digest: Option<HexDigest<'a>>,
}

#[derive(Deserialize)]
struct WireArticleMeta {
    name: String,
    offset: u64,
    size: u64,
    bytes: usize,
    #[serde(default)]
    crc32: Option<u32>,
    #[serde(default)]
    file_crc32: Option<u32>,
    #[serde(default)]
    name_digest: Option<String>,
}

impl Serialize for ArticleMeta {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        WireArticleMetaRef {
            name: self.name.wire_name(),
            offset: self.offset,
            size: self.size,
            bytes: self.bytes,
            crc32: self.crc32,
            file_crc32: self.file_crc32,
            name_digest: self.name.wire_digest().map(HexDigest),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ArticleMeta {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = WireArticleMeta::deserialize(deserializer)?;
        let name = ArticleName::from_wire(wire.name, wire.name_digest.as_deref())
            .map_err(serde::de::Error::custom)?;
        Ok(Self {
            name,
            offset: wire.offset,
            size: wire.size,
            bytes: wire.bytes,
            crc32: wire.crc32,
            file_crc32: wire.file_crc32,
        })
    }
}

fn parse_digest(hex: &str) -> Option<[u8; 32]> {
    let (pairs, rest) = hex.as_bytes().as_chunks::<2>();
    if !rest.is_empty() || pairs.len() != 32 {
        return None;
    }
    let mut out = [0u8; 32];
    for (slot, &[hi, lo]) in out.iter_mut().zip(pairs) {
        *slot = (nibble(hi)? << 4) | nibble(lo)?;
    }
    Some(out)
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The deployed worker compares only name and size. Checkpoint checksums
    // cover the JSON it emits after reading the other worker's receipt.
    #[derive(Deserialize, Serialize)]
    struct LegacyMeta {
        name: String,
        offset: u64,
        size: u64,
        bytes: usize,
        #[serde(skip_serializing_if = "Option::is_none")]
        crc32: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        file_crc32: Option<u32>,
    }

    fn part(raw: &str) -> ArticleMeta {
        ArticleMeta {
            name: ArticleName::from_yenc(Some(raw.as_bytes())),
            offset: 0,
            size: 20_000,
            bytes: 10_000,
            crc32: Some(123),
            file_crc32: None,
        }
    }

    #[test]
    fn legacy_control_distinguishes_decoded_parts() {
        let read = |raw| {
            serde_json::from_slice::<LegacyMeta>(&serde_json::to_vec(&part(raw)).unwrap()).unwrap()
        };
        let first = read("sub/a");
        for other in ["sub/b", "", "film.bin", "   ", " .. "] {
            assert_ne!(first.name, read(other).name);
        }
    }

    #[test]
    fn rollback_preserves_checkpoint_bytes_and_resume_identity() {
        for raw in ["sub/a", "   ", " .. ", "film.bin", ""] {
            let first = part(raw);
            let saved = serde_json::to_vec(&first).unwrap();
            let legacy: LegacyMeta = serde_json::from_slice(&saved).unwrap();
            let restored = serde_json::to_vec(&legacy).unwrap();
            assert_eq!(saved, restored, "{raw:?}");
            let resumed: ArticleMeta = serde_json::from_slice(&restored).unwrap();
            assert_eq!(resumed.same_file(&first), Ok(()));
        }
    }

    #[test]
    fn upgrade_preserves_legacy_checkpoint_bytes_and_resume_identity() {
        for raw in ["   ", " .. ", " . ", "film.bin", ""] {
            let saved = serde_json::to_vec(&LegacyMeta {
                name: raw.into(),
                offset: 0,
                size: 20_000,
                bytes: 10_000,
                crc32: Some(123),
                file_crc32: None,
            })
            .unwrap();
            let resumed: ArticleMeta = serde_json::from_slice(&saved).unwrap();
            assert_eq!(resumed.same_file(&part(raw)), Ok(()));
            assert_eq!(serde_json::to_vec(&resumed).unwrap(), saved, "{raw:?}");
        }
    }

    #[test]
    fn unusable_yenc_names_yield_no_filename_and_keep_distinct_identities() {
        let long_a = format!("{}.bin", "a".repeat(241));
        let long_b = format!("{}b.bin", "a".repeat(240));
        let cases: &[&[u8]] = &[
            b"Show: The Film.bin",
            b"sub/film.bin",
            b"C:\\Users\\film.bin",
            b"../raw.txt",
            b"show\x01.bin",
            b".",
            b"..",
            b"   ",
            long_a.as_bytes(),
            long_b.as_bytes(),
        ];
        let parsed: Vec<_> = cases
            .iter()
            .map(|raw| ArticleName::from_yenc(Some(raw)))
            .collect();
        for (raw, name) in cases.iter().zip(&parsed) {
            assert_eq!(name.filename(), None, "{raw:?}");
            assert_eq!(name.wire_name(), "");
            assert!(name.wire_digest().is_some());
            assert!(name.same_file(&ArticleName::from_yenc(Some(raw))));
            assert!(!name.same_file(&ArticleName::Empty));
        }
        for (i, left) in parsed.iter().enumerate() {
            for (j, right) in parsed.iter().enumerate() {
                assert_eq!(left.same_file(right), i == j);
            }
        }
        assert_eq!(ArticleName::from_yenc(None), ArticleName::Empty);
        assert_eq!(ArticleName::from_yenc(Some(b"")), ArticleName::Empty);
        assert_eq!(ArticleName::Empty.filename(), None);
        assert!(ArticleName::Empty.same_file(&ArticleName::from_yenc(Some(b""))));
    }

    #[test]
    fn safe_and_latin1_names_preserve_usable_filenames() {
        let safe = ArticleName::from_yenc(Some(b"film.bin"));
        assert_eq!(safe.filename_str(), Some("film.bin"));
        assert_eq!(safe.wire_name(), "film.bin");
        assert_eq!(safe.wire_digest(), None);

        let latin1 = ArticleName::from_yenc(Some(b"Bl\xfcte.bin"));
        assert_eq!(latin1.filename_str(), Some("Bl\u{fffd}te.bin"));
    }

    #[test]
    fn wire_format_keeps_safe_checkpoints_identical_and_strips_unsafe_paths() {
        let legacy = r#"{"name":"film.bin","offset":0,"size":20000,"bytes":10000}"#;
        let meta: ArticleMeta = serde_json::from_str(legacy).unwrap();
        assert_eq!(meta.filename(), Some("film.bin"));
        assert_eq!(serde_json::to_string(&meta).unwrap(), legacy);

        let empty = r#"{"name":"","offset":0,"size":20000,"bytes":10000}"#;
        let empty_meta: ArticleMeta = serde_json::from_str(empty).unwrap();
        assert_eq!(empty_meta.filename(), None);
        assert_eq!(empty_meta.name, ArticleName::Empty);
        assert_eq!(serde_json::to_string(&empty_meta).unwrap(), empty);

        let raw_unsafe = r#"{"name":"../raw.txt","offset":0,"size":3,"bytes":3}"#;
        let unsafe_meta: ArticleMeta = serde_json::from_str(raw_unsafe).unwrap();
        assert_eq!(unsafe_meta.filename(), None);
        let serialized = serde_json::to_string(&unsafe_meta).unwrap();
        assert!(!serialized.contains("../raw.txt"));
        assert!(serialized.contains(r#""name":""#));
        assert!(serialized.contains(r#""name_digest":""#));
        let round_trip: ArticleMeta = serde_json::from_str(&serialized).unwrap();
        assert_eq!(round_trip, unsafe_meta);
        assert_eq!(serde_json::to_string(&round_trip).unwrap(), serialized);

        let both = format!(
            r#"{{"name":"film.bin","offset":0,"size":3,"bytes":3,"name_digest":"{}"}}"#,
            "0".repeat(64)
        );
        assert!(serde_json::from_str::<ArticleMeta>(&both).is_err());

        let bad_digest = r#"{"name":"","offset":0,"size":3,"bytes":3,"name_digest":"xyz"}"#;
        assert!(serde_json::from_str::<ArticleMeta>(bad_digest).is_err());
    }

    #[test]
    fn same_file_separates_filename_and_size_mismatches() {
        let base = ArticleMeta {
            name: ArticleName::from_yenc(Some(b"a1b2c3")),
            offset: 0,
            size: 20_000,
            bytes: 10_000,
            crc32: None,
            file_crc32: None,
        };
        let same = ArticleMeta {
            offset: 10_000,
            ..base.clone()
        };
        assert_eq!(base.same_file(&same), Ok(()));

        let other_name = ArticleMeta {
            name: ArticleName::from_yenc(Some(b"d4e5f6")),
            ..same.clone()
        };
        assert_eq!(base.same_file(&other_name), Err(FileMismatch::Filename));

        let other_size = ArticleMeta {
            size: 24_000,
            ..same
        };
        assert_eq!(base.same_file(&other_size), Err(FileMismatch::Size));
    }
}

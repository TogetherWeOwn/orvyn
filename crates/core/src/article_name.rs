use std::fmt::{self, Write};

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
    Opaque {
        wire: String,
        display: Option<SafeName>,
    },
}

impl ArticleName {
    pub fn from_yenc(raw: Option<&[u8]>) -> Self {
        let Some(bytes) = raw.filter(|bytes| !bytes.is_empty()) else {
            return Self::Empty;
        };
        let text = String::from_utf8_lossy(bytes);
        let display = SafeName::parse(&text);
        if !text.contains(char::REPLACEMENT_CHARACTER) {
            if let Some(name) = display {
                return Self::Safe(name);
            }
            // Legacy decoders accepted padded dot names and whitespace.
            // Keep their checkpoint bytes without exposing them as paths.
            if text.len() <= SafeName::MAX_BYTES
                && matches!(text.trim(), "" | "." | "..")
                && !matches!(&*text, "." | "..")
                && !text.chars().any(char::is_control)
            {
                return Self::Opaque {
                    wire: text.into_owned(),
                    display: None,
                };
            }
        }
        // Old control compares only name. A colon cannot occur in a legacy
        // decoded name and both versions reject it as an output path.
        let mut wire = String::from(":sha256:");
        for byte in Sha256::digest(bytes) {
            write!(wire, "{byte:02x}").expect("writing to a String cannot fail");
        }
        if let Some(name) = &display {
            wire.push(':');
            wire.push_str(name.as_str());
        }
        Self::Opaque { wire, display }
    }

    pub fn filename(&self) -> Option<&SafeName> {
        match self {
            Self::Safe(name) => Some(name),
            Self::Empty => None,
            Self::Opaque { display, .. } => display.as_ref(),
        }
    }

    pub fn filename_str(&self) -> Option<&str> {
        self.filename().map(SafeName::as_str)
    }

    pub fn same_file(&self, other: &Self) -> bool {
        // Old articles lost the original bytes during UTF-8 conversion.
        self == other
            && !matches!(self, Self::Safe(name) if name.as_str().contains(char::REPLACEMENT_CHARACTER))
    }

    fn wire_name(&self) -> &str {
        match self {
            Self::Safe(name) => name.as_str(),
            Self::Empty => "",
            Self::Opaque { wire, .. } => wire,
        }
    }

    fn from_wire(name: String) -> Result<Self, &'static str> {
        if let Some(token) = name.strip_prefix(":sha256:") {
            let mut fields = token.splitn(2, ':');
            let hex = fields.next().unwrap_or_default();
            if hex.len() != 64 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err("invalid article name digest");
            }
            let display = fields
                .next()
                .map(|s| SafeName::parse(s).ok_or("invalid article display name"))
                .transpose()?;
            return Ok(Self::Opaque {
                wire: name,
                display,
            });
        }
        if let Some(safe) = SafeName::parse(&name) {
            return Ok(Self::Safe(safe));
        }
        Ok(Self::from_yenc(Some(name.as_bytes())))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileMismatch {
    Filename,
    Size,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArticleMeta {
    pub name: ArticleName,
    pub offset: u64,
    pub size: u64,
    pub bytes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crc32: Option<u32>,
    /// The article matched a checksum that its poster gave it. In `Cursor::meta`, every article
    /// of the file so far did.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub checked: bool,
    /// The checksum of the whole file, when the poster gave it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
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

impl Serialize for ArticleName {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.wire_name())
    }
}

impl<'de> Deserialize<'de> for ArticleName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::from_wire(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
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
            checked: false,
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
            assert!(!name.wire_name().is_empty());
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

        let latin1 = ArticleName::from_yenc(Some(b"Bl\xfcte.bin"));
        let other = ArticleName::from_yenc(Some(b"Bl\xfdte.bin"));
        assert!(!latin1.same_file(&other));
        assert_ne!(latin1.wire_name(), other.wire_name());
        assert_eq!(
            ArticleName::from_wire(latin1.wire_name().into()).unwrap(),
            latin1
        );
        let legacy = ArticleName::from_wire("Bl\u{fffd}te.bin".into()).unwrap();
        assert!(!legacy.same_file(&legacy));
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
        assert!(!serialized.contains("name_digest"));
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
            checked: false,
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

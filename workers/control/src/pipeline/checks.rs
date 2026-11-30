use std::collections::BTreeMap;

use nzb_storage::{RangeStore, MAX_RANGE_BYTES};
use worker::Result;

use super::{storage_error, Artifact, Phase, MAX_FILES};
use crate::{error, output};

const MAX_SFV_BYTES: u64 = 256 * 1024;
pub(super) const MAX_RANGE_SCAN_BYTES: u64 = 64 * 1024 * 1024 * 1024;

pub(super) async fn verify_sfv(
    context: &Phase<'_>,
    files: &BTreeMap<String, Artifact>,
) -> Result<()> {
    let mut expected = BTreeMap::new();
    let mut folded = BTreeMap::new();
    for name in files.keys() {
        folded
            .entry(name.to_lowercase())
            .and_modify(|entry| *entry = None)
            .or_insert(Some(name));
    }
    for (name, manifest) in files {
        if !output::stem_ext(name).1.eq_ignore_ascii_case("sfv") {
            continue;
        }
        if manifest.bytes == 0 || manifest.bytes > MAX_SFV_BYTES {
            continue;
        }
        let staged = context.open(manifest).await?;
        let bytes = context
            .store
            .read_range(staged.key(), 0, manifest.bytes as usize)
            .await
            .map_err(storage_error)?;
        let text = String::from_utf8_lossy(&bytes);
        for line in text.trim_start_matches('\u{feff}').lines().map(str::trim) {
            if line.is_empty() || line.starts_with(';') {
                continue;
            }
            let Some((path, checksum)) = line.rsplit_once(char::is_whitespace) else {
                continue;
            };
            let Some(checksum) = (checksum.len() == 8)
                .then(|| u32::from_str_radix(checksum, 16).ok())
                .flatten()
            else {
                continue;
            };
            let path = path.trim_end();
            let Some(name) = files
                .get_key_value(path)
                .map(|(name, _)| name)
                .or_else(|| folded.get(&path.to_lowercase()).copied().flatten())
            else {
                continue;
            };
            if expected
                .insert(name, checksum)
                .is_some_and(|old| old != checksum)
                || expected.len() > MAX_FILES
            {
                return Err(error("conflicting or excessive SFV entries"));
            }
        }
    }
    if expected.keys().map(|name| files[*name].bytes).sum::<u64>() > MAX_RANGE_SCAN_BYTES {
        return Err(error("SFV verification exceeds the range-read budget"));
    }
    for (name, checksum) in expected {
        let file = &files[name];
        let staged = context.open(file).await?;
        let mut crc = crc32fast::Hasher::new();
        let mut offset = 0;
        while offset < file.bytes {
            if context.cancel.is_cancelled() {
                return Err(error("SFV verification cancelled"));
            }
            let length = (file.bytes - offset).min(MAX_RANGE_BYTES as u64) as usize;
            let bytes = context
                .store
                .read_range(staged.key(), offset, length)
                .await
                .map_err(storage_error)?;
            crc.update(&bytes);
            offset += length as u64;
        }
        if crc.finalize() != checksum {
            return Err(error(format!("SFV checksum mismatch for {name}")));
        }
    }
    Ok(())
}

//! PAR2 files that no download matches by its name or its first 16 KiB. A download with a
//! scrambled name and a damaged start is recognized by the blocks it still holds.
//!
//! One equal block is enough to borrow the blocks of a download, because the repaired file is
//! checked. It does not prove that the download is that file, so nothing is dropped for it.
use nzb_par2::{BlockStatus, FileChecksum};

use super::*;

/// The most that one check reads to recognize downloads.
pub(super) const IDENTIFY_BYTES: u64 = 1024 * 1024 * 1024;

/// Finds a download for each file of the set that none matched, and adds it under the PAR2 name,
/// so its intact blocks count. It also stays under its own name.
/// Returns the position of each file that none matched, with the name of the download found for it.
pub(super) async fn lend(
    context: &Phase<'_>,
    scopes: &StagedScopes,
    set: &RecoverySet<'_>,
    covered: &BTreeSet<String>,
    budget: &mut u64,
    files: &mut BTreeMap<String, Artifact>,
) -> Result<Vec<(usize, Option<String>)>> {
    let described = &set.files()[..set.recoverable_files()];
    let named = |position: usize| std::str::from_utf8(&described[position].name).ok();
    let targets: Vec<_> = (0..described.len())
        .filter(|&position| {
            described[position].length != 0
                && named(position).is_some_and(|name| safe_name(name) && !files.contains_key(name))
        })
        .collect();
    let mut absent: Vec<_> = targets.iter().map(|&position| (position, None)).collect();
    // A lost article is the usual damage, so incomplete downloads get the budget first.
    for complete in [false, true] {
        for (name, artifact) in files.iter() {
            if artifact.complete != complete
                || covered.contains(name)
                || !absent.iter().any(|(position, lender)| {
                    lender.is_none() && described[*position].length == artifact.bytes
                })
            {
                continue;
            }
            let staged = context.open_from(scopes, artifact).await?;
            let owner = set
                .identify(&context.store, &staged, &targets, budget, &context.cancel)
                .await
                .map_err(|err| error(err.to_string()))?;
            for (position, lender) in &mut absent {
                if Some(*position) == owner && lender.is_none() {
                    *lender = Some(name.clone());
                }
            }
        }
    }
    for (position, lender) in &absent {
        if let (Some(name), Some(lender)) = (named(*position), lender) {
            let mut artifact = files[lender].clone();
            artifact.name = name.to_owned();
            files.insert(artifact.name.clone(), artifact);
        }
    }
    Ok(absent)
}

/// Whether every byte that arrived of an incomplete download is in the repaired file. The poster's
/// checksum of the whole file must also be the one of that file, if there is one.
///
/// Two files that differ only in what was lost cannot be told apart without the checksum.
pub(super) async fn received(
    context: &Phase<'_>,
    (set, position): (&RecoverySet<'_>, usize),
    blocks: &[BlockStatus],
    download: &StagedArtifact,
    posted: &Artifact,
    repaired: &StagedArtifact,
) -> Result<bool> {
    use nzb_storage::{RangeStore, MAX_RANGE_BYTES};

    let (file, block_size) = (&set.files()[position], set.block_size());
    if posted.bytes == 0 {
        return Ok(!posted.complete);
    }
    let download::Loss { gaps, file_crc32 } = posted.loss();
    if gaps.is_empty()
        || posted.bytes != file.length
        || file_crc32.is_some_and(|crc32| {
            !file
                .checksum(block_size)
                .is_some_and(|checksum| checksum.matches(file.length, crc32))
        })
    {
        return Ok(false);
    }
    let unproven = (0u64..)
        .zip(blocks)
        .filter(|&(_, &status)| status != BlockStatus::Verified);
    for (block, _) in unproven {
        let mut start = block * block_size;
        let end = (start + block_size).min(file.length);
        let (first, mut lost) = (start, false);
        for &(gap, resume) in gaps.iter().chain([&(end, end)]) {
            if resume <= first || gap > end {
                continue;
            }
            lost |= gap < end;
            if !lost {
                return Ok(false);
            }
            while start < gap {
                let length = (gap - start).min(MAX_RANGE_BYTES as u64) as usize;
                let mut bytes = Vec::new();
                for staged in [download, repaired] {
                    let read = context.store.read_range(staged.key(), start, length).await;
                    bytes.push(read.map_err(storage_error)?);
                }
                if bytes[0] != bytes[1] {
                    return Ok(false);
                }
                start += length as u64;
            }
            start = start.max(resume);
        }
    }
    Ok(true)
}

/// Puts a download back, under a free key if another file has its name. Returns the key.
pub(super) fn keep(
    files: &mut BTreeMap<String, Artifact>,
    original_names: &mut Vec<(String, String)>,
    download: Artifact,
) -> String {
    let position = download.scope.rsplit('-').next().unwrap_or("file");
    let key = [&download.name, position, &download.scope]
        .into_iter()
        .find(|key| !key.is_empty() && !files.contains_key(*key))
        .unwrap_or(&download.scope)
        .to_owned();
    if key != download.name {
        let original = original_names
            .iter()
            .find(|(renamed, _)| *renamed == download.name)
            .map_or(&download.name, |(_, original)| original)
            .clone();
        original_names.push((key.clone(), original));
    }
    files.insert(key.clone(), download);
    key
}

/// Drops the incomplete downloads whose poster gave them the checksum of a finished file.
///
/// The lost part can hold anything, so the bytes that arrived prove nothing, even when all of them
/// are in the finished file. Without the checksum the download stays, and it fails the job.
pub(super) fn retire(
    finished: &[FileChecksum],
    files: &mut BTreeMap<String, Artifact>,
    unknown: &mut usize,
) {
    files.retain(|name, download| {
        let known = !download.complete
            && download.loss().file_crc32.is_some_and(|crc32| {
                finished
                    .iter()
                    .any(|file| file.matches(download.bytes, crc32))
            });
        *unknown -= usize::from(known && *name == format!("unknown-{}", download.scope));
        !known
    });
}

/// Takes the downloads that lent their blocks out of `files`, except those that PAR2 names.
/// Returns those that are not the finished file, each with the name it was posted with. Another
/// name is used only when that one is taken or cannot be published.
pub(super) fn copies(
    lenders: &[(String, bool)],
    covered: &BTreeSet<String>,
    original_names: &[(String, String)],
    files: &mut BTreeMap<String, Artifact>,
) -> Vec<Artifact> {
    let mut copies: Vec<Artifact> = Vec::new();
    for (name, identical) in lenders {
        if covered.contains(name) {
            continue;
        }
        let Some(mut copy) = files.remove(name).filter(|_| !identical) else {
            continue;
        };
        let original = original_names.iter().find(|(renamed, _)| renamed == name);
        let position = copy.scope.rsplit('-').next().unwrap_or("file");
        let free = original
            .map(|(_, original)| original.as_str())
            .into_iter()
            .chain([name.as_str(), position])
            .find(|wanted| {
                crate::output::safe_path(wanted)
                    && files
                        .keys()
                        .chain(copies.iter().map(|copy| &copy.name))
                        .all(|used| !used.eq_ignore_ascii_case(wanted))
            })
            .map(str::to_owned);
        copy.name = free.unwrap_or(copy.name);
        copy.verbatim = true;
        copies.push(copy);
    }
    copies
}

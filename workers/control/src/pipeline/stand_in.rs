//! PAR2 files that no download matches by its name or its first 16 KiB. A download with a
//! scrambled name and a damaged start is recognized by the blocks it still holds.
//!
//! One equal block is enough to borrow the blocks of a download, because the repaired file is
//! checked. It does not prove that the download is that file, so nothing is dropped for it.
use nzb_par2::FileChecksum;
use nzb_storage::{RangeStore, MAX_RANGE_BYTES};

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

/// Whether every byte that arrived for `partial` is also in `whole`. Lost articles leave zeros.
async fn agrees(
    context: &Phase<'_>,
    scopes: &StagedScopes,
    partial: &Artifact,
    whole: &Artifact,
) -> Result<bool> {
    // Two ranges are in memory at once.
    const LENGTH: usize = MAX_RANGE_BYTES / 2;
    let bytes = partial.bytes;
    if !whole.complete || whole.bytes != bytes {
        return Ok(false);
    }
    let partial = context.open_from(scopes, partial).await?;
    let whole = context.open_from(scopes, whole).await?;
    for offset in (0..bytes).step_by(LENGTH) {
        if context.cancel.is_cancelled() {
            return Err(storage_error(nzb_storage::StorageError::Cancelled));
        }
        let length = (bytes - offset).min(LENGTH as u64) as usize;
        let (arrived, expected) = futures_util::try_join!(
            context.store.read_range(partial.key(), offset, length),
            context.store.read_range(whole.key(), offset, length),
        )
        .map_err(storage_error)?;
        if arrived
            .iter()
            .zip(&expected)
            .any(|(arrived, expected)| *arrived != 0 && arrived != expected)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Drops the incomplete downloads that agree with a finished file and whose poster gave them the
/// checksum of that file.
///
/// The lost part can hold anything, so the bytes that arrived prove nothing, even when all of them
/// are in the finished file. The checksum alone proves nothing either, see `drop_copies`. Without
/// both the download stays, and it fails the job.
pub(super) async fn retire(
    env: &Env,
    context: &Phase<'_>,
    scopes: &StagedScopes,
    finished: &[(String, FileChecksum)],
    files: &mut BTreeMap<String, Artifact>,
    unknown: &mut usize,
) -> Result<()> {
    let incomplete: Vec<_> = files
        .values()
        .filter(|download| !download.complete)
        .cloned()
        .collect();
    if finished.is_empty() || incomplete.is_empty() {
        return Ok(());
    }
    let settings = context.settings()?;
    let (index, _) = context.index().await?;
    for download in incomplete {
        let bytes = download.bytes;
        let file = download
            .scope
            .rsplit_once("-d")
            .and_then(|(_, number)| index.files().get(number.parse::<usize>().ok()?));
        let same_length = finished.iter().any(|(_, file)| file.length() == bytes);
        let (Some(file), true) = (file, same_length) else {
            break;
        };
        let Some(crc32) = download::file_crc32(env, context, file, &settings, bytes).await? else {
            break;
        };
        let mut proven = false;
        for (name, file) in finished {
            if !proven && file.matches(bytes, crc32) {
                if let Some(whole) = files.get(name) {
                    proven = agrees(context, scopes, &download, whole).await?;
                }
            }
        }
        if !proven {
            break;
        }
        *unknown -= usize::from(download.name == format!("unknown-{}", download.scope));
        files.remove(&download.name);
    }
    Ok(())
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

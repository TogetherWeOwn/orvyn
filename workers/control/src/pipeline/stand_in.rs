//! PAR2 files that no download matches by its name or its first 16 KiB. A download with a
//! scrambled name and a damaged start is recognized by the blocks it still holds.
//!
//! One equal block is enough to borrow the blocks of a download, because the repaired file is
//! checked. It does not prove that the download is that file, so nothing is dropped for it.
use nzb_par2::FileChecksum;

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

/// Drops the downloads that are a finished file: those in which PAR2 found no damage, and those
/// with a possible gap whose poster gave them the checksum of a finished file.
/// Returns the names of the others that lent their blocks and that no set describes.
///
/// A lost part, or an article without a checksum, can hold anything, so the bytes that arrived
/// prove nothing, even when all of them are in the finished file. Such a download stays, and it
/// fails the job, unless its bytes match the poster's checksum of the whole file.
pub(super) async fn retire(
    env: &Env,
    context: &Phase<'_>,
    finished: &[FileChecksum],
    lenders: Vec<(String, bool)>,
    covered: &BTreeSet<String>,
    files: &mut BTreeMap<String, Artifact>,
    unknown: &mut usize,
) -> Result<BTreeSet<String>> {
    let mut discard = |files: &mut BTreeMap<String, Artifact>, name: &str| {
        // A complete download without a name still fails the job.
        *unknown -= files.remove(name).map_or(0, |download| {
            usize::from(!download.complete && name == format!("unknown-{}", download.scope))
        });
    };
    let mut lent = BTreeSet::new();
    for (name, identical) in lenders {
        if covered.contains(&name) {
            continue;
        }
        if identical {
            discard(files, &name);
        } else {
            lent.insert(name);
        }
    }
    lent.retain(|name| files.contains_key(name));
    let gaps: Vec<_> = files
        .values()
        .filter(|file| !file.complete || file.unchecked && lent.contains(&file.name))
        .cloned()
        .collect();
    if finished.is_empty() || gaps.is_empty() {
        return Ok(lent);
    }
    let settings = context.settings()?;
    let (index, _) = context.index().await?;
    for download in gaps {
        let Artifact {
            scope, name, bytes, ..
        } = &download;
        let file = scope
            .rsplit_once("-d")
            .and_then(|(_, number)| index.files().get(number.parse::<usize>().ok()?));
        let (Some(file), true) = (file, finished.iter().any(|file| file.length() == *bytes)) else {
            break;
        };
        let Some(crc32) = download::file_crc32(env, context, file, &settings, *bytes).await? else {
            break;
        };
        if download.complete && checks::sfv_crc(context, &download).await? == crc32 {
            if let Some(file) = files.get_mut(name) {
                file.unchecked = false;
            }
        } else if finished.iter().any(|file| file.matches(*bytes, crc32)) {
            discard(files, name);
            lent.remove(name);
        } else {
            break;
        }
    }
    Ok(lent)
}

/// Takes the downloads that lent their blocks out of `files`, except those that a checksum file
/// lists. Returns them with the name they were posted with. Another name is used only when that one
/// is taken or cannot be published.
pub(super) fn copies(
    lent: &BTreeSet<String>,
    covered: &BTreeSet<String>,
    original_names: &[(String, String)],
    files: &mut BTreeMap<String, Artifact>,
) -> Vec<Artifact> {
    let mut copies: Vec<Artifact> = Vec::new();
    for name in lent.difference(covered) {
        let Some(mut copy) = files.remove(name) else {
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

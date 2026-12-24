//! PAR2 files that no download matches by its name or its first 16 KiB. A download with a
//! scrambled name and a damaged start is recognized by the blocks it still holds.
use std::ops::Range;

use nzb_par2::{BlockStatus, FileStatus};

use super::*;

/// The most that one check reads to recognize downloads.
pub(super) const IDENTIFY_BYTES: u64 = 1024 * 1024 * 1024;
/// A damaged download must share this much with the finished file before it is dropped.
const MIN_SHARED_BYTES: u64 = 64;

/// A described file that no download matched, and the download that holds a block of it.
pub(super) struct Absent {
    position: usize,
    name: String,
    bytes: u64,
    stand_in: Option<String>,
    intact: u64,
    damaged: Vec<Range<u64>>,
    replaced: bool,
}

impl Absent {
    /// Records which blocks the stand-in had, before the repaired file takes its place.
    pub(super) fn checked(&mut self, block_size: u64, files: &[FileStatus<'_>]) {
        for (block, status) in (0..).zip(&files[self.position].blocks) {
            let start = block * block_size;
            let end = (start + block_size).min(self.bytes);
            if *status == BlockStatus::Verified {
                self.intact += end - start;
            } else {
                self.damaged.push(start..end);
            }
        }
    }
}

/// Lists the files of a set that no download matched, each with the download that holds a block
/// of it. That download is added under the PAR2 name, so its intact blocks count. It also stays
/// under its own name: a later set can still describe it, and nothing is lost if this is wrong.
pub(super) async fn lend(
    context: &Phase<'_>,
    scopes: &StagedScopes,
    set: &RecoverySet<'_>,
    covered: &BTreeSet<String>,
    budget: &mut u64,
    files: &mut BTreeMap<String, Artifact>,
) -> Result<Vec<Absent>> {
    let mut absent = Vec::new();
    let mut targets = Vec::new();
    for (position, file) in set.files()[..set.recoverable_files()].iter().enumerate() {
        let Ok(name) = std::str::from_utf8(&file.name) else {
            continue;
        };
        if file.length != 0 && safe_name(name) && !files.contains_key(name) {
            targets.push(position);
            absent.push(Absent {
                position,
                name: name.to_owned(),
                bytes: file.length,
                stand_in: None,
                intact: 0,
                damaged: Vec::new(),
                replaced: false,
            });
        }
    }
    // A lost article is the usual damage, so incomplete downloads get the budget first.
    for complete in [false, true] {
        for (name, artifact) in files.iter() {
            if artifact.complete != complete
                || covered.contains(name)
                || !absent
                    .iter()
                    .any(|file| file.stand_in.is_none() && file.bytes == artifact.bytes)
            {
                continue;
            }
            let staged = context.open_from(scopes, artifact).await?;
            let owner = set
                .identify(&context.store, &staged, &targets, budget, &context.cancel)
                .await
                .map_err(|err| error(err.to_string()))?;
            for file in &mut absent {
                if Some(file.position) == owner && file.stand_in.is_none() {
                    file.stand_in = Some(name.clone());
                }
            }
        }
    }
    for file in &absent {
        if let Some(name) = &file.stand_in {
            let mut artifact = files[name].clone();
            artifact.name.clone_from(&file.name);
            files.insert(file.name.clone(), artifact);
        }
    }
    Ok(absent)
}

/// Drops the damaged downloads that finished files replace, at most one for each file.
/// - An incomplete download must hold no byte that differs from the finished file, so a file that
///   PAR2 does not describe stays in the list and fails the job.
/// - A complete one can be another version that PAR2 does not describe. It must be mostly the
///   finished file, and no other download may be left that could be the damaged one.
pub(super) async fn retire(
    context: &Phase<'_>,
    scopes: &StagedScopes,
    mut absent: Vec<Absent>,
    covered: &BTreeSet<String>,
    files: &mut BTreeMap<String, Artifact>,
    unknown: &mut usize,
) -> Result<()> {
    let stand_ins: Vec<_> = absent
        .iter()
        .filter_map(|file| file.stand_in.clone())
        .collect();
    // Each file looks at its own stand-in first. The others are downloads without an intact block.
    for (own, complete) in [(true, false), (false, false), (true, true)] {
        for file in absent.iter_mut().filter(|file| !file.replaced) {
            let open = |name: &String, download: &Artifact| {
                download.bytes == file.bytes && !covered.contains(name)
            };
            let mut found = None;
            for (name, download) in files.iter() {
                if !open(name, download)
                    || download.complete != complete
                    || (file.stand_in.as_ref() == Some(name)) != own
                {
                    continue;
                }
                let same = if complete {
                    4 * file.intact >= 3 * file.bytes
                        && files.iter().all(|(other, download)| {
                            !open(other, download) || stand_ins.contains(other)
                        })
                } else if let Some(finished) = files.get(&file.name) {
                    let received = context.open_from(scopes, download).await?;
                    let finished = context.open_from(scopes, finished).await?;
                    let whole = 0..file.bytes;
                    let (intact, ranges) = if own {
                        (file.intact, &file.damaged[..])
                    } else {
                        (0, std::slice::from_ref(&whole))
                    };
                    nzb_par2::agreeing_bytes(
                        &context.store,
                        &received,
                        &finished,
                        ranges,
                        &context.cancel,
                    )
                    .await
                    .map_err(|err| error(err.to_string()))?
                    .is_some_and(|same| intact + same >= MIN_SHARED_BYTES)
                } else {
                    false
                };
                if same {
                    found = Some((name.clone(), format!("unknown-{}", download.scope)));
                    break;
                }
            }
            if let Some((name, unnamed)) = found {
                *unknown -= usize::from(name == unnamed);
                files.remove(&name);
                file.replaced = true;
            }
        }
    }
    Ok(())
}

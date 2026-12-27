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

/// Whether everything that is known of a download is in the finished file. Nothing is known of what
/// was lost. What arrived in an article without a checksum can be damaged, so it is known only in the
/// `blocks` that PAR2 found intact. They need no comparison. False if nothing at all is known.
pub(super) async fn agrees(
    context: &Phase<'_>,
    (download, loss): (&StagedArtifact, &download::Loss),
    finished: &StagedArtifact,
    (block_size, blocks): (u64, &[BlockStatus]),
) -> Result<bool> {
    use nzb_storage::{RangeStore, MAX_RANGE_BYTES};

    let size = download.bytes();
    if size != finished.bytes() {
        return Ok(false);
    }
    let unknown = loss.unknown();
    let mut known = false;
    for (block, &status) in (0u64..).zip(blocks) {
        let verified = status == BlockStatus::Verified;
        let unknown = if verified { &loss.gaps } else { &unknown };
        let mut start = block * block_size;
        let end = start.saturating_add(block_size).min(size);
        for &(gap, resume) in unknown.iter().chain([&(end, end)]) {
            let gap = gap.min(end);
            known |= start < gap;
            while start < gap && !verified {
                let length = (gap - start).min(MAX_RANGE_BYTES as u64) as usize;
                let mut bytes = Vec::new();
                for staged in [download, finished] {
                    let read = context
                        .store
                        .read_staged(staged.key(), staged.etag(), start, length)
                        .await;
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
    Ok(known)
}

/// Puts a download back, under a free key if another file has its name. Returns the key.
pub(super) fn keep(files: &mut BTreeMap<String, Artifact>, download: Artifact) -> String {
    let position = download.scope.rsplit('-').next().unwrap_or("file");
    let key = [&download.name, position, &download.scope]
        .into_iter()
        .find(|key| !key.is_empty() && !files.contains_key(*key))
        .unwrap_or(&download.scope)
        .to_owned();
    files.insert(key.clone(), download);
    key
}

/// A file that a set describes.
pub(super) struct Described {
    pub name: String,
    pub first_16k: [u8; 16],
    pub md5: [u8; 16],
    pub checksum: Option<FileChecksum>,
}

/// What is known of the downloads of a job.
pub(super) struct Evidence<'a> {
    pub scopes: &'a StagedScopes,
    /// The scope of the repaired files.
    pub repair: &'a str,
    pub downloads: &'a Downloads,
    pub covered: &'a BTreeSet<String>,
    /// The files that a checksum list proves.
    pub listed: &'a BTreeSet<String>,
    /// The downloads whose blocks were compared with the file that has the name, as [pair] writes it.
    pub agreed: &'a BTreeSet<String>,
    /// The sizes that a damaged copy of a described file can have.
    pub sizes: &'a BTreeSet<u64>,
}

pub(super) fn pair(download: &Artifact, name: &str) -> String {
    format!("{}/{}/{name}", download.scope, download.key)
}

/// Drops the damaged downloads that are proven to be a finished file. The others stay, and they fail
/// the job unless a checksum shows that they arrived as they were posted.
///
/// Damaged are the incomplete downloads, and those with an article that had no checksum. Everything
/// that is known of such a download must be in the finished file, and that must be at least one byte.
/// Nothing shows what the other bytes were, so the poster must also have given the checksum of that
/// file.
///
/// The usual damaged file has no checksum. It is accepted if it has the name of the finished file, if
/// nothing contradicts it, and if no other download is that file. A name in another case counts only
/// with the same first 16 KiB. Another file that differs only in the unknown bytes cannot be told
/// apart from it. A list may show the difference, so this returns what was dropped, each with the name
/// of the finished file.
pub(super) async fn retire(
    context: &Phase<'_>,
    described: &[Described],
    evidence: Evidence<'_>,
    files: &mut BTreeMap<String, Artifact>,
    unknown: &mut usize,
) -> Result<Vec<(String, String)>> {
    let everything = (u64::MAX, &[BlockStatus::Missing][..]);
    let no_loss = download::Loss::default();
    let mut dropped = Vec::new();
    // The downloads that only have the name of a file, and the files that a checksum proves.
    let mut named = Vec::new();
    let mut proven = BTreeSet::new();
    for (key, download) in files.iter() {
        let proven_whole =
            download.checked || evidence.covered.contains(key) || evidence.listed.contains(key);
        if download.complete && (proven_whole || !evidence.sizes.contains(&download.bytes)) {
            continue;
        }
        let loss = download.loss();
        let lost: u64 = loss.gaps.iter().map(|&(start, end)| end - start).sum();
        if lost >= download.bytes {
            continue;
        }
        let posted = download.posted(evidence.downloads);
        let origin = download.download(evidence.downloads);
        let first_16k = origin.and_then(|download| download.first_16k);
        for file in described {
            let Some(finished) = files.get(&file.name).filter(|file| file.complete) else {
                continue;
            };
            // Even matching surviving bytes and a CRC cannot identify a missing article
            // in a differently named post.
            let named_like = posted == file.name
                || first_16k == Some(file.first_16k) && posted.eq_ignore_ascii_case(&file.name);
            if !download.complete && !posted.eq_ignore_ascii_case(&file.name) {
                continue;
            }
            let known = match loss.checksums[..] {
                [] if named_like => false,
                [crc32]
                    if file
                        .checksum
                        .as_ref()
                        .is_some_and(|checksum| checksum.matches(download.bytes, crc32)) =>
                {
                    true
                }
                _ => continue,
            };
            if !evidence.agreed.contains(&pair(download, &file.name)) {
                let staged = context.open_from(evidence.scopes, download).await?;
                let finished = context.open_from(evidence.scopes, finished).await?;
                if !agrees(context, (&staged, &loss), &finished, everything).await? {
                    continue;
                }
            }
            if known {
                proven.insert(file.name.clone());
                dropped.push((key.clone(), file.name.clone()));
            } else {
                named.push((file, key.clone()));
            }
            break;
        }
    }
    'named: for (file, key) in &named {
        let finished = &files[&file.name];
        if proven.contains(&file.name)
            || named
                .iter()
                .filter(|other| other.0.name == file.name)
                .count()
                > 1
            || (finished.scope != evidence.repair && !finished.is(&files[key]))
        {
            continue;
        }
        for (name, other) in files.iter() {
            // A file that a set describes under its own name is that file.
            if other.complete
                && other.bytes == finished.bytes
                && !other.is(finished)
                && !evidence.covered.contains(name)
                && other
                    .download(evidence.downloads)
                    .is_some_and(|other| other.first_16k == Some(file.first_16k))
            {
                let other = context.open_from(evidence.scopes, other).await?;
                let finished = context.open_from(evidence.scopes, finished).await?;
                if agrees(context, (&other, &no_loss), &finished, everything).await? {
                    continue 'named;
                }
            }
        }
        dropped.push((key.clone(), file.name.clone()));
    }
    for (key, _) in &dropped {
        if let Some(download) = files.remove(key) {
            // A complete download without a name still fails the job.
            let unnamed = !download.complete && *key == format!("unknown-{}", download.scope);
            *unknown -= usize::from(unnamed);
        }
    }
    Ok(dropped)
}

/// Takes the downloads that lent their blocks out of `files`. One that a checksum list proves stays,
/// unless another file has its name. Returns them with the name they were posted with. Another name
/// is used only when that one is taken or cannot be published.
pub(super) fn copies(
    lent: &[String],
    proven: impl Fn(&str) -> bool,
    downloads: &Downloads,
    files: &mut BTreeMap<String, Artifact>,
) -> Vec<Artifact> {
    let mut copies: Vec<Artifact> = Vec::new();
    for name in lent {
        let Some(lender) = files.get(name) else {
            continue;
        };
        let same = |file: &&Artifact| file.name.eq_ignore_ascii_case(&lender.name);
        if proven(name) && files.values().filter(same).count() == 1 {
            continue;
        }
        let Some(mut copy) = files.remove(name) else {
            continue;
        };
        let position = copy.scope.rsplit('-').next().unwrap_or("file");
        let free = [copy.posted(downloads), name.as_str(), position]
            .into_iter()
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

use std::collections::{BTreeMap, BTreeSet};

use futures_util::stream;
use nzb_core::checksum_lists::ListKind;
use nzb_storage::{range_limit, RangeStore, StagedScopes, StorageError};

use super::{archive_volume, checks::Lists, storage_error, Artifact, Pipeline};
use crate::error;

const TS_PACKET: u64 = 188;

impl Pipeline {
    pub(super) async fn join_parts(
        &self,
        files: Vec<Artifact>,
    ) -> worker::Result<Option<Vec<Artifact>>> {
        self.phase("Extracting archives", async |context| {
            let policy = context.settings()?.output;
            let mut candidates = BTreeMap::<(String, usize), Vec<(u32, usize)>>::new();
            for (index, file) in files.iter().enumerate() {
                let Some((name, number, width)) = split_name(&file.name) else {
                    continue;
                };
                let allowed = if is_ts(&name) {
                    policy.join_transport_streams
                } else {
                    policy.join_numbered_parts
                };
                if allowed {
                    candidates
                        .entry((name, width))
                        .or_default()
                        .push((number, index));
                }
            }
            let mut consumed = BTreeSet::new();
            let mut names: BTreeSet<_> = files
                .iter()
                .map(|file| file.name.to_ascii_lowercase())
                .collect();
            let mut joined = Vec::new();
            let mut scan_bytes = 0u64;
            let journal = context.journal();
            let scope = format!("{}-joined", context.id);
            let mut stage = context.fresh(&journal, &scope).await?;
            for ((name, _), mut group) in candidates {
                let transport_stream = is_ts(&name);
                if group.len() < 2 {
                    continue;
                }
                group.sort_unstable();
                if group[0].0 > 1 || group.windows(2).any(|pair| pair[1].0 != pair[0].0 + 1) {
                    return Err(error(format!(
                        "Missing or duplicate numbered parts for {name}"
                    )));
                }
                if !names.insert(name.to_ascii_lowercase()) {
                    return Err(error(format!("Joined file conflicts with {name}")));
                }
                let scopes = StagedScopes::load(
                    &journal,
                    group.iter().map(|&(_, index)| {
                        let file = &files[index];
                        (file.scope.as_str(), file.key.as_str())
                    }),
                )
                .await
                .map_err(storage_error)?;
                let mut inputs = Vec::with_capacity(group.len());
                for (_, index) in group {
                    let file = &files[index];
                    scan_bytes = scan_bytes.saturating_add(file.bytes);
                    if scan_bytes > super::checks::MAX_RANGE_SCAN_BYTES {
                        return Err(error("Numbered parts exceed the range-read budget"));
                    }
                    let staged = context.open_from(&scopes, file).await?;
                    if transport_stream
                        && (file.bytes == 0 || !file.bytes.is_multiple_of(TS_PACKET))
                    {
                        return Err(error(format!(
                            "Invalid MPEG transport stream part for {name}"
                        )));
                    }
                    if !file.complete || file.bytes == 0 {
                        return Err(error(format!("Incomplete numbered part for {name}")));
                    }
                    inputs.push(staged);
                    consumed.insert(index);
                }
                let data = stream::try_unfold((0usize, 0u64), |(mut index, offset)| {
                    let inputs = &inputs;
                    async move {
                        if context.cancel.is_cancelled() {
                            return Err(StorageError::Cancelled);
                        }
                        let Some(input) = inputs.get(index) else {
                            return Ok(None);
                        };
                        let length = (input.bytes() - offset).min(range_limit() as u64) as usize;
                        let bytes = context
                            .store
                            .read_staged(input.key(), input.etag(), offset, length)
                            .await?;
                        if transport_stream
                            && offset == 0
                            && bytes
                                .chunks(TS_PACKET as usize)
                                .take(2)
                                .any(|packet| packet[0] != 0x47)
                        {
                            return Err(StorageError::Backend {
                                operation: "validate MPEG transport stream",
                                message: "invalid sync byte".into(),
                            });
                        }
                        let mut offset = offset + length as u64;
                        if offset == input.bytes() {
                            index += 1;
                            offset = 0;
                        }
                        Ok(Some((bytes, (index, offset))))
                    }
                });
                let key = format!("part-group-{}", joined.len());
                let bytes = inputs.iter().map(|input| input.bytes()).sum();
                let artifact = stage
                    .stage_sized(&key, bytes, data)
                    .await
                    .map_err(storage_error)?;
                crate::meter::processed(artifact.bytes());
                joined.push(Artifact::staged(&scope, key, name, &artifact));
            }
            // A list can name the file that the parts are for.
            let named: BTreeMap<_, _> = files
                .iter()
                .filter(|file| !joined.is_empty() && ListKind::of(&file.name).is_some())
                .chain(&joined)
                .map(|file| (file.name.clone(), file.clone()))
                .collect();
            Lists::new()
                .read(context, &named, &[], &[], &BTreeMap::new(), &[])
                .await?
                .settle(context, &named, &[], &[])
                .await?;
            joined.extend(
                files
                    .into_iter()
                    .enumerate()
                    .filter_map(|(index, file)| (!consumed.contains(&index)).then_some(file)),
            );
            Ok(joined)
        })
        .await
    }
}

fn is_ts(name: &str) -> bool {
    name.rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("ts"))
}

fn split_name(name: &str) -> Option<(String, u32, usize)> {
    if archive_volume(&name.to_ascii_lowercase()).is_some() {
        return None;
    }
    let (stem, extension) = name.rsplit_once('.')?;
    let (prefix, number, keep_extension) = if extension.eq_ignore_ascii_case("ts") {
        let (prefix, number) = stem.rsplit_once('.')?;
        (prefix, number.strip_prefix("part").unwrap_or(number), true)
    } else {
        (stem, extension, false)
    };
    if prefix.is_empty()
        || !(2..=6).contains(&number.len())
        || !number.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let output = if keep_extension {
        format!("{prefix}.{extension}")
    } else {
        prefix.to_owned()
    };
    if !super::safe_name(&output) {
        return None;
    }
    Some((output, number.parse().ok()?, number.len()))
}

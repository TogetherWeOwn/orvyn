use serde::{Deserialize, Serialize};
use worker::Result;

use super::{archive_enabled, group_archives, Artifact, Pipeline, Unpack};
use crate::{config, error, output::PasswordAction};

const MAX_NESTING: usize = 3;
const MAX_ARCHIVES: usize = 24;
const MAX_FILES: usize = 4096;

#[derive(Deserialize, Serialize)]
pub(super) enum Expanded {
    Ready,
    Unchanged,
    Hold,
}

impl Pipeline {
    pub(super) async fn expand_archive(
        &self,
        source: &str,
        target: &str,
        output_planning: bool,
    ) -> Result<Option<Expanded>> {
        let Some((mut frontier, policy)) = self
            .phase("Extracting archives", async |context| {
                let files = context.read_manifest(source).await?;
                let settings = config::snapshot(context.env, context.db, context.id).await?;
                Ok((files, settings.output))
            })
            .await?
        else {
            return Ok(None);
        };

        let mut retained = Vec::<Artifact>::new();
        let mut processed = 0;
        for _ in 0..MAX_NESTING {
            let (archives, singles) = group_archives(frontier);
            retained.extend(singles);
            frontier = Vec::new();
            for archive in archives {
                if !archive_enabled(&policy, &archive) {
                    retained.extend(archive.volumes);
                    continue;
                }
                if processed == MAX_ARCHIVES {
                    return Err(error("too many nested archives"));
                }
                let scope = format!("{target}a{processed}");
                processed += 1;
                let Some(extracted) = self
                    .unpack(&scope, Unpack::Ready(&archive), false, output_planning)
                    .await?
                else {
                    return Ok(None);
                };
                if extracted {
                    let Some(files) = self
                        .phase("Extracting archives", async |context| {
                            context.read_manifest(&scope).await
                        })
                        .await?
                    else {
                        return Ok(None);
                    };
                    frontier.extend(files);
                } else if matches!(policy.password_action, PasswordAction::Pause) {
                    return Ok(Some(Expanded::Hold));
                } else {
                    retained.extend(archive.volumes);
                }
                if frontier.len() + retained.len() > MAX_FILES {
                    return Err(error("too many files from nested archives"));
                }
            }
            if frontier.is_empty() {
                break;
            }
        }
        if processed == 0 {
            return Ok(Some(Expanded::Unchanged));
        }
        retained.extend(frontier);
        self.phase("Extracting archives", async |context| {
            context.write_manifest(target, &retained).await?;
            Ok(Expanded::Ready)
        })
        .await
    }
}

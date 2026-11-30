use std::collections::VecDeque;

use serde::{Deserialize, Serialize};
use worker::Result;

use super::{archive_enabled, group_archives, Archive, Artifact, Pipeline, Unpack, WorkflowStep};
use crate::{
    config, error,
    output::{PasswordAction, Policy},
    runtime::step_with_timeout,
};

const MAX_NESTING: usize = 3;
pub(super) const MAX_ARCHIVES: usize = 24;
const MAX_FILES: usize = 4096;

#[derive(Deserialize, Serialize)]
pub(super) enum Expanded {
    Ready,
    Unchanged,
    Hold,
    Continue,
}

#[derive(Default, Deserialize, Serialize)]
struct Frontier {
    depth: usize,
    pending: VecDeque<Archive>,
    next: Vec<Artifact>,
    retained: Vec<Artifact>,
}

impl Frontier {
    fn next_archive(&mut self, policy: &Policy) -> Option<Archive> {
        while self.pending.is_empty() && self.depth < MAX_NESTING && !self.next.is_empty() {
            self.depth += 1;
            let (archives, singles) = group_archives(std::mem::take(&mut self.next));
            self.retained.extend(singles);
            for archive in archives {
                if archive_enabled(policy, &archive) {
                    self.pending.push_back(archive);
                } else {
                    self.retained.extend(archive.volumes);
                }
            }
        }
        self.pending.pop_front()
    }

    fn file_count(&self) -> usize {
        self.retained.len()
            + self.next.len()
            + self
                .pending
                .iter()
                .map(|archive| archive.volumes.len())
                .sum::<usize>()
    }
}

pub(super) async fn expand(
    pipeline: &Pipeline,
    workflow: &WorkflowStep,
    root: usize,
    source: &str,
    target: &str,
    output_planning: bool,
    budget: &mut usize,
) -> Result<Option<Expanded>> {
    for position in 0..=*budget {
        let can_extract = position < *budget;
        let result = step_with_timeout(
            workflow,
            &format!("extract nested archive {root} item {position}"),
            "7 days",
            {
                let (pipeline, source, target) =
                    (pipeline.clone(), source.to_owned(), target.to_owned());
                move || {
                    let (pipeline, source, target) =
                        (pipeline.clone(), source.clone(), target.clone());
                    async move {
                        pipeline
                            .expand_next(&source, &target, position, output_planning, can_extract)
                            .await
                    }
                }
            },
        )
        .await?;
        if !matches!(result, Some(Expanded::Continue)) {
            *budget -= position;
            return Ok(result);
        }
    }
    Err(error("too many nested archives"))
}

impl Pipeline {
    async fn expand_next(
        &self,
        source: &str,
        target: &str,
        position: usize,
        output_planning: bool,
        can_extract: bool,
    ) -> Result<Option<Expanded>> {
        let Some((mut state, policy)) = self
            .phase("Extracting archives", async |context| {
                let state = if position == 0 {
                    Frontier {
                        next: context.read_manifest(source).await?,
                        ..Frontier::default()
                    }
                } else {
                    context
                        .read_checkpoint(&format!("{target}s{}", position - 1))
                        .await?
                };
                let settings = config::snapshot(context.env, context.db, context.id).await?;
                Ok((state, settings.output))
            })
            .await?
        else {
            return Ok(None);
        };

        let Some(archive) = state.next_archive(&policy) else {
            if position == 0 {
                return Ok(Some(Expanded::Unchanged));
            }
            state.retained.extend(state.next);
            return self
                .phase("Extracting archives", async |context| {
                    context.write_manifest(target, &state.retained).await?;
                    Ok(Expanded::Ready)
                })
                .await;
        };
        if !can_extract {
            return Err(error("too many nested archives"));
        }

        let scope = format!("{target}a{position}");
        let Some(extracted) = self
            .unpack(&scope, Unpack::Ready(&archive), false, output_planning)
            .await?
        else {
            return Ok(None);
        };
        if !extracted && matches!(policy.password_action, PasswordAction::Pause) {
            return Ok(Some(Expanded::Hold));
        }
        self.phase("Extracting archives", async |context| {
            if extracted {
                state.next.extend(context.read_manifest(&scope).await?);
            } else {
                state.retained.extend(archive.volumes);
            }
            if state.file_count() > MAX_FILES {
                return Err(error("too many files from nested archives"));
            }
            context
                .write_checkpoint(&format!("{target}s{position}"), &state)
                .await?;
            Ok(Expanded::Continue)
        })
        .await
    }
}

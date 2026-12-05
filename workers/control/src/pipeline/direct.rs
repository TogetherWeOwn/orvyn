use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use futures_channel::oneshot;
use futures_util::{stream, StreamExt};

use super::{
    checks::EarlyIndexes, volumes, Archive, Artifact, FilePlan, Phase, Pipeline, WorkflowStep,
};
use crate::runtime::step;

#[derive(Default)]
struct Slot {
    artifact: Option<Artifact>,
    waiter: Option<oneshot::Sender<()>>,
}

pub(super) struct Ready(RefCell<(Vec<Slot>, bool)>);

impl Ready {
    pub(super) fn new(files: usize) -> Self {
        Self(RefCell::new((
            (0..files).map(|_| Slot::default()).collect(),
            false,
        )))
    }

    pub(super) fn commit(&self, index: usize, artifact: &Artifact) {
        let mut state = self.0.borrow_mut();
        let slot = &mut state.0[index];
        slot.artifact = Some(artifact.clone());
        if let Some(waiter) = slot.waiter.take() {
            let _ = waiter.send(());
        }
    }

    pub(super) fn finish(&self) {
        let mut state = self.0.borrow_mut();
        state.1 = true;
        for slot in &mut state.0 {
            slot.waiter.take();
        }
    }

    async fn wait(&self, index: usize) -> Option<Artifact> {
        let signal = {
            let mut state = self.0.borrow_mut();
            let finished = state.1;
            let slot = &mut state.0[index];
            if slot.artifact.is_some() || finished {
                return slot.artifact.clone();
            }
            let (tx, rx) = oneshot::channel();
            slot.waiter = Some(tx);
            rx
        };
        signal.await.ok()?;
        self.0.borrow().0[index].artifact.clone()
    }
}

pub(super) struct PlannedArchive {
    pub(super) archive: Archive,
    pub(super) indices: Vec<usize>,
    resume_download: Option<oneshot::Sender<()>>,
}

pub(super) fn plan(files: &[FilePlan]) -> Vec<PlannedArchive> {
    volumes::group_hints(files.iter().map(|file| file.hint.as_str()))
        .into_iter()
        .map(|group| {
            let (indices, volumes) = group
                .volumes
                .into_iter()
                .map(|(index, name)| {
                    (
                        index,
                        Artifact {
                            scope: String::new(),
                            key: String::new(),
                            name: name.into(),
                            bytes: 0,
                            complete: false,
                            digest: None,
                            crcs: None,
                            landed_ms: None,
                        },
                    )
                })
                .unzip();
            PlannedArchive {
                archive: Archive {
                    prefix: group.prefix,
                    format: group.format.into(),
                    volumes,
                },
                indices,
                resume_download: None,
            }
        })
        .collect()
}

pub(super) fn pause_after(
    plans: &mut Vec<PlannedArchive>,
    order: &[usize],
) -> BTreeMap<usize, oneshot::Receiver<()>> {
    let positions: BTreeMap<_, _> = order
        .iter()
        .enumerate()
        .map(|(position, &index)| (index, position))
        .collect();
    let mut positioned = plans
        .drain(..)
        .map(|plan| {
            let last_position = plan
                .indices
                .iter()
                .map(|index| positions[index])
                .max()
                .expect("nonempty archive plan");
            (last_position, plan)
        })
        .collect::<Vec<_>>();
    // A later-finishing set must not occupy the extraction slot while the
    // downloader is paused behind an earlier, complete set.
    positioned.sort_by_key(|(last_position, _)| *last_position);
    positioned
        .into_iter()
        .map(|(last_position, mut plan)| {
            let (sender, receiver) = oneshot::channel();
            plan.resume_download = Some(sender);
            plans.push(plan);
            (order[last_position], receiver)
        })
        .collect()
}

impl PlannedArchive {
    pub(super) fn streaming_fallback(&self) -> Self {
        Self {
            archive: self.archive.clone(),
            indices: self.indices.clone(),
            resume_download: None,
        }
    }

    async fn ready_volume(&self, files: &Ready, volume: usize) -> Option<Artifact> {
        let actual = files.wait(*self.indices.get(volume)?).await?;
        let expected = &self.archive.volumes[volume].name;
        (actual.complete && actual.bytes != 0 && actual.name.eq_ignore_ascii_case(expected))
            .then_some(actual)
    }

    pub(super) async fn ready_archive(&self, files: &Ready) -> Option<Archive> {
        let mut archive = self.archive.clone();
        archive.volumes.clear();
        for volume in 0..self.indices.len() {
            archive
                .volumes
                .push(self.ready_volume(files, volume).await?);
        }
        Some(archive)
    }
}

pub(super) struct DirectVolumes<'a, 'b> {
    pub(super) context: &'a Phase<'b>,
    pub(super) files: &'a Ready,
    pub(super) plan: &'a PlannedArchive,
}

impl nzb_unpack::VolumeSource for DirectVolumes<'_, '_> {
    fn volume_count(&self) -> usize {
        self.plan.indices.len()
    }

    async fn volume(&self, index: usize) -> nzb_unpack::Result<nzb_storage::StagedArtifact> {
        let artifact =
            self.plan
                .ready_volume(self.files, index)
                .await
                .ok_or(nzb_unpack::Error::Invalid(
                    "RAR volume unavailable or damaged",
                ))?;
        self.context
            .open(&artifact)
            .await
            .map_err(|_| nzb_unpack::Error::Invalid("RAR volume could not be opened"))
    }
}

pub(super) async fn run(
    pipeline: &Pipeline,
    workflow: &WorkflowStep,
    files: Rc<Ready>,
    plans: Vec<PlannedArchive>,
    output_planning: bool,
    concurrency: usize,
) -> Vec<(Archive, String)> {
    stream::iter(plans.into_iter().enumerate())
        .map(|(number, mut plan)| {
            let files = files.clone();
            async move {
                let resume_download = plan.resume_download.take();
                let streaming = resume_download.is_none() && plan.archive.format == "rar";
                let plan = Rc::new(plan);
                let scope = format!("{}-direct{number}", pipeline.id);
                let extracted = step(workflow, &format!("direct unpack {number}"), {
                    let (pipeline, files, plan, scope) =
                        (pipeline.clone(), files.clone(), plan.clone(), scope.clone());
                    move || {
                        let (pipeline, files, plan, scope) =
                            (pipeline.clone(), files.clone(), plan.clone(), scope.clone());
                        async move {
                            let result = if streaming {
                                pipeline
                                    .unpack(
                                        &scope,
                                        super::Unpack::Rar(&plan, &files),
                                        true,
                                        output_planning,
                                    )
                                    .await
                            } else if let Some(archive) = plan.ready_archive(&files).await {
                                pipeline
                                    .unpack(
                                        &scope,
                                        super::Unpack::Ready(&archive),
                                        true,
                                        output_planning,
                                    )
                                    .await
                            } else {
                                Ok(None)
                            };
                            // Speculative extraction never publishes and cannot make
                            // an otherwise repairable download fail.
                            Ok(matches!(result, Ok(Some(true))))
                        }
                    }
                })
                .await
                .unwrap_or(false);
                drop(resume_download);
                if extracted {
                    plan.ready_archive(&files)
                        .await
                        .map(|archive| (archive, scope))
                } else {
                    None
                }
            }
        })
        .buffered(concurrency.clamp(1, 2))
        .filter_map(std::future::ready)
        .collect()
        .await
}

/// An archive published to the final destination while the job was still downloading.
pub(super) struct Published {
    pub(super) archive: Archive,
    pub(super) scope: String,
    pub(super) path: String,
}

#[derive(serde::Deserialize, serde::Serialize)]
enum Early {
    Published(String),
    /// Not provably intact yet; nothing was written.
    Skipped,
    /// Publication started but did not finish, so the destination may hold part of it.
    Incomplete,
}

/// Streams each planned archive to the final destination as soon as all of its volumes have
/// landed and match the job's PAR2 descriptions. Archives are published in plan order so name
/// collisions are checked against every earlier archive. An archive that is not provably
/// intact is left to the regular path after PAR2 verification and repair. Returns the
/// published archives and whether any publication stopped part way; the caller then withdraws
/// everything published early.
pub(super) async fn publish_verified(
    pipeline: &Pipeline,
    workflow: &WorkflowStep,
    files: Rc<Ready>,
    plans: Vec<PlannedArchive>,
    parity: Vec<usize>,
    job_files: std::collections::BTreeSet<String>,
) -> (Vec<Published>, bool) {
    let parity = Rc::new(parity);
    let job_files = Rc::new(job_files);
    let indexes = Rc::new(EarlyIndexes::default());
    let mut published: Vec<Published> = Vec::new();
    for (number, plan) in plans.into_iter().enumerate() {
        let plan = Rc::new(plan);
        let scope = format!("{}-verified{number}", pipeline.id);
        let completed = published
            .iter()
            .map(|entry| entry.scope.clone())
            .collect::<Vec<_>>();
        let early = step(workflow, &format!("publish verified archive {number}"), {
            let (pipeline, files, plan, parity, scope, job_files, indexes) = (
                pipeline.clone(),
                files.clone(),
                plan.clone(),
                parity.clone(),
                scope.clone(),
                job_files.clone(),
                indexes.clone(),
            );
            move || {
                let (pipeline, files, plan, parity, scope, completed, job_files, indexes) = (
                    pipeline.clone(),
                    files.clone(),
                    plan.clone(),
                    parity.clone(),
                    scope.clone(),
                    completed.clone(),
                    job_files.clone(),
                    indexes.clone(),
                );
                async move {
                    let Some(archive) = plan.ready_archive(&files).await else {
                        return Ok(Early::Skipped);
                    };
                    let mut parity_files = Vec::new();
                    for &index in parity.iter() {
                        parity_files.extend(files.wait(index).await);
                    }
                    // Early publication never fails a job the regular path could finish.
                    Ok(
                        match pipeline
                            .publish_verified(
                                &scope,
                                &archive,
                                &parity_files,
                                &completed,
                                &job_files,
                                &indexes,
                            )
                            .await
                        {
                            Ok(Some(Some(path))) => Early::Published(path),
                            Ok(Some(None)) => Early::Skipped,
                            // Cancelled or failed after the checks: output may be partial.
                            Ok(None) | Err(_) => {
                                worker::console_warn!(
                                    "Could not finish publishing a verified archive early"
                                );
                                Early::Incomplete
                            }
                        },
                    )
                }
            }
        })
        .await
        .unwrap_or(Early::Incomplete);
        match early {
            Early::Skipped => {}
            Early::Published(path) => match plan.ready_archive(&files).await {
                Some(archive) => published.push(Published {
                    archive,
                    scope,
                    path,
                }),
                None => return (published, true),
            },
            Early::Incomplete => return (published, true),
        }
    }
    (published, false)
}

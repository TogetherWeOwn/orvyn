use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use futures_channel::oneshot;
use futures_util::{stream, StreamExt};

use super::{group_archives, Archive, Artifact, FilePlan, Phase, Pipeline, WorkflowStep};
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
    indices: Vec<usize>,
    resume_download: Option<oneshot::Sender<()>>,
}

pub(super) fn plan(files: &[FilePlan]) -> Vec<PlannedArchive> {
    let hints = files.iter().enumerate().filter_map(|(index, file)| {
        if file.hint.is_empty() {
            return None;
        }
        Some(Artifact {
            scope: index.to_string(),
            key: String::new(),
            name: file.hint.clone(),
            bytes: 0,
            complete: false,
            digest: None,
        })
    });
    let (archives, _) = group_archives(hints.collect());
    let mut planned = archives
        .into_iter()
        .map(|archive| {
            let indices = archive
                .volumes
                .iter()
                .map(|artifact| artifact.scope.parse::<usize>().expect("planned file index"))
                .collect();
            PlannedArchive {
                archive,
                indices,
                resume_download: None,
            }
        })
        .collect::<Vec<_>>();
    planned.sort_by_key(|plan| plan.indices.iter().copied().min());
    planned
}

pub(super) fn pause_after(
    plans: &mut [PlannedArchive],
    order: &[usize],
) -> BTreeMap<usize, oneshot::Receiver<()>> {
    let positions: BTreeMap<_, _> = order
        .iter()
        .enumerate()
        .map(|(position, &index)| (index, position))
        .collect();
    let last = |plan: &PlannedArchive| {
        plan.indices
            .iter()
            .copied()
            .max_by_key(|index| positions[index])
            .expect("nonempty archive plan")
    };
    // A later-finishing set must not occupy the extraction slot while the
    // downloader is paused behind an earlier, complete set.
    plans.sort_by_key(|plan| positions[&last(plan)]);
    plans
        .iter_mut()
        .map(|plan| {
            let (sender, receiver) = oneshot::channel();
            plan.resume_download = Some(sender);
            (last(plan), receiver)
        })
        .collect()
}

impl PlannedArchive {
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

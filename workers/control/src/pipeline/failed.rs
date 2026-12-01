use nzb_storage::{workers::R2Store, Destination, StagingJob};
use serde::{Deserialize, Serialize};
use worker::{Env, Response, Result};

use super::{safe_name, storage_error, Artifact, Outcome, Pipeline, WorkflowStep};
use crate::{
    api::{failure, valid_id},
    db::{Db, FinalJournal},
    error,
    runtime::step_with_timeout,
};

// Completed roots always start with a relative category directory.
pub(crate) const FAILED_PREFIX: &str = "/failed/";

#[derive(Deserialize, Serialize)]
pub struct RepairFailure {
    pub message: String,
    pub retained: bool,
}

pub(super) fn unrepairable(message: impl ToString, retain: bool) -> Result<String> {
    let message = message.to_string();
    if retain {
        Ok(message)
    } else {
        Err(error(message))
    }
}

pub(super) fn plan_failure(err: nzb_par2::Error, retain: bool) -> Result<String> {
    let terminal = matches!(
        err,
        nzb_par2::Error::InsufficientRecovery { .. }
            | nzb_par2::Error::RepairMatrixLimit { .. }
            | nzb_par2::Error::RepairChecksum
    );
    unrepairable(err, retain && terminal)
}

impl Pipeline {
    pub(super) async fn retain_failed(
        &self,
        workflow: &WorkflowStep,
        files: Vec<Artifact>,
        message: String,
        step: &str,
        mut outcome: Outcome,
    ) -> Result<Outcome> {
        let retained = step_with_timeout(workflow, "retain failed repair files", "7 days", {
            let pipeline = self.clone();
            move || {
                let (pipeline, files) = (pipeline.clone(), files.clone());
                async move { pipeline.quarantine(files).await }
            }
        })
        .await?;
        if let Some(retained) = retained {
            let context = nzb_core::observability::current()
                .expect("Workflow observation")
                .step(step);
            context.failure("repair_unrecoverable");
            let message = context
                .reference()
                .failure(&crate::runtime::safe_failure(&message));
            outcome.repair_failure = Some(RepairFailure { message, retained });
        }
        Ok(outcome)
    }

    async fn quarantine(&self, files: Vec<Artifact>) -> Result<Option<bool>> {
        self.phase("Retaining failed repair files", async |context| {
            let destination = R2Store(context.env.bucket("COMPLETED")?);
            let destination = Destination::<_, R2Store>::R2(&destination);
            let staging = context.journal();
            let final_journal = FinalJournal {
                db: context.db,
                job_id: context.id,
            };
            let mut retained = false;
            for (position, file) in files.iter().enumerate().filter(|(_, file)| file.bytes != 0) {
                let name = if safe_name(&file.name) {
                    &file.name
                } else {
                    "file"
                };
                let key = format!("{FAILED_PREFIX}{}/{position}/{name}", context.id);
                let staged =
                    StagingJob::resume(&context.store, &staging, &file.scope, &context.cancel)
                        .await
                        .map_err(storage_error)?;
                let artifact = staged
                    .artifact(&file.key, file.bytes)
                    .map_err(storage_error)?;
                staged
                    .publish_journaled(&artifact, &key, &destination, &final_journal)
                    .await
                    .map_err(storage_error)?;
                crate::meter::output(file.bytes);
                context
                    .db
                    .sql(
                        "DELETE FROM final_uploads WHERE job_id = ? AND object_key = ?",
                        &[context.id.into(), key.as_str().into()],
                    )?
                    .run()
                    .await?;
                retained = true;
            }
            Ok(retained)
        })
        .await
    }
}

pub(crate) async fn failed_output(env: &Env, db: &Db, path: &str) -> Result<Response> {
    let (id, part) = path
        .split_once('/')
        .map_or((path, None), |(id, part)| (id, Some(part)));
    if !valid_id(id) {
        return failure("Failed output was not found", 404);
    }
    let prefix = format!("{FAILED_PREFIX}{id}/");
    #[derive(Deserialize)]
    struct Object {
        object_key: String,
    }
    let keys: Vec<Object> = db.sql(
        "SELECT object_key FROM final_objects JOIN jobs ON jobs.id = final_objects.job_id
         WHERE jobs.id = ?1 AND state = 'failed' AND failed_output = 1 AND hidden = 0 AND cleanup = 0
         AND substr(object_key, 1, length(?2)) = ?2 ORDER BY object_key",
        &[id.into(), prefix.as_str().into()],
    )?.all().await?.results()?;
    if keys.is_empty() {
        return failure("Failed output was not found", 404);
    }
    let files = keys
        .iter()
        .filter_map(|row| row.object_key.strip_prefix(&prefix)?.split_once('/'));
    let Some(part) = part else {
        let files = files
            .map(|(part, name)| serde_json::json!({"part": part, "name": name}))
            .collect::<Vec<_>>();
        return Response::from_json(&serde_json::json!({"files": files}));
    };
    let Some((_, name)) = files.into_iter().find(|&(key, _)| key == part) else {
        return failure("Failed output was not found", 404);
    };
    let Some(object) = env
        .bucket("COMPLETED")?
        .get(format!("{prefix}{part}/{name}"))
        .execute()
        .await?
    else {
        return failure("Failed output was not found", 404);
    };
    let length = object.size();
    let body = object
        .body()
        .ok_or_else(|| error("Failed output has no body"))?;
    let name = percent_encoding::utf8_percent_encode(name, percent_encoding::NON_ALPHANUMERIC);
    let attachment = format!("attachment; filename*=UTF-8''{name}");
    Response::builder()
        .with_header("content-type", "application/octet-stream")?
        .with_header("content-disposition", &attachment)?
        .with_header("content-length", &length.to_string())?
        .with_header("cache-control", "no-store")?
        .from_stream(body.stream()?)
}

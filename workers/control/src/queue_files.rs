mod reorder;

use std::collections::{BTreeMap, BTreeSet};

use nzb_index::{subject_filename, NzbXmlFiles};
use reorder::{file_selection, move_up, FileSelection};
use serde::Deserialize;
use serde_json::{json, Value};
use worker::{wasm_bindgen::JsValue, Env, Response, Result};

use crate::{
    api::{arg, failure, first_arg, valid_id, Params},
    db::Db,
    error,
    pipeline::{MAX_FILES, MAX_INDEX},
    staging,
};

#[derive(Deserialize)]
pub(crate) struct FileProgress {
    pub file_id: usize,
    pub position: usize,
    pub name: String,
    pub posted_at: u64,
    pub bytes: u64,
    pub done_bytes: u64,
    pub complete: Option<u8>,
}

impl FileProgress {
    fn slot(&self) -> Value {
        let state = match self.complete {
            Some(1) => "Finished",
            Some(_) => "Incomplete",
            None if self.done_bytes > 0 => "Downloading",
            None => "Queued",
        };
        json!({
            "nzf_id": format!("file-{}", self.file_id + 1), "filename": self.name,
            "status": if self.complete.is_some() { "finished" } else { "active" },
            "transfer_state": state, "mb": crate::api::mib(self.bytes),
            "mbleft": crate::api::mib(if self.complete == Some(1) { 0 } else { self.bytes.saturating_sub(self.done_bytes) }),
            "bytes": self.bytes, "bytes_downloaded": self.done_bytes,
            "age": crate::api::posting_age(self.posted_at),
        })
    }
}

pub(crate) fn selection(file_order: Option<&str>) -> Result<Option<Vec<usize>>> {
    file_order
        .map(|order| serde_json::from_str(order).map_err(Into::into))
        .transpose()
}

fn order(file_order: Option<&str>, file_count: usize) -> Result<Vec<usize>> {
    let order = selection(file_order)?.unwrap_or_else(|| (0..file_count).collect());
    if order.is_empty() || order.iter().any(|&id| id >= file_count) {
        return Err(error("Invalid saved file order"));
    }
    Ok(order)
}

pub(crate) async fn retry_index(env: &Env, db: &Db, id: &str) -> Result<Response> {
    if !valid_id(id) {
        return failure("Unknown job", 404);
    }
    #[derive(Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    enum SnapshotRow {
        Job {
            grab_index_key: Option<String>,
            file_order: Option<String>,
        },
        Progress {
            file_id: usize,
        },
    }
    // Keep the retained index fields and completed IDs on the same attempt.
    // The primary key and file ID range cap progress at MAX_FILES rows.
    let snapshot = db
        .sql(
            "WITH job AS MATERIALIZED (
                SELECT id, attempt, grab_index_key, file_order
                FROM jobs WHERE id = ?1 AND state = 'failed' AND hidden = 0 AND running = 0 AND cleanup = 0
             )
             SELECT 'job' AS kind, grab_index_key, file_order, NULL AS file_id FROM job
             UNION ALL
             SELECT 'progress', NULL, NULL, p.file_id
             FROM job JOIN job_file_progress p ON p.job_id = job.id AND p.attempt = job.attempt
             WHERE p.complete = 1 AND p.file_id >= 0 AND p.file_id < ?2
             ORDER BY kind",
            &[id.into(), (MAX_FILES as u32).into()],
        )?
        .all()
        .await?;
    let mut rows = snapshot.results::<SnapshotRow>()?.into_iter();
    let Some(SnapshotRow::Job {
        grab_index_key,
        file_order,
    }) = rows.next()
    else {
        return failure("No failed job with a retained NZB", 404);
    };
    let Some(object) =
        staging::read_index(env, &env.bucket("STAGING")?, id, grab_index_key.as_deref()).await?
    else {
        return failure("The original NZB is unavailable", 404);
    };
    if object.size() > MAX_INDEX as u64 {
        return failure("The original NZB exceeds the size limit", 413);
    }
    let xml = object
        .body()
        .ok_or_else(|| error("missing NZB body"))?
        .text()
        .await?;
    let index = NzbXmlFiles::parse(&xml).map_err(|_| error("invalid retained NZB"))?;
    let mut remaining = order(file_order.as_deref(), index.file_count())?;
    let finished = rows
        .map(|row| match row {
            SnapshotRow::Progress { file_id } => Ok(file_id),
            SnapshotRow::Job { .. } => Err(error("Unexpected job in retry index snapshot")),
        })
        .collect::<Result<BTreeSet<_>>>()?;
    let original_count = remaining.len();
    remaining.retain(|file_id| !finished.contains(file_id));
    let selected = if remaining.len() < original_count {
        index.select(&remaining)
    } else {
        None
    };
    let Some(selected) = selected else {
        return failure("This job has no subset of unfinished files to export", 409);
    };
    let mut response = Response::ok(selected)?;
    response
        .headers_mut()
        .set("Content-Type", "application/x-nzb")?;
    response.headers_mut().set(
        "Content-Disposition",
        &format!("attachment; filename=\"{id}-retry.nzb\""),
    )?;
    response.headers_mut().set("Cache-Control", "no-store")?;
    response
        .headers_mut()
        .set("X-Content-Type-Options", "nosniff")?;
    Ok(response)
}

pub(crate) async fn list(env: &Env, db: &Db, params: &Params) -> Result<Response> {
    let id = first_arg(params, &["value", "nzo_id"]);
    if !valid_id(id) {
        return failure("Invalid job ID", 400);
    }
    #[derive(Deserialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    enum SnapshotRow {
        Job {
            editable: u8,
            grab_index_key: Option<String>,
            file_order: Option<String>,
        },
        Progress(FileProgress),
    }
    // Read the job and its current attempt together. Return the job once and
    // keep the progress in separate rows so the result does not need a large aggregate.
    let snapshot = db
        .sql(
            "WITH job AS MATERIALIZED (
                SELECT id, attempt, grab_index_key, file_order,
                       (started = 0 AND running = 0 AND state IN ('queued', 'paused')) AS editable
                FROM jobs WHERE id = ? AND state NOT IN ('deleted', 'cancelling')
             )
             SELECT 'job' AS kind, editable, grab_index_key, file_order,
                    NULL AS file_id, NULL AS position, NULL AS name, NULL AS posted_at,
                    NULL AS bytes, NULL AS done_bytes, NULL AS complete
             FROM job
             UNION ALL
             SELECT 'progress', NULL, NULL, NULL, p.file_id, p.position, p.name,
                    p.posted_at, p.bytes, p.done_bytes, p.complete
             FROM job JOIN job_file_progress p ON p.job_id = job.id AND p.attempt = job.attempt
             ORDER BY kind, position",
            &[id.into()],
        )?
        .all()
        .await?;
    let mut rows = snapshot.results::<SnapshotRow>()?.into_iter();
    let Some(SnapshotRow::Job {
        editable,
        grab_index_key,
        file_order,
    }) = rows.next()
    else {
        return failure("Job not found", 404);
    };
    let saved = rows
        .map(|row| match row {
            SnapshotRow::Progress(file) => Ok(file),
            SnapshotRow::Job { .. } => Err(error("Unexpected job in file snapshot")),
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(index) =
        staging::load_index(env, &env.bucket("STAGING")?, id, grab_index_key.as_deref()).await?
    else {
        return Response::from_json(&json!({
            "files": saved.iter().map(FileProgress::slot).collect::<Vec<_>>(), "editable": false
        }));
    };
    let order = order(file_order.as_deref(), index.files().len())?;
    let saved: BTreeMap<_, _> = saved.into_iter().map(|file| (file.file_id, file)).collect();
    let slots: Vec<_> = order
        .into_iter()
        .enumerate()
        .map(|(position, file_id)| {
            if let Some(progress) = saved.get(&file_id) {
                return progress.slot();
            }
            let file = &index.files()[file_id];
            FileProgress {
                file_id,
                position,
                name: subject_filename(&file.subject)
                    .unwrap_or(&file.subject)
                    .chars()
                    .take(240)
                    .collect(),
                posted_at: file.date,
                bytes: file.total_bytes(),
                done_bytes: 0,
                complete: None,
            }
            .slot()
        })
        .collect();
    Response::from_json(&json!({"files": slots, "editable": editable != 0}))
}

pub(crate) async fn edit(env: &Env, db: &Db, params: &Params, delete: bool) -> Result<Response> {
    let id = first_arg(params, &["nzo_id", "value"]);
    if !valid_id(id) {
        return failure("Invalid job ID", 400);
    }
    let selected = first_arg(params, &["nzf_ids", "value2"]);
    let selected = if selected.is_empty() && params.contains_key("nzo_id") {
        arg(params, "value")
    } else {
        selected
    };
    let Some(selected) = selected
        .split(',')
        .map(|value| {
            value
                .trim()
                .strip_prefix("file-")?
                .parse::<usize>()
                .ok()?
                .checked_sub(1)
                .filter(|&position| position < MAX_FILES)
        })
        .collect::<Option<BTreeSet<_>>>()
    else {
        return failure("Invalid file IDs", 400);
    };
    let Some(job) = db.job(id).await? else {
        return failure("Job not found", 404);
    };
    if job.started != 0 || job.running != 0 || !matches!(job.state.as_str(), "queued" | "paused") {
        return failure("File selection is available before a download starts", 409);
    }
    let Some(index) = staging::load_index(
        env,
        &env.bucket("STAGING")?,
        id,
        job.grab_index_key.as_deref(),
    )
    .await?
    else {
        return failure("No retained NZB is available", 409);
    };
    let mut order = order(job.file_order.as_deref(), index.files().len())?;
    let Some(selection) = file_selection(&order, index.files().len(), &selected) else {
        return failure("File selection changed. Reload the files.", 409);
    };
    let is_selected = |id| selection[id] == FileSelection::Selected;
    if delete {
        order.retain(|&id| !is_selected(id));
        if order.is_empty() {
            return failure("Keep at least one file or cancel the job", 400);
        }
    } else {
        let direction = first_arg(params, &["direction", "value3", "name"]);
        let distance = match direction {
            "top" | "bottom" => order.len(),
            "up" | "down" => match arg(params, "size") {
                "" => 1,
                size => match size.parse::<usize>() {
                    Ok(size) if size != 0 => size.min(MAX_FILES),
                    _ => return failure("Invalid movement distance", 400),
                },
            },
            _ => return failure("Choose up, down, top or bottom", 400),
        };
        let backwards = matches!(direction, "down" | "bottom");
        if backwards {
            order.reverse();
        }
        order = move_up(&order, is_selected, distance);
        if backwards {
            order.reverse();
        }
    }
    let bytes: u64 = order
        .iter()
        .map(|&position| index.files()[position].total_bytes())
        .sum();
    let saved = db
        .sql(
            "UPDATE jobs SET file_order = ?2, bytes = ?3
             WHERE id = ?1 AND state IN ('queued', 'paused') AND hidden = 0 AND running = 0
               AND started = 0 AND cleanup = 0 AND attempt = ?4 AND file_order IS ?5 AND grab_index_key IS ?6",
            &[
                id.into(), serde_json::to_string(&order)?.into(), (bytes as f64).into(), job.attempt.into(),
                job.file_order.map_or(JsValue::NULL, Into::into),
                job.grab_index_key.map_or(JsValue::NULL, Into::into),
            ],
        )?
        .run()
        .await?;
    if saved.meta()?.and_then(|meta| meta.changes).unwrap_or(0) == 0 {
        return failure(
            "File selection changed or the job started. Reload the files.",
            409,
        );
    }
    let ids: Vec<_> = selected
        .into_iter()
        .map(|position| format!("file-{}", position + 1))
        .collect();
    Response::from_json(&json!({"status": true, "nzf_ids": ids}))
}

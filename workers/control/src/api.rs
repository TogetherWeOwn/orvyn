use std::collections::HashMap;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use nzb_core::AppBranding;
use nzb_index::NzbDocument;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use worker::{
    js_sys::Uint8Array, Env, FormEntry, Headers, Method, Request, RequestInit, Response, Result,
};

use crate::{
    bounded,
    config::{self, Settings},
    coordinator::{self, Command, NewJob, ID_PREFIX},
    db::{Db, Job},
    error,
    pipeline::{MAX_FILES, MAX_INDEX},
};

const API_VERSION: &str = env!("CARGO_PKG_VERSION");
const CLIENT_VERSION: &str = "4.5.0";
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
type Params = HashMap<String, String>;

pub fn failure(message: &str, status: u16) -> Result<Response> {
    Ok(Response::from_json(&json!({"status": false, "error": message}))?.with_status(status))
}

fn success() -> Result<Response> {
    Response::from_json(&json!({"status": true}))
}

fn brand(env: &Env) -> String {
    AppBranding::from_lookup(|key| env.var(key).ok().map(|value| value.to_string())).app_name
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub async fn serve(req: Request, env: &Env) -> Result<Response> {
    let url = req.url()?;
    let path = url.path().trim_end_matches('/');
    if req.method() == Method::Get {
        match path {
            "" => {
                return Response::from_html(
                    include_str!("../ui/index.html").replace("{{app_name}}", &escape(&brand(env))),
                )
            }
            "/app.js" => {
                return asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../ui/app.js"),
                )
            }
            "/app.css" => return asset("text/css; charset=utf-8", include_str!("../ui/app.css")),
            _ => {}
        }
    }
    if path != "/api" && !path.starts_with("/api/") {
        return failure("Unknown route", 404);
    }
    let params: Params = url.query_pairs().into_owned().collect();
    let incoming = req.headers().get("x-api-key")?;
    // Compatibility clients authenticate on the query string. The browser uses a header.
    let supplied = incoming.as_deref().or_else(|| {
        (path == "/api")
            .then(|| params.get("apikey").map(String::as_str))
            .flatten()
    });
    let expected = env.secret("API_KEY").ok().map(|value| value.to_string());
    if !authorized(expected.as_deref(), supplied) {
        return failure("API key required or invalid", 401);
    }
    if path == "/api" {
        compatible(req, env, params).await
    } else {
        native(req, env, path).await
    }
}

fn asset(content_type: &str, text: &str) -> Result<Response> {
    Response::builder()
        .with_header("content-type", content_type)?
        .ok(text)
}

fn authorized(expected: Option<&str>, supplied: Option<&str>) -> bool {
    match (expected.filter(|key| !key.trim().is_empty()), supplied) {
        (Some(expected), Some(supplied)) => {
            bool::from(Sha256::digest(expected).ct_eq(&Sha256::digest(supplied)))
        }
        _ => false,
    }
}

fn arg<'a>(params: &'a Params, key: &str) -> &'a str {
    params.get(key).map_or("", String::as_str)
}

async fn compatible(req: Request, env: &Env, params: Params) -> Result<Response> {
    if !matches!(req.method(), Method::Get | Method::Post) {
        return failure("Unsupported method", 405);
    }
    let mode = arg(&params, "mode");
    let db = Db::new(env)?;
    match (mode, arg(&params, "name")) {
        ("version", _) => Response::from_json(&json!({"version": CLIENT_VERSION})),
        ("auth", _) => Response::from_json(&json!({"auth": "apikey"})),
        ("addfile", _) if req.method() == Method::Post => ingest(req, env, params, false).await,
        ("addurl", _) => ingest(req, env, params, true).await,
        ("queue", "delete") | ("history", "delete") => {
            mutate(env, arg(&params, "value"), |id| Command::Delete {
                id,
                history: mode == "history",
            })
            .await
        }
        ("queue", name @ ("pause" | "resume")) => {
            mutate(env, arg(&params, "value"), |id| Command::Pause {
                id: Some(id),
                paused: name == "pause",
            })
            .await
        }
        (mode @ ("pause" | "resume"), _) => {
            let value = arg(&params, "value");
            if !value.is_empty() {
                return mutate(env, value, |id| Command::Pause {
                    id: Some(id),
                    paused: mode == "pause",
                })
                .await;
            }
            coordinator::command(
                env,
                Command::Pause {
                    id: None,
                    paused: mode == "pause",
                },
            )
            .await?;
            success()
        }
        ("queue", "") | ("history", "") => list(env, &db, &params, mode == "history").await,
        ("status" | "fullstatus", _) => {
            let settings = config::current(env, &db).await?;
            let paused = db.paused().await?;
            Response::from_json(&json!({"status": {
                "version": CLIENT_VERSION, "app_name": brand(env),
                "paused": paused, "complete_dir": settings.completed_path,
                "noofslots": db.count(false, "").await?
            }}))
        }
        ("get_cats", _) => {
            let settings = config::current(env, &db).await?;
            let categories = categories(&settings);
            Response::from_json(&json!({"categories": categories}))
        }
        ("get_config", _) => {
            let settings = config::current(env, &db).await?;
            let categories: Vec<_> = categories(&settings)
                .iter()
                .map(|category| {
                    let rule = settings.category_rules.get(category);
                    let dir = rule.map(|rule| rule.directory.as_str())
                        .filter(|dir| !dir.is_empty())
                        .unwrap_or(if category == "*" { "default" } else { category });
                    json!({
                        "name": category, "dir": dir, "priority": rule.map_or(0, |rule| rule.priority),
                        "pp": "3", "script": "None"
                    })
                })
                .collect();
            let servers = settings
                .servers
                .iter()
                .map(|server| {
                    json!({
                        "name": server.host, "host": server.host, "port": server.port,
                        "connections": server.connections, "priority": server.tier, "ssl": true
                    })
                })
                .collect::<Vec<_>>();
            Response::from_json(&json!({"config": {
                "misc": {"complete_dir": settings.completed_path, "pre_check": false,
                    "enable_tv_sorting": false, "enable_date_sorting": false, "enable_movie_sorting": false,
                    "history_retention": "", "history_retention_option": "all", "history_retention_number": 0},
                "categories": categories, "servers": servers, "sorters": []
            }}))
        }
        _ => failure("Unsupported API mode", 400),
    }
}

fn categories(settings: &Settings) -> Vec<String> {
    let mut categories = settings.categories.clone();
    categories.sort_unstable();
    categories.dedup();
    categories.insert(0, "*".into());
    categories
}

async fn native(mut request: Request, env: &Env, path: &str) -> Result<Response> {
    let db = Db::new(env)?;
    match (request.method(), path) {
        (Method::Get, "/api/settings") => {
            Response::from_json(&config::current(env, &db).await?.without_secrets())
        }
        (Method::Put, "/api/settings") => {
            let Ok(bytes) = bounded(request.stream()?, 48 * 1024).await else {
                return failure("Settings exceed the size limit", 413);
            };
            let Ok(mut settings) = serde_json::from_slice::<Settings>(&bytes) else {
                return failure("Invalid settings", 400);
            };
            settings.reuse_secrets(&config::current(env, &db).await?);
            if let Err(message) = settings.validate() {
                return failure(message, 400);
            }
            config::save(env, &db, &settings).await?;
            coordinator::command(env, Command::Wake).await?;
            success()
        }
        (Method::Post, "/api/feeds/poll") => {
            coordinator::command(env, Command::PollFeeds).await?;
            success()
        }
        (Method::Get, "/api/jobs") => Response::from_json(&json!({
            "app_name": brand(env), "version": API_VERSION,
            "paused": db.paused().await?,
            "queue": db.list(false, 0, 200, "").await?,
            "history": db.list(true, 0, 100, "").await?
        })),
        (Method::Get, path) if path.starts_with("/api/audit/") => {
            let id = path.trim_start_matches("/api/audit/");
            if !valid_id(id) {
                return failure("Unknown job", 404);
            }
            Response::from_json(&db.audit(id).await?)
        }
        _ => failure("Unknown API route", 404),
    }
}

fn valid_id(id: &str) -> bool {
    id.strip_prefix(ID_PREFIX).is_some_and(|suffix| {
        suffix.len() == 22
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    })
}

async fn mutate(env: &Env, value: &str, command: impl Fn(String) -> Command) -> Result<Response> {
    let ids: Vec<_> = value.split(',').collect();
    if ids.len() > 40 || !ids.iter().all(|id| valid_id(id)) {
        return failure("Invalid job ID", 400);
    }
    for id in ids {
        coordinator::command(env, command(id.into())).await?;
    }
    success()
}

async fn list(env: &Env, db: &Db, params: &Params, history: bool) -> Result<Response> {
    let start: u32 = arg(params, "start").parse().unwrap_or(0);
    let limit: u32 = match arg(params, "limit").parse() {
        Ok(0) | Err(_) => 500,
        Ok(limit) => limit.min(500),
    };
    let category = match arg(params, "category") {
        "*" => "default",
        value => value,
    };
    let paused = db.paused().await?;
    let slots = db.list(history, start, limit, category).await?;
    let total = db.count(history, category).await?;
    if history {
        let slots: Vec<_> = slots.iter().map(history_slot).collect();
        return Response::from_json(
            &json!({"history": {"slots": slots, "paused": paused, "noofslots": total}}),
        );
    }
    let settings = config::current(env, db).await?;
    let bytes: u64 = slots
        .iter()
        .fold(0, |sum, job| sum.saturating_add(job.bytes));
    let left: u64 = slots.iter().fold(0, |sum, job| {
        sum.saturating_add(job.bytes.saturating_sub(job.done_bytes))
    });
    let slots: Vec<_> = slots
        .iter()
        .enumerate()
        .map(|(position, job)| queue_slot(job, position, paused))
        .collect();
    Response::from_json(&json!({"queue": {
        "slots": slots, "paused": paused, "noofslots": total, "mb": mib(bytes), "mbleft": mib(left),
        "kbpersec": "0", "speed": "0", "timeleft": "0:00:00", "default_root_folder": settings.completed_path
    }}))
}

fn mib(bytes: u64) -> String {
    format!("{:.3}", bytes as f64 / 1_048_576.0)
}

fn category(job: &Job) -> &str {
    if job.category == "default" {
        "*"
    } else {
        &job.category
    }
}

fn queue_slot(job: &Job, position: usize, paused: bool) -> Value {
    let status = match (job.state.as_str(), paused) {
        ("paused", _) | ("active", true) => "Paused",
        ("queued", _) => "Queued",
        ("active", _) => "Downloading",
        _ => "Running",
    };
    json!({
        "nzo_id": job.id, "filename": job.name, "cat": category(job), "status": status,
        "index": position, "priority": job.priority.to_string(), "stage": job.phase,
        "mb": mib(job.bytes), "mbleft": mib(job.bytes.saturating_sub(job.done_bytes)),
        "percentage": (job.done_bytes.saturating_mul(100) / job.bytes.max(1)).min(100).to_string(),
        "timeleft": "0:00:00", "time_added": job.created
    })
}

fn history_slot(job: &Job) -> Value {
    json!({
        "nzo_id": job.id, "name": job.name, "category": category(job),
        "status": if job.state == "completed" { "Completed" } else { "Failed" },
        "bytes": job.bytes, "storage": job.output.as_deref().unwrap_or(""), "fail_message": job.failure,
        "completed": job.finished, "download_time": job.finished.unwrap_or(job.created).saturating_sub(job.created)
    })
}

async fn ingest(req: Request, env: &Env, mut params: Params, remote: bool) -> Result<Response> {
    let data = if remote {
        fetch_index(arg(&params, "name")).await
    } else {
        upload_index(req, &mut params).await
    };
    let Ok((filename, bytes)) = data else {
        return failure("Could not read the NZB upload or HTTPS URL", 400);
    };
    let Ok(xml) = String::from_utf8(bytes) else {
        return failure("NZB must be UTF-8 XML", 400);
    };
    let Ok(index) = NzbDocument::parse(&xml) else {
        return failure("Invalid NZB index", 400);
    };
    let bytes = index.total_bytes();
    if index.files().len() > MAX_FILES || bytes > MAX_SAFE_INTEGER {
        return failure("NZB exceeds the supported file count or size", 413);
    }
    let name = [arg(&params, "nzbname"), &filename, "Download"]
        .into_iter()
        .map(clean_name)
        .find(|name| !name.is_empty())
        .expect("default name is valid");
    let category = arg(&params, "cat");
    let category = if matches!(category, "" | "*") {
        "default"
    } else {
        category
    };
    if !config::valid_category(category) {
        return failure("Invalid category", 400);
    }
    let db = Db::new(env)?;
    let settings = config::current(env, &db).await?;
    let priority = match arg(&params, "priority") {
        "" | "-100" => settings
            .category_rules
            .get(category)
            .map_or(0, |rule| rule.priority),
        value => match value.parse::<i32>() {
            Ok(priority @ -2..=3) => priority,
            _ => return failure("Invalid priority", 400),
        },
    };
    let job = new_job(
        xml,
        &index,
        name,
        category,
        priority,
        settings.reject_duplicates,
    )?;
    let id = job.id.clone();
    if !coordinator::command(env, Command::Add(job)).await? {
        return failure("This download is already queued or completed", 409);
    }
    Response::from_json(&json!({"status": true, "nzo_ids": [id]}))
}

pub(crate) fn new_job(
    xml: String,
    index: &NzbDocument,
    name: String,
    category: &str,
    priority: i32,
    reject_duplicates: bool,
) -> Result<NewJob> {
    let bytes = index.total_bytes();
    if index.files().len() > MAX_FILES || bytes > MAX_SAFE_INTEGER {
        return Err(error("NZB exceeds the supported file count or size"));
    }
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|_| error("could not allocate job ID"))?;
    Ok(NewJob {
        id: format!("{ID_PREFIX}{}", URL_SAFE_NO_PAD.encode(random)),
        name,
        category: category.into(),
        priority,
        bytes,
        fingerprint: reject_duplicates.then(|| fingerprint(index)),
        xml,
    })
}

fn fingerprint(index: &NzbDocument) -> String {
    let mut files = index
        .files()
        .iter()
        .map(|file| {
            let mut digest = Sha256::new();
            for segment in file.segments() {
                digest.update((segment.message_id.len() as u32).to_le_bytes());
                digest.update(segment.message_id.as_bytes());
            }
            digest.finalize()
        })
        .collect::<Vec<_>>();
    files.sort_unstable();
    let mut digest = Sha256::new();
    for file in files {
        digest.update(file);
    }
    URL_SAFE_NO_PAD.encode(digest.finalize())
}

pub(crate) fn clean_name(name: &str) -> String {
    let name = name.rsplit(['/', '\\']).next().unwrap_or("").trim();
    let name = if name.to_ascii_lowercase().ends_with(".nzb") {
        &name[..name.len() - 4]
    } else {
        name
    };
    name.chars()
        .take(80)
        .map(|ch| {
            if ch.is_control() || ch == ':' {
                '_'
            } else {
                ch
            }
        })
        .collect::<String>()
        .trim_matches([' ', '.'])
        .to_owned()
}

async fn upload_index(mut req: Request, params: &mut Params) -> Result<(String, Vec<u8>)> {
    let content = req.headers().get("content-type")?.unwrap_or_default();
    if !content.starts_with("multipart/form-data") {
        return Ok((
            arg(params, "name").to_owned(),
            bounded(req.stream()?, MAX_INDEX).await?,
        ));
    }
    let bytes = bounded(req.stream()?, MAX_INDEX + 64 * 1024).await?;
    let headers = Headers::new();
    headers.set("content-type", &content)?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post)
        .with_headers(headers)
        .with_body(Some(Uint8Array::from(bytes.as_slice()).into()));
    let form = Request::new_with_init("https://upload.internal/", &init)?
        .form_data()
        .await?;
    for key in ["nzbname", "cat", "priority"] {
        if let Some(value) = form.get_field(key) {
            params.entry(key.into()).or_insert(value);
        }
    }
    let Some(FormEntry::File(file)) = form.get("name").or_else(|| form.get("nzbfile")) else {
        return Err(error("missing NZB file"));
    };
    if file.size() > MAX_INDEX {
        return Err(error("NZB upload exceeds size limit"));
    }
    Ok((file.name(), file.bytes().await?))
}

pub(crate) async fn fetch_index(value: &str) -> Result<(String, Vec<u8>)> {
    let (url, mut response) = crate::outbound::get(value).await?;
    let filename = url.path_segments().and_then(Iterator::last).unwrap_or("");
    let filename = if filename.to_ascii_lowercase().ends_with(".nzb") {
        filename.to_owned()
    } else {
        response
            .headers()
            .get("content-disposition")?
            .and_then(|value| {
                value.split(';').find_map(|part| {
                    part.trim()
                        .strip_prefix("filename=")
                        .map(|name| name.trim_matches('"').to_owned())
                })
            })
            .unwrap_or_default()
    };
    Ok((filename, bounded(response.stream()?, MAX_INDEX).await?))
}

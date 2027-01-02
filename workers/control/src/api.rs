use std::{collections::HashMap, io::Read};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use nzb_core::observability::{self, Reference, HEADER};
use nzb_core::AppBranding;
use nzb_index::NzbDocument;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use worker::{
    js_sys::Uint8Array, Context, Env, FormData, FormEntry, Headers, Method, Request, RequestInit,
    Response, Result,
};

use crate::{
    access::{self, Access},
    audit, benchmarks, bounded,
    config::{self, Bandwidth, DashboardPreferences, Settings},
    coordinator::{self, Command, JobChange, NewJob, ID_PREFIX},
    credentials::{Credential, Keys, QueueReadGate},
    db::{Db, HistoryPage, Job, JobFilters, QueuePage, QueueSort, QueueStats},
    diagnostics,
    download::{self, ProviderAction},
    error, integrations,
    meter::{self, route_io, Binding},
    output, permissions,
    pipeline::{root_path, MAX_FILES, MAX_INDEX},
    staging,
    ui_assets::{self, AssetExt},
};

const API_VERSION: &str = env!("CARGO_PKG_VERSION");
const CLIENT_VERSION: &str = "4.5.0";
const MAX_BULK_SELECTION: u32 = 2_000;
pub(crate) const MAX_UPLOAD_ENTRIES: usize = 24;
pub(crate) const MAX_EXPANDED_BUNDLE: usize = 8 * 1024 * 1024;
pub(crate) const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
pub(crate) type Params = HashMap<String, String>;

pub fn failure(message: &str, status: u16) -> Result<Response> {
    error_outcome(
        json!({"status": false, "error": message}),
        status,
        "request_failed",
    )
}

pub fn application_outcome(success: bool, message: &str, class: &'static str) -> Result<Response> {
    let result = json!({"result": success, "message": message});
    if success {
        Response::from_json(&result)
    } else {
        error_outcome(result, 200, class)
    }
}

pub(crate) fn error_outcome(
    mut result: Value,
    status: u16,
    class: &'static str,
) -> Result<Response> {
    let Some(context) = observability::current() else {
        return Ok(Response::from_json(&result)?.with_status(status));
    };
    result["ref"] = json!(context.reference());
    let mut response = Response::from_json(&result)?.with_status(status);
    response
        .headers_mut()
        .set(HEADER, context.reference().as_str())?;
    if status < 400 {
        context.failure_status(status, class);
    }
    Ok(response)
}

pub(crate) fn success() -> Result<Response> {
    Response::from_json(&json!({"status": true}))
}

pub(crate) fn brand(env: &Env) -> String {
    AppBranding::from_lookup(|key| env.var(key).ok().map(|value| value.to_string())).app_name
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub fn accepts_error_page(env: &Env, request: &Request) -> bool {
    if request.method() != Method::Get
        || !request
            .headers()
            .get("accept")
            .ok()
            .flatten()
            .is_some_and(|accept| {
                accept.split(',').any(|value| {
                    value
                        .split(';')
                        .next()
                        .is_some_and(|kind| kind.trim() == "text/html")
                })
            })
    {
        return false;
    }
    let path = request.path();
    let mount = base_path(env).unwrap_or_default();
    let path = &path[mounted_base(&path, &mount).len()..];
    path != "/api" && !path.starts_with("/api/")
}

fn rum_token(env: &Env) -> Option<String> {
    env.secret("WEB_ANALYTICS_SITE_TOKEN")
        .ok()
        .map(|value| value.to_string())
}

pub async fn error_page(
    mut response: Response,
    reference: &Reference,
    env: &Env,
) -> Result<Response> {
    let status = response.status_code();
    let message = response
        .json::<Value>()
        .await
        .ok()
        .and_then(|value| value["error"].as_str().map(escape))
        .unwrap_or_else(|| "Request could not be processed".into());
    let mut page = include_str!("../ui/error.html")
        .replace("{{reference}}", reference.as_str())
        .replace("{{message}}", &message);
    ui_assets::add_rum(&mut page, rum_token(env).as_deref());
    let mut response = Response::from_html(page)?.with_status(status);
    response.headers_mut().set(
        "content-security-policy",
        concat!(
            "default-src 'none'; script-src 'sha256-",
            env!("ERROR_INLINE_SCRIPT_SHA256"),
            "' https://static.cloudflareinsights.com/beacon.min.js \
             https://static.cloudflareinsights.com/beacon.min.js/; \
             connect-src 'self' https://cloudflareinsights.com/cdn-cgi/rum; \
             object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
        ),
    )?;
    Ok(response)
}

pub async fn serve(mut req: Request, env: &Env, context: &worker::Context) -> Result<Response> {
    let url = req.url()?;
    if !access::host_allowed(env, &url) {
        return failure("Host is not allowed", 421);
    }
    let Some(access) = access::authorize(&req, env, &url).await else {
        return failure("Cloudflare Access authorization required", 401);
    };
    let mount = base_path(env)?;
    let base = mounted_base(url.path(), &mount);
    if !base.is_empty() && url.path() == base && req.method() == Method::Get {
        let mut response = Response::empty()?.with_status(308);
        response
            .headers_mut()
            .set("location", &format!("{base}/"))?;
        return Ok(response);
    }
    let path = &url.path()[base.len()..];
    if path.contains("//") {
        return failure("Unknown route", 404);
    }
    let path = path.trim_end_matches('/');
    if req.method() == Method::Get {
        match path {
            "" => {
                if let Some(login_id) = access.login_id() {
                    context.wait_until(observability::capture(
                        crate::notifications::events::record_login(
                            env.clone(),
                            login_id.to_owned(),
                        ),
                    ));
                }
                return dashboard(&req, env);
            }
            path => {
                if let Some((asset, cache_control)) = ui_assets::route(path) {
                    return dashboard_asset(&req, env, asset, cache_control).await;
                }
            }
        }
    }
    if path != "/api" && !path.starts_with("/api/") {
        return failure("Unknown route", 404);
    }
    let mut params: Params = url.query_pairs().into_owned().collect();
    let incoming = req.headers().get("x-api-key")?;
    let upload_form = if path == "/api" && req.method() == Method::Post {
        match submission_form(&mut req, &mut params, incoming.is_some()).await {
            Ok(form) => form,
            Err(_) => return failure("Invalid or oversized submission form", 400),
        }
    } else {
        None
    };
    if path == "/api" {
        match (arg(&params, "mode"), arg(&params, "name")) {
            ("queue" | "history", "") => meter::route_action("list"),
            ("history", "delete") => meter::route_action("delete"),
            ("queue" | "history", _) => meter::route_action("other"),
            ("addfile", _) => meter::route_action("upload"),
            _ => {}
        }
    }
    let started = worker::Date::now().as_millis();
    let supplied = incoming.as_deref().or_else(|| {
        (path == "/api")
            .then(|| {
                params
                    .get("apikey")
                    .or_else(|| params.get("nzbkey"))
                    .map(String::as_str)
            })
            .flatten()
    });
    let invalid_key = || {
        context.wait_until(observability::capture(diagnostics::record(
            env.clone(),
            diagnostics::Activity::Auth,
            401,
            started,
        )));
        failure("API key required or invalid", 401)
    };
    if supplied.is_none_or(str::is_empty) && !(path == "/api" && arg(&params, "mode") == "auth") {
        return invalid_key();
    }
    let db = Db::new(env)?;
    let method = req.method();
    let upload = path == "/api" && method == Method::Post && arg(&params, "mode") == "addfile";
    let media_client = method == Method::Get && path == "/api/media-client";
    let role = access.role();
    let required = permissions::required(method.clone(), path, &params);
    let page_read = match (
        path,
        &method,
        arg(&params, "mode"),
        arg(&params, "name"),
        supplied,
    ) {
        ("/api", Method::Get | Method::Post, mode @ ("queue" | "history"), "", Some(key))
            if permissions::permits(role, Credential::Full, required) && key.len() <= 1024 =>
        {
            JobQuery::parse(&params, 500)
                .ok()
                .map(|query| (key, query, mode == "history"))
        }
        _ => None,
    };
    let mut page_snapshot = None;
    let (keys, sealed) = if upload || media_client {
        route_io(Binding::D1, Keys::load_with_settings(env, &db)).await?
    } else if let Some((key, query, history)) = page_read {
        let gate = QueueReadGate::new(env, key);
        let result = async {
            let statements = query.page_statements(&db, history, Some(&gate))?;
            route_io(Binding::D1, Keys::load_with_page(env, &db, statements)).await
        }
        .await;
        match result {
            Ok((keys, results)) => {
                page_snapshot = Some((query, history, results));
                (keys, None)
            }
            Err(_) => (route_io(Binding::D1, Keys::load(env, &db)).await?, None),
        }
    } else {
        (route_io(Binding::D1, Keys::load(env, &db)).await?, None)
    };
    let credential = supplied.and_then(|key| keys.identify(key));
    let xml_mode = (path == "/api" && arg(&params, "output").eq_ignore_ascii_case("xml"))
        .then(|| arg(&params, "mode").to_owned());

    if path == "/api"
        && arg(&params, "mode") == "auth"
        && matches!(method, Method::Get | Method::Post)
    {
        if supplied.is_some() && credential.is_none() {
            return invalid_key();
        }
        let reply = keys.discovery(credential, role)?;
        return match xml_mode {
            Some(mode) => crate::client_xml::encode(reply, &mode).await,
            None => Ok(reply),
        };
    }
    let Some(credential) = credential else {
        return invalid_key();
    };
    if !permissions::permits(role, credential, required) {
        return failure("Credential or Access role does not allow this action", 403);
    }
    if path == "/api/admin/egress-probe" {
        return match method {
            Method::Get => crate::outbound::probe_egress(env).await,
            _ => failure("Unsupported method", 405),
        };
    }
    let entry = if let Some(action) = permissions::audit_action(method.clone(), path, &params) {
        Some(
            route_io(
                Binding::D1,
                audit::Entry::start(env, &db, access.actor(), action),
            )
            .await?,
        )
    } else {
        None
    };
    let activity = diagnostics::Activity::classify(method.clone(), path);
    let result = if let Some(scope) = permissions::credential_scope(path, &params) {
        match method {
            Method::Post => keys.rotate(&db, scope).await,
            Method::Delete if path != "/api" => keys.reset(&db, scope).await,
            _ => failure("Unsupported method", 405),
        }
    } else if upload {
        ingest(
            req,
            env,
            params,
            false,
            Some(UploadContext {
                context,
                sealed,
                form: upload_form,
            }),
        )
        .await
    } else if media_client {
        media_client_mapping(env, base, sealed)
    } else if let Some((query, history, results)) = page_snapshot {
        if history {
            Db::history_page_from_results(results)
                .and_then(|page| history_response(env, &params, page))
        } else {
            Db::queue_page_from_results(results, query.filters.has_conditions())
                .and_then(|page| queue_response(env, &query, page))
        }
    } else if path == "/api" {
        compatible(req, env, context, params).await
    } else {
        let can_delete_completed_output =
            permissions::permits(role, credential, crate::access::Role::Admin);
        native(req, env, path, access, can_delete_completed_output).await
    };
    let result = match (result, xml_mode) {
        (Ok(response), Some(mode)) => crate::client_xml::encode(response, &mode).await,
        (result, _) => result,
    };
    let status = result.as_ref().map_or(503, Response::status_code);
    context.wait_until(observability::capture(diagnostics::record(
        env.clone(),
        activity,
        status,
        started,
    )));
    if let Some(entry) = entry {
        if route_io(Binding::D1, entry.finish(env, &db, status))
            .await
            .is_err()
        {
            observability::note("audit_outcome_failed");
        }
    }
    result
}

pub fn route_label(env: &Env, req: &Request) -> String {
    let Ok(url) = req.url() else {
        return "unknown".into();
    };
    let mount = base_path(env).unwrap_or_default();
    let path = &url.path()[mounted_base(url.path(), &mount).len()..];
    let mode = matches!(path, "/api" | "/api/")
        .then(|| url.query_pairs().filter(|(key, _)| key == "mode").last())
        .flatten()
        .map(|(_, mode)| mode.into_owned());
    crate::receipts::route_label(path, mode.as_deref())
}

fn mounted_base<'a>(path: &str, mount: &'a str) -> &'a str {
    match path.strip_prefix(mount) {
        Some(path) if path.is_empty() || path.starts_with('/') => mount,
        _ => "",
    }
}

fn base_path(env: &Env) -> Result<String> {
    let path = env
        .var("APP_BASE_PATH")
        .ok()
        .map_or_else(String::new, |value| value.to_string());
    if path.is_empty() || path == "/" {
        return Ok(String::new());
    }
    if path.len() > 120
        || !path.strip_prefix('/').is_some_and(|tail| {
            !matches!(
                tail.split('/').next(),
                Some("api" | "cdn-cgi" | "translations")
            ) && tail.split('/').all(|segment| {
                !segment.is_empty()
                    && segment
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            })
        })
    {
        return Err(error("Invalid APP_BASE_PATH"));
    }
    Ok(path)
}

fn dashboard(req: &Request, env: &Env) -> Result<Response> {
    let app_name = escape(&brand(env));
    let rum_token = rum_token(env);
    let etag = ui_assets::etag(&app_name, rum_token.as_deref());
    let if_none_match = req.headers().get("if-none-match")?;
    let mut response = if ui_assets::not_modified(if_none_match.as_deref(), &etag) {
        Response::empty()?.with_status(304)
    } else {
        Response::from_html(ui_assets::render(&app_name, rum_token.as_deref()))?
    };
    let headers = response.headers_mut();
    headers.set(
        "content-security-policy",
        ui_assets::CONTENT_SECURITY_POLICY,
    )?;
    headers.set("etag", &etag)?;
    headers.set("cache-control", ui_assets::REVALIDATE)?;
    Ok(response)
}

async fn dashboard_asset(
    req: &Request,
    env: &Env,
    asset: ui_assets::Asset,
    cache_control: &str,
) -> Result<Response> {
    let cacheable = cache_control != ui_assets::UNCACHEABLE;
    let etag = format!("\"{}\"", asset.fingerprint());
    let if_none_match = req.headers().get("if-none-match")?;
    let mut response = if cacheable && ui_assets::not_modified(if_none_match.as_deref(), &etag) {
        Response::empty()?.with_status(304)
    } else if let (Ok(assets), Some(source)) = (env.service("UI_ASSETS"), asset.source_url()) {
        // The binding addresses this version's files and uses Cloudflare's static asset cache.
        match assets.fetch(source, None).await {
            Ok(response) if response.status_code() == 200 => {
                let mut asset_response = Response::from_body(response.body().clone())?;
                for name in ["content-encoding", "cf-cache-status"] {
                    if let Some(value) = response.headers().get(name)? {
                        asset_response.headers_mut().set(name, &value)?;
                    }
                }
                asset_response
            }
            _ => {
                worker::console_warn!("Dashboard asset binding failed, serving embedded asset");
                Response::ok(asset.body())?
            }
        }
    } else {
        Response::ok(asset.body())?
    };
    let headers = response.headers_mut();
    headers.set("content-type", asset.content_type())?;
    headers.set("cache-control", cache_control)?;
    if cacheable {
        headers.set("etag", &etag)?;
    }
    Ok(response)
}

pub(crate) fn arg<'a>(params: &'a Params, key: &str) -> &'a str {
    params.get(key).map_or("", String::as_str)
}

async fn compatible(
    req: Request,
    env: &Env,
    context: &Context,
    params: Params,
) -> Result<Response> {
    if !matches!(req.method(), Method::Get | Method::Post) {
        return failure("Unsupported method", 405);
    }
    let mode = arg(&params, "mode");
    let db = Db::new(env)?;
    match (mode, arg(&params, "name")) {
        ("translate", _) => crate::locale::translate(env, &db, &params).await,
        ("version", _) => Response::from_json(&json!({"version": CLIENT_VERSION})),
        ("server_stats", _) => {
            crate::provider_usage::stats(&db, &config::current(env, &db).await?).await
        }
        (mode @ ("reset_quota" | "disconnect"), _) => {
            let selector = first_arg(&params, &["value", "host", "server"]);
            let port = match arg(&params, "port") {
                "" => None,
                value => match value.parse::<u16>() {
                    Ok(port) if port != 0 => Some(port),
                    _ => return failure("Invalid server port", 400),
                },
            };
            if selector.is_empty() && port.is_some() {
                return failure("Choose a saved server for this port", 400);
            }
            if mode == "reset_quota" && selector.is_empty() {
                return crate::scheduler::reset_quota(env, &db).await;
            }
            if mode == "disconnect" && selector.is_empty() {
                let settings = config::current(env, &db).await?;
                for server in &settings.servers {
                    let result =
                        download::provider_command(env, server, ProviderAction::Disconnect).await?;
                    if result.status_code() != 200 {
                        return Ok(result);
                    }
                }
                return success();
            }
            if mode == "disconnect" {
                provider_action(env, &db, selector, port, ProviderAction::Disconnect, true).await
            } else {
                reset_provider_usage(env, &db, selector, port, true, true).await
            }
        }
        ("rss_now", _) => {
            coordinator::command(env, Command::PollFeeds).await?;
            success()
        }
        ("nzbsearch", "" | "caps" | "download") | ("config", "test_indexer") => {
            crate::indexers::compatible(env, &db, &params).await
        }
        (mode @ ("test_email" | "test_prowl" | "test_pushover" | "test_pushbullet"), _) => {
            crate::notifications::events::compatibility_test(env, &db, &params, &mode[5..]).await
        }
        ("config", "create_backup") => crate::admin::backup(&db, true).await,
        ("warnings", "" | "show" | "clear") => {
            crate::admin::compatible_warnings(env, &db, arg(&params, "name") == "clear").await
        }
        ("addurl", _) => ingest(req, env, params, true, None).await,
        ("get_files", _) => crate::queue_files::list(env, &db, &params).await,
        ("move_nzf_bulk", _) => crate::queue_files::edit(env, &db, &params, false).await,
        ("queue", "delete_nzf") => crate::queue_files::edit(env, &db, &params, true).await,
        ("change_cat", _) => {
            let category = normalized_category(first_arg(&params, &["value2", "cat"]));
            if !config::valid_category(category) {
                return failure("Invalid category", 400);
            }
            mutate(
                env,
                first_arg(&params, &["value", "nzo_ids", "nzo_id"]),
                JobChange::Category {
                    category: category.into(),
                },
            )
            .await
        }
        ("queue", "priority") => {
            let Ok(priority @ -2..=3) = first_arg(&params, &["value2", "priority"]).parse() else {
                return failure("Invalid priority", 400);
            };
            let Some(ids) = job_ids(arg(&params, "value")) else {
                return failure("Invalid job ID", 400);
            };
            let coordinator::PriorityResult { ids, position } =
                match coordinator::priority_batch(env, &ids, priority).await? {
                    Some(result) => result,
                    None => {
                        let ids = handle_job_ids(env, ids, |id| Command::Priority { id, priority })
                            .await?;
                        let position = match ids.first() {
                            Some(id) => db.queue_position(id).await?,
                            None => None,
                        };
                        coordinator::PriorityResult { ids, position }
                    }
                };
            if ids.is_empty() {
                return failure("Job is unavailable for this operation", 409);
            }
            Response::from_json(&json!({"status": true, "nzo_ids": ids, "position": position}))
        }
        ("queue", "rename") => {
            let name = clean_name(first_arg(&params, &["value2", "nzbname"]));
            if name.is_empty() {
                return failure("Invalid job name", 400);
            }
            let id = first_arg(&params, &["value", "nzo_id"]);
            if !valid_id(id) {
                return failure("Invalid job ID", 400);
            }
            let password = params.get("value3").or_else(|| params.get("password"));
            let sealed_password = match password {
                Some(password) if !valid_password(password) => {
                    return failure("Invalid archive password", 400)
                }
                Some(password) if !password.is_empty() => {
                    Some(config::seal(env, password.as_bytes(), id.as_bytes())?)
                }
                _ => None,
            };
            edit(env, id, |id| Command::Rename {
                id,
                name,
                update_password: password.is_some(),
                sealed_password,
            })
            .await
        }
        ("queue", "switch") | ("switch", _) => {
            let target = arg(&params, "value2");
            let position = target.parse::<u32>().ok();
            if position.is_none() && !valid_id(target) {
                return failure("Invalid destination job ID or queue position", 400);
            }
            let id = first_arg(&params, &["value", "nzo_id"]);
            if !valid_id(id) {
                return failure("Invalid job ID", 400);
            }
            if !coordinator::command(
                env,
                Command::Move {
                    id: id.into(),
                    target: target.into(),
                    position,
                },
            )
            .await?
            {
                return failure("Job is unavailable for this operation", 409);
            }
            Response::from_json(&json!({"status": true, "position": db.queue_position(id).await?}))
        }
        ("queue", "sort") => {
            let mut params = params;
            if let Some(value) = params.remove("value") {
                params.entry("sort".into()).or_insert(value);
            }
            if let Some(value) = params.remove("value2") {
                params.entry("direction".into()).or_insert(value);
            }
            let query = match JobQuery::parse(&params, 500) {
                Ok(query) => query,
                Err(message) => return failure(message, 400),
            };
            coordinator::command(
                env,
                Command::Sort {
                    sort: query.sort,
                    descending: query.descending,
                },
            )
            .await?;
            success()
        }
        ("change_opts", _) => {
            let Ok(level @ 0..=3) = first_arg(&params, &["value2", "pp"]).parse() else {
                return failure("Invalid post-processing level", 400);
            };
            edit(env, first_arg(&params, &["value", "nzo_id"]), |id| {
                Command::Processing { id, level }
            })
            .await
        }
        ("retry_all", _) => retry_all(env, &db, &params).await,
        ("retry" | "restart", _) if is_replacement(&req)? => {
            replace_index(req, env, &db, params).await
        }
        ("retry" | "restart", _) => {
            let id = first_arg(&params, &["value", "nzo_id", "name"]);
            retry(env, id, arg(&params, "password")).await
        }
        ("eval_sort", _) => {
            let settings = config::current(env, &db).await?;
            let sample = first_arg(&params, &["value", "nzbname", "name"]);
            sort_preview(
                &settings,
                &settings.output,
                sample,
                arg(&params, "cat"),
                arg(&params, "filename"),
                0,
            )
        }
        ("get_scripts", _) => Response::from_json(&json!({"scripts": []})),
        ("config", command @ ("set_speedlimit" | "speedlimit")) => {
            set_speedlimit(env, &db, &params, command == "speedlimit").await
        }
        ("config", "test_server") | ("status", "unblock_server") => {
            let action = if mode == "config" {
                ProviderAction::Test { message_id: None }
            } else {
                ProviderAction::Unblock
            };
            let selector = first_arg(&params, &["value", "host", "server"]);
            let port = match arg(&params, "port") {
                "" => None,
                port => match port.parse::<u16>() {
                    Ok(port) if port != 0 => Some(port),
                    _ => return failure("Invalid server port", 400),
                },
            };
            provider_action(env, &db, selector, port, action, true).await
        }
        (mode @ ("pause_pp" | "resume_pp"), _) => {
            crate::admin::post_processing_pause(env, &db, mode == "pause_pp").await
        }
        ("cancel_pp", _) => {
            edit(env, first_arg(&params, &["value", "nzo_id"]), |id| {
                Command::CancelProcessing { id }
            })
            .await
        }
        ("speedlimit", _) => set_speedlimit(env, &db, &params, false).await,
        ("config", "set_pause") => {
            timed_pause(env, first_arg(&params, &["value", "minutes"])).await
        }
        ("queue", "purge") | ("history", "purge") => purge(env, &params, mode == "history").await,
        ("queue", "delete") => delete_queue(env, &db, &params).await,
        ("history", "delete") => delete_history(env, &db, context, req.method(), &params).await,
        ("history", "archive") => mutate(env, arg(&params, "value"), JobChange::Archive).await,
        ("history", "restore") => {
            let value = arg(&params, "value");
            match handle_jobs(env, value, JobChange::Restore).await? {
                Some(ids) if !ids.is_empty() => {
                    Response::from_json(&json!({"status": true, "nzo_ids": ids}))
                }
                Some(_) => failure(
                    "Job cannot be restored. Failed jobs need a retained NZB.",
                    409,
                ),
                None => failure("Invalid job ID", 400),
            }
        }
        ("history", "mark_as_completed") => {
            mutate(env, arg(&params, "value"), JobChange::MarkCompleted).await
        }
        ("queue", name @ ("pause" | "resume")) => {
            mutate(
                env,
                arg(&params, "value"),
                JobChange::Pause {
                    paused: name == "pause",
                },
            )
            .await
        }
        (mode @ ("pause" | "resume"), _) => {
            let value = arg(&params, "value");
            if !value.is_empty() {
                return mutate(
                    env,
                    value,
                    JobChange::Pause {
                        paused: mode == "pause",
                    },
                )
                .await;
            }
            if mode == "pause" && !arg(&params, "minutes").is_empty() {
                return timed_pause(env, arg(&params, "minutes")).await;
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
        ("status", "orphans") if req.method() == Method::Get => {
            crate::orphans::list(env, &db, &params).await
        }
        ("status", "orphans") => failure("Unsupported method", 405),
        (
            "status",
            action @ ("delete_orphan" | "delete_all_orphan" | "add_orphan" | "add_all_orphan"),
        ) => crate::orphans::change(env, req.method(), action, &params).await,
        ("status" | "fullstatus", _) => compatible_status(env, &db).await,
        ("get_cats", _) => {
            let settings = config::current(env, &db).await?;
            let categories = categories(&settings);
            Response::from_json(&json!({"categories": categories}))
        }
        ("get_config", _) => crate::client_config::get(env, &db, &params).await,
        ("set_config" | "set_config_default" | "del_config", _) => {
            crate::client_config::edit(env, &db, &params).await
        }
        ("showlog", _) => diagnostics::export(&db, arg(&params, "name") == "download").await,
        _ => failure("Unsupported API mode", 400),
    }
}

fn categories(settings: &Settings) -> Vec<String> {
    let mut categories = vec!["*".into()];
    for category in &settings.categories {
        if category != "default" && !categories.contains(category) {
            categories.push(category.clone());
        }
    }
    categories
}

pub(crate) fn client_categories(settings: &Settings) -> Vec<Value> {
    categories(settings)
        .iter()
        .map(|category| {
            let key = normalized_category(category);
            let rule = settings.category_rules.get(key);
            json!({
                "name": category, "dir": settings.category_directory(key),
                "newzbin": rule.map(|rule| rule.aliases.join(",")).unwrap_or_default(),
                "priority": rule.map_or(0, |rule| rule.priority),
                "pp": settings.category_processing(key).to_string(), "script": "None"
            })
        })
        .collect()
}

fn media_client_mapping(env: &Env, base: &str, sealed: Option<String>) -> Result<Response> {
    let settings = config::decode(env, sealed)?;
    Response::from_json(&json!({
        "api_path": format!("{base}/api"), "completed_path": settings.completed_path,
        "categories": client_categories(&settings),
    }))
}

async fn native(
    mut request: Request,
    env: &Env,
    path: &str,
    access: Access,
    can_delete_completed_output: bool,
) -> Result<Response> {
    let db = Db::new(env)?;
    match (request.method(), path) {
        (Method::Get, "/api/diagnostics" | "/api/diagnostics/export") => {
            diagnostics::export(&db, path.ends_with("/export")).await
        }
        (Method::Get, "/api/release") => diagnostics::release(env),
        (Method::Post, "/api/submit") => {
            let params = request.url()?.query_pairs().into_owned().collect();
            ingest(request, env, params, false, None).await
        }
        (Method::Get, "/api/benchmarks") => benchmarks::live(env, &db).await,
        (Method::Get, "/api/server-stats") => {
            Response::from_json(&json!({"servers": db.server_stats().await?}))
        }
        (Method::Post, "/api/admin/quota/reset") => crate::scheduler::reset_quota(env, &db).await,
        (Method::Post, "/api/server-stats/reset") => {
            #[derive(Deserialize)]
            struct Reset {
                host: String,
                port: u16,
                #[serde(default)]
                quota: bool,
            }
            let bytes = bounded(request.stream()?, 1024).await?;
            let Ok(reset) = serde_json::from_slice::<Reset>(&bytes) else {
                return failure("Provide a saved server and transfer counter to reset", 400);
            };
            reset_provider_usage(env, &db, &reset.host, Some(reset.port), false, reset.quota).await
        }
        (Method::Post, "/api/servers/control") => {
            #[derive(Deserialize)]
            struct Control {
                host: String,
                port: u16,
                #[serde(flatten)]
                action: ProviderAction,
            }
            let Ok(bytes) = bounded(request.stream()?, 1024).await else {
                return failure("Server control exceeds the size limit", 413);
            };
            let Ok(control) = serde_json::from_slice::<Control>(&bytes) else {
                return failure("Provide a saved server endpoint and an action", 400);
            };
            provider_action(
                env,
                &db,
                &control.host,
                Some(control.port),
                control.action,
                false,
            )
            .await
        }
        (Method::Post, "/api/benchmarks/run") => benchmarks::run(env, &db).await,
        (Method::Get, "/api/settings") => {
            let sealed = config::sealed_current(&db).await?;
            let revision = settings_revision(sealed.as_deref());
            let mut response =
                Response::from_json(&config::decode(env, sealed)?.without_secrets())?;
            response
                .headers_mut()
                .set("x-settings-revision", &revision)?;
            Ok(response)
        }
        (Method::Put, "/api/settings/dashboard") => {
            let Ok(bytes) = bounded(request.stream()?, 4096).await else {
                return failure("Dashboard preferences exceed the size limit", 413);
            };
            let Ok(mut fields) = serde_json::from_slice::<serde_json::Map<String, Value>>(&bytes)
            else {
                return failure("Invalid dashboard preferences", 400);
            };
            let language = match fields.remove("language") {
                Some(value) => {
                    let Ok(language) = serde_json::from_value::<crate::locale::Language>(value)
                    else {
                        return failure("Choose a supported language: en or es", 400);
                    };
                    Some(language)
                }
                None => None,
            };
            let Ok(preferences) =
                serde_json::from_value::<DashboardPreferences>(Value::Object(fields))
            else {
                return failure("Invalid dashboard preferences", 400);
            };
            if !(2..=120).contains(&preferences.refresh_seconds) {
                return failure("Dashboard refresh must be between 2 and 120 seconds", 400);
            }
            let sealed = config::sealed_current(&db).await?;
            if request.headers().get("x-settings-revision")?.as_deref()
                != Some(settings_revision(sealed.as_deref()).as_str())
            {
                return failure(
                    "Settings changed. Reload them before saving preferences.",
                    412,
                );
            }
            let mut settings = config::decode(env, sealed.clone())?;
            if let Some(language) = language {
                settings.interface_language = language;
            }
            settings.dashboard = preferences;
            crate::admin::save(
                env,
                &db,
                sealed.as_deref(),
                &settings,
                crate::admin::SettingsChange::DisplayOnly,
            )
            .await
        }
        (Method::Put, "/api/settings") => {
            let Ok(bytes) = bounded(request.stream()?, 48 * 1024).await else {
                return failure("Settings exceed the size limit", 413);
            };
            let Ok(fields) = serde_json::from_slice::<Value>(&bytes) else {
                return failure("Invalid settings", 400);
            };
            let Ok(mut settings) = Settings::deserialize(&fields) else {
                return failure("Invalid settings", 400);
            };
            let sealed = config::sealed_current(&db).await?;
            if request
                .headers()
                .get("x-settings-revision")?
                .is_some_and(|revision| revision != settings_revision(sealed.as_deref()))
            {
                return failure("Settings changed. Reload them before saving.", 412);
            }
            let previous = config::decode(env, sealed.clone())?;
            if fields.get("dashboard").is_none() {
                settings.dashboard.clone_from(&previous.dashboard);
            }
            if fields.get("interface_language").is_none() {
                settings.interface_language = previous.interface_language;
            }
            if fields.get("download").is_none() {
                settings.download.clone_from(&previous.download);
            } else if fields["download"].get("parallel_peers").is_none() {
                settings.download.parallel_peers = previous.download.parallel_peers;
            }
            if fields.get("selftest_host").is_none() {
                settings.selftest_host.clone_from(&previous.selftest_host);
            }
            if fields.get("outbound_proxy").is_none() {
                settings.outbound_proxy.clone_from(&previous.outbound_proxy);
            }
            if fields.get("propagation_delay_seconds").is_none() {
                settings.propagation_delay_seconds = previous.propagation_delay_seconds;
            }
            if fields.get("max_job_bytes").is_none() {
                settings.max_job_bytes = previous.max_job_bytes;
            }
            if fields.get("reject_duplicate_names").is_none() {
                settings.reject_duplicate_names = previous.reject_duplicate_names;
            }
            if fields.get("backup_duplicate_indexes").is_none() {
                settings.backup_duplicate_indexes = previous.backup_duplicate_indexes;
            }
            if fields.get("media_duplicates").is_none() {
                settings.media_duplicates = previous.media_duplicates;
            }
            if fields.get("allow_incomplete_nzb").is_none() {
                settings.allow_incomplete_nzb = previous.allow_incomplete_nzb;
            }
            if fields.get("queue_arrival_sort").is_none() {
                settings.queue_arrival_sort = previous.queue_arrival_sort;
            }
            if fields.get("queue_arrival_descending").is_none() {
                settings.queue_arrival_descending = previous.queue_arrival_descending;
            }
            if fields.get("queue_top_only").is_none() {
                settings.queue_top_only = previous.queue_top_only;
            }
            if fields.get("history_max_entries").is_none() {
                settings.history_max_entries = previous.history_max_entries;
            }
            if fields.get("retain_completed_nzbs").is_none() {
                settings.retain_completed_nzbs = previous.retain_completed_nzbs;
            }
            for (category, rule) in &mut settings.category_rules {
                if fields["category_rules"][category].get("aliases").is_none() {
                    if let Some(previous) = previous.category_rules.get(category) {
                        rule.aliases.clone_from(&previous.aliases);
                    }
                }
                if fields["category_rules"][category]
                    .get("post_processing")
                    .is_none()
                {
                    rule.post_processing = previous
                        .category_rules
                        .get(category)
                        .and_then(|previous| previous.post_processing);
                }
            }
            if fields.get("global_bytes_per_second").is_none() {
                settings.global_bytes_per_second = previous.global_bytes_per_second;
            }
            if fields.get("bandwidth_schedules").is_none() {
                settings
                    .bandwidth_schedules
                    .clone_from(&previous.bandwidth_schedules);
            }
            if fields.get("output").is_none() {
                settings.output.clone_from(&previous.output);
            } else {
                let output = &fields["output"];
                if output.get("fast_fail").is_none() {
                    settings.output.fast_fail = previous.output.fast_fail;
                }
                if output.get("retain_failed_output").is_none() {
                    settings.output.retain_failed_output = previous.output.retain_failed_output;
                }
                if output.get("quick_verify").is_none() {
                    settings.output.quick_verify = previous.output.quick_verify;
                }
                if output.get("quick_verify_ignored_extensions").is_none() {
                    settings
                        .output
                        .quick_verify_ignored_extensions
                        .clone_from(&previous.output.quick_verify_ignored_extensions);
                }
                if output.get("verify_extracted_parity").is_none() {
                    settings.output.verify_extracted_parity =
                        previous.output.verify_extracted_parity;
                }
                if output.get("direct_unpack_concurrency").is_none() {
                    settings.output.direct_unpack_concurrency =
                        previous.output.direct_unpack_concurrency;
                }
                if output.get("pause_download_during_processing").is_none() {
                    settings.output.pause_download_during_processing =
                        previous.output.pause_download_during_processing;
                }
                if output.get("resubmit_nzb_only").is_none() {
                    settings.output.resubmit_nzb_only = previous.output.resubmit_nzb_only;
                }
            }
            if fields.get("scheduled_actions").is_none() {
                settings
                    .scheduled_actions
                    .clone_from(&previous.scheduled_actions);
            }
            if fields.get("monthly_quota_bytes").is_none() {
                settings.monthly_quota_bytes = previous.monthly_quota_bytes;
            }
            if fields.get("quota_period").is_none() {
                settings.quota_period = previous.quota_period;
            }
            if fields.get("quota_rollover_day").is_none() {
                settings.quota_rollover_day = previous.quota_rollover_day;
            }
            if fields.get("alerts").is_none() {
                settings.alerts.clone_from(&previous.alerts);
            }
            if fields.get("feed_poll_minutes").is_none() {
                settings.feed_poll_minutes = previous.feed_poll_minutes;
            }
            if fields.get("enable_nzbsearch").is_none() {
                settings.enable_nzbsearch = previous.enable_nzbsearch;
            }
            if fields.get("inbox").is_none() {
                settings.inbox.clone_from(&previous.inbox);
            }
            if fields.get("log_level").is_none() {
                settings.log_level = previous.log_level;
            }
            if fields.get("api_logging").is_none() {
                settings.api_logging = previous.api_logging;
            }
            if fields.get("api_warnings").is_none() {
                settings.api_warnings = previous.api_warnings;
            }
            if fields.get("helpful_warnings").is_none() {
                settings.helpful_warnings = previous.helpful_warnings;
            }
            if fields.get("notifications").is_none() {
                settings.notifications.clone_from(&previous.notifications);
            }
            if fields.get("indexers").is_none() {
                settings.indexers.clone_from(&previous.indexers);
            }
            if let Some(servers) = fields.get("servers").and_then(Value::as_array) {
                for (server, fields) in settings.servers.iter_mut().zip(servers) {
                    if fields.get("enabled").is_none() {
                        server.enabled = previous.server_enabled(server);
                    }
                    let host = server.host_key();
                    if let Some(old) = previous
                        .servers
                        .iter()
                        .find(|old| old.host_key() == host && old.port == server.port)
                    {
                        if fields.get("display_name").is_none() {
                            server.display_name.clone_from(&old.display_name);
                        }
                        if fields.get("notes").is_none() {
                            server.notes.clone_from(&old.notes);
                        }
                        if fields.get("policy").is_none() {
                            server.policy = old.policy.clone();
                        } else {
                            let policy = &fields["policy"];
                            if policy.get("disable_penalties").is_none() {
                                server.policy.disable_penalties = old.policy.disable_penalties;
                            }
                            if policy.get("quota_bytes").is_none() {
                                server.policy.quota_bytes = old.policy.quota_bytes;
                            }
                            if policy.get("quota_starting_bytes").is_none() {
                                server.policy.quota_starting_bytes =
                                    old.policy.quota_starting_bytes;
                            }
                            if policy.get("tls").is_none() {
                                server.policy.tls = old.policy.tls;
                            }
                            if policy.get("reuse_connections").is_none() {
                                server.policy.reuse_connections = old.policy.reuse_connections;
                            }
                        }
                    }
                }
            }
            if let Some(feeds) = fields.get("feeds").and_then(Value::as_array) {
                for (feed, fields) in settings.feeds.iter_mut().zip(feeds) {
                    if let Some(old) = previous.feeds.iter().find(|old| old.name == feed.name) {
                        if fields.get("enabled").is_none() {
                            feed.enabled = old.enabled;
                        }
                        if fields.get("category").is_none() {
                            feed.category.clone_from(&old.category);
                        }
                        if fields.get("priority").is_none() {
                            feed.priority = old.priority;
                        }
                        if fields.get("post_processing").is_none() {
                            feed.post_processing = old.post_processing;
                        }
                        if fields.get("alternate_urls").is_none() {
                            feed.alternate_urls.clone_from(&old.alternate_urls);
                        }
                        if fields.get("fetch_duplicates").is_none() {
                            feed.fetch_duplicates = old.fetch_duplicates;
                        }
                        if fields.get("title_cleanup").is_none() {
                            feed.title_cleanup.clone_from(&old.title_cleanup);
                        }
                        if fields.get("prefer_filename").is_none() {
                            feed.prefer_filename = old.prefer_filename;
                        }
                    }
                }
            }
            if let Some(webhooks) = fields.get("webhooks").and_then(Value::as_array) {
                for (hook, fields) in settings.webhooks.iter_mut().zip(webhooks) {
                    if let Some(old) = previous.webhooks.iter().find(|old| old.name == hook.name) {
                        if fields.get("enabled").is_none() {
                            hook.enabled = old.enabled;
                        }
                        if fields.get("categories").is_none() {
                            hook.categories.clone_from(&old.categories);
                        }
                    }
                }
            }
            settings.reuse_secrets(&previous);
            if let Err(message) = settings.validate() {
                return failure(message, 400);
            }
            crate::admin::save(
                env,
                &db,
                sealed.as_deref(),
                &settings,
                crate::admin::SettingsChange::edit(&settings, previous),
            )
            .await
        }
        (Method::Post, "/api/categories/rename") => {
            #[derive(Deserialize)]
            struct Rename {
                from: String,
                to: String,
            }
            let Ok(body) = bounded(request.stream()?, 4096).await else {
                return failure("Category rename request exceeds the size limit", 413);
            };
            let Ok(rename) = serde_json::from_slice::<Rename>(&body) else {
                return failure("Provide an existing category and a new name", 400);
            };
            let sealed = config::sealed_current(&db).await?;
            if request
                .headers()
                .get("x-settings-revision")?
                .is_some_and(|revision| revision != settings_revision(sealed.as_deref()))
            {
                return failure("Settings changed. Reload them before renaming.", 412);
            }
            let mut settings = config::decode(env, sealed.clone())?;
            if !settings.rename_category(&rename.from, &rename.to) {
                return failure("Choose an existing category and a unique new name", 400);
            }
            if let Err(message) = settings.validate() {
                return failure(message, 400);
            }
            crate::admin::save(
                env,
                &db,
                sealed.as_deref(),
                &settings,
                crate::admin::SettingsChange::RenameCategory(&rename.from, &rename.to),
            )
            .await
        }
        (Method::Get, "/api/warnings") => crate::admin::warnings(env, &db).await,
        (Method::Post, "/api/jobs/retry") => {
            #[derive(Deserialize)]
            struct Retry {
                id: String,
                password: String,
            }
            let Ok(body) = bounded(request.stream()?, 4096).await else {
                return failure("Retry request exceeds the size limit", 413);
            };
            let Ok(retry_job) = serde_json::from_slice::<Retry>(&body) else {
                return failure("Enter a job ID and archive password", 400);
            };
            if retry_job.password.is_empty() {
                return failure("Enter an archive password", 400);
            }
            retry(env, &retry_job.id, &retry_job.password).await
        }
        (Method::Post, "/api/output/preview") => {
            #[derive(Deserialize)]
            struct Preview {
                title: String,
                category: String,
                filename: String,
                bytes: u64,
                output: output::Policy,
            }
            let Ok(body) = bounded(request.stream()?, 48 * 1024).await else {
                return failure("Preview exceeds the size limit", 413);
            };
            let Ok(preview) = serde_json::from_slice::<Preview>(&body) else {
                return failure("Invalid output preview", 400);
            };
            if let Err(message) = preview.output.validate() {
                return failure(message, 400);
            }
            let settings = config::current(env, &db).await?;
            sort_preview(
                &settings,
                &preview.output,
                &preview.title,
                &preview.category,
                &preview.filename,
                preview.bytes,
            )
        }
        (Method::Delete, "/api/warnings") => crate::admin::dismiss_warning(request, env, &db).await,
        (Method::Post, "/api/feeds/poll") => {
            coordinator::command(env, Command::PollFeeds).await?;
            success()
        }
        (Method::Post, "/api/inbox/scan") => {
            if config::current(env, &db).await?.inbox.is_none() {
                return failure("Enable the managed inbox before scanning", 409);
            }
            coordinator::command(env, Command::ScanInbox).await?;
            success()
        }
        (Method::Post, "/api/feeds/preview" | "/api/feeds/grab" | "/api/feeds/activity")
        | (Method::Delete, "/api/feeds/activity") => {
            integrations::serve_feed(request, env, &db, path).await
        }
        (Method::Post, "/api/indexers/caps" | "/api/indexers/search" | "/api/indexers/grab") => {
            crate::indexers::serve(request, env, &db, path).await
        }
        (Method::Get, "/api/speedlimit") => {
            Response::from_json(&config::live_bandwidth(env, &db).await?)
        }
        (Method::Post, "/api/notifications/test" | "/api/notifications/event") => {
            crate::notifications::events::serve(request, env, &db, path).await
        }
        (Method::Post, "/api/webhooks/test") => {
            let Ok(bytes) = bounded(request.stream()?, 4096).await else {
                return failure("Webhook test exceeds the size limit", 413);
            };
            let Ok(test) = serde_json::from_slice::<integrations::WebhookTest>(&bytes) else {
                return failure("Provide a configured webhook name and optional event", 400);
            };
            let settings = config::current(env, &db).await?;
            let Some(hook) = settings.webhooks.iter().find(|hook| hook.name == test.name) else {
                return failure("Unknown webhook", 404);
            };
            if integrations::test_webhook(
                crate::outbound::Client::new(env, &settings),
                hook,
                test.event,
            )
            .await
            .unwrap_or(false)
            {
                success()
            } else {
                failure("Webhook did not accept the test event", 502)
            }
        }
        (Method::Get, "/api/jobs/selection") => {
            let params = request
                .url()?
                .query_pairs()
                .into_owned()
                .collect::<Params>();
            let history = match arg(&params, "section") {
                "queue" => false,
                "history" => true,
                _ => return failure("Choose queue or history", 400),
            };
            let Ok(query) = JobQuery::parse(&params, 500) else {
                return failure("Invalid job filters", 400);
            };
            if query.filters.archive {
                return failure("Choose visible jobs", 400);
            }
            let ids = db
                .selection(history, &query.filters, MAX_BULK_SELECTION + 1)
                .await?;
            if ids.len() > MAX_BULK_SELECTION as usize {
                return failure(
                    "Narrow the filters to confirm up to 2,000 jobs at once",
                    413,
                );
            }
            Response::from_json(&json!({"nzo_ids": ids}))
        }
        (Method::Post, "/api/jobs/purge") => {
            #[derive(Deserialize)]
            struct Selection {
                history: bool,
                nzo_ids: Vec<String>,
            }
            let Ok(body) = bounded(request.stream()?, 64 * 1024).await else {
                return failure("Selection exceeds the size limit", 413);
            };
            let Ok(selection) = serde_json::from_slice::<Selection>(&body) else {
                return failure("Invalid job selection", 400);
            };
            if selection.nzo_ids.is_empty()
                || selection.nzo_ids.len() > MAX_BULK_SELECTION as usize
                || !selection.nzo_ids.iter().all(|id| valid_id(id))
            {
                return failure("Invalid job IDs", 400);
            }
            coordinator::command(
                env,
                Command::Purge {
                    history: selection.history,
                    filters: JobFilters {
                        ids: selection.nzo_ids,
                        ..JobFilters::default()
                    },
                },
            )
            .await?;
            success()
        }
        (Method::Get, "/api/jobs") => {
            jobs(
                env,
                &db,
                access,
                &request.url()?,
                can_delete_completed_output,
            )
            .await
        }
        (Method::Get, path) if path.starts_with("/api/jobs/retry-index/") => {
            crate::queue_files::retry_index(env, &db, &path["/api/jobs/retry-index/".len()..]).await
        }
        (Method::Get, path) if path.starts_with("/api/jobs/failed-output/") => {
            crate::pipeline::failed_output(env, &db, &path["/api/jobs/failed-output/".len()..])
                .await
        }
        (Method::Get, "/api/receipts") => {
            let params: Params = request.url()?.query_pairs().into_owned().collect();
            let since_ms = arg(&params, "since_ms").parse().unwrap_or(0);
            let limit = arg(&params, "limit").parse().unwrap_or(50u32).clamp(1, 200);
            crate::receipts::list(&db, since_ms, limit).await
        }
        (Method::Get, path) if path.starts_with("/api/receipts/") => {
            let id = &path["/api/receipts/".len()..];
            if !valid_id(id) {
                return failure("Unknown job", 404);
            }
            crate::receipts::show(&db, id).await
        }
        (Method::Get, path) if path.starts_with("/api/audit/") => {
            let id = path.trim_start_matches("/api/audit/");
            if !valid_id(id) {
                return failure("Unknown job", 404);
            }
            Response::from_json(&db.audit(id).await?)
        }
        (_, path) if path == "/api/admin" || path.starts_with("/api/admin/") => {
            crate::admin::serve(request, env, &db, path, access).await
        }
        _ => failure("Unknown API route", 404),
    }
}

async fn provider_action(
    env: &Env,
    db: &Db,
    selector: &str,
    port: Option<u16>,
    action: ProviderAction,
    allow_slot: bool,
) -> Result<Response> {
    let settings = config::current(env, db).await?;
    let server = match saved_provider(&settings, selector, port, allow_slot) {
        Ok(server) => server,
        Err((message, code)) => return failure(message, code),
    };
    download::provider_command(env, server, action).await
}

async fn reset_provider_usage(
    env: &Env,
    db: &Db,
    selector: &str,
    port: Option<u16>,
    allow_slot: bool,
    quota: bool,
) -> Result<Response> {
    let settings = config::current(env, db).await?;
    let server = match saved_provider(&settings, selector, port, allow_slot) {
        Ok(server) => server,
        Err((message, code)) => return failure(message, code),
    };
    if quota {
        crate::provider_usage::reset_quota(db, server).await?;
        coordinator::command(env, Command::Wake).await?;
    } else {
        crate::provider_usage::reset_counters(db, server).await?;
    }
    success()
}

fn saved_provider<'a>(
    settings: &'a Settings,
    selector: &str,
    port: Option<u16>,
    allow_slot: bool,
) -> std::result::Result<&'a config::Server, (&'static str, u16)> {
    if selector.is_empty() {
        return Err(("Choose a saved server", 400));
    }
    let saved =
        if allow_slot && port.is_none() && selector.bytes().all(|byte| byte.is_ascii_digit()) {
            selector
                .parse::<usize>()
                .ok()
                .and_then(|index| settings.servers.get(index))
        } else {
            let host = selector.trim_end_matches('.');
            let mut matches = settings.servers.iter().filter(|server| {
                server.host_key().eq_ignore_ascii_case(host)
                    && port.is_none_or(|port| port == server.port)
            });
            let first = matches.next();
            if matches.next().is_some() {
                return Err(("Specify the saved server port", 400));
            }
            first
        };
    saved.ok_or(("Unknown saved server", 404))
}

pub(crate) fn settings_revision(sealed: Option<&str>) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(sealed.unwrap_or("").as_bytes()))
}

pub(crate) fn first_arg<'a>(params: &'a Params, keys: &[&str]) -> &'a str {
    keys.iter()
        .find_map(|key| params.get(*key))
        .map_or("", String::as_str)
}

fn normalized_category(category: &str) -> &str {
    if matches!(category, "" | "*") {
        "default"
    } else {
        category
    }
}

async fn set_speedlimit(
    env: &Env,
    db: &Db,
    params: &Params,
    bare_percent: bool,
) -> Result<Response> {
    let value = first_arg(params, &["value", "speedlimit", "name"]).trim();
    let bare_absolute = bare_percent && !value.ends_with('%');
    let (value, unit) = if let Some(value) = value.strip_suffix(['k', 'K']) {
        (value, Some(1024.0))
    } else if let Some(value) = value.strip_suffix(['m', 'M']) {
        (value, Some(1_048_576.0))
    } else if let Some(value) = value.strip_suffix('%') {
        (value, None)
    } else {
        (value, (!bare_percent).then_some(1024.0))
    };
    let limit = if let Some(unit) = unit {
        let Ok(rate) = value.trim().parse::<f64>() else {
            return failure("Enter a bandwidth limit in KiB/s or as a percentage", 400);
        };
        let bytes = (rate * unit).round();
        if !(0.0..=f64::from(u32::MAX)).contains(&bytes) || rate < 0.0 {
            return failure("Invalid bandwidth limit", 400);
        }
        Some(bytes as i64)
    } else {
        match value.trim().parse::<i64>() {
            Ok(0) => Some(0),
            Ok(100) => None,
            Ok(bytes @ 101..=4_294_967_295) if bare_absolute => Some(bytes),
            Ok(percent @ 1..=99) => {
                if config::current(env, db).await?.percentage_base() == 0 {
                    return failure(
                        "Configure a global or provider bandwidth cap before setting a percentage",
                        400,
                    );
                }
                Some(-percent)
            }
            _ => return failure("Invalid bandwidth percentage", 400),
        }
    };
    coordinator::command(env, Command::SpeedLimit { limit }).await?;
    success()
}

async fn edit(env: &Env, id: &str, command: impl FnOnce(String) -> Command) -> Result<Response> {
    if !valid_id(id) {
        return failure("Invalid job ID", 400);
    }
    if coordinator::command(env, command(id.into())).await? {
        success()
    } else {
        failure("Job is unavailable for this operation", 409)
    }
}

async fn retry(env: &Env, id: &str, password: &str) -> Result<Response> {
    if !valid_id(id) {
        return failure("Invalid job ID", 400);
    }
    if !valid_password(password) {
        return failure("Invalid archive password", 400);
    }
    let sealed_password = if password.is_empty() {
        None
    } else {
        Some(config::seal(env, password.as_bytes(), id.as_bytes())?)
    };
    if coordinator::command(
        env,
        Command::Retry {
            id: id.into(),
            sealed_password,
        },
    )
    .await?
    {
        Response::from_json(&json!({"status": true, "nzo_id": id}))
    } else {
        failure("Job is unavailable for this operation", 409)
    }
}

fn is_replacement(req: &Request) -> Result<bool> {
    let content_type = req.headers().get("content-type")?.unwrap_or_default();
    Ok(req.method() == Method::Post
        && matches!(
            content_type
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
                .as_str(),
            "multipart/form-data" | "application/x-nzb" | "application/xml" | "text/xml"
        ))
}

async fn replace_index(req: Request, env: &Env, db: &Db, mut params: Params) -> Result<Response> {
    use worker::wasm_bindgen::JsValue;
    let mut uploads = match upload_indexes(req, &mut params).await {
        Ok(uploads) if uploads.len() == 1 => uploads,
        _ => return failure("Provide one replacement NZB", 400),
    };
    let id = first_arg(&params, &["value", "nzo_id", "name"]);
    if !valid_id(id) {
        return failure("Invalid job ID", 400);
    }
    let Some(existing) = db.job(id).await? else {
        return failure("Job not found", 404);
    };
    if existing.state != "failed" || existing.finished.is_none() {
        return failure("A replacement NZB can only retry a failed job", 409);
    }
    let settings = config::current(env, db).await?;
    let (filename, bytes) = uploads.pop().expect("one replacement");
    let job = match prepare_index(env, &settings, &params, filename, bytes, id.into()) {
        Ok(job) => job,
        Err(error) => return error.response(),
    };
    let key = staging::replacement_index_key(id, &job_id()?);
    let staging = env.bucket("STAGING")?;
    staging.put(&key, job.xml.into_bytes()).execute().await?;
    let saved: Option<String> = db
        .sql(
            "UPDATE OR IGNORE jobs SET state = 'queued', phase = 'Waiting', started = 0, queue_position = NULL,
                attempt = attempt + 1, started_at_ms = NULL, finished = NULL, done_bytes = 0, history_pinned = 0,
                download_rate = 0, rate_updated_ms = 0, failure = NULL, output = NULL, output_prefix = NULL,
                cleanup = failed_output,
                grab_payload = NULL, grab_attempts = 0, grab_after = 0, file_order = NULL,
                grab_index_key = ?3, bytes = ?4, posted_at = ?5, fingerprint = ?6,
                sealed_password = coalesce(?7, sealed_password)
             WHERE id = ?1 AND state = 'failed' AND finished IS NOT NULL AND cleanup = 0 AND running = 0
                AND hidden = 0 AND attempt = ?2 RETURNING id",
            &[
                id.into(), existing.attempt.into(), key.as_str().into(), (job.bytes as f64).into(),
                (job.posted_at as f64).into(), job.fingerprint.map_or(JsValue::NULL, Into::into),
                job.sealed_password.map_or(JsValue::NULL, Into::into),
            ],
        )?
        .first(Some("id"))
        .await?;
    if saved.is_none() {
        staging.delete(&key).await?;
        return failure(
            "Job cannot be retried or the replacement is a duplicate",
            409,
        );
    }
    coordinator::command(env, Command::Wake).await?;
    Response::from_json(&json!({"status": true, "nzo_id": id}))
}

async fn retry_all(env: &Env, db: &Db, params: &Params) -> Result<Response> {
    use futures_util::{stream, StreamExt, TryStreamExt};
    let Ok(query) = JobQuery::parse(params, 500) else {
        return failure("Invalid history filters", 400);
    };
    if query.filters.archive {
        return failure("Restore archived jobs before retrying them", 400);
    }
    let filters = JobFilters {
        statuses: vec!["failed".into()],
        ..query.filters
    };
    let ids = db.selection(true, &filters, 501).await?;
    if ids.len() > 500 {
        return failure("Narrow the filters to retry up to 500 jobs at once", 413);
    }
    let retried: Vec<_> = stream::iter(ids)
        .map(|id| async move {
            let retried = coordinator::command(
                env,
                Command::Retry {
                    id: id.clone(),
                    sealed_password: None,
                },
            )
            .await?;
            Ok::<_, worker::Error>(retried.then_some(id))
        })
        .buffer_unordered(8)
        .try_filter_map(|id| async { Ok(id) })
        .try_collect()
        .await?;
    Response::from_json(&json!({"status": true, "nzo_ids": retried}))
}

fn sort_preview(
    settings: &Settings,
    policy: &output::Policy,
    title: &str,
    category: &str,
    filename: &str,
    bytes: u64,
) -> Result<Response> {
    let category = normalized_category(category);
    let title = clean_name(title_password(title).0);
    if title.is_empty()
        || !config::valid_category(category)
        || (!filename.is_empty()
            && (filename.len() > 240 || filename.contains('/') || !output::safe_path(filename)))
    {
        return failure(
            "Enter a release name, a valid category and a safe filename",
            400,
        );
    }
    let directory = settings.category_directory(category);
    let sort = policy.sort(&title, category);
    let root = root_path(
        policy,
        sort.as_ref(),
        directory,
        &title,
        "job-0000000000000000000000-1",
    );
    let mut path = format!("{}/{root}", settings.completed_path.trim_end_matches('/'));
    if !filename.is_empty() {
        let (stem, ext) = output::stem_ext(filename);
        let name = if policy.rename_ignored(filename) {
            filename.to_owned()
        } else {
            let sorted = sort.as_ref().and_then(|sort| sort.filename(bytes, ext));
            policy.file_path("", sorted.as_deref().unwrap_or(stem), ext)
        };
        path.push('/');
        path.push_str(&name);
    }
    Response::from_json(&json!({"status": true, "path": path}))
}

pub(crate) fn valid_id(id: &str) -> bool {
    id.strip_prefix(ID_PREFIX).is_some_and(|suffix| {
        suffix.len() == 22
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    })
}

async fn timed_pause(env: &Env, value: &str) -> Result<Response> {
    let Ok(minutes @ 0..=10_080) = value.parse::<u32>() else {
        return failure("Use a pause duration of 0 to 10,080 minutes", 400);
    };
    let command = if minutes == 0 {
        Command::Pause {
            id: None,
            paused: false,
        }
    } else {
        Command::TimedPause { minutes }
    };
    coordinator::command(env, command).await?;
    success()
}

fn job_ids(value: &str) -> Option<Vec<&str>> {
    let ids: Vec<_> = value.split(',').map(str::trim).collect();
    (ids.len() <= 40 && ids.iter().all(|id| valid_id(id))).then_some(ids)
}

async fn handle_jobs(env: &Env, value: &str, change: JobChange) -> Result<Option<Vec<String>>> {
    let Some(ids) = job_ids(value) else {
        return Ok(None);
    };
    if let Some(handled) = coordinator::job_batch(env, &ids, &change).await? {
        return Ok(Some(handled));
    }
    Ok(Some(
        handle_job_ids(env, ids, |id| change.command(id)).await?,
    ))
}

async fn handle_job_ids(
    env: &Env,
    ids: Vec<&str>,
    command: impl Fn(String) -> Command,
) -> Result<Vec<String>> {
    let mut handled = Vec::new();
    for id in ids {
        if !handled.iter().any(|entry| entry == id)
            && coordinator::command(env, command(id.into())).await?
        {
            handled.push(id.to_owned());
        }
    }
    Ok(handled)
}

async fn mutate(env: &Env, value: &str, change: JobChange) -> Result<Response> {
    match handle_jobs(env, value, change).await? {
        Some(ids) => {
            let requested = value
                .split(',')
                .map(str::trim)
                .collect::<std::collections::BTreeSet<_>>();
            let result = json!({"status": true, "nzo_ids": ids});
            if ids.len() < requested.len() {
                error_outcome(result, 200, "job_operation_rejected")
            } else {
                Response::from_json(&result)
            }
        }
        None => failure("Invalid job ID", 400),
    }
}

async fn delete_queue(env: &Env, db: &Db, params: &Params) -> Result<Response> {
    if !matches!(arg(params, "del_files"), "" | "0" | "1" | "false" | "true") {
        return failure("Invalid del_files value", 400);
    }
    let value = first_arg(params, &["value", "nzo_ids", "nzo_id"]);
    let mut query = match JobQuery::parse(params, 500) {
        Ok(query) => query,
        Err(message) => return failure(message, 400),
    };
    if query.filters.archive {
        return failure("Only current queue jobs can be cancelled", 400);
    }
    if value == "filtered" && !query.filters.has_conditions() {
        return failure("Choose a queue filter or explicitly request all jobs", 400);
    }
    if value == "all" && !query.filters.has_conditions() {
        return cancellation_response(env, db.cancel_queue(None).await?).await;
    }
    let selection = match value {
        "all" | "filtered" => {
            db.selection(false, &query.filters, MAX_BULK_SELECTION + 1)
                .await?
        }
        "page" if !query.filters.ids.is_empty() => query.filters.ids,
        "" if !query.filters.search.is_empty() => {
            db.selection(false, &query.filters, MAX_BULK_SELECTION + 1)
                .await?
        }
        _ => {
            query.filters.ids = value.split(',').map(str::trim).map(str::to_owned).collect();
            if query.filters.ids.len() > MAX_BULK_SELECTION as usize
                || query.filters.ids.iter().any(|id| !valid_id(id))
            {
                return failure("Invalid job IDs", 400);
            }
            query.filters.ids
        }
    };
    if selection.len() > MAX_BULK_SELECTION as usize {
        return failure("Refine the selection before cancelling jobs", 413);
    }
    let changed = db.cancel_queue(Some(&selection)).await?;
    let chosen: std::collections::BTreeSet<_> = changed.iter().collect();
    let mut emitted = std::collections::BTreeSet::new();
    let ids = selection
        .iter()
        .filter(|id| chosen.contains(id) && emitted.insert(*id))
        .cloned()
        .collect();
    cancellation_response(env, ids).await
}

async fn cancellation_response(env: &Env, ids: Vec<String>) -> Result<Response> {
    if !ids.is_empty() {
        coordinator::command(env, Command::Wake).await?;
    }
    Response::from_json(&json!({"status": true, "nzo_ids": ids}))
}

pub(crate) fn delete_completed_files(params: &Params) -> bool {
    matches!(arg(params, "del_files"), "1" | "true")
}

/// A GET for one job with `archive=1` is how client apps acknowledge an import.
/// It only archives: those apps also send `del_files=1`, meant for failed jobs.
/// Dashboard POSTs and bulk requests use `archive` to select archived rows.
pub(crate) fn import_acknowledgment(method: &Method, params: &Params) -> bool {
    *method == Method::Get
        && valid_id(arg(params, "value").trim())
        && JobQuery::parse(params, 500)
            .is_ok_and(|query| query.filters.archive && !query.filters.has_conditions())
}

async fn delete_history(
    env: &Env,
    db: &Db,
    context: &Context,
    method: Method,
    params: &Params,
) -> Result<Response> {
    use crate::db::HistoryDeletion;

    let mut query = match JobQuery::parse(params, 500) {
        Ok(query) => query,
        Err(message) => return failure(message, 400),
    };
    if !matches!(arg(params, "del_files"), "" | "0" | "false" | "1" | "true") {
        return failure("Invalid completed file deletion option", 400);
    }
    let files = delete_completed_files(params);
    let value = arg(params, "value");
    if import_acknowledgment(&method, params) {
        let archived = db.sql(
            "UPDATE jobs SET hidden = 1, history_pinned = 0
             WHERE id = ? AND state = 'completed' AND finished IS NOT NULL AND hidden = 0 RETURNING id",
            &[value.trim().into()],
        )?.first::<String>(Some("id")).await?;
        return Response::from_json(&json!({"status": true, "nzo_ids": archived.as_slice()}));
    }
    match value {
        "all" => {}
        "page" if !query.filters.ids.is_empty() => {}
        "" | "filtered" if query.filters.has_conditions() => {}
        "" | "filtered" | "page" => {
            return failure("Provide history filters or exact job IDs", 400)
        }
        value => {
            let ids: Vec<_> = value.split(',').map(str::trim).map(str::to_owned).collect();
            if ids.len() > MAX_BULK_SELECTION as usize || !ids.iter().all(|id| valid_id(id)) {
                return failure("Invalid job IDs", 400);
            }
            if query.filters.ids.is_empty() {
                query.filters.ids = ids;
            } else {
                query.filters.ids.retain(|id| ids.contains(id));
                if query.filters.ids.is_empty() {
                    return Response::from_json(&json!({"status": true, "nzo_ids": []}));
                }
            }
        }
    }
    match db.delete_history(&query.filters, files).await? {
        HistoryDeletion::Removed(ids) => {
            if !ids.is_empty() {
                wake_after_response(env, context, "/api?mode=history");
            }
            Response::from_json(&json!({"status": true, "nzo_ids": ids}))
        }
        HistoryDeletion::TooMany => failure("Refine the selection before deleting history", 413),
        HistoryDeletion::UnknownDestination => failure(
            "The original publication destination was not recorded for one or more jobs",
            409,
        ),
    }
}

async fn purge(env: &Env, params: &Params, history: bool) -> Result<Response> {
    let query = match JobQuery::parse(params, 500) {
        Ok(query) => query,
        Err(message) => return failure(message, 400),
    };
    let value = arg(params, "value");
    if !matches!(value, "all" | "filtered" | "page") {
        return failure("Choose all, filtered or page for this operation", 400);
    }
    if query.filters.archive {
        return failure("Only visible jobs can be removed", 400);
    }
    if value == "page" && query.filters.ids.is_empty() {
        return failure("Provide the job IDs from the displayed page", 400);
    }
    let filters = if value == "all" {
        JobFilters::default()
    } else {
        query.filters
    };
    coordinator::command(env, Command::Purge { history, filters }).await?;
    success()
}

struct JobQuery {
    start: u32,
    limit: u32,
    sort: QueueSort,
    descending: bool,
    filters: JobFilters,
}

impl JobQuery {
    fn parse(params: &Params, default_limit: u32) -> std::result::Result<Self, &'static str> {
        let split = |value: &str| {
            value
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        let search = first_arg(params, &["search", "q"]).trim();
        let categories: Vec<_> = split(first_arg(params, &["category", "categories", "cat"]))
            .iter()
            .map(|category| normalized_category(category).to_owned())
            .collect();
        let requested_statuses = split(first_arg(params, &["status", "statuses"]));
        let statuses: Vec<_> = requested_statuses
            .iter()
            .map(|status| {
                match status.to_ascii_lowercase().as_str() {
                    "downloading" | "running" | "active" | "verifying" | "repairing"
                    | "extracting" | "moving" => "active",
                    "grabbing" | "fetching" => "ingesting",
                    "propagating" | "queued" => "queued",
                    "paused" => "paused",
                    "completed" => "completed",
                    "failed" => "failed",
                    _ => "",
                }
                .to_owned()
            })
            .collect();
        let priorities = split(first_arg(params, &["priority", "priorities"]))
            .iter()
            .map(|priority| match priority.to_ascii_lowercase().as_str() {
                "paused" => Ok(-2),
                "low" => Ok(-1),
                "normal" => Ok(0),
                "high" => Ok(1),
                "force" => Ok(2),
                "repair" => Ok(3),
                _ => match priority.parse() {
                    Ok(priority @ -2..=3) => Ok(priority),
                    _ => Err("Invalid priority filter"),
                },
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let ids = split(first_arg(params, &["nzo_ids", "nzo_id"]));
        if search.len() > 256
            || categories.len() > 40
            || !categories
                .iter()
                .all(|category| config::valid_category(category))
            || ids.len() > 500
            || !ids.iter().all(|id| valid_id(id))
            || requested_statuses.len() > 20
            || priorities.len() > 6
        {
            return Err("Invalid job filters");
        }
        let sort = match arg(params, "sort") {
            "" | "manual" => QueueSort::Manual,
            "name" => QueueSort::Name,
            "size" => QueueSort::Size,
            "remaining" => QueueSort::Remaining,
            "age" | "avg_age" => QueueSort::Age,
            "eta" => QueueSort::Eta,
            _ => return Err("Invalid queue sort"),
        };
        let descending = match first_arg(params, &["direction", "dir"]) {
            "" | "asc" => false,
            "desc" => true,
            _ => return Err("Invalid sort direction"),
        };
        Ok(Self {
            start: arg(params, "start").parse().unwrap_or(0),
            limit: match arg(params, "limit").parse() {
                Ok(0) | Err(_) => default_limit,
                Ok(limit) => limit.min(500),
            },
            sort,
            descending,
            filters: JobFilters {
                search: search.to_owned(),
                categories,
                statuses,
                priorities,
                ids,
                archive: matches!(arg(params, "archive"), "1" | "true"),
            },
        })
    }

    fn list_statement(
        &self,
        db: &Db,
        history: bool,
        gate: Option<&QueueReadGate>,
    ) -> Result<worker::D1PreparedStatement> {
        db.list_statement(
            history,
            (self.start, self.limit),
            &self.filters,
            self.sort,
            self.descending,
            gate,
        )
    }

    fn history_statements(
        &self,
        db: &Db,
        gate: Option<&QueueReadGate>,
    ) -> Result<[worker::D1PreparedStatement; 2]> {
        Ok([
            self.list_statement(db, true, gate)?,
            db.count_statement(true, &self.filters, gate)?,
        ])
    }

    fn page_statements(
        &self,
        db: &Db,
        history: bool,
        gate: Option<&QueueReadGate>,
    ) -> Result<Vec<worker::D1PreparedStatement>> {
        if history {
            db.history_page_statements(self.history_statements(db, gate)?, gate)
        } else {
            self.queue_statements(db, gate)
        }
    }

    fn queue_statements(
        &self,
        db: &Db,
        gate: Option<&QueueReadGate>,
    ) -> Result<Vec<worker::D1PreparedStatement>> {
        db.queue_page_statements(self.list_statement(db, false, gate)?, &self.filters, gate)
    }
}

async fn jobs(
    env: &Env,
    db: &Db,
    access: Access,
    url: &url::Url,
    can_delete_completed_output: bool,
) -> Result<Response> {
    let mut queue = Params::new();
    let mut history = Params::new();
    for (key, value) in url.query_pairs() {
        if let Some(key) = key.strip_prefix("queue_") {
            queue.insert(key.to_owned(), value.into_owned());
        } else if let Some(key) = key.strip_prefix("history_") {
            history.insert(key.to_owned(), value.into_owned());
        }
    }
    let (Ok(queue), Ok(history)) = (JobQuery::parse(&queue, 200), JobQuery::parse(&history, 100))
    else {
        return failure("Invalid queue or history filters", 400);
    };
    let view = db
        .dashboard(
            queue.list_statement(db, false, None)?,
            &queue.filters,
            history.history_statements(db, None)?,
        )
        .await?;
    let settings = config::decode_cached(env, "live", view.sealed)?;
    let manual_pause = view.paused;
    let bandwidth = settings.bandwidth(view.speed_limit, worker::Date::now().as_millis());
    let (stats, paused, metrics) =
        queue_fields(&settings, view.stats, manual_pause, view.speed_limit);
    let (queue, queue_total, history, history_total) = (
        view.queue,
        view.queue_total,
        view.history,
        view.history_total,
    );
    let (recent_completed, pause_until, dispatch_tag) =
        (view.recent_completed, view.pause_until, view.dispatch_tag);
    #[derive(Serialize)]
    struct HistoryJob<'a> {
        #[serde(flatten)]
        job: &'a Job,
        #[serde(skip_serializing_if = "Option::is_none")]
        failure_ref: Option<Reference>,
    }
    let history: Vec<_> = history
        .iter()
        .map(|job| HistoryJob {
            job,
            failure_ref: job.failure_ref(),
        })
        .collect();
    Response::from_json(&json!({
        "app_name": brand(env), "version": API_VERSION, "access": access.status(),
        "paused": manual_pause, "effective_pause": paused, "bandwidth": bandwidth,
        "queue": queue, "history": history, "queue_total": queue_total, "history_total": history_total,
        "can_delete_completed_output": can_delete_completed_output,
        "queue_rate": stats.rate, "queue_eta": metrics["timeleft"],
        "queue_active": stats.active, "queue_size": stats.jobs,
        "queue_running": stats.running, "recent_completed": recent_completed,
        "pause_until": pause_until, "dispatch_tag": dispatch_tag,
    }))
}

async fn list(env: &Env, db: &Db, params: &Params, history: bool) -> Result<Response> {
    let query = match JobQuery::parse(params, 500) {
        Ok(query) => query,
        Err(message) => return failure(message, 400),
    };
    if history {
        let page = db
            .history_page(query.page_statements(db, true, None)?)
            .await?;
        return history_response(env, params, page);
    }
    let page = db
        .queue_page(
            query.queue_statements(db, None)?,
            query.filters.has_conditions(),
        )
        .await?;
    queue_response(env, &query, page)
}

fn history_response(env: &Env, params: &Params, page: HistoryPage) -> Result<Response> {
    let slots: Vec<_> = page.slots.iter().map(history_slot).collect();
    let paused = page.controls.paused == Some(1)
        || config::decode_cached(env, "live", page.controls.sealed)?
            .bandwidth(page.controls.speed_limit, meter::now())
            .paused;
    let (total, totals) = (page.total, page.totals);
    let revision = URL_SAFE_NO_PAD.encode(Sha256::digest(serde_json::to_vec(&(&slots, total))?));
    let slots = if arg(params, "last_history_update") == revision {
        Vec::new()
    } else {
        slots
    };
    Response::from_json(&json!({"history": {
        "slots": slots, "paused": paused, "noofslots": total,
        "day_size": mib(totals.day), "week_size": mib(totals.week),
        "month_size": mib(totals.month), "total_size": mib(totals.total),
        "last_history_update": revision,
    }}))
}

fn queue_response(env: &Env, query: &JobQuery, page: QueuePage) -> Result<Response> {
    let settings = config::decode_cached(env, "live", page.controls.sealed)?;
    let (stats, paused, mut queue) = queue_fields(
        &settings,
        page.stats,
        page.controls.paused == Some(1),
        page.controls.speed_limit,
    );
    let slots: Vec<_> = page
        .slots
        .iter()
        .map(|job| {
            let active = stats.active != 0 && stats.active_id.as_deref() == Some(&job.id);
            queue_slot(job, paused && !active, stats.rate * u64::from(active))
        })
        .collect();
    queue.extend([
        ("slots".into(), json!(slots)),
        ("noofslots".into(), json!(stats.jobs)),
        ("noofslots_total".into(), json!(page.total)),
        ("mb".into(), json!(mib(stats.bytes))),
        ("mbleft".into(), json!(mib(stats.left))),
        ("default_root_folder".into(), json!(settings.completed_path)),
        ("version".into(), json!(CLIENT_VERSION)),
        ("start".into(), json!(query.start)),
        ("limit".into(), json!(query.limit)),
        (
            "finish".into(),
            json!(query.start.saturating_add(query.limit)),
        ),
        ("size".into(), json!(client_size(stats.bytes))),
        ("sizeleft".into(), json!(client_size(stats.left))),
    ]);
    Response::from_json(&json!({"queue": queue}))
}

fn queue_fields(
    settings: &Settings,
    mut stats: QueueStats,
    manual_pause: bool,
    limit: Option<i64>,
) -> (QueueStats, bool, serde_json::Map<String, Value>) {
    let Bandwidth {
        bytes_per_second,
        percent,
        paused: scheduled_pause,
        ..
    } = settings.bandwidth(limit, worker::Date::now().as_millis());
    let paused = manual_pause || scheduled_pause;
    if scheduled_pause || (manual_pause && stats.active_priority != Some(2)) {
        stats.rate = 0;
        stats.active = 0;
    }
    let rate = stats.rate;
    let speed = if rate >= 1_048_576 {
        format!("{} M", mib(rate))
    } else if rate > 0 {
        format!("{} K", kib(rate))
    } else {
        "0".into()
    };
    let fields = [
        ("paused".into(), json!(paused)),
        (
            "status".into(),
            json!(if paused {
                "Paused"
            } else if stats.active != 0 {
                "Downloading"
            } else if stats.jobs != 0 {
                "Queued"
            } else {
                "Idle"
            }),
        ),
        ("kbpersec".into(), json!(kib(rate))),
        ("speed".into(), json!(speed)),
        ("timeleft".into(), json!(timeleft(stats.left, rate))),
        ("speedlimit".into(), json!(percent.to_string())),
        (
            "speedlimit_abs".into(),
            json!(kib(u64::from(bytes_per_second))),
        ),
    ]
    .into_iter()
    .collect();
    (stats, paused, fields)
}

async fn compatible_status(env: &Env, db: &Db) -> Result<Response> {
    let filters = JobFilters::default();
    let guess = config::last_decoded("live").unwrap_or_default();
    let (sealed, stats, controls, mut quota, counters) = futures_util::try_join!(
        config::sealed_current(db),
        db.queue_stats(&filters),
        db.status_controls(),
        crate::scheduler::quota_usage(db, &guess),
        db.server_stats(),
    )?;
    let settings = config::decode_cached(env, "live", sealed)?;
    if guess.quota_period != settings.quota_period
        || guess.quota_rollover_day != settings.quota_rollover_day
    {
        quota = crate::scheduler::quota_usage(db, &settings).await?;
    }
    let (stats, _, mut report) =
        queue_fields(&settings, stats, controls.paused == 1, controls.speed_limit);
    let servers: Vec<_> = settings
        .servers
        .iter()
        .map(|server| {
            json!({
                "name": server.label(), "host": server.host, "port": server.port,
                "connections": server.connections, "enabled": server.enabled,
                "priority": server.tier, "ssl": true,
            "servername": server.label(),
            "serveractive": server.enabled,
            "servertotalconn": server.connections,
            "serverpriority": server.tier, "serverssl": true,
            "serveroptional": !server.policy.required,
            })
        })
        .collect();
    report.extend([
        ("version".into(), json!(CLIENT_VERSION)),
        ("app_name".into(), json!(brand(env))),
        ("complete_dir".into(), json!(settings.completed_path)),
        ("completedir".into(), json!(settings.completed_path)),
        ("noofslots".into(), json!(stats.jobs)),
        ("active_downloads".into(), json!(stats.active)),
        ("pause_until".into(), json!(controls.pause_until)),
        ("dispatch_tag".into(), json!(controls.dispatch_tag)),
        ("paused_post_processing".into(), json!(controls.post_processing_paused != 0)),
        ("storage".into(), json!({
            "kind": match settings.destination { config::Destination::R2 => "r2", config::Destination::S3 { .. } => "s3" },
            "path": settings.completed_path,
        })),
        ("quota".into(), json!({
            "enabled": controls.quota_enabled != 0 && settings.monthly_quota_bytes > 0,
            "period": settings.quota_period, "started": quota.started, "used_bytes": quota.bytes,
            "limit_bytes": settings.monthly_quota_bytes,
        })),
        ("servers".into(), json!(servers)),
        ("server_stats".into(), json!(counters)),
    ]);
    Response::from_json(&json!({"status": report}))
}

fn timeleft(bytes: u64, rate: u64) -> String {
    let seconds = if rate == 0 { 0 } else { bytes.div_ceil(rate) };
    format!(
        "{}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

fn kib(bytes: u64) -> String {
    if bytes == 0 {
        "0".into()
    } else {
        format!("{:.3}", bytes as f64 / 1024.0)
    }
}

pub(crate) fn mib(bytes: u64) -> String {
    format!("{:.3}", bytes as f64 / 1_048_576.0)
}

pub(crate) fn posting_age(posted_at: u64) -> String {
    if posted_at < 946_684_800 {
        return "-".into();
    }
    let seconds = (worker::Date::now().as_millis() / 1000).saturating_sub(posted_at);
    if seconds >= 86_400 {
        format!("{}d", seconds / 86_400)
    } else if seconds >= 3600 {
        format!("{}h", seconds / 3600)
    } else {
        format!("{}m", seconds / 60)
    }
}

fn client_size(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let magnitude = (bytes.ilog2() / 10).min(5);
    let unit = ["B", "KB", "MB", "GB", "TB", "PB"][magnitude as usize];
    format!(
        "{:.2} {unit}",
        bytes as f64 / (1_u64 << (10 * magnitude)) as f64
    )
}

fn category(job: &Job) -> &str {
    if job.category == "default" {
        "*"
    } else {
        &job.category
    }
}

fn queue_slot(job: &Job, paused: bool, rate: u64) -> Value {
    let status = match (job.state.as_str(), paused) {
        ("paused", _) | ("active", true) => "Paused",
        ("queued", _) => "Queued",
        ("ingesting", _) => "Fetching",
        ("active", _) => "Downloading",
        _ => "Running",
    };
    let remaining = job.bytes.saturating_sub(job.done_bytes);
    json!({
        "nzo_id": job.id, "filename": job.name, "cat": category(job), "status": status,
        "index": job.queue_index, "priority": job.priority.to_string(), "stage": job.phase,
        "mb": mib(job.bytes), "mbleft": mib(remaining),
        "size": client_size(job.bytes), "sizeleft": client_size(remaining),
        "unpackopts": job.post_processing.to_string(),
        "script": "None", "labels": if job.media_duplicate == 0 { &[][..] } else { &["Possible media duplicate"][..] },
        "password": "",
        "percentage": (job.done_bytes.saturating_mul(100) / job.bytes.max(1)).min(100).to_string(),
        "timeleft": timeleft(remaining, rate), "time_added": job.created
    })
}

fn history_slot(job: &Job) -> Value {
    let failure = job.failure_message().unwrap_or("");
    let path = job.output.as_deref().unwrap_or("");
    let file = job
        .single_output_key
        .as_deref()
        .and_then(|key| key.strip_prefix(job.output_folder()?)?.strip_prefix('/'));
    let storage = match file {
        Some(name) if !path.is_empty() && job.state == "completed" => format!("{path}/{name}"),
        _ => path.to_owned(),
    };
    let stages = job
        .history_stages
        .as_deref()
        .and_then(|stages| serde_json::from_str::<Vec<Value>>(stages).ok())
        .unwrap_or_default();
    json!({
        "nzo_id": job.id, "name": job.name, "nzb_name": format!("{}.nzb", job.name), "category": category(job),
        "status": if job.state == "completed" { "Completed" } else { "Failed" },
        "bytes": job.bytes, "size": client_size(job.bytes), "storage": storage, "path": path,
        "script": "None", "fail_message": failure,
        "failure_ref": job.failure_ref(),
        "script_line": "", "action_line": job.phase,
        "stage_log": stages,
        "completed": job.finished, "download_time": job.duration_ms(job.finished.unwrap_or(job.created) * 1_000) / 1_000
    })
}

struct UploadContext<'a> {
    context: &'a Context,
    sealed: Option<String>,
    form: Option<FormData>,
}

async fn ingest(
    mut req: Request,
    env: &Env,
    mut params: Params,
    remote: bool,
    upload: Option<UploadContext<'_>>,
) -> Result<Response> {
    let proof_fixture = match params.remove("proof_fixture") {
        Some(value) => match crate::failure::ProofFixture::parse(&value) {
            Some(fixture) => Some(fixture),
            None => return failure("Invalid proof fixture", 400),
        },
        None => None,
    };
    if remote {
        if req.method() == Method::Post
            && req
                .headers()
                .get("content-type")?
                .is_some_and(|value| value.starts_with("application/json"))
        {
            #[derive(Deserialize)]
            struct AddOptions {
                name: Option<String>,
                #[serde(default)]
                password: String,
                #[serde(default)]
                nzbname: String,
            }
            let Ok(bytes) = bounded(req.stream()?, 16 * 1024).await else {
                return failure("Add request exceeds the size limit", 413);
            };
            let Ok(options) = serde_json::from_slice::<AddOptions>(&bytes) else {
                return failure("Invalid add request", 400);
            };
            params.entry("password".into()).or_insert(options.password);
            params.entry("nzbname".into()).or_insert(options.nzbname);
            if let Some(name) = options.name {
                params.entry("name".into()).or_insert(name);
            }
        }
        return enqueue_grab(env, &params, proof_fixture).await;
    }
    let files = match upload.as_ref().and_then(|upload| upload.form.as_ref()) {
        Some(form) => form_indexes(form).await,
        None => upload_indexes(req, &mut params).await,
    };
    let Ok(files) = files else {
        return failure(
            "Provide up to 24 NZB files or supported archives within the upload limit",
            400,
        );
    };
    register_indexes(env, &params, files, upload, proof_fixture).await
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Grab {
    pub url: String,
    pub options: Params,
}

async fn enqueue_grab(
    env: &Env,
    params: &Params,
    proof_fixture: Option<crate::failure::ProofFixture>,
) -> Result<Response> {
    let url = arg(params, "name");
    if !crate::outbound::valid_url(url) {
        return failure("Enter a public HTTPS URL", 400);
    }
    if let Err(error) = validate_add_options(params) {
        return error.response();
    }
    let filename = url::Url::parse(url)
        .ok()
        .and_then(|url| {
            let filename = url.path_segments()?.next_back()?;
            Some(
                percent_decode_str(filename)
                    .decode_utf8_lossy()
                    .into_owned(),
            )
        })
        .unwrap_or_default();
    let name = [arg(params, "nzbname"), &filename, "URL grab"]
        .into_iter()
        .map(|name| clean_name(title_password(name).0))
        .find(|name| !name.is_empty())
        .expect("default grab name");
    let id = job_id()?;
    let name_option = arg(params, "nzbname");
    if name_option.len() > 512 {
        return failure("Job name is too long", 400);
    }
    let grab = Grab {
        url: url.into(),
        options: ["cat", "priority", "pp", "nzbname", "password"]
            .into_iter()
            .filter_map(|key| params.get(key).map(|value| (key.into(), value.clone())))
            .collect(),
    };
    let sealed = config::seal(env, &serde_json::to_vec(&grab)?, id.as_bytes())?;
    coordinator::command(
        env,
        Command::Grab {
            id: id.clone(),
            name,
            sealed,
            proof_fixture,
        },
    )
    .await?;
    Response::from_json(&json!({"status": true, "nzo_ids": [id]}))
}

pub(crate) async fn register_index(
    env: &Env,
    params: &Params,
    filename: String,
    bytes: Vec<u8>,
) -> Result<Response> {
    register_indexes(env, params, vec![(filename, bytes)], None, None).await
}

async fn unpack_indexes(
    env: &Env,
    bytes: &[u8],
    password: &str,
) -> Result<Option<Vec<(String, Vec<u8>)>>> {
    if !nzb_unpack::is_index_bundle(bytes) {
        return Ok(None);
    }
    crate::archive_client::unpack_indexes(env, bytes, password)
        .await
        .map(Some)
        .map_err(|_| error("Could not read the NZB bundle. Check the format, password and size."))
}

pub(crate) async fn grab_index(
    env: &Env,
    filename: String,
    bytes: Vec<u8>,
    params: &Params,
) -> std::result::Result<(String, Vec<u8>), &'static str> {
    match unpack_indexes(env, &bytes, arg(params, "password")).await {
        Ok(None) => Ok((filename, bytes)),
        Ok(Some(mut bundle)) if bundle.len() == 1 => Ok(bundle.pop().expect("one index")),
        Ok(Some(_)) => Err("This URL contains more than one NZB. Upload the archive to submit its members separately."),
        Err(_) => Err("Could not read the NZB archive. Check the format, password and size."),
    }
}

async fn register_indexes(
    env: &Env,
    params: &Params,
    uploads: Vec<(String, Vec<u8>)>,
    upload: Option<UploadContext<'_>>,
    proof_fixture: Option<crate::failure::ProofFixture>,
) -> Result<Response> {
    let mut files = Vec::new();
    let password = arg(params, "password");
    if !valid_password(password) {
        return failure("Invalid archive password", 400);
    }
    for (name, bytes) in uploads {
        let bundle = match unpack_indexes(env, &bytes, password).await {
            Ok(bundle) => bundle,
            Err(error) => return failure(&error.to_string(), 400),
        };
        files.extend(bundle.unwrap_or_else(|| vec![(name, bytes)]));
        if files.len() > MAX_UPLOAD_ENTRIES {
            return failure("Use up to 24 NZBs per submission", 413);
        }
        let expanded = files.iter().map(|(_, bytes)| bytes.len()).sum::<usize>();
        if expanded > MAX_EXPANDED_BUNDLE {
            return failure("Expanded NZB submission exceeds the size limit", 413);
        }
    }
    let db = Db::new(env)?;
    let context = upload.as_ref().map(|upload| upload.context);
    if files.len() == 1 {
        let file = files.pop().expect("one file");
        let prefetched = upload.map(|upload| upload.sealed);
        return register_single_index(env, &db, params, file, context, prefetched, proof_fixture)
            .await;
    }
    if !arg(params, "nzbname").is_empty() {
        return failure("A job name can only override a single NZB", 400);
    }
    let mut ids = Vec::new();
    let mut errors = Vec::new();
    for (name, bytes) in files {
        let mut response = register_single_index(
            env,
            &db,
            params,
            (name.clone(), bytes),
            context,
            None,
            proof_fixture,
        )
        .await?;
        let result: Value = response.json().await?;
        if let Some(id) = result["nzo_ids"][0].as_str() {
            ids.push(id.to_owned());
        } else {
            errors.push(json!({"name": clean_name(&name), "error": result["error"]}));
        }
    }
    let success = !ids.is_empty();
    let mut result = json!({
        "status": success, "nzo_ids": ids, "errors": errors,
        "error": if success { Value::Null } else { json!("No NZBs were queued") },
    });
    let errors = result["errors"]
        .as_array_mut()
        .expect("upload errors array");
    if !errors.is_empty() {
        if let Some(context) = observability::current() {
            for error in errors {
                error["ref"] = json!(context.reference());
            }
        }
        return error_outcome(result, if success { 200 } else { 400 }, "upload_rejected");
    }
    Ok(Response::from_json(&result)?.with_status(if success { 200 } else { 400 }))
}

async fn register_single_index(
    env: &Env,
    db: &Db,
    params: &Params,
    file: (String, Vec<u8>),
    context: Option<&Context>,
    prefetched: Option<Option<String>>,
    proof_fixture: Option<crate::failure::ProofFixture>,
) -> Result<Response> {
    let mut refresh_if_stale = prefetched.is_some();
    let mut sealed = match prefetched {
        Some(sealed) => sealed,
        None => route_io(Binding::D1, config::sealed_current(db)).await?,
    };
    let mut settings = config::decode(env, sealed.clone())?;
    let id = job_id()?;
    let (filename, bytes) = file;
    let (filename, mut xml) = match decode_upload(params, filename, bytes) {
        Ok(decoded) => decoded,
        Err(error) => return error.response(),
    };
    let admitted = loop {
        use coordinator::UploadAdmission;

        let current =
            match prepare_decoded_index(env, &settings, params, &filename, &mut xml, id.clone()) {
                Ok(mut job) => {
                    job.proof_fixture = proof_fixture;
                    match coordinator::admit(
                        env,
                        db,
                        &settings,
                        sealed.as_deref(),
                        refresh_if_stale,
                        context.is_some(),
                        job,
                    )
                    .await
                    {
                        Ok(UploadAdmission::Decided(added, store)) => break Ok((added, store)),
                        Ok(UploadAdmission::StaleSettings {
                            sealed,
                            xml: staged,
                        }) => {
                            xml = staged;
                            sealed
                        }
                        Err(error) => break Err(error),
                    }
                }
                Err(error) if refresh_if_stale => {
                    let current = route_io(Binding::D1, config::sealed_current(db)).await?;
                    if current == sealed {
                        return error.response();
                    }
                    current
                }
                Err(error) => return error.response(),
            };
        settings = config::decode(env, current.clone())?;
        sealed = current;
        refresh_if_stale = false;
    };
    let (admitted, store) = match admitted {
        Ok((added, store)) => (Ok(added), store),
        Err(error) => (Err(error), None),
    };
    let woken = match context {
        Some(context) => {
            if let Some(store) = store {
                let env = env.clone();
                context.wait_until(observability::capture(async move {
                    store.finish(&env).await;
                    wake_queue(&env, "/api?mode=addfile").await;
                }));
            } else if !matches!(admitted, Ok(false)) {
                wake_after_response(env, context, "/api?mode=addfile");
            }
            Ok(true)
        }
        None => coordinator::command(env, Command::Wake).await,
    };
    if !admitted? {
        return failure("This download is already queued or completed", 409);
    }
    woken?;
    Response::from_json(&json!({"status": true, "nzo_ids": [id]}))
}

fn wake_after_response(env: &Env, context: &Context, route: &'static str) {
    let env = env.clone();
    context.wait_until(observability::capture(async move {
        wake_queue(&env, route).await;
    }));
}

async fn wake_queue(env: &Env, route: &'static str) {
    let start = meter::now();
    let mut woken = matches!(coordinator::command(env, Command::Wake).await, Ok(true));
    let retried = !woken;
    if retried {
        woken = matches!(coordinator::command(env, Command::Wake).await, Ok(true));
    }
    if !woken {
        observability::note("queue_wake_failed");
    }
    crate::receipts::route_wake(env, route, start, woken, retried);
}

pub(crate) struct SubmissionError {
    pub message: String,
    status: u16,
}

impl SubmissionError {
    fn new(message: impl Into<String>, status: u16) -> Self {
        Self {
            message: message.into(),
            status,
        }
    }

    fn response(&self) -> Result<Response> {
        failure(&self.message, self.status)
    }
}

fn validate_add_options(params: &Params) -> std::result::Result<(), SubmissionError> {
    if !matches!(arg(params, "priority"), "" | "-100")
        && !arg(params, "priority")
            .parse::<i32>()
            .is_ok_and(|priority| (-2..=3).contains(&priority))
    {
        return Err(SubmissionError::new("Invalid priority", 400));
    }
    if !matches!(arg(params, "pp"), "" | "-1")
        && !arg(params, "pp")
            .parse::<u8>()
            .is_ok_and(|level| level <= 3)
    {
        return Err(SubmissionError::new("Invalid post-processing level", 400));
    }
    let category = arg(params, "cat");
    if category.len() > 80 || category.chars().any(char::is_control) {
        return Err(SubmissionError::new("Invalid category", 400));
    }
    if !valid_password(arg(params, "password")) {
        return Err(SubmissionError::new("Invalid archive password", 400));
    }
    Ok(())
}

pub(crate) fn prepare_index(
    env: &Env,
    settings: &Settings,
    params: &Params,
    filename: String,
    bytes: Vec<u8>,
    id: String,
) -> std::result::Result<NewJob, SubmissionError> {
    let (filename, mut xml) = decode_upload(params, filename, bytes)?;
    prepare_decoded_index(env, settings, params, &filename, &mut xml, id)
}

fn decode_upload(
    params: &Params,
    filename: String,
    bytes: Vec<u8>,
) -> std::result::Result<(String, String), SubmissionError> {
    validate_add_options(params)?;
    decode_index(filename, bytes).map_err(|error| SubmissionError::new(error.to_string(), 400))
}

fn prepare_decoded_index(
    env: &Env,
    settings: &Settings,
    params: &Params,
    filename: &str,
    xml: &mut String,
    id: String,
) -> std::result::Result<NewJob, SubmissionError> {
    let index =
        NzbDocument::parse(xml).map_err(|_| SubmissionError::new("Invalid NZB index", 400))?;
    if !settings.allow_incomplete_nzb && index.is_incomplete() {
        return Err(SubmissionError::new(
            "NZB contains missing segment numbers or empty files",
            422,
        ));
    }
    let bytes = index.total_bytes();
    if index.files().len() > MAX_FILES || bytes > MAX_SAFE_INTEGER {
        return Err(SubmissionError::new(
            "NZB exceeds the supported file count or size",
            413,
        ));
    }
    let submitted = title_password(arg(params, "nzbname"));
    let filename = title_password(filename);
    let name = [submitted.0, filename.0, "Download"]
        .into_iter()
        .map(clean_name)
        .find(|name| !name.is_empty())
        .expect("default name");
    let submitted_category = arg(params, "cat");
    let category = if submitted_category.is_empty() {
        settings
            .map_category(
                index
                    .metadata
                    .iter()
                    .filter(|meta| {
                        ["category", "tag", "tags"]
                            .iter()
                            .any(|kind| meta.kind.eq_ignore_ascii_case(kind))
                    })
                    .flat_map(|meta| meta.value.split(',').map(str::trim)),
            )
            .unwrap_or("default")
    } else {
        let category = normalized_category(submitted_category);
        settings
            .categories
            .iter()
            .find(|name| name.eq_ignore_ascii_case(category))
            .map(String::as_str)
            .or_else(|| settings.map_category(std::iter::once(category)))
            .unwrap_or(category)
    };
    if !config::valid_category(category) {
        return Err(SubmissionError::new("Invalid category", 400));
    }
    if settings.exceeds_job_size(bytes) {
        return Err(SubmissionError::new(
            "Download exceeds the configured maximum job size",
            413,
        ));
    }
    let priority = arg(params, "priority")
        .parse::<i32>()
        .ok()
        .filter(|priority| *priority != -100)
        .unwrap_or_else(|| {
            settings
                .category_rules
                .get(category)
                .map_or(0, |rule| rule.priority)
        });
    let post_processing = arg(params, "pp")
        .parse::<u8>()
        .unwrap_or_else(|_| settings.category_processing(category));
    let explicit_password = arg(params, "password");
    let password = if explicit_password.is_empty() {
        submitted.1.or(filename.1).unwrap_or("")
    } else {
        explicit_password
    };
    if !valid_password(password) {
        return Err(SubmissionError::new("Invalid archive password", 400));
    }
    let sealed_password = if password.is_empty() {
        None
    } else {
        Some(
            config::seal(env, password.as_bytes(), id.as_bytes())
                .map_err(|_| SubmissionError::new("Could not save the archive password", 503))?,
        )
    };
    let mut job = index_job(
        std::mem::take(xml),
        &index,
        name,
        category,
        priority,
        settings.reject_duplicates,
        id,
    );
    job.post_processing = post_processing;
    job.sealed_password = sealed_password;
    Ok(job)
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
    Ok(index_job(
        xml,
        index,
        name,
        category,
        priority,
        reject_duplicates,
        job_id()?,
    ))
}

fn job_id() -> Result<String> {
    let mut random = [0; 16];
    getrandom::fill(&mut random).map_err(|_| error("could not allocate job ID"))?;
    Ok(format!("{ID_PREFIX}{}", URL_SAFE_NO_PAD.encode(random)))
}

fn index_job(
    xml: String,
    index: &NzbDocument,
    name: String,
    category: &str,
    priority: i32,
    reject_duplicates: bool,
    id: String,
) -> NewJob {
    NewJob {
        id,
        name,
        category: category.into(),
        priority,
        bytes: index.total_bytes(),
        posted_at: index
            .files()
            .iter()
            .map(|file| file.date)
            .max()
            .unwrap_or(0)
            .min(worker::Date::now().as_millis() / 1_000),
        fingerprint: reject_duplicates.then(|| fingerprint(index)),
        post_processing: coordinator::default_post_processing(),
        sealed_password: None,
        proof_fixture: None,
        xml,
    }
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

fn valid_password(password: &str) -> bool {
    password.len() <= 256 && !password.chars().any(char::is_control)
}

fn title_password(title: &str) -> (&str, Option<&str>) {
    let title = title.trim();
    let stem = if title.to_ascii_lowercase().ends_with(".nzb") {
        &title[..title.len() - 4]
    } else {
        title
    };
    for (open, close) in [("{{", "}}"), ("{", "}")] {
        if let Some((release, password)) = stem
            .strip_suffix(close)
            .and_then(|stem| stem.rsplit_once(open))
        {
            if !release.trim().is_empty() && !password.contains(['{', '}']) {
                return (release, Some(password));
            }
        }
    }
    (title, None)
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

// Some clients send the key and action alongside the NZB. After Access,
// resolve only submission fields before authorizing the action. Reuse the
// bounded form when reading files, since the body is a single-use stream.
async fn submission_form(
    req: &mut Request,
    params: &mut Params,
    header_key: bool,
) -> Result<Option<FormData>> {
    if !matches!(arg(params, "mode"), "" | "addfile" | "addurl") {
        return Ok(None);
    }
    let content = req.headers().get("content-type")?.unwrap_or_default();
    let have_key = header_key || params.contains_key("apikey") || params.contains_key("nzbkey");
    let multipart = content.starts_with("multipart/form-data");
    let limit = if multipart {
        if have_key && arg(params, "mode") == "addfile" {
            return Ok(None);
        }
        MAX_INDEX + 64 * 1024
    } else if content.starts_with("application/x-www-form-urlencoded") {
        // curl also uses this type for raw NZB bytes. Leave that stream for upload_indexes.
        if arg(params, "mode") == "addfile" {
            return Ok(None);
        }
        16 * 1024
    } else {
        return Ok(None);
    };
    let form = read_form(req, &content, limit).await?;
    if !have_key {
        if let Some(key) = form.get_field("apikey") {
            params.insert("apikey".into(), key);
        }
    }
    merge_fields(params, &form, &["mode", "output", "name"]);
    merge_fields(params, &form, UPLOAD_FIELDS);
    match arg(params, "mode") {
        "addfile" if multipart => Ok(Some(form)),
        "addurl" => Ok(None),
        _ => Err(error("Expected a file or URL submission")),
    }
}

const UPLOAD_FIELDS: &[&str] = &["nzbname", "nzo_id", "cat", "priority", "password", "pp"];

fn merge_fields(params: &mut Params, form: &FormData, fields: &[&str]) {
    for &key in fields {
        if let Some(value) = form.get_field(key) {
            params.entry(key.into()).or_insert(value);
        }
    }
}

async fn upload_indexes(mut req: Request, params: &mut Params) -> Result<Vec<(String, Vec<u8>)>> {
    let content = req.headers().get("content-type")?.unwrap_or_default();
    if !content.starts_with("multipart/form-data") {
        return Ok(vec![(
            arg(params, "name").to_owned(),
            bounded(req.stream()?, MAX_INDEX).await?,
        )]);
    }
    let form = read_form(&mut req, &content, MAX_INDEX + 64 * 1024).await?;
    merge_fields(params, &form, UPLOAD_FIELDS);
    form_indexes(&form).await
}

async fn read_form(req: &mut Request, content: &str, limit: usize) -> Result<FormData> {
    let bytes = bounded(req.stream()?, limit).await?;
    let headers = Headers::new();
    headers.set("content-type", content)?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post)
        .with_headers(headers)
        .with_body(Some(Uint8Array::from(bytes.as_slice()).into()));
    Request::new_with_init("https://upload.internal/", &init)?
        .form_data()
        .await
}

async fn form_indexes(form: &FormData) -> Result<Vec<(String, Vec<u8>)>> {
    let entries = ["name", "nzbfile"]
        .into_iter()
        .flat_map(|key| form.get_all(key).unwrap_or_default());
    let mut total = 0;
    let mut uploads = Vec::new();
    for entry in entries {
        let FormEntry::File(file) = entry else {
            continue;
        };
        total += file.size();
        if total > MAX_INDEX || uploads.len() >= MAX_UPLOAD_ENTRIES {
            return Err(error("NZB upload exceeds submission limits"));
        }
        uploads.push((file.name(), file.bytes().await?));
    }
    if uploads.is_empty() {
        return Err(error("missing NZB file"));
    }
    Ok(uploads)
}

pub(crate) async fn fetch_index(
    http: crate::outbound::Client<'_>,
    value: &str,
) -> Result<(String, Vec<u8>)> {
    index_body(http.get(value).await?).await
}

pub(crate) async fn index_body(
    (url, mut response): (url::Url, Response),
) -> Result<(String, Vec<u8>)> {
    let filename = url.path_segments().and_then(Iterator::last).unwrap_or("");
    let lower = filename.to_ascii_lowercase();
    let filename = if [".nzb", ".nzb.gz", ".nzb.bz2", ".zip", ".rar", ".7z"]
        .iter()
        .any(|suffix| lower.ends_with(suffix))
    {
        percent_decode_str(filename)
            .decode_utf8_lossy()
            .into_owned()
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

pub(crate) fn decode_index(mut name: String, bytes: Vec<u8>) -> Result<(String, String)> {
    let (suffix, decoder): (&str, Box<dyn Read>) = if bytes.starts_with(&[0x1f, 0x8b]) {
        (
            ".gz",
            Box::new(flate2::read::MultiGzDecoder::new(bytes.as_slice())),
        )
    } else if bytes.starts_with(b"BZh") {
        (
            ".bz2",
            Box::new(bzip2::read::MultiBzDecoder::new(bytes.as_slice())),
        )
    } else {
        return String::from_utf8(bytes)
            .map(|xml| (name, xml))
            .map_err(|_| error("NZB must be UTF-8 XML"));
    };
    let mut expanded = Vec::new();
    decoder
        .take(MAX_INDEX as u64 + 1)
        .read_to_end(&mut expanded)
        .map_err(|_| error("Invalid compressed NZB"))?;
    if expanded.len() > MAX_INDEX {
        return Err(error("Expanded NZB exceeds the size limit"));
    }
    let xml = String::from_utf8(expanded).map_err(|_| error("NZB must be UTF-8 XML"))?;
    if name.to_ascii_lowercase().ends_with(suffix) {
        name.truncate(name.len() - suffix.len());
    }
    Ok((name, xml))
}

use std::cell::RefCell;

use js_sys::Date;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use worker::{Env, Fetch, Headers, Method, Request, RequestInit, RequestRedirect, Result};

use crate::{bounded, error};

use super::iso8601;

const API: &str = "https://api.cloudflare.com/client/v4";

#[derive(Clone, Default, Serialize)]
pub struct Usage {
    pub configured: bool,
    pub workers: Option<Compute>,
    pub durable_objects: Option<Compute>,
    pub r2: Option<R2>,
}

#[derive(Clone, Serialize)]
pub struct Compute {
    pub operations: f64,
    pub milliseconds: f64,
}

#[derive(Clone, Default, Serialize)]
pub struct R2 {
    pub class_a_ops: f64,
    pub class_b_ops: f64,
    pub unclassified_ops: f64,
}

struct Config {
    account: String,
    token: String,
    scripts: Vec<String>,
    staging: String,
    completed: String,
}

impl Config {
    fn read(env: &Env) -> Option<Self> {
        let account = env.var("BENCHMARK_ACCOUNT_ID").ok()?.to_string();
        if account.len() != 32 || !account.bytes().all(|c| c.is_ascii_hexdigit()) {
            return None;
        }
        let token = env.secret("BENCHMARK_API_TOKEN").ok()?.to_string();
        let scripts: Vec<_> = env
            .var("BENCHMARK_WORKER_SCRIPTS")
            .ok()?
            .to_string()
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        let staging = env.var("BENCHMARK_STAGING_BUCKET").ok()?.to_string();
        let completed = env.var("BENCHMARK_COMPLETED_BUCKET").ok()?.to_string();
        if scripts.is_empty() || staging.is_empty() || completed.is_empty() || staging == completed
        {
            return None;
        }
        Some(Self {
            account,
            token,
            scripts,
            staging,
            completed,
        })
    }

    async fn post(&self, url: &str, body: Value) -> Result<Value> {
        let headers = Headers::new();
        headers.set("authorization", &format!("Bearer {}", self.token))?;
        headers.set("content-type", "application/json")?;
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(headers)
            .with_redirect(RequestRedirect::Manual)
            .with_body(Some(body.to_string().into()));
        let request = Request::new_with_init(url, &init)?;
        let signal = web_sys::AbortSignal::timeout_with_u32(8_000).into();
        let mut response = Fetch::Request(request).send_with_signal(&signal).await?;
        if response.status_code() != 200 {
            return Err(error("Cloudflare analytics unavailable"));
        }
        let bytes = bounded(response.stream()?, 128 * 1024).await?;
        serde_json::from_slice(&bytes).map_err(|_| error("Invalid Cloudflare analytics response"))
    }
}

struct CachedUsage {
    end: u64,
    refresh_after_ms: f64,
    usage: Usage,
}

thread_local! {
    static CACHE: RefCell<Option<CachedUsage>> = const { RefCell::new(None) };
}

pub async fn usage(env: &Env, start: u64, end: u64) -> Usage {
    let Some(config) = Config::read(env) else {
        return Usage::default();
    };
    if let Some(cached) = CACHE.with_borrow(|cache| {
        cache
            .as_ref()
            .filter(|cached| cached.end == end && Date::now() < cached.refresh_after_ms)
            .map(|cached| cached.usage.clone())
    }) {
        return cached;
    }

    let (workers, durable_objects, r2) = futures_util::future::join3(
        compute(&config, start, end, false),
        compute(&config, start, end, true),
        r2(&config, start, end),
    )
    .await;
    let usage = Usage {
        configured: true,
        workers: workers.ok(),
        durable_objects: durable_objects.ok(),
        r2: r2.ok(),
    };
    let complete = usage.workers.is_some() && usage.durable_objects.is_some() && usage.r2.is_some();
    let refresh_after_ms = if complete {
        f64::INFINITY
    } else {
        Date::now() + 30_000.0
    };
    CACHE.with_borrow_mut(|cache| {
        *cache = Some(CachedUsage {
            end,
            refresh_after_ms,
            usage: usage.clone(),
        });
    });
    usage
}

async fn compute(config: &Config, start: u64, end: u64, durable: bool) -> Result<Compute> {
    let (label, duration_key, object_filter) = if durable {
        ("durable_objects", "$workers.wallTimeMs", "exists")
    } else {
        ("workers", "$workers.cpuTimeMs", "is_null")
    };
    let url = format!(
        "{API}/accounts/{}/workers/observability/telemetry/query",
        config.account
    );
    let data = config.post(&url, json!({
        "queryId": format!("benchmark_{label}"),
        "timeframe": { "from": start, "to": end },
        "dry": true,
        "ignoreSeries": true,
        "view": "calculations",
        "parameters": {
            "calculations": [{ "operator": "sum", "keyType": "number", "key": duration_key }],
            "filters": [
                { "key": "$metadata.service", "type": "string", "operation": "in", "value": config.scripts.join(",") },
                { "key": "$workers.durableObjectId", "type": "string", "operation": object_filter },
                { "key": duration_key, "type": "number", "operation": "exists" }
            ]
        }
    })).await?;
    #[derive(Deserialize)]
    struct Sum {
        count: f64,
        value: f64,
    }
    if data["success"] != true {
        return Err(error("Cloudflare Workers Logs query failed"));
    }
    let aggregates: Vec<Sum> =
        serde_json::from_value(data["result"]["calculations"][0]["aggregates"].clone())
            .map_err(|_| error("Cloudflare Workers Logs totals unavailable"))?;
    // No matching logs cannot establish that the scripts had zero usage.
    let [sum] = aggregates.as_slice() else {
        return Err(error("Cloudflare Workers Logs totals unavailable"));
    };
    if sum.count <= 0.0 || sum.value < 0.0 {
        return Err(error("Invalid Cloudflare Workers Logs totals"));
    }
    Ok(Compute {
        operations: sum.count,
        milliseconds: sum.value,
    })
}

async fn r2(config: &Config, start: u64, end: u64) -> Result<R2> {
    const QUERY: &str = "
        query BucketOperations($id: string!, $start: Time!, $end: Time!, $staging: string!, $completed: string!) {
           viewer { accounts(filter: {accountTag: $id}) {
               staging: r2OperationsAdaptiveGroups(limit: 1000,
                   filter: {bucketName: $staging, datetime_geq: $start, datetime_lt: $end}) {
                   dimensions { actionType } sum { requests }
               }
               completed: r2OperationsAdaptiveGroups(limit: 1000,
                   filter: {bucketName: $completed, datetime_geq: $start, datetime_lt: $end}) {
                   dimensions { actionType } sum { requests }
               }
           } }
        }
    ";
    let data = config
        .post(
            &format!("{API}/graphql"),
            json!({
                "query": QUERY,
                "variables": {
                    "id": config.account, "start": iso8601(start)?, "end": iso8601(end)?,
                    "staging": config.staging, "completed": config.completed,
                }
            }),
        )
        .await?;
    if data["errors"]
        .as_array()
        .is_some_and(|errors| !errors.is_empty())
    {
        return Err(error("Cloudflare R2 analytics query failed"));
    }
    let account = &data["data"]["viewer"]["accounts"][0];
    let mut operations = R2::default();
    for bucket in ["staging", "completed"] {
        let rows = account[bucket]
            .as_array()
            .filter(|rows| rows.len() < 1000)
            .ok_or_else(|| error("Cloudflare R2 totals unavailable"))?;
        for row in rows {
            let action = row["dimensions"]["actionType"]
                .as_str()
                .ok_or_else(|| error("Missing R2 action"))?;
            let requests = row["sum"]["requests"]
                .as_f64()
                .filter(|value| *value >= 0.0)
                .ok_or_else(|| error("Missing R2 operation count"))?;
            operations.record(action, requests);
        }
    }
    Ok(operations)
}

impl R2 {
    fn record(&mut self, action: &str, requests: f64) {
        let normalized: String = action
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .map(|c| c.to_ascii_lowercase())
            .collect();
        match normalized.as_str() {
            "listbuckets"
            | "putbucket"
            | "listobjects"
            | "listobjectsv2"
            | "putobject"
            | "copyobject"
            | "completemultipartupload"
            | "createmultipartupload"
            | "lifecyclestoragetiertransition"
            | "listmultipartuploads"
            | "uploadpart"
            | "uploadpartcopy"
            | "listparts"
            | "putbucketencryption"
            | "putbucketcors"
            | "putbucketlifecycleconfiguration" => self.class_a_ops += requests,
            "headbucket"
            | "headobject"
            | "getobject"
            | "usagesummary"
            | "getbucketencryption"
            | "getbucketlocation"
            | "getbucketcors"
            | "getbucketlifecycleconfiguration" => {
                self.class_b_ops += requests;
            }
            "deleteobject" | "deleteobjects" | "deletebucket" | "abortmultipartupload" => {}
            _ => self.unclassified_ops += requests,
        }
    }
}

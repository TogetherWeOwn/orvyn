use std::{future::Future, time::Duration};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use futures_util::future::{select, Either};
use nzb_index::NzbDocument;
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use url::Url;
use wasm_bindgen::{prelude::*, JsCast};
use wasm_bindgen_futures::JsFuture;
use worker::{Delay, Env, Fetch, Method, Request, RequestInit, RequestRedirect, Result};

use crate::{
    api::{clean_name, decode_index, fetch_index, new_job},
    bounded,
    config::{self, Feed, FeedAction, FeedFilter, Settings, Webhook, WebhookEvent},
    coordinator::QueueCoordinator,
    db::{Db, Job},
    error, outbound,
};

const MAX_FEED_BYTES: usize = 512 * 1024;
const MAX_FEED_ITEMS: usize = 200;
const RETRIES: u8 = 5;

pub(crate) async fn timed<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    match select(
        std::pin::pin!(work),
        std::pin::pin!(Delay::from(Duration::from_secs(12))),
    )
    .await
    {
        Either::Left((result, _)) => result,
        Either::Right(_) => Err(error("integration request timed out")),
    }
}

pub(crate) struct FeedItem {
    pub identity: String,
    pub title: String,
    pub link: String,
    pub categories: Vec<String>,
    pub size: Option<u64>,
}

pub(crate) fn items(xml: &str, base: &Url) -> Result<Vec<FeedItem>> {
    let document = roxmltree::Document::parse(xml).map_err(|_| error("invalid feed XML"))?;
    let root = document.root_element();
    let (parent, kind) = match root.tag_name().name() {
        "rss" => (
            root.children()
                .find(|node| node.has_tag_name("channel"))
                .ok_or_else(|| error("missing feed channel"))?,
            "item",
        ),
        "feed" => (root, "entry"),
        _ => return Err(error("unsupported feed format")),
    };
    Ok(parent
        .children()
        .filter(|node| node.is_element() && node.tag_name().name() == kind)
        .take(MAX_FEED_ITEMS)
        .filter_map(|node| {
            let child = |name| {
                node.children()
                    .find(|child| child.is_element() && child.tag_name().name() == name)
            };
            let title = child("title")
                .and_then(|child| child.text())
                .unwrap_or("")
                .trim();
            let enclosure = child("enclosure").or_else(|| {
                node.children().find(|child| {
                    child.is_element()
                        && child.tag_name().name() == "link"
                        && child.attribute("rel") == Some("enclosure")
                })
            });
            let link = enclosure
                .and_then(|child| child.attribute("url"))
                .or_else(|| enclosure.and_then(|child| child.attribute("href")))
                .or_else(|| {
                    child("link").and_then(|child| child.attribute("href").or_else(|| child.text()))
                })?;
            let link = link.trim();
            if link.is_empty() {
                return None;
            }
            let link = base.join(link).ok()?.to_string();
            if title.is_empty() || title.len() > 1024 || !outbound::valid_url(&link) {
                return None;
            }
            let identity = child("guid")
                .or_else(|| child("id"))
                .and_then(|child| child.text())
                .filter(|item| !item.trim().is_empty())
                .unwrap_or(&link);
            let attributes = |name| {
                node.children()
                    .filter(move |child| {
                        child.is_element()
                            && child.tag_name().name() == "attr"
                            && child.attribute("name") == Some(name)
                    })
                    .filter_map(|child| child.attribute("value"))
            };
            let categories = node
                .children()
                .filter(|child| child.is_element() && child.tag_name().name() == "category")
                .filter_map(|child| child.attribute("term").or_else(|| child.text()))
                .chain(attributes("category"))
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .collect();
            let size = attributes("size")
                .chain(enclosure.and_then(|child| child.attribute("length")))
                .find_map(|size| size.trim().parse::<u64>().ok().filter(|size| *size > 0));
            Some(FeedItem {
                identity: URL_SAFE_NO_PAD.encode(Sha256::digest(identity.trim())),
                title: title.into(),
                link,
                categories,
                size,
            })
        })
        .collect())
}

struct FeedRule<'a> {
    filter: &'a FeedFilter,
    include: String,
    exclude: String,
    title: Option<Regex>,
    category: Option<Regex>,
}

#[derive(Clone, Copy, PartialEq)]
enum RuleMatch {
    No,
    Yes,
    NeedsSize,
}

impl<'a> FeedRule<'a> {
    fn new(filter: &'a FeedFilter) -> Result<Self> {
        Ok(Self {
            filter,
            include: filter.include.to_lowercase(),
            exclude: filter.exclude.to_lowercase(),
            title: config::feed_pattern(&filter.title_pattern).map_err(error)?,
            category: config::feed_pattern(&filter.category_pattern).map_err(error)?,
        })
    }

    fn matches(&self, item: &FeedItem, title: &str, size: Option<u64>) -> RuleMatch {
        if !title.contains(&self.include)
            || (!self.exclude.is_empty() && title.contains(&self.exclude))
            || self
                .title
                .as_ref()
                .is_some_and(|re| !re.is_match(&item.title))
            || self
                .category
                .as_ref()
                .is_some_and(|re| !item.categories.iter().any(|category| re.is_match(category)))
        {
            return RuleMatch::No;
        }
        match size {
            Some(size)
                if self.filter.min_bytes.is_some_and(|min| size < min)
                    || self.filter.max_bytes.is_some_and(|max| size > max) =>
            {
                RuleMatch::No
            }
            None if self.filter.min_bytes.is_some() || self.filter.max_bytes.is_some() => {
                RuleMatch::NeedsSize
            }
            _ => RuleMatch::Yes,
        }
    }
}

enum FeedSelection<'a> {
    Skip(&'static str),
    FetchForSize,
    Accept(&'a FeedFilter),
}

fn select_item<'a>(
    item: &FeedItem,
    rules: &[FeedRule<'a>],
    size: Option<u64>,
) -> FeedSelection<'a> {
    let title = item.title.to_lowercase();
    let mut accept = None;
    let mut needs_size = false;
    let mut size_dependent_accept = false;
    for rule in rules {
        let matched = rule.matches(item, &title, size);
        match (rule.filter.action, matched) {
            (FeedAction::Reject, RuleMatch::Yes) => {
                return FeedSelection::Skip("rejected");
            }
            (FeedAction::Require, RuleMatch::No) => {
                return FeedSelection::Skip("required_rule_failed");
            }
            (FeedAction::Accept, RuleMatch::Yes) => {
                accept.get_or_insert(rule.filter);
            }
            (FeedAction::Accept, RuleMatch::NeedsSize) if accept.is_none() => {
                // An earlier accept may assign a different category.
                size_dependent_accept = true;
            }
            (FeedAction::Require | FeedAction::Reject, RuleMatch::NeedsSize) => needs_size = true,
            _ => {}
        }
    }
    if accept.is_none() && !size_dependent_accept {
        FeedSelection::Skip("no_accept_rule")
    } else if needs_size || size_dependent_accept {
        FeedSelection::FetchForSize
    } else {
        accept.map_or(FeedSelection::Skip("no_accept_rule"), FeedSelection::Accept)
    }
}

fn feed_category<'a>(feed: &'a Feed, filter: &'a FeedFilter) -> &'a str {
    [filter.category.as_str(), feed.category.as_str()]
        .into_iter()
        .find(|category| !category.is_empty())
        .unwrap_or("default")
}

async fn fetch_feed(feed: &Feed) -> Result<Vec<FeedItem>> {
    timed(async {
        let (base, mut response) = outbound::get(&feed.url).await?;
        let bytes = bounded(response.stream()?, MAX_FEED_BYTES).await?;
        let xml = std::str::from_utf8(&bytes).map_err(|_| error("feed must be UTF-8"))?;
        items(xml, &base)
    })
    .await
}

fn feed_rules(feed: &Feed) -> Result<Vec<FeedRule<'_>>> {
    feed.filters
        .iter()
        .filter(|filter| !filter.disabled)
        .map(FeedRule::new)
        .collect()
}

pub async fn preview_feed(feed: &Feed) -> Result<Value> {
    let items = fetch_feed(feed).await?;
    let rules = feed_rules(feed)?;
    let entries: Vec<_> = items
        .iter()
        .take(25)
        .map(|item| {
            let (result, category) = match select_item(item, &rules, item.size) {
                FeedSelection::Skip(reason) => (reason, None),
                FeedSelection::FetchForSize => ("needs_size", None),
                FeedSelection::Accept(filter) => ("accepted", Some(feed_category(feed, filter))),
            };
            json!({"title": item.title, "result": result, "category": category})
        })
        .collect();
    Ok(json!({"entries": entries, "truncated": items.len() > entries.len()}))
}

async fn poll_feed(
    queue: &QueueCoordinator,
    db: &Db,
    settings: &Settings,
    feed: &Feed,
) -> Result<()> {
    let feed_id = URL_SAFE_NO_PAD.encode(Sha256::digest(feed.url.as_bytes()));
    let items = fetch_feed(feed).await?;
    let rules = feed_rules(feed)?;
    let mut fetched = 0;
    for item in items {
        let selection = select_item(&item, &rules, item.size);
        if matches!(selection, FeedSelection::Skip(_)) {
            continue;
        }
        if fetched == 6 {
            break;
        }
        let item_key = [feed_id.as_str().into(), item.identity.as_str().into()];
        // Reserve this attempt before fetching. Unavailable entries should
        // yield the next poll's fetch budget to other entries.
        let reserved: Option<u64> = db.sql(
            "INSERT INTO feed_items (feed, item, retry_after) VALUES (?, ?, unixepoch() + 3600)
             ON CONFLICT(feed, item) DO UPDATE SET seen = unixepoch(), retry_after = excluded.retry_after
             WHERE feed_items.retry_after != 0 AND feed_items.retry_after <= unixepoch()
             RETURNING retry_after",
            &item_key,
        )?.first(Some("retry_after")).await?;
        if reserved.is_none() {
            continue;
        }
        fetched += 1;
        let Ok((filename, bytes)) = timed(fetch_index(&item.link)).await else {
            continue;
        };
        let Ok((filename, bytes)) =
            crate::api::grab_index(filename, bytes, &crate::api::Params::new()).await
        else {
            continue;
        };
        let Ok((filename, xml)) = decode_index(filename, bytes) else {
            continue;
        };
        let Ok(index) = NzbDocument::parse(&xml) else {
            continue;
        };
        let selection = match selection {
            FeedSelection::FetchForSize => select_item(&item, &rules, Some(index.total_bytes())),
            selection => selection,
        };
        let finish_item = db.sql(
            "UPDATE feed_items SET retry_after = 0 WHERE feed = ? AND item = ?",
            &item_key,
        )?;
        if settings.exceeds_job_size(index.total_bytes())
            || (!settings.allow_incomplete_nzb && index.is_incomplete())
        {
            finish_item.run().await?;
            continue;
        }
        let FeedSelection::Accept(filter) = selection else {
            finish_item.run().await?;
            continue;
        };
        let mut names = [item.title.as_str(), filename.as_str(), "Download"];
        if feed.prefer_filename {
            names.swap(0, 1);
        }
        let name = names
            .into_iter()
            .map(clean_name)
            .find(|name| !name.is_empty())
            .expect("default title is valid");
        let category = feed_category(feed, filter);
        let category = if filter.category.is_empty() && feed.category.is_empty() {
            settings
                .map_category(item.categories.iter().map(String::as_str))
                .unwrap_or(category)
        } else {
            category
        };
        let priority = filter.priority.or(feed.priority).unwrap_or_else(|| {
            settings
                .category_rules
                .get(category)
                .map_or(0, |rule| rule.priority)
        });
        let Ok(mut job) = new_job(
            xml,
            &index,
            name,
            category,
            priority,
            settings.reject_duplicates,
        ) else {
            continue;
        };
        job.post_processing = filter
            .post_processing
            .or(feed.post_processing)
            .unwrap_or_else(|| settings.category_processing(category));
        let mut identity = Sha256::new();
        identity.update(feed_id.as_bytes());
        identity.update(item.identity.as_bytes());
        job.id = format!(
            "{}{}",
            crate::coordinator::ID_PREFIX,
            URL_SAFE_NO_PAD.encode(&identity.finalize()[..16])
        );
        queue.add(db, job).await?;
        finish_item.run().await?;
    }
    Ok(())
}

pub async fn poll(queue: &QueueCoordinator, db: &Db, settings: &Settings) -> Result<bool> {
    // Claim the latest interval boundary to catch up if its cron wake was missed.
    // An explicit poll sets next_poll to zero, which is due at any time.
    let interval = u32::from(settings.feed_poll_minutes.max(15)) * 60;
    let due: Option<u64> = db
        .sql(
            "UPDATE feed_poll SET next_poll = (unixepoch() / 900 + 1) * 900
             WHERE id = 1 AND next_poll <= CAST(unixepoch() / ?1 AS INTEGER) * ?1 RETURNING next_poll",
            &[interval.into()],
        )?
        .first(Some("next_poll"))
        .await?;
    if due.is_none() {
        return Ok(false);
    }
    let work = settings
        .feeds
        .iter()
        .filter(|feed| feed.enabled)
        .map(|feed| poll_feed(queue, db, settings, feed));
    let results = futures_util::future::join_all(work).await;
    if results.iter().any(Result::is_err) {
        worker::console_error!("One or more RSS feeds could not be processed");
    }
    db.0.prepare("DELETE FROM feed_items WHERE seen < unixepoch() - 7776000")
        .run()
        .await?;
    Ok(!results.is_empty())
}

#[derive(Deserialize)]
struct Delivery {
    job_id: String,
    attempt: u32,
    hook: String,
    sealed: String,
    payload: Option<String>,
    attempts: u8,
}

pub async fn deliver(env: &Env, db: &Db) -> Result<bool> {
    let next: Option<Delivery> =
        db.0.prepare(
            "SELECT job_id, attempt, hook, sealed, payload, attempts, next_attempt FROM webhook_deliveries
             WHERE next_attempt <= unixepoch()
             UNION ALL
             SELECT job_id, 0, hook, sealed, NULL, attempts, next_attempt FROM notification_outbox
             WHERE next_attempt <= unixepoch()
             ORDER BY next_attempt LIMIT 1",
        )
        .first(None)
        .await?;
    let Some(next) = next else {
        return Ok(db
            .0
            .prepare("SELECT 1 AS pending FROM webhook_deliveries UNION ALL SELECT 1 FROM notification_outbox LIMIT 1")
            .first::<u8>(Some("pending"))
            .await?
            .is_some());
    };
    let delivered = send_notification(env, db, &next).await.unwrap_or(false);
    let attempts = next.attempts + 1;
    // The old outbox remains readable while Workers from before the migration drain.
    let (table, key) = if next.payload.is_some() {
        (
            "webhook_deliveries",
            "job_id = ?1 AND hook = ?2 AND attempt = ?3",
        )
    } else {
        (
            "notification_outbox",
            "job_id = ?1 AND hook = ?2 AND ?3 = 0",
        )
    };
    let args = [
        next.job_id.as_str().into(),
        next.hook.as_str().into(),
        next.attempt.into(),
    ];
    if delivered || attempts >= RETRIES {
        if !delivered {
            worker::console_error!("Notification attempts exhausted");
        }
        db.sql(&format!("DELETE FROM {table} WHERE {key}"), &args)?
            .run()
            .await?;
    } else {
        db.sql(
            &format!(
                "UPDATE {table} SET attempts = ?4, next_attempt = unixepoch() + ?5 WHERE {key}"
            ),
            &[
                args[0].clone(),
                args[1].clone(),
                args[2].clone(),
                attempts.into(),
                (10u32 << attempts).into(),
            ],
        )?
        .run()
        .await?;
    }
    Ok(true)
}

async fn send_notification(env: &Env, db: &Db, next: &Delivery) -> Result<bool> {
    let settings = config::decode(env, Some(next.sealed.clone()))?;
    let hook = settings
        .webhooks
        .iter()
        .find(|hook| hook.name == next.hook)
        .ok_or_else(|| error("webhook missing from snapshot"))?;
    let key = if next.attempt == 0 {
        format!("{}-{}", next.job_id, hook.name)
    } else {
        format!("{}-{}-{}", next.job_id, next.attempt, hook.name)
    };
    let payload = if let Some(payload) = &next.payload {
        payload.clone()
    } else {
        let job = db
            .job(&next.job_id)
            .await?
            .ok_or_else(|| error("missing notification job"))?;
        job_payload(&job, &settings, job.finished.unwrap_or(job.created) * 1_000).to_string()
    };
    send(hook, &key, payload).await
}

pub fn job_payload(job: &Job, settings: &Settings, finished: u64) -> Value {
    let output_prefix = job.output_prefix.as_deref().or_else(|| {
        job.output
            .as_deref()?
            .strip_prefix(settings.completed_path.trim_end_matches('/'))?
            .strip_prefix('/')
    });
    let mut payload = json!({
        "event": if job.state == "completed" { "download.completed" } else { "download.failed" },
        "id": job.id, "name": job.name, "category": job.category,
        "output_prefix": output_prefix, "output": job.output, "bytes": job.done_bytes,
        "duration_ms": job.duration_ms(finished),
        "timestamp": timestamp(finished),
    });
    if let Some(failure) = &job.failure {
        payload["failure"] = json!(failure);
    }
    payload
}

#[derive(Deserialize)]
pub struct WebhookTest {
    pub name: String,
    #[serde(default)]
    pub event: Option<WebhookEvent>,
}

pub async fn test_webhook(hook: &Webhook, event: Option<WebhookEvent>) -> Result<bool> {
    let event = event.unwrap_or(if hook.sends(WebhookEvent::Completed) {
        WebhookEvent::Completed
    } else {
        WebhookEvent::Failed
    });
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| error("could not allocate webhook test ID"))?;
    let id = format!("test-{}", URL_SAFE_NO_PAD.encode(nonce));
    let mut payload = json!({
        "event": if event == WebhookEvent::Completed { "download.completed" } else { "download.failed" },
        "id": id, "name": "Webhook test", "category": "default", "output_prefix": null,
        "output": null, "bytes": 0, "duration_ms": 0, "test": true,
        "timestamp": timestamp(worker::Date::now().as_millis()),
    });
    if event == WebhookEvent::Failed {
        payload["failure"] = json!("Webhook test event");
    }
    send(hook, &id, payload.to_string()).await
}

fn timestamp(millis: u64) -> String {
    js_sys::Date::new(&(millis as f64).into())
        .to_iso_string()
        .into()
}

#[wasm_bindgen]
extern "C" {
    type CryptoScope;
    type Crypto;
    type SubtleCrypto;
    type CryptoKey;

    #[wasm_bindgen(method, getter)]
    fn crypto(this: &CryptoScope) -> Crypto;

    #[wasm_bindgen(method, getter)]
    fn subtle(this: &Crypto) -> SubtleCrypto;

    #[wasm_bindgen(method, catch, js_name = importKey)]
    fn import_key(
        this: &SubtleCrypto,
        format: &str,
        bytes: &js_sys::Uint8Array,
        algorithm: &JsValue,
        extractable: bool,
        usages: &js_sys::Array,
    ) -> std::result::Result<js_sys::Promise, JsValue>;

    #[wasm_bindgen(method, catch)]
    fn sign(
        this: &SubtleCrypto,
        algorithm: &str,
        key: &CryptoKey,
        bytes: &js_sys::Uint8Array,
    ) -> std::result::Result<js_sys::Promise, JsValue>;
}

async fn signature(secret: &str, payload: &str) -> Result<String> {
    let crypto = js_sys::global()
        .unchecked_into::<CryptoScope>()
        .crypto()
        .subtle();
    let algorithm = js_sys::Object::new();
    js_sys::Reflect::set(&algorithm, &"name".into(), &"HMAC".into())?;
    js_sys::Reflect::set(&algorithm, &"hash".into(), &"SHA-256".into())?;
    let usages = js_sys::Array::of1(&"sign".into());
    let key = JsFuture::from(crypto.import_key(
        "raw",
        &secret.as_bytes().into(),
        &algorithm,
        false,
        &usages,
    )?)
    .await?
    .unchecked_into();
    let signed = JsFuture::from(crypto.sign("HMAC", &key, &payload.as_bytes().into())?).await?;
    let hex: String = js_sys::Uint8Array::new(&signed)
        .to_vec()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(format!("sha256={hex}"))
}

async fn send(hook: &Webhook, key: &str, payload: String) -> Result<bool> {
    timed(async {
        if !outbound::valid_url(&hook.url) {
            return Err(error("invalid webhook URL"));
        }
        let mut init = RequestInit::new();
        let headers = worker::Headers::new();
        headers.set("content-type", "application/json")?;
        headers.set("idempotency-key", key)?;
        if let Some(secret) = hook.secret.as_deref().filter(|secret| !secret.is_empty()) {
            headers.set("x-webhook-signature", &signature(secret, &payload).await?)?;
        }
        init.with_method(Method::Post)
            .with_redirect(RequestRedirect::Manual)
            .with_headers(headers)
            .with_body(Some(payload.into()));
        let response = Fetch::Request(Request::new_with_init(&hook.url, &init)?)
            .send()
            .await?;
        Ok((200..300).contains(&response.status_code()))
    })
    .await
}

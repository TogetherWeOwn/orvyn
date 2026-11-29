use std::{future::Future, time::Duration};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use futures_util::future::{select, Either};
use nzb_index::NzbDocument;
use roxmltree::Node;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use url::Url;
use worker::{Delay, Env, Fetch, Method, Request, RequestInit, RequestRedirect, Result};

use crate::{
    api::{clean_name, fetch_index, new_job},
    bounded,
    config::{self, Feed, Settings},
    coordinator::QueueCoordinator,
    db::Db,
    error, outbound,
};

const MAX_FEED_BYTES: usize = 512 * 1024;
const MAX_FEED_ITEMS: usize = 200;
const RETRIES: u8 = 5;

async fn timed<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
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

struct FeedItem {
    identity: String,
    title: String,
    link: String,
}

fn items(xml: &str, base: &Url) -> Result<Vec<FeedItem>> {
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
            let link = child("enclosure")
                .and_then(|child| child.attribute("url"))
                .or_else(|| {
                    node.children()
                        .find(|child| {
                            child.is_element()
                                && child.tag_name().name() == "link"
                                && child.attribute("rel") == Some("enclosure")
                        })
                        .and_then(|child| child.attribute("href"))
                })
                .or_else(|| {
                    child("link").and_then(|child| child.attribute("href").or_else(|| child.text()))
                })?;
            let link = base.join(link.trim()).ok()?.to_string();
            if title.is_empty() || title.len() > 1024 || !outbound::valid_url(&link) {
                return None;
            }
            let identity = child("guid")
                .or_else(|| child("id"))
                .and_then(|child: Node<'_, '_>| child.text())
                .filter(|item| !item.trim().is_empty())
                .unwrap_or(&link);
            Some(FeedItem {
                identity: URL_SAFE_NO_PAD.encode(Sha256::digest(identity.trim())),
                title: title.into(),
                link,
            })
        })
        .collect())
}

async fn poll_feed(
    queue: &QueueCoordinator,
    db: &Db,
    settings: &Settings,
    feed: &Feed,
) -> Result<()> {
    let feed_id = URL_SAFE_NO_PAD.encode(Sha256::digest(feed.url.as_bytes()));
    let items = timed(async {
        let (base, mut response) = outbound::get(&feed.url).await?;
        let bytes = bounded(response.stream()?, MAX_FEED_BYTES).await?;
        let xml = std::str::from_utf8(&bytes).map_err(|_| error("feed must be UTF-8"))?;
        items(xml, &base)
    })
    .await?;

    let rules = feed
        .filters
        .iter()
        .map(|rule| {
            (
                rule.include.to_lowercase(),
                rule.exclude.to_lowercase(),
                rule.category.as_str(),
            )
        })
        .collect::<Vec<_>>();
    let mut fetched = 0;
    for item in items {
        let text = item.title.to_lowercase();
        let Some((_, _, category)) = rules.iter().find(|(include, exclude, _)| {
            text.contains(include) && (exclude.is_empty() || !text.contains(exclude))
        }) else {
            continue;
        };
        let seen: Option<u64> = db
            .sql(
                "SELECT seen FROM feed_items WHERE feed = ? AND item = ?
                 AND (retry_after = 0 OR retry_after > unixepoch())",
                &[feed_id.as_str().into(), item.identity.as_str().into()],
            )?
            .first(Some("seen"))
            .await?;
        if seen.is_some() {
            continue;
        }
        if fetched == 6 {
            break;
        }
        fetched += 1;
        let item_key = [feed_id.as_str().into(), item.identity.as_str().into()];
        // Reserve this attempt before fetching. Unavailable entries should
        // yield the next poll's fetch budget to other entries.
        db.sql(
            "INSERT INTO feed_items (feed, item, retry_after) VALUES (?, ?, unixepoch() + 3600)
             ON CONFLICT(feed, item) DO UPDATE SET seen = unixepoch(), retry_after = excluded.retry_after",
            &item_key,
        )?.run().await?;
        let Ok((filename, bytes)) = timed(fetch_index(&item.link)).await else {
            continue;
        };
        let Ok(xml) = String::from_utf8(bytes) else {
            continue;
        };
        let Ok(index) = NzbDocument::parse(&xml) else {
            continue;
        };
        let name = [item.title.as_str(), filename.as_str(), "Download"]
            .into_iter()
            .map(clean_name)
            .find(|name| !name.is_empty())
            .expect("default title is valid");
        let category = if category.is_empty() {
            "default"
        } else {
            category
        };
        let priority = settings
            .category_rules
            .get(category)
            .map_or(0, |rule| rule.priority);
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
        let mut identity = Sha256::new();
        identity.update(feed_id.as_bytes());
        identity.update(item.identity.as_bytes());
        job.id = format!(
            "{}{}",
            crate::coordinator::ID_PREFIX,
            URL_SAFE_NO_PAD.encode(&identity.finalize()[..16])
        );
        queue.add(db, job).await?;
        db.sql(
            "UPDATE feed_items SET retry_after = 0 WHERE feed = ? AND item = ?",
            &item_key,
        )?
        .run()
        .await?;
    }
    Ok(())
}

pub async fn poll(queue: &QueueCoordinator, env: &Env, db: &Db) -> Result<bool> {
    let due: Option<u64> =
        db.0.prepare(
            "UPDATE feed_poll SET next_poll = unixepoch() + 900
        WHERE id = 1 AND next_poll <= unixepoch() RETURNING next_poll",
        )
        .first(Some("next_poll"))
        .await?;
    if due.is_none() {
        return Ok(false);
    }
    let settings = config::current(env, db).await?;
    let work = settings
        .feeds
        .iter()
        .map(|feed| poll_feed(queue, db, &settings, feed));
    let results = futures_util::future::join_all(work).await;
    if results.iter().any(Result::is_err) {
        worker::console_error!("One or more RSS feeds could not be processed");
    }
    db.0.prepare("DELETE FROM feed_items WHERE seen < unixepoch() - 7776000")
        .run()
        .await?;
    Ok(!settings.feeds.is_empty())
}

#[derive(Deserialize)]
struct Delivery {
    job_id: String,
    hook: String,
    sealed: String,
    attempts: u8,
}

pub async fn deliver(env: &Env, db: &Db) -> Result<bool> {
    let next: Option<Delivery> =
        db.0.prepare(
            "SELECT job_id, hook, sealed, attempts
        FROM notification_outbox WHERE next_attempt <= unixepoch() ORDER BY next_attempt LIMIT 1",
        )
        .first(None)
        .await?;
    let Some(next) = next else {
        return Ok(db
            .0
            .prepare("SELECT 1 AS pending FROM notification_outbox LIMIT 1")
            .first::<u8>(Some("pending"))
            .await?
            .is_some());
    };
    let delivered = send_notification(env, db, &next).await.unwrap_or(false);
    let attempts = next.attempts + 1;
    let args = [next.job_id.as_str().into(), next.hook.as_str().into()];
    if delivered || attempts >= RETRIES {
        if !delivered {
            worker::console_error!("Notification attempts exhausted");
        }
        db.sql(
            "DELETE FROM notification_outbox WHERE job_id = ? AND hook = ?",
            &args,
        )?
        .run()
        .await?;
    } else {
        db.sql(
            "UPDATE notification_outbox SET attempts = ?, next_attempt = unixepoch() + ?
            WHERE job_id = ? AND hook = ?",
            &[
                attempts.into(),
                (10u32 << attempts).into(),
                args[0].clone(),
                args[1].clone(),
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
    let job = db
        .job(&next.job_id)
        .await?
        .ok_or_else(|| error("missing notification job"))?;
    let event = format!("download.{}", job.state);
    let key = format!("{}-{}", job.id, hook.name);
    let payload = json!({
        "event": event, "id": job.id, "name": job.name,
        "category": job.category, "output": job.output,
    })
    .to_string();
    timed(async {
        if !outbound::valid_url(&hook.url) {
            return Err(error("invalid webhook URL"));
        }
        let mut init = RequestInit::new();
        let headers = worker::Headers::new();
        headers.set("content-type", "application/json")?;
        headers.set("idempotency-key", &key)?;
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

use std::{collections::HashSet, future::Future, sync::OnceLock, time::Duration};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::DateTime;
use futures_util::{
    future::{select, Either},
    stream, StreamExt,
};
use nzb_core::observability::{self, FeedPreviewDegradation};
use nzb_index::NzbDocument;
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use url::Url;
use wasm_bindgen::{prelude::*, JsCast};
use wasm_bindgen_futures::JsFuture;
use worker::{Delay, Env, Method, Request, Response, Result, WorkerVersionMetadata};

use crate::{
    api::{clean_name, decode_index, failure, fetch_index, new_job, success},
    bounded,
    config::{self, Feed, FeedAction, FeedFilter, Settings, Webhook, WebhookEvent},
    coordinator::{self, Command, NewJob, QueueCoordinator},
    db::{Db, Job},
    error, outbound,
};

const MAX_FEED_BYTES: usize = 512 * 1024;
const MAX_FEED_ITEMS: usize = 200;
const FEED_SOURCES_IN_FLIGHT: usize = 2;
// Cap the actual JSON bind value, including any expansion from escaped titles.
const MAX_SKIP_ACTIVITY_BYTES: usize = 256 * 1024;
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
    pub published: Option<i64>,
    pub password: bool,
    episode: Option<(u16, u16)>,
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
            let published = ["pubDate", "published", "updated"]
                .into_iter()
                .filter_map(|field| child(field).and_then(|element| element.text()))
                .find_map(|value| {
                    DateTime::parse_from_rfc2822(value.trim())
                        .or_else(|_| DateTime::parse_from_rfc3339(value.trim()))
                        .ok()
                        .map(|date| date.timestamp())
                });
            let number = |name| attributes(name).find_map(|value| value.parse::<u16>().ok());
            Some(FeedItem {
                identity: URL_SAFE_NO_PAD.encode(Sha256::digest(identity.trim())),
                title: title.into(),
                link,
                categories,
                size,
                published,
                password: attributes("password").any(|value| value == "1"),
                episode: number("season").zip(number("episode")),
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

    fn matches(&self, item: &FeedItem, title: &str, size: Option<u64>, now: i64) -> RuleMatch {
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
        if self.filter.min_age_hours.is_some() || self.filter.max_age_hours.is_some() {
            let Some(published) = item.published else {
                return RuleMatch::No;
            };
            let age = now.saturating_sub(published).max(0);
            if self
                .filter
                .min_age_hours
                .is_some_and(|hours| age < i64::from(hours) * 3600)
                || self
                    .filter
                    .max_age_hours
                    .is_some_and(|hours| age > i64::from(hours) * 3600)
            {
                return RuleMatch::No;
            }
        }
        if let Some(floor) = &self.filter.episode {
            let title_parts = title_episode(&item.title);
            let episode = item
                .episode
                .or_else(|| title_parts.map(|(_, episode)| episode));
            if episode.is_none_or(|episode| episode < (floor.season, floor.episode))
                || (!floor.show.is_empty()
                    && normalize_show(title_parts.map_or(&item.title, |(show, _)| show))
                        != normalize_show(&floor.show))
            {
                return RuleMatch::No;
            }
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

fn normalize_show(title: &str) -> String {
    title
        .split(|c: char| c.is_whitespace() || matches!(c, '.' | '_' | '-'))
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn title_episode(title: &str) -> Option<(&str, (u16, u16))> {
    static EPISODE: OnceLock<Regex> = OnceLock::new();
    let pattern = EPISODE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:^|[ ._-])(?:s([0-9]{1,4})e([0-9]{1,4})|([0-9]{1,4})x([0-9]{1,4}))(?:[^0-9]|$)",
        )
        .expect("valid episode pattern")
    });
    let matched = pattern.captures(title)?;
    let season = matched
        .get(1)
        .or_else(|| matched.get(3))?
        .as_str()
        .parse()
        .ok()?;
    let episode = matched
        .get(2)
        .or_else(|| matched.get(4))?
        .as_str()
        .parse()
        .ok()?;
    Some((&title[..matched.get(0)?.start()], (season, episode)))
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
    now: i64,
) -> FeedSelection<'a> {
    let title = item.title.to_lowercase();
    let mut accept = None;
    let mut needs_size = false;
    let mut size_dependent_accept = false;
    for rule in rules {
        let matched = rule.matches(item, &title, size, now);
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

fn feed_category<'a>(
    settings: &'a Settings,
    feed: &'a Feed,
    filter: &'a FeedFilter,
    item: &FeedItem,
) -> &'a str {
    [filter.category.as_str(), feed.category.as_str()]
        .into_iter()
        .find(|category| !category.is_empty())
        .or_else(|| settings.map_category(item.categories.iter().map(String::as_str)))
        .unwrap_or("default")
}

async fn fetch_source(http: outbound::Client<'_>, url: &str) -> Result<Vec<FeedItem>> {
    timed(async {
        let (base, mut response) = http.get(url).await?;
        let bytes = bounded(response.stream()?, MAX_FEED_BYTES).await?;
        let xml = std::str::from_utf8(&bytes).map_err(|_| error("feed must be UTF-8"))?;
        items(xml, &base)
    })
    .await
}

struct FetchedFeed {
    items: Vec<FeedItem>,
    total_sources: usize,
    unavailable_sources: usize,
}

impl FetchedFeed {
    fn require_available(&self) -> Result<()> {
        if self.unavailable_sources == self.total_sources {
            return Err(error("saved feed sources unavailable"));
        }
        Ok(())
    }

    fn into_items(self) -> Result<Vec<FeedItem>> {
        self.require_available()?;
        Ok(self.items)
    }
}

async fn fetch_feed(http: outbound::Client<'_>, feed: &Feed) -> Result<FetchedFeed> {
    let cleanup = config::feed_pattern(&feed.title_cleanup).map_err(error)?;
    let mut items = Vec::new();
    let mut identities = HashSet::new();
    let mut links = HashSet::new();
    let mut unavailable = 0;
    // Keep source precedence for IDs and links when a mirror responds first.
    let mut sources = stream::iter(std::iter::once(&feed.url).chain(&feed.alternate_urls))
        .map(|url| fetch_source(http, url))
        .buffered(FEED_SOURCES_IN_FLIGHT);
    while let Some(result) = sources.next().await {
        let Ok(entries) = result else {
            unavailable += 1;
            continue;
        };
        for mut item in entries {
            if !identities.insert(item.identity.clone()) || !links.insert(item.link.clone()) {
                continue;
            }
            if let Some(pattern) = &cleanup {
                let title = pattern.replace_all(&item.title, "");
                let title = title.trim();
                if !title.is_empty() {
                    item.title = title.to_owned();
                }
            }
            items.push(item);
        }
    }
    Ok(FetchedFeed {
        items,
        total_sources: 1 + feed.alternate_urls.len(),
        unavailable_sources: unavailable,
    })
}

fn feed_rules(feed: &Feed) -> Result<Vec<FeedRule<'_>>> {
    feed.filters
        .iter()
        .filter(|filter| !filter.disabled)
        .map(FeedRule::new)
        .collect()
}

fn now_seconds() -> i64 {
    (worker::Date::now().as_millis() / 1_000) as i64
}

fn feed_id(feed: &Feed) -> String {
    // Retain the published ledger identity for existing single-URL feeds.
    URL_SAFE_NO_PAD.encode(Sha256::digest(feed.url.as_bytes()))
}

pub(crate) fn source_job_id(source: &str, item: &[u8]) -> String {
    let mut identity = Sha256::new();
    identity.update(source.as_bytes());
    identity.update(item);
    format!(
        "{}{}",
        coordinator::ID_PREFIX,
        URL_SAFE_NO_PAD.encode(&identity.finalize()[..16])
    )
}

fn preview_entries(fetched: &FetchedFeed, settings: &Settings, feed: &Feed) -> Result<Value> {
    fetched.require_available()?;
    let rules = feed_rules(feed)?;
    let now = now_seconds();
    let entries: Vec<_> = fetched.items
        .iter()
        .take(25)
        .map(|item| {
            let (result, category) = match select_item(item, &rules, item.size, now) {
                FeedSelection::Skip(reason) => (reason, None),
                FeedSelection::FetchForSize => ("needs_size", None),
                FeedSelection::Accept(filter) => ("accepted", Some(feed_category(settings, feed, filter, item))),
            };
            json!({"id": item.identity, "title": item.title, "result": result, "category": category})
        })
        .collect();
    Ok(
        json!({"entries": entries, "truncated": fetched.items.len() > entries.len(), "unavailable_sources": fetched.unavailable_sources}),
    )
}

async fn preview_feed(env: &Env, settings: &Settings, feed: &Feed) -> Result<Response> {
    let Ok(fetched) = fetch_feed(outbound::Client::new(env, settings), feed).await else {
        return failure("Could not read the saved RSS or Atom feed", 502);
    };
    let response = match preview_entries(&fetched, settings, feed) {
        Ok(preview) => Response::from_json(&preview),
        Err(_) => failure("Could not read the saved RSS or Atom feed", 502),
    }?;
    if fetched.unavailable_sources > 0 {
        let deployment_tag = env
            .get_binding::<WorkerVersionMetadata>("WORKER_VERSION")
            .ok()
            .map(|version| version.tag());
        observability::feed_preview_degradation(
            FeedPreviewDegradation {
                total_sources: fetched.total_sources,
                unavailable_sources: fetched.unavailable_sources,
            },
            response.status_code(),
            deployment_tag.as_deref(),
        );
    }
    Ok(response)
}

fn feed_job(
    settings: &Settings,
    feed: &Feed,
    filter: &FeedFilter,
    item: &FeedItem,
    filename: &str,
    xml: String,
    index: &NzbDocument,
) -> Result<NewJob> {
    let mut names = [item.title.as_str(), filename];
    if feed.prefer_filename {
        names.swap(0, 1);
    }
    let name = std::iter::once(filter.job_name.as_str())
        .chain(names)
        .chain(["Download"])
        .map(clean_name)
        .find(|name| !name.is_empty())
        .expect("default title is valid");
    let category = feed_category(settings, feed, filter, item);
    let priority = filter.priority.or(feed.priority).unwrap_or_else(|| {
        settings
            .category_rules
            .get(category)
            .map_or(0, |rule| rule.priority)
    });
    let mut job = new_job(
        xml,
        index,
        name,
        category,
        priority,
        settings.reject_duplicates && !feed.fetch_duplicates,
    )?;
    job.post_processing = filter
        .post_processing
        .or(feed.post_processing)
        .unwrap_or_else(|| settings.category_processing(category));
    job.id = source_job_id(&feed_id(feed), item.identity.as_bytes());
    Ok(job)
}

#[derive(Deserialize)]
struct FeedRequest {
    name: String,
    #[serde(default)]
    id: String,
}

pub async fn serve_feed(mut req: Request, env: &Env, db: &Db, path: &str) -> Result<Response> {
    let Ok(bytes) = bounded(req.stream()?, 4096).await else {
        return failure("Feed request exceeds the size limit", 413);
    };
    let Ok(input) = serde_json::from_slice::<FeedRequest>(&bytes) else {
        return failure("Provide a saved feed name", 400);
    };
    let settings = config::current(env, db).await?;
    let Some(feed) = settings.feeds.iter().find(|feed| feed.name == input.name) else {
        return failure("Unknown feed", 404);
    };
    let key = feed_id(feed);
    match path {
        "/api/feeds/preview" => preview_feed(env, &settings, feed).await,
        "/api/feeds/activity" if req.method() == Method::Delete => {
            let args = [key.into()];
            db.0.batch(vec![
                db.sql(
                    "DELETE FROM feed_items WHERE feed = ? AND retry_after = -1",
                    &args,
                )?,
                db.sql(
                    "UPDATE feed_items SET outcome = NULL, title = NULL WHERE feed = ?",
                    &args,
                )?,
            ])
            .await?;
            success()
        }
        "/api/feeds/activity" => {
            let entries = db
                .sql(
                    "SELECT item AS id, title, outcome AS result, seen FROM feed_items
                 WHERE feed = ? AND outcome IS NOT NULL ORDER BY seen DESC, item LIMIT 100",
                    &[key.into()],
                )?
                .all()
                .await?
                .results::<Value>()?;
            Response::from_json(&json!({"entries": entries}))
        }
        "/api/feeds/grab" => {
            if input.id.len() != 43 {
                return failure("Select an entry from the saved feed preview", 400);
            }
            let Ok(items) = fetch_feed(outbound::Client::new(env, &settings), feed)
                .await
                .and_then(FetchedFeed::into_items)
            else {
                return failure("Could not read the saved RSS or Atom feed", 502);
            };
            let Some(item) = items
                .into_iter()
                .take(25)
                .find(|item| item.identity == input.id)
            else {
                return failure("Entry is no longer in the feed preview", 404);
            };
            let Ok((filename, bytes)) = timed(fetch_index(
                outbound::Client::new(env, &settings),
                &item.link,
            ))
            .await
            else {
                return failure("Could not download the selected NZB", 502);
            };
            let Ok((filename, bytes)) =
                crate::api::grab_index(env, filename, bytes, &crate::api::Params::new()).await
            else {
                return failure("Could not read the selected NZB", 400);
            };
            let Ok((filename, xml)) = decode_index(filename, bytes) else {
                return failure("Could not decode the selected NZB", 400);
            };
            let Ok(index) = NzbDocument::parse(&xml) else {
                return failure("Invalid NZB", 400);
            };
            if settings.exceeds_job_size(index.total_bytes()) {
                return failure("Download exceeds the configured maximum job size", 413);
            }
            if !settings.allow_incomplete_nzb && index.is_incomplete() {
                return failure("The selected NZB is incomplete", 400);
            }
            let rules = feed_rules(feed)?;
            let fallback = FeedFilter::default();
            let filter = match select_item(&item, &rules, Some(index.total_bytes()), now_seconds())
            {
                FeedSelection::Accept(filter) => filter,
                _ => &fallback,
            };
            let Ok(job) = feed_job(&settings, feed, filter, &item, &filename, xml, &index) else {
                return failure("NZB exceeds the supported file count or size", 413);
            };
            let id = job.id.clone();
            if !coordinator::command(env, Command::Add(job)).await? {
                return failure("This download is already queued or completed", 409);
            }
            db.sql(
                "INSERT INTO feed_items (feed, item, title, outcome) VALUES (?, ?, ?, 'queued_manually')
                 ON CONFLICT(feed, item) DO UPDATE SET seen = unixepoch(), retry_after = 0,
                    title = excluded.title, outcome = excluded.outcome",
                &[key.into(), item.identity.into(), item.title.into()],
            )?.run().await?;
            Response::from_json(&json!({"status": true, "nzo_ids": [id]}))
        }
        _ => failure("Unknown feed action", 404),
    }
}

async fn poll_feed(
    queue: &QueueCoordinator,
    env: &Env,
    db: &Db,
    settings: &Settings,
    feed: &Feed,
) -> Result<()> {
    let feed_id = feed_id(feed);
    let items = fetch_feed(outbound::Client::new(env, settings), feed)
        .await?
        .into_items()?;
    let rules = feed_rules(feed)?;
    let now = now_seconds();
    let mut candidates = Vec::new();
    let mut skipped = Vec::new();
    for item in items {
        let selection = select_item(&item, &rules, item.size, now);
        if let FeedSelection::Skip(reason) = selection {
            skipped.push((item.identity, item.title, reason));
        } else {
            candidates.push((item, selection));
        }
    }

    // Only zero is terminal. A soft rejection can become eligible, and a
    // pending retry can become due while earlier entries are being fetched.
    let consumed = if candidates.is_empty() {
        HashSet::new()
    } else {
        #[derive(Deserialize)]
        struct ConsumedItem {
            item: String,
        }

        let ids: Vec<_> = candidates
            .iter()
            .map(|(item, _)| item.identity.as_str())
            .collect();
        let ids = serde_json::to_string(&ids).map_err(|_| error("could not encode feed items"))?;
        db.sql(
            "SELECT item FROM feed_items
             WHERE feed = ?1 AND retry_after = 0 AND item IN (SELECT value FROM json_each(?2))",
            &[feed_id.as_str().into(), ids.into()],
        )?
        .all()
        .await?
        .results::<ConsumedItem>()?
        .into_iter()
        .map(|row| row.item)
        .collect()
    };

    let mut fetched = 0;
    for (item, selection) in candidates {
        if fetched == 6 {
            break;
        }
        if consumed.contains(&item.identity) {
            continue;
        }
        let item_key = [
            wasm_bindgen::JsValue::from_str(&feed_id),
            item.identity.as_str().into(),
        ];
        // The atomic reservation also covers grabs that finish after the lookup.
        let reserved: Option<u64> = db
            .sql(
                "INSERT INTO feed_items (feed, item, retry_after, title, outcome)
             VALUES (?, ?, unixepoch() + 3600, ?, 'fetch_failed')
             ON CONFLICT(feed, item) DO UPDATE SET seen = unixepoch(), title = excluded.title,
                outcome = excluded.outcome, retry_after = excluded.retry_after
             WHERE feed_items.retry_after != 0 AND feed_items.retry_after <= unixepoch()
             RETURNING retry_after",
                &[
                    item_key[0].clone(),
                    item_key[1].clone(),
                    item.title.as_str().into(),
                ],
            )?
            .first(Some("retry_after"))
            .await?;
        let Some(reserved) = reserved else {
            continue;
        };
        fetched += 1;
        let Ok((filename, bytes)) = timed(fetch_index(
            outbound::Client::new(env, settings),
            &item.link,
        ))
        .await
        else {
            continue;
        };
        let Ok((filename, bytes)) =
            crate::api::grab_index(env, filename, bytes, &crate::api::Params::new()).await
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
            FeedSelection::FetchForSize => {
                select_item(&item, &rules, Some(index.total_bytes()), now)
            }
            selection => selection,
        };
        let outcome = if settings.exceeds_job_size(index.total_bytes()) {
            "job_size_limit"
        } else if !settings.allow_incomplete_nzb && index.is_incomplete() {
            "incomplete_index"
        } else {
            match selection {
                FeedSelection::Skip(reason) => reason,
                FeedSelection::Accept(filter) => {
                    match feed_job(settings, feed, filter, &item, &filename, xml, &index) {
                        Ok(job) => {
                            if queue.add(db, job).await? {
                                "queued"
                            } else {
                                "duplicate"
                            }
                        }
                        Err(_) => "invalid_index",
                    }
                }
                FeedSelection::FetchForSize => unreachable!("decoded NZB size is available"),
            }
        };
        db.sql(
            "UPDATE feed_items SET retry_after = 0, outcome = ?3, title = ?5
             WHERE feed = ?1 AND item = ?2 AND retry_after = ?4",
            &[
                item_key[0].clone(),
                item_key[1].clone(),
                outcome.into(),
                (reserved as f64).into(),
                item.title.as_str().into(),
            ],
        )?
        .run()
        .await?;
    }

    let mut skipped = skipped.iter().peekable();
    while let Some(first) = skipped.next() {
        let encode = |item: &(String, String, &str)| {
            serde_json::to_string(item).map_err(|_| error("could not encode feed activity"))
        };
        let mut records = String::from("[");
        records.push_str(&encode(first)?);
        while let Some(item) = skipped.peek() {
            let record = encode(item)?;
            // Reserve room for the comma and closing bracket. A single item
            // always fits: the parser caps titles and hashes the item ID.
            if records.len() + record.len() + 2 > MAX_SKIP_ACTIVITY_BYTES {
                break;
            }
            records.push(',');
            records.push_str(&record);
            skipped.next();
        }
        records.push(']');
        db.sql(
            "INSERT INTO feed_items (feed, item, title, outcome, retry_after)
             SELECT ?1, value ->> 0, value ->> 1, value ->> 2, -1 FROM json_each(?2) WHERE true
             ON CONFLICT(feed, item) DO UPDATE SET seen = unixepoch(), title = excluded.title,
                outcome = excluded.outcome
             WHERE feed_items.retry_after = -1
                AND (feed_items.outcome != excluded.outcome OR feed_items.title != excluded.title)",
            &[feed_id.as_str().into(), records.into()],
        )?
        .run()
        .await?;
    }
    Ok(())
}

pub async fn poll(
    queue: &QueueCoordinator,
    env: &Env,
    db: &Db,
    settings: &Settings,
    next_poll: Option<i64>,
    observed_at: i64,
) -> Result<bool> {
    if !settings.feeds.iter().any(|feed| feed.enabled) {
        return Ok(false);
    }
    // Claim the latest interval boundary to catch up if its cron wake was missed.
    // An explicit poll sets next_poll to zero, which is due at any time.
    let interval = i32::from(settings.feed_poll_minutes.max(15)) * 60;
    let interval_seconds = i64::from(interval);
    let boundary = observed_at / interval_seconds * interval_seconds;
    let should_claim = next_poll.is_some_and(|next| next <= boundary);
    if let Some(observation) = nzb_core::observability::current() {
        observation.set_rss_claim_attempted(should_claim);
    }
    if !should_claim {
        return Ok(false);
    }
    // Recheck with D1's current clock and deadline. Concurrent wakes can share
    // the same snapshot, but only the UPDATE winner polls the feeds.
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
        .map(|feed| poll_feed(queue, env, db, settings, feed));
    let results: Vec<_> = stream::iter(work).buffer_unordered(2).collect().await;
    let failed = results.iter().filter(|result| result.is_err()).count();
    if failed > 0 {
        nzb_core::observability::note("rss_feed_processing_failed");
    }
    if !results.is_empty()
        && !settings.notifications.is_empty()
        && crate::notifications::events::poll_result(env, db, results.len(), failed)
            .await
            .is_err()
    {
        nzb_core::observability::note("rss_notification_write_failed");
    }
    db.prepare("DELETE FROM feed_items WHERE seen < unixepoch() - 7776000")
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
    next_attempt: u64,
    due: u8,
}

pub(crate) const WEBHOOK_DEADLINE_SQL: &str = "SELECT min(next_attempt) AS deadline FROM (
        SELECT min(next_attempt) AS next_attempt FROM webhook_deliveries
        UNION ALL SELECT min(next_attempt) FROM notification_outbox
    )";

pub async fn deliver(env: &Env, db: &Db, settings: &Settings) -> Result<Option<u64>> {
    let next: Option<Delivery> = db
        .prepare(
            "SELECT job_id, attempt, hook, sealed, payload, attempts, next_attempt,
                next_attempt <= unixepoch() AS due FROM webhook_deliveries
             UNION ALL
             SELECT job_id, 0, hook, sealed, NULL, attempts, next_attempt,
                next_attempt <= unixepoch() FROM notification_outbox
             ORDER BY next_attempt LIMIT 1",
        )
        .first(None)
        .await?;
    let Some(next) = next else {
        return Ok(None);
    };
    if next.due == 0 {
        return Ok(Some(next.next_attempt));
    }
    deliver_one(env, db, settings, next).await
}

/// Attempts one delivery, then records its outcome and reads the next wake
/// deadline in a single D1 batch.
async fn deliver_one(
    env: &Env,
    db: &Db,
    settings: &Settings,
    next: Delivery,
) -> Result<Option<u64>> {
    let delivered = send_notification(env, db, outbound::Client::new(env, settings), &next)
        .await
        .unwrap_or(false);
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
    let finish = if delivered || attempts >= RETRIES {
        if !delivered {
            nzb_core::observability::note("notification_delivery_exhausted");
        }
        db.sql(&format!("DELETE FROM {table} WHERE {key}"), &args)?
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
    };
    #[derive(Deserialize)]
    struct Deadline {
        deadline: Option<u64>,
    }
    // The deadline read sees the finish write: a batch runs in order in one transaction.
    let results =
        db.0.batch(vec![finish, db.prepare(WEBHOOK_DEADLINE_SQL)])
            .await?;
    let [_, deadline] = <[worker::D1Result; 2]>::try_from(results)
        .map_err(|_| error("missing webhook deadline result"))?;
    Ok(deadline
        .results::<Deadline>()?
        .pop()
        .and_then(|row| row.deadline))
}

async fn send_notification(
    env: &Env,
    db: &Db,
    http: outbound::Client<'_>,
    next: &Delivery,
) -> Result<bool> {
    // Hooks of one job share a sealed snapshot, so back-to-back deliveries decode it once.
    let settings = config::decode_cached(env, "webhook", Some(next.sealed.clone()))?;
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
    send(http, hook, &key, payload).await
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
    if let Some(failure) = job.failure_message() {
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

pub async fn test_webhook(
    http: outbound::Client<'_>,
    hook: &Webhook,
    event: Option<WebhookEvent>,
) -> Result<bool> {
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
    send(http, hook, &id, payload.to_string()).await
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

pub(crate) async fn signature(secret: &str, payload: &str) -> Result<String> {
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

async fn send(
    http: outbound::Client<'_>,
    hook: &Webhook,
    key: &str,
    payload: String,
) -> Result<bool> {
    timed(async {
        if !outbound::valid_url(&hook.url) {
            return Err(error("invalid webhook URL"));
        }
        let headers = worker::Headers::new();
        headers.set("content-type", "application/json")?;
        headers.set("idempotency-key", key)?;
        if let Some(secret) = hook.secret.as_deref().filter(|secret| !secret.is_empty()) {
            headers.set("x-webhook-signature", &signature(secret, &payload).await?)?;
        }
        let response = http
            .send(&hook.url, Method::Post, headers, payload.as_bytes())
            .await?;
        Ok((200..300).contains(&response.status_code()))
    })
    .await
}

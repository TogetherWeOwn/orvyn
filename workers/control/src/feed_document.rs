//! Feed and indexer response parsing that touches no Worker API, so native tests can run it.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::DateTime;
use roxmltree::Document;
use sha2::{Digest, Sha256};
use url::Url;

pub const MAX_FEED_ITEMS: usize = 200;

#[cfg(test)]
thread_local! {
    pub static PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The one place a feed or indexer response becomes an XML document.
pub fn parse(xml: &str) -> Option<Document<'_>> {
    #[cfg(test)]
    PARSES.with(|parses| parses.set(parses.get() + 1));
    Document::parse(xml).ok()
}

pub struct FeedItem {
    pub identity: String,
    pub title: String,
    pub link: String,
    pub categories: Vec<String>,
    pub size: Option<u64>,
    pub published: Option<i64>,
    pub password: bool,
    pub episode: Option<(u16, u16)>,
}

pub fn feed_items(
    document: &Document<'_>,
    base: &Url,
    valid_url: impl Fn(&str) -> bool,
) -> Result<Vec<FeedItem>, &'static str> {
    let root = document.root_element();
    let (parent, kind) = match root.tag_name().name() {
        "rss" => (
            root.children()
                .find(|node| node.has_tag_name("channel"))
                .ok_or("missing feed channel")?,
            "item",
        ),
        "feed" => (root, "entry"),
        _ => return Err("unsupported feed format"),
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
            if title.is_empty() || title.len() > 1024 || !valid_url(&link) {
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

/// The newznab `response` element's `total`, when the channel carries one.
pub fn response_total(document: &Document<'_>) -> Option<u64> {
    document
        .root_element()
        .children()
        .find(|node| node.has_tag_name("channel"))
        .and_then(|channel| {
            channel
                .children()
                .find(|node| node.tag_name().name() == "response")
        })
        .and_then(|response| response.attribute("total"))
        .and_then(|total| total.parse::<u64>().ok())
}

/// One indexer response parsed once: the items on the indexer's own origin, capped at
/// `limit`, and the total it reports (the item count when it reports none).
pub fn search_page(
    xml: &str,
    base: &Url,
    limit: usize,
    valid_url: impl Fn(&str) -> bool,
) -> Result<(Vec<FeedItem>, u64), &'static str> {
    let document = parse(xml).ok_or("invalid feed XML")?;
    let items: Vec<_> = feed_items(&document, base, valid_url)?
        .into_iter()
        .filter(|item| Url::parse(&item.link).is_ok_and(|link| link.origin() == base.origin()))
        .take(limit)
        .collect();
    let total = response_total(&document).unwrap_or(items.len() as u64);
    Ok((items, total))
}

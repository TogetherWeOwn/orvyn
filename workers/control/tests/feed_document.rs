#[path = "../src/feed_document.rs"]
mod feed_document;

use feed_document::{feed_items, parse, response_total, search_page, FeedItem, PARSES};
use url::Url;

const LIMIT: usize = 25;

fn base() -> Url {
    Url::parse("https://indexer.example/api").unwrap()
}

fn public(link: &str) -> bool {
    link.starts_with("https://")
}

fn parses() -> usize {
    PARSES.with(|parses| parses.get())
}

/// 200 items (the feed cap) padded to about 500 KiB; every third one points at another origin.
fn fixture(response: &str) -> String {
    let padding = "x".repeat(1780);
    let items: String = (0..260)
        .map(|n| {
            let host = if n % 3 == 0 {
                "other.example"
            } else {
                "indexer.example"
            };
            format!(
                r#"<item><title>Release {n}</title><guid>g{n}</guid>
<description>{padding}</description>
<enclosure url="https://{host}/get/{n}.nzb" length="{}"/>
<newznab:attr name="category" value="2000"/></item>"#,
                n + 1
            )
        })
        .collect();
    format!(
        r#"<?xml version="1.0"?><rss xmlns:newznab="http://www.newznab.com/DTD/2010/feeds/attributes/">
<channel><title>t</title>{response}{items}</channel></rss>"#
    )
}

/// The previous shape of an indexer search: the feed parsed once for items, again for the total.
fn parsed_twice(xml: &str, base: &Url) -> Result<(Vec<FeedItem>, u64), &'static str> {
    let document = parse(xml).ok_or("invalid feed XML")?;
    let items: Vec<_> = feed_items(&document, base, public)?
        .into_iter()
        .filter(|item| Url::parse(&item.link).is_ok_and(|link| link.origin() == base.origin()))
        .take(LIMIT)
        .collect();
    let total = parse(xml)
        .and_then(|document| response_total(&document))
        .unwrap_or(items.len() as u64);
    Ok((items, total))
}

fn same(left: &(Vec<FeedItem>, u64), right: &(Vec<FeedItem>, u64)) {
    assert_eq!(left.1, right.1);
    assert_eq!(left.0.len(), right.0.len());
    for (a, b) in left.0.iter().zip(&right.0) {
        assert_eq!(
            (
                &a.identity,
                &a.title,
                &a.link,
                &a.categories,
                a.size,
                a.published,
                a.password,
                a.episode
            ),
            (
                &b.identity,
                &b.title,
                &b.link,
                &b.categories,
                b.size,
                b.published,
                b.password,
                b.episode
            ),
        );
    }
}

#[test]
fn one_parse_per_search_with_the_same_result_as_two() {
    let xml = fixture(r#"<newznab:response offset="0" total="4321"/>"#);
    assert!(
        (500 * 1024..=512 * 1024).contains(&xml.len()),
        "{}",
        xml.len()
    );
    let base = base();

    let before = parses();
    let old = parsed_twice(&xml, &base).unwrap();
    assert_eq!(parses() - before, 2);

    let before = parses();
    let new = search_page(&xml, &base, LIMIT, public).unwrap();
    assert_eq!(parses() - before, 1);

    same(&old, &new);
    assert_eq!(new.1, 4321);
    assert_eq!(new.0.len(), LIMIT);
    assert!(new
        .0
        .iter()
        .all(|item| item.link.starts_with("https://indexer.example/")));
}

#[test]
fn origin_filter_runs_before_the_truncation() {
    let xml = fixture("");
    let page = search_page(&xml, &base(), 1000, public).unwrap();
    // 200 items survive the feed cap, 67 of them (every third) are on another origin.
    assert_eq!(page.0.len(), 200 - 67);
    assert_eq!(page.1, page.0.len() as u64);
}

#[test]
fn missing_or_malformed_total_falls_back_to_the_item_count() {
    for response in [
        "",
        r#"<newznab:response offset="0"/>"#,
        r#"<newznab:response total="many"/>"#,
        r#"<newznab:response total="-3"/>"#,
        r#"<newznab:response total=""/>"#,
    ] {
        let xml = fixture(response);
        let new = search_page(&xml, &base(), LIMIT, public).unwrap();
        same(&parsed_twice(&xml, &base()).unwrap(), &new);
        assert_eq!(new.1, LIMIT as u64, "{response}");
    }
}

#[test]
fn a_total_outside_the_channel_is_ignored() {
    let xml = r#"<rss><channel><item><title>A</title><enclosure url="https://indexer.example/a.nzb"/></item></channel><response total="9"/></rss>"#;
    let page = search_page(xml, &base(), LIMIT, public).unwrap();
    assert_eq!(page.1, 1);
    same(&parsed_twice(xml, &base()).unwrap(), &page);
}

#[test]
fn invalid_documents_still_fail_with_the_same_reason() {
    assert_eq!(
        search_page("<rss", &base(), LIMIT, public).err(),
        Some("invalid feed XML")
    );
    assert_eq!(
        search_page("<html/>", &base(), LIMIT, public).err(),
        Some("unsupported feed format")
    );
    assert_eq!(
        search_page("<rss/>", &base(), LIMIT, public).err(),
        Some("missing feed channel")
    );
}

#[test]
fn feed_callers_parse_once_and_read_atom_entries() {
    let xml = r#"<feed><entry><title>T</title><id>i</id><link rel="enclosure" href="/x.nzb"/>
<updated>2024-01-02T03:04:05Z</updated></entry></feed>"#;
    let before = parses();
    let document = parse(xml).unwrap();
    let items = feed_items(&document, &base(), public).unwrap();
    assert_eq!(parses() - before, 1);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].link, "https://indexer.example/x.nzb");
    assert_eq!(items[0].published, Some(1704164645));
}

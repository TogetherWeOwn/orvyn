use std::{collections::BTreeSet, num::NonZeroU32};

use futures_util::{stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::json;
use url::Url;
use worker::{Env, Request, Response, Result};

use crate::{
    api::{failure, index_body, register_index, Params, MAX_SAFE_INTEGER},
    bounded, config,
    db::Db,
    error,
    integrations::{items, timed, FeedItem},
    outbound,
};

const MAX_RESPONSE: usize = 512 * 1024;
const MAX_RESULTS: usize = 25;

#[derive(Clone, Deserialize, Serialize)]
pub struct Indexer {
    pub name: String,
    pub endpoint: String,
    pub api_path: String,
    pub enabled: bool,
    #[serde(default)]
    pub api_key: String,
    #[serde(default)]
    pub notes: String,
}

impl Indexer {
    fn url(&self) -> Result<Url> {
        let mut endpoint = Url::parse(&self.endpoint).map_err(|_| error("invalid indexer URL"))?;
        endpoint.set_path(&self.api_path);
        Ok(endpoint)
    }
}

pub fn validate(indexers: &[Indexer]) -> std::result::Result<(), &'static str> {
    if indexers.len() > 8 {
        return Err("Configure up to eight indexers");
    }
    let mut names = BTreeSet::new();
    for indexer in indexers {
        if !config::valid_category(&indexer.name) || !names.insert(&indexer.name) {
            return Err("Use unique indexer names with letters, numbers, underscores or hyphens");
        }
        if !outbound::valid_url(&indexer.endpoint)
            || !Url::parse(&indexer.endpoint).is_ok_and(|url| {
                url.path() == "/" && url.query().is_none() && url.fragment().is_none()
            })
        {
            return Err("Enter an indexer HTTPS origin and set its API path separately");
        }
        if indexer.api_path.len() > 240
            || !indexer.api_path.strip_prefix('/').is_some_and(|path| {
                !path.is_empty()
                    && path.split('/').all(|part| {
                        !matches!(part, "" | "." | "..")
                            && part.bytes().all(|byte| {
                                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
                            })
                    })
            })
            || indexer.api_key.is_empty()
            || indexer.api_key.len() > 256
            || indexer.api_key.chars().any(char::is_whitespace)
            || indexer.api_key.chars().any(char::is_control)
            || indexer.notes.len() > 240
            || indexer.notes.chars().any(char::is_control)
        {
            return Err("Enter a relative indexer API path, API key and optional notes");
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct Search {
    query: String,
    category: Option<NonZeroU32>,
}

impl Search {
    fn valid(&self) -> bool {
        let query = self.query.trim();
        !query.is_empty() && query.len() <= 128 && !query.chars().any(char::is_control)
    }
}

#[derive(Deserialize)]
struct Grab {
    #[serde(flatten)]
    search: Search,
    indexer: String,
    id: String,
    #[serde(default)]
    job_category: String,
}

#[derive(Serialize)]
struct Category {
    id: NonZeroU32,
    name: String,
    children: Vec<Category>,
}

fn category(node: roxmltree::Node<'_, '_>, depth: u8) -> Option<Category> {
    let name = node.attribute("name")?.trim();
    if name.is_empty() || name.len() > 128 {
        return None;
    }
    let children = if depth == 0 {
        node.children()
            .filter(|node| node.has_tag_name("subcat"))
            .take(64)
            .filter_map(|node| category(node, 1))
            .collect()
    } else {
        Vec::new()
    };
    Some(Category {
        id: node.attribute("id")?.parse().ok()?,
        name: name.into(),
        children,
    })
}

async fn xml(indexer: &Indexer, operation: &str, search: Option<&Search>) -> Result<(Url, String)> {
    timed(async {
        let mut url = indexer.url()?;
        {
            let mut params = url.query_pairs_mut();
            params.append_pair("t", operation);
            params.append_pair("apikey", &indexer.api_key);
            if let Some(search) = search {
                params.append_pair("q", search.query.trim());
                params.append_pair("limit", &MAX_RESULTS.to_string());
                if let Some(category) = search.category {
                    params.append_pair("cat", &category.to_string());
                }
            }
        }
        let (url, mut response) = outbound::get_with_origin(url.as_str(), Some(&url)).await?;
        let bytes = bounded(response.stream()?, MAX_RESPONSE).await?;
        let xml = String::from_utf8(bytes).map_err(|_| error("indexer response must be UTF-8"))?;
        Ok((url, xml))
    })
    .await
}

async fn caps(indexer: &Indexer) -> Result<Response> {
    let (_, xml) = xml(indexer, "caps", None).await?;
    let document =
        roxmltree::Document::parse(&xml).map_err(|_| error("invalid capabilities XML"))?;
    let root = document.root_element();
    if !root.has_tag_name("caps") {
        return Err(error("missing Newznab capabilities"));
    }
    let operations: Vec<_> = root
        .children()
        .find(|node| node.has_tag_name("searching"))
        .into_iter()
        .flat_map(|node| node.children())
        .filter(|node| node.attribute("available") == Some("yes"))
        .map(|node| node.tag_name().name())
        .take(32)
        .collect();
    let categories: Vec<_> = root
        .children()
        .find(|node| node.has_tag_name("categories"))
        .into_iter()
        .flat_map(|node| node.children())
        .filter(|node| node.has_tag_name("category"))
        .take(64)
        .filter_map(|node| category(node, 0))
        .collect();
    Response::from_json(&json!({"operations": operations, "categories": categories}))
}

async fn search(indexer: &Indexer, search: &Search) -> Result<Vec<FeedItem>> {
    let (url, xml) = xml(indexer, "search", Some(search)).await?;
    Ok(items(&xml, &url)?
        .into_iter()
        .filter(|item| Url::parse(&item.link).is_ok_and(|link| link.origin() == url.origin()))
        .take(MAX_RESULTS)
        .collect())
}

pub async fn serve(mut req: Request, env: &Env, db: &Db, path: &str) -> Result<Response> {
    let Ok(body) = bounded(req.stream()?, 4096).await else {
        return failure("Indexer request exceeds the size limit", 413);
    };
    let settings = config::current(env, db).await?;
    match path {
        "/api/indexers/caps" => {
            #[derive(Deserialize)]
            struct Test {
                name: String,
            }
            let Ok(test) = serde_json::from_slice::<Test>(&body) else {
                return failure("Enter a saved indexer name", 400);
            };
            let Some(indexer) = settings
                .indexers
                .iter()
                .find(|indexer| indexer.name == test.name)
            else {
                return failure("Unknown indexer", 404);
            };
            match caps(indexer).await {
                Ok(response) => Ok(response),
                Err(_) => failure("Could not read indexer capabilities", 502),
            }
        }
        "/api/indexers/search" => {
            let Ok(query) = serde_json::from_slice::<Search>(&body) else {
                return failure("Enter a title and optional indexer category ID", 400);
            };
            if !query.valid() {
                return failure("Enter a search title up to 128 bytes", 400);
            }
            let query = &query;
            let enabled = settings.indexers.iter().filter(|indexer| indexer.enabled);
            let mut results = stream::iter(enabled)
                .map(|indexer| async move { (indexer, search(indexer, query).await) })
                .buffer_unordered(3);
            let mut releases = Vec::new();
            let mut unavailable = Vec::new();
            while let Some((indexer, result)) = results.next().await {
                match result {
                    Ok(items) => releases.extend(items.into_iter().map(|item| {
                        json!({
                            "indexer": indexer.name,
                            "id": item.identity,
                            "title": item.title,
                            "bytes": item.size.filter(|bytes| *bytes <= MAX_SAFE_INTEGER),
                        })
                    })),
                    Err(_) => unavailable.push(&indexer.name),
                }
            }
            Response::from_json(&json!({"releases": releases, "unavailable": unavailable}))
        }
        "/api/indexers/grab" => {
            let Ok(grab) = serde_json::from_slice::<Grab>(&body) else {
                return failure("Select a release from search results", 400);
            };
            if !grab.search.valid()
                || grab.id.len() != 43
                || (!grab.job_category.is_empty()
                    && grab.job_category != "default"
                    && !settings.categories.contains(&grab.job_category))
            {
                return failure("Select a release and a configured download category", 400);
            }
            let Some(indexer) = settings
                .indexers
                .iter()
                .find(|indexer| indexer.enabled && indexer.name == grab.indexer)
            else {
                return failure("Unknown or disabled indexer", 404);
            };
            let Ok(items) = search(indexer, &grab.search).await else {
                return failure("Could not refresh indexer results", 502);
            };
            let Some(item) = items.into_iter().find(|item| item.identity == grab.id) else {
                return failure("Release is no longer in the search results", 404);
            };
            let origin = indexer.url()?;
            let fetched = timed(async {
                index_body(outbound::get_with_origin(&item.link, Some(&origin)).await?).await
            })
            .await;
            let Ok((filename, bytes)) = fetched else {
                return failure("Could not download the selected NZB", 502);
            };
            let category = if grab.job_category.is_empty() {
                settings
                    .map_category(item.categories.iter().map(String::as_str))
                    .unwrap_or("")
                    .to_owned()
            } else {
                grab.job_category
            };
            let params = Params::from([("cat".into(), category), ("nzbname".into(), item.title)]);
            register_index(env, &params, filename, bytes).await
        }
        _ => failure("Unknown indexer operation", 404),
    }
}

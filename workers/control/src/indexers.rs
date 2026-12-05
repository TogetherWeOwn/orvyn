use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
};

use futures_util::{stream, StreamExt};
use nzb_core::observability;
use serde::{Deserialize, Serialize};
use serde_json::json;
use url::{form_urlencoded::Serializer, Url};
use worker::{Env, Request, Response, Result};

use crate::{
    api::{arg, failure, index_body, register_index, Params, MAX_SAFE_INTEGER},
    bounded,
    config::{self, Settings},
    db::Db,
    error,
    integrations::{items, timed, FeedItem},
    outbound,
};

const MAX_RESPONSE: usize = 512 * 1024;
const MAX_RESULTS: usize = 25;

#[derive(Clone, Deserialize, Serialize, PartialEq)]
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
    #[serde(skip)]
    categories: Vec<NonZeroU32>,
}

impl Search {
    fn valid(&self) -> bool {
        let query = self.query.trim();
        !query.is_empty() && query.len() <= 128 && !query.chars().any(char::is_control)
    }

    fn cat_query(&self) -> String {
        self.category
            .into_iter()
            .chain(self.categories.iter().copied())
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(",")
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

async fn xml(
    http: outbound::Client<'_>,
    indexer: &Indexer,
    operation: &str,
    search: Option<&Search>,
) -> Result<(Url, String)> {
    timed(async {
        let mut url = indexer.url()?;
        {
            let mut params = url.query_pairs_mut();
            params.append_pair("t", operation);
            params.append_pair("apikey", &indexer.api_key);
            if let Some(search) = search {
                params.append_pair("q", search.query.trim());
                params.append_pair("limit", &MAX_RESULTS.to_string());
                let categories = search.cat_query();
                if !categories.is_empty() {
                    params.append_pair("cat", &categories);
                }
            }
        }
        let (url, mut response) = http.get_with_origin(url.as_str(), Some(&url)).await?;
        let bytes = bounded(response.stream()?, MAX_RESPONSE).await?;
        let xml = String::from_utf8(bytes).map_err(|_| error("indexer response must be UTF-8"))?;
        Ok((url, xml))
    })
    .await
}

#[derive(Serialize)]
struct Capabilities {
    operations: Vec<String>,
    categories: Vec<Category>,
}

async fn caps(http: outbound::Client<'_>, indexer: &Indexer) -> Result<Capabilities> {
    let (_, xml) = xml(http, indexer, "caps", None).await?;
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
        .map(|node| node.tag_name().name().to_owned())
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
    Ok(Capabilities {
        operations,
        categories,
    })
}

async fn search(
    http: outbound::Client<'_>,
    indexer: &Indexer,
    search: &Search,
) -> Result<(Vec<FeedItem>, u64)> {
    let (url, xml) = xml(http, indexer, "search", Some(search)).await?;
    let items: Vec<_> = items(&xml, &url)?
        .into_iter()
        .filter(|item| Url::parse(&item.link).is_ok_and(|link| link.origin() == url.origin()))
        .take(MAX_RESULTS)
        .collect();
    let total = roxmltree::Document::parse(&xml)
        .ok()
        .and_then(|doc| {
            doc.root_element()
                .children()
                .find(|node| node.has_tag_name("channel"))
                .and_then(|channel| {
                    channel
                        .children()
                        .find(|node| node.tag_name().name() == "response")
                })
                .and_then(|response| response.attribute("total"))
                .and_then(|total| total.parse::<u64>().ok())
        })
        .unwrap_or(items.len() as u64);
    Ok((items, total))
}

async fn search_all<'a>(
    env: &Env,
    settings: &'a Settings,
    query: &Search,
) -> Vec<(&'a Indexer, Result<(Vec<FeedItem>, u64)>)> {
    let http = outbound::Client::new(env, settings);
    let enabled = settings.indexers.iter().filter(|indexer| indexer.enabled);
    let mut results: Vec<_> = stream::iter(enabled.enumerate())
        .map(|(position, indexer)| async move {
            (position, indexer, search(http, indexer, query).await)
        })
        .buffer_unordered(3)
        .collect()
        .await;
    let failed = results
        .iter()
        .filter(|(_, _, result)| result.is_err())
        .count();
    if failed > 0 {
        if let Some(context) = observability::current() {
            context.set_application_error_class(if failed == results.len() {
                "indexer_search_failed"
            } else {
                "indexer_search_partial_failure"
            });
        }
    }
    results.sort_unstable_by_key(|(position, _, _)| *position);
    results
        .into_iter()
        .map(|(_, indexer, result)| (indexer, result))
        .collect()
}

async fn download(
    http: outbound::Client<'_>,
    indexer: &Indexer,
    item: &FeedItem,
) -> Result<(String, Vec<u8>)> {
    let origin = indexer.url()?;
    timed(async { index_body(http.get_with_origin(&item.link, Some(&origin)).await?).await }).await
}

fn compat_search(params: &Params) -> Option<Search> {
    let cat = arg(params, "cat");
    let categories = if cat.is_empty() {
        Vec::new()
    } else {
        cat.split(',')
            .map(|part| part.trim().parse::<NonZeroU32>().ok())
            .collect::<Option<Vec<_>>>()?
    };
    let query = Search {
        query: arg(params, "search").trim().to_owned(),
        category: None,
        categories,
    };
    (query.categories.len() <= 8 && query.valid()).then_some(query)
}

fn size_string(bytes: Option<u64>) -> String {
    let Some(bytes) = bytes else {
        return String::new();
    };
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let units = ["KiB", "MiB", "GiB", "TiB"];
    let exponent = ((bytes.ilog2() / 10) as usize).min(units.len());
    format!(
        "{:.1} {}",
        bytes as f64 / (1024_u64.pow(exponent as u32) as f64),
        units[exponent - 1]
    )
}

fn compat_result(indexer: &Indexer, item: FeedItem, query: &Search, now: i64) -> serde_json::Value {
    // The protected download resolves the ID again against saved settings and keeps the
    // provider's signed or credential-bearing release link out of client responses.
    let download = Serializer::new(String::from("/api?"))
        .append_pair("mode", "nzbsearch")
        .append_pair("name", "download")
        .append_pair("indexer", &indexer.name)
        .append_pair("id", &item.identity)
        .append_pair("search", &query.query)
        .append_pair("cat", &query.cat_query())
        .finish();
    let base = Url::parse(&indexer.endpoint).ok();
    let age = item.published.map_or_else(String::new, |date| {
        let hours = now.saturating_sub(date).max(0) / 3600;
        if hours >= 24 {
            format!("{}d", hours / 24)
        } else {
            format!("{hours}h")
        }
    });
    json!({
        "title": item.title, "url": download, "id": item.identity, "indexer": indexer.name,
        "baselink": base.as_ref().and_then(Url::host_str), "size_str": size_string(item.size),
        "age": age, "category": item.categories.join(", "), "details_url": "", "password": item.password,
    })
}

#[derive(Serialize)]
struct CompatCategory {
    id: NonZeroU32,
    name: String,
    subcats: Vec<CompatCategory>,
}

fn compat_categories(categories: Vec<Category>) -> Vec<CompatCategory> {
    categories
        .into_iter()
        .map(|cat| CompatCategory {
            id: cat.id,
            name: cat.name,
            subcats: compat_categories(cat.children),
        })
        .collect()
}

pub async fn compatible(env: &Env, db: &Db, params: &Params) -> Result<Response> {
    let settings = config::current(env, db).await?;
    let http = outbound::Client::new(env, &settings);
    let operation = arg(params, "name");
    if operation == "test_indexer" {
        let saved = settings
            .indexers
            .iter()
            .find(|indexer| indexer.name == arg(params, "indexer"));
        let host = arg(params, "host").trim();
        let key = arg(params, "api_key");
        let online = if host.is_empty() && key.is_empty() {
            match saved {
                Some(indexer) => caps(http, indexer).await.is_ok(),
                None => false,
            }
        } else {
            let endpoint = if host.contains("://") {
                host.to_owned()
            } else {
                format!("https://{host}")
            };
            let indexer = Indexer {
                name: "test".into(),
                api_path: saved.map_or_else(|| "/api".into(), |item| item.api_path.clone()),
                api_key: if key.is_empty() || key.bytes().all(|byte| byte == b'*') {
                    saved
                        .filter(|item| {
                            Url::parse(&item.endpoint).ok() == Url::parse(&endpoint).ok()
                        })
                        .map_or_else(String::new, |item| item.api_key.clone())
                } else {
                    key.into()
                },
                endpoint,
                enabled: true,
                notes: String::new(),
            };
            validate(std::slice::from_ref(&indexer)).is_ok() && caps(http, &indexer).await.is_ok()
        };
        let message = if online {
            "Connected"
        } else {
            "Could not read indexer capabilities"
        };
        return crate::api::application_outcome(online, message, "indexer_unavailable");
    }
    if !settings.enable_nzbsearch {
        return failure("Indexer search is disabled", 409);
    }
    if operation == "caps" {
        let enabled = settings.indexers.iter().filter(|indexer| indexer.enabled);
        let results: Vec<_> = stream::iter(enabled.clone())
            .map(|indexer| caps(http, indexer))
            .buffered(3)
            .collect()
            .await;
        let mut categories = BTreeMap::<_, CompatCategory>::new();
        for caps in results.into_iter().flatten() {
            for mut category in compat_categories(caps.categories) {
                if let Some(existing) = categories.get_mut(&category.id) {
                    let mut seen: BTreeSet<_> = existing.subcats.iter().map(|sub| sub.id).collect();
                    existing
                        .subcats
                        .extend(category.subcats.drain(..).filter(|sub| seen.insert(sub.id)));
                } else {
                    categories.insert(category.id, category);
                }
            }
        }
        return Response::from_json(&json!({"nzbsearch": {
            "categories": categories.into_values().collect::<Vec<_>>(),
            "indexers": enabled.map(|indexer| &indexer.name).collect::<Vec<_>>(),
        }}));
    }
    let Some(query) = compat_search(params) else {
        return failure("Enter a title and up to eight indexer category IDs", 400);
    };
    if operation == "download" {
        let Some(indexer) = settings
            .indexers
            .iter()
            .find(|indexer| indexer.enabled && indexer.name == arg(params, "indexer"))
        else {
            return failure("Unknown or disabled indexer", 404);
        };
        let id = arg(params, "id");
        if id.len() != 43 {
            return failure("Select a release from search results", 400);
        }
        let Ok((items, _)) = search(http, indexer, &query).await else {
            return failure("Could not refresh indexer results", 502);
        };
        let Some(item) = items.into_iter().find(|item| item.identity == id) else {
            return failure("Release is no longer in the search results", 404);
        };
        let Ok((filename, bytes)) = download(http, indexer, &item).await else {
            return failure("Could not download the selected NZB", 502);
        };
        let Ok((_, xml)) = crate::api::decode_index(filename, bytes) else {
            return failure("Could not decode the selected NZB", 502);
        };
        let mut response = Response::from_bytes(xml.into_bytes())?;
        response
            .headers_mut()
            .set("content-type", "application/x-nzb")?;
        response
            .headers_mut()
            .set("content-disposition", "attachment; filename=download.nzb")?;
        return Ok(response);
    }
    let mut total_available = 0_u64;
    let mut releases = Vec::new();
    let now = (worker::Date::now().as_millis() / 1000) as i64;
    for (indexer, result) in search_all(env, &settings, &query).await {
        if let Ok((items, available)) = result {
            total_available = total_available
                .saturating_add(available)
                .min(MAX_SAFE_INTEGER);
            releases.extend(
                items
                    .into_iter()
                    .map(|item| compat_result(indexer, item, &query, now)),
            );
        }
    }
    Response::from_json(&json!({"nzbsearch": {
        "query": query.query, "total": releases.len(), "results": releases, "total_available": total_available,
    }}))
}

pub async fn serve(mut req: Request, env: &Env, db: &Db, path: &str) -> Result<Response> {
    let Ok(body) = bounded(req.stream()?, 4096).await else {
        return failure("Indexer request exceeds the size limit", 413);
    };
    let settings = config::current(env, db).await?;
    let http = outbound::Client::new(env, &settings);
    if path != "/api/indexers/caps" && !settings.enable_nzbsearch {
        return failure("Indexer search is disabled", 409);
    }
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
            match caps(http, indexer).await {
                Ok(response) => Response::from_json(&response),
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
            let mut releases = Vec::new();
            let mut unavailable = Vec::new();
            for (indexer, result) in search_all(env, &settings, &query).await {
                match result {
                    Ok((items, _)) => releases.extend(items.into_iter().map(|item| {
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
            let Ok((items, _)) = search(http, indexer, &grab.search).await else {
                return failure("Could not refresh indexer results", 502);
            };
            let Some(item) = items.into_iter().find(|item| item.identity == grab.id) else {
                return failure("Release is no longer in the search results", 404);
            };
            let Ok((filename, bytes)) = download(http, indexer, &item).await else {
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

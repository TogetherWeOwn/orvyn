//! Dashboard page and static assets. `build.rs` fingerprints them, so asset
//! URLs change with their content and browsers can keep them forever.

use sha2::{Digest, Sha256};

pub const SPANISH_CATALOG: &str = include_str!(concat!(env!("OUT_DIR"), "/es.json"));
const PAGE: &str = include_str!(concat!(env!("OUT_DIR"), "/index.html"));
const PAGE_HASH: &str = env!("DASHBOARD_PAGE_HASH");

/// Allow the deterministic inline script by hash and the Web Analytics beacon
/// by its script and collector paths.
pub const CONTENT_SECURITY_POLICY: &str = concat!(
    "default-src 'none'; script-src 'self' 'sha256-",
    env!("DASHBOARD_INLINE_SCRIPT_SHA256"),
    "' https://static.cloudflareinsights.com/beacon.min.js \
     https://static.cloudflareinsights.com/beacon.min.js/; \
     style-src 'self'; connect-src 'self' https://cloudflareinsights.com/cdn-cgi/rum; \
     object-src 'none'; base-uri 'none'; \
     frame-ancestors 'none'; form-action 'self'; require-trusted-types-for 'script'"
);

/// Fingerprinted URL whose content matches this build.
/// `private`: assets sit behind the Access check, so shared caches must not keep them.
pub const IMMUTABLE: &str = "private, max-age=31536000, immutable";
/// The page shell and unfingerprinted URLs that pages cached before fingerprinting use.
pub const REVALIDATE: &str = "no-cache";
/// Fingerprint from another build, seen while a deploy rolls out.
pub const UNCACHEABLE: &str = "no-store";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Asset {
    Script,
    Settings,
    Stylesheet,
    SpanishCatalog,
    SpanishJobsCatalog,
}

impl Asset {
    const ALL: [Self; 5] = [
        Self::Script,
        Self::Settings,
        Self::Stylesheet,
        Self::SpanishCatalog,
        Self::SpanishJobsCatalog,
    ];

    /// Path stem and extension around the optional `.<fingerprint>`.
    fn name(self) -> (&'static str, &'static str) {
        match self {
            Self::Script => ("/app", ".js"),
            Self::Settings => ("/settings", ".js"),
            Self::Stylesheet => ("/app", ".css"),
            Self::SpanishCatalog => ("/translations/es", ".json"),
            Self::SpanishJobsCatalog => ("/translations/es-jobs", ".json"),
        }
    }

    pub fn fingerprint(self) -> &'static str {
        match self {
            Self::Script => env!("DASHBOARD_SCRIPT_HASH"),
            Self::Settings => env!("DASHBOARD_SETTINGS_HASH"),
            Self::Stylesheet => env!("DASHBOARD_STYLESHEET_HASH"),
            Self::SpanishCatalog => env!("DASHBOARD_CATALOG_HASH"),
            Self::SpanishJobsCatalog => env!("DASHBOARD_JOBS_CATALOG_HASH"),
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            Self::Script | Self::Settings => "text/javascript; charset=utf-8",
            Self::Stylesheet => "text/css; charset=utf-8",
            Self::SpanishCatalog | Self::SpanishJobsCatalog => "application/json; charset=utf-8",
        }
    }

    #[cfg(target_arch = "wasm32")]
    pub fn source_url(self) -> Option<&'static str> {
        Some(match self {
            Self::Script => "https://assets.local/app.js",
            Self::Settings => "https://assets.local/settings.js",
            Self::Stylesheet => "https://assets.local/app.css",
            Self::SpanishJobsCatalog => "https://assets.local/es-jobs.json",
            Self::SpanishCatalog => return None,
        })
    }

    pub fn body(self) -> &'static str {
        match self {
            Self::Script => include_str!("../ui/app.js"),
            Self::Settings => include_str!("../ui/settings.js"),
            Self::Stylesheet => include_str!("../ui/app.css"),
            Self::SpanishCatalog => SPANISH_CATALOG,
            Self::SpanishJobsCatalog => include_str!("../ui/es-jobs.json"),
        }
    }
}

/// Resolves a mount-relative path to an asset and the cache policy its URL earns.
pub fn route(path: &str) -> Option<(Asset, &'static str)> {
    Asset::ALL.into_iter().find_map(|asset| {
        let (stem, extension) = asset.name();
        let fingerprint = path.strip_prefix(stem)?.strip_suffix(extension)?;
        if fingerprint.is_empty() {
            return Some((asset, REVALIDATE));
        }
        let fingerprint = fingerprint.strip_prefix('.')?;
        let well_formed = fingerprint.len() == 16
            && fingerprint
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
        let policy = if fingerprint == asset.fingerprint() {
            IMMUTABLE
        } else {
            UNCACHEABLE
        };
        well_formed.then_some((asset, policy))
    })
}

/// Renders the page; `app_name` must already be HTML-escaped.
pub fn render(app_name: &str, rum_token: Option<&str>) -> String {
    let mut page = PAGE.replace("{{app_name}}", app_name);
    add_rum(&mut page, rum_token);
    page
}

pub fn valid_rum_token(token: &str) -> bool {
    token.len() == 32 && token.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub fn add_rum(page: &mut String, token: Option<&str>) {
    if let Some(token) = token.filter(|token| valid_rum_token(token)) {
        let end = page.rfind("</body>").expect("HTML template has a body");
        let script = format!(
            "  <script defer src=\"https://static.cloudflareinsights.com/beacon.min.js\" \
             data-cf-beacon='{{\"token\":\"{token}\"}}'></script>\n"
        );
        page.insert_str(end, &script);
    }
}

/// Strong validator for the rendered page without hashing the whole page per request.
pub fn etag(app_name: &str, rum_token: Option<&str>) -> String {
    let mut hash = Sha256::new();
    hash.update(app_name.as_bytes());
    if let Some(token) = rum_token.filter(|token| valid_rum_token(token)) {
        hash.update([0]);
        hash.update(token.as_bytes());
    }
    let digest = hash.finalize();
    let name: String = digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("\"{PAGE_HASH}-{name}\"")
}

/// `If-None-Match` uses weak comparison, and the edge weakens ETags when it compresses.
pub fn not_modified(if_none_match: Option<&str>, etag: &str) -> bool {
    if_none_match.is_some_and(|header| {
        header.split(',').map(str::trim).any(|candidate| {
            candidate == "*" || candidate.strip_prefix("W/").unwrap_or(candidate) == etag
        })
    })
}

use sha2::{Digest, Sha256};

pub const SPANISH_CATALOG: &str = include_str!(concat!(env!("OUT_DIR"), "/es.json"));
const PAGE: &str = include_str!(concat!(env!("OUT_DIR"), "/index.html"));
const PAGE_HASH: &str = env!("DASHBOARD_PAGE_HASH");

pub const CONTENT_SECURITY_POLICY: &str = concat!(
    "default-src 'none'; script-src 'self' 'sha256-",
    env!("DASHBOARD_INLINE_SCRIPT_SHA256"),
    "' https://static.cloudflareinsights.com/beacon.min.js \
     https://static.cloudflareinsights.com/beacon.min.js/; \
     style-src 'self'; connect-src 'self' https://cloudflareinsights.com/cdn-cgi/rum; \
     object-src 'none'; base-uri 'none'; \
     frame-ancestors 'none'; form-action 'self'; require-trusted-types-for 'script'"
);

use nzb_core::ui_asset_route::AssetFingerprints;
#[cfg(not(target_arch = "wasm32"))]
pub use nzb_core::ui_asset_route::IMMUTABLE;
pub use nzb_core::ui_asset_route::{Asset, REVALIDATE, UNCACHEABLE};

const FINGERPRINTS: AssetFingerprints = AssetFingerprints {
    script: env!("DASHBOARD_SCRIPT_HASH"),
    settings: env!("DASHBOARD_SETTINGS_HASH"),
    stylesheet: env!("DASHBOARD_STYLESHEET_HASH"),
    spanish_catalog: env!("DASHBOARD_CATALOG_HASH"),
    spanish_jobs_catalog: env!("DASHBOARD_JOBS_CATALOG_HASH"),
};

pub trait AssetExt {
    fn fingerprint(self) -> &'static str;
    fn content_type(self) -> &'static str;
    #[cfg(target_arch = "wasm32")]
    fn source_url(self) -> Option<&'static str>;
    fn body(self) -> &'static str;
}

impl AssetExt for Asset {
    fn fingerprint(self) -> &'static str {
        self.fingerprint_from(FINGERPRINTS)
    }

    fn content_type(self) -> &'static str {
        match self {
            Self::Script | Self::Settings => "text/javascript; charset=utf-8",
            Self::Stylesheet => "text/css; charset=utf-8",
            Self::SpanishCatalog | Self::SpanishJobsCatalog => "application/json; charset=utf-8",
        }
    }

    #[cfg(target_arch = "wasm32")]
    fn source_url(self) -> Option<&'static str> {
        Some(match self {
            Self::Script => "https://assets.local/app.js",
            Self::Settings => "https://assets.local/settings.js",
            Self::Stylesheet => "https://assets.local/app.css",
            Self::SpanishJobsCatalog => "https://assets.local/es-jobs.json",
            Self::SpanishCatalog => return None,
        })
    }

    fn body(self) -> &'static str {
        match self {
            Self::Script => include_str!("../ui/app.js"),
            Self::Settings => include_str!("../ui/settings.js"),
            Self::Stylesheet => include_str!("../ui/app.css"),
            Self::SpanishCatalog => SPANISH_CATALOG,
            Self::SpanishJobsCatalog => include_str!("../ui/es-jobs.json"),
        }
    }
}

pub fn route(path: &str) -> Option<(Asset, &'static str)> {
    nzb_core::ui_asset_route::route(path, FINGERPRINTS)
}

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

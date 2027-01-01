pub const IMMUTABLE: &str = "private, max-age=31536000, immutable";
pub const REVALIDATE: &str = "no-cache";
pub const UNCACHEABLE: &str = "no-store";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Asset {
    Script,
    Settings,
    Stylesheet,
    SpanishCatalog,
    SpanishJobsCatalog,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AssetFingerprints {
    pub script: &'static str,
    pub settings: &'static str,
    pub stylesheet: &'static str,
    pub spanish_catalog: &'static str,
    pub spanish_jobs_catalog: &'static str,
}

impl Asset {
    pub const ALL: [Self; 5] = [
        Self::Script,
        Self::Settings,
        Self::Stylesheet,
        Self::SpanishCatalog,
        Self::SpanishJobsCatalog,
    ];

    pub fn name(self) -> (&'static str, &'static str) {
        match self {
            Self::Script => ("/app", ".js"),
            Self::Settings => ("/settings", ".js"),
            Self::Stylesheet => ("/app", ".css"),
            Self::SpanishCatalog => ("/translations/es", ".json"),
            Self::SpanishJobsCatalog => ("/translations/es-jobs", ".json"),
        }
    }

    pub fn route_label(self) -> &'static str {
        match self {
            Self::Script => "/app.js",
            Self::Settings => "/settings.js",
            Self::Stylesheet => "/app.css",
            Self::SpanishCatalog => "/translations/es.json",
            Self::SpanishJobsCatalog => "/translations/es-jobs.json",
        }
    }

    pub fn fingerprint_from(self, fingerprints: AssetFingerprints) -> &'static str {
        match self {
            Self::Script => fingerprints.script,
            Self::Settings => fingerprints.settings,
            Self::Stylesheet => fingerprints.stylesheet,
            Self::SpanishCatalog => fingerprints.spanish_catalog,
            Self::SpanishJobsCatalog => fingerprints.spanish_jobs_catalog,
        }
    }
}

pub fn route(path: &str, fingerprints: AssetFingerprints) -> Option<(Asset, &'static str)> {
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
        let policy = if fingerprint == asset.fingerprint_from(fingerprints) {
            IMMUTABLE
        } else if matches!(asset, Asset::SpanishCatalog | Asset::SpanishJobsCatalog) {
            UNCACHEABLE
        } else {
            return None;
        };
        well_formed.then_some((asset, policy))
    })
}

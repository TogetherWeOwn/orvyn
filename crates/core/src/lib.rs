pub mod article_batch;
pub mod article_name;
pub mod checksum_lists;
pub mod lane_slots;
pub mod loss;
pub mod observability;
pub mod provider_shards;
pub mod ui_asset_route;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppBranding {
    pub app_name: String,
}

impl Default for AppBranding {
    fn default() -> Self {
        Self {
            app_name: Self::DEFAULT_APP_NAME.to_string(),
        }
    }
}

impl AppBranding {
    pub const ENV_APP_NAME: &'static str = "APP_NAME";

    pub const DEFAULT_APP_NAME: &'static str = "NZB Worker";

    /// Builds branding from an optional configured value, falling back to
    /// [`Self::DEFAULT_APP_NAME`] when `None` or whitespace-only.
    pub fn from_configured_name(configured: Option<&str>) -> Self {
        let app_name = configured
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(Self::DEFAULT_APP_NAME)
            .to_string();
        Self { app_name }
    }

    pub fn from_lookup<F>(lookup: F) -> Self
    where
        F: FnOnce(&str) -> Option<String>,
    {
        let configured = lookup(Self::ENV_APP_NAME);
        Self::from_configured_name(configured.as_deref())
    }
}

#[cfg(test)]
mod tests {
    use super::AppBranding;

    #[test]
    fn defaults_when_unset_or_blank() {
        assert_eq!(AppBranding::default().app_name, "NZB Worker");
        assert_eq!(
            AppBranding::from_configured_name(None).app_name,
            "NZB Worker"
        );
        assert_eq!(
            AppBranding::from_configured_name(Some("   ")).app_name,
            "NZB Worker"
        );
        assert_eq!(AppBranding::from_lookup(|_| None).app_name, "NZB Worker");
    }

    #[test]
    fn uses_trimmed_configured_override() {
        let branding = AppBranding::from_lookup(|key| {
            assert_eq!(key, AppBranding::ENV_APP_NAME);
            Some("  My Custom Downloader  ".to_string())
        });
        assert_eq!(branding.app_name, "My Custom Downloader");
    }
}

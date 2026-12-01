//! Core domain types and runtime branding configuration.

pub mod observability;

/// Runtime branding loaded from configuration or environment bindings so
/// changing the deployment display name never requires source edits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppBranding {
    /// Display name for the Web UI, page titles, and API status payloads.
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
    /// Environment / configuration key used to override the display name.
    pub const ENV_APP_NAME: &'static str = "APP_NAME";

    /// Fallback display name when `APP_NAME` is unset or blank.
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

    /// Loads branding from an environment-style lookup callback (such as
    /// `std::env::var` or a Cloudflare Worker `Env` binding).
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

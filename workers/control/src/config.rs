use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

use aes_gcm::{
    aead::{Aead, KeyInit, Payload},
    Aes256Gcm, Nonce,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use nzb_storage::s3::{AddressingStyle, Credentials, S3Config};
use nzb_transport::{nntp, workers::Endpoint, ProxyCredentials};
use serde::{Deserialize, Serialize};
use worker::{Env, Result};

use crate::{db::Db, error};

pub const MAX_SERVERS: usize = 8;

#[derive(Clone, Default, Deserialize, PartialEq, Serialize)]
#[serde(default)]
pub struct Login {
    pub username: String,
    pub password: String,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
pub struct Proxy {
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub login: Login,
}

impl Proxy {
    pub fn endpoint(&self) -> std::result::Result<Endpoint, nzb_transport::workers::Error> {
        Endpoint::new(&self.host, self.port)
    }

    pub fn credentials(
        &self,
    ) -> std::result::Result<Option<ProxyCredentials>, nzb_transport::Socks5Error> {
        if self.login.username.is_empty() && self.login.password.is_empty() {
            Ok(None)
        } else {
            ProxyCredentials::new(&self.login.username, &self.login.password).map(Some)
        }
    }

    fn reuse_password(&mut self, previous: &Self) {
        if self.login.password.is_empty()
            && self.login.username == previous.login.username
            && self.host == previous.host
            && self.port == previous.port
        {
            self.login.password.clone_from(&previous.login.password);
        }
    }
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Transport {
    DirectTls,
    Socks5 { proxy: Proxy },
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct Server {
    pub host: String,
    pub port: u16,
    pub connections: u8,
    #[serde(default)]
    pub display_name: String,
    #[serde(default)]
    pub notes: String,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub tier: u8,
    #[serde(default)]
    pub bytes_per_second: u32,
    #[serde(default)]
    pub policy: ProviderPolicy,
    #[serde(default)]
    pub login: Login,
    pub transport: Transport,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(default)]
pub struct ProviderPolicy {
    pub pipeline_depth: u8,
    pub timeout_seconds: u16,
    pub article_attempts: u8,
    pub retention_days: u32,
    pub expires_at: Option<u64>,
    pub required: bool,
    pub outage_backoff_seconds: u16,
    pub disable_penalties: bool,
    pub quota_bytes: u64,
    pub quota_starting_bytes: u64,
    pub tls: ProviderTls,
    pub reuse_connections: bool,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderTls {
    #[default]
    Default,
    Tls13,
    Tls13AesGcm,
    #[serde(rename = "tls13_chacha20")]
    Tls13ChaCha20,
}

impl Default for ProviderPolicy {
    fn default() -> Self {
        Self {
            pipeline_depth: 4,
            timeout_seconds: 30,
            article_attempts: 2,
            retention_days: 0,
            expires_at: None,
            required: false,
            outage_backoff_seconds: 0,
            disable_penalties: false,
            quota_bytes: 0,
            quota_starting_bytes: 0,
            tls: ProviderTls::Default,
            reuse_connections: false,
        }
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(default)]
pub struct DownloadPolicy {
    pub preflight: bool,
    pub parallel_peers: bool,
    pub minimum_completion_percent: u8,
    pub article_cache_mib: u8,
    pub direct_decode: bool,
    pub retry_delay_ms: u16,
}

impl Default for DownloadPolicy {
    fn default() -> Self {
        Self {
            preflight: false,
            parallel_peers: false,
            minimum_completion_percent: 0,
            article_cache_mib: 32,
            direct_decode: true,
            retry_delay_ms: 250,
        }
    }
}

/// The age of a post in started days, 0 when its date is unknown. Retention limits are whole
/// days, so every provider treats posts of the same age alike.
pub fn age_days(posted_at: u64, now_ms: u64) -> u64 {
    if posted_at == 0 {
        0
    } else {
        (now_ms / 1000).saturating_sub(posted_at).div_ceil(86_400)
    }
}

impl ProviderPolicy {
    pub fn eligible(&self, posted_at: u64, now_ms: u64) -> bool {
        self.expires_at.is_none_or(|expiry| now_ms / 1000 < expiry)
            && (self.retention_days == 0
                || age_days(posted_at, now_ms) <= u64::from(self.retention_days))
    }

    fn valid(&self) -> bool {
        (1..=8).contains(&self.pipeline_depth)
            && (1..=120).contains(&self.timeout_seconds)
            && (1..=5).contains(&self.article_attempts)
            && self.retention_days <= 100_000
            && self.expires_at.is_none_or(|expiry| {
                (86_400..=253_402_214_400).contains(&expiry) && expiry.is_multiple_of(86_400)
            })
            && self.outage_backoff_seconds <= 3600
            && self.quota_bytes <= crate::api::MAX_SAFE_INTEGER
            && self.quota_starting_bytes <= crate::api::MAX_SAFE_INTEGER
    }
}

impl Server {
    pub fn with_proxy(&self, proxy: Option<&Proxy>) -> Cow<'_, Self> {
        match (&self.transport, proxy) {
            (Transport::DirectTls, Some(proxy)) => {
                let mut server = self.clone();
                server.transport = Transport::Socks5 {
                    proxy: proxy.clone(),
                };
                Cow::Owned(server)
            }
            _ => Cow::Borrowed(self),
        }
    }

    pub fn label(&self) -> &str {
        if self.display_name.is_empty() {
            &self.host
        } else {
            &self.display_name
        }
    }

    pub fn host_key(&self) -> String {
        self.host.trim_end_matches('.').to_ascii_lowercase()
    }

    pub fn same_endpoint(&self, other: &Self) -> bool {
        self.port == other.port && self.host_key() == other.host_key()
    }

    pub fn same_connection(&self, other: &Self) -> bool {
        self.same_endpoint(other)
            && self.login == other.login
            && self.transport == other.transport
            && self.policy.tls == other.policy.tls
            && self.policy.timeout_seconds == other.policy.timeout_seconds
            && self.policy.pipeline_depth == other.policy.pipeline_depth
    }

    pub fn connection_group(&self) -> String {
        let host = self.host_key();
        ["easynews.com", "newsgroupdirect.com", "supernews.com"]
            .into_iter()
            .find(|domain| {
                host == *domain
                    || host
                        .strip_suffix(domain)
                        .is_some_and(|prefix| prefix.ends_with('.'))
            })
            .map_or(host.clone(), str::to_owned)
    }

    pub fn connection_cap<'a>(&self, servers: impl IntoIterator<Item = &'a Self>) -> u8 {
        let group = self.connection_group();
        servers
            .into_iter()
            .filter(|server| server.connection_group() == group)
            .map(|server| server.connections)
            .fold(self.connections, u8::min)
    }

    pub fn origin(&self) -> std::result::Result<Endpoint, nzb_transport::workers::Error> {
        Endpoint::new(&self.host, self.port)
    }

    pub fn credentials(&self) -> std::result::Result<Option<nntp::Credentials>, nntp::Error> {
        if self.login.username.is_empty() && self.login.password.is_empty() {
            return Ok(None);
        }
        nntp::Credentials::new(&self.login.username, &self.login.password).map(Some)
    }

    pub fn route(
        &self,
    ) -> std::result::Result<nzb_transport::workers::Route, nzb_transport::workers::Error> {
        use nzb_transport::workers::{Route, Tls13Cipher};
        let route = match &self.transport {
            Transport::DirectTls => Route::DirectTls,
            Transport::Socks5 { proxy } => Route::Socks5 {
                proxy: proxy.endpoint()?,
                credentials: proxy.credentials()?,
            },
        };
        let cipher = match self.policy.tls {
            ProviderTls::Default => return Ok(route),
            ProviderTls::Tls13 => Tls13Cipher::Any,
            ProviderTls::Tls13AesGcm => Tls13Cipher::AesGcm,
            ProviderTls::Tls13ChaCha20 => Tls13Cipher::ChaCha20,
        };
        if self
            .host
            .trim_end_matches('.')
            .parse::<std::net::IpAddr>()
            .is_ok()
        {
            return Err(nzb_transport::workers::Error::Endpoint);
        }
        let proxy = match route {
            Route::Socks5 { proxy, credentials } => Some((proxy, credentials)),
            _ => None,
        };
        Ok(Route::VerifiedTls13 { cipher, proxy })
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct External {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    #[serde(default)]
    pub virtual_hosted: bool,
    pub access_key: String,
    #[serde(default)]
    pub secret_key: String,
}

impl External {
    pub fn config(&self) -> nzb_storage::Result<S3Config> {
        if !self.endpoint.starts_with("https://") {
            return Err(nzb_storage::StorageError::Configuration(
                "S3 endpoint requires HTTPS",
            ));
        }
        let style = if self.virtual_hosted {
            AddressingStyle::VirtualHosted
        } else {
            AddressingStyle::Path
        };
        S3Config::new(
            &self.endpoint,
            &self.region,
            &self.bucket,
            style,
            Credentials::new(&self.access_key, &self.secret_key),
        )
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Destination {
    R2,
    S3 { external: External },
}

#[derive(Clone, Default, Deserialize, Serialize, PartialEq)]
#[serde(default)]
pub struct CategoryRule {
    pub priority: i32,
    pub directory: String,
    pub post_processing: Option<u8>,
    pub aliases: Vec<String>,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct Feed {
    pub name: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub alternate_urls: Vec<String>,
    #[serde(default)]
    pub fetch_duplicates: bool,
    #[serde(default)]
    pub title_cleanup: String,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub post_processing: Option<u8>,
    #[serde(default)]
    pub prefer_filename: bool,
    pub filters: Vec<FeedFilter>,
}

#[derive(Clone, Default, Deserialize, Serialize, PartialEq)]
#[serde(default)]
pub struct FeedFilter {
    pub action: FeedAction,
    pub disabled: bool,
    pub include: String,
    pub exclude: String,
    pub title_pattern: String,
    pub category_pattern: String,
    pub min_bytes: Option<u64>,
    pub max_bytes: Option<u64>,
    pub min_age_hours: Option<u32>,
    pub max_age_hours: Option<u32>,
    pub episode: Option<EpisodeFloor>,
    pub job_name: String,
    pub category: String,
    pub priority: Option<i32>,
    pub post_processing: Option<u8>,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct EpisodeFloor {
    pub season: u16,
    pub episode: u16,
    #[serde(default)]
    pub show: String,
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedAction {
    #[default]
    Accept,
    Reject,
    Require,
}

pub(crate) fn feed_pattern(
    pattern: &str,
) -> std::result::Result<Option<regex::Regex>, &'static str> {
    if pattern.is_empty() {
        return Ok(None);
    }
    if pattern.len() > 128 {
        return Err("Use RSS patterns of at most 128 bytes");
    }
    regex::RegexBuilder::new(pattern)
        .case_insensitive(true)
        .size_limit(256 * 1024)
        .dfa_size_limit(128 * 1024)
        .build()
        .map(Some)
        .map_err(|_| "Use a valid, bounded regular expression for RSS titles and categories")
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct Webhook {
    pub name: String,
    #[serde(default)]
    pub url: String,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub categories: Vec<String>,
    #[serde(default = "enabled")]
    pub completed: bool,
    #[serde(default = "enabled")]
    pub failed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events: Option<Vec<WebhookEvent>>,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WebhookEvent {
    Completed,
    Failed,
}

impl Webhook {
    pub fn subscribes(&self, event: WebhookEvent, category: &str) -> bool {
        self.enabled
            && self.sends(event)
            && (self.categories.is_empty() || self.categories.iter().any(|name| name == category))
    }

    pub fn sends(&self, event: WebhookEvent) -> bool {
        self.events.as_ref().map_or(
            match event {
                WebhookEvent::Completed => self.completed,
                WebhookEvent::Failed => self.failed,
            },
            |events| events.contains(&event),
        )
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleAction {
    Throttle,
    Pause,
    Resume,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct BandwidthSchedule {
    pub days: Vec<u8>,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_hour: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_hour: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_minute: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_minute: Option<u16>,
    pub action: ScheduleAction,
    #[serde(default)]
    pub bytes_per_second: u32,
}

impl BandwidthSchedule {
    fn window(&self) -> Option<(u16, u16)> {
        match (
            self.start_minute,
            self.end_minute,
            self.start_hour,
            self.end_hour,
        ) {
            (Some(start), Some(end), None, None) => Some((start, end)),
            (None, None, Some(start), Some(end)) => {
                Some((u16::from(start) * 60, u16::from(end) * 60))
            }
            _ => None,
        }
    }

    fn matches(&self, day: u8, minute: u16) -> bool {
        let Some((start, end)) = self.window().filter(|_| self.enabled) else {
            return false;
        };
        if start < end {
            self.days.contains(&day) && (start..end).contains(&minute)
        } else {
            (minute >= start && self.days.contains(&day))
                || (minute < end && self.days.contains(&((day + 6) % 7)))
        }
    }
}

#[derive(Clone, Copy, Serialize)]
pub struct Bandwidth {
    pub bytes_per_second: u32,
    pub configured_bytes_per_second: u32,
    pub percent: u8,
    pub schedule: Option<ScheduleAction>,
    pub paused: bool,
}

fn enabled() -> bool {
    true
}

const fn first_day() -> u8 {
    1
}

const fn default_feed_poll_minutes() -> u16 {
    15
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct Settings {
    pub servers: Vec<Server>,
    #[serde(default)]
    pub outbound_proxy: Option<Proxy>,
    pub destination: Destination,
    pub completed_path: String,
    pub categories: Vec<String>,
    #[serde(default)]
    pub category_rules: BTreeMap<String, CategoryRule>,
    #[serde(default)]
    pub feeds: Vec<Feed>,
    #[serde(default = "default_feed_poll_minutes")]
    pub feed_poll_minutes: u16,
    #[serde(default = "enabled")]
    pub enable_nzbsearch: bool,
    #[serde(default)]
    pub inbox: Option<crate::inbox::Inbox>,
    #[serde(default)]
    pub indexers: Vec<crate::indexers::Indexer>,
    #[serde(default)]
    pub notifications: Vec<crate::notifications::Target>,
    #[serde(default = "enabled")]
    pub helpful_warnings: bool,
    #[serde(default)]
    pub log_level: crate::diagnostics::Level,
    #[serde(default)]
    pub api_logging: bool,
    #[serde(default)]
    pub api_warnings: bool,
    #[serde(default)]
    pub webhooks: Vec<Webhook>,
    #[serde(default)]
    pub passwords: Option<Vec<String>>,
    #[serde(default)]
    pub password_count: usize,
    #[serde(default = "enabled")]
    pub reject_duplicates: bool,
    #[serde(default)]
    pub reject_duplicate_names: bool,
    #[serde(default)]
    pub backup_duplicate_indexes: bool,
    #[serde(default)]
    pub media_duplicates: crate::media_duplicates::Policy,
    #[serde(default = "enabled")]
    pub allow_incomplete_nzb: bool,
    #[serde(default)]
    pub queue_arrival_sort: crate::db::QueueSort,
    #[serde(default)]
    pub queue_arrival_descending: bool,
    #[serde(default)]
    pub queue_top_only: bool,
    #[serde(default)]
    pub history_max_entries: u32,
    #[serde(default)]
    pub global_bytes_per_second: u32,
    #[serde(default)]
    pub download: DownloadPolicy,
    #[serde(default)]
    pub selftest_host: String,
    #[serde(default)]
    pub bandwidth_schedules: Vec<BandwidthSchedule>,
    #[serde(default)]
    pub propagation_delay_seconds: u32,
    #[serde(default)]
    pub max_job_bytes: u64,
    #[serde(default)]
    pub retain_completed_nzbs: bool,
    #[serde(default)]
    pub output: crate::output::Policy,
    #[serde(default)]
    pub scheduled_actions: Vec<crate::scheduler::Rule>,
    #[serde(default)]
    pub monthly_quota_bytes: u64,
    #[serde(default)]
    pub quota_period: crate::scheduler::QuotaPeriod,
    #[serde(default = "first_day")]
    pub quota_rollover_day: u8,
    #[serde(default)]
    pub alerts: DashboardAlerts,
    #[serde(default)]
    pub dashboard: DashboardPreferences,
    #[serde(default)]
    pub interface_language: crate::locale::Language,
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct DashboardPreferences {
    pub refresh_seconds: u16,
    pub compact: bool,
    pub wide: bool,
    pub combined: bool,
    pub queue_size: bool,
    pub queue_priority: bool,
    pub history_size: bool,
    pub history_category: bool,
    pub date_style: DateStyle,
    pub clock: Clock,
    pub theme: Theme,
    pub shortcuts: bool,
    pub confirm_queue: bool,
    pub confirm_history: bool,
}

#[derive(Clone, Deserialize, Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum DateStyle {
    Short,
    #[default]
    Medium,
    Long,
}

#[derive(Clone, Deserialize, Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Clock {
    #[default]
    Locale,
    H12,
    H24,
}

#[derive(Clone, Deserialize, Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Theme {
    #[default]
    System,
    Light,
    Dark,
    Plum,
}

impl Default for DashboardPreferences {
    fn default() -> Self {
        Self {
            refresh_seconds: 3,
            compact: false,
            wide: false,
            combined: false,
            queue_size: false,
            queue_priority: false,
            history_size: false,
            history_category: false,
            date_style: DateStyle::default(),
            clock: Clock::default(),
            theme: Theme::default(),
            shortcuts: false,
            confirm_queue: true,
            confirm_history: true,
        }
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(default)]
pub struct DashboardAlerts {
    pub failures: bool,
    pub completions: bool,
    pub categories: Vec<String>,
}

impl Default for DashboardAlerts {
    fn default() -> Self {
        Self {
            failures: true,
            completions: false,
            categories: Vec::new(),
        }
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            outbound_proxy: None,
            destination: Destination::R2,
            completed_path: "/downloads/complete".into(),
            categories: ["tv", "movies", "music"].map(str::to_owned).into(),
            category_rules: BTreeMap::new(),
            feeds: Vec::new(),
            feed_poll_minutes: default_feed_poll_minutes(),
            enable_nzbsearch: true,
            inbox: None,
            indexers: Vec::new(),
            notifications: Vec::new(),
            helpful_warnings: true,
            log_level: Default::default(),
            api_logging: false,
            api_warnings: false,
            webhooks: Vec::new(),
            passwords: None,
            password_count: 0,
            reject_duplicates: true,
            reject_duplicate_names: false,
            backup_duplicate_indexes: false,
            media_duplicates: Default::default(),
            allow_incomplete_nzb: true,
            queue_arrival_sort: Default::default(),
            queue_arrival_descending: false,
            queue_top_only: false,
            history_max_entries: 0,
            global_bytes_per_second: 0,
            download: DownloadPolicy::default(),
            selftest_host: String::new(),
            bandwidth_schedules: Vec::new(),
            propagation_delay_seconds: 0,
            max_job_bytes: 0,
            retain_completed_nzbs: false,
            output: crate::output::Policy::default(),
            scheduled_actions: Vec::new(),
            monthly_quota_bytes: 0,
            quota_period: crate::scheduler::QuotaPeriod::default(),
            quota_rollover_day: first_day(),
            alerts: DashboardAlerts::default(),
            dashboard: DashboardPreferences::default(),
            interface_language: crate::locale::Language::default(),
        }
    }
}

pub fn valid_category(category: &str) -> bool {
    !category.is_empty()
        && category.len() <= 40
        && category
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

impl Settings {
    pub fn map_category<'a, 'b>(
        &'a self,
        tags: impl Iterator<Item = &'b str> + Clone,
    ) -> Option<&'a str> {
        self.categories.iter().find_map(|category| {
            let matches = tags.clone().any(|tag| {
                tag.eq_ignore_ascii_case(category)
                    || self.category_rules.get(category).is_some_and(|rule| {
                        rule.aliases
                            .iter()
                            .any(|alias| tag.eq_ignore_ascii_case(alias))
                    })
            });
            matches.then_some(category.as_str())
        })
    }

    pub fn rename_category(&mut self, from: &str, to: &str) -> bool {
        if from == "default"
            || to == "default"
            || !valid_category(to)
            || self
                .categories
                .iter()
                .any(|category| category.eq_ignore_ascii_case(to))
        {
            return false;
        }
        let Some(category) = self
            .categories
            .iter_mut()
            .find(|category| category.as_str() == from)
        else {
            return false;
        };
        *category = to.to_owned();
        if let Some(rule) = self.category_rules.remove(from) {
            self.category_rules.insert(to.to_owned(), rule);
        }
        let rename = |category: &mut String| {
            if category == from {
                *category = to.to_owned();
            }
        };
        for feed in &mut self.feeds {
            rename(&mut feed.category);
            for filter in &mut feed.filters {
                rename(&mut filter.category);
            }
        }
        for hook in &mut self.webhooks {
            hook.categories.iter_mut().for_each(rename);
        }
        for sorter in &mut self.output.sorters {
            sorter.categories.iter_mut().for_each(rename);
        }
        self.alerts.categories.iter_mut().for_each(rename);
        for rule in &mut self.scheduled_actions {
            if let crate::scheduler::Action::PauseCategory { category }
            | crate::scheduler::Action::ResumeCategory { category } = &mut rule.action
            {
                rename(category);
            }
        }
        true
    }

    pub fn category_processing(&self, category: &str) -> u8 {
        self.category_rules
            .get(category)
            .and_then(|rule| rule.post_processing)
            .unwrap_or_else(crate::coordinator::default_post_processing)
    }

    pub fn category_directory<'a>(&'a self, category: &'a str) -> &'a str {
        self.category_rules
            .get(category)
            .map(|rule| rule.directory.as_str())
            .filter(|directory| !directory.is_empty())
            .unwrap_or(category)
    }

    pub fn exceeds_job_size(&self, bytes: u64) -> bool {
        self.max_job_bytes != 0 && bytes > self.max_job_bytes
    }

    pub fn server_enabled(&self, server: &Server) -> bool {
        self.saved_server(server)
            .map_or(server.enabled, |candidate| candidate.enabled)
    }

    pub fn saved_server(&self, server: &Server) -> Option<&Server> {
        self.servers
            .iter()
            .find(|candidate| candidate.same_endpoint(server))
    }

    pub fn bandwidth(&self, limit: Option<i64>, now_ms: u64) -> Bandwidth {
        let percent = limit
            .filter(|rate| *rate < 0)
            .map_or(100, |rate| (-rate) as u8);
        let base = match limit {
            Some(rate) if rate >= 0 => rate as u32,
            _ if percent < 100 => {
                (u64::from(self.percentage_base()) * u64::from(percent)).div_ceil(100) as u32
            }
            _ => self.global_bytes_per_second,
        };
        let day = ((now_ms / 86_400_000 + 4) % 7) as u8;
        let minute = ((now_ms / 60_000) % 1_440) as u16;
        let schedule = self
            .bandwidth_schedules
            .iter()
            .rev()
            .find(|rule| rule.matches(day, minute));
        let bytes_per_second = match schedule {
            Some(rule) if matches!(rule.action, ScheduleAction::Throttle) => {
                if base == 0 {
                    rule.bytes_per_second
                } else {
                    base.min(rule.bytes_per_second)
                }
            }
            _ => base,
        };
        Bandwidth {
            bytes_per_second,
            configured_bytes_per_second: self.global_bytes_per_second,
            percent,
            schedule: schedule.map(|rule| rule.action),
            paused: schedule.is_some_and(|rule| matches!(rule.action, ScheduleAction::Pause)),
        }
    }

    pub fn percentage_base(&self) -> u32 {
        if self.global_bytes_per_second > 0 {
            self.global_bytes_per_second
        } else {
            self.servers
                .iter()
                .map(|server| server.bytes_per_second)
                .max()
                .unwrap_or(0)
        }
    }

    pub fn next_bandwidth_edge(&self, now_ms: u64) -> Option<u64> {
        use crate::scheduler::{week_minute, DAY_MINUTES, MINUTE_MS, WEEK_MINUTES};

        let current = now_ms / MINUTE_MS;
        let week_position = week_minute(current);
        self.bandwidth_schedules
            .iter()
            .filter(|rule| rule.enabled)
            .filter_map(|rule| Some((rule, rule.window()?)))
            .flat_map(|(rule, (start, end))| {
                let start = u64::from(start);
                let end = u64::from(end);
                let end = if end < start { end + DAY_MINUTES } else { end };
                rule.days.iter().flat_map(move |day| {
                    let base = u64::from(*day) * DAY_MINUTES;
                    [base + start, base + end]
                })
            })
            .map(|edge| (edge + WEEK_MINUTES - week_position) % WEEK_MINUTES)
            .filter(|offset| *offset != 0)
            .min()
            .map(|offset| (current + offset) * MINUTE_MS)
    }

    pub fn validate(&self) -> std::result::Result<(), &'static str> {
        if self
            .outbound_proxy
            .as_ref()
            .is_some_and(|proxy| proxy.endpoint().is_err() || proxy.credentials().is_err())
        {
            return Err(
                "Enter a SOCKS5 host, port and both login fields when authentication is required",
            );
        }
        if !self.selftest_host.is_empty()
            && crate::outbound::selftest_url(&self.selftest_host).is_none()
        {
            return Err("Enter a public DNS hostname for the HTTPS self-test");
        }
        if !(2..=120).contains(&self.dashboard.refresh_seconds) {
            return Err("Dashboard refresh must be between 2 and 120 seconds");
        }
        if self.download.minimum_completion_percent > 100
            || !(2..=32).contains(&self.download.article_cache_mib)
            || self.download.retry_delay_ms > 30_000
        {
            return Err("Set minimum completion to 0–100%, article cache to 2–32 MiB and retry delay to 0–30,000 milliseconds");
        }
        if self.max_job_bytes > crate::api::MAX_SAFE_INTEGER {
            return Err("Enter a maximum job size from 0 to 9007199254740991 bytes");
        }
        if self.propagation_delay_seconds > 7 * 24 * 60 * 60 {
            return Err("Set a propagation delay of up to seven days");
        }
        if self.bandwidth_schedules.len() > 32
            || self.bandwidth_schedules.iter().any(|rule| {
                rule.days.is_empty()
                    || rule.days.len() > 7
                    || rule.days.iter().any(|day| *day > 6)
                    || !rule
                        .window()
                        .is_some_and(|(start, end)| start < 1_440 && end <= 1_440 && start != end)
                    || (matches!(rule.action, ScheduleAction::Throttle)
                        && rule.bytes_per_second == 0)
            })
        {
            return Err(
                "Use up to 32 bandwidth schedules with valid UTC times, weekdays and limits",
            );
        }
        if self.history_max_entries > 100_000 {
            return Err("Use a history limit between 0 and 100,000 entries");
        }
        if self.categories.len() > 40 || self.categories.iter().any(|name| !valid_category(name)) {
            return Err("Enter up to 40 categories using letters, numbers, underscores or hyphens");
        }
        if self.alerts.categories.len() > 40
            || self
                .alerts
                .categories
                .iter()
                .any(|category| category != "default" && !self.categories.contains(category))
        {
            return Err("Choose configured categories for dashboard alerts");
        }
        crate::scheduler::validate(self)?;
        for (category, rule) in &self.category_rules {
            if !self.categories.contains(category)
                || !(-2..=3).contains(&rule.priority)
                || rule.post_processing.is_some_and(|level| level > 3)
                || rule.aliases.len() > 24
                || rule.aliases.iter().any(|alias| {
                    alias.trim() != alias
                        || alias.is_empty()
                        || alias.len() > 80
                        || alias.contains(',')
                        || alias.chars().any(char::is_control)
                })
                || (!rule.directory.is_empty()
                    && (rule.directory.len() > 240
                        || !rule.directory.split('/').all(valid_category)))
            {
                return Err(
                    "Use a configured category, a valid priority and processing level, a relative directory path, and valid aliases",
                );
            }
        }
        if self.passwords.as_ref().is_some_and(|passwords| {
            passwords.len() > 16
                || passwords.iter().any(|password| {
                    password.is_empty()
                        || password.len() > 256
                        || password.chars().any(char::is_control)
                })
        }) {
            return Err("Enter up to 16 archive passwords of at most 256 bytes each");
        }
        self.validate_integrations()?;
        crate::indexers::validate(&self.indexers)?;
        crate::notifications::validate(&self.notifications, &self.categories)?;
        if let Some(inbox) = &self.inbox {
            inbox.validate(self)?;
        }
        self.output.validate()?;
        if self.completed_path.len() > 512
            || !self.completed_path.starts_with('/')
            || self.completed_path.contains('\\')
            || self.completed_path.chars().any(char::is_control)
            || self
                .completed_path
                .split('/')
                .any(|part| matches!(part, "." | ".."))
        {
            return Err("Enter an absolute completed download path");
        }
        if self.servers.len() > MAX_SERVERS {
            return Err("Configure up to eight Usenet servers");
        }
        let mut endpoints = std::collections::BTreeSet::new();
        for server in &self.servers {
            if !server.policy.valid() {
                return Err("Check the server pipeline depth, timeout, retry, retention, expiry and outage limits");
            }
            if server.display_name.len() > 80
                || server.notes.len() > 240
                || server
                    .display_name
                    .chars()
                    .chain(server.notes.chars())
                    .any(char::is_control)
            {
                return Err("Enter a display name up to 80 bytes and notes up to 240 bytes");
            }
            if !endpoints.insert((server.host_key(), server.port))
                || !(1..=4).contains(&server.connections)
                || server.tier > 7
                || (server.bytes_per_second != 0 && server.bytes_per_second < 64 * 1024)
                || server.origin().is_err()
                || server.credentials().is_err()
                || server.route().is_err()
            {
                return Err(
                    "Check the server address, credentials, transport and connection limits",
                );
            }
        }
        if let Destination::S3 { external } = &self.destination {
            if external.config().is_err() {
                return Err("Check the HTTPS S3 endpoint, bucket, region and credentials");
            }
        }
        Ok(())
    }

    fn validate_integrations(&self) -> std::result::Result<(), &'static str> {
        if self.feeds.len() > 8 || self.webhooks.len() > 4 {
            return Err("Configure up to eight feeds and four webhooks");
        }
        if !(15..=1440).contains(&self.feed_poll_minutes)
            || !self.feed_poll_minutes.is_multiple_of(15)
        {
            return Err("Set the RSS poll interval to a multiple of 15 minutes, up to one day");
        }
        let mut names = BTreeSet::new();
        for (name, url) in self
            .feeds
            .iter()
            .map(|item| (&item.name, &item.url))
            .chain(self.webhooks.iter().map(|item| (&item.name, &item.url)))
        {
            if !valid_category(name) || !names.insert(name) || !crate::outbound::valid_url(url) {
                return Err("Use unique feed and webhook names and public HTTPS URLs");
            }
        }
        for feed in &self.feeds {
            if feed.alternate_urls.len() > 3
                || feed
                    .alternate_urls
                    .iter()
                    .any(|url| url == &feed.url || !crate::outbound::valid_url(url))
                || feed.alternate_urls.iter().collect::<BTreeSet<_>>().len()
                    != feed.alternate_urls.len()
            {
                return Err("Use up to three distinct alternate public HTTPS feed URLs");
            }
            feed_pattern(&feed.title_cleanup)?;
            let valid_defaults = |category: &str, priority: Option<i32>, processing: Option<u8>| {
                (category.is_empty()
                    || category == "default"
                    || self.categories.iter().any(|name| name == category))
                    && priority.is_none_or(|priority| (-2..=3).contains(&priority))
                    && processing.is_none_or(|level| level <= 3)
            };
            if !valid_defaults(&feed.category, feed.priority, feed.post_processing) {
                return Err("Use a configured RSS category, valid priority and processing level");
            }
            if feed.filters.is_empty()
                || feed.filters.len() > 16
                || feed.filters.iter().any(|rule| {
                    rule.include.len() > 128
                        || rule.exclude.len() > 128
                        || !valid_defaults(&rule.category, rule.priority, rule.post_processing)
                })
            {
                return Err("Use 1 to 16 RSS filters with valid categories, priorities and processing levels");
            }
            for rule in &feed.filters {
                feed_pattern(&rule.title_pattern)?;
                feed_pattern(&rule.category_pattern)?;
                if rule.job_name.len() > 180
                    || rule.job_name.chars().any(char::is_control)
                    || rule.episode.as_ref().is_some_and(|floor| {
                        floor.show.len() > 128 || floor.show.chars().any(char::is_control)
                    })
                    || rule
                        .min_age_hours
                        .zip(rule.max_age_hours)
                        .is_some_and(|(min, max)| min > max)
                {
                    return Err("Use ordered RSS age limits and bounded episode and job titles");
                }
                if rule
                    .min_bytes
                    .zip(rule.max_bytes)
                    .is_some_and(|(min, max)| min > max)
                    || rule
                        .min_bytes
                        .into_iter()
                        .chain(rule.max_bytes)
                        .any(|size| size > 9_007_199_254_740_991)
                {
                    return Err("Use ordered RSS size limits between 0 and 9007199254740991 bytes");
                }
            }
        }
        if self.webhooks.iter().any(|hook| {
            (!hook.sends(WebhookEvent::Completed) && !hook.sends(WebhookEvent::Failed))
                || hook.events.as_ref().is_some_and(|events| events.len() > 2)
                || hook
                    .secret
                    .as_ref()
                    .is_some_and(|secret| secret.len() > 256)
        }) {
            return Err("Select webhook events and use a secret of at most 256 bytes");
        }
        if self.webhooks.iter().any(|hook| {
            hook.categories.len() > 40
                || hook
                    .categories
                    .iter()
                    .any(|category| category != "default" && !self.categories.contains(category))
        }) {
            return Err("Choose configured categories for webhooks");
        }
        Ok(())
    }

    pub fn without_secrets(mut self) -> Self {
        self.password_count = self.passwords.take().map_or(0, |passwords| passwords.len());
        for feed in &mut self.feeds {
            feed.url.clear();
            feed.alternate_urls.iter_mut().for_each(String::clear);
        }
        for target in &mut self.notifications {
            target.provider.redact();
        }
        for indexer in &mut self.indexers {
            indexer.api_key.clear();
        }
        for webhook in &mut self.webhooks {
            webhook.url.clear();
            webhook.secret = None;
            webhook.completed = webhook.sends(WebhookEvent::Completed);
            webhook.failed = webhook.sends(WebhookEvent::Failed);
        }
        for server in &mut self.servers {
            server.login.password.clear();
            if let Transport::Socks5 { proxy } = &mut server.transport {
                proxy.login.password.clear();
            }
        }
        if let Some(proxy) = &mut self.outbound_proxy {
            proxy.login.password.clear();
        }
        if let Destination::S3 { external } = &mut self.destination {
            external.secret_key.clear();
        }
        self
    }

    pub fn reuse_secrets(&mut self, old: &Self) {
        self.password_count = 0;
        if let (Some(proxy), Some(previous)) = (&mut self.outbound_proxy, &old.outbound_proxy) {
            proxy.reuse_password(previous);
        }
        if self.passwords.is_none() {
            self.passwords.clone_from(&old.passwords);
        }
        for feed in &mut self.feeds {
            if let Some(previous) = old.feeds.iter().find(|item| item.name == feed.name) {
                if feed.url.is_empty() {
                    feed.url.clone_from(&previous.url);
                }
                if feed.alternate_urls.len() == previous.alternate_urls.len()
                    && feed.alternate_urls.iter().all(String::is_empty)
                {
                    feed.alternate_urls.clone_from(&previous.alternate_urls);
                }
            }
        }
        for target in &mut self.notifications {
            if let Some(previous) = old
                .notifications
                .iter()
                .find(|item| item.name == target.name)
            {
                target.provider.reuse(&previous.provider);
            }
        }
        for indexer in &mut self.indexers {
            if indexer.api_key.is_empty() {
                if let Some(previous) = old.indexers.iter().find(|item| {
                    item.name == indexer.name
                        && item.endpoint == indexer.endpoint
                        && item.api_path == indexer.api_path
                }) {
                    indexer.api_key.clone_from(&previous.api_key);
                }
            }
        }
        for webhook in &mut self.webhooks {
            if let Some(previous) = old.webhooks.iter().find(|item| item.name == webhook.name) {
                if webhook.url.is_empty() {
                    webhook.url.clone_from(&previous.url);
                }
                if webhook.secret.is_none() && webhook.url == previous.url {
                    webhook.secret.clone_from(&previous.secret);
                }
            }
        }
        for server in &mut self.servers {
            let Some(previous) = old
                .servers
                .iter()
                .find(|previous| server.host == previous.host && server.port == previous.port)
            else {
                continue;
            };
            if server.login.password.is_empty() && server.login.username == previous.login.username
            {
                server.login.password.clone_from(&previous.login.password);
            }
            if let (Transport::Socks5 { proxy }, Transport::Socks5 { proxy: previous }) =
                (&mut server.transport, &previous.transport)
            {
                proxy.reuse_password(previous);
            }
        }
        if let (Destination::S3 { external }, Destination::S3 { external: previous }) =
            (&mut self.destination, &old.destination)
        {
            if external.secret_key.is_empty()
                && external.endpoint == previous.endpoint
                && external.access_key == previous.access_key
            {
                external.secret_key.clone_from(&previous.secret_key);
            }
        }
    }
}

pub(crate) fn config_key(env: &Env) -> Result<[u8; 32]> {
    STANDARD
        .decode(env.secret("CONFIG_KEY")?.to_string())
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| error("invalid configuration encryption key"))
}

fn cipher(env: &Env) -> Result<Aes256Gcm> {
    Ok(Aes256Gcm::new(&config_key(env)?.into()))
}

pub(crate) fn seal(env: &Env, data: &[u8], context: &[u8]) -> Result<String> {
    seal_with(&cipher(env)?, data, context)
}

pub(crate) fn seal_with(cipher: &Aes256Gcm, data: &[u8], context: &[u8]) -> Result<String> {
    let mut nonce = [0; 12];
    getrandom::fill(&mut nonce).map_err(|_| error("could not generate configuration nonce"))?;
    let ciphertext = cipher
        .encrypt(
            &Nonce::from(nonce),
            Payload {
                msg: data,
                aad: context,
            },
        )
        .map_err(|_| error("could not encrypt configuration"))?;
    let mut encoded = nonce.to_vec();
    encoded.extend(ciphertext);
    Ok(STANDARD.encode(encoded))
}

pub(crate) fn unseal(env: &Env, value: &str, context: &[u8]) -> Result<Vec<u8>> {
    unseal_with(&cipher(env)?, value, context)
}

pub(crate) fn unseal_with(cipher: &Aes256Gcm, value: &str, context: &[u8]) -> Result<Vec<u8>> {
    let data = STANDARD
        .decode(value)
        .map_err(|_| error("invalid stored configuration"))?;
    let (nonce, ciphertext) = data
        .split_first_chunk::<12>()
        .ok_or_else(|| error("invalid stored configuration"))?;
    cipher
        .decrypt(
            &Nonce::from(*nonce),
            Payload {
                msg: ciphertext,
                aad: context,
            },
        )
        .map_err(|_| error("could not decrypt stored configuration"))
}

fn decode_settings<T: serde::de::DeserializeOwned + Default>(
    env: &Env,
    value: Option<String>,
) -> Result<T> {
    let Some(value) = value else {
        return Ok(T::default());
    };
    let bytes = unseal(env, &value, &[])?;
    serde_json::from_slice(&bytes).map_err(|_| error("invalid stored configuration"))
}

pub(crate) fn decode(env: &Env, value: Option<String>) -> Result<Settings> {
    decode_settings(env, value)
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(crate) struct ArticleSettings {
    pub servers: Vec<Server>,
    pub outbound_proxy: Option<Proxy>,
    pub download: DownloadPolicy,
}

impl ArticleSettings {
    /// The job pins download options and provider selection. Other endpoints
    /// can still change the connection cap shared by this batch.
    pub fn same_batch(&self, next: &Self, snapshot: &Self, server: &Server) -> bool {
        if std::ptr::eq(self, next) {
            return true;
        }
        let cap = |settings: &Self| {
            server.connection_cap(snapshot.servers.iter().chain(&settings.servers))
        };
        let saved = self.saved_server(server);
        let uses_proxy = matches!(server.transport, Transport::DirectTls)
            || saved.is_some_and(|s| matches!(s.transport, Transport::DirectTls));
        if uses_proxy && self.outbound_proxy != next.outbound_proxy {
            return false;
        }
        cap(self) == cap(next)
            && match (saved, next.saved_server(server)) {
                (Some(a), Some(b)) => {
                    a.enabled == b.enabled
                        && a.same_connection(b)
                        && a.policy.reuse_connections == b.policy.reuse_connections
                        && a.policy.retention_days == b.policy.retention_days
                        && a.policy.expires_at == b.policy.expires_at
                        && a.policy.quota_bytes == b.policy.quota_bytes
                        && a.policy.quota_starting_bytes == b.policy.quota_starting_bytes
                        && a.policy.disable_penalties == b.policy.disable_penalties
                        && a.policy.outage_backoff_seconds == b.policy.outage_backoff_seconds
                }
                (None, None) => true,
                _ => false,
            }
    }

    pub async fn current(env: &Env, db: &Db) -> Result<std::rc::Rc<Self>> {
        cached(&DECODED_ARTICLES, env, "live", sealed_current(db).await?)
    }

    /// The settings `id` downloads with and the live ones, or `None` when a batch must not be
    /// read: its job stopped, or got other settings than the `expected` ones. A batch that
    /// names none is bound to the ones found here, so that a later check refuses others.
    pub async fn for_batch(
        env: &Env,
        db: &Db,
        id: &str,
        expected: &mut Option<String>,
    ) -> Result<Option<(std::rc::Rc<Self>, std::rc::Rc<Self>)>> {
        let (settings, current, active) = Self::for_report(env, db, id, expected).await?;
        Ok(settings
            .filter(|_| active)
            .map(|settings| (settings, current)))
    }

    /// The `expected` settings when they are still known, the live ones, and whether a batch may
    /// be read with them. A failure that is reported late belongs to the `expected` settings,
    /// even when the job has stopped or has others.
    pub async fn for_report(
        env: &Env,
        db: &Db,
        id: &str,
        expected: &mut Option<String>,
    ) -> Result<(Option<std::rc::Rc<Self>>, std::rc::Rc<Self>, bool)> {
        #[derive(Default, Deserialize)]
        struct Sealed {
            snapshot: Option<String>,
            live: Option<String>,
            active: u8,
        }
        let row: Option<Sealed> = db
            .sql(
                "SELECT snapshot, (SELECT sealed FROM configuration WHERE id = 1) AS live,
                        running = 1 AND cleanup = 0 AND state <> 'cancelling'
                          AND snapshot IS NOT NULL AS active
                 FROM jobs WHERE id = ?",
                &[id.into()],
            )?
            .first(None)
            .await?;
        let Sealed {
            snapshot,
            live,
            active,
        } = row.unwrap_or_default();
        let found = snapshot.as_deref().map(digest);
        let active = active != 0;
        if active && expected.is_none() {
            expected.clone_from(&found);
        }
        let current = cached(&DECODED_ARTICLES, env, "live", live)?;
        if found.is_some() && found == *expected {
            let scope = format!("job:{id}");
            let settings = cached(&DECODED_ARTICLES, env, &scope, snapshot)?;
            return Ok((Some(settings), current, active));
        }
        Ok((Self::named(expected.as_deref()), current, false))
    }

    /// What `for_report` still knows when the database cannot be read. Nothing shows then that
    /// a batch may be read.
    pub fn remembered(
        expected: Option<&str>,
    ) -> (Option<std::rc::Rc<Self>>, std::rc::Rc<Self>, bool) {
        let live = DECODED_ARTICLES.with_borrow(|entries| {
            let live = entries.iter().find(|entry| entry.scope == "live");
            live.map(|entry| entry.settings.clone())
        });
        (Self::named(expected), live.unwrap_or_default(), false)
    }

    /// The settings with this digest, whichever job or read they were decoded for.
    fn named(digest: Option<&str>) -> Option<std::rc::Rc<Self>> {
        DECODED_ARTICLES.with_borrow(|entries| {
            let named = entries.iter().find(|entry| Some(&*entry.digest) == digest);
            named.map(|entry| entry.settings.clone())
        })
    }

    /// The settings that name a batch's provider object. A cached copy is returned without a
    /// look at the job, which that object checks with `for_batch` before it reads anything.
    pub async fn for_route(
        env: &Env,
        db: &Db,
        id: &str,
        expected: &mut Option<String>,
    ) -> Result<Option<std::rc::Rc<Self>>> {
        let scope = format!("job:{id}");
        if let Some(settings) = expected
            .as_deref()
            .and_then(|digest| decoded(&DECODED_ARTICLES, &scope, digest))
        {
            return Ok(Some(settings));
        }
        let settings = Self::for_batch(env, db, id, expected).await?;
        Ok(settings.map(|(snapshot, _)| snapshot))
    }

    pub fn saved_server(&self, server: &Server) -> Option<&Server> {
        self.servers
            .iter()
            .find(|candidate| candidate.same_endpoint(server))
    }
}

pub async fn sealed_current(db: &Db) -> Result<Option<String>> {
    sealed_current_statement(db).first(Some("sealed")).await
}

pub(crate) fn sealed_current_statement(db: &Db) -> worker::D1PreparedStatement {
    db.prepare("SELECT sealed FROM configuration WHERE id = 1")
}

pub async fn current(env: &Env, db: &Db) -> Result<Settings> {
    decode(env, sealed_current(db).await?)
}

pub async fn sealed_snapshot(db: &Db, id: &str) -> Result<Option<String>> {
    #[derive(Deserialize)]
    struct Snapshot {
        snapshot: Option<String>,
    }
    let row: Snapshot = db
        .sql("SELECT snapshot FROM jobs WHERE id = ?", &[id.into()])?
        .first(None)
        .await?
        .ok_or_else(|| error("job has no active configuration"))?;
    Ok(row.snapshot)
}

pub async fn snapshot(env: &Env, db: &Db, id: &str) -> Result<Settings> {
    decode(env, sealed_snapshot(db, id).await?)
}

pub fn encode(env: &Env, settings: &Settings) -> Result<String> {
    let data = serde_json::to_vec(settings).map_err(|_| error("invalid configuration"))?;
    seal(env, &data, &[])
}

pub async fn live_bandwidth(env: &Env, db: &Db) -> Result<Bandwidth> {
    let live = db.live_controls().await?;
    let settings = decode(env, live.sealed)?;
    Ok(settings.bandwidth(live.speed_limit, worker::Date::now().as_millis()))
}

pub fn digest(sealed: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(sealed.as_bytes())[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

struct Decoded<T> {
    scope: String,
    digest: String,
    settings: std::rc::Rc<T>,
}

type SettingsCache<T> = std::thread::LocalKey<std::cell::RefCell<Vec<Decoded<T>>>>;

thread_local! {
    static DECODED: std::cell::RefCell<Vec<Decoded<Settings>>> = const { std::cell::RefCell::new(Vec::new()) };
    static DECODED_ARTICLES: std::cell::RefCell<Vec<Decoded<ArticleSettings>>> = const { std::cell::RefCell::new(Vec::new()) };
}
const DECODED_ENTRIES: usize = 8;

fn decoded<T: 'static>(
    cache: &'static SettingsCache<T>,
    scope: &str,
    digest: &str,
) -> Option<std::rc::Rc<T>> {
    cache.with_borrow(|entries| {
        entries
            .iter()
            .find(|entry| entry.scope == scope && entry.digest == digest)
            .map(|entry| entry.settings.clone())
    })
}

pub fn decode_cached(
    env: &Env,
    scope: &str,
    sealed: Option<String>,
) -> Result<std::rc::Rc<Settings>> {
    cached(&DECODED, env, scope, sealed)
}

pub fn last_decoded(scope: &str) -> Option<std::rc::Rc<Settings>> {
    DECODED.with_borrow(|entries| {
        entries
            .iter()
            .find(|entry| entry.scope == scope)
            .map(|entry| entry.settings.clone())
    })
}

fn cached<T: serde::de::DeserializeOwned + Default + 'static>(
    cache: &'static SettingsCache<T>,
    env: &Env,
    scope: &str,
    sealed: Option<String>,
) -> Result<std::rc::Rc<T>> {
    let Some(sealed) = sealed else {
        cache.with_borrow_mut(|entries| entries.retain(|entry| entry.scope != scope));
        return Ok(std::rc::Rc::new(T::default()));
    };
    let known = digest(&sealed);
    if let Some(settings) = decoded(cache, scope, &known) {
        return Ok(settings);
    }
    let settings = std::rc::Rc::new(decode_settings::<T>(env, Some(sealed))?);
    cache.with_borrow_mut(|entries| {
        entries.retain(|entry| entry.scope != scope);
        if entries.len() >= DECODED_ENTRIES {
            entries.remove(0);
        }
        entries.push(Decoded {
            scope: scope.to_owned(),
            digest: known,
            settings: settings.clone(),
        });
    });
    Ok(settings)
}

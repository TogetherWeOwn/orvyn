use std::collections::{BTreeMap, BTreeSet};

use aes_gcm::{
    aead::{Aead, KeyInit},
    Aes256Gcm, Nonce,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use nzb_storage::s3::{AddressingStyle, Credentials, S3Config};
use nzb_transport::{nntp, workers::Endpoint, ProxyCredentials};
use serde::{Deserialize, Serialize};
use worker::{Env, Result};

use crate::{db::Db, error};

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Login {
    pub username: String,
    pub password: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Proxy {
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub login: Login,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Transport {
    DirectTls,
    Socks5 { proxy: Proxy },
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Server {
    pub host: String,
    pub port: u16,
    pub connections: u8,
    #[serde(default)]
    pub tier: u8,
    #[serde(default)]
    pub bytes_per_second: u32,
    #[serde(default)]
    pub login: Login,
    pub transport: Transport,
}

impl Server {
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
        use nzb_transport::workers::Route;
        match &self.transport {
            Transport::DirectTls => Ok(Route::DirectTls),
            Transport::Socks5 { proxy } => Ok(Route::Socks5 {
                proxy: Endpoint::new(&proxy.host, proxy.port)?,
                credentials: if proxy.login.username.is_empty() && proxy.login.password.is_empty() {
                    None
                } else {
                    Some(ProxyCredentials::new(
                        &proxy.login.username,
                        &proxy.login.password,
                    )?)
                },
            }),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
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

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Destination {
    R2,
    S3 { external: External },
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct CategoryRule {
    pub priority: i32,
    pub directory: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Feed {
    pub name: String,
    #[serde(default)]
    pub url: String,
    pub filters: Vec<FeedFilter>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct FeedFilter {
    pub include: String,
    pub exclude: String,
    pub category: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Webhook {
    pub name: String,
    #[serde(default)]
    pub url: String,
    #[serde(default = "enabled")]
    pub completed: bool,
    #[serde(default = "enabled")]
    pub failed: bool,
}

fn enabled() -> bool {
    true
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Settings {
    pub servers: Vec<Server>,
    pub destination: Destination,
    pub completed_path: String,
    pub categories: Vec<String>,
    #[serde(default)]
    pub category_rules: BTreeMap<String, CategoryRule>,
    #[serde(default)]
    pub feeds: Vec<Feed>,
    #[serde(default)]
    pub webhooks: Vec<Webhook>,
    #[serde(default)]
    pub passwords: Option<Vec<String>>,
    #[serde(default)]
    pub password_count: usize,
    #[serde(default = "enabled")]
    pub reject_duplicates: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            destination: Destination::R2,
            completed_path: "/downloads/complete".into(),
            categories: ["tv", "movies", "music"].map(str::to_owned).into(),
            category_rules: BTreeMap::new(),
            feeds: Vec::new(),
            webhooks: Vec::new(),
            passwords: None,
            password_count: 0,
            reject_duplicates: true,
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
    pub fn validate(&self) -> std::result::Result<(), &'static str> {
        if self.categories.len() > 40 || self.categories.iter().any(|name| !valid_category(name)) {
            return Err("Enter up to 40 categories using letters, numbers, underscores or hyphens");
        }
        for (category, rule) in &self.category_rules {
            if !self.categories.contains(category)
                || !(-2..=3).contains(&rule.priority)
                || (!rule.directory.is_empty() && !valid_category(&rule.directory))
            {
                return Err(
                    "Use a configured category, a valid priority and a single directory name",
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
        if self.servers.len() > 8 {
            return Err("Configure up to eight Usenet servers");
        }
        let mut endpoints = std::collections::BTreeSet::new();
        for server in &self.servers {
            if !endpoints.insert((
                server.host.trim_end_matches('.').to_ascii_lowercase(),
                server.port,
            )) || !(1..=4).contains(&server.connections)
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
            if feed.filters.is_empty()
                || feed.filters.len() > 16
                || feed.filters.iter().any(|rule| {
                    rule.include.len() > 128
                        || rule.exclude.len() > 128
                        || !(rule.category.is_empty() || self.categories.contains(&rule.category))
                })
            {
                return Err("Use up to 16 filters per feed with configured categories");
            }
        }
        if self
            .webhooks
            .iter()
            .any(|hook| !hook.completed && !hook.failed)
        {
            return Err("Select at least one event for each webhook");
        }
        Ok(())
    }

    pub fn without_secrets(mut self) -> Self {
        self.password_count = self.passwords.take().map_or(0, |passwords| passwords.len());
        for feed in &mut self.feeds {
            feed.url.clear();
        }
        for webhook in &mut self.webhooks {
            webhook.url.clear();
        }
        for server in &mut self.servers {
            server.login.password.clear();
            if let Transport::Socks5 { proxy } = &mut server.transport {
                proxy.login.password.clear();
            }
        }
        if let Destination::S3 { external } = &mut self.destination {
            external.secret_key.clear();
        }
        self
    }

    pub fn reuse_secrets(&mut self, old: &Self) {
        self.password_count = 0;
        if self.passwords.is_none() {
            self.passwords.clone_from(&old.passwords);
        }
        for feed in &mut self.feeds {
            if feed.url.is_empty() {
                if let Some(previous) = old.feeds.iter().find(|item| item.name == feed.name) {
                    feed.url.clone_from(&previous.url);
                }
            }
        }
        for webhook in &mut self.webhooks {
            if webhook.url.is_empty() {
                if let Some(previous) = old.webhooks.iter().find(|item| item.name == webhook.name) {
                    webhook.url.clone_from(&previous.url);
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
                if proxy.login.password.is_empty()
                    && proxy.login.username == previous.login.username
                    && proxy.host == previous.host
                    && proxy.port == previous.port
                {
                    proxy.login.password.clone_from(&previous.login.password);
                }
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

fn cipher(env: &Env) -> Result<Aes256Gcm> {
    let key = STANDARD
        .decode(env.secret("CONFIG_KEY")?.to_string())
        .map_err(|_| error("invalid configuration encryption key"))?;
    Aes256Gcm::new_from_slice(&key).map_err(|_| error("invalid configuration encryption key"))
}

fn encode(env: &Env, settings: &Settings) -> Result<String> {
    let mut nonce = [0; 12];
    getrandom::fill(&mut nonce).map_err(|_| error("could not generate configuration nonce"))?;
    let data = serde_json::to_vec(settings).map_err(|_| error("invalid configuration"))?;
    let ciphertext = cipher(env)?
        .encrypt(&Nonce::from(nonce), data.as_slice())
        .map_err(|_| error("could not encrypt configuration"))?;
    let mut encoded = nonce.to_vec();
    encoded.extend(ciphertext);
    Ok(STANDARD.encode(encoded))
}

pub(crate) fn decode(env: &Env, value: Option<String>) -> Result<Settings> {
    let Some(value) = value else {
        return Ok(Settings::default());
    };
    let data = STANDARD
        .decode(value)
        .map_err(|_| error("invalid stored configuration"))?;
    let (nonce, ciphertext) = data
        .split_first_chunk::<12>()
        .ok_or_else(|| error("invalid stored configuration"))?;
    let bytes = cipher(env)?
        .decrypt(&Nonce::from(*nonce), ciphertext)
        .map_err(|_| error("could not decrypt stored configuration"))?;
    serde_json::from_slice(&bytes).map_err(|_| error("invalid stored configuration"))
}

pub async fn current(env: &Env, db: &Db) -> Result<Settings> {
    decode(
        env,
        db.0.prepare("SELECT sealed FROM configuration WHERE id = 1")
            .first(Some("sealed"))
            .await?,
    )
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

pub async fn save(env: &Env, db: &Db, settings: &Settings) -> Result<()> {
    let sealed = encode(env, settings)?;
    db.sql("INSERT INTO configuration VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET sealed = excluded.sealed",
        &[sealed.into()])?.run().await?;
    Ok(())
}

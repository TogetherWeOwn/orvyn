use std::collections::{BTreeMap, BTreeSet};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use nzb_core::observability;
use serde::{Deserialize, Serialize};
use serde_json::json;
use worker::{Env, Headers, Method, Result};

use crate::{config, error, integrations, outbound};

pub mod events;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    ServiceReady,
    JobAdded,
    Paused,
    Resumed,
    Processing,
    Completed,
    Failed,
    StorageLimit,
    Quota,
    NewLogin,
    Warning,
    Error,
    QueueDrained,
    Rss,
    Other,
}

impl Kind {
    pub const fn key(self) -> &'static str {
        match self {
            Self::ServiceReady => "service_ready",
            Self::JobAdded => "job_added",
            Self::Paused => "paused",
            Self::Resumed => "resumed",
            Self::Processing => "processing",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::StorageLimit => "storage_limit",
            Self::Quota => "quota",
            Self::NewLogin => "new_login",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::QueueDrained => "queue_drained",
            Self::Rss => "rss",
            Self::Other => "other",
        }
    }

    pub const fn title(self) -> &'static str {
        match self {
            Self::ServiceReady => "Service ready",
            Self::JobAdded => "Job added",
            Self::Paused => "Downloads paused",
            Self::Resumed => "Downloads resumed",
            Self::Processing => "Post-processing started",
            Self::Completed => "Download completed",
            Self::Failed => "Download failed",
            Self::StorageLimit => "Storage limit reached",
            Self::Quota => "Download quota reached",
            Self::NewLogin => "New browser login",
            Self::Warning => "Service warning",
            Self::Error => "Service error",
            Self::QueueDrained => "Download queue drained",
            Self::Rss => "RSS poll",
            Self::Other => "Operator message",
        }
    }

    pub fn preference(self) -> Self {
        if self == Self::Resumed {
            Self::Paused
        } else {
            self
        }
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
pub struct Target {
    pub name: String,
    pub enabled: bool,
    #[serde(default)]
    pub categories: Vec<String>,
    #[serde(default)]
    pub events: BTreeMap<Kind, i8>,
    #[serde(flatten)]
    pub provider: Provider,
}

#[derive(Clone, Deserialize, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Provider {
    Email {
        #[serde(default)]
        url: String,
        from: String,
        to: Vec<String>,
        #[serde(default)]
        account: String,
        #[serde(default)]
        token: String,
    },
    Prowl {
        #[serde(default)]
        api_key: String,
    },
    Pushover {
        #[serde(default)]
        token: String,
        #[serde(default)]
        user_key: String,
        #[serde(default)]
        device: String,
        #[serde(default = "default_retry")]
        emergency_retry: u16,
        #[serde(default = "default_expire")]
        emergency_expire: u16,
    },
    Pushbullet {
        #[serde(default)]
        api_key: String,
        #[serde(default)]
        device: String,
    },
    Webhook {
        #[serde(default)]
        url: String,
        #[serde(default)]
        secret: String,
    },
}

const fn default_retry() -> u16 {
    60
}
const fn default_expire() -> u16 {
    3600
}

impl Target {
    pub fn priority(&self, kind: Kind, category: &str) -> Option<i8> {
        if !self.enabled
            || (!category.is_empty()
                && !self.categories.is_empty()
                && !self
                    .categories
                    .iter()
                    .any(|configured| configured == category))
        {
            return None;
        }
        self.events
            .get(&kind.preference())
            .copied()
            .filter(|priority| *priority != -3)
    }
}

fn credential(value: &str, required: bool) -> bool {
    (!required || !value.is_empty())
        && value.len() <= 256
        && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn plain(value: &str, limit: usize) -> bool {
    value.len() <= limit && !value.chars().any(char::is_control)
}

fn email(value: &str) -> bool {
    value.len() <= 254
        && value.split_once('@').is_some_and(|(local, host)| {
            !local.is_empty()
                && host.contains('.')
                && !host.starts_with('.')
                && !host.ends_with('.')
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"@._+-".contains(&byte))
                && !host.contains('@')
        })
}

pub fn validate(
    targets: &[Target],
    categories: &[String],
) -> std::result::Result<(), &'static str> {
    if targets.len() > 8 {
        return Err("Configure up to eight notification destinations");
    }
    let mut names = BTreeSet::new();
    for target in targets {
        if !config::valid_category(&target.name)
            || !names.insert(&target.name)
            || target.categories.len() > categories.len() + 1
            || target
                .categories
                .iter()
                .any(|category| category != "default" && !categories.contains(category))
            || target.events.contains_key(&Kind::Resumed)
            || target
                .events
                .values()
                .any(|priority| !(-3..=2).contains(priority))
        {
            return Err(
                "Use unique notification names, saved categories, and priorities from -3 to 2",
            );
        }
        let valid = match &target.provider {
            Provider::Email {
                url,
                from,
                to,
                account,
                token,
            } => {
                outbound::valid_url(url)
                    && email(from)
                    && !to.is_empty()
                    && to.len() <= 10
                    && to.iter().all(|address| email(address))
                    && plain(account, 128)
                    && credential(token, false)
            }
            Provider::Prowl { api_key } => credential(api_key, true),
            Provider::Pushbullet { api_key, device } => {
                credential(api_key, true) && plain(device, 128)
            }
            Provider::Pushover {
                token,
                user_key,
                device,
                emergency_retry,
                emergency_expire,
            } => {
                credential(token, true)
                    && credential(user_key, true)
                    && plain(device, 128)
                    && (30..=10_800).contains(emergency_retry)
                    && (30..=10_800).contains(emergency_expire)
                    && emergency_retry <= emergency_expire
            }
            Provider::Webhook { url, secret } => {
                outbound::valid_url(url) && credential(secret, false)
            }
        };
        if !valid {
            return Err("Enter a valid notification endpoint, credentials and provider settings");
        }
    }
    Ok(())
}

impl Provider {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Email { .. } => "email",
            Self::Prowl { .. } => "prowl",
            Self::Pushover { .. } => "pushover",
            Self::Pushbullet { .. } => "pushbullet",
            Self::Webhook { .. } => "webhook",
        }
    }

    pub fn redact(&mut self) {
        match self {
            Self::Email { url, token, .. } => {
                url.clear();
                token.clear();
            }
            Self::Prowl { api_key } | Self::Pushbullet { api_key, .. } => api_key.clear(),
            Self::Pushover {
                token, user_key, ..
            } => {
                token.clear();
                user_key.clear();
            }
            Self::Webhook { url, secret } => {
                url.clear();
                secret.clear();
            }
        }
    }

    pub fn reuse(&mut self, previous: &Self) {
        fn keep(next: &mut String, old: &str) {
            if next.is_empty() {
                next.push_str(old);
            }
        }
        match (self, previous) {
            (
                Self::Email {
                    url,
                    account,
                    token,
                    ..
                },
                Self::Email {
                    url: old_url,
                    account: old_account,
                    token: old_token,
                    ..
                },
            ) => {
                keep(url, old_url);
                if url == old_url && account == old_account {
                    keep(token, old_token);
                }
            }
            (Self::Prowl { api_key }, Self::Prowl { api_key: old })
            | (Self::Pushbullet { api_key, .. }, Self::Pushbullet { api_key: old, .. }) => {
                keep(api_key, old)
            }
            (
                Self::Pushover {
                    token, user_key, ..
                },
                Self::Pushover {
                    token: old_token,
                    user_key: old_user,
                    ..
                },
            ) => {
                keep(token, old_token);
                keep(user_key, old_user);
            }
            (
                Self::Webhook { url, secret },
                Self::Webhook {
                    url: old_url,
                    secret: old_secret,
                },
            ) => {
                keep(url, old_url);
                if url == old_url {
                    keep(secret, old_secret);
                }
            }
            _ => {}
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct Message {
    pub kind: Kind,
    pub category: String,
    pub body: String,
}

impl Message {
    pub fn new(kind: Kind, category: &str, body: &str) -> Self {
        Self {
            kind,
            category: category.to_owned(),
            body: body
                .chars()
                .filter(|character| !character.is_control())
                .take(240)
                .collect(),
        }
    }
}

pub fn nonce() -> Result<String> {
    let mut bytes = [0; 18];
    getrandom::fill(&mut bytes).map_err(|_| error("could not allocate notification ID"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn form(fields: &[(&str, &str)]) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(fields.iter().copied())
        .finish()
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum DeliveryOutcome {
    Accepted,
    RejectedResponse,
    TransportFailure,
    Timeout,
}

fn record_delivery(outcome: DeliveryOutcome, status: Option<u16>) {
    let Some(context) = observability::current() else {
        return;
    };
    #[derive(Serialize)]
    struct Event<'a> {
        event: &'static str,
        #[serde(rename = "ref")]
        reference: &'a observability::Reference,
        #[serde(skip_serializing_if = "Option::is_none")]
        commit: Option<&'static str>,
        outcome: DeliveryOutcome,
        #[serde(skip_serializing_if = "Option::is_none")]
        status: Option<u16>,
    }
    let event = Event {
        event: "service_notification_delivery",
        reference: context.reference(),
        commit: option_env!("GITHUB_SHA")
            .filter(|sha| sha.len() == 40 && sha.bytes().all(|byte| byte.is_ascii_hexdigit())),
        outcome,
        status,
    };
    if let Ok(value) = serde_wasm_bindgen::to_value(&event) {
        web_sys::console::log_1(&value);
    }
}

pub async fn send(
    env: &Env,
    http: outbound::Client<'_>,
    target: &Target,
    priority: i8,
    id: &str,
    message: &Message,
    test: bool,
) -> Result<bool> {
    let app_name = crate::api::brand(env);
    let title = message.kind.title();
    let headers = Headers::new();
    headers.set("idempotency-key", id)?;
    let (url, body, content_type) = match &target.provider {
        Provider::Email {
            url,
            from,
            to,
            account,
            token,
        } => {
            if !token.is_empty() {
                headers.set("authorization", &format!("Bearer {token}"))?;
            }
            (
                url.as_str(),
                json!({
                    "from": from, "to": to, "subject": format!("{app_name}: {title}"),
                    "text": message.body, "account": account, "event": message.kind.key(),
                })
                .to_string(),
                "application/json",
            )
        }
        Provider::Prowl { api_key } => (
            "https://api.prowlapp.com/publicapi/add",
            form(&[
                ("apikey", api_key),
                ("application", &app_name),
                ("event", title),
                ("description", &message.body),
                ("priority", &priority.to_string()),
            ]),
            "application/x-www-form-urlencoded",
        ),
        Provider::Pushover {
            token,
            user_key,
            device,
            emergency_retry,
            emergency_expire,
        } => {
            let priority_value = priority.to_string();
            let retry = emergency_retry.to_string();
            let expire = emergency_expire.to_string();
            let mut fields = vec![
                ("token", token.as_str()),
                ("user", user_key.as_str()),
                ("title", title),
                ("message", message.body.as_str()),
                ("priority", &priority_value),
            ];
            if !device.is_empty() {
                fields.push(("device", device));
            }
            if priority == 2 {
                fields.extend([("retry", retry.as_str()), ("expire", expire.as_str())]);
            }
            (
                "https://api.pushover.net/1/messages.json",
                form(&fields),
                "application/x-www-form-urlencoded",
            )
        }
        Provider::Pushbullet { api_key, device } => {
            headers.set("access-token", api_key)?;
            let mut payload = json!({"type": "note", "title": title, "body": message.body});
            if !device.is_empty() {
                payload["device_iden"] = json!(device);
            }
            (
                "https://api.pushbullet.com/v2/pushes",
                payload.to_string(),
                "application/json",
            )
        }
        Provider::Webhook { url, secret } => {
            let payload = json!({
                "event": message.kind.key(), "category": message.category, "title": title,
                "message": message.body, "priority": priority, "test": test,
            })
            .to_string();
            if !secret.is_empty() {
                headers.set(
                    "x-webhook-signature",
                    &integrations::signature(secret, &payload).await?,
                )?;
            }
            (url.as_str(), payload, "application/json")
        }
    };
    if !outbound::valid_url(url) {
        return Err(error("invalid notification endpoint"));
    }
    headers.set("content-type", content_type)?;
    // Keep the transport result nested so only expiry of the shared timer is a timeout.
    let delivery = integrations::timed(async {
        Ok(http
            .send(url, Method::Post, headers, body.as_bytes())
            .await
            .map(|response| response.status_code()))
    })
    .await;
    if !test {
        let (outcome, status) = match &delivery {
            Ok(Ok(status @ 200..=299)) => (DeliveryOutcome::Accepted, Some(*status)),
            Ok(Ok(status)) => (DeliveryOutcome::RejectedResponse, Some(*status)),
            Ok(Err(_)) => (DeliveryOutcome::TransportFailure, None),
            Err(_) => (DeliveryOutcome::Timeout, None),
        };
        record_delivery(outcome, status);
    }
    delivery?.map(|status| (200..300).contains(&status))
}

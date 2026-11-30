use std::cell::RefCell;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use js_sys::{Array, Date, Object};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;
use web_sys::{CryptoKey, WorkerGlobalScope};
use worker::{Env, Fetch, Request, RequestInit, RequestRedirect, Result, Url};

use crate::{bounded, error};

mod claims;

use claims::Claims;

const KEY_TTL_MS: f64 = 300_000.0;
const REFRESH_INTERVAL_MS: f64 = 10_000.0;
const RSA: &str = "RSASSA-PKCS1-v1_5";

struct Config {
    issuer: String,
    audience: String,
}

pub enum Access {
    Verified { login_id: Option<String> },
    LocalDevelopment,
}

impl Access {
    pub fn status(&self) -> &'static str {
        match self {
            Self::Verified { .. } => "verified",
            Self::LocalDevelopment => "local_development",
        }
    }
    pub fn login_id(&self) -> Option<&str> {
        match self {
            Self::Verified { login_id } => login_id.as_deref(),
            Self::LocalDevelopment => None,
        }
    }
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    kid: String,
    #[serde(default)]
    crit: Vec<String>,
}

impl Claims {
    fn valid(&self, config: &Config) -> bool {
        let now = (Date::now() / 1000.0) as u64;
        self.iss == config.issuer
            && self.aud.iter().any(|aud| aud == &config.audience)
            && now < self.exp
            && self.nbf.is_none_or(|nbf| now >= nbf)
    }
}

#[derive(Deserialize)]
struct KeySet {
    keys: Vec<Value>,
}

struct CachedKeys {
    issuer: String,
    fetched_at: f64,
    set: KeySet,
}

impl KeySet {
    fn find(&self, kid: &str) -> Option<Value> {
        let mut matches = self.keys.iter().filter(|key| key["kid"] == kid);
        let key = matches.next()?;
        (matches.next().is_none()
            && key["kty"] == "RSA"
            && key.get("alg").is_none_or(|alg| alg == "RS256")
            && key.get("use").is_none_or(|usage| usage == "sig"))
        .then(|| key.clone())
    }
}

thread_local! {
    static KEYS: RefCell<Option<CachedKeys>> = const { RefCell::new(None) };
}

fn team_origin(team: &str) -> Option<String> {
    let host = team.strip_prefix("https://").unwrap_or(team);
    let label = host.strip_suffix(".cloudflareaccess.com")?;
    if label.is_empty()
        || label.len() > 63
        || label.starts_with('-')
        || label.ends_with('-')
        || !label
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return None;
    }
    Some(format!("https://{host}"))
}

pub async fn authorize(request: &Request, env: &Env, url: &Url) -> Option<Access> {
    let team = env.var("CF_ACCESS_TEAM_DOMAIN").ok();
    let audience = env.var("CF_ACCESS_AUD").ok();
    match (team, audience) {
        (Some(team), Some(audience)) => {
            let config = Config {
                issuer: team_origin(&team.to_string())?,
                audience: audience.to_string(),
            };
            if config.audience.trim().is_empty() {
                return None;
            }
            let token = request.headers().get("cf-access-jwt-assertion").ok()??;
            if !verify(&config, &token).await {
                return None;
            }
            Some(Access::Verified {
                login_id: login_id(&token),
            })
        }
        (None, None)
            if env
                .var("CF_ACCESS_DEV_BYPASS")
                .is_ok_and(|value| value.to_string() == "true")
                && url.scheme() == "http"
                && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")) =>
        {
            Some(Access::LocalDevelopment)
        }
        _ => None,
    }
}

fn login_id(verified_token: &str) -> Option<String> {
    let payload = verified_token.split('.').nth(1)?;
    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
    // Service-token assertions lack a user's email. The identity never enters
    // notification payloads or logs.
    claims["email"].as_str().filter(|email| !email.is_empty())?;
    let subject = claims["sub"]
        .as_str()
        .filter(|subject| !subject.is_empty())?;
    let issued = claims["iat"].as_u64()?;
    let mut digest = Sha256::new();
    digest.update(claims["iss"].as_str()?.as_bytes());
    digest.update([0]);
    digest.update(subject.as_bytes());
    digest.update(issued.to_be_bytes());
    Some(format!(
        "login-{}",
        URL_SAFE_NO_PAD.encode(digest.finalize())
    ))
}

async fn find_key(issuer: &str, kid: &str) -> Result<Option<Value>> {
    let now = Date::now();
    let cached = KEYS.with_borrow(|cached| {
        let cached = cached.as_ref().filter(|cached| cached.issuer == issuer)?;
        let age = now - cached.fetched_at;
        if age >= KEY_TTL_MS {
            return None;
        }
        let key = cached.set.find(kid);
        (key.is_some() || age < REFRESH_INTERVAL_MS).then_some(key)
    });
    if let Some(key) = cached {
        return Ok(key);
    }
    let mut init = RequestInit::new();
    init.with_redirect(RequestRedirect::Manual);
    let request = Request::new_with_init(&format!("{issuer}/cdn-cgi/access/certs"), &init)?;
    let signal = web_sys::AbortSignal::timeout_with_u32(5_000).into();
    let mut response = Fetch::Request(request).send_with_signal(&signal).await?;
    if response.status_code() != 200 {
        return Err(error("Access signing keys unavailable"));
    }
    let bytes = bounded(response.stream()?, 64 * 1024).await?;
    let set: KeySet =
        serde_json::from_slice(&bytes).map_err(|_| error("Invalid Access signing keys"))?;
    let key = set.find(kid);
    KEYS.with_borrow_mut(|cache| {
        *cache = Some(CachedKeys {
            issuer: issuer.into(),
            fetched_at: Date::now(),
            set,
        });
    });
    Ok(key)
}

async fn verify(config: &Config, token: &str) -> bool {
    if token.len() > 16 * 1024 {
        return false;
    }
    let Some((message, signature)) = token.rsplit_once('.') else {
        return false;
    };
    let Some((header, claims)) = message.split_once('.') else {
        return false;
    };
    let (Ok(header), Ok(claims), Ok(signature)) = (
        URL_SAFE_NO_PAD.decode(header),
        URL_SAFE_NO_PAD.decode(claims),
        URL_SAFE_NO_PAD.decode(signature),
    ) else {
        return false;
    };
    let (Ok(header), Ok(claims)) = (
        serde_json::from_slice::<Header>(&header),
        serde_json::from_slice::<Claims>(&claims),
    ) else {
        return false;
    };
    if header.alg != "RS256"
        || header.kid.is_empty()
        || header.kid.len() > 128
        || !header.crit.is_empty()
        || !claims.valid(config)
    {
        return false;
    }
    let Ok(Some(key)) = find_key(&config.issuer, &header.kid).await else {
        return false;
    };
    rsa_verify(&key, message.as_bytes(), &signature)
        .await
        .unwrap_or(false)
        && claims.valid(config)
}

async fn rsa_verify(key: &Value, message: &[u8], signature: &[u8]) -> Result<bool> {
    let global: WorkerGlobalScope = js_sys::global().unchecked_into();
    let subtle = global.crypto()?.subtle();
    let serializer = serde_wasm_bindgen::Serializer::json_compatible();
    let key: Object = key.serialize(&serializer)?.unchecked_into();
    let algorithm: Object = json!({ "name": RSA, "hash": "SHA-256" })
        .serialize(&serializer)?
        .unchecked_into();
    let usages = Array::of1(&JsValue::from_str("verify"));
    let key: CryptoKey =
        JsFuture::from(subtle.import_key_with_object("jwk", &key, &algorithm, false, &usages)?)
            .await?
            .unchecked_into();
    let verified = JsFuture::from(
        subtle.verify_with_str_and_u8_array_and_u8_array(RSA, &key, signature, message)?,
    )
    .await?;
    Ok(verified.as_bool() == Some(true))
}

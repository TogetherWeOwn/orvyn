use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use js_sys::{Array, Date, Object};
use nzb_core::observability;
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

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Reader,
    Submitter,
    Operator,
    Admin,
}

pub enum Access {
    Verified {
        login_id: Option<String>,
        actor: String,
        role: Role,
    },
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
            Self::Verified { login_id, .. } => login_id.as_deref(),
            Self::LocalDevelopment => None,
        }
    }

    pub fn role(&self) -> Role {
        match self {
            Self::Verified { role, .. } => *role,
            Self::LocalDevelopment => Role::Admin,
        }
    }

    pub fn actor(&self) -> &str {
        match self {
            Self::Verified { actor, .. } => actor,
            Self::LocalDevelopment => "local-development",
        }
    }
}

pub fn host_allowed(env: &Env, url: &Url) -> bool {
    let Ok(value) = env.var("ACCESS_ALLOWED_HOSTS") else {
        return true;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    value.to_string().split(',').any(|allowed| {
        let allowed = allowed.trim();
        !allowed.is_empty() && host.eq_ignore_ascii_case(allowed)
    })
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
    generation: u64,
    set: KeySet,
    // Imported verification keys live and die with the key set they came from.
    imported: HashMap<String, CryptoKey>,
}

enum SigningKey {
    Imported(CryptoKey),
    Jwk { jwk: Value, generation: u64 },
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
    static GENERATION: Cell<u64> = const { Cell::new(0) };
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
            let payload = token.split('.').nth(1)?;
            let claims: Value =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).ok()?).ok()?;
            let identity = identity(&claims);
            let role = match env.var("ACCESS_ROLE_MAP") {
                Ok(value) => {
                    let roles: HashMap<String, Role> =
                        serde_json::from_str(&value.to_string()).ok()?;
                    *roles.get(identity.as_deref()?)?
                }
                Err(_) => Role::Admin,
            };
            let assertion = || {
                format!(
                    "assertion:{}",
                    URL_SAFE_NO_PAD.encode(Sha256::digest(token.as_bytes()))
                )
            };
            let identity = identity.unwrap_or_else(assertion);
            let actor = URL_SAFE_NO_PAD.encode(Sha256::digest(
                format!("{}\0{}", config.issuer, identity).as_bytes(),
            ));
            Some(Access::Verified {
                login_id: login_id(&claims),
                actor,
                role,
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

fn identity(claims: &Value) -> Option<String> {
    if let Some(subject) = claims["sub"].as_str().filter(|value| !value.is_empty()) {
        return Some(format!("subject:{subject}"));
    }
    let service = claims["common_name"]
        .as_str()
        .filter(|value| !value.is_empty())?;
    Some(format!("service:{service}"))
}

fn login_id(claims: &Value) -> Option<String> {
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

async fn find_key(issuer: &str, kid: &str) -> Result<Option<SigningKey>> {
    let now = Date::now();
    let cached = KEYS.with_borrow(|cached| {
        let cached = cached.as_ref().filter(|cached| cached.issuer == issuer)?;
        let age = now - cached.fetched_at;
        if age >= KEY_TTL_MS {
            return None;
        }
        if let Some(key) = cached.imported.get(kid) {
            return Some(Some(SigningKey::Imported(key.clone())));
        }
        let key = cached.set.find(kid).map(|jwk| SigningKey::Jwk {
            jwk,
            generation: cached.generation,
        });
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
    let generation = GENERATION.get() + 1;
    GENERATION.set(generation);
    let key = set.find(kid).map(|jwk| SigningKey::Jwk { jwk, generation });
    KEYS.with_borrow_mut(|cache| {
        *cache = Some(CachedKeys {
            issuer: issuer.into(),
            fetched_at: Date::now(),
            generation,
            set,
            imported: HashMap::new(),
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
    let key = match find_key(&config.issuer, &header.kid).await {
        Ok(Some(key)) => key,
        Ok(None) => return false,
        Err(_) => {
            observability::note("access_signing_keys_failed");
            return false;
        }
    };
    let key = match key {
        SigningKey::Imported(key) => key,
        SigningKey::Jwk { jwk, generation } => match import_key(&jwk).await {
            Ok(key) => {
                remember_key(&config.issuer, generation, &header.kid, &key);
                key
            }
            Err(_) => return false,
        },
    };
    rsa_verify(&key, message.as_bytes(), &signature)
        .await
        .unwrap_or(false)
        && claims.valid(config)
}

/// Keeps an imported key only while the key set it came from is still current.
fn remember_key(issuer: &str, generation: u64, kid: &str, key: &CryptoKey) {
    KEYS.with_borrow_mut(|cached| {
        if let Some(cached) = cached
            .as_mut()
            .filter(|cached| cached.issuer == issuer && cached.generation == generation)
        {
            cached.imported.insert(kid.into(), key.clone());
        }
    });
}

async fn import_key(key: &Value) -> Result<CryptoKey> {
    let global: WorkerGlobalScope = js_sys::global().unchecked_into();
    let subtle = global.crypto()?.subtle();
    let serializer = serde_wasm_bindgen::Serializer::json_compatible();
    let key: Object = key.serialize(&serializer)?.unchecked_into();
    let algorithm: Object = json!({ "name": RSA, "hash": "SHA-256" })
        .serialize(&serializer)?
        .unchecked_into();
    let usages = Array::of1(&JsValue::from_str("verify"));
    Ok(
        JsFuture::from(subtle.import_key_with_object("jwk", &key, &algorithm, false, &usages)?)
            .await?
            .unchecked_into(),
    )
}

async fn rsa_verify(key: &CryptoKey, message: &[u8], signature: &[u8]) -> Result<bool> {
    let global: WorkerGlobalScope = js_sys::global().unchecked_into();
    let subtle = global.crypto()?.subtle();
    let verified = JsFuture::from(
        subtle.verify_with_str_and_u8_array_and_u8_array(RSA, key, signature, message)?,
    )
    .await?;
    Ok(verified.as_bool() == Some(true))
}

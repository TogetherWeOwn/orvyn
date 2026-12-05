use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use wasm_bindgen::JsValue;
use worker::{D1PreparedStatement, D1Result, Env, Response, Result};

use crate::{
    api::{failure, success},
    db::Db,
    error,
};

const OVERLAP_SECONDS: u64 = 10 * 60;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Credential {
    Full,
    Retired,
    Submit,
}

impl Credential {
    pub fn label(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Retired => "retired",
            Self::Submit => "submit",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Full,
    Submit,
}

impl Scope {
    fn label(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Submit => "submit",
        }
    }
}

#[derive(Deserialize)]
struct Key {
    scope: String,
    digest: String,
    previous_digest: Option<String>,
    previous_until: u64,
}

pub struct Keys {
    bootstrap: Option<String>,
    records: Vec<Key>,
}

fn digest(raw: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(raw.as_bytes()))
}

fn bootstrap(env: &Env) -> Option<String> {
    let raw = env.secret("API_KEY").ok()?.to_string();
    (!raw.trim().is_empty()).then(|| digest(&raw))
}

/// Skip queue and history reads for a non-reader key. The API still authorizes the request
/// with `Keys::identify` and the Access role before using any batch results.
pub(crate) struct QueueReadGate {
    supplied: String,
    bootstrap: Option<String>,
    checked_at: u64,
}

impl QueueReadGate {
    pub fn new(env: &Env, supplied: &str) -> Self {
        Self {
            supplied: digest(supplied),
            bootstrap: bootstrap(env),
            checked_at: worker::Date::now().as_millis() / 1000,
        }
    }

    pub fn statement(&self, db: &Db, sql: &str, args: &[JsValue]) -> Result<D1PreparedStatement> {
        // SQLite evaluates the outer LIMIT before the page query. A zero limit
        // skips that query, while a negative limit preserves its own pagination.
        let query = format!(
            "SELECT * FROM ({sql}) LIMIT (
                SELECT CASE WHEN supplied = coalesce(
                    (SELECT digest FROM api_credentials WHERE scope = 'full'), bootstrap
                ) OR (
                    EXISTS (SELECT 1 FROM api_credentials WHERE scope = 'full'
                        AND previous_digest = supplied AND previous_until > checked_at)
                    AND NOT EXISTS (SELECT 1 FROM api_credentials WHERE scope = 'submit'
                        AND digest = supplied)
                ) THEN -1 ELSE 0 END
                FROM (SELECT ? AS supplied, ? AS bootstrap, ? AS checked_at)
            )"
        );
        let mut args = args.to_vec();
        args.extend([
            self.supplied.as_str().into(),
            self.bootstrap.as_deref().map_or(JsValue::NULL, Into::into),
            (self.checked_at as f64).into(),
        ]);
        db.sql(&query, &args)
    }
}

impl Keys {
    pub async fn load(env: &Env, db: &Db) -> Result<Self> {
        Ok(Self::from_records(
            env,
            Self::statement(db).all().await?.results()?,
        ))
    }

    pub(crate) async fn load_with_settings(env: &Env, db: &Db) -> Result<(Self, Option<String>)> {
        #[derive(Deserialize)]
        struct ConfigRow {
            sealed: String,
        }

        let [keys, config]: [worker::D1Result; 2] =
            db.0.batch(vec![
                Self::statement(db),
                crate::config::sealed_current_statement(db),
            ])
            .await?
            .try_into()
            .map_err(|_| error("missing credential or configuration results"))?;
        let sealed = config.results::<ConfigRow>()?.pop().map(|row| row.sealed);
        Ok((Self::from_records(env, keys.results()?), sealed))
    }

    pub(crate) async fn load_with_page(
        env: &Env,
        db: &Db,
        page: Vec<D1PreparedStatement>,
    ) -> Result<(Self, std::vec::IntoIter<D1Result>)> {
        let statements = std::iter::once(Self::statement(db)).chain(page).collect();
        let mut results = db.0.batch(statements).await?.into_iter();
        let keys = results
            .next()
            .ok_or_else(|| error("missing credential result"))?
            .results()?;
        Ok((Self::from_records(env, keys), results))
    }

    fn statement(db: &Db) -> worker::D1PreparedStatement {
        db.prepare("SELECT scope,digest,previous_digest,previous_until FROM api_credentials")
    }

    fn from_records(env: &Env, records: Vec<Key>) -> Self {
        Self {
            bootstrap: bootstrap(env),
            records,
        }
    }

    fn key(&self, scope: Scope) -> Option<&Key> {
        self.records.iter().find(|row| row.scope == scope.label())
    }

    fn active_full(&self) -> Option<&str> {
        self.key(Scope::Full)
            .map(|row| row.digest.as_str())
            .or(self.bootstrap.as_deref())
    }

    pub fn identify(&self, supplied: &str) -> Option<Credential> {
        if supplied.is_empty() || supplied.len() > 1024 {
            return None;
        }
        let supplied = digest(supplied);
        let matches = |expected: Option<&str>| {
            expected
                .is_some_and(|expected| bool::from(expected.as_bytes().ct_eq(supplied.as_bytes())))
        };
        if matches(self.active_full()) {
            return Some(Credential::Full);
        }
        if matches(self.key(Scope::Submit).map(|row| row.digest.as_str())) {
            return Some(Credential::Submit);
        }
        let now = worker::Date::now().as_millis() / 1000;
        self.key(Scope::Full)
            .filter(|row| row.previous_until > now && matches(row.previous_digest.as_deref()))
            .map(|_| Credential::Retired)
    }

    pub fn discovery(
        &self,
        credential: Option<Credential>,
        role: crate::access::Role,
    ) -> Result<Response> {
        Response::from_json(&json!({
            "auth": if credential == Some(Credential::Submit) { "nzbkey" } else { "apikey" },
            "submit_auth": if self.key(Scope::Submit).is_some() { "nzbkey" } else { "apikey" },
            "credential": credential.map(Credential::label),
            "role": role,
        }))
    }

    pub async fn rotate(&self, db: &Db, scope: Scope) -> Result<Response> {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| error("Could not create API credential"))?;
        let key = URL_SAFE_NO_PAD.encode(bytes);
        let previous_full = self.key(Scope::Full).map(|row| row.digest.as_str());
        let previous = self.key(scope).map(|row| row.digest.as_str());
        let retry_until = if scope == Scope::Full {
            worker::Date::now().as_millis() / 1000 + OVERLAP_SECONDS
        } else {
            0
        };
        let retired = if scope == Scope::Full {
            self.active_full()
        } else {
            None
        };
        let result = db.sql(
            "INSERT INTO api_credentials (scope,digest,previous_digest,previous_until)
             SELECT ?1,?2,?3,?4 WHERE
               (SELECT digest FROM api_credentials WHERE scope = 'full') IS ?5
               AND (SELECT digest FROM api_credentials WHERE scope = ?1) IS ?6
             ON CONFLICT(scope) DO UPDATE SET digest = excluded.digest,
                 previous_digest = excluded.previous_digest, previous_until = excluded.previous_until",
            &[
                scope.label().into(),
                digest(&key).into(),
                retired.map_or(JsValue::NULL, Into::into),
                (retry_until as f64).into(),
                previous_full.map_or(JsValue::NULL, Into::into),
                previous.map_or(JsValue::NULL, Into::into),
            ],
        )?
        .run()
        .await?;
        if result.meta()?.and_then(|meta| meta.changes) != Some(1) {
            return failure(
                "Credentials changed. Authenticate again before retrying.",
                409,
            );
        }
        Response::from_json(&json!({
            "status": true,
            "scope": scope.label(),
            "api_key": key,
            "previous_until": retry_until,
        }))
    }

    pub async fn reset(&self, db: &Db, scope: Scope) -> Result<Response> {
        if scope == Scope::Full && self.bootstrap.is_none() {
            return failure("Deployment key is unavailable", 409);
        }
        let Some(row) = self.key(scope) else {
            return success();
        };
        let current_full = self.key(Scope::Full).map(|full| full.digest.as_str());
        let result = db
            .sql(
                "DELETE FROM api_credentials WHERE scope = ?1 AND digest = ?2
             AND (SELECT digest FROM api_credentials WHERE scope = 'full') IS ?3",
                &[
                    scope.label().into(),
                    row.digest.as_str().into(),
                    current_full.map_or(JsValue::NULL, Into::into),
                ],
            )?
            .run()
            .await?;
        if result.meta()?.and_then(|meta| meta.changes) != Some(1) {
            return failure(
                "Credentials changed. Authenticate again before retrying.",
                409,
            );
        }
        success()
    }
}

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::Sha256;
use subtle::ConstantTimeEq;
use worker::{Env, Response, Result};

use crate::{config, db::Db, error};

#[derive(Deserialize, Serialize)]
pub struct Entry {
    id: String,
    created_ms: u64,
    actor: String,
    action: String,
    intent_signature: String,
    outcome: Option<u16>,
    outcome_signature: Option<String>,
}

fn signing_key(env: &Env) -> Result<[u8; 32]> {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&config::config_key(env)?)
        .map_err(|_| error("Invalid audit signing key"))?;
    mac.update(b"admin-audit/key/v1");
    Ok(mac.finalize().into_bytes().into())
}

impl Entry {
    fn sign(&self, key: &[u8; 32], outcome: Option<u16>) -> Result<String> {
        let data = serde_json::to_vec(&(
            &self.id,
            self.created_ms,
            &self.actor,
            &self.action,
            outcome,
        ))?;
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key)
            .map_err(|_| error("Invalid audit signing key"))?;
        mac.update(b"admin-audit/entry/v1\0");
        mac.update(&data);
        Ok(URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes()))
    }

    pub async fn start(env: &Env, db: &Db, actor: &str, action: &str) -> Result<Self> {
        let mut random = [0; 18];
        getrandom::fill(&mut random).map_err(|_| error("Could not allocate audit entry"))?;
        let mut entry = Self {
            id: URL_SAFE_NO_PAD.encode(random),
            created_ms: worker::Date::now().as_millis(),
            actor: actor.to_owned(),
            action: action.to_owned(),
            intent_signature: String::new(),
            outcome: None,
            outcome_signature: None,
        };
        entry.intent_signature = entry.sign(&signing_key(env)?, None)?;
        db.sql(
            "INSERT INTO admin_audit (id,created_ms,actor,action,intent_signature) VALUES (?,?,?,?,?)",
            &[
                entry.id.as_str().into(),
                (entry.created_ms as f64).into(),
                actor.into(),
                action.into(),
                entry.intent_signature.as_str().into(),
            ],
        )?
        .run()
        .await?;
        Ok(entry)
    }

    pub async fn finish(&self, env: &Env, db: &Db, status: u16) -> Result<()> {
        db.sql(
            "UPDATE admin_audit SET outcome = ?, outcome_signature = ? WHERE id = ? AND outcome IS NULL",
            &[
                status.into(),
                self.sign(&signing_key(env)?, Some(status))?.into(),
                self.id.as_str().into(),
            ],
        )?
        .run()
        .await?;
        Ok(())
    }

    fn verified(&self, key: &[u8; 32]) -> Result<bool> {
        let intent = self.sign(key, None)?;
        let outcome = match (&self.outcome, &self.outcome_signature) {
            (Some(status), Some(signature)) => bool::from(
                self.sign(key, Some(*status))?
                    .as_bytes()
                    .ct_eq(signature.as_bytes()),
            ),
            (None, None) => true,
            _ => false,
        };
        Ok(outcome && bool::from(intent.as_bytes().ct_eq(self.intent_signature.as_bytes())))
    }
}

pub async fn recent(env: &Env, db: &Db) -> Result<Response> {
    let key = signing_key(env)?;
    let records =
        db.0.prepare(
            "SELECT id, created_ms, actor, action, intent_signature, outcome, outcome_signature
         FROM admin_audit ORDER BY created_ms DESC, id DESC LIMIT 200",
        )
        .all()
        .await?
        .results::<Entry>()?;
    let records = records
        .into_iter()
        .map(|entry| Ok(json!({"verified": entry.verified(&key)?, "entry": entry})))
        .collect::<Result<Vec<_>>>()?;
    Response::from_json(&json!({"records": records}))
}

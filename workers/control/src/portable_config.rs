use aes_gcm::{Aes256Gcm, KeyInit};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use worker::{Env, Request, Response, Result};

use crate::{
    api::failure,
    bounded,
    config::{self, Settings},
    db::Db,
    error,
};

const ARCHIVE_CONTEXT: &[u8] = b"portable-configuration/v1";
const KDF: &str = "pbkdf2-sha256";
const ITERATIONS: u32 = 600_000;
const MAX_REQUEST: usize = 96 * 1024;
const MAX_PLAINTEXT: usize = 64 * 1024;

#[derive(Deserialize, Serialize)]
struct Archive {
    version: u8,
    kdf: String,
    iterations: u32,
    salt: String,
    ciphertext: String,
}

#[derive(Deserialize)]
struct Transfer {
    passphrase: String,
    archive: Option<Archive>,
}

fn cipher(passphrase: &str, salt: &[u8; 16]) -> Aes256Gcm {
    // Deployed Workers cap WebCrypto PBKDF2 below the archive work factor.
    let key = pbkdf2::pbkdf2_hmac_array::<Sha256, 32>(passphrase.as_bytes(), salt, ITERATIONS);
    Aes256Gcm::new(&key.into())
}

pub async fn transfer(mut req: Request, env: &Env, db: &Db, importing: bool) -> Result<Response> {
    let Ok(bytes) = bounded(req.stream()?, MAX_REQUEST).await else {
        return failure("Configuration transfer exceeds the size limit", 413);
    };
    let Ok(input) = serde_json::from_slice::<Transfer>(&bytes) else {
        return failure("Provide a passphrase and, for import, an archive", 400);
    };
    if !(16..=128).contains(&input.passphrase.len()) || input.passphrase.trim().len() < 16 {
        return failure("Use a passphrase of 16 to 128 bytes", 400);
    }

    let previous = config::sealed_current(db).await?;
    if importing {
        let Some(archive) = input.archive.filter(|archive| {
            archive.version == 1 && archive.kdf == KDF && archive.iterations == ITERATIONS
        }) else {
            return failure("Use a version 1 configuration archive", 400);
        };
        let Some(salt) = STANDARD
            .decode(archive.salt)
            .ok()
            .and_then(|bytes| bytes.try_into().ok())
        else {
            return failure("Invalid configuration archive", 400);
        };
        let cipher = cipher(&input.passphrase, &salt);
        let Ok(clear) = config::unseal_with(&cipher, &archive.ciphertext, ARCHIVE_CONTEXT) else {
            return failure("Archive or passphrase is invalid", 400);
        };
        if clear.len() > MAX_PLAINTEXT {
            return failure("Configuration exceeds the size limit", 413);
        }
        let Ok(settings) = serde_json::from_slice::<Settings>(&clear) else {
            return failure("Invalid configuration archive", 400);
        };
        if let Err(message) = settings.validate() {
            return failure(message, 400);
        }
        return crate::admin::save(
            env,
            db,
            previous.as_deref(),
            &settings,
            crate::admin::SettingsChange::Schedule,
        )
        .await;
    }

    let mut salt = [0; 16];
    getrandom::fill(&mut salt).map_err(|_| error("Could not create configuration archive salt"))?;
    let settings = config::decode(env, previous)?;
    let bytes = serde_json::to_vec(&settings)?;
    if bytes.len() > MAX_PLAINTEXT {
        return failure("Configuration exceeds the size limit", 413);
    }
    let cipher = cipher(&input.passphrase, &salt);
    let archive = Archive {
        version: 1,
        kdf: KDF.into(),
        iterations: ITERATIONS,
        salt: STANDARD.encode(salt),
        ciphertext: config::seal_with(&cipher, &bytes, ARCHIVE_CONTEXT)?,
    };
    let mut response = Response::from_json(&archive)?;
    response.headers_mut().set(
        "content-disposition",
        "attachment; filename=\"configuration-archive.json\"",
    )?;
    Ok(response)
}

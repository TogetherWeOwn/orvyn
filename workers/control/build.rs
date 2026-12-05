//! Fingerprints the dashboard so browsers can cache its assets forever and
//! revalidate the page shell cheaply.

use std::{collections::BTreeMap, env, fmt::Write as _, fs, path::PathBuf};

use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::{Digest, Sha256};

fn main() {
    let root = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("manifest directory"));
    let read = |name: &str| {
        println!("cargo:rerun-if-changed=ui/{name}");
        fs::read_to_string(root.join("ui").join(name)).expect("dashboard source")
    };
    let script = fingerprint(&read("app.js"));
    let settings = fingerprint(&read("settings.js"));
    let stylesheet = fingerprint(&read("app.css"));
    let jobs_messages = read("es-jobs.json");
    let jobs_catalog = fingerprint(&jobs_messages);
    let mut messages: BTreeMap<String, String> =
        serde_json::from_str(&jobs_messages).expect("Spanish jobs catalog");
    for (key, value) in serde_json::from_str::<BTreeMap<String, String>>(&read("es-extras.json"))
        .expect("Spanish secondary catalog")
    {
        assert!(
            messages.insert(key.clone(), value).is_none(),
            "duplicate Spanish message: {key}"
        );
    }
    let full_messages = serde_json::to_string(&messages).expect("full Spanish catalog");
    let catalog = fingerprint(&full_messages);
    // Drop tag indentation from the response without joining lines.
    let page = read("index.html")
        .split_inclusive('\n')
        .map(|line| {
            let markup = line.trim_start_matches(' ');
            if markup.starts_with('<') {
                markup
            } else {
                line
            }
        })
        .collect::<String>()
        .replace("{{script_hash}}", &script)
        .replace("{{settings_hash}}", &settings)
        .replace("{{stylesheet_hash}}", &stylesheet)
        .replace("{{catalog_hash}}", &catalog)
        .replace("{{jobs_catalog_hash}}", &jobs_catalog);
    assert!(
        !page.replace("{{app_name}}", "").contains("{{"),
        "index.html may only leave {{app_name}} for request time"
    );

    let inline = inline_script(&page);
    let inline_hash = STANDARD.encode(Sha256::digest(inline.as_bytes()));
    let error_hash = STANDARD.encode(Sha256::digest(
        inline_script(&read("error.html")).as_bytes(),
    ));
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("output directory"));
    fs::write(out.join("index.html"), &page).expect("write dashboard page");
    fs::write(out.join("es.json"), &full_messages).expect("write full Spanish catalog");

    for (key, value) in [
        ("DASHBOARD_SCRIPT_HASH", &script),
        ("DASHBOARD_SETTINGS_HASH", &settings),
        ("DASHBOARD_STYLESHEET_HASH", &stylesheet),
        ("DASHBOARD_CATALOG_HASH", &catalog),
        ("DASHBOARD_JOBS_CATALOG_HASH", &jobs_catalog),
        ("DASHBOARD_PAGE_HASH", &fingerprint(&page)),
        ("DASHBOARD_INLINE_SCRIPT_SHA256", &inline_hash),
        ("ERROR_INLINE_SCRIPT_SHA256", &error_hash),
    ] {
        println!("cargo:rustc-env={key}={value}");
    }
}

/// First 16 hex characters of the SHA-256 digest.
fn fingerprint(text: &str) -> String {
    Sha256::digest(text.as_bytes())[..8]
        .iter()
        .fold(String::with_capacity(16), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// The page may carry exactly one inline script; the CSP allows it by hash.
fn inline_script(page: &str) -> &str {
    let mut parts = page.split("<script>");
    let (_, Some(tail), None) = (parts.next(), parts.next(), parts.next()) else {
        panic!("index.html must contain exactly one attribute-free inline <script>");
    };
    let body = &tail[..tail.find("</script>").expect("closed inline script")];
    assert!(
        !body.contains("{{") && !body.contains('\r'),
        "the inline script must be byte-stable so its CSP hash matches"
    );
    body
}

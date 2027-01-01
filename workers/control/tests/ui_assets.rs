#![cfg(not(target_arch = "wasm32"))]

#[path = "../src/ui_assets.rs"]
mod ui_assets;

use sha2::{Digest, Sha256};
use ui_assets::{
    etag, not_modified, render, route, Asset, AssetExt, CONTENT_SECURITY_POLICY, IMMUTABLE,
    REVALIDATE, SPANISH_CATALOG, UNCACHEABLE,
};

fn short_hash(text: &str) -> String {
    Sha256::digest(text.as_bytes())[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[test]
fn fingerprints_follow_asset_content() {
    for asset in [
        Asset::Script,
        Asset::Settings,
        Asset::Stylesheet,
        Asset::SpanishCatalog,
        Asset::SpanishJobsCatalog,
    ] {
        assert_eq!(asset.fingerprint(), short_hash(asset.body()));
    }
    assert_eq!(Asset::SpanishCatalog.body(), SPANISH_CATALOG);
}

#[test]
fn jobs_catalog_is_a_subset_of_the_compatible_spanish_catalog() {
    let jobs: serde_json::Value = serde_json::from_str(Asset::SpanishJobsCatalog.body()).unwrap();
    let full: serde_json::Value = serde_json::from_str(SPANISH_CATALOG).unwrap();
    assert_eq!(jobs["Queue"], "Cola");
    assert_eq!(jobs["Details"], "Detalles");
    assert!(full["Completed path for connected apps"].is_string());
    assert!(jobs.get("Completed path for connected apps").is_none());
    for (key, translation) in jobs.as_object().unwrap() {
        assert_eq!(&full[key], translation, "{key}");
    }
}

#[test]
fn current_fingerprints_are_immutable() {
    let script = format!("/app.{}.js", Asset::Script.fingerprint());
    let settings = format!("/settings.{}.js", Asset::Settings.fingerprint());
    let stylesheet = format!("/app.{}.css", Asset::Stylesheet.fingerprint());
    let catalog = format!(
        "/translations/es.{}.json",
        Asset::SpanishCatalog.fingerprint()
    );
    assert_eq!(route(&script), Some((Asset::Script, IMMUTABLE)));
    assert_eq!(route(&settings), Some((Asset::Settings, IMMUTABLE)));
    assert_eq!(route(&stylesheet), Some((Asset::Stylesheet, IMMUTABLE)));
    assert_eq!(route(&catalog), Some((Asset::SpanishCatalog, IMMUTABLE)));
    let jobs_catalog = format!(
        "/translations/es-jobs.{}.json",
        Asset::SpanishJobsCatalog.fingerprint()
    );
    assert_eq!(
        route(&jobs_catalog),
        Some((Asset::SpanishJobsCatalog, IMMUTABLE))
    );
    assert_eq!(
        Asset::Script.content_type(),
        "text/javascript; charset=utf-8"
    );
    assert_eq!(Asset::Stylesheet.content_type(), "text/css; charset=utf-8");
    assert_eq!(Asset::Settings.content_type(), Asset::Script.content_type());
    assert_eq!(
        Asset::SpanishCatalog.content_type(),
        "application/json; charset=utf-8"
    );
}

#[test]
fn served_script_polls_with_a_chained_timeout() {
    let script = format!("/app.{}.js", Asset::Script.fingerprint());
    let (asset, policy) = route(&script).expect("fingerprinted script route");
    assert_eq!(policy, IMMUTABLE);
    let body = asset.body();
    assert_eq!(short_hash(body), Asset::Script.fingerprint());
    assert!(
        body.contains("refreshTimer = setTimeout("),
        "polls are chained timeouts"
    );
    assert!(
        !body.contains("setInterval") && !body.contains("clearInterval"),
        "no fixed-rate interval is left behind"
    );
    assert!(body.contains("const idleRefreshMs = 10_000;"));
    assert!(
        body.contains("Math.max(base, idleRefreshMs)"),
        "an idle poll is never faster than the saved interval"
    );
    assert!(
        body.contains("data?.queue_size !== 0"),
        "only an empty queue backs off"
    );
    assert!(
        body.contains("historyDetail.open || fileDialog.open || editor.open"),
        "an open dialog keeps the saved cadence"
    );
    assert!(body.contains("document.addEventListener(\"visibilitychange\""));
}

#[test]
fn legacy_paths_revalidate() {
    assert_eq!(route("/app.js"), Some((Asset::Script, REVALIDATE)));
    assert_eq!(route("/app.css"), Some((Asset::Stylesheet, REVALIDATE)));
    assert_eq!(
        route("/translations/es.json"),
        Some((Asset::SpanishCatalog, REVALIDATE))
    );
}

#[test]
fn another_builds_code_and_styles_are_not_served() {
    const OTHER: &str = "0000000000000000";
    for asset in [Asset::Script, Asset::Settings, Asset::Stylesheet] {
        assert_ne!(asset.fingerprint(), OTHER);
    }
    for path in [
        format!("/app.{OTHER}.js"),
        format!("/settings.{OTHER}.js"),
        format!("/app.{OTHER}.css"),
    ] {
        assert_eq!(route(&path), None, "{path}");
    }
}

#[test]
fn another_builds_catalog_is_served_uncached() {
    assert_eq!(
        route("/translations/es.0000000000000000.json"),
        Some((Asset::SpanishCatalog, UNCACHEABLE))
    );
    assert_eq!(
        route("/translations/es-jobs.0000000000000000.json"),
        Some((Asset::SpanishJobsCatalog, UNCACHEABLE))
    );
}

#[test]
fn malformed_asset_paths_are_unknown() {
    let current = Asset::Script.fingerprint();
    for path in [
        "/app.ABCDEF0123456789.js",
        "/app.0123.js",
        "/app.0123456789abcdef0.js",
        "/app..js",
        "/app.0123456789abcdef.mjs",
        "/app.json",
        "/translations/fr.json",
        "/api/jobs",
        "",
    ] {
        assert_eq!(route(path), None, "{path}");
    }
    assert_eq!(route(&format!("/app.{current}.css")), None);
}

#[test]
fn page_references_current_fingerprints() {
    let page = render("Fixture &lt;Worker&gt;", None);
    assert!(page.contains(&format!(
        r#"import("./app.{}.js")"#,
        Asset::Script.fingerprint()
    )));
    assert!(!page.contains("src=\"./app."));
    assert!(page.contains(&format!(
        r#"href="./app.{}.css""#,
        Asset::Stylesheet.fingerprint()
    )));
    assert!(page.contains(&format!(
        r#"data-catalog-hash="{}""#,
        Asset::SpanishCatalog.fingerprint()
    )));
    assert!(page.contains(&format!(
        r#"data-jobs-catalog-hash="{}""#,
        Asset::SpanishJobsCatalog.fingerprint()
    )));
    assert!(page.contains(&format!(
        r#"data-settings-hash="{}""#,
        Asset::Settings.fingerprint()
    )));
    assert!(page.contains("<title>Fixture &lt;Worker&gt;</title>"));
    assert!(!page.contains("{{"));
    assert!(!page.contains("nonce"));
}

#[test]
fn policy_allows_the_inline_script_by_hash() {
    use base64::{engine::general_purpose::STANDARD, Engine};

    let page = render("Fixture", None);
    let inline = page
        .split("<script>")
        .nth(1)
        .and_then(|tail| tail.split("</script>").next())
        .expect("inline script");
    let hash = STANDARD.encode(Sha256::digest(inline.as_bytes()));
    assert!(CONTENT_SECURITY_POLICY
        .split("; ")
        .any(|directive| directive
            == format!(
            "script-src 'self' 'sha256-{hash}' https://static.cloudflareinsights.com/beacon.min.js \
             https://static.cloudflareinsights.com/beacon.min.js/"
        )));
    assert!(!CONTENT_SECURITY_POLICY.contains("nonce"));
    assert!(!CONTENT_SECURITY_POLICY.contains("strict-dynamic"));
    for directive in [
        "default-src 'none'",
        "style-src 'self'",
        "connect-src 'self'",
        "object-src 'none'",
        "base-uri 'none'",
        "frame-ancestors 'none'",
        "form-action 'self'",
        "require-trusted-types-for 'script'",
    ] {
        assert!(CONTENT_SECURITY_POLICY.contains(directive), "{directive}");
    }
}

#[test]
fn etag_tracks_the_rendered_page() {
    let fixture = etag("Fixture", None);
    assert!(fixture.starts_with('"') && fixture.ends_with('"'));
    assert_eq!(fixture, etag("Fixture", None));
    assert_ne!(fixture, etag("Other", None));
    assert!(!fixture.starts_with("W/"));
}

#[test]
fn conditional_requests_use_weak_comparison() {
    let tag = etag("Fixture", None);
    assert!(not_modified(Some(&tag), &tag));
    assert!(not_modified(Some(&format!("W/{tag}")), &tag));
    assert!(not_modified(Some(&format!("\"other\", {tag}")), &tag));
    assert!(not_modified(Some("*"), &tag));
    assert!(!not_modified(Some("\"other\""), &tag));
    assert!(!not_modified(Some(""), &tag));
    assert!(!not_modified(None, &tag));
}

#[test]
fn rum_is_added_only_for_a_well_formed_site_token_and_changes_the_etag() {
    let token = format!("{:032x}", 15);
    let invalid = "' onclick='invalid";
    let plain = render("Fixture", None);
    let instrumented = render("Fixture", Some(&token));
    assert_eq!(plain, render("Fixture", Some(invalid)));
    assert!(!plain.contains("data-cf-beacon"));
    assert!(instrumented.contains(&format!(
        r#"data-cf-beacon='{{"token":"{token}"}}'></script>"#
    )));
    assert_ne!(etag("Fixture", None), etag("Fixture", Some(&token)));
    assert_eq!(etag("Fixture", None), etag("Fixture", Some(invalid)));
}

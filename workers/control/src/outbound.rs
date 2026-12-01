use url::{Host, Url};
use worker::{Fetch, Request, RequestInit, RequestRedirect, Response, Result};

use crate::error;

fn public_https(url: &Url) -> bool {
    url.scheme() == "https"
        && url.username().is_empty()
        && url.password().is_none()
        && matches!(url.host(), Some(Host::Domain(host)) if {
            let host = host.trim_end_matches('.');
            host.contains('.') && ![".localhost", ".local", ".internal", ".lan", ".home", ".test", ".invalid"]
                .iter().any(|suffix| host.ends_with(suffix))
        })
}

pub fn valid_url(value: &str) -> bool {
    value.len() <= 2048 && Url::parse(value).is_ok_and(|url| public_https(&url))
}

pub fn selftest_url(host: &str) -> Option<Url> {
    if host.len() > 253
        || !host
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
    {
        return None;
    }
    Url::parse(&format!("https://{host}/"))
        .ok()
        .filter(public_https)
}

pub async fn get(value: &str) -> Result<(Url, Response)> {
    get_with_origin(value, None).await
}

pub async fn get_with_origin(value: &str, origin: Option<&Url>) -> Result<(Url, Response)> {
    let mut url = Url::parse(value).map_err(|_| error("invalid HTTPS URL"))?;
    for _ in 0..=4 {
        if !public_https(&url) || origin.is_some_and(|origin| url.origin() != origin.origin()) {
            return Err(error("URL must use public HTTPS"));
        }
        let mut init = RequestInit::new();
        init.with_redirect(RequestRedirect::Manual);
        let request = Request::new_with_init(url.as_str(), &init)?;
        let response = Fetch::Request(request).send().await?;
        if (300..400).contains(&response.status_code()) {
            let location = response
                .headers()
                .get("location")?
                .ok_or_else(|| error("missing redirect location"))?;
            url = url
                .join(&location)
                .map_err(|_| error("invalid redirect location"))?;
        } else if response.status_code() == 200 {
            return Ok((url, response));
        } else {
            return Err(error("HTTPS request was rejected"));
        }
    }
    Err(error("too many HTTPS redirects"))
}

use url::{Host, Url};
use wasm_bindgen::{prelude::*, JsCast};
use wasm_bindgen_futures::JsFuture;
use worker::{
    js_sys::{Promise, Uint8Array},
    Env, Headers, Method, Request, RequestInit, RequestRedirect, Response, Result,
};

use crate::{
    config::{Proxy, Settings},
    error,
};

mod proxy;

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

#[derive(Clone, Copy)]
pub(crate) struct Client<'a> {
    env: &'a Env,
    proxy: Option<&'a Proxy>,
}

impl<'a> Client<'a> {
    pub fn new(env: &'a Env, settings: &'a Settings) -> Self {
        Self {
            env,
            proxy: settings.outbound_proxy.as_ref(),
        }
    }

    pub async fn send(
        self,
        value: &str,
        method: Method,
        headers: Headers,
        body: &[u8],
    ) -> Result<Response> {
        if let Some(proxy) = self.proxy {
            let url = Url::parse(value).map_err(|_| error("invalid HTTPS URL"))?;
            if url.scheme() != "https" || !url.username().is_empty() || url.password().is_some() {
                return Err(error("proxy requests must use HTTPS"));
            }
            if matches!(url.host(), Some(Host::Domain(_))) && !public_https(&url) {
                return Err(error("proxy requests must use a public HTTPS destination"));
            }
            proxy::send(self.env, proxy, &url, method, headers, body).await
        } else {
            private_fetch(self.env, value, method, headers, body).await
        }
    }

    pub async fn get(self, value: &str) -> Result<(Url, Response)> {
        self.get_with_origin(value, None).await
    }

    pub async fn get_with_origin(
        self,
        value: &str,
        origin: Option<&Url>,
    ) -> Result<(Url, Response)> {
        let mut url = Url::parse(value).map_err(|_| error("invalid HTTPS URL"))?;
        for _ in 0..=4 {
            if !public_https(&url) || origin.is_some_and(|origin| url.origin() != origin.origin()) {
                return Err(error("URL must use public HTTPS"));
            }
            let response = self
                .send(url.as_str(), Method::Get, Headers::new(), &[])
                .await?;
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
}

impl nzb_storage::workers::WorkerFetch for Client<'_> {
    async fn send(
        &self,
        value: &str,
        method: Method,
        headers: Headers,
        body: &[u8],
    ) -> Result<Response> {
        (*self).send(value, method, headers, body).await
    }
}

#[wasm_bindgen]
extern "C" {
    type Egress;

    #[wasm_bindgen(method, catch)]
    fn send(this: &Egress, request: &web_sys::Request) -> std::result::Result<JsValue, JsValue>;

    #[wasm_bindgen(method, catch)]
    fn probe(this: &Egress) -> std::result::Result<JsValue, JsValue>;
}

pub(crate) async fn probe_egress(env: &Env) -> Result<Response> {
    let relay = env.service("EGRESS")?.into_rpc::<Egress>();
    let response = relay_response(relay.probe()).await?;
    let headers = response.headers().clone();
    Ok(response.with_headers(headers))
}

/// Pass the actual request as an RPC argument. Fetch spans include URL paths,
/// whereas the caller's RPC span records the method name.
pub(crate) async fn private_fetch(
    env: &Env,
    value: &str,
    method: Method,
    headers: Headers,
    body: &[u8],
) -> Result<Response> {
    let mut init = RequestInit::new();
    init.with_method(method)
        .with_headers(headers)
        .with_redirect(RequestRedirect::Manual);
    if !body.is_empty() {
        init.with_body(Some(Uint8Array::from(body).into()));
    }
    let request =
        Request::new_with_init(value, &init).map_err(|_| error("outbound HTTP request failed"))?;
    let relay = env.service("EGRESS")?.into_rpc::<Egress>();
    relay_response(relay.send(request.inner())).await
}

async fn relay_response(result: std::result::Result<JsValue, JsValue>) -> Result<Response> {
    let failed = |_| error("outbound HTTP request failed");
    let result = result.map_err(failed)?;
    JsFuture::from(Promise::resolve(&result))
        .await
        .map_err(failed)?
        .dyn_into::<web_sys::Response>()
        .map(Response::from)
        .map_err(failed)
}

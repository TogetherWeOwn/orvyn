use std::{future::Future, net::IpAddr, pin::pin, time::Duration};

use futures_util::{
    future::{select, Either},
    stream::try_unfold,
    TryStreamExt,
};
use http_body_util::{BodyExt, Full};
use hyper::{body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use nzb_transport::workers::proxied_https_stream;
use serde::Deserialize;
use url::{Host, Position, Url};
use worker::{Delay, Env, Headers, Method, Response, Result};

use crate::{bounded, config::Proxy, error};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) async fn send(
    env: &Env,
    proxy: &Proxy,
    url: &Url,
    method: Method,
    headers: Headers,
    body: &[u8],
) -> Result<Response> {
    let (host, address) = match url.host().ok_or_else(|| error("missing HTTPS host"))? {
        Host::Domain(host) => (host.to_owned(), resolve(env, host).await?),
        Host::Ipv4(address) => (address.to_string(), address.into()),
        Host::Ipv6(address) => (address.to_string(), address.into()),
    };
    if !public_address(address) {
        return Err(error("HTTPS proxy destination must have a public address"));
    }
    let port = url
        .port_or_known_default()
        .ok_or_else(|| error("missing HTTPS port"))?;
    let endpoint = proxy
        .endpoint()
        .map_err(|_| error("invalid outbound proxy"))?;
    let credential = proxy
        .credentials()
        .map_err(|_| error("invalid outbound proxy credentials"))?;
    let mut request = hyper::Request::builder()
        .method(method.as_ref())
        .uri(&url[Position::BeforePath..Position::AfterQuery])
        .header("host", &url[Position::BeforeHost..Position::AfterPort])
        .header("connection", "close")
        .header("accept-encoding", "identity");
    for (name, value) in headers.entries() {
        request = request.header(name, value);
    }
    let request = request
        .body(Full::new(Bytes::copy_from_slice(body)))
        .map_err(|_| error("invalid outbound HTTPS request"))?;
    let response = timed(async {
        let stream = proxied_https_stream(&host, port, address, &endpoint, credential.as_ref())
            .await
            .map_err(|_| error("could not establish a verified HTTPS proxy tunnel"))?;
        let (mut client, connection) = http1::Builder::new()
            .max_buf_size(32 * 1024)
            .handshake(TokioIo::new(stream))
            .await
            .map_err(|_| error("could not initialize HTTPS over the proxy"))?;
        wasm_bindgen_futures::spawn_local(async move {
            let _ = connection.await;
        });
        client
            .send_request(request)
            .await
            .map_err(|_| error("HTTPS proxy request failed"))
    })
    .await?;
    let (parts, body) = response.into_parts();
    let response_headers = Headers::new();
    for (name, value) in &parts.headers {
        if matches!(
            name.as_str(),
            "connection" | "transfer-encoding" | "upgrade" | "keep-alive" | "trailer"
        ) {
            continue;
        }
        if let Ok(value) = value.to_str() {
            response_headers.append(name.as_str(), value)?;
        }
    }
    let builder = Response::builder()
        .with_status(parts.status.as_u16())
        .with_headers(response_headers);
    if method == Method::Head
        || parts.status.is_informational()
        || matches!(parts.status.as_u16(), 204 | 205 | 304)
    {
        return Ok(builder.empty());
    }
    let deadline = worker::Date::now().as_millis() + REQUEST_TIMEOUT.as_millis() as u64;
    builder.from_stream(try_unfold(
        body.into_data_stream(),
        move |mut stream| async move {
            let remaining = deadline.saturating_sub(worker::Date::now().as_millis());
            if remaining == 0 {
                return Err(error("HTTPS proxy response body timed out"));
            }
            let item = match select(
                pin!(stream.try_next()),
                pin!(Delay::from(Duration::from_millis(remaining))),
            )
            .await
            {
                Either::Left((item, _)) => {
                    item.map_err(|_| error("HTTPS proxy response body failed"))?
                }
                Either::Right(_) => return Err(error("HTTPS proxy response body timed out")),
            };
            Ok(item.map(|chunk| (chunk.to_vec(), stream)))
        },
    ))
}

#[derive(Deserialize)]
struct DnsResponse {
    #[serde(rename = "Status")]
    status: u8,
    #[serde(rename = "Answer", default)]
    answers: Vec<DnsAnswer>,
}

#[derive(Deserialize)]
struct DnsAnswer {
    #[serde(rename = "type")]
    kind: u16,
    data: String,
}

async fn resolve(env: &Env, host: &str) -> Result<IpAddr> {
    for kind in [1, 28] {
        let mut url =
            Url::parse("https://cloudflare-dns.com/dns-query").expect("fixed DNS endpoint");
        url.query_pairs_mut()
            .append_pair("name", host)
            .append_pair("type", if kind == 1 { "A" } else { "AAAA" });
        let headers = Headers::new();
        headers.set("accept", "application/dns-json")?;
        let answer = timed(async {
            let mut response =
                super::private_fetch(env, url.as_str(), Method::Get, headers, &[]).await?;
            if response.status_code() != 200 {
                return Err(error("HTTPS proxy could not resolve the destination"));
            }
            let bytes = bounded(response.stream()?, 16 * 1024).await?;
            serde_json::from_slice::<DnsResponse>(&bytes)
                .map_err(|_| error("HTTPS proxy received an invalid DNS answer"))
        })
        .await?;
        if answer.status != 0 {
            return Err(error("HTTPS proxy could not resolve the destination"));
        }
        if let Some(address) = answer
            .answers
            .into_iter()
            .filter(|answer| answer.kind == kind)
            .filter_map(|answer| answer.data.parse::<IpAddr>().ok())
            .find(|address| public_address(*address))
        {
            return Ok(address);
        }
    }
    Err(error("HTTPS proxy destination must have a public address"))
}

pub(super) fn public_address(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => !matches!(
            address.octets(),
            [0 | 10 | 127 | 224..=255, ..]
                | [100, 64..=127, ..]
                | [169, 254, ..]
                | [172, 16..=31, ..]
                | [192, 0, 0 | 2, _]
                | [192, 88, 99, _]
                | [192, 168, ..]
                | [198, 18 | 19, ..]
                | [198, 51, 100, _]
                | [203, 0, 113, _]
        ),
        IpAddr::V6(address) => {
            let [first, second, ..] = address.segments();
            first & 0xe000 == 0x2000
                && !(first == 0x2001 && (second <= 0x01ff || second == 0x0db8))
                && !matches!(first, 0x2002 | 0x3fff)
        }
    }
}

async fn timed<T>(operation: impl Future<Output = Result<T>>) -> Result<T> {
    match select(pin!(operation), pin!(Delay::from(REQUEST_TIMEOUT))).await {
        Either::Left((result, _)) => result,
        Either::Right(_) => Err(error("outbound HTTPS proxy request timed out")),
    }
}

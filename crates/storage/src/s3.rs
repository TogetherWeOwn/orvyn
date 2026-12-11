use std::cell::RefCell;
use std::collections::HashSet;

use chrono::{DateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use percent_encoding::{percent_decode_str, percent_encode, AsciiSet, NON_ALPHANUMERIC};
use roxmltree::Document;
use sha2::{Digest, Sha256};
use url::{Host, Url};

use crate::{MultipartStore, Part, Result, StorageError};

const AWS_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

const UNSIGNED_PAYLOAD_MIN: usize = 64 * 1024;
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";

thread_local! {
    static HASHED_PAYLOAD_HOSTS: RefCell<HashSet<String>> = RefCell::new(HashSet::new());
    #[cfg(test)]
    static BODY_BYTES_HASHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn body_hash(body: &[u8]) -> String {
    #[cfg(test)]
    BODY_BYTES_HASHED.with(|hashed| hashed.set(hashed.get() + body.len()));
    hex::encode(Sha256::digest(body))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressingStyle {
    Path,
    VirtualHosted,
}

pub struct Credentials {
    access_key: String,
    secret_key: String,
}

impl Credentials {
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        Self {
            access_key: access_key.into(),
            secret_key: secret_key.into(),
        }
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Credentials([redacted])")
    }
}

pub struct S3Config {
    endpoint: Url,
    host: String,
    prefix: String,
    region: String,
    credentials: Credentials,
}

impl S3Config {
    pub fn new(
        endpoint: &str,
        region: &str,
        bucket: &str,
        style: AddressingStyle,
        credentials: Credentials,
    ) -> Result<Self> {
        let mut endpoint =
            Url::parse(endpoint).map_err(|_| StorageError::Configuration("invalid S3 endpoint"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(StorageError::Configuration(
                "S3 endpoint must be an HTTP(S) URL without credentials, query or fragment",
            ));
        }
        if !valid_token(region, |byte| byte.is_ascii_alphanumeric() || byte == b'-') {
            return Err(StorageError::Configuration("invalid S3 region"));
        }
        if !valid_token(&credentials.access_key, |byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
        }) || credentials.secret_key.trim().is_empty()
        {
            return Err(StorageError::Configuration("invalid S3 credentials"));
        }
        if !valid_token(bucket, |byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
        }) || matches!(bucket, "." | "..")
        {
            return Err(StorageError::Configuration("invalid S3 bucket"));
        }

        let mut prefix = endpoint
            .path()
            .trim_end_matches('/')
            .split('/')
            .map(|segment| {
                let decoded: Vec<_> = percent_decode_str(segment).collect();
                percent_encode(&decoded, AWS_ENCODE).to_string()
            })
            .collect::<Vec<_>>()
            .join("/");
        match style {
            AddressingStyle::Path => {
                prefix.push('/');
                prefix.push_str(bucket);
            }
            AddressingStyle::VirtualHosted => {
                let Some(Host::Domain(domain)) = endpoint.host() else {
                    return Err(StorageError::Configuration(
                        "virtual-hosted S3 requires a DNS endpoint",
                    ));
                };
                if !bucket.split('.').all(valid_dns_label) {
                    return Err(StorageError::Configuration(
                        "virtual-hosted S3 requires a DNS bucket name",
                    ));
                }
                let domain = format!("{bucket}.{domain}");
                endpoint.set_host(Some(&domain)).map_err(|_| {
                    StorageError::Configuration("invalid virtual-hosted S3 endpoint")
                })?;
            }
        }

        let mut host = endpoint
            .host()
            .expect("configured HTTP(S) host")
            .to_string();
        if let Some(port) = endpoint.port() {
            host.push_str(&format!(":{port}"));
        }
        Ok(Self {
            endpoint,
            host,
            prefix,
            region: region.into(),
            credentials,
        })
    }

    pub fn r2(account: &str, bucket: &str, credentials: Credentials) -> Result<Self> {
        if account.len() != 32
            || !account
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(StorageError::Configuration("invalid R2 account ID"));
        }
        Self::new(
            &format!("https://{account}.r2.cloudflarestorage.com"),
            "auto",
            bucket,
            AddressingStyle::Path,
            credentials,
        )
    }

    fn sends_unsigned_payload(&self, body: &[u8]) -> bool {
        self.endpoint.scheme() == "https"
            && body.len() > UNSIGNED_PAYLOAD_MIN
            && !HASHED_PAYLOAD_HOSTS.with(|hosts| hosts.borrow().contains(&self.host))
    }

    /// `headers` are extra `x-amz-` headers to sign, with lowercase names that sort
    /// between `x-amz-content-sha256` and `x-amz-date`.
    fn sign<'a>(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, &str)],
        parts: (Vec<(&'static str, String)>, &'a [u8]),
        time: DateTime<Utc>,
    ) -> Result<S3Request<'a>> {
        let unsigned = self.sends_unsigned_payload(parts.1);
        self.sign_payload(method, key, query, parts, time, unsigned)
    }

    fn sign_payload<'a>(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, &str)],
        (headers, body): (Vec<(&'static str, String)>, &'a [u8]),
        time: DateTime<Utc>,
        unsigned: bool,
    ) -> Result<S3Request<'a>> {
        if key.is_empty() || key.len() > 1024 || key.split('/').any(|s| matches!(s, "." | "..")) {
            return Err(StorageError::InvalidKey);
        }
        let encoded_key = key.split('/').map(encode).collect::<Vec<_>>().join("/");
        let path = format!("{}/{encoded_key}", self.prefix);
        let query = canonical_query(query);
        let payload_hash = if unsigned {
            UNSIGNED_PAYLOAD.to_owned()
        } else {
            body_hash(body)
        };
        let timestamp = time.format("%Y%m%dT%H%M%SZ").to_string();
        let day = time.format("%Y%m%d").to_string();
        debug_assert!(headers.windows(2).all(|pair| pair[0].0 < pair[1].0));
        debug_assert!(headers
            .iter()
            .all(|(name, _)| "x-amz-content-sha256" < *name && *name < "x-amz-date"));
        let mut signed_headers = String::from("host;x-amz-content-sha256");
        let mut extra = String::new();
        for (name, value) in &headers {
            signed_headers.push(';');
            signed_headers.push_str(name);
            extra.push_str(&format!("{name}:{}\n", value.trim()));
        }
        signed_headers.push_str(";x-amz-date");
        let canonical_request = format!(
            "{method}\n{path}\n{query}\nhost:{}\nx-amz-content-sha256:{payload_hash}\n{extra}x-amz-date:{timestamp}\n\n{signed_headers}\n{payload_hash}",
            self.host,
        );
        let scope = format!("{day}/{}/s3/aws4_request", self.region);
        let request_hash = hex::encode(Sha256::digest(canonical_request));
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{request_hash}");
        let secret = format!("AWS4{}", self.credentials.secret_key);
        let date_key = mac(secret.as_bytes(), &day);
        let region_key = mac(&date_key, &self.region);
        let service_key = mac(&region_key, "s3");
        let signing_key = mac(&service_key, "aws4_request");
        let signature = hex::encode(mac(&signing_key, &string_to_sign));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.credentials.access_key,
        );
        let mut url = format!("{}://{}{path}", self.endpoint.scheme(), self.host);
        if !query.is_empty() {
            url.push('?');
            url.push_str(&query);
        }
        Ok(S3Request {
            method,
            url,
            host: self.host.clone(),
            authorization,
            timestamp,
            payload_hash,
            headers,
            body,
        })
    }
}

fn valid_token(value: &str, valid_byte: impl Fn(u8) -> bool) -> bool {
    !value.is_empty() && value.bytes().all(valid_byte)
}

fn valid_dns_label(label: &str) -> bool {
    label.len() <= 63
        && !label.starts_with('-')
        && !label.ends_with('-')
        && valid_token(label, |byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
        })
}

fn encode(value: &str) -> String {
    percent_encode(value.as_bytes(), AWS_ENCODE).to_string()
}

fn canonical_query(query: &[(&str, &str)]) -> String {
    let mut pairs: Vec<_> = query.iter().map(|(k, v)| (encode(k), encode(v))).collect();
    pairs.sort_unstable();
    pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn mac(key: &[u8], message: &str) -> [u8; 32] {
    let mut hmac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    hmac.update(message.as_bytes());
    hmac.finalize().into_bytes().into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Head,
    Put,
    Post,
    Delete,
}

impl std::fmt::Display for Method {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Head => "HEAD",
            Self::Put => "PUT",
            Self::Post => "POST",
            Self::Delete => "DELETE",
        })
    }
}

/// A signed request for immediate dispatch. The URL, body, and signed headers
/// must be forwarded unchanged and redirects must be disabled.
pub struct S3Request<'a> {
    pub method: Method,
    pub url: String,
    pub host: String,
    pub authorization: String,
    pub timestamp: String,
    pub payload_hash: String,
    /// Additional signed headers to send unchanged.
    pub headers: Vec<(&'static str, String)>,
    pub body: &'a [u8],
}

pub struct S3Reply {
    pub status: u16,
    pub etag: Option<String>,
    pub body: String,
}

#[allow(async_fn_in_trait, reason = "Worker fetch futures are isolate-local")]
pub trait S3Http {
    fn now(&self) -> DateTime<Utc>;
    async fn send(&self, request: S3Request<'_>) -> Result<S3Reply>;
}

/// The upload owner aborts on errors returned during the transfer. Configure
/// the bucket's incomplete-multipart expiration to cover dropped invocations.
pub struct S3Store<H> {
    config: S3Config,
    http: H,
}

impl<H: S3Http> S3Store<H> {
    pub fn new(config: S3Config, http: H) -> Self {
        Self { config, http }
    }

    /// Delete one final object. Deleting an absent object is idempotent.
    pub async fn delete(&self, key: &str) -> Result<()> {
        let reply = self.request(Method::Delete, key, &[], &[]).await?;
        if reply.status == 404 {
            return Ok(());
        }
        reply.check_status("DeleteObject")
    }

    async fn request(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, &str)],
        body: &[u8],
    ) -> Result<S3Reply> {
        let request = self
            .config
            .sign(method, key, query, (Vec::new(), body), self.http.now())?;
        let unsigned = request.payload_hash == UNSIGNED_PAYLOAD;
        let reply = self.http.send(request).await?;
        if !unsigned || !rejects_unsigned_payload(&reply) {
            return Ok(reply);
        }
        HASHED_PAYLOAD_HOSTS.with(|hosts| hosts.borrow_mut().insert(self.config.host.clone()));
        let request = self.config.sign_payload(
            method,
            key,
            query,
            (Vec::new(), body),
            self.http.now(),
            false,
        )?;
        self.http.send(request).await
    }

    /// The ETag of an object, without quotes, or `None` when it does not exist.
    pub async fn head(&self, key: &str) -> Result<Option<String>> {
        let operation = "HeadObject";
        let reply = self.request(Method::Head, key, &[], &[]).await?;
        if reply.status == 404 {
            return Ok(None);
        }
        reply.check_status(operation)?;
        reply
            .etag
            .map(|etag| etag.trim().trim_matches('"').to_owned())
            .filter(|etag| !etag.is_empty())
            .map(Some)
            .ok_or(StorageError::S3Response(operation))
    }

    /// Copy `length` bytes at `offset` of `source_key` in `source_bucket` into a
    /// part of a multipart upload without reading them (`UploadPartCopy`). The
    /// source must be readable with this store's credentials.
    #[allow(
        clippy::too_many_arguments,
        reason = "the target part and the source range are independent"
    )]
    pub async fn upload_part_copy(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        source_bucket: &str,
        source_key: &str,
        offset: u64,
        length: u64,
    ) -> Result<String> {
        let operation = "UploadPartCopy";
        let valid_bucket = valid_token(source_bucket, |byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
        });
        if !valid_bucket
            || source_key.is_empty()
            || source_key.len() > 1024
            || length == 0
            || offset.checked_add(length).is_none()
        {
            return Err(StorageError::Configuration("invalid S3 copy source"));
        }
        let source = format!(
            "/{source_bucket}/{}",
            source_key
                .split('/')
                .map(encode)
                .collect::<Vec<_>>()
                .join("/")
        );
        let range = format!("bytes={offset}-{}", offset + length - 1);
        let request = self.config.sign(
            Method::Put,
            key,
            &[("partNumber", &number.to_string()), ("uploadId", upload_id)],
            (
                vec![
                    ("x-amz-copy-source", source),
                    ("x-amz-copy-source-range", range),
                ],
                &[],
            ),
            self.http.now(),
        )?;
        let reply = self.http.send(request).await?;
        reply.check_status(operation)?;
        // Like CompleteMultipartUpload, a 200 reply can carry an error document.
        xml_field(&reply.body, "CopyPartResult", "ETag").ok_or(StorageError::S3Response(operation))
    }
}

impl<H: S3Http> MultipartStore for S3Store<H> {
    async fn begin(&self, key: &str) -> Result<String> {
        let operation = "CreateMultipartUpload";
        let reply = self
            .request(Method::Post, key, &[("uploads", "")], &[])
            .await?;
        reply.check_status(operation)?;
        xml_field(&reply.body, "InitiateMultipartUploadResult", "UploadId")
            .ok_or(StorageError::S3Response(operation))
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: &[u8],
    ) -> Result<String> {
        let operation = "UploadPart";
        let reply = self
            .request(
                Method::Put,
                key,
                &[("partNumber", &number.to_string()), ("uploadId", upload_id)],
                bytes,
            )
            .await?;
        reply.check_status(operation)?;
        reply
            .etag
            .filter(|etag| !etag.trim().is_empty())
            .ok_or(StorageError::S3Response(operation))
    }

    async fn complete(&self, key: &str, upload_id: &str, parts: &[Part]) -> Result<()> {
        use std::fmt::Write;

        let operation = "CompleteMultipartUpload";
        let mut xml = String::from("<CompleteMultipartUpload>");
        for part in parts {
            let etag = escape_xml(&part.etag);
            write!(
                xml,
                "<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>",
                part.number
            )
            .expect("writing to String cannot fail");
        }
        xml.push_str("</CompleteMultipartUpload>");
        let reply = self
            .request(
                Method::Post,
                key,
                &[("uploadId", upload_id)],
                xml.as_bytes(),
            )
            .await?;
        reply.check_status(operation)?;
        // S3 can flush a 200 status before completing, then embed an error in the XML.
        xml_field(&reply.body, "CompleteMultipartUploadResult", "ETag")
            .map(|_| ())
            .ok_or(StorageError::S3Response(operation))
    }

    async fn abort(&self, key: &str, upload_id: &str) -> Result<()> {
        let reply = self
            .request(Method::Delete, key, &[("uploadId", upload_id)], &[])
            .await?;
        if reply.status == 404
            && (reply.body.trim().is_empty()
                || xml_field(&reply.body, "Error", "Code").as_deref() == Some("NoSuchUpload"))
        {
            return Ok(());
        }
        reply.check_status("AbortMultipartUpload")
    }

    async fn put_empty(&self, key: &str) -> Result<()> {
        self.request(Method::Put, key, &[], &[])
            .await?
            .check_status("PutObject")
    }
}

/// A 400 or 501 whose error names the payload hash: the provider does not
/// accept `UNSIGNED-PAYLOAD`.
fn rejects_unsigned_payload(reply: &S3Reply) -> bool {
    if !matches!(reply.status, 400 | 501) {
        return false;
    }
    let body = reply.body.to_ascii_lowercase();
    [
        "x-amz-content-sha256",
        "xamzcontentsha256",
        "unsigned-payload",
        "payload hash",
    ]
    .iter()
    .any(|marker| body.contains(marker))
}

impl S3Reply {
    fn check_status(&self, operation: &'static str) -> Result<()> {
        if (200..300).contains(&self.status) {
            Ok(())
        } else {
            Err(StorageError::S3Status {
                operation,
                status: self.status,
            })
        }
    }
}

fn xml_field(xml: &str, root_name: &str, child_name: &str) -> Option<String> {
    let document = Document::parse(xml.trim()).ok()?;
    let root = document.root_element();
    if !root.has_tag_name(root_name) {
        return None;
    }
    root.children()
        .find(|node| node.has_tag_name(child_name))
        .and_then(|node| node.text())
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

fn escape_xml(value: &str) -> String {
    let mut escaped = String::new();
    for ch in value.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

#[cfg(test)]
mod tests;

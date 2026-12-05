"""Cloudflare REST, D1, GraphQL and R2 (S3 SigV4) clients using only the standard library."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

from deployment import register_secret, secret

API = "https://api.cloudflare.com/client/v4"
USER_AGENT = "prodproof/1"
R2_WRITE = "2efd5506f9c8494dacb1fa10a3e7d5b6"


class HttpError(RuntimeError):
    def __init__(self, method, url, status, detail=""):
        path = urllib.parse.urlsplit(url).path
        super().__init__(f"{method} {path}: HTTP {status}{(' ' + detail) if detail else ''}")
        self.status = status


MAX_PAGES = 1000


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Credentials ride on custom headers, so never follow a redirect anywhere."""

    def redirect_request(self, *args, **kwargs):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def request(url, method="GET", body=None, headers=None, timeout=60, stream=False, retry=None):
    """HTTPS only, no redirects. Only idempotent requests are retried unless ``retry`` says so."""
    if urllib.parse.urlsplit(url).scheme != "https":
        raise ValueError("refusing a non-HTTPS request")
    if retry is None:
        retry = method in ("GET", "HEAD", "DELETE")
    if isinstance(body, (dict, list)):
        body = json.dumps(body).encode()
    req = urllib.request.Request(url, data=body, method=method,
                                 headers={"User-Agent": USER_AGENT, **(headers or {})})
    for attempt in range(3 if retry else 1):
        try:
            response = _OPENER.open(req, timeout=timeout)
            if stream:
                return response
            with response:
                return response.status, response.headers, response.read()
        except urllib.error.HTTPError as error:
            if retry and error.code in (429, 502, 503, 504) and attempt < 2:
                time.sleep(2 * (attempt + 1))
                continue
            raise HttpError(method, url, error.code) from None
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            if not retry or attempt == 2:
                raise ConnectionError(f"{method} {urllib.parse.urlsplit(url).path}: {type(error).__name__}") from None
            time.sleep(2 * (attempt + 1))


class Cloudflare:
    def __init__(self, config):
        self.email = secret(config["email"])
        self.key = secret(config["global_key"])
        self.account = secret(config["account_id"])

    def headers(self):
        return {"X-Auth-Email": self.email, "X-Auth-Key": self.key, "Content-Type": "application/json"}

    def call(self, path, method="GET", body=None, account=True, retry=None):
        url = API + (f"/accounts/{self.account}" if account else "") + path
        _, _, raw = request(url, method, body, self.headers(), retry=retry)
        payload = json.loads(raw)
        if not payload.get("success"):
            raise RuntimeError(f"Cloudflare API {method} {urllib.parse.urlsplit(path).path} failed")
        return payload["result"]

    def database_id(self, name):
        found = [db["uuid"] for db in self.call("/d1/database?" + urllib.parse.urlencode({"name": name}))
                 if db["name"] == name]
        if len(found) != 1:
            raise RuntimeError(f"D1 database {name} not found")
        return found[0]

    def sql(self, database, query, *params):
        # Reads are safe to retry; a write is retried only when it is an idempotent DELETE.
        idempotent = query.lstrip().upper().startswith(("SELECT", "DELETE"))
        result = self.call(f"/d1/database/{database}/query", "POST", {"sql": query, "params": list(params)},
                           retry=idempotent)
        return [row for statement in result for row in statement.get("results", [])]

    def serving(self, script):
        """Return [(version_id, percentage, git tag)] for the active deployment."""
        deployments = self.call(f"/workers/scripts/{script}/deployments")["deployments"]
        out = []
        for version in deployments[0]["versions"]:
            detail = self.call(f"/workers/scripts/{script}/versions/{version['version_id']}")
            out.append((version["version_id"], version["percentage"],
                        (detail.get("annotations") or {}).get("workers/tag")))
        return out

    def bindings(self, script):
        """The live D1 and R2 bindings of a deployed Worker: binding name -> database id or bucket."""
        out = {}
        for item in self.call(f"/workers/scripts/{script}/settings")["bindings"]:
            if item["type"] == "d1":
                out[item["name"]] = item["id"]
            elif item["type"] == "r2_bucket":
                out[item["name"]] = item["bucket_name"]
        return out

    def domains(self, service):
        """Hostnames attached to a Worker as custom domains."""
        return {item["hostname"] for item in self.call("/workers/domains?" + urllib.parse.urlencode(
            {"service": service})) if item.get("service") == service}

    def tokens(self, user=False):
        out = []
        for page in range(1, 21):
            items = self.call(f"/{'user/' if user else ''}tokens?per_page=50&page={page}", account=not user)
            out += items
            if len(items) < 50:
                return out
        raise RuntimeError("too many API tokens to list")

    def revoke_tokens(self, name, user=False):
        """Delete every token with exactly this name (run names are unique)."""
        for item in self.tokens(user=user):
            if item.get("name") == name:
                self.call(f"/{'user/' if user else ''}tokens/{item['id']}", "DELETE", account=not user)
        if any(item.get("name") == name for item in self.tokens(user=user)):
            raise RuntimeError("a temporary token is still listed after revocation")

    def graphql(self, query, variables):
        _, _, raw = request(API + "/graphql", "POST", {"query": query, "variables": variables}, self.headers(),
                            retry=True)
        payload = json.loads(raw)
        if payload.get("errors"):
            raise RuntimeError("Cloudflare GraphQL query failed")
        return payload["data"]

    @contextmanager
    def r2_grant(self, buckets, label, hours=2):
        """Short-lived bucket-scoped R2 credentials, revoked and verified gone on exit."""
        expires = (datetime.now(timezone.utc) + timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
        label = label[:120]
        try:
            token = self.call("/tokens", "POST", {
                "name": label,
                "expires_on": expires,
                "policies": [{
                    "effect": "allow",
                    "permission_groups": [{"id": R2_WRITE}],
                    "resources": {f"com.cloudflare.edge.r2.bucket.{self.account}_default_{bucket}": "*"
                                  for bucket in buckets},
                }],
            })
        except BaseException:
            self.revoke_tokens(label)  # the create may have committed before its response was lost
            raise
        try:
            s3 = S3(f"https://{self.account}.r2.cloudflarestorage.com", token["id"],
                    register_secret(hashlib.sha256(register_secret(token["value"]).encode()).hexdigest()))
            # A new token takes a few seconds to reach R2; wait until it authenticates.
            for attempt in range(30):
                try:
                    s3.list(buckets[0], "_prodproof-probe/")
                    break
                except HttpError as error:
                    if error.status not in (401, 403) or attempt == 29:
                        raise
                    time.sleep(2)
            yield s3
        finally:
            self.revoke_tokens(label)


def _quote(value, safe="-_.~"):
    return urllib.parse.quote(value, safe=safe)


def sign_v4(method, url, headers, payload_hash, access_key, secret_key, region="auto",
            service="s3", now=None):
    """Return headers with an AWS Signature Version 4 Authorization header."""
    now = now or datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    day = stamp[:8]
    parts = urllib.parse.urlsplit(url)
    query = sorted(urllib.parse.parse_qsl(parts.query, keep_blank_values=True))
    canonical_query = "&".join(f"{_quote(k)}={_quote(v)}" for k, v in query)
    signed = {**{k.lower(): str(v).strip() for k, v in headers.items()},
              "host": parts.netloc, "x-amz-date": stamp, "x-amz-content-sha256": payload_hash}
    names = sorted(signed)
    canonical = "\n".join([
        method, _quote(urllib.parse.unquote(parts.path) or "/", safe="-_.~/"), canonical_query,
        "".join(f"{name}:{signed[name]}\n" for name in names), ";".join(names), payload_hash,
    ])
    scope = f"{day}/{region}/{service}/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = ("AWS4" + secret_key).encode()
    for part in (day, region, service, "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    signed["authorization"] = (f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
                               f"SignedHeaders={';'.join(names)}, Signature={signature}")
    signed.pop("host")
    return signed


EMPTY = hashlib.sha256(b"").hexdigest()


class S3:
    def __init__(self, endpoint, access_key, secret_key):
        self.endpoint, self.access_key, self.secret_key = endpoint.rstrip("/"), access_key, secret_key

    def _url(self, bucket, key="", query=None):
        url = f"{self.endpoint}/{bucket}/{_quote(key, safe='-_.~/')}"
        return url + ("?" + urllib.parse.urlencode(sorted(query.items())) if query else "")

    def _send(self, method, url, body=b"", stream=False, retry=None):
        payload = hashlib.sha256(body).hexdigest() if body else EMPTY
        headers = sign_v4(method, url, {}, payload, self.access_key, self.secret_key)
        return request(url, method, body or None, headers, timeout=120, stream=stream, retry=retry)

    def _xml(self, bucket, query):
        _, _, raw = self._send("GET", self._url(bucket, "", query))
        return ET.fromstring(raw)

    @staticmethod
    def _advance(seen, cursor):
        if not cursor or cursor in seen or len(seen) >= MAX_PAGES:
            raise RuntimeError("R2 listing returned a missing or repeated cursor")
        seen.add(cursor)
        return cursor

    def list(self, bucket, prefix):
        """Every object key and size under prefix."""
        out, query, seen = {}, {"list-type": "2", "prefix": prefix}, set()
        while True:
            root = self._xml(bucket, query)
            for item in root.iterfind("{*}Contents"):
                out[item.findtext("{*}Key")] = int(item.findtext("{*}Size"))
            if root.findtext("{*}IsTruncated") != "true":
                return out
            query = {**query, "continuation-token": self._advance(seen, root.findtext("{*}NextContinuationToken"))}

    def folders(self, bucket):
        """Top-level folder prefixes of a bucket (delimiter listing)."""
        out, query, seen = [], {"list-type": "2", "delimiter": "/", "prefix": ""}, set()
        while True:
            root = self._xml(bucket, query)
            out += [item.findtext("{*}Prefix") for item in root.iterfind("{*}CommonPrefixes")]
            if root.findtext("{*}IsTruncated") != "true":
                return out
            query = {**query, "continuation-token": self._advance(seen, root.findtext("{*}NextContinuationToken"))}

    def uploads(self, bucket, prefix):
        """Incomplete multipart uploads under prefix."""
        out, query, seen = [], {"uploads": "", "prefix": prefix}, set()
        while True:
            root = self._xml(bucket, query)
            out += [item.findtext("{*}Key") for item in root.iterfind("{*}Upload")]
            if root.findtext("{*}IsTruncated") != "true":
                return out
            key, upload = root.findtext("{*}NextKeyMarker"), root.findtext("{*}NextUploadIdMarker") or ""
            self._advance(seen, key and f"{key}\0{upload}")
            query = {**query, "key-marker": key, "upload-id-marker": upload}

    def sha256(self, bucket, key):
        """Stream the object and return (bytes, hex SHA-256) without buffering it."""
        digest, size = hashlib.sha256(), 0
        with self._send("GET", self._url(bucket, key), stream=True, retry=False) as response:
            while chunk := response.read(1 << 20):
                digest.update(chunk)
                size += len(chunk)
        return size, digest.hexdigest()

    def put(self, bucket, key, body):
        self._send("PUT", self._url(bucket, key), body, retry=True)

    def delete(self, bucket, key):
        self._send("DELETE", self._url(bucket, key))

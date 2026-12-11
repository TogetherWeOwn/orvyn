use super::*;

fn config(endpoint: &str, style: AddressingStyle) -> Result<S3Config> {
    S3Config::new(
        endpoint,
        "eu-west-2",
        "test-bucket",
        style,
        Credentials::new("test-access", "test-signing-key"),
    )
}

fn time() -> DateTime<Utc> {
    "2025-03-04T05:06:07Z".parse().unwrap()
}

#[test]
fn r2_endpoints_take_only_a_lowercase_hex_account() {
    let r2 = |account: &str| {
        S3Config::r2(
            account,
            "test-bucket",
            Credentials::new("test-access", "test-signing-key"),
        )
    };
    let account = "0123456789abcdef0123456789abcdef";
    assert_eq!(
        r2(account).unwrap().host,
        format!("{account}.r2.cloudflarestorage.com")
    );
    for account in [
        "0123456789ABCDEF0123456789ABCDEF",
        "0123456789abcdef0123456789abcdeg",
        "attacker.example/0123456789abcde",
        "0123456789abcdef0123456789abcde",
        "0123456789abcdef0123456789abcdef0",
    ] {
        assert!(
            matches!(r2(account), Err(StorageError::Configuration(_))),
            "{account}"
        );
    }
}

#[test]
fn credentials_stay_out_of_debug_output() {
    let shown = format!("{:?}", Credentials::new("test-access", "test-signing-key"));
    assert!(!shown.contains("test-access") && !shown.contains("test-signing-key"));
}

#[test]
fn path_style_signature_matches_botocore_s3_reference() {
    let config = config("https://object.example:8443/api/", AddressingStyle::Path).unwrap();
    let request = config
        .sign(
            Method::Put,
            "dir/a b+%/雪//data",
            &[("uploadId", "u+/="), ("partNumber", "2")],
            (Vec::new(), b"data"),
            time(),
        )
        .unwrap();

    assert_eq!(
        request.url,
        "https://object.example:8443/api/test-bucket/dir/a%20b%2B%25/%E9%9B%AA//data?partNumber=2&uploadId=u%2B%2F%3D"
    );
    assert_eq!(request.host, "object.example:8443");
    assert_eq!(request.method, Method::Put);
    assert_eq!(request.timestamp, "20250304T050607Z");
    assert_eq!(request.body, b"data");
    assert_eq!(
        request.payload_hash,
        "3a6eb0790f39ac87c94f3856b2dd2c5d110e6811602261a9a923d3bb23adc8b7"
    );
    assert_eq!(
        request.authorization,
        "AWS4-HMAC-SHA256 Credential=test-access/20250304/eu-west-2/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=1d8bd8f5a3f9cf3528879975a7136f92e7af781675b5f2cd330ae90a910dfeca"
    );
}

#[test]
fn virtual_hosted_signature_matches_botocore_s3_reference() {
    let config = config(
        "https://object.example/storage",
        AddressingStyle::VirtualHosted,
    )
    .unwrap();
    let request = config
        .sign(
            Method::Post,
            "a+b",
            &[("uploads", "")],
            (Vec::new(), b""),
            time(),
        )
        .unwrap();
    assert_eq!(
        request.url,
        "https://test-bucket.object.example/storage/a%2Bb?uploads="
    );
    assert_eq!(request.host, "test-bucket.object.example");
    assert_eq!(
        request.payload_hash,
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert!(request
        .authorization
        .ends_with("Signature=536d8dd992fea99f15d5acac9af9da1eb2b2e20352a4b5104a8f11924e27e97c"));
}

#[test]
fn preserves_escaped_base_paths_keys_and_sorted_query_values() {
    let config = config("http://[::1]:9000/a%2fb/%7E/", AddressingStyle::Path).unwrap();
    let request = config
        .sign(
            Method::Delete,
            "/%2e%2e/thing #",
            &[("x", "A"), ("x", " "), ("+/=", "a&b")],
            (Vec::new(), b""),
            time(),
        )
        .unwrap();
    assert_eq!(
        request.url,
        "http://[::1]:9000/a%2Fb/~/test-bucket//%252e%252e/thing%20%23?%2B%2F%3D=a%26b&x=%20&x=A"
    );
    assert_eq!(Url::parse(&request.url).unwrap().as_str(), request.url);
    for key in ["", ".", "prefix/../key", "./test"] {
        assert!(matches!(
            config.sign(Method::Put, key, &[], (Vec::new(), b""), time()),
            Err(StorageError::InvalidKey)
        ));
    }
}

#[test]
fn validates_runtime_settings() {
    for endpoint in [
        "ftp://object.example",
        "https://name:password@object.example",
        "https://object.example?query=value",
        "https://object.example/#fragment",
    ] {
        assert!(matches!(
            config(endpoint, AddressingStyle::Path),
            Err(StorageError::Configuration(_))
        ));
    }
    assert!(config("http://127.0.0.1:9000", AddressingStyle::VirtualHosted).is_err());
    for (region, bucket, access_key, secret_key) in [
        ("eu/west", "bucket", "test-access", "test-key"),
        ("region", "..", "test-access", "test-key"),
        ("region", "bucket", "bad\nkey", "test-key"),
        ("region", "bucket", "test-access", " "),
    ] {
        assert!(S3Config::new(
            "https://object.example",
            region,
            bucket,
            AddressingStyle::Path,
            Credentials::new(access_key, secret_key),
        )
        .is_err());
    }
}

#[cfg(not(target_arch = "wasm32"))]
type Sent = (String, String, Vec<(&'static str, String)>);

#[cfg(not(target_arch = "wasm32"))]
struct CopyHttp {
    reply: std::cell::RefCell<Option<S3Reply>>,
    sent: std::cell::RefCell<Vec<Sent>>,
}

#[cfg(not(target_arch = "wasm32"))]
impl S3Http for &CopyHttp {
    fn now(&self) -> DateTime<Utc> {
        time()
    }

    async fn send(&self, request: S3Request<'_>) -> Result<S3Reply> {
        assert_eq!(request.method, Method::Put);
        assert!(request.body.is_empty());
        self.sent
            .borrow_mut()
            .push((request.url, request.authorization, request.headers));
        Ok(self.reply.borrow_mut().take().expect("one request"))
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn copy(reply: S3Reply) -> (Result<String>, CopyHttp) {
    let http = CopyHttp {
        reply: std::cell::RefCell::new(Some(reply)),
        sent: Default::default(),
    };
    let store = S3Store::new(
        config("http://object.example:9000", AddressingStyle::Path).unwrap(),
        &http,
    );
    let etag = futures_executor::block_on(store.upload_part_copy(
        "final/a b.bin",
        "u1",
        3,
        "staging-bucket",
        "job-1/d0 x",
        7,
        16 * 1024 * 1024,
    ));
    (etag, http)
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn part_copy_signs_its_source_headers_like_botocore() {
    let (etag, http) = copy(S3Reply {
        status: 200,
        etag: None,
        body: r#"<CopyPartResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LastModified>2025-03-04T05:06:07.000Z</LastModified><ETag>"part"</ETag></CopyPartResult>"#.into(),
    });
    assert_eq!(etag.unwrap(), "\"part\"");
    let sent = http.sent.borrow();
    let (url, authorization, headers) = &sent[0];
    assert_eq!(
        url,
        "http://object.example:9000/test-bucket/final/a%20b.bin?partNumber=3&uploadId=u1"
    );
    assert_eq!(
        headers,
        &[
            (
                "x-amz-copy-source",
                "/staging-bucket/job-1/d0%20x".to_owned()
            ),
            ("x-amz-copy-source-range", "bytes=7-16777222".to_owned()),
        ]
    );
    assert_eq!(
        authorization,
        "AWS4-HMAC-SHA256 Credential=test-access/20250304/eu-west-2/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-copy-source;x-amz-copy-source-range;x-amz-date, Signature=532e7a26d2eefb7c1cae35e0d77ab9d0758e61f3323f92757b00f9997a72bc2f"
    );
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn part_copy_rejects_error_documents_and_failed_statuses() {
    let error = r#"<Error><Code>NoSuchKey</Code></Error>"#;
    for (status, body) in [(200, error), (404, error), (200, "")] {
        let (etag, _) = copy(S3Reply {
            status,
            etag: Some("\"ignored\"".into()),
            body: body.into(),
        });
        assert!(etag.is_err());
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn head_returns_unquoted_etags_and_none_for_missing_objects() {
    struct HeadHttp(std::cell::RefCell<Vec<S3Reply>>);
    impl S3Http for &HeadHttp {
        fn now(&self) -> DateTime<Utc> {
            time()
        }
        async fn send(&self, request: S3Request<'_>) -> Result<S3Reply> {
            assert_eq!(request.method, Method::Head);
            Ok(self.0.borrow_mut().remove(0))
        }
    }
    let reply = |status, etag: Option<&str>| S3Reply {
        status,
        etag: etag.map(str::to_owned),
        body: String::new(),
    };
    let http = HeadHttp(std::cell::RefCell::new(vec![
        reply(200, Some("\"abc-3\"")),
        reply(404, None),
        reply(403, None),
        reply(200, None),
    ]));
    let store = S3Store::new(
        config("https://object.example", AddressingStyle::Path).unwrap(),
        &http,
    );
    let head = || futures_executor::block_on(store.head("staged/key"));
    assert_eq!(head().unwrap().as_deref(), Some("abc-3"));
    assert_eq!(head().unwrap(), None);
    assert!(head().is_err());
    assert!(head().is_err());
}

const PART: usize = 16 * 1024 * 1024;

fn hashed_bytes() -> usize {
    BODY_BYTES_HASHED.with(std::cell::Cell::get)
}

#[test]
fn unsigned_payload_signature_matches_independent_sigv4_vector() {
    let config = config("https://object.example:8443/api/", AddressingStyle::Path).unwrap();
    let body = vec![7u8; UNSIGNED_PAYLOAD_MIN + 1];
    let request = config
        .sign(
            Method::Put,
            "dir/a b+%/雪//data",
            &[("uploadId", "u+/="), ("partNumber", "2")],
            (Vec::new(), &body),
            time(),
        )
        .unwrap();
    assert_eq!(request.payload_hash, "UNSIGNED-PAYLOAD");
    assert_eq!(
        request.authorization,
        "AWS4-HMAC-SHA256 Credential=test-access/20250304/eu-west-2/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=dd6b64b31278972010867954f4c9946718bcd017a86a6aa71eff1e877902a109"
    );
}

#[test]
fn https_parts_hash_no_body_bytes_and_other_bodies_stay_hashed() {
    let part = vec![1u8; PART];
    let https = config("https://object.example", AddressingStyle::Path).unwrap();
    let before = hashed_bytes();
    let request = https
        .sign(Method::Put, "k", &[], (Vec::new(), &part), time())
        .unwrap();
    assert_eq!(request.payload_hash, "UNSIGNED-PAYLOAD");
    assert_eq!(hashed_bytes() - before, 0, "was a full pass over 16 MiB");

    let http = config("http://object.example", AddressingStyle::Path).unwrap();
    let before = hashed_bytes();
    let request = http
        .sign(Method::Put, "k", &[], (Vec::new(), &part), time())
        .unwrap();
    assert_eq!(request.payload_hash, hex::encode(Sha256::digest(&part)));
    assert_eq!(hashed_bytes() - before, PART);

    let small = vec![2u8; UNSIGNED_PAYLOAD_MIN];
    let before = hashed_bytes();
    let request = https
        .sign(Method::Put, "k", &[], (Vec::new(), &small), time())
        .unwrap();
    assert_eq!(request.payload_hash, hex::encode(Sha256::digest(&small)));
    assert_eq!(hashed_bytes() - before, small.len());
}

#[cfg(not(target_arch = "wasm32"))]
mod rejection {
    use std::collections::VecDeque;

    use futures_executor::block_on;

    use super::*;

    struct RejectingHttp {
        replies: RefCell<VecDeque<S3Reply>>,
        payload_hashes: RefCell<Vec<String>>,
    }

    impl S3Http for &RejectingHttp {
        fn now(&self) -> DateTime<Utc> {
            time()
        }

        async fn send(&self, request: S3Request<'_>) -> Result<S3Reply> {
            self.payload_hashes.borrow_mut().push(request.payload_hash);
            Ok(self
                .replies
                .borrow_mut()
                .pop_front()
                .expect("unexpected request"))
        }
    }

    fn reply(status: u16, etag: Option<&str>, body: &str) -> S3Reply {
        S3Reply {
            status,
            etag: etag.map(str::to_owned),
            body: body.into(),
        }
    }

    const HASH_REJECTED: &str = "<Error><Code>XAmzContentSHA256Mismatch</Code><Message>UNSIGNED-PAYLOAD is not supported</Message></Error>";

    #[test]
    fn rejected_unsigned_payload_retries_once_signed_then_remembers_the_host() {
        let part = vec![3u8; PART];
        let signed = hex::encode(Sha256::digest(&part));
        let http = RejectingHttp {
            replies: RefCell::new(VecDeque::from([
                reply(400, None, HASH_REJECTED),
                reply(200, Some("\"one\""), ""),
                reply(200, Some("\"two\""), ""),
                reply(200, Some("\"three\""), ""),
            ])),
            payload_hashes: RefCell::new(Vec::new()),
        };
        let store = S3Store::new(
            config("https://reject.example", AddressingStyle::Path).unwrap(),
            &http,
        );
        let before = hashed_bytes();
        assert_eq!(
            block_on(store.upload_part("k", "u", 1, &part)).unwrap(),
            "\"one\""
        );
        assert_eq!(
            *http.payload_hashes.borrow(),
            ["UNSIGNED-PAYLOAD".to_owned(), signed.clone()]
        );
        assert_eq!(hashed_bytes() - before, PART);

        assert_eq!(
            block_on(store.upload_part("k", "u", 2, &part)).unwrap(),
            "\"two\""
        );
        assert_eq!(
            http.payload_hashes.borrow()[2..],
            [signed],
            "no UNSIGNED-PAYLOAD attempt after the rejection"
        );
        let other = S3Store::new(
            config("https://reject-other.example", AddressingStyle::Path).unwrap(),
            &http,
        );
        block_on(other.upload_part("k", "u", 1, &part)).unwrap();
        assert_eq!(http.payload_hashes.borrow()[3], "UNSIGNED-PAYLOAD");
    }

    #[test]
    fn unrelated_errors_and_a_failing_signed_retry_are_not_retried_again() {
        let part = vec![4u8; PART];
        let http = RejectingHttp {
            replies: RefCell::new(VecDeque::from([
                reply(403, None, "<Error><Code>AccessDenied</Code></Error>"),
                reply(400, None, "<Error><Code>InvalidPart</Code></Error>"),
                reply(501, None, HASH_REJECTED),
                reply(501, None, HASH_REJECTED),
            ])),
            payload_hashes: RefCell::new(Vec::new()),
        };
        let store = S3Store::new(
            config("https://reject-third.example", AddressingStyle::Path).unwrap(),
            &http,
        );
        for expected in [403, 400] {
            assert!(matches!(
                block_on(store.upload_part("k", "u", 1, &part)),
                Err(StorageError::S3Status { status, .. }) if status == expected
            ));
        }
        assert_eq!(http.payload_hashes.borrow().len(), 2);
        assert!(matches!(
            block_on(store.upload_part("k", "u", 1, &part)),
            Err(StorageError::S3Status { status: 501, .. })
        ));
        assert_eq!(
            http.payload_hashes.borrow().len(),
            4,
            "one signed retry, then stop"
        );
    }
}

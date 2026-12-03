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

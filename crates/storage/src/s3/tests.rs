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
            b"data",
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
        .sign(Method::Post, "a+b", &[("uploads", "")], b"", time())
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
            b"",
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
            config.sign(Method::Put, key, &[], b"", time()),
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

//! SOCKS5 negotiation followed by TLS authenticated for the origin host.

use thiserror::Error;

/// Credentials for SOCKS5 username/password authentication. The SOCKS5
/// protocol sends these to the proxy before the origin TLS handshake.
pub struct ProxyCredentials {
    username: String,
    password: String,
}

impl ProxyCredentials {
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Result<Self, Error> {
        let credentials = Self {
            username: username.into(),
            password: password.into(),
        };
        if ![&credentials.username, &credentials.password]
            .into_iter()
            .all(|s| (1..=255).contains(&s.len()))
        {
            return Err(Error::InvalidCredentials);
        }
        Ok(credentials)
    }
}

impl std::fmt::Debug for ProxyCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProxyCredentials([redacted])")
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("SOCKS5 username and password must each be 1 to 255 bytes")]
    InvalidCredentials,
    #[error("SOCKS5 origin must be a DNS name and a nonzero port")]
    InvalidOrigin,
    #[error("SOCKS5 proxy did not accept the configured authentication method")]
    Method,
    #[error("SOCKS5 proxy rejected the login")]
    Authentication,
    #[error("SOCKS5 proxy rejected CONNECT (status {0})")]
    Rejected(u8),
    #[error("invalid SOCKS5 reply")]
    Framing,
    #[error("SOCKS5 I/O error: {0}")]
    Io(std::io::ErrorKind),
    #[error("TLS with the origin failed")]
    Tls,
}

#[cfg(any(target_arch = "wasm32", test))]
mod tunnel {
    use std::net::IpAddr;
    use std::sync::Arc;

    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use tokio_rustls::rustls::{self, pki_types::ServerName};

    use super::{Error, ProxyCredentials};

    pub(crate) struct Origin {
        name: ServerName<'static>,
        port: u16,
    }

    impl Origin {
        pub(crate) fn new(host: &str, port: u16) -> Result<Self, Error> {
            let host = host.strip_suffix('.').unwrap_or(host);
            if port == 0 || host.len() > 253 {
                return Err(Error::InvalidOrigin);
            }
            let name = ServerName::try_from(host.to_owned()).map_err(|_| Error::InvalidOrigin)?;
            if !matches!(name, ServerName::DnsName(_)) {
                return Err(Error::InvalidOrigin);
            }
            Ok(Self { name, port })
        }

        fn domain(&self) -> &[u8] {
            match &self.name {
                ServerName::DnsName(host) => host.as_ref().as_bytes(),
                _ => unreachable!("origin validated as a DNS name"),
            }
        }

        pub(crate) fn for_tls(host: &str, port: u16) -> Result<Self, Error> {
            if let Ok(ip) = host.parse::<IpAddr>() {
                if port == 0 {
                    return Err(Error::InvalidOrigin);
                }
                return Ok(Self {
                    name: ServerName::IpAddress(ip.into()),
                    port,
                });
            }
            Self::new(host, port)
        }
    }

    pub(crate) fn tls_config() -> Result<rustls::ClientConfig, Error> {
        tls_config_for(None)
    }

    #[derive(Debug, Clone, Copy)]
    pub enum Tls13Cipher {
        Any,
        AesGcm,
        ChaCha20,
    }

    #[derive(Debug)]
    struct NoClientKeys;

    impl rustls::crypto::KeyProvider for NoClientKeys {
        fn load_private_key(
            &self,
            _: rustls::pki_types::PrivateKeyDer<'static>,
        ) -> Result<Arc<dyn rustls::sign::SigningKey>, rustls::Error> {
            Err(rustls::Error::General(
                "client certificate authentication is disabled".into(),
            ))
        }
    }

    pub(crate) fn tls_config_for(
        policy: Option<Tls13Cipher>,
    ) -> Result<rustls::ClientConfig, Error> {
        use rustls::CipherSuite::{
            TLS13_AES_128_GCM_SHA256, TLS13_AES_256_GCM_SHA384, TLS13_CHACHA20_POLY1305_SHA256,
        };
        let mut provider = rustls_rustcrypto::provider();
        // The config below always uses server authentication only. Excluding
        // private-key loading lets article builds drop TLS certificate signing.
        provider.key_provider = &NoClientKeys;
        // Offer hybrid post-quantum X25519MLKEM768 first; classic groups follow.
        crate::hybrid_kx::prepend(&mut provider.kx_groups);
        if let Some(policy) = policy {
            provider.cipher_suites.retain(|suite| match policy {
                Tls13Cipher::Any => suite.tls13().is_some(),
                Tls13Cipher::AesGcm => matches!(
                    suite.suite(),
                    TLS13_AES_128_GCM_SHA256 | TLS13_AES_256_GCM_SHA384
                ),
                Tls13Cipher::ChaCha20 => suite.suite() == TLS13_CHACHA20_POLY1305_SHA256,
            });
        }
        let roots =
            rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let builder = rustls::ClientConfig::builder_with_provider(Arc::new(provider));
        let builder = if policy.is_some() {
            builder.with_protocol_versions(&[&rustls::version::TLS13])
        } else {
            builder.with_safe_default_protocol_versions()
        }
        .map_err(|_| Error::Tls)?;
        Ok(builder.with_root_certificates(roots).with_no_client_auth())
    }

    /// The returned stream is available only after the verified TLS handshake.
    pub(crate) async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
        mut stream: S,
        origin: Origin,
        credentials: Option<&ProxyCredentials>,
        config: rustls::ClientConfig,
    ) -> Result<tokio_rustls::client::TlsStream<S>, Error> {
        negotiate(&mut stream, &origin, credentials).await?;
        secure(stream, origin, config).await
    }

    /// Attempt the faster software cipher. Return the socket only when a new
    /// connection using the normal TLS configuration may be compatible.
    #[cfg(target_arch = "wasm32")]
    pub(crate) async fn connect_chacha<S: AsyncRead + AsyncWrite + Unpin>(
        mut stream: S,
        origin: &Origin,
        credentials: Option<&ProxyCredentials>,
    ) -> Result<Result<tokio_rustls::client::TlsStream<S>, S>, Error> {
        negotiate(&mut stream, origin, credentials).await?;
        let config = tls_config_for(Some(Tls13Cipher::ChaCha20))?;
        let result = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(origin.name.clone(), stream)
            .into_fallible()
            .await;
        match result {
            Ok(stream) => Ok(Ok(stream)),
            Err((error, stream)) => match error
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<rustls::Error>())
            {
                Some(rustls::Error::AlertReceived(
                    rustls::AlertDescription::HandshakeFailure
                    | rustls::AlertDescription::ProtocolVersion
                    | rustls::AlertDescription::InsufficientSecurity,
                )) => Ok(Err(stream)),
                None if matches!(
                    error.kind(),
                    std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                ) =>
                {
                    Ok(Err(stream))
                }
                _ => Err(Error::Tls),
            },
        }
    }

    pub(crate) async fn connect_https<S: AsyncRead + AsyncWrite + Unpin>(
        mut stream: S,
        origin: Origin,
        address: IpAddr,
        credentials: Option<&ProxyCredentials>,
    ) -> Result<tokio_rustls::client::TlsStream<S>, Error> {
        negotiate_address(&mut stream, &origin, Some(address), credentials).await?;
        let mut config = tls_config()?;
        config.alpn_protocols.push(b"http/1.1".to_vec());
        secure(stream, origin, config).await
    }

    pub(crate) async fn secure<S: AsyncRead + AsyncWrite + Unpin>(
        stream: S,
        origin: Origin,
        config: rustls::ClientConfig,
    ) -> Result<tokio_rustls::client::TlsStream<S>, Error> {
        tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(origin.name, stream)
            .await
            .map_err(|_| Error::Tls)
    }

    async fn negotiate<S: AsyncRead + AsyncWrite + Unpin>(
        stream: &mut S,
        origin: &Origin,
        credentials: Option<&ProxyCredentials>,
    ) -> Result<(), Error> {
        let address = match origin.name {
            ServerName::IpAddress(address) => Some(address.into()),
            _ => None,
        };
        negotiate_address(stream, origin, address, credentials).await
    }

    async fn negotiate_address<S: AsyncRead + AsyncWrite + Unpin>(
        stream: &mut S,
        origin: &Origin,
        address: Option<IpAddr>,
        credentials: Option<&ProxyCredentials>,
    ) -> Result<(), Error> {
        let method = if credentials.is_some() { 2 } else { 0 };
        write(stream, &[5, 1, method]).await?;
        let mut selected = [0; 2];
        read(stream, &mut selected).await?;
        if selected[0] != 5 {
            return Err(Error::Framing);
        }
        if selected[1] != method {
            return Err(Error::Method);
        }

        if let Some(credentials) = credentials {
            let user = credentials.username.as_bytes();
            let pass = credentials.password.as_bytes();
            let mut auth = Vec::with_capacity(3 + user.len() + pass.len());
            auth.extend_from_slice(&[1, user.len() as u8]);
            auth.extend_from_slice(user);
            auth.push(pass.len() as u8);
            auth.extend_from_slice(pass);
            write(stream, &auth).await?;
            let mut reply = [0; 2];
            read(stream, &mut reply).await?;
            if reply[0] != 1 {
                return Err(Error::Framing);
            }
            if reply[1] != 0 {
                return Err(Error::Authentication);
            }
        }

        let mut request = Vec::with_capacity(260);
        request.extend_from_slice(&[5, 1, 0]);
        match address {
            Some(IpAddr::V4(address)) => {
                request.push(1);
                request.extend_from_slice(&address.octets());
            }
            Some(IpAddr::V6(address)) => {
                request.push(4);
                request.extend_from_slice(&address.octets());
            }
            None => {
                let host = origin.domain();
                request.extend_from_slice(&[3, host.len() as u8]);
                request.extend_from_slice(host);
            }
        }
        request.extend_from_slice(&origin.port.to_be_bytes());
        write(stream, &request).await?;

        let mut reply = [0; 4];
        read(stream, &mut reply).await?;
        if reply[0] != 5 || reply[2] != 0 {
            return Err(Error::Framing);
        }
        if reply[1] != 0 {
            return Err(Error::Rejected(reply[1]));
        }
        let addr_len = match reply[3] {
            1 => 4,
            3 => match stream.read_u8().await.map_err(io_error)? {
                0 => return Err(Error::Framing),
                len => usize::from(len),
            },
            4 => 16,
            _ => return Err(Error::Framing),
        };
        read(stream, &mut [0; 257][..addr_len + 2]).await
    }

    async fn write(stream: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> Result<(), Error> {
        stream.write_all(bytes).await.map_err(io_error)?;
        stream.flush().await.map_err(io_error)
    }

    async fn read(stream: &mut (impl AsyncRead + Unpin), bytes: &mut [u8]) -> Result<(), Error> {
        stream.read_exact(bytes).await.map_err(io_error)?;
        Ok(())
    }

    fn io_error(error: std::io::Error) -> Error {
        Error::Io(error.kind())
    }
    #[cfg(test)]
    mod tests {
        use super::*;

        #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
        #[cfg_attr(not(target_arch = "wasm32"), test)]
        fn strict_tls_can_select_verified_tls13_ciphers() {
            use rustls::CipherSuite::{
                TLS13_AES_128_GCM_SHA256, TLS13_AES_256_GCM_SHA384, TLS13_CHACHA20_POLY1305_SHA256,
            };
            for (policy, expected) in [
                (
                    Tls13Cipher::Any,
                    &[
                        TLS13_AES_128_GCM_SHA256,
                        TLS13_AES_256_GCM_SHA384,
                        TLS13_CHACHA20_POLY1305_SHA256,
                    ][..],
                ),
                (
                    Tls13Cipher::AesGcm,
                    &[TLS13_AES_128_GCM_SHA256, TLS13_AES_256_GCM_SHA384],
                ),
                (Tls13Cipher::ChaCha20, &[TLS13_CHACHA20_POLY1305_SHA256]),
            ] {
                let config = tls_config_for(Some(policy)).unwrap();
                let suites = &config.crypto_provider().cipher_suites;
                assert_eq!(suites.len(), expected.len());
                assert!(suites.iter().all(|suite| expected.contains(&suite.suite())));
                assert!(rustls::ClientConnection::new(
                    Arc::new(config),
                    Origin::new("news.example.net", 563).unwrap().name
                )
                .is_ok());
            }
        }

        #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
        #[cfg_attr(not(target_arch = "wasm32"), test)]
        fn tls_uses_dns_and_can_initialize_the_default_verifier() {
            for host in ["127.0.0.1", "::1", "", "https://example.test", "a b"] {
                assert!(matches!(Origin::new(host, 563), Err(Error::InvalidOrigin)));
            }
            assert!(Origin::new("origin.test", 0).is_err());
            let origin = Origin::new("origin.test.", 563).unwrap();
            assert_eq!(origin.domain(), b"origin.test");
            let config = tls_config().unwrap();
            let client = rustls::ClientConnection::new(Arc::new(config), origin.name).unwrap();
            assert!(client.is_handshaking());
            assert!(ProxyCredentials::new("user", "").is_err());
            assert!(ProxyCredentials::new("user", "a".repeat(256)).is_err());
            assert!(
                !format!("{:?}", ProxyCredentials::new("user", "secret").unwrap())
                    .contains("secret")
            );
        }

        mod pq_tests;

        #[cfg(not(target_arch = "wasm32"))]
        mod native {
            use super::*;
            use tokio::io::{duplex, DuplexStream};

            async fn expect(peer: &mut DuplexStream, expected: &[u8]) {
                let mut bytes = vec![0; expected.len()];
                peer.read_exact(&mut bytes).await.unwrap();
                assert_eq!(bytes, expected);
            }

            #[tokio::test]
            async fn negotiates_auth_and_consumes_only_the_socks_reply() {
                for bound_address in [
                    &[1, 127, 0, 0, 1][..],
                    &[3, 2, b'b', b'd'],
                    &[4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1],
                ] {
                    let (mut stream, mut peer) = duplex(1);
                    let server = tokio::spawn(async move {
                        expect(&mut peer, &[5, 1, 2]).await;
                        peer.write_all(&[5, 2]).await.unwrap();
                        expect(&mut peer, b"\x01\x04user\x04pass").await;
                        peer.write_all(&[1, 0]).await.unwrap();
                        expect(&mut peer, b"\x05\x01\x00\x03\x0borigin.test\x02\x33").await;
                        peer.write_all(&[5, 0, 0]).await.unwrap();
                        peer.write_all(bound_address).await.unwrap();
                        peer.write_all(&[0, 0, 22]).await.unwrap();
                    });
                    let target = Origin::new("origin.test", 563).unwrap();
                    let auth = ProxyCredentials::new("user", "pass").unwrap();
                    negotiate(&mut stream, &target, Some(&auth)).await.unwrap();
                    assert_eq!(stream.read_u8().await.unwrap(), 22);
                    server.await.unwrap();
                }
            }

            #[tokio::test]
            async fn rejects_downgrade_and_proxy_failure() {
                let target = Origin::new("origin.test", 563).unwrap();
                let auth = ProxyCredentials::new("user", "pass").unwrap();
                let (mut stream, mut peer) = duplex(32);
                let server = tokio::spawn(async move {
                    expect(&mut peer, &[5, 1, 2]).await;
                    peer.write_all(&[5, 0]).await.unwrap();
                    assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
                });
                assert_eq!(
                    negotiate(&mut stream, &target, Some(&auth)).await,
                    Err(Error::Method)
                );
                drop(stream);
                server.await.unwrap();

                let (mut stream, mut peer) = duplex(32);
                let server = tokio::spawn(async move {
                    expect(&mut peer, &[5, 1, 0]).await;
                    peer.write_all(&[5, 0]).await.unwrap();
                    expect(&mut peer, b"\x05\x01\x00\x03\x0borigin.test\x02\x33").await;
                    peer.write_all(&[5, 4, 0, 1, 0, 0, 0, 0, 0, 0])
                        .await
                        .unwrap();
                });
                assert_eq!(
                    negotiate(&mut stream, &target, None).await,
                    Err(Error::Rejected(4))
                );
                server.await.unwrap();
            }

            #[tokio::test]
            async fn rejects_a_plaintext_origin_after_socks_connect() {
                let (stream, mut peer) = duplex(4096);
                let server = tokio::spawn(async move {
                    expect(&mut peer, &[5, 1, 0]).await;
                    peer.write_all(&[5, 0]).await.unwrap();
                    expect(&mut peer, b"\x05\x01\x00\x03\x0borigin.test\x02\x33").await;
                    peer.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                        .await
                        .unwrap();
                    assert_eq!(peer.read_u8().await.unwrap(), 22); // TLS handshake record.
                    peer.write_all(b"200 plaintext NNTP\r\n").await.unwrap();
                });
                let target = Origin::new("origin.test", 563).unwrap();
                assert!(matches!(
                    connect(stream, target, None, tls_config().unwrap()).await,
                    Err(Error::Tls)
                ));
                server.await.unwrap();
            }

            #[tokio::test]
            async fn https_connect_pins_the_address_and_requires_tls() {
                let (stream, mut peer) = duplex(4096);
                let server = tokio::spawn(async move {
                    expect(&mut peer, &[5, 1, 0]).await;
                    peer.write_all(&[5, 0]).await.unwrap();
                    expect(&mut peer, &[5, 1, 0, 1, 8, 8, 4, 4, 1, 187]).await;
                    peer.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                        .await
                        .unwrap();
                    assert_eq!(peer.read_u8().await.unwrap(), 22);
                    peer.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.unwrap();
                });
                let origin = Origin::for_tls("origin.test", 443).unwrap();
                assert!(matches!(
                    connect_https(stream, origin, "8.8.4.4".parse().unwrap(), None).await,
                    Err(Error::Tls)
                ));
                server.await.unwrap();
            }
        }
    }
}

#[cfg(target_arch = "wasm32")]
pub use tunnel::Tls13Cipher;
#[cfg(target_arch = "wasm32")]
pub(crate) use tunnel::{
    connect, connect_chacha, connect_https, secure, tls_config, tls_config_for, Origin,
};

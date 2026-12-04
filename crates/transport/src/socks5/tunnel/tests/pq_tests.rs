//! X25519MLKEM768 hybrid key exchange through the production TLS configs.

use super::*;

const POLICIES: [Option<Tls13Cipher>; 4] = [
    None,
    Some(Tls13Cipher::Any),
    Some(Tls13Cipher::AesGcm),
    Some(Tls13Cipher::ChaCha20),
];

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn every_policy_offers_hybrid_x25519mlkem768_first() {
    use rustls::NamedGroup::{secp256r1, secp384r1, X25519, X25519MLKEM768};
    for policy in POLICIES {
        let config = tls_config_for(policy).unwrap();
        let groups: Vec<_> = config
            .crypto_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect();
        assert_eq!(groups, [X25519MLKEM768, X25519, secp256r1, secp384r1]);
    }
}

mod handshake {
    use super::*;
    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::pki_types::{CertificateDer, UnixTime};
    use rustls::server::{ClientHello, ResolvesServerCert};
    use rustls::sign::{CertifiedKey, Signer, SigningKey};
    use rustls::{
        ClientConnection, DigitallySignedStruct, NamedGroup, ServerConnection, SignatureAlgorithm,
        SignatureScheme,
    };
    use std::io::{Read, Write};

    // Key exchange is real on both sides; authentication is stubbed
    // so the test needs no certificate or private key.
    #[derive(Debug)]
    struct AnyServer;

    impl ServerCertVerifier for AnyServer {
        fn verify_server_cert(
            &self,
            _: &CertificateDer<'_>,
            _: &[CertificateDer<'_>],
            _: &ServerName<'_>,
            _: &[u8],
            _: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            vec![SignatureScheme::ED25519]
        }
    }

    #[derive(Debug)]
    struct StubKey;

    impl SigningKey for StubKey {
        fn choose_scheme(&self, offered: &[SignatureScheme]) -> Option<Box<dyn Signer>> {
            offered
                .contains(&SignatureScheme::ED25519)
                .then(|| Box::new(StubKey) as Box<dyn Signer>)
        }

        fn algorithm(&self) -> SignatureAlgorithm {
            SignatureAlgorithm::ED25519
        }
    }

    impl Signer for StubKey {
        fn sign(&self, _: &[u8]) -> Result<Vec<u8>, rustls::Error> {
            Ok(vec![0; 64])
        }

        fn scheme(&self) -> SignatureScheme {
            SignatureScheme::ED25519
        }
    }

    #[derive(Debug)]
    struct StubCert;

    impl ResolvesServerCert for StubCert {
        fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
            Some(Arc::new(CertifiedKey::new(
                vec![CertificateDer::from(vec![0x30, 0])],
                Arc::new(StubKey),
            )))
        }
    }

    fn server(
        groups: &[NamedGroup],
        versions: &[&'static rustls::SupportedProtocolVersion],
    ) -> ServerConnection {
        let mut provider = rustls_rustcrypto::provider();
        let mut all = provider.kx_groups.clone();
        all.insert(0, crate::hybrid_kx::server::group());
        provider.kx_groups = all
            .into_iter()
            .filter(|group| groups.contains(&group.name()))
            .collect();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(versions)
            .unwrap()
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(StubCert));
        ServerConnection::new(Arc::new(config)).unwrap()
    }

    fn client(policy: Option<Tls13Cipher>) -> ClientConnection {
        let mut config = tls_config_for(policy).unwrap();
        config
            .dangerous()
            .set_certificate_verifier(Arc::new(AnyServer));
        let origin = Origin::new("news.example.net", 563).unwrap();
        ClientConnection::new(Arc::new(config), origin.name).unwrap()
    }

    fn pump(from: &mut impl DerefConn, to: &mut impl DerefConn) -> Vec<u8> {
        let mut bytes = Vec::new();
        while from.wants_write() {
            from.write_tls(&mut bytes).unwrap();
        }
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            to.read_tls(&mut rest).unwrap();
            to.process_new_packets().unwrap();
        }
        bytes
    }

    trait DerefConn: std::ops::DerefMut<Target = rustls::ConnectionCommon<Self::Data>> {
        type Data;
    }
    impl DerefConn for ClientConnection {
        type Data = rustls::client::ClientConnectionData;
    }
    impl DerefConn for ServerConnection {
        type Data = rustls::server::ServerConnectionData;
    }

    /// Runs the handshake and returns the first ClientHello flight,
    /// the number of client flights, and the negotiated group.
    fn handshake(
        policy: Option<Tls13Cipher>,
        mut server: ServerConnection,
    ) -> (Vec<u8>, usize, NamedGroup) {
        let mut client = client(policy);
        let hello = pump(&mut client, &mut server);
        let mut flights = 1;
        for _ in 0..8 {
            if !client.is_handshaking() && !server.is_handshaking() {
                break;
            }
            pump(&mut server, &mut client);
            if !pump(&mut client, &mut server).is_empty() {
                flights += 1;
            }
        }
        assert!(
            !client.is_handshaking() && !server.is_handshaking(),
            "handshake did not finish"
        );
        client.writer().write_all(b"ARTICLE").unwrap();
        pump(&mut client, &mut server);
        let mut read = [0; 7];
        server.reader().read_exact(&mut read).unwrap();
        assert_eq!(&read, b"ARTICLE");
        let group = client.negotiated_key_exchange_group().unwrap().name();
        assert_eq!(
            server.negotiated_key_exchange_group().unwrap().name(),
            group
        );
        (hello, flights, group)
    }

    fn u16_at(bytes: &[u8], at: usize) -> u16 {
        u16::from_be_bytes([bytes[at], bytes[at + 1]])
    }

    /// (group, key length) of each key_share entry, and supported_groups.
    fn client_hello_groups(record: &[u8]) -> (Vec<(u16, usize)>, Vec<u16>) {
        assert_eq!((record[0], record[5]), (22, 1), "ClientHello record");
        let mut at = 9 + 2 + 32;
        at += 1 + usize::from(record[at]);
        at += 2 + usize::from(u16_at(record, at));
        at += 1 + usize::from(record[at]);
        let end = at + 2 + usize::from(u16_at(record, at));
        at += 2;
        let (mut shares, mut groups) = (Vec::new(), Vec::new());
        while at < end {
            let (kind, len) = (u16_at(record, at), usize::from(u16_at(record, at + 2)));
            let body = &record[at + 4..at + 4 + len];
            match kind {
                0x000a => {
                    groups = body[2..].chunks(2).map(|g| u16_at(g, 0)).collect();
                }
                0x0033 => {
                    let mut entry = 2;
                    while entry < body.len() {
                        let share = usize::from(u16_at(body, entry + 2));
                        shares.push((u16_at(body, entry), share));
                        entry += 4 + share;
                    }
                }
                _ => {}
            }
            at += 4 + len;
        }
        (shares, groups)
    }

    const TLS13: &[&rustls::SupportedProtocolVersion] = &[&rustls::version::TLS13];

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn client_hello_carries_hybrid_and_classic_key_shares() {
        for policy in POLICIES {
            let pq_server = server(&[NamedGroup::X25519MLKEM768, NamedGroup::X25519], TLS13);
            let (hello, flights, group) = handshake(policy, pq_server);
            let (shares, groups) = client_hello_groups(&hello);
            assert_eq!(shares, [(0x11ec, 1184 + 32), (0x001d, 32)]);
            assert_eq!(groups[..2], [0x11ec, 0x001d]);
            assert_eq!((flights, group), (2, NamedGroup::X25519MLKEM768));
        }
    }

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn classic_only_servers_still_connect() {
        for policy in POLICIES {
            // The X25519 share is already in the first flight: no retry.
            let (_, flights, group) = handshake(policy, server(&[NamedGroup::X25519], TLS13));
            assert_eq!((flights, group), (2, NamedGroup::X25519));
            // A P-256-only server asks for a new share (HelloRetryRequest).
            let (_, flights, group) = handshake(policy, server(&[NamedGroup::secp256r1], TLS13));
            assert_eq!((flights, group), (3, NamedGroup::secp256r1));
        }
        // TLS 1.2 cannot carry the hybrid group; the default policy falls back.
        let tls12 = server(
            &[NamedGroup::X25519MLKEM768, NamedGroup::X25519],
            &[&rustls::version::TLS12],
        );
        assert_eq!(handshake(None, tls12).2, NamedGroup::X25519);
    }
}

/// Interop with an independent X25519MLKEM768 server (needs network):
/// `cargo test -p nzb-transport --lib -- --ignored interop`.
#[cfg(not(target_arch = "wasm32"))]
#[test]
#[ignore]
fn interop_negotiates_hybrid_with_a_public_pq_server() {
    use std::io::{Read, Write};
    let host = "cloudflare.com";
    let mut tcp = std::net::TcpStream::connect((host, 443)).unwrap();
    let origin = Origin::new(host, 443).unwrap();
    let mut client =
        rustls::ClientConnection::new(Arc::new(tls_config().unwrap()), origin.name).unwrap();
    let mut tls = rustls::Stream::new(&mut client, &mut tcp);
    tls.write_all(b"HEAD / HTTP/1.1\r\nHost: cloudflare.com\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut head = [0; 12];
    tls.read_exact(&mut head).unwrap();
    assert!(head.starts_with(b"HTTP/1.1 "));
    assert_eq!(
        client.negotiated_key_exchange_group().unwrap().name(),
        rustls::NamedGroup::X25519MLKEM768
    );
}

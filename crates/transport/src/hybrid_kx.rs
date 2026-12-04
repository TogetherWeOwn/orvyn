//! Hybrid post-quantum TLS 1.3 key exchange `X25519MLKEM768` (group 0x11EC).
//!
//! Client share: ML-KEM-768 encapsulation key (1184 bytes) || X25519 public key (32).
//! Server share: ML-KEM-768 ciphertext (1088 bytes) || X25519 public key (32).
//! Shared secret: ML-KEM shared key (32 bytes) || X25519 shared secret (32).
//!
//! The X25519 half reuses the provider's own X25519 group, so the size-capped
//! articles Wasm carries no second X25519 implementation.

use std::sync::OnceLock;

use getrandom::SysRng;
use ml_kem::{ml_kem_768::DecapsulationKey, Decapsulate, Generate, KeyExport};
use tokio_rustls::rustls::{
    crypto::{ActiveKeyExchange, CompletedKeyExchange, SharedSecret, SupportedKxGroup},
    Error, NamedGroup, PeerMisbehaved, ProtocolVersion,
};
use zeroize::Zeroizing;

const MLKEM_PUBLIC: usize = 1184;
const MLKEM_CIPHERTEXT: usize = 1088;
const X25519_LEN: usize = 32;

/// Puts X25519MLKEM768 first, built on the X25519 group already in `groups`.
/// The classic groups stay as fallback, and X25519 rides along as a second
/// key share, so classic-only servers need no HelloRetryRequest.
pub(crate) fn prepend(groups: &mut Vec<&'static dyn SupportedKxGroup>) {
    static HYBRID: OnceLock<X25519MlKem768> = OnceLock::new();
    if let Some(&classic) = groups.iter().find(|g| g.name() == NamedGroup::X25519) {
        groups.insert(0, HYBRID.get_or_init(|| X25519MlKem768 { classic }));
    }
}

#[derive(Debug)]
struct X25519MlKem768 {
    classic: &'static dyn SupportedKxGroup,
}

impl SupportedKxGroup for X25519MlKem768 {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        // An ML-KEM entropy failure becomes a TLS error. (The provider's own
        // X25519 start below still panics on one.)
        let decapsulation = DecapsulationKey::try_generate_from_rng(&mut SysRng)
            .map_err(|_| Error::FailedToGetRandomBytes)?;
        let classic = self.classic.start()?;
        let mut share = Vec::with_capacity(MLKEM_PUBLIC + X25519_LEN);
        share.extend_from_slice(&decapsulation.encapsulation_key().to_bytes());
        share.extend_from_slice(classic.pub_key());
        Ok(Box::new(Active {
            decapsulation,
            classic,
            share,
        }))
    }

    /// Client only. The default start-then-complete server path would be wrong
    /// for a KEM, so refuse it (tests carry a server role in `server`).
    fn start_and_complete(&self, _: &[u8]) -> Result<CompletedKeyExchange, Error> {
        Err(invalid_share())
    }

    fn name(&self) -> NamedGroup {
        NamedGroup::X25519MLKEM768
    }

    fn usable_for_version(&self, version: ProtocolVersion) -> bool {
        version == ProtocolVersion::TLSv1_3
    }
}

struct Active {
    decapsulation: DecapsulationKey,
    classic: Box<dyn ActiveKeyExchange>,
    share: Vec<u8>,
}

fn invalid_share() -> Error {
    PeerMisbehaved::InvalidKeyShare.into()
}

/// Rejects a small-order X25519 peer point, which yields an all-zero secret.
fn contributory(secret: SharedSecret) -> Result<SharedSecret, Error> {
    match secret.secret_bytes().iter().fold(0, |acc, byte| acc | byte) {
        0 => Err(invalid_share()),
        _ => Ok(secret),
    }
}

/// ML-KEM shared key first, then X25519 (draft-ietf-tls-ecdhe-mlkem).
fn combine(pq: &[u8], classic: &SharedSecret) -> SharedSecret {
    let mut secret = Vec::with_capacity(64);
    secret.extend_from_slice(pq);
    secret.extend_from_slice(classic.secret_bytes());
    SharedSecret::from(secret)
}

impl ActiveKeyExchange for Active {
    fn complete(self: Box<Self>, peer: &[u8]) -> Result<SharedSecret, Error> {
        if peer.len() != MLKEM_CIPHERTEXT + X25519_LEN {
            return Err(invalid_share());
        }
        let (ciphertext, classic_peer) = peer.split_at(MLKEM_CIPHERTEXT);
        let pq = Zeroizing::new(
            self.decapsulation
                .decapsulate_slice(ciphertext)
                .map_err(|_| invalid_share())?,
        );
        let classic = contributory(self.classic.complete(classic_peer)?)?;
        Ok(combine(&pq, &classic))
    }

    fn hybrid_component(&self) -> Option<(NamedGroup, &[u8])> {
        Some((NamedGroup::X25519, &self.share[MLKEM_PUBLIC..]))
    }

    fn complete_hybrid_component(self: Box<Self>, peer: &[u8]) -> Result<SharedSecret, Error> {
        contributory(self.classic.complete(peer)?)
    }

    fn pub_key(&self) -> &[u8] {
        &self.share
    }

    fn group(&self) -> NamedGroup {
        NamedGroup::X25519MLKEM768
    }
}

/// Server role for in-memory handshakes in tests.
#[cfg(test)]
pub(crate) mod server {
    use super::*;
    pub(crate) use getrandom::rand_core::UnwrapErr;
    pub(crate) use ml_kem::{ml_kem_768::EncapsulationKey, Encapsulate};

    /// The client group (X25519MLKEM768 first) over the provider's own groups.
    pub(crate) fn client() -> &'static dyn SupportedKxGroup {
        let mut groups = rustls_rustcrypto::provider().kx_groups;
        prepend(&mut groups);
        groups[0]
    }

    /// X25519MLKEM768 with a server role.
    pub(crate) fn group() -> &'static dyn SupportedKxGroup {
        static SERVER: OnceLock<Server> = OnceLock::new();
        SERVER.get_or_init(|| Server(client()))
    }

    #[derive(Debug)]
    struct Server(&'static dyn SupportedKxGroup);

    impl SupportedKxGroup for Server {
        fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
            self.0.start()
        }

        fn start_and_complete(&self, client_share: &[u8]) -> Result<CompletedKeyExchange, Error> {
            if client_share.len() != MLKEM_PUBLIC + X25519_LEN {
                return Err(invalid_share());
            }
            let (encapsulation, classic_peer) = client_share.split_at(MLKEM_PUBLIC);
            let encapsulation = encapsulation.try_into().map_err(|_| invalid_share())?;
            let encapsulation =
                EncapsulationKey::new(encapsulation).map_err(|_| invalid_share())?;
            let (ciphertext, pq) = encapsulation.encapsulate_with_rng(&mut UnwrapErr(SysRng));
            let x25519 = rustls_rustcrypto::provider().kx_groups[0];
            assert_eq!(x25519.name(), NamedGroup::X25519);
            let classic = x25519.start_and_complete(classic_peer)?;
            let classic_secret = contributory(classic.secret)?;
            let mut pub_key = Vec::with_capacity(MLKEM_CIPHERTEXT + X25519_LEN);
            pub_key.extend_from_slice(&ciphertext);
            pub_key.extend_from_slice(&classic.pub_key);
            Ok(CompletedKeyExchange {
                group: NamedGroup::X25519MLKEM768,
                pub_key,
                secret: combine(&pq, &classic_secret),
            })
        }

        fn name(&self) -> NamedGroup {
            NamedGroup::X25519MLKEM768
        }

        fn usable_for_version(&self, version: ProtocolVersion) -> bool {
            self.0.usable_for_version(version)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::server::{client, group};
    use super::*;

    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn client_and_server_agree_and_reject_bad_shares() {
        let hybrid = client();
        let kx = hybrid.start().unwrap();
        assert_eq!(kx.group(), NamedGroup::X25519MLKEM768);
        assert_eq!(kx.pub_key().len(), MLKEM_PUBLIC + X25519_LEN);
        let (component, classic) = kx.hybrid_component().unwrap();
        assert_eq!((component, classic.len()), (NamedGroup::X25519, X25519_LEN));
        let server = group().start_and_complete(kx.pub_key()).unwrap();
        assert_eq!(server.pub_key.len(), MLKEM_CIPHERTEXT + X25519_LEN);
        let secret = kx.complete(&server.pub_key).unwrap();
        assert_eq!(secret.secret_bytes().len(), 64);
        assert_eq!(secret.secret_bytes(), server.secret.secret_bytes());

        let short = hybrid.start().unwrap();
        assert!(short.complete(&server.pub_key[1..]).is_err());
        assert!(group().start_and_complete(&[0; 1215]).is_err());
        assert!(hybrid.start_and_complete(&[0; 1216]).is_err());
        // An all-zero (small-order) X25519 point never yields a shared secret.
        let mut zero = server.pub_key.clone();
        zero[MLKEM_CIPHERTEXT..].fill(0);
        assert!(hybrid.start().unwrap().complete(&zero).is_err());
        let kx = hybrid.start().unwrap();
        assert!(kx.complete_hybrid_component(&[0; 32]).is_err());
        assert!(!hybrid.usable_for_version(ProtocolVersion::TLSv1_2));
        // One shared instance, however often configs are built.
        assert!(std::ptr::addr_eq(hybrid, client()));
    }

    /// Built without `combine`: catches the two halves being swapped.
    #[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
    #[cfg_attr(not(target_arch = "wasm32"), test)]
    fn secret_is_mlkem_then_x25519() {
        use super::server::{Encapsulate, EncapsulationKey, UnwrapErr};
        let kx = client().start().unwrap();
        let share = kx.pub_key().to_vec();
        let encapsulation =
            EncapsulationKey::new(share[..MLKEM_PUBLIC].try_into().unwrap()).unwrap();
        let (ciphertext, pq) = encapsulation.encapsulate_with_rng(&mut UnwrapErr(SysRng));
        let x25519 = rustls_rustcrypto::provider().kx_groups[0];
        assert_eq!(x25519.name(), NamedGroup::X25519);
        let classic = x25519.start_and_complete(&share[MLKEM_PUBLIC..]).unwrap();
        let mut server_share = ciphertext.to_vec();
        server_share.extend_from_slice(&classic.pub_key);
        let mut expected = pq.to_vec();
        expected.extend_from_slice(classic.secret.secret_bytes());
        assert_eq!(kx.complete(&server_share).unwrap().secret_bytes(), expected);
    }

    /// Client key-exchange time per handshake on wasm32 (V8, like workerd).
    /// Excludes the ~1.2 KB larger ClientHello and connection setup, which a
    /// new connection also pays; established connections pay nothing extra.
    /// Run:
    /// `cargo test --release -p nzb-transport --lib --target wasm32-unknown-unknown -- --include-ignored kx_cpu --nocapture`.
    #[cfg(target_arch = "wasm32")]
    #[wasm_bindgen_test::wasm_bindgen_test]
    #[ignore]
    fn kx_cpu_per_handshake() {
        use worker::js_sys::Date;
        const ROUNDS: u32 = 1000;
        let classic: &dyn SupportedKxGroup = rustls_rustcrypto::provider().kx_groups[0];
        let groups: [(&str, &dyn SupportedKxGroup); 2] =
            [("X25519MLKEM768", group()), ("X25519", classic)];
        for (name, group) in groups {
            let server = group
                .start_and_complete(group.start().unwrap().pub_key())
                .unwrap();
            let started = Date::now();
            for _ in 0..ROUNDS {
                let client = group.start().unwrap();
                // Peer shares are valid but unrelated, so only the cost counts.
                let _ = client.complete(&server.pub_key);
            }
            let per = (Date::now() - started) * 1000.0 / f64::from(ROUNDS);
            wasm_bindgen_test::console_log!("{name}: {per:.0} us client CPU per handshake");
        }
    }
}

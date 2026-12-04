//! NNTP framing, yEnc decoding, and TLS connections for Cloudflare Workers.

pub mod nntp;
pub mod yenc;

#[cfg(all(feature = "socks5", any(target_arch = "wasm32", test)))]
mod hybrid_kx;
#[cfg(feature = "socks5")]
mod socks5;

#[cfg(target_arch = "wasm32")]
pub mod workers;

#[cfg(feature = "socks5")]
pub use socks5::{Error as Socks5Error, ProxyCredentials};

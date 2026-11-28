//! NNTP framing, yEnc decoding, and TLS connections for Cloudflare Workers.

pub mod nntp;
pub mod yenc;

#[cfg(feature = "socks5")]
mod socks5;

#[cfg(target_arch = "wasm32")]
pub mod workers;

#[cfg(feature = "socks5")]
pub use socks5::{Error as Socks5Error, ProxyCredentials};

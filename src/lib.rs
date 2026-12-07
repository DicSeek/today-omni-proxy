pub mod bridge;
pub mod config;
pub mod diagnostics;
pub mod security;
pub mod server;
pub mod today;

#[allow(deprecated)]
pub fn init_crypto_provider() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

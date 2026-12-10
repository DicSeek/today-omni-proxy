//! Transport-level fingerprint: the TLS parameter set and the HTTP/2 frame shape.
//!
//! What a middlebox (or an upstream risk engine) sees before any header arrives is
//! the ClientHello and the HTTP/2 SETTINGS frame. Both are deterministic per client
//! library, so a fleet of processes running the default rustls profile is visible as
//! one client with N accounts, no matter how carefully the HTTP headers vary.
//!
//! rustls cannot reproduce a browser ClientHello byte-for-byte (extension order,
//! GREASE, ECH and session-ticket shape are not exposed), so this module does the
//! honest subset: it reorders the TLS 1.3 cipher suites and key-exchange groups into
//! the per-family orders browsers actually use and restricts the protocol version
//! set. The result is a client that differs from the shipped default and differs
//! between identities, which is what the layer needs; it is not claimed to be a
//! byte-identical Chrome.
//!
//! HTTP/2 SETTINGS tuning is declared in the configuration but holds no power here:
//! this reqwest build carries no HTTP/2 stack, so the client cannot emit a SETTINGS
//! frame at all. The ALPN list is filtered to match, because advertising "h2" from a
//! client that then writes an HTTP/1.1 preface is a louder tell than never offering
//! HTTP/2 in the first place.

use std::sync::Arc;

use anyhow::{Result, anyhow};
use sha2::{Digest, Sha256};

/// Cipher-suite ordering families. Only the order changes, never the supported set,
/// so every profile still interoperates with the same servers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CipherProfile {
    Chrome,
    Firefox,
}

impl CipherProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Chrome => "chrome",
            Self::Firefox => "firefox",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "chrome" | "chromium" => Some(Self::Chrome),
            "firefox" | "ff" => Some(Self::Firefox),
            _ => None,
        }
    }
}

/// Key-exchange preference. X25519First matches Chrome and Firefox on modern hosts;
/// P256First is the profile older or FIPS-bound clients emit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KxProfile {
    X25519First,
    P256First,
}

impl KxProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::X25519First => "x25519",
            Self::P256First => "p256",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "x25519" => Some(Self::X25519First),
            "p256" | "secp256r1" => Some(Self::P256First),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct WireConfig {
    pub enabled: bool,
    /// Restrict the protocol set to TLS 1.3.
    pub tls13_only: bool,
    /// ALPN protocols in preference order.
    pub alpn: Vec<String>,
    pub cipher_profile: CipherProfile,
    pub kx_profile: KxProfile,
    /// HTTP/2 stream window. Inert without an HTTP/2 stack; kept in the digest so the
    /// declared profile is honest about what was asked for.
    pub h2_initial_window: Option<u32>,
    pub h2_connection_window: Option<u32>,
    pub h2_max_frame_size: Option<u32>,
    pub h2_adaptive_window: Option<bool>,
}

/// Whether the client can carry HTTP/2 at all.
///
/// reqwest gates its whole HTTP/2 path (and the window and frame setters) behind its
/// own http2 feature, which this crate leaves off: the h2 crate is not vendored for
/// the offline build. Flip this constant together with that feature, never alone.
const CLIENT_SPEAKS_H2: bool = false;

impl Default for WireConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            tls13_only: false,
            alpn: vec!["http/1.1".to_owned()],
            cipher_profile: CipherProfile::Chrome,
            kx_profile: KxProfile::X25519First,
            h2_initial_window: None,
            h2_connection_window: None,
            h2_max_frame_size: None,
            h2_adaptive_window: None,
        }
    }
}

impl WireConfig {
    pub fn off() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    /// Parses "h2,http/1.1". An empty or malformed value keeps the default so a typo
    /// cannot silently drop ALPN entirely, which would be a fingerprint of its own.
    /// Entries the client cannot speak are dropped by effective_alpn.
    pub fn parse_alpn(value: &str) -> Vec<String> {
        let parsed: Vec<String> = value
            .split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
            .map(|item| item.to_ascii_lowercase())
            .collect();
        if parsed.is_empty() {
            return Self::default().alpn;
        }
        parsed
    }

    /// ALPN as it will actually be offered on the wire.
    pub fn effective_alpn(&self) -> Vec<String> {
        let mut list: Vec<String> = self
            .alpn
            .iter()
            .map(|protocol| protocol.to_ascii_lowercase())
            .filter(|protocol| CLIENT_SPEAKS_H2 || protocol != "h2")
            .collect();
        if list.is_empty() {
            list.push("http/1.1".to_owned());
        }
        list
    }
}

/// Stable digest of the wire profile, so the startup summary and the tests can name
/// the shape without dumping every knob.
pub fn digest(cfg: &WireConfig) -> String {
    let canonical = format!(
        "wire|enabled={}|tls13_only={}|alpn={}|cipher={}|kx={}|h2=({:?},{:?},{:?},{:?})",
        cfg.enabled,
        cfg.tls13_only,
        cfg.effective_alpn().join(","),
        cfg.cipher_profile.as_str(),
        cfg.kx_profile.as_str(),
        cfg.h2_initial_window,
        cfg.h2_connection_window,
        cfg.h2_max_frame_size,
        cfg.h2_adaptive_window,
    );
    hex::encode(&Sha256::digest(canonical.as_bytes())[..12])
}

fn cipher_suites(profile: CipherProfile, roll: u64) -> Vec<rustls::SupportedCipherSuite> {
    use rustls::crypto::ring::cipher_suite::{
        TLS13_AES_128_GCM_SHA256, TLS13_AES_256_GCM_SHA384, TLS13_CHACHA20_POLY1305_SHA256,
    };
    let mut order = match profile {
        CipherProfile::Chrome => vec![
            TLS13_AES_128_GCM_SHA256,
            TLS13_AES_256_GCM_SHA384,
            TLS13_CHACHA20_POLY1305_SHA256,
        ],
        CipherProfile::Firefox => vec![
            TLS13_AES_128_GCM_SHA256,
            TLS13_CHACHA20_POLY1305_SHA256,
            TLS13_AES_256_GCM_SHA384,
        ],
    };
    // Half of the identities swap the top two suites: same set, different order, which
    // is what a JA3-style hash records.
    if roll % 2 == 1 {
        order.swap(0, 1);
    }
    order
}

fn kx_groups(profile: KxProfile) -> Vec<&'static dyn rustls::crypto::SupportedKxGroup> {
    use rustls::crypto::ring::kx_group::{SECP256R1, SECP384R1, X25519};
    match profile {
        KxProfile::X25519First => vec![X25519, SECP256R1, SECP384R1],
        KxProfile::P256First => vec![SECP256R1, X25519, SECP384R1],
    }
}

fn roots() -> rustls::RootCertStore {
    let mut store = rustls::RootCertStore::empty();
    store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    store
}

/// Builds the TLS client configuration for one identity.
///
/// The ring provider is spread in for its signature algorithms, key provider and
/// randomness; only the suite order and the group order are overridden. Its own
/// default provider is marked deprecated for lacking post-quantum groups, which does
/// not apply here: the profiles model the two browser families, and neither rustls
/// 0.23 nor the wire can be made to look like a current Chrome anyway.
#[allow(deprecated)]
pub fn build_tls(cfg: &WireConfig, roll: u64) -> Result<rustls::ClientConfig> {
    let mut suites = cipher_suites(cfg.cipher_profile, roll);
    if !cfg.tls13_only {
        // Offering TLS 1.2 without naming a 1.2 suite is itself a tell, so the ordered
        // trio stays the prefix and the provider's 1.2 suites follow it in its own order.
        suites.extend(
            rustls::crypto::ring::default_provider()
                .cipher_suites
                .into_iter()
                .filter(|suite| suite.version() != &rustls::version::TLS13),
        );
    }
    let provider = rustls::crypto::CryptoProvider {
        cipher_suites: suites,
        kx_groups: kx_groups(cfg.kx_profile),
        ..rustls::crypto::ring::default_provider()
    };
    let versions: &[&'static rustls::SupportedProtocolVersion] = if cfg.tls13_only {
        &[&rustls::version::TLS13]
    } else {
        &[&rustls::version::TLS13, &rustls::version::TLS12]
    };
    let mut client = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)
        .map_err(|error| anyhow!("cannot select the TLS protocol versions: {error}"))?
        .with_root_certificates(roots())
        .with_no_client_auth();
    client.alpn_protocols = cfg
        .effective_alpn()
        .iter()
        .map(|protocol| protocol.as_bytes().to_vec())
        .collect();
    Ok(client)
}

/// Applies the TLS profile to a reqwest client builder.
///
/// reqwest exposes no minimum-version setter on this release, so the TLS side must
/// arrive preconfigured; that also keeps the negotiated suite order under our control.
pub fn apply(
    cfg: &WireConfig,
    mut builder: reqwest::ClientBuilder,
    roll: u64,
) -> Result<reqwest::ClientBuilder> {
    if !cfg.enabled {
        return Ok(builder);
    }
    builder = builder.use_preconfigured_tls(build_tls(cfg, roll)?);
    Ok(builder)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profiles_are_parseable_and_stable() {
        assert_eq!(
            CipherProfile::parse("FireFox"),
            Some(CipherProfile::Firefox)
        );
        assert_eq!(
            CipherProfile::parse("chromium"),
            Some(CipherProfile::Chrome)
        );
        assert_eq!(KxProfile::parse("P256"), Some(KxProfile::P256First));
        assert_eq!(KxProfile::parse("nonsense"), None);
    }

    #[test]
    fn alpn_defaults_when_the_override_is_empty() {
        assert_eq!(WireConfig::parse_alpn(""), vec!["http/1.1"]);
        assert_eq!(WireConfig::parse_alpn("H2"), vec!["h2"]);
        assert_eq!(
            WireConfig::parse_alpn("h2, http/1.1"),
            vec!["h2", "http/1.1"]
        );

        // A declared h2 ALPN this build cannot speak would be a lie the server can see.
        let cfg = WireConfig {
            alpn: vec!["h2".to_owned(), "http/1.1".to_owned()],
            ..WireConfig::default()
        };
        assert_eq!(cfg.effective_alpn(), vec!["http/1.1"]);
    }

    #[test]
    fn digests_track_the_profile() {
        let cfg = WireConfig::default();
        assert_eq!(digest(&cfg), digest(&cfg));
        assert_ne!(digest(&cfg), digest(&WireConfig::off()));
    }

    #[test]
    fn tls_handshake_shapes_differ_between_profiles() {
        let chrome = build_tls(&WireConfig::default(), 0).unwrap();
        let firefox_profile = WireConfig {
            cipher_profile: CipherProfile::Firefox,
            kx_profile: KxProfile::P256First,
            ..WireConfig::default()
        };
        let firefox = build_tls(&firefox_profile, 0).unwrap();
        assert!(!chrome.alpn_protocols.is_empty());
        assert_eq!(chrome.alpn_protocols, firefox.alpn_protocols);
        assert_ne!(
            crypto_order(&chrome),
            crypto_order(&firefox),
            "profile variants must reorder suites and groups"
        );
    }

    fn crypto_order(cfg: &rustls::ClientConfig) -> String {
        cfg.crypto_provider()
            .cipher_suites
            .iter()
            .map(|suite| format!("{:?}", suite.suite()))
            .collect::<Vec<_>>()
            .join(",")
    }

    #[test]
    fn roll_swaps_the_top_two_suites() {
        let even = build_tls(&WireConfig::default(), 0).unwrap();
        let odd = build_tls(&WireConfig::default(), 1).unwrap();
        assert_ne!(crypto_order(&even), crypto_order(&odd));
    }

    #[test]
    fn applying_is_a_no_op_when_disabled() {
        let builder = reqwest::Client::builder();
        assert!(apply(&WireConfig::off(), builder, 0).is_ok());
    }

    /// One ClientHello exactly as rustls writes it, with no socket in the way.
    fn client_hello(cfg: &WireConfig, roll: u64) -> Vec<u8> {
        let config = Arc::new(build_tls(cfg, roll).expect("tls profile"));
        let name = "example.test".try_into().expect("server name");
        let mut connection = rustls::ClientConnection::new(config, name).expect("client hello");
        let mut out = Vec::new();
        connection.write_tls(&mut out).expect("write client hello");
        assert!(!out.is_empty(), "rustls wrote no ClientHello");
        out
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Hello {
        ciphers: Vec<u16>,
        extensions: Vec<u16>,
        groups: Vec<u16>,
        versions: Vec<u16>,
        alpn: Vec<String>,
    }

    impl Hello {
        /// The JA3 string a passive observer builds from this hello: version, suites,
        /// extensions, groups, point formats. It is the transport analogue of the HTTP
        /// header fingerprint, and the reason two processes must not share one profile.
        fn ja3(&self) -> String {
            let stream = |values: &[u16]| {
                values
                    .iter()
                    .map(u16::to_string)
                    .collect::<Vec<_>>()
                    .join("-")
            };
            format!(
                "771,{},{},{},0",
                stream(&self.ciphers),
                stream(&self.extensions),
                stream(&self.groups)
            )
        }
    }

    fn be16(bytes: &[u8], at: usize) -> u16 {
        u16::from_be_bytes([bytes[at], bytes[at + 1]])
    }

    fn stream16(bytes: &[u8]) -> Vec<u16> {
        bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u16::from_be_bytes(*pair))
            .collect()
    }

    fn parse_hello(record: &[u8]) -> Hello {
        assert_eq!(record[0], 22, "not a TLS handshake record");
        let handshake = &record[5..];
        assert_eq!(handshake[0], 1, "not a ClientHello");
        let body = &handshake[4..];
        // legacy_version(2) random(32) session_id
        let mut at = 34;
        let session = body[at] as usize;
        at += 1 + session;
        let suites = be16(body, at) as usize;
        at += 2;
        let ciphers = stream16(&body[at..at + suites]);
        at += suites;
        let compression = body[at] as usize;
        at += 1 + compression;
        let extensions_len = be16(body, at) as usize;
        at += 2;
        let end = at + extensions_len;
        let mut extensions = Vec::new();
        let mut groups = Vec::new();
        let mut versions = Vec::new();
        let mut alpn = Vec::new();
        while at + 4 <= end {
            let kind = be16(body, at);
            let len = be16(body, at + 2) as usize;
            let data = &body[at + 4..at + 4 + len];
            extensions.push(kind);
            match kind {
                10 => groups = stream16(&data[2..]),
                16 => {
                    // The payload opens with its own two-byte list length.
                    let mut cursor = 2;
                    while cursor < data.len() {
                        let length = data[cursor] as usize;
                        let text = &data[cursor + 1..cursor + 1 + length];
                        alpn.push(String::from_utf8(text.to_vec()).expect("alpn text"));
                        cursor += 1 + length;
                    }
                }
                43 => versions = stream16(&data[1..]),
                _ => {}
            }
            at += 4 + len;
        }
        Hello {
            ciphers,
            extensions,
            groups,
            versions,
            alpn,
        }
    }

    #[test]
    fn the_offered_client_hello_carries_the_profile() {
        let chrome = parse_hello(&client_hello(&WireConfig::default(), 0));
        assert_eq!(&chrome.ciphers[..3], &[0x1301, 0x1302, 0x1303]);
        assert_eq!(chrome.groups.first(), Some(&0x001d));
        assert!(chrome.versions.contains(&0x0304));
        assert!(chrome.versions.contains(&0x0303));
        // This build carries no HTTP/2 stack, so offering h2 would be a visible lie.
        assert_eq!(chrome.alpn, vec!["http/1.1".to_owned()]);

        let firefox_profile = WireConfig {
            cipher_profile: CipherProfile::Firefox,
            kx_profile: KxProfile::P256First,
            ..WireConfig::default()
        };
        let firefox = parse_hello(&client_hello(&firefox_profile, 0));
        assert_eq!(&firefox.ciphers[..3], &[0x1301, 0x1303, 0x1302]);
        assert_eq!(firefox.groups.first(), Some(&0x0017));
        assert_ne!(chrome.ja3(), firefox.ja3());

        // Two identities of one family still never share a JA3.
        let rolled = parse_hello(&client_hello(&WireConfig::default(), 1));
        assert_eq!(&rolled.ciphers[..3], &[0x1302, 0x1301, 0x1303]);
        assert_ne!(chrome.ja3(), rolled.ja3());

        // A 1.3-only profile drops 1.2 from the offer entirely.
        let strict = parse_hello(&client_hello(
            &WireConfig {
                tls13_only: true,
                ..WireConfig::default()
            },
            0,
        ));
        assert_eq!(strict.versions, vec![0x0304]);
        assert!(
            strict
                .ciphers
                .iter()
                .all(|suite| (0x1301..=0x1303).contains(suite))
        );
    }
}

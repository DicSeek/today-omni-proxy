//! Deterministic device personas.
//!
//! A persona is the *stable* half of the identity an upstream sees: the machine
//! id, the human-facing device name and the tempo at which the "person" types.
//! It is derived from a seed (account + slot) and never re-derived differently
//! across restarts, so a device that was registered once keeps answering with
//! the same identity forever.
//!
//! Deliberately *not* part of the persona: OS family, client version, locale and
//! timezone. Those must agree with the process configuration and the egress
//! location, so they come from [`crate::today::stealth::StealthConfig`] instead.
//! Mixing per-device OS with a per-process client type is the single most common
//! self-inflicted fingerprint mismatch.

use std::fmt;

use sha2::{Digest, Sha256};

/// Client OS family as the upstream spells it (`windows`, `macos`, `linux`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ClientOs {
    Windows,
    MacOs,
    Linux,
}

impl ClientOs {
    pub fn from_host() -> Self {
        match std::env::consts::OS {
            "macos" => Self::MacOs,
            "linux" => Self::Linux,
            _ => Self::Windows,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "windows" | "win" => Some(Self::Windows),
            "macos" | "mac" | "darwin" | "osx" => Some(Self::MacOs),
            "linux" => Some(Self::Linux),
            _ => None,
        }
    }

    /// Must stay identical to `std::env::consts::OS` for the host platform: the
    /// upstream registration contract compares `clientPlatform` with the OS
    /// string and the connector suffix with `{os}-connector`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Windows => "windows",
            Self::MacOs => "macos",
            Self::Linux => "linux",
        }
    }

    pub fn client_type(self) -> String {
        format!("{}-connector", self.as_str())
    }

    pub fn arch(self) -> &'static str {
        match self {
            Self::Windows => "x86_64",
            Self::MacOs => "aarch64",
            Self::Linux => "x86_64",
        }
    }

    pub fn ua_platform(self) -> &'static str {
        match self {
            Self::Windows => "Windows NT 10.0; Win64; x64",
            Self::MacOs => "Macintosh; Intel Mac OS X 10_15_7",
            Self::Linux => "X11; Linux x86_64",
        }
    }
}

impl fmt::Display for ClientOs {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Ordering strategy for the request headers a persona emits.
///
/// Header *order* is part of the HTTP/2 fingerprint. Three plausible orderings
/// are enough to break fleet-wide uniformity without inventing an order that no
/// real client would produce.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderOrder {
    /// Browser/Electron style: content negotiation first, auth last.
    Electron,
    /// Native connector style: protocol fields first.
    Native,
    /// Minimal style: only what the contract requires.
    Minimal,
}

impl HeaderOrder {
    fn from_roll(roll: u64) -> Self {
        match roll % 3 {
            0 => Self::Electron,
            1 => Self::Native,
            _ => Self::Minimal,
        }
    }
}

/// Whether the `Accept` header looks like a browser fetch or a strict API client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcceptStyle {
    Strict,
    Loose,
}

/// User-agent family. Only used to keep the UA coherent with the rest of the
/// profile; the operator can always pin an exact captured value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UaFamily {
    Electron,
    Native,
}

/// Human pacing parameters derived from the persona seed.
#[derive(Clone, Copy, Debug)]
pub struct Tempo {
    /// Characters per second while "typing" a request body.
    pub typing_cps: f64,
    /// Baseline think time before a request is released, in milliseconds.
    pub think_ms: u32,
    /// Multiplier applied to long payloads (people do not type linearly).
    pub burst: f64,
}

#[derive(Clone, Debug)]
pub struct DevicePersona {
    /// 32 lowercase hex characters, stable for `(account, slot)`.
    pub machine_id: String,
    /// Human-facing name reported at registration.
    pub device_name: String,
    pub hostname: String,
    pub header_order: HeaderOrder,
    pub accept: AcceptStyle,
    pub ua_family: UaFamily,
    pub tempo: Tempo,
    pub chrome_major: u16,
    pub electron_major: u16,
    /// Client build stamp. Native connectors report one, and it is the only field that
    /// can separate two slots whose native user agent would otherwise be identical: a
    /// UA carrying no per-device variation makes every such slot one fingerprint.
    pub build: u32,
}

impl DevicePersona {
    pub fn name_suffix(&self) -> &str {
        let start = self.machine_id.len().saturating_sub(12);
        &self.machine_id[start..]
    }

    pub fn user_agent(&self, os: ClientOs, app_version: &str) -> String {
        match self.ua_family {
            UaFamily::Electron => format!(
                "Mozilla/5.0 ({}) AppleWebKit/537.36 (KHTML, like Gecko) Today/{app_version} \
                 Chrome/{} Electron/{} Safari/537.36",
                os.ua_platform(),
                self.chrome_major,
                self.electron_major
            ),
            UaFamily::Native => format!(
                "TodayConnector/{app_version} (build {}; {}; {})",
                self.build,
                os.as_str(),
                os.arch()
            ),
        }
    }
}

/// SplitMix64: tiny deterministic PRNG. The layer must not depend on `rand`
/// (reproducible tests, frozen identities across runs).
#[derive(Clone, Debug)]
pub(crate) struct SplitMix64(u64);

impl SplitMix64 {
    pub(crate) fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub(crate) fn below(&mut self, upper: u64) -> u64 {
        if upper == 0 {
            return 0;
        }
        self.next_u64() % upper
    }

    pub(crate) fn unit(&mut self) -> f64 {
        // 53 significant bits, as f64 has.
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    pub(crate) fn range(&mut self, low: f64, high: f64) -> f64 {
        low + (high - low) * self.unit()
    }
}

pub(crate) fn seed_of(key: &str) -> [u8; 32] {
    let digest = Sha256::digest(key.as_bytes());
    let mut seed = [0u8; 32];
    seed.copy_from_slice(&digest);
    seed
}

fn seed_u64(seed: &[u8; 32]) -> u64 {
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&seed[..8]);
    u64::from_le_bytes(bytes)
}

const NAME_ALPHABET: &[u8] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

fn machine_id(seed: &[u8; 32]) -> String {
    let mut rng = SplitMix64::new(seed_u64(seed) ^ 0x6D61_6368_696E_655F);
    let mut out = String::with_capacity(32);
    for _ in 0..4 {
        out.push_str(&format!("{:08x}", rng.next_u64() as u32));
    }
    out
}

fn hostname(os: ClientOs, rng: &mut SplitMix64) -> String {
    let suffix: String = (0..7)
        .map(|_| NAME_ALPHABET[rng.below(NAME_ALPHABET.len() as u64) as usize] as char)
        .collect();
    match os {
        ClientOs::Windows => format!("DESKTOP-{suffix}"),
        ClientOs::MacOs => format!("MacBook-Pro-{}", &suffix[..4]),
        ClientOs::Linux => format!("workspace-{}", suffix.to_lowercase()),
    }
}

/// Builds the persona for a stable key. The same key always yields the same
/// persona; different keys diverge on machine id, name, ordering and tempo.
pub fn persona_for(key: &str, os: ClientOs) -> DevicePersona {
    let seed = seed_of(key);
    let mut rng = SplitMix64::new(seed_u64(&seed) ^ 0x7065_7273_6F6E_6100);
    let machine_id = machine_id(&seed);
    let hostname = hostname(os, &mut rng);
    let order = HeaderOrder::from_roll(rng.below(3));
    let accept = if rng.below(2) == 0 {
        AcceptStyle::Strict
    } else {
        AcceptStyle::Loose
    };
    let ua_family = if rng.below(10) < 8 {
        UaFamily::Electron
    } else {
        UaFamily::Native
    };
    let tempo = Tempo {
        // 2.4 - 4.6 chars/s: a fast human, never a machine.
        typing_cps: rng.range(2.4, 4.6),
        think_ms: rng.range(280.0, 900.0) as u32,
        burst: rng.range(1.0, 1.9),
    };
    DevicePersona {
        device_name: format!("{hostname} · Workspace Connector"),
        hostname,
        machine_id,
        header_order: order,
        accept,
        ua_family,
        tempo,
        chrome_major: rng.below(9) as u16 + 128,
        electron_major: rng.below(4) as u16 + 31,
        build: rng.below(9000) as u32 + 1000,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persona_is_stable_for_a_key() {
        let first = persona_for("account:0", ClientOs::Windows);
        let second = persona_for("account:0", ClientOs::Windows);
        assert_eq!(first.machine_id, second.machine_id);
        assert_eq!(first.device_name, second.device_name);
        assert_eq!(first.header_order, second.header_order);
        assert_eq!(first.chrome_major, second.chrome_major);
    }

    #[test]
    fn personas_differ_across_slots() {
        let slots: Vec<_> = (0..8)
            .map(|slot| persona_for(&format!("account:{slot}"), ClientOs::Windows))
            .collect();
        let unique: std::collections::HashSet<_> = slots
            .iter()
            .map(|persona| persona.machine_id.clone())
            .collect();
        assert_eq!(unique.len(), slots.len());
    }

    #[test]
    fn machine_id_shape_is_plausible() {
        let persona = persona_for("shape", ClientOs::Windows);
        assert_eq!(persona.machine_id.len(), 32);
        assert!(persona.machine_id.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(persona.name_suffix().len(), 12);
        assert!(persona.machine_id.ends_with(persona.name_suffix()));
        assert!(
            persona.hostname.starts_with("DESKTOP-"),
            "{}",
            persona.hostname
        );
        assert!(persona.device_name.contains(&persona.hostname));
    }

    #[test]
    fn user_agent_matches_version_and_platform() {
        let persona = persona_for("ua", ClientOs::Windows);
        let ua = persona.user_agent(ClientOs::Windows, "2.0.0");
        assert!(ua.contains("Today/2.0.0"));
        assert!(ua.contains("Windows NT 10.0"));
        assert!(!ua.contains("gateway"));
        if ua.contains("TodayConnector") {
            assert!(ua.contains(&persona.build.to_string()), "{ua}");
        }
    }

    #[test]
    fn native_user_agents_differ_between_slots() {
        let mut seen = std::collections::HashSet::new();
        for slot in 0..16 {
            let persona = persona_for(&format!("native:{slot}"), ClientOs::Windows);
            if persona.ua_family == UaFamily::Native {
                assert!(
                    seen.insert(persona.user_agent(ClientOs::Windows, "2.0.0")),
                    "two native slots share a user agent"
                );
            }
        }
    }

    #[test]
    fn tempo_stays_human() {
        for slot in 0..64 {
            let tempo = persona_for(&format!("tempo:{slot}"), ClientOs::Linux).tempo;
            assert!((2.4..=4.6).contains(&tempo.typing_cps));
            assert!((280..=900).contains(&tempo.think_ms));
        }
    }
}

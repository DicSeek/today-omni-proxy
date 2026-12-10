//! The stealth layer: one coherent local client identity per account slot.
//!
//! Four pieces cooperate and each is useful on its own, but the invariants only hold
//! when they agree:
//!
//! * persona: who this device is (machine id, name, user-agent family, header shape,
//!   typing tempo). Derived from an (account, slot) key so it survives restarts.
//! * headers: what the request looks like on the wire, in a per-persona order.
//! * rhythm: when the request leaves, jittered so it never looks metronomic.
//! * sentinel: what to do when the upstream pushes back, which is nothing at all.
//! * wire: shape of the TLS ClientHello and the HTTP/2 settings frame.
//!
//! The layer is process-global (see global) and read-mostly: every sub-behaviour is
//! disabled by its own switch so an operator can roll one axis back without touching
//! the others.

pub mod headers;
pub mod persona;
pub mod rhythm;
pub mod sentinel;
pub mod wire;

use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

use reqwest::header::{HeaderMap, HeaderValue, InvalidHeaderValue};

use crate::config::GatewayConfig;

use super::constants::CLIENT_CAPABILITIES;

pub use headers::fingerprint;
pub use persona::{ClientOs, DevicePersona};
pub use sentinel::{Decision, Posture, SentinelConfig, Signal};

const ENV_ENABLED: &str = "STEALTH_ENABLED";
const ENV_OS: &str = "STEALTH_OS";
const ENV_LOCALE: &str = "STEALTH_LOCALE";
const ENV_TZ: &str = "STEALTH_TZ";
const ENV_SEED: &str = "STEALTH_SEED";
const ENV_UA: &str = "STEALTH_UA";
const ENV_PACE: &str = "STEALTH_PACE";
const ENV_STICKY_MIN: &str = "STEALTH_STICKY_MIN";
const ENV_SENTINEL: &str = "STEALTH_SENTINEL";
const ENV_TLS13_ONLY: &str = "STEALTH_TLS13_ONLY";
const ENV_WIRE: &str = "STEALTH_WIRE";
const ENV_ALPN: &str = "STEALTH_ALPN";

#[derive(Clone, Debug)]
pub struct StealthConfig {
    pub enabled: bool,
    /// Process OS axis. Fixed for the process: one process is one machine.
    pub os: ClientOs,
    /// Client version the process claims on every surface.
    pub app_version: String,
    pub locale: String,
    pub timezone: String,
    /// Deployment salt. Zero keeps the shipped, reproducible identities.
    pub seed: u64,
    pub user_agent: Option<String>,
    pub rhythm: rhythm::RhythmConfig,
    pub sentinel: SentinelConfig,
    pub wire: wire::WireConfig,
}

impl Default for StealthConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            os: ClientOs::from_host(),
            app_version: GatewayConfig::default().app_version,
            locale: "zh-CN".to_owned(),
            timezone: "Asia/Shanghai".to_owned(),
            seed: 0,
            user_agent: None,
            rhythm: rhythm::RhythmConfig::default(),
            sentinel: SentinelConfig::default(),
            wire: wire::WireConfig::default(),
        }
    }
}

impl StealthConfig {
    /// Reads the STEALTH_* family. Deliberately not part of the gateway file config:
    /// these knobs must not be persisted next to account cookies.
    pub fn from_env() -> Self {
        let mut config = Self::default();
        if let Some(value) = env_flag(ENV_ENABLED) {
            config.enabled = value;
        }
        if let Some(value) = env_text(ENV_OS).and_then(|text| ClientOs::parse(&text)) {
            config.os = value;
        }
        if let Some(value) = env_text(ENV_LOCALE) {
            config.locale = value;
        }
        if let Some(value) = env_text(ENV_TZ) {
            config.timezone = value;
        }
        if let Some(value) = env_number(ENV_SEED) {
            config.seed = value;
        }
        if let Some(value) = env_text(ENV_UA) {
            config.user_agent = Some(value);
        }
        match env_text(ENV_PACE).as_deref().map(str::to_ascii_lowercase) {
            Some(mode) if mode == "off" => config.rhythm = rhythm::RhythmConfig::off(),
            Some(mode) if mode == "paranoid" => config.rhythm = rhythm::RhythmConfig::paranoid(),
            _ => {}
        }
        if let Some(minutes) = env_number(ENV_STICKY_MIN) {
            config.sentinel.sticky = Duration::from_secs(minutes.saturating_mul(60));
        }
        if env_flag(ENV_SENTINEL) == Some(false) {
            config.sentinel = SentinelConfig::off();
        }
        if let Some(value) = env_flag(ENV_TLS13_ONLY) {
            config.wire.tls13_only = value;
        }
        if env_flag(ENV_WIRE) == Some(false) {
            config.wire = wire::WireConfig::off();
        }
        if let Some(value) = env_text(ENV_ALPN) {
            config.wire.alpn = wire::WireConfig::parse_alpn(&value);
        }
        config
    }

    pub fn rhythm_label(&self) -> &'static str {
        if !self.rhythm.enabled {
            "off"
        } else if self.rhythm.pace_scale > 1.2 {
            "paranoid"
        } else {
            "normal"
        }
    }
}

fn env_text(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn env_flag(name: &str) -> Option<bool> {
    match env_text(name)?.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn env_number(name: &str) -> Option<u64> {
    env_text(name)?.parse().ok()
}

/// The process-wide stealth layer.
pub struct StealthLayer {
    config: StealthConfig,
    personas: Mutex<HashMap<String, DevicePersona>>,
    rhythms: Mutex<HashMap<String, rhythm::Rhythm>>,
    digests: Mutex<HashMap<String, String>>,
    last_send: Mutex<HashMap<String, Instant>>,
    sentinel: sentinel::Sentinel,
}

impl StealthLayer {
    pub fn new(mut config: StealthConfig) -> Self {
        // One switch, four axes: an operator who sets STEALTH_ENABLED=0 must not have to
        // discover that three sub-switches were silently still on.
        if !config.enabled {
            config.wire.enabled = false;
            config.sentinel.enabled = false;
            config.rhythm.enabled = false;
        }
        Self {
            sentinel: sentinel::Sentinel::new(config.sentinel.clone()),
            config,
            personas: Mutex::default(),
            rhythms: Mutex::default(),
            digests: Mutex::default(),
            last_send: Mutex::default(),
        }
    }

    pub fn config(&self) -> &StealthConfig {
        &self.config
    }

    pub fn enabled(&self) -> bool {
        self.config.enabled
    }

    /// Derives and caches the persona for one account slot.
    pub fn persona_for_slot(&self, account: &str, slot: usize) -> DevicePersona {
        let key = format!("slot:{account}\u{0}{slot}");
        if let Some(existing) = self.personas.lock().unwrap().get(&key) {
            return existing.clone();
        }
        let persona = persona::persona_for(&self.salted(&key), self.config.os);
        self.personas.lock().unwrap().insert(key, persona.clone());
        persona
    }

    /// Binds a registered device id to its persona so REST and WebSocket traffic reuse
    /// exactly the identity that registration claimed.
    pub fn bind_device(&self, device_id: &str, persona: DevicePersona) {
        if device_id.is_empty() {
            return;
        }
        self.personas
            .lock()
            .unwrap()
            .insert(format!("dev:{device_id}"), persona);
    }

    /// Persona for a request surface that only knows the device id. Unbound ids fall
    /// back to a deterministic persona of their own, never to the shared default.
    pub fn persona_for_device(&self, device_id: Option<&str>) -> DevicePersona {
        let key = match device_id.filter(|id| !id.is_empty()) {
            Some(id) => format!("dev:{id}"),
            None => "process".to_owned(),
        };
        if let Some(existing) = self.personas.lock().unwrap().get(&key) {
            return existing.clone();
        }
        let persona = persona::persona_for(&self.salted(&key), self.config.os);
        self.personas.lock().unwrap().insert(key, persona.clone());
        persona
    }

    fn salted(&self, key: &str) -> String {
        if self.config.seed == 0 {
            key.to_owned()
        } else {
            format!("{key}#{}", self.config.seed)
        }
    }

    /// Header block for one request. Platform and version come from the gateway config
    /// so registration, REST and WebSocket agree on every surface.
    pub fn headers<'a>(
        &'a self,
        config: &'a GatewayConfig,
        persona: &DevicePersona,
        jwt: Option<&str>,
        device_id: Option<&str>,
    ) -> Result<HeaderMap, InvalidHeaderValue> {
        // Rollback is not "keep the new surface but stop timing it": switching the layer
        // off restores the pre-stealth header block byte for byte, so an operator can
        // compare two processes and see only that difference.
        if !self.config.enabled {
            return Self::legacy_headers(config, jwt, device_id);
        }
        let mut context = headers::HeaderContext::new(
            self.config.os,
            &config.app_version,
            &self.config.locale,
            &self.config.timezone,
            CLIENT_CAPABILITIES,
        );
        context.user_agent_override = self.user_agent_override(config);
        let built = headers::request_headers(persona, &context, jwt, device_id)?;
        self.note_headers(persona, device_id, &built);
        Ok(built)
    }

    /// The header block this process emitted before the stealth layer existed.
    fn legacy_headers(
        config: &GatewayConfig,
        jwt: Option<&str>,
        device_id: Option<&str>,
    ) -> Result<HeaderMap, InvalidHeaderValue> {
        let mut headers = HeaderMap::new();
        headers.insert("accept", HeaderValue::from_static("application/json"));
        headers.insert(
            "x-client-capabilities",
            HeaderValue::from_static(CLIENT_CAPABILITIES),
        );
        headers.insert("x-app-version", HeaderValue::from_str(&config.app_version)?);
        headers.insert(
            "x-client-platform",
            HeaderValue::from_static(std::env::consts::OS),
        );
        headers.insert(
            "user-agent",
            HeaderValue::from_str(config.user_agent.as_deref().unwrap_or(&format!(
                "today-codex-gateway/{} ({})",
                config.app_version,
                std::env::consts::OS
            )))?,
        );
        if let Some(jwt) = jwt {
            let mut value = HeaderValue::from_str(&format!("Bearer {jwt}"))?;
            value.set_sensitive(true);
            headers.insert("authorization", value);
        }
        if let Some(device_id) = device_id {
            headers.insert("x-device-id", HeaderValue::from_str(device_id)?);
        }
        Ok(headers)
    }

    fn user_agent_override<'a>(&'a self, config: &'a GatewayConfig) -> Option<&'a str> {
        config
            .user_agent
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| {
                self.config
                    .user_agent
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
            })
    }

    /// One identity must not emit two different client shapes. The digest is cached per
    /// persona, so the check costs a hash per new persona, not per request.
    fn note_headers(&self, persona: &DevicePersona, device_id: Option<&str>, headers: &HeaderMap) {
        if !self.config.enabled {
            return;
        }
        let digest = {
            let mut cache = self.digests.lock().unwrap();
            cache
                .entry(persona.machine_id.clone())
                .or_insert_with(|| fingerprint(headers))
                .clone()
        };
        let identity = device_id.filter(|id| !id.is_empty()).unwrap_or("process");
        if self.sentinel.note_fingerprint(identity, &digest) {
            tracing::warn!(
                identity,
                digest = %digest,
                "stealth: one identity emitted a different client fingerprint"
            );
        }
    }

    /// Stable digest of the client shape the process would emit with no credentials.
    pub fn identity_digest(&self) -> String {
        let persona = self.persona_for_device(None);
        let mut context = headers::HeaderContext::new(
            self.config.os,
            &self.config.app_version,
            &self.config.locale,
            &self.config.timezone,
            CLIENT_CAPABILITIES,
        );
        context.user_agent_override = self
            .config
            .user_agent
            .as_deref()
            .filter(|value| !value.trim().is_empty());
        headers::request_headers(&persona, &context, None, None)
            .map(|built| fingerprint(&built))
            .unwrap_or_else(|_| "invalid".to_owned())
    }

    /// One line for the startup log: what the world sees when this process connects.
    pub fn summary(&self) -> String {
        format!(
            "stealth profile os={} version={} locale={} tz={} fingerprint={} tls={} rhythm={} enabled={}",
            self.config.os,
            self.config.app_version,
            self.config.locale,
            self.config.timezone,
            self.identity_digest(),
            wire::digest(&self.config.wire),
            self.config.rhythm_label(),
            self.config.enabled,
        )
    }

    pub fn pace(&self, identity: &str, payload_bytes: usize) -> Duration {
        if !self.config.enabled {
            return Duration::ZERO;
        }
        self.with_rhythm(identity, |rhythm| rhythm.pace(payload_bytes))
    }

    /// The remaining wait before this identity may send a message of this size again.
    ///
    /// Rhythm is spacing, not latency. A drawn gap states how long the human who wrote the
    /// last message needed, so it belongs between two sends of the same conversation and
    /// never in front of the first one: a login, a handshake or the opening turn of a
    /// session must not inherit a typing pause that nobody typed.
    pub fn wait_before_send(&self, identity: &str, payload_bytes: usize) -> Duration {
        if !self.config.enabled {
            return Duration::ZERO;
        }
        let gap = self.pace(identity, payload_bytes);
        let mut last_send = self.last_send.lock().unwrap();
        let now = Instant::now();
        let wait = last_send.get(identity).map_or(Duration::ZERO, |last| {
            (*last + gap).saturating_duration_since(now)
        });
        last_send.insert(identity.to_owned(), now + wait);
        wait
    }

    pub fn heartbeat(&self, identity: &str, nominal: Duration) -> Duration {
        if !self.config.enabled {
            return nominal;
        }
        self.with_rhythm(identity, |rhythm| rhythm.heartbeat(nominal))
    }

    pub fn progress(&self, identity: &str, nominal: Duration) -> Duration {
        if !self.config.enabled {
            return nominal;
        }
        self.with_rhythm(identity, |rhythm| rhythm.progress(nominal))
    }

    fn with_rhythm<T>(&self, identity: &str, apply: impl FnOnce(&mut rhythm::Rhythm) -> T) -> T {
        let mut rhythms = self.rhythms.lock().unwrap();
        let rhythm = rhythms
            .entry(identity.to_owned())
            .or_insert_with(|| self.build_rhythm(identity));
        apply(rhythm)
    }

    fn build_rhythm(&self, identity: &str) -> rhythm::Rhythm {
        let tempo = persona::persona_for(&self.salted(identity), self.config.os).tempo;
        rhythm::Rhythm::new(self.seed_for(identity), tempo, self.config.rhythm.clone())
    }

    fn seed_for(&self, identity: &str) -> u64 {
        let mut hasher = sha2::Sha256::new();
        use sha2::Digest;
        hasher.update(identity.as_bytes());
        hasher.update(b"\0");
        hasher.update(self.config.seed.to_le_bytes());
        let digest = hasher.finalize();
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&digest[..8]);
        u64::from_le_bytes(bytes)
    }

    pub fn observe(
        &self,
        identity: &str,
        signal: Signal,
        retry_after: Option<Duration>,
    ) -> Posture {
        self.sentinel.observe(identity, signal, retry_after)
    }

    pub fn decision(&self, identity: &str) -> Decision {
        self.sentinel.decision(identity)
    }

    pub fn posture(&self, identity: &str) -> Posture {
        self.sentinel.posture(identity)
    }

    pub fn rotation_allowed(&self, identity: &str) -> bool {
        self.sentinel.rotation_allowed(identity)
    }

    pub fn sentinel(&self) -> &sentinel::Sentinel {
        &self.sentinel
    }

    pub fn wire(&self) -> &wire::WireConfig {
        &self.config.wire
    }

    pub fn wire_roll(&self, identity: &str) -> u64 {
        self.seed_for(identity)
    }

    /// TLS configuration for one identity, or None when the wire profile is off.
    pub fn tls_config(&self, identity: &str) -> Option<anyhow::Result<rustls::ClientConfig>> {
        (self.config.enabled && self.config.wire.enabled)
            .then(|| wire::build_tls(&self.config.wire, self.wire_roll(identity)))
    }
}

/// Process-wide layer, initialised from the environment on first use.
pub fn global() -> &'static StealthLayer {
    static LAYER: OnceLock<StealthLayer> = OnceLock::new();
    LAYER.get_or_init(|| {
        let layer = StealthLayer::new(StealthConfig::from_env());
        tracing::info!("{}", layer.summary());
        layer
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layer() -> StealthLayer {
        StealthLayer::new(StealthConfig::default())
    }

    #[test]
    fn summary_names_every_axis() {
        let line = layer().summary();
        for needle in ["os=", "version=", "locale=", "tz=", "fingerprint=", "tls="] {
            assert!(line.contains(needle), "{line}");
        }
    }

    #[test]
    fn slot_personas_are_stable_and_distinct() {
        let layer = layer();
        let first = layer.persona_for_slot("acct", 0);
        assert_eq!(
            first.machine_id,
            layer.persona_for_slot("acct", 0).machine_id
        );
        let second = layer.persona_for_slot("acct", 1);
        assert_ne!(first.machine_id, second.machine_id);
    }

    #[test]
    fn a_bound_device_keeps_its_registration_persona() {
        let layer = layer();
        let persona = layer.persona_for_slot("acct", 2);
        layer.bind_device("dev-1", persona.clone());
        let resolved = layer.persona_for_device(Some("dev-1"));
        assert_eq!(resolved.machine_id, persona.machine_id);
        assert_eq!(resolved.device_name, persona.device_name);
    }

    #[test]
    fn unknown_devices_never_share_the_process_persona() {
        let layer = layer();
        let a = layer.persona_for_device(Some("dev-a"));
        let b = layer.persona_for_device(Some("dev-b"));
        assert_ne!(a.machine_id, b.machine_id);
        assert_eq!(
            a.machine_id,
            layer.persona_for_device(Some("dev-a")).machine_id
        );
    }

    #[test]
    fn pacing_is_disabled_with_the_switch() {
        let layer = StealthLayer::new(StealthConfig {
            enabled: false,
            ..StealthConfig::default()
        });
        assert_eq!(layer.pace("acct", 512), Duration::ZERO);
    }

    #[test]
    fn seed_changes_the_identity() {
        let base = StealthLayer::new(StealthConfig::default());
        let salted = StealthLayer::new(StealthConfig {
            seed: 7,
            ..StealthConfig::default()
        });
        assert_ne!(
            base.persona_for_slot("acct", 0).machine_id,
            salted.persona_for_slot("acct", 0).machine_id
        );
    }
}

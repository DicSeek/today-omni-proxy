//! Identity trust ledger.
//!
//! The tempting response to a `429`/`403` is "switch account and retry". That is
//! also the clearest automated-abuse signal an upstream can observe: one request
//! rejected, immediately followed by the same payload from a different identity,
//! IP and device. Fleets get banned for exactly that pattern.
//!
//! This module enforces the opposite policy:
//!
//! * an identity accumulates a decaying trust score from upstream signals;
//! * a degraded identity is *pinned*: the scheduler may not rotate to another
//!   account or device while the incident window is open;
//! * the only allowed response is patience — honor `Retry-After`, then continue
//!   with the same identity;
//! * quarantine is visible to callers as a local, retryable error instead of a
//!   silent identity switch.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    /// A successful upstream response.
    Ok,
    /// HTTP 429 or an explicit rate-limit error code.
    RateLimited,
    /// Human-verification / challenge / enforcement text.
    Challenge,
    /// HTTP 403/451 without an auth expiry.
    Forbidden,
    /// HTTP 401 / expired token.
    AuthExpired,
    /// Malformed or contract-violating response.
    ProtocolError,
    /// Connection reset, timeout, TLS failure.
    Transport,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Posture {
    Trusted,
    Watched,
    Throttled,
    Quarantined,
}

impl Posture {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trusted => "trusted",
            Self::Watched => "watched",
            Self::Throttled => "throttled",
            Self::Quarantined => "quarantined",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Proceed,
    /// Wait this long before using the identity again (rate-limit politeness).
    Delay(Duration),
    /// The identity is quarantined; do not use it, and do not substitute another.
    Reject {
        posture: Posture,
        retry_after: Duration,
    },
}

#[derive(Clone, Debug)]
pub struct SentinelConfig {
    pub enabled: bool,
    /// How long a degraded identity stays pinned before rotation is considered.
    pub sticky: Duration,
    /// Minimum quarantine after a challenge, regardless of `Retry-After`.
    pub quarantine: Duration,
    /// How long a plain `403` blocks the identity.
    pub forbidden_cooldown: Duration,
    /// Extra spacing applied while `Throttled`.
    pub throttle_spacing: Duration,
    /// Score recovered per minute of good behavior.
    pub decay_per_minute: f64,
    pub trusted_at: f64,
    pub watched_at: f64,
    pub throttled_at: f64,
}

impl Default for SentinelConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            sticky: Duration::from_secs(30 * 60),
            quarantine: Duration::from_secs(15 * 60),
            forbidden_cooldown: Duration::from_secs(10 * 60),
            throttle_spacing: Duration::from_secs(3),
            decay_per_minute: 0.35,
            trusted_at: 80.0,
            watched_at: 50.0,
            throttled_at: 20.0,
        }
    }
}

impl SentinelConfig {
    pub fn off() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug)]
struct Entry {
    score: f64,
    updated: Instant,
    posture: Posture,
    blocked_until: Option<Instant>,
    last_incident: Option<Instant>,
    incidents: u32,
    fingerprint: Option<String>,
}

impl Entry {
    fn new(now: Instant) -> Self {
        Self {
            score: 100.0,
            updated: now,
            posture: Posture::Trusted,
            blocked_until: None,
            last_incident: None,
            incidents: 0,
            fingerprint: None,
        }
    }
}

pub struct Sentinel {
    entries: Mutex<HashMap<String, Entry>>,
    cfg: SentinelConfig,
}

impl Sentinel {
    pub fn new(cfg: SentinelConfig) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            cfg,
        }
    }

    pub fn config(&self) -> &SentinelConfig {
        &self.cfg
    }

    /// Records an upstream observation and returns the resulting posture.
    pub fn observe(
        &self,
        identity: &str,
        signal: Signal,
        retry_after: Option<Duration>,
    ) -> Posture {
        self.observe_at(identity, signal, retry_after, Instant::now())
    }

    fn observe_at(
        &self,
        identity: &str,
        signal: Signal,
        retry_after: Option<Duration>,
        now: Instant,
    ) -> Posture {
        if !self.cfg.enabled {
            return Posture::Trusted;
        }
        let mut entries = self.entries.lock().unwrap();
        let entry = entries
            .entry(identity.to_owned())
            .or_insert_with(|| Entry::new(now));
        Self::decay(entry, now, self.cfg.decay_per_minute);

        let (delta, incident) = match signal {
            Signal::Ok => (2.5, false),
            Signal::RateLimited => (-6.0, true),
            Signal::Challenge => (-40.0, true),
            Signal::Forbidden => (-25.0, true),
            Signal::AuthExpired => (-2.0, false),
            Signal::ProtocolError => (-1.0, false),
            Signal::Transport => (-1.5, false),
        };
        entry.score = (entry.score + delta).clamp(0.0, 100.0);
        entry.updated = now;
        if incident {
            entry.incidents = entry.incidents.saturating_add(1);
            entry.last_incident = Some(now);
        }

        // Blocking policy. `Retry-After` is a lower bound, never an upper one:
        // retrying earlier than the server asked is the fastest way to escalate.
        match signal {
            Signal::RateLimited => {
                let wait = retry_after
                    .unwrap_or(Duration::from_secs(30))
                    .max(self.cfg.throttle_spacing);
                extend_block(entry, now + wait);
            }
            Signal::Challenge => {
                let wait = retry_after
                    .unwrap_or(self.cfg.quarantine)
                    .max(self.cfg.quarantine);
                extend_block(entry, now + wait);
            }
            Signal::Forbidden => {
                let wait = retry_after
                    .unwrap_or(self.cfg.forbidden_cooldown)
                    .max(self.cfg.forbidden_cooldown);
                extend_block(entry, now + wait);
            }
            _ => {}
        }

        entry.posture = Self::posture_of(entry.score, &self.cfg);
        // A block always outranks the score: the server told us to wait.
        if entry.blocked_until.is_some_and(|until| until > now)
            && entry.posture < Posture::Throttled
        {
            entry.posture = Posture::Throttled;
        }
        if entry.posture == Posture::Quarantined
            && entry.blocked_until.is_none_or(|until| until <= now)
        {
            entry.posture = Posture::Throttled;
        }
        entry.posture
    }

    fn decay(entry: &mut Entry, now: Instant, per_minute: f64) {
        let elapsed = now.saturating_duration_since(entry.updated);
        if elapsed.is_zero() || entry.score >= 100.0 {
            return;
        }
        let minutes = elapsed.as_secs_f64() / 60.0;
        entry.score = (entry.score + minutes * per_minute).min(100.0);
    }

    /// Reads the configured cut points. A deployment that pins stricter thresholds
    /// (a test validating the layer, say) must see them take effect, not the shipped ones.
    fn posture_of(score: f64, cfg: &SentinelConfig) -> Posture {
        if score >= cfg.trusted_at {
            Posture::Trusted
        } else if score >= cfg.watched_at {
            Posture::Watched
        } else if score >= cfg.throttled_at {
            Posture::Throttled
        } else {
            Posture::Quarantined
        }
    }

    pub fn posture(&self, identity: &str) -> Posture {
        self.decision(identity).posture_or()
    }

    pub fn decision(&self, identity: &str) -> Decision {
        if !self.cfg.enabled {
            return Decision::Proceed;
        }
        let now = Instant::now();
        let mut entries = self.entries.lock().unwrap();
        let Some(entry) = entries.get_mut(identity) else {
            return Decision::Proceed;
        };
        Self::decay(entry, now, self.cfg.decay_per_minute);
        entry.posture = Self::posture_of(entry.score, &self.cfg);
        if let Some(until) = entry.blocked_until {
            if until > now {
                let remaining = until.saturating_duration_since(now);
                return match entry.posture {
                    Posture::Quarantined => Decision::Reject {
                        posture: Posture::Quarantined,
                        retry_after: remaining,
                    },
                    _ => Decision::Delay(remaining),
                };
            }
            entry.blocked_until = None;
        }
        if entry.posture == Posture::Throttled {
            return Decision::Delay(self.cfg.throttle_spacing);
        }
        Decision::Proceed
    }

    /// False while an incident is recent: the caller must keep the same identity.
    pub fn rotation_allowed(&self, identity: &str) -> bool {
        if !self.cfg.enabled {
            return true;
        }
        let now = Instant::now();
        let entries = self.entries.lock().unwrap();
        let Some(entry) = entries.get(identity) else {
            return true;
        };
        let recent = entry
            .last_incident
            .is_some_and(|at| now.saturating_duration_since(at) < self.cfg.sticky);
        !recent
    }

    /// Records the identity's fingerprint digest. Returns `true` when it changed,
    /// which means the process is emitting two different clients under one
    /// identity — a self-inflicted tell worth alerting on.
    pub fn note_fingerprint(&self, identity: &str, digest: &str) -> bool {
        let now = Instant::now();
        let mut entries = self.entries.lock().unwrap();
        let entry = entries
            .entry(identity.to_owned())
            .or_insert_with(|| Entry::new(now));
        match &entry.fingerprint {
            Some(previous) if previous != digest => {
                entry.fingerprint = Some(digest.to_owned());
                true
            }
            Some(_) => false,
            None => {
                entry.fingerprint = Some(digest.to_owned());
                false
            }
        }
    }

    pub fn snapshot(&self) -> Vec<(String, f64, Posture)> {
        let now = Instant::now();
        let mut entries = self.entries.lock().unwrap();
        let mut rows: Vec<_> = entries
            .iter_mut()
            .map(|(identity, entry)| {
                Self::decay(entry, now, self.cfg.decay_per_minute);
                (identity.clone(), entry.score, entry.posture)
            })
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    pub fn incidents(&self, identity: &str) -> u32 {
        self.entries
            .lock()
            .unwrap()
            .get(identity)
            .map_or(0, |entry| entry.incidents)
    }
}

impl Decision {
    fn posture_or(self) -> Posture {
        match self {
            Self::Proceed => Posture::Trusted,
            Self::Delay(_) => Posture::Throttled,
            Self::Reject { posture, .. } => posture,
        }
    }
}

fn extend_block(entry: &mut Entry, until: Instant) {
    entry.blocked_until = Some(match entry.blocked_until {
        Some(current) if current > until => current,
        _ => until,
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limits_degrade_and_block() {
        let sentinel = Sentinel::new(SentinelConfig::default());
        let posture = sentinel.observe("a", Signal::RateLimited, Some(Duration::from_secs(45)));
        assert!(posture >= Posture::Watched);
        match sentinel.decision("a") {
            Decision::Delay(wait)
            | Decision::Reject {
                retry_after: wait, ..
            } => {
                assert!(wait >= Duration::from_secs(40));
            }
            Decision::Proceed => panic!("rate limit must not proceed"),
        }
    }

    #[test]
    fn challenge_pins_with_a_quarantine_floor() {
        let sentinel = Sentinel::new(SentinelConfig::default());
        // A challenge retried with a one second Retry-After must still be held for the
        // configured floor: the upstream said "wait", not "come back in a second".
        let posture = sentinel.observe("a", Signal::Challenge, Some(Duration::from_secs(1)));
        assert!(posture >= Posture::Watched);
        match sentinel.decision("a") {
            Decision::Delay(wait)
            | Decision::Reject {
                retry_after: wait, ..
            } => {
                assert!(
                    wait >= Duration::from_secs(14 * 60),
                    "quarantine floor not applied: {wait:?}"
                );
            }
            Decision::Proceed => panic!("a challenge must not proceed"),
        }
        assert!(!sentinel.rotation_allowed("a"));

        // Repeated challenges eventually reach the bottom band.
        sentinel.observe("a", Signal::Challenge, None);
        let posture = sentinel.observe("a", Signal::Challenge, None);
        assert_eq!(posture, Posture::Quarantined);
        assert!(matches!(sentinel.decision("a"), Decision::Reject { .. }));
    }

    #[test]
    fn rotation_is_blocked_during_the_sticky_window() {
        let sentinel = Sentinel::new(SentinelConfig::default());
        assert!(sentinel.rotation_allowed("a"));
        sentinel.observe("a", Signal::RateLimited, None);
        assert!(!sentinel.rotation_allowed("a"));
        assert!(!sentinel.rotation_allowed("a"));
    }

    #[test]
    fn successful_traffic_recovers_the_score() {
        let sentinel = Sentinel::new(SentinelConfig {
            sticky: Duration::ZERO,
            ..SentinelConfig::default()
        });
        let now = Instant::now();
        sentinel.observe_at("a", Signal::Forbidden, None, now);
        let low = sentinel.snapshot()[0].1;
        for step in 1..=40 {
            sentinel.observe_at("a", Signal::Ok, None, now + Duration::from_secs(step * 10));
        }
        let high = sentinel.snapshot()[0].1;
        assert!(high > low, "{low} -> {high}");
    }

    #[test]
    fn score_decays_over_time_without_traffic() {
        let sentinel = Sentinel::new(SentinelConfig::default());
        let now = Instant::now();
        sentinel.observe_at("a", Signal::RateLimited, None, now);
        let before = sentinel.snapshot()[0].1;
        sentinel.observe_at("a", Signal::Ok, None, now + Duration::from_secs(3600));
        let after = sentinel.snapshot()[0].1;
        assert!(after > before);
    }

    #[test]
    fn fingerprint_drift_is_detected() {
        let sentinel = Sentinel::new(SentinelConfig::default());
        assert!(!sentinel.note_fingerprint("a", "d1"));
        assert!(!sentinel.note_fingerprint("a", "d1"));
        assert!(sentinel.note_fingerprint("a", "d2"));
    }

    #[test]
    fn disabled_sentinel_never_blocks() {
        let sentinel = Sentinel::new(SentinelConfig::off());
        sentinel.observe("a", Signal::Challenge, None);
        assert!(matches!(sentinel.decision("a"), Decision::Proceed));
        assert!(sentinel.rotation_allowed("a"));
    }
}

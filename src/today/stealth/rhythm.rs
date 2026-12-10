//! Behavioral pacing.
//!
//! A perfect client fingerprint is worthless if the traffic behind it is a
//! metronome: 30.000 s heartbeats, 250 ms request starts, identical gaps for a
//! 40-byte ping and a 40 KB prompt. Upstream risk engines score *cadence* as
//! heavily as they score headers.
//!
//! This module provides a small, deterministic, allocation-free model:
//!
//! * request release gap = think time + a fraction of typing time + a long tail;
//! * rare multi-second stalls so the gap distribution is not single-modal;
//! * heartbeat/progress jitter that never repeats the nominal interval.
//!
//! Everything is seeded per identity, so the timing sequence is reproducible in
//! tests but unpredictable to an observer who does not hold the seed.

use std::time::Duration;

use super::persona::{SplitMix64, Tempo};

#[derive(Clone, Debug)]
pub struct RhythmConfig {
    pub enabled: bool,
    pub min_gap_ms: u64,
    pub max_gap_ms: u64,
    /// Global multiplier for operators who need faster turns at some risk.
    pub pace_scale: f64,
    pub stall_probability: f64,
    pub stall_min_ms: u64,
    pub stall_max_ms: u64,
    pub heartbeat_jitter_pct: f64,
    pub progress_jitter_pct: f64,
}

impl Default for RhythmConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_gap_ms: 120,
            max_gap_ms: 1_200,
            pace_scale: 1.0,
            stall_probability: 0.02,
            stall_min_ms: 900,
            stall_max_ms: 3_500,
            heartbeat_jitter_pct: 0.08,
            progress_jitter_pct: 0.10,
        }
    }
}

impl RhythmConfig {
    /// Turn off pacing entirely (latency-first, detection-blind).
    pub fn off() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    /// Maximum realism at the cost of up to ~3.5 s added latency per turn.
    pub fn paranoid() -> Self {
        Self {
            enabled: true,
            min_gap_ms: 180,
            max_gap_ms: 3_500,
            pace_scale: 1.35,
            stall_probability: 0.035,
            stall_min_ms: 1_200,
            stall_max_ms: 6_000,
            heartbeat_jitter_pct: 0.12,
            progress_jitter_pct: 0.15,
        }
    }
}

pub struct Rhythm {
    rng: SplitMix64,
    tempo: Tempo,
    cfg: RhythmConfig,
    sent: u64,
}

impl Rhythm {
    pub fn new(seed: u64, tempo: Tempo, cfg: RhythmConfig) -> Self {
        Self {
            // Mix the seed so the first draw is not correlated with the persona seed.
            rng: SplitMix64::new(seed ^ 0x7268_7974_686D_0001),
            tempo,
            cfg,
            sent: 0,
        }
    }

    pub fn config(&self) -> &RhythmConfig {
        &self.cfg
    }

    /// Gap to wait before releasing the next upstream request.
    ///
    /// `payload_bytes` is the serialized body size: a 40-byte model listing and a
    /// 40 KB prompt must not be paced identically.
    pub fn pace(&mut self, payload_bytes: usize) -> Duration {
        if !self.cfg.enabled {
            return Duration::ZERO;
        }
        self.sent = self.sent.saturating_add(1);

        // UTF-8 Chinese is ~3 bytes/char; dividing keeps CJK prompts from looking
        // like unusually fast typing.
        let chars = (payload_bytes / 3).max(1) as f64;
        let typing_ms = (chars / self.tempo.typing_cps) * 1_000.0;
        // A person pastes code rather than typing it; only a fraction is realistic.
        let typing_ms = typing_ms.min(1_800.0) * 0.35;

        let think = f64::from(self.tempo.think_ms) * self.rng.range(0.65, 1.45);
        // Long-tailed pause: exponential with a 110 ms mean, capped.
        let tail = (-110.0 * (1.0 - self.rng.unit()).max(f64::MIN_POSITIVE).ln()).min(500.0);

        let mut total = (think + typing_ms + tail) * self.cfg.pace_scale;
        if self.rng.unit() < self.cfg.stall_probability {
            total += self
                .rng
                .range(self.cfg.stall_min_ms as f64, self.cfg.stall_max_ms as f64);
        }
        let floor = self.cfg.min_gap_ms as f64;
        let ceiling = (self.cfg.max_gap_ms as f64).max(floor);
        let ms = total.clamp(floor, ceiling * 1.5) as u64;
        Duration::from_millis(ms)
    }

    /// Jittered heartbeat interval, always strictly different from the nominal
    /// value and always safely below the upstream idle timeout.
    pub fn heartbeat(&mut self, nominal: Duration) -> Duration {
        self.jitter(nominal, self.cfg.heartbeat_jitter_pct)
    }

    /// Jittered `invocation.progress` interval.
    pub fn progress(&mut self, nominal: Duration) -> Duration {
        self.jitter(nominal, self.cfg.progress_jitter_pct)
    }

    fn jitter(&mut self, nominal: Duration, pct: f64) -> Duration {
        let base = nominal.as_millis().max(1) as f64;
        if !self.cfg.enabled || pct <= 0.0 {
            return nominal;
        }
        // Symmetric jitter, then nudge off the nominal value if rounding lands on it.
        let factor = 1.0 + self.rng.range(-pct, pct);
        let mut ms = (base * factor).round().max(1.0) as u64;
        if ms == nominal.as_millis().max(1) as u64 {
            ms = ms.saturating_add(1 + self.rng.below(3));
        }
        Duration::from_millis(ms)
    }

    pub fn sent(&self) -> u64 {
        self.sent
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempo() -> Tempo {
        Tempo {
            typing_cps: 3.5,
            think_ms: 500,
            burst: 1.4,
        }
    }

    #[test]
    fn pace_is_bounded_and_deterministic() {
        let cfg = RhythmConfig::default();
        let mut a = Rhythm::new(7, tempo(), cfg.clone());
        let mut b = Rhythm::new(7, tempo(), cfg.clone());
        for _ in 0..200 {
            let gap_a = a.pace(1_024);
            let gap_b = b.pace(1_024);
            assert_eq!(gap_a, gap_b);
            assert!(gap_a >= Duration::from_millis(cfg.min_gap_ms));
            assert!(gap_a <= Duration::from_millis(cfg.max_gap_ms * 3 / 2));
        }
    }

    #[test]
    fn pace_is_not_constant() {
        let mut rhythm = Rhythm::new(11, tempo(), RhythmConfig::default());
        let gaps: std::collections::HashSet<u64> = (0..400)
            .map(|_| rhythm.pace(600).as_millis() as u64)
            .collect();
        assert!(
            gaps.len() > 100,
            "pacing collapsed to {} values",
            gaps.len()
        );
    }

    #[test]
    fn longer_payloads_wait_longer_on_average() {
        let cfg = RhythmConfig {
            stall_probability: 0.0,
            ..RhythmConfig::default()
        };
        let mut small = Rhythm::new(19, tempo(), cfg.clone());
        let mut large = Rhythm::new(19, tempo(), cfg.clone());
        let mean = |rhythm: &mut Rhythm, bytes: usize| {
            (0..500)
                .map(|_| rhythm.pace(bytes).as_millis() as u64)
                .sum::<u64>() as f64
                / 500.0
        };
        // The typing term is capped at 1800 ms of typing, which a 80 byte body already
        // reaches; the comparison only has signal below that cap.
        let small_mean = mean(&mut small, 6);
        let large_mean = mean(&mut large, 30_000);
        assert!(
            large_mean > small_mean,
            "large {large_mean} small {small_mean}"
        );
    }

    #[test]
    fn heartbeats_never_repeat_the_nominal_interval() {
        let mut rhythm = Rhythm::new(23, tempo(), RhythmConfig::default());
        let nominal = Duration::from_secs(30);
        for _ in 0..500 {
            assert_ne!(rhythm.heartbeat(nominal), nominal);
        }
    }

    #[test]
    fn heartbeat_jitter_stays_within_bounds() {
        let mut rhythm = Rhythm::new(29, tempo(), RhythmConfig::default());
        let nominal = Duration::from_secs(30);
        for _ in 0..2_000 {
            let value = rhythm.heartbeat(nominal).as_millis() as u64;
            assert!((27_000..=33_000).contains(&value), "{value}");
        }
    }

    #[test]
    fn disabled_pacing_returns_the_nominal_interval() {
        let mut rhythm = Rhythm::new(31, tempo(), RhythmConfig::off());
        assert_eq!(rhythm.pace(4_096), Duration::ZERO);
        assert_eq!(
            rhythm.heartbeat(Duration::from_secs(30)),
            Duration::from_secs(30)
        );
    }
}

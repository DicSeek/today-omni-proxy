//! Acceptance tests for the stealth layer (docs/stealth-layer-design.md, section 11.1).
//!
//! T1 slot identities are rarely alike, T2 the three surfaces describe one identity,
//! T3 identities reproduce for a seed, T4 a degraded identity is pinned instead of
//! rotated, T5 pacing is not a metronome, T6 the mock upstream accepts the identity
//! the gateway now emits.

mod common;

use std::collections::HashSet;
use std::time::Duration;

use common::{gateway::Gateway, mock_today_server::Scenario};
use serde_json::json;
use today_codex_gateway::{
    config::GatewayConfig,
    today::{
        http_client::DeviceRegistration,
        stealth::{
            ClientOs, Decision, Posture, SentinelConfig, Signal, StealthConfig, StealthLayer,
            fingerprint,
        },
    },
};

const ACCOUNT: &str = "stealth-account";
const SLOTS: usize = 8;
const TOKEN: &str = "stealth-test-token";

fn layer_on(os: ClientOs) -> StealthLayer {
    StealthLayer::new(StealthConfig {
        os,
        ..StealthConfig::default()
    })
}

/// One request surface: a device-bound persona plus the headers it would send.
fn surface(layer: &StealthLayer, config: &GatewayConfig, slot: usize, jwt: Option<&str>) -> String {
    let device = format!("device-{slot}");
    let persona = layer.persona_for_slot(ACCOUNT, slot);
    let headers = layer.headers(config, &persona, jwt, Some(&device)).unwrap();
    fingerprint(&headers)
}

fn distinct_ratio(values: &[String]) -> f64 {
    let mut distinct = 0usize;
    let mut pairs = 0usize;
    for (index, left) in values.iter().enumerate() {
        for right in &values[index + 1..] {
            pairs += 1;
            if left != right {
                distinct += 1;
            }
        }
    }
    distinct as f64 / pairs as f64
}

fn mean(values: &[u128]) -> u128 {
    values.iter().sum::<u128>() / values.len() as u128
}

#[test]
fn t1_slot_identities_are_rarely_alike() {
    let config = GatewayConfig::default();
    for os in [ClientOs::Windows, ClientOs::MacOs, ClientOs::Linux] {
        let layer = layer_on(os);
        let rest: Vec<String> = (0..SLOTS)
            .map(|slot| surface(&layer, &config, slot, Some(TOKEN)))
            .collect();
        let handshake: Vec<String> = (0..SLOTS)
            .map(|slot| surface(&layer, &config, slot, None))
            .collect();
        let ratio = distinct_ratio(&rest);
        assert!(
            ratio >= 0.9,
            "{}: only {ratio:.2} of the REST slot fingerprints differ: {rest:?}",
            os.as_str()
        );
        assert!(
            distinct_ratio(&handshake) >= 0.9,
            "{}: handshake fingerprints collide: {handshake:?}",
            os.as_str()
        );
        assert!(
            rest.iter().collect::<HashSet<_>>().len() == SLOTS,
            "{}: two slots share a header fingerprint",
            os.as_str()
        );

        // The unauthenticated surface has no device behind it, so it must collapse to
        // exactly one process shape for every caller.
        let process = layer.persona_for_device(None);
        let first = fingerprint(&layer.headers(&config, &process, None, None).unwrap());
        let second = fingerprint(&layer.headers(&config, &process, None, None).unwrap());
        assert_eq!(first, second);
    }
}

#[test]
fn t2_registration_and_headers_describe_one_identity() {
    let config = GatewayConfig::default();
    for os in [ClientOs::Windows, ClientOs::MacOs, ClientOs::Linux] {
        let layer = layer_on(os);
        for slot in 0..4 {
            let persona = layer.persona_for_slot(ACCOUNT, slot);
            let device = format!("device-{slot}");
            let headers = layer
                .headers(&config, &persona, Some(TOKEN), Some(&device))
                .unwrap();
            let registration = serde_json::to_value(DeviceRegistration::from_persona(
                &persona,
                os,
                &config.app_version,
            ))
            .unwrap();
            let platform = headers["x-client-platform"].to_str().unwrap();
            let version = headers["x-app-version"].to_str().unwrap();
            assert_eq!(platform, os.as_str());
            assert_eq!(version, config.app_version);
            assert_eq!(registration["platform"], platform);
            assert_eq!(registration["clientPlatform"], platform);
            assert_eq!(registration["clientType"], format!("{platform}-connector"));
            assert_eq!(registration["version"], version);
            assert_eq!(registration["notificationEnabled"], false);
            assert_eq!(registration["clientMachineId"], persona.machine_id);
            assert_eq!(registration["name"], persona.device_name);

            // The WebSocket handshake runs through the same builder, so the trio cannot drift.
            let handshake = layer
                .headers(&config, &persona, None, Some(&device))
                .unwrap();
            for name in ["x-client-platform", "x-app-version", "user-agent"] {
                assert_eq!(
                    handshake[name], headers[name],
                    "{name} drifted across surfaces"
                );
            }
        }
    }
}

#[test]
fn t3_identities_reproduce_for_a_seed() {
    let config = GatewayConfig::default();
    let first = layer_on(ClientOs::Windows);
    let second = layer_on(ClientOs::Windows);
    for slot in 0..6 {
        let left = first.persona_for_slot(ACCOUNT, slot);
        let right = second.persona_for_slot(ACCOUNT, slot);
        assert_eq!(left.machine_id, right.machine_id);
        assert_eq!(left.device_name, right.device_name);
        assert_eq!(
            left.user_agent(ClientOs::Windows, &config.app_version),
            right.user_agent(ClientOs::Windows, &config.app_version)
        );
        let device = format!("device-{slot}");
        let left_headers = first
            .headers(&config, &left, Some(TOKEN), Some(&device))
            .unwrap();
        let right_headers = second
            .headers(&config, &right, Some(TOKEN), Some(&device))
            .unwrap();
        assert_eq!(fingerprint(&left_headers), fingerprint(&right_headers));
    }

    // A deployment salt must move the machine id, or the layer leaks a global fingerprint.
    let salted = StealthLayer::new(StealthConfig {
        seed: 91,
        ..StealthConfig::default()
    });
    assert_ne!(
        first.persona_for_slot(ACCOUNT, 0).machine_id,
        salted.persona_for_slot(ACCOUNT, 0).machine_id
    );
}

#[test]
fn t4_a_forbidden_identity_is_pinned_not_rotated() {
    let sentinel = SentinelConfig {
        trusted_at: 95.0,
        watched_at: 90.0,
        throttled_at: 80.0,
        ..SentinelConfig::default()
    };
    let layer = StealthLayer::new(StealthConfig {
        sentinel,
        ..StealthConfig::default()
    });
    assert!(layer.rotation_allowed(ACCOUNT));
    assert_eq!(layer.decision(ACCOUNT), Decision::Proceed);

    let retry = Duration::from_secs(20 * 60);
    assert_eq!(
        layer.observe(ACCOUNT, Signal::Forbidden, Some(retry)),
        Posture::Quarantined
    );
    assert!(
        !layer.rotation_allowed(ACCOUNT),
        "a freshly penalized identity must stay registered instead of rotating"
    );
    match layer.decision(ACCOUNT) {
        Decision::Reject {
            posture,
            retry_after,
        } => {
            assert_eq!(posture, Posture::Quarantined);
            assert!(
                retry_after >= Duration::from_secs(19 * 60),
                "Retry-After must be a lower bound, got {retry_after:?}"
            );
        }
        other => panic!("expected a rejection, got {other:?}"),
    }

    // An untouched identity keeps working: the pin is per identity, not global.
    assert!(layer.rotation_allowed("bystander"));
    assert_eq!(layer.decision("bystander"), Decision::Proceed);
    assert_eq!(
        layer.observe("bystander", Signal::Ok, None),
        Posture::Trusted
    );
}

#[test]
fn t5_pacing_is_not_a_metronome() {
    let layer = layer_on(ClientOs::Windows);
    let identity = "slot:stealth-account:0";
    let gaps: Vec<u128> = (0..1000)
        .map(|_| layer.pace(identity, 400).as_millis())
        .collect();
    let distinct: HashSet<u128> = gaps.iter().copied().collect();
    assert!(
        distinct.len() > 100,
        "only {} distinct gaps in 1000 samples",
        distinct.len()
    );
    assert!(
        gaps.iter().all(|gap| *gap >= 100),
        "a gap below the floor slipped through: {:?}",
        gaps.iter().min()
    );

    // The typing term is capped at 1800 ms of typing for a pasted body, so a comparison
    // only has signal on both sides of that cap: a hand-typed note against a pasted prompt.
    let short: Vec<u128> = (0..500)
        .map(|_| layer.pace(identity, 6).as_millis())
        .collect();
    let long: Vec<u128> = (0..500)
        .map(|_| layer.pace(identity, 4_000).as_millis())
        .collect();
    assert!(
        mean(&long) > mean(&short),
        "a long payload must be spaced wider than a short one: {} vs {}",
        mean(&long),
        mean(&short)
    );

    // Past the cap the typing term stops growing, which is the point of the cap: a pasted
    // 40 KB prompt must not become an obviously machine-generated four-minute pause.
    let pasted: Vec<u128> = (0..500)
        .map(|_| layer.pace(identity, 40_000).as_millis())
        .collect();
    assert!(
        mean(&pasted) < mean(&long) * 11 / 10,
        "the typing term stopped saturating: {} vs {}",
        mean(&pasted),
        mean(&long)
    );

    let nominal = Duration::from_secs(30);
    for _ in 0..500 {
        assert_ne!(
            layer.heartbeat(identity, nominal),
            nominal,
            "a heartbeat landed exactly on the nominal interval"
        );
    }
}

#[test]
fn t7_pacing_distribution_has_a_measurable_shape() {
    // Section 14 asks for a histogram, not one sample: the mean of a mixture of a typing
    // term, an exponential tail and a rare stall can stay tidy while its quantiles cannot.
    let layer = layer_on(ClientOs::Windows);
    let identity = "slot:stealth-account:7";
    let mut gaps: Vec<u64> = (0..1000)
        .map(|_| layer.pace(identity, 6).as_millis() as u64)
        .collect();
    gaps.sort_unstable();
    let quantile = |p: f64| gaps[((gaps.len() as f64 - 1.0) * p).round() as usize];
    let (p50, p90, p99) = (quantile(0.5), quantile(0.9), quantile(0.99));
    assert!(p50 >= 120, "p50 {p50} is below the floor");
    assert!(p50 < p90, "p90 {p90} does not separate from p50 {p50}");
    assert!(p90 <= p99, "p99 {p99} does not separate from p90 {p90}");
    assert!(p99 <= 1800, "p99 {p99} escapes the clamp");
    assert!(
        gaps[0] >= 120 && *gaps.last().unwrap() <= 1800,
        "a sample escaped [{}, {}]",
        gaps[0],
        gaps.last().unwrap()
    );

    // A pasted payload saturates the typing term, so its median must sit above a
    // hand-typed note's median — the mixture is where the mean alone would hide it.
    let mut pasted: Vec<u64> = (0..1000)
        .map(|_| layer.pace(identity, 4_000).as_millis() as u64)
        .collect();
    pasted.sort_unstable();
    assert!(
        pasted[pasted.len() / 2] > gaps[gaps.len() / 2],
        "a pasted payload is not spaced wider than a short one at the median: {} vs {}",
        pasted[pasted.len() / 2],
        gaps[gaps.len() / 2]
    );
}

#[test]
fn t8_every_switch_rolls_back_to_the_pre_stealth_surface() {
    let config = GatewayConfig::default();
    let off = StealthLayer::new(StealthConfig {
        enabled: false,
        ..StealthConfig::default()
    });
    assert!(!off.enabled());

    // Headers: the pre-stealth block, not the persona block with the timing removed.
    let persona = off.persona_for_slot(ACCOUNT, 0);
    let headers = off
        .headers(&config, &persona, Some(TOKEN), Some("device-legacy"))
        .unwrap();
    let user_agent = headers["user-agent"].to_str().unwrap();
    assert_eq!(
        user_agent,
        format!(
            "today-codex-gateway/{} ({})",
            config.app_version,
            std::env::consts::OS
        ),
        "the rolled-back user agent must be the one this gateway always sent"
    );
    assert!(headers.get("accept-language").is_none());
    assert!(headers.get("x-timezone").is_none());
    assert_eq!(
        headers["x-client-platform"].to_str().unwrap(),
        std::env::consts::OS
    );
    assert_eq!(
        headers["authorization"].to_str().unwrap(),
        format!("Bearer {TOKEN}")
    );
    assert_eq!(headers["x-device-id"], "device-legacy");

    // Rhythm: nominal cadence, no jitter, and no pacing at all.
    let nominal_heartbeat = Duration::from_secs(30);
    let nominal_progress = Duration::from_secs(20);
    for _ in 0..32 {
        assert_eq!(
            off.heartbeat("slot:any", nominal_heartbeat),
            nominal_heartbeat
        );
        assert_eq!(off.progress("slot:any", nominal_progress), nominal_progress);
        assert_eq!(off.pace("slot:any", 4_000), Duration::ZERO);
    }

    // Registration: the old name shape and machine id, not a persona's.
    let legacy = serde_json::to_value(DeviceRegistration::legacy("codex-0123".to_owned())).unwrap();
    assert_eq!(legacy["name"], "Codex Workspace Connector [codex-0123]");
    assert_eq!(legacy["clientMachineId"], "codex-0123");
    assert_eq!(
        legacy["clientType"],
        format!("{}-connector", std::env::consts::OS)
    );

    // Sentinel: no pinning, so a rolled-back process may rotate as it always could.
    off.observe(
        "slot:any",
        Signal::Forbidden,
        Some(Duration::from_secs(600)),
    );
    assert!(off.rotation_allowed("slot:any"));
    assert_eq!(off.decision("slot:any"), Decision::Proceed);

    // And the enabled layer differs on all four axes, so this test cannot pass vacuously.
    let on = layer_on(ClientOs::Windows);
    let persona = on.persona_for_slot(ACCOUNT, 0);
    let headers = on
        .headers(&config, &persona, Some(TOKEN), Some("device-legacy"))
        .unwrap();
    assert!(headers.get("accept-language").is_some());
    assert_ne!(headers["user-agent"], user_agent);
    assert_ne!(
        on.heartbeat("slot:any", nominal_heartbeat),
        nominal_heartbeat
    );
    assert!(on.pace("slot:any", 400) > Duration::ZERO);
    on.observe(
        "slot:any",
        Signal::Forbidden,
        Some(Duration::from_secs(600)),
    );
    assert!(!on.rotation_allowed("slot:any"));
}

/// The TLS 1.3 suites a ClientHello offers, in order. The hello itself carries a
/// random nonce and a key share, so only this deterministic part is comparable.
fn offered_ciphers(hello: &[u8]) -> Vec<u16> {
    assert_eq!(hello[0], 22, "not a handshake record");
    let mut at = 5 + 4 + 2 + 32;
    let session_id = hello[at] as usize;
    at += 1 + session_id;
    let listed = u16::from_be_bytes([hello[at], hello[at + 1]]) as usize;
    at += 2;
    hello[at..at + listed]
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u16::from_be_bytes(*pair))
        .collect()
}

/// One ClientHello per identity, captured the way a middlebox would see it.
fn hello(layer: &StealthLayer, identity: &str) -> Vec<u8> {
    let config = std::sync::Arc::new(
        layer
            .tls_config(identity)
            .expect("the wire profile is on")
            .expect("the TLS profile builds"),
    );
    let name = "example.test".try_into().expect("server name");
    let mut connection = rustls::ClientConnection::new(config, name).expect("client hello");
    let mut out = Vec::new();
    connection.write_tls(&mut out).expect("write client hello");
    out
}

#[test]
fn t9_the_transport_profile_is_per_account_and_stable() {
    let layer = layer_on(ClientOs::Windows);
    let accounts = ["account-a", "account-b", "account-c", "account-d"];

    // Stable for one account: the same account reconnects with the same shape, so a
    // re-login does not look like a new machine.
    for account in accounts {
        assert_eq!(
            layer.wire_roll(account),
            layer.wire_roll(account),
            "{account} does not keep its wire roll"
        );
        assert_eq!(
            offered_ciphers(&hello(&layer, account)),
            offered_ciphers(&hello(&layer, account)),
            "{account} does not keep its suite order"
        );
        assert!(offered_ciphers(&hello(&layer, account)).len() >= 3);
    }

    // Distinct across accounts, and more than one shape in play: the roll picks the
    // suite order, and two accounts may legitimately share one order.
    let rolls: HashSet<u64> = accounts.iter().map(|a| layer.wire_roll(a)).collect();
    assert_eq!(
        rolls.len(),
        accounts.len(),
        "two accounts share a wire roll"
    );
    let shapes: HashSet<Vec<u16>> = accounts
        .iter()
        .map(|a| offered_ciphers(&hello(&layer, a)))
        .collect();
    assert!(
        shapes.len() >= 2,
        "every account offered one suite order; the roll has no effect"
    );

    // The roll, not the identity string, decides: even and odd rolls differ.
    let even = accounts
        .iter()
        .find(|a| layer.wire_roll(a).is_multiple_of(2))
        .expect("an even roll among four accounts");
    let odd = accounts
        .iter()
        .find(|a| !layer.wire_roll(a).is_multiple_of(2))
        .expect("an odd roll among four accounts");
    let (first, second) = (
        offered_ciphers(&hello(&layer, even)),
        offered_ciphers(&hello(&layer, odd)),
    );
    assert_ne!(first, second);
    assert_eq!(first[..3], [second[1], second[0], second[2]]);

    // A rolled-back layer builds no fingerprint profile at all.
    let off = StealthLayer::new(StealthConfig {
        enabled: false,
        ..StealthConfig::default()
    });
    assert!(off.tls_config("account-a").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t6_the_mock_upstream_accepts_the_identity() {
    // SAFETY: this is the first read of the STEALTH_* family in this test binary, so no
    // other thread can observe the change. Pacing is verified in t5 and a transport test
    // must not sleep through it.
    unsafe { std::env::set_var("STEALTH_PACE", "off") };

    let gateway = Gateway::configure(Scenario::Simple, ACCOUNT, |_| {}).await;
    let response = gateway
        .post(
            "/v1/chat/completions",
            json!({
                "model": "glm-5.3",
                "messages": [{"role": "user", "content": "Hello."}],
                "stream": false,
            }),
        )
        .await;
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["object"], "chat.completion");

    let audit = gateway.mock.audit();
    assert_eq!(audit.registrations.len(), 1, "{:?}", audit.registrations);
    let registration = &audit.registrations[0];
    assert_eq!(registration["platform"], std::env::consts::OS);
    assert_eq!(registration["clientPlatform"], std::env::consts::OS);
    assert_eq!(
        registration["clientType"],
        format!("{}-connector", std::env::consts::OS)
    );
    assert_eq!(registration["notificationEnabled"], false);

    let stealth = today_codex_gateway::today::stealth::global();
    let machine_id = registration["clientMachineId"].as_str().unwrap();
    let registered: Vec<String> = (0..3)
        .map(|slot| stealth.persona_for_slot(ACCOUNT, slot).machine_id)
        .collect();
    assert!(
        registered.iter().any(|slot| slot == machine_id),
        "{machine_id} is not one of the pool personas {registered:?}"
    );
    assert!(audit.ws_opened >= 1, "the session never opened a WebSocket");
    gateway.server.shutdown().await.unwrap();
}

mod common;

use std::time::Duration;

use common::{
    gateway::wait_until,
    mock_today_server::{Faults, MockToday},
};
use reqwest::StatusCode;
use serde_json::{Value, json};
use today_codex_gateway::{
    bridge::{
        NormalizedMessage, NormalizedTool, NormalizedTurnRequest, ToolChoiceSpec, ToolKind,
        tool_mapper::ToolMapper,
    },
    security::secret_store::{SecretStore, StorageMode},
    today::{
        account_pool::AccountStatus,
        auth::TodayAuth,
        http_client::{MessagePart, SendMessage, TodayHttpClient},
        ws_client::TodayWsClient,
    },
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn model_switch_and_post_are_atomic_per_account() {
    let mock = MockToday::start(Faults {
        message_delay_ms: 50,
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let config = mock.config(dir.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "a", 3_600);
    let http = TodayHttpClient::new(&config).unwrap();
    let mut requests = Vec::new();
    for (index, model) in [
        "glm-5.3",
        "deepseek-v4.1-flash",
        "minimax-m31-flash",
        "glm-5.3",
    ]
    .into_iter()
    .enumerate()
    {
        let accounts = manager.accounts().clone();
        let http = http.clone();
        requests.push(tokio::spawn(async move {
            accounts
                .run_with_model_lock("a", model, move |jwt| {
                    let http = http.clone();
                    async move {
                        http.send_message(&jwt, "test-device", &post(&index.to_string(), model))
                            .await
                    }
                })
                .await
                .unwrap();
        }));
    }
    for request in requests {
        request.await.unwrap();
    }
    let audit = mock.audit();
    assert_eq!(audit.requests.len(), 4);
    for request in &audit.requests {
        let requested = request.payload["body"]["parts"][0]["text"]
            .as_str()
            .unwrap();
        assert_eq!(
            request.observed_model.as_deref(),
            Some(format!("model.{requested}").as_str())
        );
    }
    for (index, line) in audit.model_log.iter().enumerate() {
        if let Some(model) = line.strip_prefix("POST start ") {
            assert_eq!(audit.model_log[index + 1], format!("POST end {model}"));
        }
    }
}

#[tokio::test]
async fn cancelling_the_waiter_keeps_the_model_locked_until_post_finishes() {
    let mock = MockToday::start(Faults {
        message_delay_ms: 100,
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let config = mock.config(dir.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "a", 3_600);
    let http = TodayHttpClient::new(&config).unwrap();
    let first = {
        let accounts = manager.accounts().clone();
        let http = http.clone();
        tokio::spawn(async move {
            accounts
                .run_with_model_lock("a", "glm-5.3", move |jwt| {
                    let http = http.clone();
                    async move {
                        http.send_message(&jwt, "test-device", &post("1", "one"))
                            .await
                    }
                })
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while !mock
            .audit()
            .model_log
            .iter()
            .any(|line| line.starts_with("POST start"))
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    first.abort();
    manager
        .accounts()
        .run_with_model_lock("a", "deepseek-v4.1-flash", move |jwt| {
            let http = http.clone();
            async move {
                http.send_message(&jwt, "test-device", &post("2", "two"))
                    .await
            }
        })
        .await
        .unwrap();
    assert_eq!(
        mock.audit().model_log,
        [
            "PUT a model.glm-5.3",
            "POST start a model.glm-5.3",
            "POST end a model.glm-5.3",
            "PUT a model.deepseek-v4.1-flash",
            "POST start a model.deepseek-v4.1-flash",
            "POST end a model.deepseek-v4.1-flash",
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn early_jwt_refresh_is_single_flight_and_persisted() {
    let mock = MockToday::start(Faults::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let config = mock.config(dir.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "refresh", 599);
    let mut requests = Vec::new();
    for _ in 0..16 {
        let accounts = manager.accounts().clone();
        requests.push(tokio::spawn(async move {
            accounts.jwt("refresh").await.unwrap()
        }));
    }
    for request in requests {
        assert_eq!(request.await.unwrap(), "fresh-refresh");
    }
    assert_eq!(mock.audit().exchanges["refresh"], 1);
    let reopened = mock.manager(&config);
    assert_eq!(
        reopened.accounts().jwt("refresh").await.unwrap(),
        "fresh-refresh"
    );
    assert_eq!(mock.audit().exchanges["refresh"], 1);
}

#[tokio::test]
async fn refresh_429_and_403_remove_accounts_from_selection() {
    let mock = MockToday::start(Faults {
        rate_limited_account: Some("limited".into()),
        expired_account: Some("expired".into()),
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "limited", 300);
    MockToday::add_account(&manager, "expired", 300);
    MockToday::add_account(&manager, "other", 3_600);
    let limited = manager.accounts().jwt("limited").await;
    // The global breaker prevents a second identity from reaching the same egress.
    let expired = manager.accounts().jwt("expired").await;
    assert_eq!(
        expired.err().unwrap().kind,
        today_codex_gateway::today::http_client::HttpErrorKind::Unavailable
    );
    let isolated_mock = MockToday::start(Faults {
        expired_account: Some("expired".into()),
        ..Faults::default()
    })
    .await;
    let isolated_dir = tempfile::tempdir().unwrap();
    let isolated = isolated_mock.manager(&isolated_mock.config(isolated_dir.path()));
    MockToday::add_account(&isolated, "expired", 300);
    let expired = isolated.accounts().jwt("expired").await;
    assert_eq!(
        limited.err().unwrap().status,
        Some(StatusCode::TOO_MANY_REQUESTS)
    );
    assert_eq!(expired.err().unwrap().status, Some(StatusCode::FORBIDDEN));
    let accounts = manager.accounts().snapshots();
    let limited = accounts.iter().find(|a| a.account_id == "limited").unwrap();
    assert_eq!(limited.status, AccountStatus::Cooldown);
    assert!(limited.cooldown_until.is_some());
    assert_eq!(
        isolated.accounts().snapshots()[0].status,
        AccountStatus::AuthExpired
    );
    manager.accounts().remove_account("expired").unwrap();
    assert_eq!(
        manager
            .accounts()
            .select_account("glm-5.3", Some("limited"))
            .as_deref(),
        Some("other")
    );
}

#[tokio::test]
async fn rejected_first_post_stops_without_switching_accounts() {
    let mock = MockToday::start(Faults {
        rate_limited_message_account: Some("limited".into()),
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "limited", 3_600);
    MockToday::add_account(&manager, "ready", 3_600);
    let error = manager
        .dispatch_turn(NormalizedTurnRequest {
            preferred_account_id: Some("limited".into()),
            messages: vec![NormalizedMessage::new("user", "hello")],
            ..NormalizedTurnRequest::default()
        })
        .await
        .err()
        .expect("429 should end this request");
    assert_eq!(error.status, Some(StatusCode::TOO_MANY_REQUESTS));
    let audit = mock.audit();
    assert!(audit.requests.is_empty());
    assert_eq!(audit.registrations.len(), 1);
    assert_eq!(
        manager
            .accounts()
            .snapshots()
            .iter()
            .find(|account| account.account_id == "limited")
            .unwrap()
            .status,
        AccountStatus::Cooldown
    );
}

#[tokio::test]
async fn selects_model_affinity_then_quota_and_honors_preferred_account() {
    let mock = MockToday::start(Faults::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let config = mock.config(dir.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "low-usage", 3_600);
    MockToday::add_account(&manager, "high-usage", 3_600);
    let accounts = manager.accounts();
    for id in ["low-usage", "high-usage"] {
        accounts.refresh_pricing(id).await.unwrap();
    }
    assert_eq!(
        accounts.select_account("glm-5.3", None).as_deref(),
        Some("low-usage")
    );
    accounts
        .run_with_model_lock("high-usage", "glm-5.3", |_| async { Ok(()) })
        .await
        .unwrap();
    assert_eq!(
        accounts.select_account("glm-5.3", None).as_deref(),
        Some("high-usage")
    );
    assert_eq!(
        accounts
            .select_account("glm-5.3", Some("low-usage"))
            .as_deref(),
        Some("low-usage")
    );
    let token = accounts.jwt("low-usage").await.unwrap();
    assert!(
        TodayHttpClient::new(&config)
            .unwrap()
            .get_pricing_resets(&token)
            .await
            .unwrap()["resets"]
            .is_array()
    );
}

#[tokio::test]
async fn concurrent_catalogs_use_distinct_leases_and_resync_after_restart() {
    let mock = MockToday::start(Faults::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = mock.config(dir.path());
    config.max_devices_per_account = 2;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "a", 3_600);
    let jwt = manager.accounts().jwt("a").await.unwrap();
    let http = TodayHttpClient::new(&config).unwrap();
    let first = mapper("alpha");
    let second = mapper("beta");
    let connect = |mapper: ToolMapper| {
        let devices = manager.devices().clone();
        let jwt = jwt.clone();
        let config = config.clone();
        let http = http.clone();
        async move {
            let mut lease = devices
                .acquire("a", &jwt, &mapper.tools_hash)
                .await
                .unwrap();
            let ws = TodayWsClient::connect(&config, &http, &jwt, lease.device_id())
                .await
                .unwrap();
            lease.sync_tools(&jwt, &mapper).await.unwrap();
            (lease, ws)
        }
    };
    let ((a, ws_a), (b, ws_b)) = tokio::join!(connect(first.clone()), connect(second.clone()));
    assert_ne!(a.device_id(), b.device_id());
    assert!(
        manager
            .devices()
            .acquire("a", &jwt, &first.tools_hash)
            .await
            .is_err()
    );
    let audit = mock.audit();
    assert_eq!(audit.registrations.len(), 2);
    assert_ne!(
        audit.registrations[0]["clientMachineId"],
        audit.registrations[1]["clientMachineId"]
    );
    assert_ne!(
        audit.registrations[0]["name"],
        audit.registrations[1]["name"]
    );
    for (lease, name) in [(&a, "codex__alpha"), (&b, "codex__beta")] {
        let catalog = &audit.tool_catalogs[lease.device_id()];
        assert_eq!(catalog.len(), 1);
        assert_eq!(catalog[0]["tools"][0]["capabilityId"], name);
        assert_eq!(
            catalog[0]["connectorSnapshot"]["connectors"][0]["connectorId"],
            name
        );
    }
    let id = a.device_id().to_owned();
    drop((ws_a, ws_b, b));
    a.release();
    drop(manager);
    let reopened = mock.manager(&config);
    let mut lease = reopened
        .devices()
        .acquire("a", &jwt, &first.tools_hash)
        .await
        .unwrap();
    assert_eq!(lease.device_id(), id);
    let _ws = TodayWsClient::connect(&config, &http, &jwt, &id)
        .await
        .unwrap();
    lease.sync_tools(&jwt, &first).await.unwrap();
    assert_eq!(mock.audit().registrations.len(), 2);
    assert_eq!(mock.audit().tool_catalogs[&id].len(), 2);
    lease.sync_tools(&jwt, &first).await.unwrap();
    assert_eq!(mock.audit().tool_catalogs[&id].len(), 2);
}

#[tokio::test]
async fn empty_requests_preserve_catalog_and_rehello_forces_another_put() {
    let mock = MockToday::start(Faults::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = mock.config(dir.path());
    config.max_devices_per_account = 1;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "a", 3_600);
    let jwt = manager.accounts().jwt("a").await.unwrap();
    let http = TodayHttpClient::new(&config).unwrap();
    let tools = mapper("alpha");
    let empty = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let mut lease = manager
        .devices()
        .acquire("a", &jwt, &tools.tools_hash)
        .await
        .unwrap();
    let id = lease.device_id().to_owned();
    let ws = TodayWsClient::connect(&config, &http, &jwt, &id)
        .await
        .unwrap();
    lease.sync_tools(&jwt, &tools).await.unwrap();
    lease.sync_tools(&jwt, &empty).await.unwrap();
    assert_eq!(mock.audit().tool_catalogs[&id].len(), 1);
    drop(ws);
    wait_until(|| mock.audit().ws_closed == 1).await;
    lease.release();

    // Even when every slot has held a workspace catalog, text-only requests
    // can reuse a slot without publishing an empty replacement catalog.
    let mut lease = manager
        .devices()
        .acquire("a", &jwt, &empty.tools_hash)
        .await
        .unwrap();
    assert_eq!(lease.device_id(), id);
    let ws = TodayWsClient::connect(&config, &http, &jwt, &id)
        .await
        .unwrap();
    lease.sync_tools(&jwt, &empty).await.unwrap();
    assert_eq!(mock.audit().tool_catalogs[&id].len(), 1);
    lease.sync_tools(&jwt, &tools).await.unwrap();
    assert_eq!(mock.audit().tool_catalogs[&id].len(), 2);
    drop(ws);
    wait_until(|| mock.audit().ws_closed == 2).await;
    let _ws = TodayWsClient::connect(&config, &http, &jwt, &id)
        .await
        .unwrap();
    lease.invalidate_tool_sync().await;
    lease.sync_tools(&jwt, &tools).await.unwrap();
    let audit = mock.audit();
    assert_eq!(audit.tool_catalogs[&id].len(), 3);
    assert!(
        audit.tool_catalogs[&id]
            .iter()
            .all(|catalog| { catalog["tools"][0]["capabilityId"] == "codex__alpha" })
    );
}

#[tokio::test]
async fn legacy_slots_get_unique_names_without_changing_machine_or_device_id() {
    let mock = MockToday::start(Faults::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let config = mock.config(dir.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "a", 3_600);
    let jwt = manager.accounts().jwt("a").await.unwrap();
    let tools = mapper("alpha");
    let lease = manager
        .devices()
        .acquire("a", &jwt, &tools.tools_hash)
        .await
        .unwrap();
    let id = lease.device_id().to_owned();
    lease.release();
    manager.shutdown().await;
    drop(manager);
    let store = SecretStore::new(dir.path().join("devices.json"), StorageMode::Plain);
    let mut legacy: Value = store.load().unwrap().unwrap();
    legacy["a"][0]
        .as_object_mut()
        .unwrap()
        .remove("registration_version");
    store.save(&legacy).unwrap();

    let manager = mock.manager(&config);
    let lease = manager
        .devices()
        .acquire("a", &jwt, &tools.tools_hash)
        .await
        .unwrap();
    assert_eq!(lease.device_id(), id);
    let audit = mock.audit();
    assert_eq!(audit.registrations.len(), 2);
    assert_eq!(
        audit.registrations[0]["clientMachineId"],
        audit.registrations[1]["clientMachineId"]
    );
    // The same identity, re-registered: the machine id above and the name the persona of
    // this slot owns. Legacy names carried a bracketed suffix from the retired connector
    // format; the identity layer names a device once, per slot, and keeps it.
    let stealth = today_codex_gateway::today::stealth::global();
    let persona = stealth.persona_for_slot("a", 0);
    assert_eq!(
        audit.registrations[1]["name"].as_str().unwrap(),
        persona.device_name
    );
    assert_ne!(
        persona.device_name,
        stealth.persona_for_slot("a", 1).device_name
    );
}

#[tokio::test]
async fn otp_reads_secure_set_cookie_without_following_redirect() {
    let mock = MockToday::start(Faults::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let auth = TodayAuth::new(&mock.config(dir.path())).unwrap();
    let phone = String::from("+8600000000000");
    auth.send_phone_otp(&phone).await.unwrap();
    let verified = auth.verify_phone_otp(&phone, "123456").await.unwrap();
    assert_eq!(verified.session_cookie.token(), "otp-session");
    assert!(
        verified
            .session_cookie
            .header_value()
            .starts_with("__Secure-")
    );
    assert_eq!(verified.token.as_deref(), Some("otp-token"));
    assert_eq!(
        auth.exchange_jwt(&verified.session_cookie)
            .await
            .unwrap()
            .token,
        "fresh-otp-session"
    );
}

fn post(id: &str, text: &str) -> SendMessage {
    SendMessage {
        client_message_id: id.into(),
        conversation_id: None,
        parts: vec![MessagePart::Text { text: text.into() }],
    }
}

fn mapper(name: &str) -> ToolMapper {
    ToolMapper::new(
        &[NormalizedTool {
            name: name.into(),
            namespace: None,
            description: String::new(),
            kind: ToolKind::Function,
            parameters: json!({"type": "object"}),
            format: None,
        }],
        &ToolChoiceSpec::Auto,
        false,
    )
    .unwrap()
}

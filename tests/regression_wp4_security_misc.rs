mod common;

use std::{
    net::{IpAddr, Ipv4Addr},
    time::Duration,
};

use common::{
    gateway::Gateway,
    mock_today_server::{Faults, MockToday, Scenario},
};
use serde_json::{Value, json};
use today_codex_gateway::{
    bridge::{
        NormalizedTool, ToolChoiceSpec, ToolKind,
        tool_mapper::{ToolMapper, clean_schema},
    },
    config::GatewayConfig,
    today::{http_client::TodayHttpClient, ws_client::TodayWsClient},
};

#[tokio::test]
async fn f08_removing_account_during_inflight_tool_catalog_sync_does_not_panic() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults {
        tools_delay_ms: Some(150),
        ..Faults::default()
    })
    .await;
    let config = mock.config(dir.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "acct", 3_600);

    let mapper = ToolMapper::new(
        &[NormalizedTool {
            name: "exec_command".into(),
            namespace: None,
            kind: ToolKind::Function,
            description: "test".into(),
            parameters: json!({"type": "object"}),
            format: None,
        }],
        &ToolChoiceSpec::Auto,
        false,
    )
    .unwrap();
    let jwt = manager.accounts().jwt("acct").await.unwrap();
    let mut lease = manager
        .devices()
        .acquire("acct", &jwt, &mapper.tools_hash)
        .await
        .unwrap();
    let http = TodayHttpClient::new(&config).unwrap();
    let _ws = TodayWsClient::connect(&config, &http, &jwt, lease.device_id())
        .await
        .unwrap();

    let sync_task = tokio::spawn(async move {
        let res = lease.sync_tools(&jwt, &mapper).await;
        (res, lease)
    });

    tokio::time::sleep(Duration::from_millis(40)).await;
    manager.accounts().remove_account("acct").unwrap();
    manager.devices().remove_account("acct").unwrap();

    let (_res, lease) = sync_task
        .await
        .expect("in-flight sync_tools must not panic when account is removed");
    drop(lease);
    assert!(manager.devices().snapshots("acct").is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn f09_untrusted_host_returns_403_on_v1_responses() {
    let gw = Gateway::start(Scenario::Simple).await;
    let response = gw
        .client
        .post(gw.url("/v1/responses"))
        .header("Host", "review-untrusted.invalid:8787")
        .header("Origin", "http://review-untrusted.invalid:8787")
        .json(&json!({"model": "glm-5.3", "input": "local mock request", "stream": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 403);
    let _: Value = response.json().await.unwrap();
    gw.server.shutdown().await.unwrap();
}

#[test]
fn f09_non_loopback_without_api_key_is_rejected() {
    let config = GatewayConfig {
        host: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        api_key: None,
        ..GatewayConfig::default()
    };
    assert!(
        config.validate().is_err(),
        "non-loopback bind without api_key must be rejected"
    );
}

#[test]
fn schema_clean_preserves_dollar_id_in_data_keywords() {
    let schema = json!({
        "type": "object",
        "properties": {
            "const_val": { "const": { "$id": "literal-const", "kind": "widget" } },
            "enum_val": { "enum": [{ "$id": "literal-enum" }] },
            "default_val": { "default": { "$id": "literal-default" } },
            "examples_val": { "examples": [{ "$id": "literal-example" }] }
        }
    });
    let cleaned = clean_schema(&schema);
    assert_eq!(
        cleaned["properties"]["const_val"]["const"]["$id"],
        "literal-const"
    );
    assert_eq!(
        cleaned["properties"]["enum_val"]["enum"][0]["$id"],
        "literal-enum"
    );
    assert_eq!(
        cleaned["properties"]["default_val"]["default"]["$id"],
        "literal-default"
    );
    assert_eq!(
        cleaned["properties"]["examples_val"]["examples"][0]["$id"],
        "literal-example"
    );
}

#[tokio::test]
async fn f08_draining_blocks_new_acquires_and_cleans_up_on_last_release() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults::default()).await;
    let config = mock.config(dir.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "acct", 3_600);

    let jwt = manager.accounts().jwt("acct").await.unwrap();
    let lease = manager
        .devices()
        .acquire("acct", &jwt, "hash-a")
        .await
        .unwrap();

    manager.devices().remove_account("acct").unwrap();
    assert!(manager.devices().is_draining("acct"));
    assert!(manager.devices().snapshots("acct").is_empty());

    let err = match manager.devices().try_acquire("acct", &jwt, "hash-b").await {
        Ok(_) => panic!("draining account must reject new device acquisitions"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("removed"));

    drop(lease);
    assert!(!manager.devices().is_draining("acct"));
    assert!(manager.devices().snapshots("acct").is_empty());
    let raw = std::fs::read_to_string(dir.path().join("devices.json")).unwrap();
    assert!(!raw.contains("\"acct\""));
    manager.shutdown().await;
}

#[tokio::test]
async fn health_live_and_ready_reflect_account_and_slot_availability() {
    let gw = Gateway::configure(Scenario::Simple, "acct", |cfg| {
        cfg.max_devices_per_account = 1;
    })
    .await;

    let live: Value = gw
        .client
        .get(gw.url("/health/live"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(live["status"], "ok");
    assert_eq!(live["live"], true);

    let ready_resp = gw.client.get(gw.url("/health/ready")).send().await.unwrap();
    assert_eq!(ready_resp.status().as_u16(), 200);
    let ready_body: Value = ready_resp.json().await.unwrap();
    assert_eq!(ready_body["ready"], true);
    assert_eq!(ready_body["active_accounts"], 1);
    assert_eq!(ready_body["available_slots"], 1);

    let health_body: Value = gw
        .client
        .get(gw.url("/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(health_body["live"], true);
    assert_eq!(health_body["ready"], true);

    // Exhaust the single slot so readiness becomes 503
    let jwt = gw.manager.accounts().jwt("acct").await.unwrap();
    let lease = gw
        .manager
        .devices()
        .acquire("acct", &jwt, "hash-busy")
        .await
        .unwrap();
    let busy_resp = gw.client.get(gw.url("/health/ready")).send().await.unwrap();
    assert_eq!(busy_resp.status().as_u16(), 503);
    let busy_body: Value = busy_resp.json().await.unwrap();
    assert_eq!(busy_body["ready"], false);
    assert_eq!(busy_body["available_slots"], 0);
    drop(lease);

    // Remove the only account -> 503 no active account
    gw.manager.accounts().remove_account("acct").unwrap();
    let no_acct_resp = gw.client.get(gw.url("/health/ready")).send().await.unwrap();
    assert_eq!(no_acct_resp.status().as_u16(), 503);
    let no_acct_body: Value = no_acct_resp.json().await.unwrap();
    assert_eq!(no_acct_body["ready"], false);
    assert_eq!(no_acct_body["active_accounts"], 0);

    gw.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn health_details_require_key_when_configured_and_trusted_host() {
    for host in ["127.0.0.1", "0.0.0.0"] {
        let gw = Gateway::configure(Scenario::Simple, "private-account", |cfg| {
            cfg.api_key = Some("health-test-key".into());
            cfg.host = host.parse().unwrap();
        })
        .await;
        for key in [None, Some("wrong-key")] {
            let mut request = gw.client.get(gw.url("/health"));
            if let Some(key) = key {
                request = request.bearer_auth(key);
            }
            let response = request.send().await.unwrap();
            assert_eq!(response.status().as_u16(), 200);
            let body: Value = response.json().await.unwrap();
            let fields = body.as_object().unwrap();
            assert_eq!(fields.len(), 4);
            for key in ["status", "live", "ready", "active_sessions"] {
                assert!(fields.contains_key(key));
            }
        }
        for (header, value) in [
            ("authorization", "bEaReR health-test-key"),
            ("x-api-key", "health-test-key"),
        ] {
            let response = gw
                .client
                .get(gw.url("/health"))
                .header(header, value)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), 200);
            let body: Value = response.json().await.unwrap();
            assert_eq!(body["accounts"].as_array().unwrap().len(), 1);
            assert!(body["accounts"][0]["account_id"].is_string());
            assert!(body["version"].is_string());
        }
        let response = gw
            .client
            .get(gw.url("/health"))
            .header("host", "evil.example")
            .bearer_auth("health-test-key")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 403);
        for path in ["/health/live", "/health/ready"] {
            assert_eq!(
                gw.client
                    .get(gw.url(path))
                    .header("host", "evil.example")
                    .send()
                    .await
                    .unwrap()
                    .status()
                    .as_u16(),
                200
            );
        }
        gw.server.shutdown().await.unwrap();
    }
    let gw = Gateway::start(Scenario::Simple).await;
    for host in ["localhost", "127.0.0.1", "[::1]"] {
        let body: Value = gw
            .client
            .get(gw.url("/health"))
            .header("host", host)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(body["accounts"].is_array());
    }
    gw.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_host_is_forbidden_on_health_api_and_ui() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let gw = Gateway::start(Scenario::Simple).await;
    for path in ["/health", "/v1/models", "/ui", "/ui/api/config"] {
        let mut socket = tokio::net::TcpStream::connect(gw.server.address)
            .await
            .unwrap();
        socket
            .write_all(format!("GET {path} HTTP/1.0\r\nConnection: close\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(5), socket.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with("HTTP/1.0 403"), "{path}: {response}");
        assert!(response.contains("forbidden_host"));
    }
    gw.server.shutdown().await.unwrap();
}

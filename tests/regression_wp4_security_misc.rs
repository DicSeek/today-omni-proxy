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
#[ignore = "pending WP4: F08"]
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
#[ignore = "pending WP4: F09"]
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
#[ignore = "pending WP4: F09"]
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
#[ignore = "pending WP4: schema"]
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

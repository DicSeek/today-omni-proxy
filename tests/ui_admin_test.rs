mod common;

use std::net::{IpAddr, Ipv4Addr};

use axum::http::{StatusCode, header};
use chrono::Utc;
use reqwest::{Client, redirect::Policy};
use serde_json::{Value, json};
use tempfile::TempDir;
use today_codex_gateway::{
    server::{GatewayState, build_router, start_test_server},
    today::{
        auth::{JwtCredential, parse_session_cookie_input},
        session_actor::SessionManager,
    },
};
use tokio::net::TcpListener;

use common::{
    gateway::Gateway,
    mock_today_server::{Faults, MockToday, Scenario},
};

fn extract_csrf_token(html: &str) -> String {
    let marker = r#"<meta name="today-ui-token" content=""#;
    let start = html
        .find(marker)
        .expect("HTML must contain today-ui-token meta")
        + marker.len();
    let end = html[start..]
        .find('"')
        .expect("meta content attribute must be closed");
    html[start..start + end].to_owned()
}

#[tokio::test]
async fn ui_json_rejections_distinguish_size_media_type_and_invalid_json() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let html = gateway
        .client
        .get(gateway.url("/ui"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let csrf = extract_csrf_token(&html);
    for (content_type, body, status, code, message) in [
        (
            "application/json",
            "x".repeat(1024 * 1024 + 1),
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "1 MiB",
        ),
        (
            "text/plain",
            "{}".into(),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
            "application/json",
        ),
        (
            "application/json",
            "{".into(),
            StatusCode::BAD_REQUEST,
            "invalid_json",
            "JSON",
        ),
    ] {
        let response = gateway
            .client
            .post(gateway.url("/ui/api/accounts/send-otp"))
            .header("X-Today-UI-Token", &csrf)
            .header(header::CONTENT_TYPE, content_type)
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["error"]["code"], code);
        assert!(body["error"]["message"].as_str().unwrap().contains(message));
    }
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ui_root_redirects_and_serves_secure_html() {
    let gw = Gateway::start(Scenario::Simple).await;
    let client = Client::builder().redirect(Policy::none()).build().unwrap();

    let root = client.get(gw.url("/")).send().await.unwrap();
    assert_eq!(root.status(), StatusCode::FOUND);
    assert_eq!(
        root.headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
        "/ui"
    );

    let ui = client.get(gw.url("/ui")).send().await.unwrap();
    assert_eq!(ui.status(), StatusCode::OK);
    let content_type = ui
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(content_type.starts_with("text/html; charset=utf-8"));
    assert_eq!(
        ui.headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap(),
        "no-store"
    );
    assert_eq!(
        ui.headers()
            .get(header::X_FRAME_OPTIONS)
            .unwrap()
            .to_str()
            .unwrap(),
        "DENY"
    );

    let html = ui.text().await.unwrap();
    let token = extract_csrf_token(&html);
    assert_eq!(token.len(), 64);
    assert!(!html.contains("__TODAY_UI_CSRF_TOKEN__"));

    gw.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ui_observability_exposes_usage_source_and_session_diagnostics() {
    let gw = Gateway::start(Scenario::Simple).await;
    let response = gw
        .post(
            "/v1/responses",
            json!({"model": "glm-5.3", "input": "Show request metrics"}),
        )
        .await;
    assert_eq!(response.headers()["x-today-usage-source"], "upstream");
    let _: Value = response.json().await.unwrap();

    let snapshot: Value = gw
        .client
        .get(gw.url("/ui/api/observability"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let request = &snapshot["recent_requests"][0];
    assert_eq!(request["usage_source"], "upstream");
    assert_eq!(request["rebuild_reason"], "none");
    assert_eq!(request["context_attachment_bytes"], 0);
    assert_eq!(request["rebuild_count"], 0);
    assert_eq!(request["loop_warning"], false);
    gw.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ui_status_redacts_secrets_and_returns_accounts() {
    let api_key = "gw-secret-key-98765";
    let gw = Gateway::configure(Scenario::Simple, "fixture-account", |cfg| {
        cfg.api_key = Some(api_key.into());
    })
    .await;
    gw.manager
        .accounts()
        .upsert_account(
            "work",
            parse_session_cookie_input("better-auth.session_token=secret-session-tok").unwrap(),
            Some(JwtCredential {
                token: "eyJ.secret.jwt".into(),
                expires_at: Utc::now() + chrono::TimeDelta::hours(1),
            }),
        )
        .unwrap();

    let resp = gw
        .client
        .get(gw.url("/ui/api/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let text = resp.text().await.unwrap();
    assert!(!text.contains(api_key));
    assert!(!text.contains("secret-session-tok"));
    assert!(!text.contains("eyJ.secret.jwt"));

    let body: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(body["api_key_enabled"], true);
    assert_eq!(body["recommended_model"], "deepseek-v4.1-flash");
    assert!(
        body["codex_config_toml"]
            .as_str()
            .unwrap()
            .contains("env_key = \"TODAY_GW_API_KEY\"")
    );
    let accounts = body["accounts"].as_array().unwrap();
    let work = accounts
        .iter()
        .find(|acc| acc["id"] == "work")
        .expect("work account should be listed");
    assert_eq!(work["label"], "work");
    assert_eq!(work["status"], "active");

    gw.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn ui_enforces_csrf_and_dns_rebinding_and_non_loopback_guards() {
    let gw = Gateway::start(Scenario::Simple).await;

    // Missing CSRF token on POST / DELETE -> 403
    let missing_csrf = gw
        .client
        .post(gw.url("/ui/api/accounts/send-otp"))
        .json(&json!({ "phone": "+8613800138000" }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_csrf.status(), StatusCode::FORBIDDEN);

    let wrong_csrf = gw
        .client
        .post(gw.url("/ui/api/accounts/send-otp"))
        .header("X-Today-UI-Token", "wrong-token")
        .json(&json!({ "phone": "+8613800138000" }))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_csrf.status(), StatusCode::FORBIDDEN);

    let del_no_csrf = gw
        .client
        .delete(gw.url("/ui/api/accounts/fixture-account"))
        .send()
        .await
        .unwrap();
    assert_eq!(del_no_csrf.status(), StatusCode::FORBIDDEN);

    // DNS Rebinding Host check -> 403
    let evil_host = gw
        .client
        .get(gw.url("/ui/api/status"))
        .header(header::HOST, "evil.example.com:8787")
        .send()
        .await
        .unwrap();
    assert_eq!(evil_host.status(), StatusCode::FORBIDDEN);

    gw.server.shutdown().await.unwrap();

    // Non-loopback without api_key -> 403
    let mock = MockToday::start(Faults::default()).await;
    let dir = TempDir::new().unwrap();
    let mut cfg = mock.config(dir.path());
    let manager = mock.manager(&cfg);
    cfg.host = IpAddr::V4(Ipv4Addr::UNSPECIFIED);
    cfg.api_key = None;
    let app_no_key = build_router(GatewayState::new(cfg.clone(), manager));
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = listener1.local_addr().unwrap();
    let task1 = tokio::spawn(async move { axum::serve(listener1, app_no_key).await.unwrap() });

    let client = Client::new();
    let resp = client
        .get(format!("http://{addr1}/ui/api/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    task1.abort();

    // Non-loopback with api_key -> requires Bearer/x-api-key
    cfg.api_key = Some("lan-secret".into());
    let manager2 = mock.manager(&cfg);
    let app_with_key = build_router(GatewayState::new(cfg, manager2));
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let task2 = tokio::spawn(async move { axum::serve(listener2, app_with_key).await.unwrap() });

    let unauth = client
        .get(format!("http://{addr2}/ui"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let authed = client
        .get(format!("http://{addr2}/ui"))
        .header(header::AUTHORIZATION, "Bearer lan-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(authed.status(), StatusCode::OK);
    task2.abort();
}

#[tokio::test]
async fn ui_end_to_end_account_lifecycle_and_probe_tools() {
    let mock = MockToday::start(Faults {
        scenario: Scenario::Probe,
        ..Faults::default()
    })
    .await;
    let dir = TempDir::new().unwrap();
    let cfg = mock.config(dir.path());
    let manager: SessionManager = mock.manager(&cfg);
    let server = start_test_server(GatewayState::new(cfg, manager.clone()))
        .await
        .unwrap();

    let client = Client::new();
    let base = format!("http://{}", server.address);

    let ui_html = client
        .get(format!("{base}/ui"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let csrf = extract_csrf_token(&ui_html);

    // 1. send-otp
    let send_resp = client
        .post(format!("{base}/ui/api/accounts/send-otp"))
        .header("X-Today-UI-Token", &csrf)
        .json(&json!({ "phone": "+8613800138000" }))
        .send()
        .await
        .unwrap();
    assert_eq!(send_resp.status(), StatusCode::OK);
    let duplicate_otp = client
        .post(format!("{base}/ui/api/accounts/send-otp"))
        .header("X-Today-UI-Token", &csrf)
        .json(&json!({ "phone": "+8613800138000" }))
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate_otp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(duplicate_otp.headers().get("retry-after").unwrap(), "60");

    // 2. verify-otp
    let verify_resp = client
        .post(format!("{base}/ui/api/accounts/verify-otp"))
        .header("X-Today-UI-Token", &csrf)
        .json(&json!({ "phone": "+8613800138000", "code": "123456", "label": "otp-user" }))
        .send()
        .await
        .unwrap();
    assert_eq!(verify_resp.status(), StatusCode::OK);
    let verify_text = verify_resp.text().await.unwrap();
    assert!(!verify_text.contains("+8613800138000"));
    assert!(!verify_text.contains("eyJ"));
    let verify_json: Value = serde_json::from_str(&verify_text).unwrap();
    assert_eq!(verify_json["account"]["id"], "otp-user");

    // 3. cookie import
    let cookie_secret = "cookie-secret-xyz-123";
    let cookie_resp = client
        .post(format!("{base}/ui/api/accounts/cookie"))
        .header("X-Today-UI-Token", &csrf)
        .json(&json!({
            "cookie": format!("better-auth.session_token={cookie_secret}"),
            "label": "cookie-user"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cookie_resp.status(), StatusCode::OK);
    let cookie_text = cookie_resp.text().await.unwrap();
    assert!(!cookie_text.contains(cookie_secret));
    let cookie_json: Value = serde_json::from_str(&cookie_text).unwrap();
    assert_eq!(cookie_json["account"]["id"], "cookie-user");

    // 4. refresh-quota
    let refresh_resp = client
        .post(format!("{base}/ui/api/accounts/refresh-quota"))
        .header("X-Today-UI-Token", &csrf)
        .json(&json!({ "account_id": null }))
        .send()
        .await
        .unwrap();
    assert_eq!(refresh_resp.status(), StatusCode::OK);
    let refresh_json: Value = refresh_resp.json().await.unwrap();
    assert_eq!(refresh_json["accounts"].as_array().unwrap().len(), 2);

    // 5. probe-tools E2E
    let probe_resp = client
        .post(format!("{base}/ui/api/probe-tools"))
        .header("X-Today-UI-Token", &csrf)
        .json(&json!({
            "account": "otp-user",
            "model": "deepseek-v4.1-flash",
            "timeout_sec": 10
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(probe_resp.status(), StatusCode::OK);
    let probe_json: Value = probe_resp.json().await.unwrap();
    assert_eq!(probe_json["success"], true);
    assert!(!probe_json["timings"].as_array().unwrap().is_empty());

    // 6. DELETE account
    let del_resp = client
        .delete(format!("{base}/ui/api/accounts/cookie-user"))
        .header("X-Today-UI-Token", &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);

    let del_again = client
        .delete(format!("{base}/ui/api/accounts/cookie-user"))
        .header("X-Today-UI-Token", &csrf)
        .send()
        .await
        .unwrap();
    assert_eq!(del_again.status(), StatusCode::NOT_FOUND);

    let final_status: Value = client
        .get(format!("{base}/ui/api/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let remaining = final_status["accounts"].as_array().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["id"], "otp-user");

    server.shutdown().await.unwrap();
}

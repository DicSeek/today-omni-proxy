mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post, put},
};
use chrono::{TimeDelta, Utc};
use common::mock_today_server::{Faults, MockToday};
use serde_json::json;
use today_codex_gateway::{
    config::GatewayConfig,
    security::secret_store::StorageMode,
    today::{
        account_pool::{AccountPool, AccountStatus},
        auth::{JwtCredential, parse_session_cookie_input},
        http_client::{MessagePart, SendMessage, TodayHttpClient},
    },
};
use tokio::net::TcpListener;

fn add(pool: &AccountPool, label: &str, identity: &str, life_secs: i64) {
    pool.upsert_account(
        label,
        parse_session_cookie_input(identity).unwrap(),
        Some(JwtCredential {
            token: format!("seed-{identity}"),
            expires_at: Utc::now() + TimeDelta::seconds(life_secs),
        }),
    )
    .unwrap();
}

fn message(id: &str) -> SendMessage {
    SendMessage {
        client_message_id: id.into(),
        conversation_id: None,
        parts: vec![MessagePart::Text { text: id.into() }],
    }
}

#[test]
fn f04_concurrent_account_pool_instances_do_not_overwrite_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let config = GatewayConfig {
        data_dir: dir.path().into(),
        upstream_rpm: 1_000_000,
        upstream_qps: 1_000_000,
        upstream_tpm: u64::MAX,
        upstream_jitter_ms: 0,
        ..GatewayConfig::default()
    };
    let first = AccountPool::open(&config, StorageMode::Plain).unwrap();
    let second = AccountPool::open(&config, StorageMode::Plain).unwrap();
    add(&first, "writer-a", "account-a", 3_600);
    add(&second, "writer-b", "account-b", 3_600);
    let reopened = AccountPool::open(&config, StorageMode::Plain).unwrap();
    let saved: Vec<_> = reopened
        .snapshots()
        .into_iter()
        .map(|a| a.account_id)
        .collect();
    assert_eq!(saved, vec!["writer-a", "writer-b"]);
}

#[test]
fn f05_duplicate_upstream_user_identity_is_rejected_or_merged() {
    let dir = tempfile::tempdir().unwrap();
    let config = GatewayConfig {
        data_dir: dir.path().into(),
        upstream_rpm: 1_000_000,
        upstream_qps: 1_000_000,
        upstream_tpm: u64::MAX,
        upstream_jitter_ms: 0,
        ..GatewayConfig::default()
    };
    let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
    let jwt_a = JwtCredential {
        token: "eyJhbGciOiJub25lIn0.eyJzdWIiOiJ1c2VyLTEyMyJ9.sig".into(),
        expires_at: Utc::now() + TimeDelta::hours(1),
    };
    let jwt_b = jwt_a.clone();
    pool.upsert_account(
        "alias-a",
        parse_session_cookie_input("same-upstream-identity").unwrap(),
        Some(jwt_a),
    )
    .unwrap();
    let second = pool.upsert_account(
        "alias-b",
        parse_session_cookie_input("same-upstream-identity").unwrap(),
        Some(jwt_b),
    );
    assert!(
        second.is_err() || pool.snapshots().len() == 1,
        "duplicate upstream identity should be rejected or merged, got snapshots={}",
        pool.snapshots().len()
    );
}

#[tokio::test]
async fn f06_401_triggers_single_flight_refresh_once_then_deactivates_and_403_quarantines() {
    let exchanges = Arc::new(AtomicUsize::new(0));
    let posts = Arc::new(AtomicUsize::new(0));
    let exchange_counter = exchanges.clone();
    let post_counter = posts.clone();
    let app = Router::new()
        .route(
            "/v1/pricing/model-option",
            put(|| async { StatusCode::NO_CONTENT }),
        )
        .route(
            "/v1/messages",
            post(move |headers: axum::http::HeaderMap| {
                let auth = headers
                    .get(axum::http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                let is_forbidden = auth.contains("forbidden");
                if !is_forbidden {
                    post_counter.fetch_add(1, Ordering::SeqCst);
                }
                async move {
                    if is_forbidden {
                        StatusCode::FORBIDDEN
                    } else {
                        StatusCode::UNAUTHORIZED
                    }
                }
            }),
        )
        .route(
            "/api/token",
            post(move || {
                let count = exchange_counter.fetch_add(1, Ordering::SeqCst);
                async move {
                    if count == 0 {
                        (
                            StatusCode::OK,
                            Json(json!({
                                "token": "refreshed-jwt",
                                "expiresAt": Utc::now().timestamp() + 3600
                            })),
                        )
                            .into_response()
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let config = GatewayConfig {
        data_dir: dir.path().into(),
        auth_base_url: format!("http://{address}"),
        api_base_url: format!("http://{address}"),
        upstream_rpm: 1_000_000,
        upstream_qps: 1_000_000,
        upstream_tpm: u64::MAX,
        upstream_jitter_ms: 0,
        ..GatewayConfig::default()
    };
    let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
    add(&pool, "revoked", "revoked-synthetic", 3_600);
    let http = TodayHttpClient::new(&config).unwrap();

    let result = pool
        .run_with_model_lock("revoked", "glm-5.3", {
            let http = http.clone();
            move |jwt| {
                let http = http.clone();
                async move {
                    http.send_message(&jwt, "synthetic-device", &message("0"))
                        .await
                }
            }
        })
        .await;
    assert_eq!(result.err().unwrap().status, Some(StatusCode::UNAUTHORIZED));
    assert_eq!(exchanges.load(Ordering::SeqCst), 1);
    assert_eq!(posts.load(Ordering::SeqCst), 2);
    let status = pool
        .snapshots()
        .into_iter()
        .find(|a| a.account_id == "revoked")
        .unwrap()
        .status;
    assert_ne!(status, AccountStatus::Active);

    add(&pool, "forbidden", "forbidden-synthetic", 3_600);
    let forbidden_res = pool
        .run_with_model_lock("forbidden", "glm-5.3", {
            let http = http.clone();
            move |jwt| {
                let http = http.clone();
                async move {
                    http.send_message(&jwt, "synthetic-device", &message("f"))
                        .await
                }
            }
        })
        .await;
    assert_eq!(
        forbidden_res.err().unwrap().status,
        Some(StatusCode::FORBIDDEN)
    );
    let f_status = pool
        .snapshots()
        .into_iter()
        .find(|a| a.account_id == "forbidden")
        .unwrap()
        .status;
    assert_ne!(f_status, AccountStatus::Active);

    server.abort();
}

#[tokio::test]
async fn f12_concurrent_catalog_refreshes_coalesce_to_single_pricing_get() {
    let reads = Arc::new(AtomicUsize::new(0));
    let reader = reads.clone();
    let app = Router::new().route(
        "/v1/pricing/status",
        get(move || {
            reader.fetch_add(1, Ordering::SeqCst);
            async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                Json(json!({
                    "usage": {"progress": 0.1},
                    "resetAt": "2030-01-01T00:00:00Z",
                    "availableModels": ["model.glm-5.3"]
                }))
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let config = GatewayConfig {
        data_dir: dir.path().into(),
        api_base_url: format!("http://{address}"),
        upstream_rpm: 1_000_000,
        upstream_qps: 1_000_000,
        upstream_tpm: u64::MAX,
        upstream_jitter_ms: 0,
        ..GatewayConfig::default()
    };
    let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
    add(&pool, "catalog-reader", "catalog-synthetic", 3_600);
    futures_util::future::join_all(
        (0..100).map(|_| pool.ensure_models_fresh(Duration::from_secs(60))),
    )
    .await;
    let count = reads.load(Ordering::SeqCst);
    assert!(count <= 1, "expected <= 1 pricing GET, got {count}");
    server.abort();
}

#[tokio::test]
async fn cooldown_429_respects_retry_after_with_zero_upstream_requests() {
    let posts = Arc::new(AtomicUsize::new(0));
    let post_counter = posts.clone();
    let app = Router::new()
        .route(
            "/v1/pricing/model-option",
            put(|| async { StatusCode::NO_CONTENT }),
        )
        .route(
            "/v1/messages",
            post(move || {
                post_counter.fetch_add(1, Ordering::SeqCst);
                async { (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "2")]) }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let config = GatewayConfig {
        data_dir: dir.path().into(),
        auth_base_url: format!("http://{address}"),
        api_base_url: format!("http://{address}"),
        upstream_rpm: 1_000_000,
        upstream_qps: 1_000_000,
        upstream_tpm: u64::MAX,
        upstream_jitter_ms: 0,
        ..GatewayConfig::default()
    };
    let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
    add(&pool, "limited", "limited-synthetic", 3_600);
    let http = TodayHttpClient::new(&config).unwrap();

    let first = pool
        .run_with_model_lock("limited", "glm-5.3", {
            let http = http.clone();
            move |jwt| {
                let http = http.clone();
                async move {
                    http.send_message(&jwt, "synthetic-device", &message("0"))
                        .await
                }
            }
        })
        .await;
    assert_eq!(
        first.err().unwrap().status,
        Some(StatusCode::TOO_MANY_REQUESTS)
    );
    assert_eq!(posts.load(Ordering::SeqCst), 1);
    assert!(pool.select_account("model.glm-5.3", None).is_none());

    let second = pool
        .run_with_model_lock("limited", "glm-5.3", move |jwt| {
            let http = http.clone();
            async move {
                http.send_message(&jwt, "synthetic-device", &message("1"))
                    .await
            }
        })
        .await;
    assert!(second.is_err());
    assert_eq!(posts.load(Ordering::SeqCst), 1);
    server.abort();
}

#[tokio::test]
async fn disabled_model_is_not_relisted_in_empty_candidate_fallback() {
    let mock = MockToday::start(Faults {
        pricing_override: Some(json!({
            "plan": "synthetic",
            "usage": { "usedPercent": 100 },
            "resetAt": "2030-01-01T00:00:00Z",
            "modelOptions": {
                "selectedOptionId": "model.locked",
                "options": [
                    { "id": "model.locked", "disabled": true }
                ]
            }
        })),
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let config = mock.config(dir.path());
    let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
    add(&pool, "exhausted", "exhausted-synthetic", 3_600);
    pool.refresh_pricing("exhausted").await.unwrap();
    let snapshot = pool.snapshots().remove(0);
    let selected = pool.select_account("model.not-in-entitlement", None);
    assert!(
        snapshot.available_models.is_empty(),
        "disabled model must not be listed: {:?}",
        snapshot.available_models
    );
    assert!(
        selected.is_none(),
        "disabled/exhausted account must not be selected: {selected:?}"
    );
}

#[test]
fn f04_hot_reload_syncs_external_upsert_and_remove() {
    let dir = tempfile::tempdir().unwrap();
    let config = GatewayConfig {
        data_dir: dir.path().into(),
        upstream_rpm: 1_000_000,
        upstream_qps: 1_000_000,
        upstream_tpm: u64::MAX,
        upstream_jitter_ms: 0,
        ..GatewayConfig::default()
    };
    let serve_pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
    let cli_pool = AccountPool::open(&config, StorageMode::Plain).unwrap();

    add(&serve_pool, "existing", "cookie-existing", 3_600);
    add(&cli_pool, "cli-added", "cookie-cli", 3_600);

    assert!(serve_pool.reload_from_disk().unwrap());
    let ids: Vec<_> = serve_pool
        .snapshots()
        .into_iter()
        .map(|a| a.account_id)
        .collect();
    assert_eq!(ids, vec!["cli-added", "existing"]);

    cli_pool.remove_account("existing").unwrap();
    assert!(serve_pool.reload_from_disk().unwrap());
    let ids_after: Vec<_> = serve_pool
        .snapshots()
        .into_iter()
        .map(|a| a.account_id)
        .collect();
    assert_eq!(ids_after, vec!["cli-added"]);
}

#[tokio::test]
async fn f06_quarantined_status_and_redacted_reason_visible_in_health_and_ui() {
    let app = Router::new()
        .route(
            "/v1/pricing/model-option",
            put(|| async { StatusCode::NO_CONTENT }),
        )
        .route(
            "/v1/messages",
            post(|| async {
                (
                    StatusCode::FORBIDDEN,
                    Json(json!({ "error": { "message": "account banned for seed-quarantined-acct" } })),
                )
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mock_server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    let config = GatewayConfig {
        data_dir: dir.path().into(),
        auth_base_url: format!("http://{address}"),
        api_base_url: format!("http://{address}"),
        upstream_rpm: 1_000_000,
        upstream_qps: 1_000_000,
        upstream_tpm: u64::MAX,
        upstream_jitter_ms: 0,
        ..GatewayConfig::default()
    };
    let manager = today_codex_gateway::today::session_actor::SessionManager::open(
        config.clone(),
        StorageMode::Plain,
    )
    .unwrap();
    MockToday::add_account(&manager, "quarantined-acct", 3_600);
    let http = TodayHttpClient::new(&config).unwrap();
    let res = manager
        .accounts()
        .run_with_model_lock("quarantined-acct", "glm-5.3", move |jwt| {
            let http = http.clone();
            async move {
                http.send_message(&jwt, "synthetic-device", &message("f"))
                    .await
            }
        })
        .await;
    assert_eq!(res.err().unwrap().status, Some(StatusCode::FORBIDDEN));

    let server = today_codex_gateway::server::start_test_server(
        today_codex_gateway::server::GatewayState::new(config, manager),
    )
    .await
    .unwrap();
    let client = reqwest::Client::new();
    let health: serde_json::Value = client
        .get(format!("http://{}/health", server.address))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let health_acct = &health["accounts"][0];
    assert_eq!(health_acct["status"], "quarantined");
    let health_reason = health_acct["status_reason"].as_str().unwrap();
    assert!(!health_reason.contains("seed-quarantined-acct"));
    assert_eq!(health_reason, "[REDACTED]");

    let ui_status: serde_json::Value = client
        .get(format!("http://{}/ui/api/status", server.address))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ui_acct = &ui_status["accounts"][0];
    assert_eq!(ui_acct["status"], "quarantined");
    let ui_reason = ui_acct["status_reason"].as_str().unwrap();
    assert!(!ui_reason.contains("seed-quarantined-acct"));
    assert_eq!(ui_reason, "[REDACTED]");

    server.shutdown().await.unwrap();
    mock_server.abort();
}

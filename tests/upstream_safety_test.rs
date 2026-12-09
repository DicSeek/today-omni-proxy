mod common;

use std::sync::{Arc, Mutex};

use common::{
    gateway::Gateway,
    mock_today_server::{Faults, MockToday, Scenario},
};
use reqwest::{StatusCode, header};
use serde_json::{Value, json};
use today_codex_gateway::{
    bridge::{ActorTurnEvent, NormalizedMessage, NormalizedTurnRequest},
    today::{account_pool::AccountStatus, http_client::HttpErrorKind},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};

// A real forwarding proxy records HTTP requests and CONNECTs. Tasks are owned
// by a JoinSet so aborting the fixture closes every persistent connection.
struct Proxy {
    url: String,
    requests: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl Proxy {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let log = requests.clone();
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::new();
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let log = log.clone();
                clients.spawn(async move {
                    let mut headers = Vec::new();
                    while !headers.ends_with(b"\r\n\r\n") {
                        let Ok(byte) = socket.read_u8().await else {
                            return;
                        };
                        headers.push(byte);
                        assert!(headers.len() < 16384);
                    }
                    let text = String::from_utf8(headers.clone()).unwrap();
                    let first = text.lines().next().unwrap().to_owned();
                    log.lock().unwrap().push(first.clone());
                    let parts: Vec<_> = first.split_whitespace().collect();
                    let is_connect = parts[0] == "CONNECT";
                    let destination = if is_connect {
                        parts[1].to_owned()
                    } else {
                        let url = reqwest::Url::parse(parts[1]).unwrap();
                        format!(
                            "{}:{}",
                            url.host_str().unwrap(),
                            url.port_or_known_default().unwrap()
                        )
                    };
                    let mut target = TcpStream::connect(destination).await.unwrap();
                    if is_connect {
                        socket
                            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                            .await
                            .unwrap();
                    } else {
                        target.write_all(&headers).await.unwrap();
                    }
                    let _ = tokio::io::copy_bidirectional(&mut socket, &mut target).await;
                });
                while clients.try_join_next().is_some() {}
            }
        });
        Self {
            url,
            requests,
            task,
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn local_tpm_distinguishes_oversized_requests_from_window_exhaustion() {
    let gateway = Gateway::configure(Scenario::Simple, "fixture-account", |config| {
        config.upstream_tpm = 512;
        config.upstream_output_token_reserve = 1;
    })
    .await;
    let request = |input: &str| {
        gateway
            .client
            .post(gateway.url("/v1/responses"))
            .json(&json!({"input": input, "stream": true}))
    };

    let oversized = "x".repeat(4 * 512 + 1);
    let response = request(&oversized).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "local_tpm_limit_exceeded");
    assert!(gateway.mock.audit().requests.is_empty());

    // Each prompt fits by itself and uses more than half the window.
    let input = "x".repeat(4 * 300);
    let response = request(&input).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .text()
            .await
            .unwrap()
            .contains("event: response.completed")
    );

    let response = request(&input).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let retry_after: u64 = response.headers()[header::RETRY_AFTER]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=60).contains(&retry_after));
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["type"], "rate_limit_error");
    assert_eq!(body["error"]["code"], "local_tpm_limit_exceeded");
    assert_eq!(gateway.mock.audit().requests.len(), 1);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn account_proxy_covers_jwt_http_and_websocket_with_one_concurrent_slot() {
    let mock = MockToday::start(Faults::default()).await;
    let proxy = Proxy::start().await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = mock.config(dir.path());
    config
        .account_proxies
        .insert("work".into(), proxy.url.clone());
    config.upstream_max_concurrent = 1;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "work", 300);
    let mut turn = manager
        .dispatch_turn(NormalizedTurnRequest {
            preferred_account_id: Some("work".into()),
            messages: vec![NormalizedMessage::new("user", "hello")],
            ..NormalizedTurnRequest::default()
        })
        .await
        .unwrap();
    let mut completed = false;
    while let Some(event) = turn.events.recv().await {
        match event {
            ActorTurnEvent::Completed { .. } => {
                completed = true;
                break;
            }
            ActorTurnEvent::Error { message, .. } => panic!("{message}"),
            _ => {}
        }
    }
    assert!(completed);
    {
        let requests = proxy.requests.lock().unwrap();
        assert!(requests.iter().any(|line| line.contains("/api/token")));
        assert!(requests.iter().any(|line| line.starts_with("CONNECT ")));
    }
    assert_eq!(mock.audit().requests[0].account_id, "work");
    manager.shutdown().await;
}

#[tokio::test]
async fn unavailable_account_proxy_does_not_fall_back_to_direct() {
    let mock = MockToday::start(Faults::default()).await;
    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = unused.local_addr().unwrap();
    drop(unused);
    let dir = tempfile::tempdir().unwrap();
    let mut config = mock.config(dir.path());
    config
        .account_proxies
        .insert("work".into(), format!("http://{address}"));
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "work", 3600);
    let result = manager
        .dispatch_turn(NormalizedTurnRequest {
            messages: vec![NormalizedMessage::new("user", "hello")],
            ..NormalizedTurnRequest::default()
        })
        .await;
    assert!(result.is_err());
    assert!(mock.audit().registrations.is_empty());
    manager.shutdown().await;
}

#[tokio::test]
async fn tool_sync_rejection_preserves_status_without_trying_another_account() {
    for status in [
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::FORBIDDEN,
        StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS,
    ] {
        let mock = MockToday::start(Faults {
            tools_failure_status: Some(status),
            ..Faults::default()
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let manager = mock.manager(&mock.config(dir.path()));
        MockToday::add_account(&manager, "first", 3600);
        MockToday::add_account(&manager, "second", 3600);
        let result = manager
            .dispatch_turn(NormalizedTurnRequest {
                preferred_account_id: Some("first".into()),
                messages: vec![NormalizedMessage::new("user", "hello")],
                tools: vec![today_codex_gateway::bridge::NormalizedTool {
                    name: "example_tool".into(),
                    namespace: None,
                    kind: today_codex_gateway::bridge::ToolKind::Function,
                    description: String::new(),
                    parameters: json!({"type": "object"}),
                    format: None,
                }],
                ..Default::default()
            })
            .await;
        let error = result.err().expect("tool sync must stop the turn");
        assert_eq!(error.status, Some(status));
        let audit = mock.audit();
        assert_eq!(audit.ws_opened, 1);
        assert_eq!(audit.tool_catalogs.values().map(Vec::len).sum::<usize>(), 1);
        assert!(audit.requests.is_empty());
        manager.shutdown().await;
    }
}

#[tokio::test]
async fn oversized_tool_catalog_advertises_the_upstream_limit() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let tools: Vec<_> = (0..300)
        .map(|index| {
            json!({
                "type": "function",
                "name": format!("tool_{index:03}"),
                "description": "fixture tool",
                "parameters": {"type": "object", "properties": {}},
            })
        })
        .collect();
    let response = gateway
        .client
        .post(gateway.url("/v1/responses"))
        .json(&json!({"input": "hello", "tools": tools, "stream": false}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let audit = gateway.mock.audit();
    let catalogs: Vec<_> = audit.tool_catalogs.values().flatten().collect();
    assert_eq!(catalogs.len(), 1);
    assert_eq!(catalogs[0]["tools"].as_array().unwrap().len(), 256);
    assert_eq!(
        catalogs[0]["connectorSnapshot"]["connectors"]
            .as_array()
            .unwrap()
            .len(),
        256
    );
    assert_eq!(audit.requests.len(), 1);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn challenge_in_successful_http_response_quarantines_account_and_stops_other_accounts() {
    let mock = MockToday::start(Faults {
        pricing_override: Some(serde_json::json!({"error": {"code": "CAPTCHA_REQUIRED", "message": "complete challenge"}})),
        ..Faults::default()
    }).await;
    let dir = tempfile::tempdir().unwrap();
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "work", 3600);
    MockToday::add_account(&manager, "other", 3600);
    let failure = match manager.accounts().refresh_pricing("work").await {
        Ok(_) => panic!("challenge should stop the request"),
        Err(error) => error,
    };
    assert!(failure.enforcement);
    assert_eq!(
        manager
            .accounts()
            .snapshots()
            .iter()
            .find(|account| account.account_id == "work")
            .unwrap()
            .status,
        AccountStatus::Quarantined
    );
    let next = match manager.accounts().refresh_pricing("other").await {
        Ok(_) => panic!("global circuit should stop the request"),
        Err(error) => error,
    };
    assert_eq!(next.kind, HttpErrorKind::Unavailable);
    manager.shutdown().await;
}

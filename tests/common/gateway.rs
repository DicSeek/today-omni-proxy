use std::time::Duration;

use reqwest::{Client, Response, StatusCode};
use serde_json::Value;
use tempfile::TempDir;
use today_codex_gateway::{
    config::GatewayConfig,
    server::{GatewayState, TestServer, start_test_server},
    today::session_actor::SessionManager,
};

use super::mock_today_server::{Faults, MockToday, Scenario};

pub struct Gateway {
    pub mock: MockToday,
    pub manager: SessionManager,
    pub server: TestServer,
    pub client: Client,
    _dir: TempDir,
}

impl Gateway {
    pub async fn start(scenario: Scenario) -> Self {
        Self::configure(scenario, "fixture-account", |_| {}).await
    }

    pub async fn configure(
        scenario: Scenario,
        account: &str,
        options: impl FnOnce(&mut GatewayConfig),
    ) -> Self {
        let mock = MockToday::start(Faults {
            scenario,
            ..Faults::default()
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let mut config = mock.config(dir.path());
        options(&mut config);
        let manager = mock.manager(&config);
        MockToday::add_account(&manager, account, 3600);
        let server = start_test_server(GatewayState::new(config, manager.clone()))
            .await
            .unwrap();
        let client = Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        Self {
            mock,
            manager,
            server,
            client,
            _dir: dir,
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.server.address)
    }

    pub async fn post(&self, path: &str, body: Value) -> Response {
        let response = self
            .client
            .post(self.url(path))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response
    }
}

pub async fn wait_until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("mock did not reach the expected state");
}

pub fn frames(body: &str) -> Vec<(Option<&str>, &str)> {
    let mut frames = Vec::new();
    let mut remainder = body;
    while let Some((frame, rest)) = remainder.split_once("\n\n") {
        remainder = rest;
        let mut lines = frame.lines();
        let first = lines.next().expect("at least one SSE field");
        let (name, data) = if let Some(name) = first.strip_prefix("event: ") {
            (Some(name), lines.next().expect("named frame has data"))
        } else {
            (None, first)
        };
        assert!(lines.next().is_none(), "unexpected SSE line");
        frames.push((name, data.strip_prefix("data: ").expect("SSE data field")));
    }
    assert!(remainder.is_empty(), "unterminated SSE frame");
    assert!(!frames.is_empty(), "expected SSE frames");
    frames
}

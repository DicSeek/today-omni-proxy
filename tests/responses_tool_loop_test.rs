mod common;

use std::time::Duration;

use reqwest::{StatusCode, header};
use serde_json::{Value, json};
use today_codex_gateway::server::{GatewayState, start_test_server};

use common::{
    gateway::{Gateway, frames, wait_until},
    mock_today_server::{Faults, MockToday, PATCH, Scenario},
};

const PATH: &str = "/v1/responses";
const REASONING: &[&str] = &[
    "response.output_item.added",
    "response.reasoning_summary_part.added",
    "response.reasoning_summary_text.delta",
    "response.reasoning_summary_text.delta",
    "response.reasoning_summary_text.done",
    "response.reasoning_summary_part.done",
    "response.output_item.done",
];
const TEXT: &[&str] = &[
    "response.output_item.added",
    "response.content_part.added",
    "response.output_text.delta",
    "response.output_text.done",
    "response.content_part.done",
    "response.output_item.done",
];
const FUNCTION: &[&str] = &[
    "response.output_item.added",
    "response.function_call_arguments.delta",
    "response.function_call_arguments.done",
    "response.output_item.done",
];
const CUSTOM: &[&str] = &[
    "response.output_item.added",
    "response.custom_tool_call_input.delta",
    "response.custom_tool_call_input.done",
    "response.output_item.done",
];

fn tools() -> Value {
    json!([
        {"type": "function", "name": "exec_command", "description": "Run a command", "parameters": {"type": "object"}},
        {"type": "custom", "name": "apply_patch", "description": "Apply a patch",
         "format": {"type": "grammar", "syntax": "lark", "definition": "start: \"*** Begin Patch\""}}
    ])
}

fn parse_sse(body: &str, sections: &[&[&str]], terminal: &str) -> Vec<Value> {
    let frames = frames(body);
    let expected: Vec<_> = ["response.created", "response.in_progress"]
        .into_iter()
        .chain(sections.iter().flat_map(|section| section.iter().copied()))
        .chain([terminal])
        .collect();
    assert_eq!(
        frames
            .iter()
            .map(|(name, _)| name.unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    let events: Vec<Value> = frames
        .into_iter()
        .enumerate()
        .map(|(sequence, (name, data))| {
            let event: Value = serde_json::from_str(data).unwrap();
            assert_eq!(event["type"], name.unwrap());
            assert_eq!(event["sequence_number"], sequence);
            event
        })
        .collect();
    assert_eq!(events[0]["response"], events[1]["response"]);
    assert_eq!(events[0]["response"]["status"], "in_progress");
    assert_eq!(
        events[0]["response"]["id"],
        events.last().unwrap()["response"]["id"]
    );
    if terminal == "response.completed" {
        let done_items: Vec<_> = events
            .iter()
            .filter(|event| event["type"] == "response.output_item.done")
            .map(|event| &event["item"])
            .collect();
        for (index, item) in done_items.iter().enumerate() {
            assert_eq!(events.last().unwrap()["response"]["output"][index], **item);
            let added = events
                .iter()
                .find(|event| {
                    event["type"] == "response.output_item.added" && event["output_index"] == index
                })
                .unwrap();
            assert_eq!(added["item"]["id"], item["id"]);
            for event in events
                .iter()
                .filter(|event| event["output_index"] == index && event["item_id"].is_string())
            {
                assert_eq!(event["item_id"], item["id"]);
            }
        }
        assert_eq!(
            events.last().unwrap()["response"]["output"]
                .as_array()
                .unwrap()
                .len(),
            done_items.len()
        );
    }
    events
}

fn outputs(response: &Value, result: &str) -> Vec<Value> {
    response["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| {
            let kind = item["type"].as_str()?;
            let (kind, output) = match kind {
                "function_call" => ("function_call_output", result),
                "custom_tool_call" => ("custom_tool_call_output", PATCH),
                _ => return None,
            };
            Some(json!({"type": kind, "call_id": item["call_id"], "output": output}))
        })
        .collect()
}

#[tokio::test]
async fn five_streamed_tool_rounds_preserve_sse_order_and_verbatim_custom_input() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let mut history = vec![
        json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Work"}, {"type": "text", "text": " in the workspace"}]}),
    ];
    let mut final_id = Value::Null;
    for round in 0..=5 {
        let mut payload = json!({
            "model": "glm-5.3", "input": history, "tools": tools(), "stream": true,
            "instructions": "Use the workspace tools.", "prompt_cache_key": "workspace-key"
        });
        if round > 0 {
            payload["previous_response_id"] = json!("resp_unrelated");
        }
        let response = gateway.post(PATH, payload).await;
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream; charset=utf-8"
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-cache");
        assert!(!response.headers().contains_key("x-today-recovery"));
        let sections: &[&[&str]] = match round {
            0 => &[REASONING, TEXT, FUNCTION, CUSTOM],
            5 => &[TEXT],
            _ => &[FUNCTION],
        };
        let body = response.text().await.unwrap();
        let events = parse_sse(&body, sections, "response.completed");
        let response = &events.last().unwrap()["response"];
        assert_eq!(response["status"], "completed");
        if round == 0 {
            assert_eq!(
                response["output"][0]["summary"][0]["text"],
                "Thinking through it."
            );
            assert_eq!(response["output"][1]["content"][0]["text"], "Starting. ");
            assert_eq!(
                response["output"][2]["arguments"],
                r#"{"command":["echo","test"]}"#
            );
            assert_eq!(response["output"][3]["input"], PATCH);
            let added = events
                .iter()
                .find(|event| event["item"]["type"] == "custom_tool_call")
                .unwrap();
            assert_eq!(added["item"]["input"], "");
            assert_eq!(added["item"]["status"], "in_progress");
            for (event, key) in [("delta", "delta"), ("done", "input")] {
                let name = format!("response.custom_tool_call_input.{event}");
                assert_eq!(
                    events.iter().find(|event| event["type"] == name).unwrap()[key],
                    PATCH
                );
            }
        }
        if round == 5 {
            assert_eq!(response["usage"]["total_tokens"], 7);
            assert_eq!(
                response["output"][0]["content"][0]["text"],
                "Complete after 5 rounds."
            );
            final_id = response["id"].clone();
            history.extend(response["output"].as_array().unwrap().iter().cloned());
        } else {
            let result = format!("result for round {round}");
            let next = outputs(response, &result);
            assert_eq!(next.len(), if round == 0 { 2 } else { 1 });
            history.extend(response["output"].as_array().unwrap().iter().cloned());
            history.extend(next);
        }
    }
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 1);
    assert_eq!(audit.ws_opened, 1);
    assert_eq!(audit.ws_closed, 0);
    assert_eq!(audit.acknowledgements.len(), 6);
    assert_eq!(audit.results.len(), 6);
    assert_eq!(audit.results[1]["data"], PATCH);
    assert!(audit.tool_catalogs.values().flatten().any(|catalog| {
        catalog["tools"].as_array().unwrap().iter().any(|tool| {
            tool["capabilityId"] == "codex__apply_patch"
                && tool["inputSchema"]["properties"]["input"]["description"]
                    .as_str()
                    .unwrap()
                    .contains("Begin Patch")
        })
    }));

    history.push(json!({"role": "user", "content": "One more question"}));
    let followup: Value = gateway
        .post(
            PATH,
            json!({
                "previous_response_id": final_id, "prompt_cache_key": "some-other-key",
                "input": history, "tools": tools()
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(followup["output"][0]["content"][0]["text"], "Done.");
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 2);
    assert_eq!(audit.ws_opened, 1);
    assert_eq!(audit.results.len(), 6);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn non_streamed_responses_close_the_tool_loop() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let mut input = json!("Run the tools");
    for round in 0..=5 {
        let response: Value = gateway.post(PATH, json!({
            "model": "deepseek-v4.1-flash", "input": input, "tools": tools(), "stream": false
        })).await.json().await.unwrap();
        assert_eq!(response["object"], "response");
        assert_eq!(response["status"], "completed");
        if round == 0 {
            assert_eq!(
                response["output"][0]["summary"][0]["text"],
                "Thinking through it."
            );
            assert_eq!(response["output"][3]["input"], PATCH);
        }
        let next = outputs(&response, "native tool result");
        if round < 5 {
            assert!(!next.is_empty());
            input = json!(next);
        } else {
            assert!(next.is_empty());
            assert_eq!(response["usage"]["input_tokens"], 3);
            assert_eq!(response["usage"]["total_tokens"], 7);
            assert_eq!(
                response["output"][0]["content"][0]["text"],
                "Complete after 5 rounds."
            );
        }
    }
    assert_eq!(gateway.mock.audit().results.len(), 6);
    assert_eq!(gateway.mock.audit().ws_opened, 1);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn tool_choice_none_disables_the_catalog() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let response: Value = gateway.post(PATH, json!({
        "model": "glm-5.3", "input": "Answer directly", "tools": tools(), "tool_choice": "none"
    })).await.json().await.unwrap();
    assert_eq!(response["output"][0]["type"], "message");
    let audit = gateway.mock.audit();
    assert!(
        audit
            .tool_catalogs
            .values()
            .flatten()
            .all(|catalog| catalog["tools"] == json!([]))
    );
    assert!(audit.acknowledgements.is_empty());
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_tools_and_none_preserve_a_reused_workspace_catalog() {
    let gateway = Gateway::configure(Scenario::Simple, "fixture-account", |config| {
        config.max_devices_per_account = 1;
    })
    .await;
    let mut previous = Value::Null;
    for (tool_set, choice) in [
        (tools(), json!("auto")),
        (json!([]), json!("auto")),
        (tools(), json!("none")),
        (tools(), json!("auto")),
    ] {
        let response: Value = gateway
            .post(
                PATH,
                json!({
                    "input": "Answer this followup", "tools": tool_set, "tool_choice": choice,
                    "previous_response_id": previous,
                }),
            )
            .await
            .json()
            .await
            .unwrap();
        previous = response["id"].clone();
        assert_eq!(response["status"], "completed");
    }
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 4);
    assert_eq!(audit.ws_opened, 1);
    let device = &audit.requests[0].device_id;
    assert!(
        audit
            .requests
            .iter()
            .all(|request| &request.device_id == device)
    );
    assert_eq!(audit.tool_catalogs[device].len(), 2);
    assert!(
        audit.tool_catalogs[device]
            .iter()
            .all(|catalog| { catalog["tools"].as_array().unwrap().len() == 2 })
    );
    for request in &audit.requests[1..3] {
        assert!(
            request.payload["body"]["parts"][0]["text"]
                .as_str()
                .unwrap()
                .contains("No tools are enabled")
        );
    }
    assert!(audit.acknowledgements.is_empty());
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn tool_choice_required_retries_once_and_returns_a_call() {
    assert_required_choice(json!("required"), 2).await;
}

#[tokio::test]
async fn named_tool_choice_only_registers_the_requested_tool() {
    assert_required_choice(json!({"type": "function", "name": "exec_command"}), 1).await;
}

async fn assert_required_choice(choice: Value, catalog_size: usize) {
    let gateway = Gateway::start(Scenario::Required).await;
    let response: Value = gateway
        .post(
            PATH,
            json!({
                "model": "glm-5.3", "input": "Use a tool", "tools": tools(), "tool_choice": choice
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    assert!(
        response["output"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["type"] == "function_call" && item["name"] == "exec_command")
    );
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 2);
    let catalog = &audit.tool_catalogs[&audit.requests[0].device_id][0]["tools"];
    assert_eq!(catalog.as_array().unwrap().len(), catalog_size);
    if catalog_size == 1 {
        assert_eq!(catalog[0]["capabilityId"], "codex__exec_command");
    }
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn suspended_disconnect_sets_rebuilt_header_before_streaming() {
    let gateway = Gateway::start(Scenario::SuspendedDisconnect).await;
    let response: Value = gateway
        .post(PATH, json!({"input": "Run tools", "tools": tools()}))
        .await
        .json()
        .await
        .unwrap();
    let next = outputs(&response, "resume after disconnect");
    wait_until(|| gateway.mock.audit().ws_closed == 1).await;
    let response = gateway
        .post(PATH, json!({"input": next, "stream": true}))
        .await;
    assert_eq!(response.headers()["x-today-recovery"], "rebuilt");
    let body = response.text().await.unwrap();
    let events = parse_sse(&body, &[TEXT], "response.completed");
    assert_eq!(
        events.last().unwrap()["response"]["output"][0]["content"][0]["text"],
        "Rebuilt answer."
    );
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 2);
    assert!(audit.results.is_empty());
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn non_streamed_backfill_uses_the_l1_header_spelling() {
    let gateway = Gateway::start(Scenario::StreamingDisconnect).await;
    let response = gateway
        .post(PATH, json!({"input": "Trigger backfill"}))
        .await;
    assert_eq!(response.headers()["x-today-recovery"], "l1_backfill");
    let response: Value = response.json().await.unwrap();
    let body = response["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["content"][0]["text"].as_str())
        .collect::<String>();
    assert_eq!(body, "Partial answer recovered.");
    assert_eq!(response["usage"]["total_tokens"], 11);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn health_models_and_routes_use_safe_account_data_and_local_authentication() {
    let phone = "13812345678";
    let key = "local-test-gateway-key";
    let gateway = Gateway::configure(Scenario::Simple, phone, |config| {
        config.api_key = Some(key.into())
    })
    .await;
    gateway
        .manager
        .accounts()
        .refresh_pricing(phone)
        .await
        .unwrap();
    MockToday::add_account(&gateway.manager, "reset-fallback", 3600);
    gateway
        .manager
        .accounts()
        .refresh_pricing("reset-fallback")
        .await
        .unwrap();
    assert_eq!(
        gateway.manager.accounts().snapshots()[1]
            .reset_at
            .unwrap()
            .to_rfc3339(),
        "2030-01-01T00:00:00+00:00"
    );
    let response = gateway
        .client
        .get(gateway.url("/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let raw = response.text().await.unwrap();
    for secret in [phone, &format!("seed-{phone}"), key] {
        assert!(!raw.contains(secret));
    }
    let health: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(health["active_sessions"], 0);
    assert_eq!(health["accounts"][0]["account_id"], "[REDACTED]");
    assert_eq!(health["accounts"][0]["usage_progress"], 0.75);
    assert_eq!(health["accounts"][0]["device_count"], 0);
    assert_eq!(health["version"], env!("CARGO_PKG_VERSION"));

    let models_url = gateway.url("/v1/models");
    let missing = gateway.client.get(&models_url).send().await.unwrap();
    let invalid = gateway
        .client
        .get(&models_url)
        .bearer_auth("sensitive-wrong-key")
        .send()
        .await
        .unwrap();
    for response in [missing, invalid] {
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let raw = response.text().await.unwrap();
        assert!(!raw.contains("sensitive-wrong-key"));
        let error: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(error["error"]["code"], "invalid_api_key");
        assert_eq!(error["error"]["type"], "invalid_request_error");
        assert!(error["error"]["message"].is_string());
    }
    let bearer = gateway
        .client
        .get(&models_url)
        .bearer_auth(key)
        .send()
        .await
        .unwrap();
    let api_key = gateway
        .client
        .get(&models_url)
        .header("x-api-key", key)
        .send()
        .await
        .unwrap();
    for response in [bearer, api_key] {
        assert_eq!(response.status(), StatusCode::OK);
        let catalog: Value = response.json().await.unwrap();
        assert_eq!(catalog["object"], "list");
        let ids: Vec<_> = catalog["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["glm-5.3", "deepseek-v4.1-flash", "dynamic-test"]);
    }
    let response = gateway
        .client
        .post(gateway.url(PATH))
        .header(header::CONTENT_TYPE, "application/json")
        .bearer_auth(key)
        .body(r#"{"stream":"sensitive-invalid-json-value"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let raw = response.text().await.unwrap();
    assert!(!raw.contains("sensitive-invalid-json-value"));
    assert_eq!(
        serde_json::from_str::<Value>(&raw).unwrap()["error"]["code"],
        "invalid_json"
    );
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn disconnecting_http_keeps_the_actor_alive_until_server_shutdown() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let mut response = gateway
        .post(
            PATH,
            json!({"input": "Work", "tools": tools(), "stream": true}),
        )
        .await;
    assert!(response.chunk().await.unwrap().is_some());
    drop(response);
    wait_until(|| gateway.manager.session_count() == 0 && gateway.mock.audit().ws_closed == 1)
        .await;
    assert!(!gateway.manager.devices().snapshots("fixture-account")[0].leased);
    assert!(gateway.mock.audit().progress.is_empty());
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_stream_has_a_terminal_frame_and_redacts_upstream_diagnostics() {
    let gateway = Gateway::start(Scenario::Failed).await;
    let body = gateway
        .post(PATH, json!({"input": "Fail", "stream": true}))
        .await
        .text()
        .await
        .unwrap();
    assert!(!body.contains("raw-private-error-fixture"));
    let events = parse_sse(&body, &[], "response.failed");
    let response = &events.last().unwrap()["response"];
    assert_eq!(response["status"], "failed");
    assert_eq!(response["error"]["code"], "today_upstream_error");
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn response_id_takes_priority_over_cache_key_and_session_headers() {
    let gateway = Gateway::start(Scenario::Simple).await;
    gateway
        .post(
            PATH,
            json!({"input": "Seed A", "prompt_cache_key": "cache-a"}),
        )
        .await
        .text()
        .await
        .unwrap();
    let second: Value = gateway
        .client
        .post(gateway.url(PATH))
        .header("x-codex-session-id", "session-b")
        .json(&json!({"input": "Seed B"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    for (header_session, body) in [
        (
            Some("session-b"),
            json!({"input": "Continue B", "previous_response_id": second["id"], "prompt_cache_key": "cache-a"}),
        ),
        (
            None,
            json!({"input": "Continue A", "prompt_cache_key": "cache-a"}),
        ),
        (
            Some("session-b"),
            json!({"input": "Continue B via header", "prompt_cache_key": "cache-a"}),
        ),
    ] {
        let mut req = gateway.client.post(gateway.url(PATH));
        if let Some(session) = header_session {
            req = req.header("session_id", session);
        }
        let response = req.json(&body).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response: Value = response.json().await.unwrap();
        assert_eq!(response["status"], "completed");
    }
    let audit = gateway.mock.audit();
    let devices: Vec<_> = audit
        .requests
        .iter()
        .map(|request| &request.device_id)
        .collect();
    assert_ne!(devices[0], devices[1]);
    assert_eq!(
        devices,
        [devices[0], devices[1], devices[1], devices[0], devices[1]]
    );
    assert_eq!(audit.ws_opened, 2);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_cancels_an_in_flight_jwt_pre_refresh() {
    let mock = MockToday::start(Faults {
        exchange_delay_ms: Some(250),
        ..Faults::default()
    })
    .await;
    let directory = tempfile::tempdir().unwrap();
    let config = mock.config(directory.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "due-for-refresh", 300);
    let original_expiry = manager.accounts().snapshots()[0].jwt_expires_at;
    let server = start_test_server(GatewayState::new(config, manager.clone()))
        .await
        .unwrap();
    wait_until(|| mock.audit().exchanges.get("due-for-refresh") == Some(&1)).await;
    server.shutdown().await.unwrap();
    tokio::time::sleep(Duration::from_millis(275)).await;
    assert_eq!(
        manager.accounts().snapshots()[0].jwt_expires_at,
        original_expiry
    );
    assert_eq!(mock.audit().exchanges["due-for-refresh"], 1);
}

#[tokio::test]
async fn models_endpoint_syncs_dynamic_data_status_model_options_and_routes_aliases() {
    let mock = MockToday::start(Faults {
        pricing_override: Some(json!({
            "data": {
                "status": {
                    "display": { "title": "Pro" },
                    "usage": {
                        "progress": 35,
                        "progressText": "35%",
                        "resetAt": "2030-06-01T00:00:00Z"
                    },
                    "modelOptions": {
                        "selectedOptionId": "model.minimax-m4",
                        "options": [
                            { "id": "mode.power", "disabled": false },
                            { "id": "model.minimax-m4", "disabled": false },
                            { "id": "model.locked-tier", "disabled": true },
                            { "id": "model.kimi-k3.1-pro", "disabled": false }
                        ]
                    }
                }
            }
        })),
        ..Faults::default()
    })
    .await;
    let directory = tempfile::tempdir().unwrap();
    let config = mock.config(directory.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "dynamic-acct", 3_600);
    let server = start_test_server(GatewayState::new(config, manager))
        .await
        .unwrap();
    let client = reqwest::Client::new();
    let base = format!("http://{}", server.address);

    let catalog: Value = client
        .get(format!("{base}/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ids: Vec<_> = catalog["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["power", "minimax-m4", "kimi-k3.1-pro"]);

    let resp1 = client
        .post(format!("{base}/v1/responses"))
        .json(&json!({"model": "power", "input": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);

    let resp2 = client
        .post(format!("{base}/v1/responses"))
        .json(&json!({"model": "model.kimi-k3.1-pro", "input": "hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);

    let audit = mock.audit();
    assert!(
        audit
            .model_log
            .iter()
            .any(|entry| entry == "PUT dynamic-acct mode.power")
    );
    assert!(
        audit
            .model_log
            .iter()
            .any(|entry| entry == "PUT dynamic-acct model.kimi-k3.1-pro")
    );

    server.shutdown().await.unwrap();
}

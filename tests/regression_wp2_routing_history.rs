mod common;

use std::time::Instant;

use common::{
    gateway::Gateway,
    mock_today_server::{Faults, MockToday, Scenario},
};
use serde_json::{Value, json};
use today_codex_gateway::bridge::{ActorTurnEvent, NormalizedMessage, NormalizedTurnRequest};

const PATH: &str = "/v1/responses";

fn tools() -> Value {
    json!([
        {"type": "function", "name": "exec_command", "parameters": {"type": "object"}},
        {"type": "custom", "name": "apply_patch", "format": {"type": "text"}}
    ])
}

fn outputs(response: &Value) -> Vec<Value> {
    response["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| {
            let kind = match item["type"].as_str()? {
                "function_call" => "function_call_output",
                "custom_tool_call" => "custom_tool_call_output",
                _ => return None,
            };
            Some(json!({"type": kind, "call_id": item["call_id"], "output": "ok"}))
        })
        .collect()
}

#[tokio::test]
#[ignore = "pending WP2: F02"]
async fn f02_distinct_session_headers_with_same_cache_key_route_to_distinct_actors() {
    let gw = Gateway::start(Scenario::Simple).await;
    for (header_name, session, input) in [
        ("session_id", "workspace-alpha", "alpha context"),
        ("session_id", "workspace-beta", "beta context"),
        ("x-codex-session-id", "codex-gamma", "gamma context"),
        ("x-codex-session-id", "codex-delta", "delta context"),
    ] {
        let response = gw
            .client
            .post(gw.url(PATH))
            .header(header_name, session)
            .json(&json!({
                "model": "glm-5.3",
                "input": input,
                "prompt_cache_key": "common-prefix",
                "stream": false
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
        let _: Value = response.json().await.unwrap();
    }
    let audit = gw.mock.audit();
    assert_eq!(gw.manager.session_count(), 4);
    assert_eq!(audit.requests.len(), 4);
    for req in &audit.requests {
        assert_eq!(req.payload["target"]["type"], "new_task");
    }
    gw.server.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "pending WP2: F03"]
async fn f03_tool_continuation_applies_new_model_and_empty_tools() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let first: Value = gateway
        .post(
            PATH,
            json!({"model": "glm-5.3", "input": "Run the tools", "tools": tools()}),
        )
        .await
        .json()
        .await
        .unwrap();
    let mut input = outputs(&first);
    input.push(json!({
        "role": "user",
        "content": "CORRECTION_MARKER: stop using tools and answer directly"
    }));
    let next: Value = gateway
        .post(
            PATH,
            json!({
                "model": "deepseek-v4.1-flash",
                "input": input,
                "instructions": "NEW_INSTRUCTION_MARKER",
                "tools": [],
                "tool_choice": "none"
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    let audit = gateway.mock.audit();
    let returned_calls = next["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|x| x["type"] == "function_call" || x["type"] == "custom_tool_call")
        .count();
    assert_eq!(returned_calls, 0);
    assert!(audit.requests.len() >= 2);
    let last_req = audit.requests.last().unwrap();
    assert_eq!(
        last_req.observed_model.as_deref(),
        Some("model.deepseek-v4.1-flash")
    );
    let audit_text = serde_json::to_string(
        &audit
            .requests
            .iter()
            .map(|r| &r.payload)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    assert!(audit_text.contains("CORRECTION_MARKER"));
    assert!(audit_text.contains("NEW_INSTRUCTION_MARKER"));
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "pending WP2: F10"]
async fn f10_completed_call_id_retry_is_idempotent() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let first: Value = gateway
        .post(PATH, json!({"input": "Use tools", "tools": tools()}))
        .await
        .json()
        .await
        .unwrap();
    let initial_calls = outputs(&first);
    let repeat_body = json!({"input": initial_calls, "tools": tools()});
    let first_submit: Value = gateway
        .post(PATH, repeat_body.clone())
        .await
        .json()
        .await
        .unwrap();
    let repeated = gateway
        .client
        .post(gateway.url(PATH))
        .json(&repeat_body)
        .send()
        .await
        .unwrap();
    assert_eq!(repeated.status().as_u16(), 200);
    let second_submit: Value = repeated.json().await.unwrap();
    assert_eq!(second_submit["output"], first_submit["output"]);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "pending WP2: F10"]
async fn f10_unknown_previous_response_id_returns_4xx() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let response = gateway
        .client
        .post(gateway.url(PATH))
        .json(&json!({
            "previous_response_id": "resp_missing_after_restart",
            "input": "Continue where you left off"
        }))
        .send()
        .await
        .unwrap();
    assert!(
        response.status().is_client_error(),
        "unknown previous_response_id must return 4xx, got {}",
        response.status()
    );
    assert!(gateway.mock.audit().requests.is_empty());
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "pending WP2: F10"]
async fn f10_restart_full_transcript_ending_in_tool_result_rebuilds() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let response = gateway
        .client
        .post(gateway.url(PATH))
        .json(&json!({
            "input": [
                {"role": "user", "content": "Continue an existing tool run"},
                {"type": "function_call", "call_id": "call_from_before_restart", "name": "exec_command", "arguments": "{}"},
                {"type": "function_call_output", "call_id": "call_from_before_restart", "output": "already completed safely"}
            ],
            "tools": tools()
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "pending WP2: F11"]
async fn f11_large_context_followup_does_not_reupload_history() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let seed = format!("LARGE_CONTEXT_MARKER{}", "x".repeat(300 * 1024));
    let first: Value = gateway
        .post(PATH, json!({"input": seed}))
        .await
        .json()
        .await
        .unwrap();
    let input = json!([
        {"role": "user", "content": seed},
        {"role": "assistant", "content": "Done."},
        {"role": "user", "content": "Just this short followup"}
    ]);
    let _: Value = gateway
        .post(
            PATH,
            json!({"input": input, "previous_response_id": first["id"]}),
        )
        .await
        .json()
        .await
        .unwrap();
    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 1);
    assert!(
        !audit.requests[1]
            .payload
            .to_string()
            .contains("LARGE_CONTEXT_MARKER")
    );
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "pending WP2: F13"]
async fn f13_l1_reconnect_with_live_stream_bounds_history_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults {
        scenario: Scenario::StreamingDisconnect,
        live_resume_ticks: true,
        ..Faults::default()
    })
    .await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "offline-l1", 3_600);
    let started = Instant::now();
    let mut turn = manager
        .dispatch_turn(NormalizedTurnRequest {
            model: "glm-5.3".into(),
            messages: vec![NormalizedMessage::new("user", "offline review fixture")],
            ..Default::default()
        })
        .await
        .unwrap();
    let mut deltas = 0;
    while let Some(event) = turn.events.recv().await {
        match event {
            ActorTurnEvent::TextDelta(_) => deltas += 1,
            ActorTurnEvent::Completed { .. } => break,
            ActorTurnEvent::Error { message, .. } => panic!("{message}"),
            _ => {}
        }
    }
    let audit = mock.audit();
    assert!(
        deltas >= 30,
        "expected >=30 deltas, got {deltas} in {:?}",
        started.elapsed()
    );
    assert!(
        audit.history_reads <= 2,
        "expected bounded history_reads <= 2, got {}",
        audit.history_reads
    );
    manager.shutdown().await;
}

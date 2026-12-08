mod common;

use std::time::Duration;

use common::mock_today_server::{Faults, MockToday, PATCH, Scenario};
use serde_json::{Value, json};
use today_codex_gateway::{
    bridge::{
        ActorTurnEvent, NormalizedMessage, NormalizedTool, NormalizedTurnRequest, RecoveryMode,
        ToolCallItem, ToolChoiceSpec, ToolKind, ToolOutputItem,
    },
    config::ResultDataMode,
    diagnostics::probe_tools::run_probe_tools,
    today::session_actor::TurnSubscription,
};

#[tokio::test]
async fn non_first_parallel_tools_keep_websocket_alive_for_five_rounds() {
    let (mock, dir) = setup(Scenario::ToolLoop).await;
    let config = mock.config(dir.path());
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "tools", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    assert!(
        matches!(event(&mut turn).await, ActorTurnEvent::ReasoningDelta(text) if text == "Thinking")
    );
    assert!(
        matches!(event(&mut turn).await, ActorTurnEvent::ReasoningDelta(text) if text == " through it.")
    );
    assert!(
        matches!(event(&mut turn).await, ActorTurnEvent::TextDelta(text) if text == "Starting. ")
    );
    let mut calls = extract_calls(event(&mut turn).await);
    assert_eq!(calls.len(), 2);
    let patch = calls
        .iter()
        .find(|call| call.name == "apply_patch")
        .unwrap();
    assert_eq!(patch.kind, ToolKind::Custom);
    assert_eq!(patch.arguments, PATCH);
    assert!(turn.events.recv().await.is_none());
    drop(turn);
    wait_until(|| {
        let audit = mock.audit();
        audit.heartbeats > 0 && audit.progress.len() >= 2
    })
    .await;
    let suspended = mock.audit();
    assert_eq!(suspended.ws_opened, 1);
    assert_eq!(suspended.ws_closed, 0);
    assert_eq!(suspended.acknowledgements.len(), 2);
    assert_eq!(
        suspended.received[0],
        format!("origin-{}", suspended.acknowledgements[0])
    );
    let partial = outputs(&calls[..1], Value::String("incomplete".into()));
    assert!(manager.dispatch_turn(partial).await.is_err());
    for round in 0..5 {
        let mut turn = manager
            .dispatch_turn(outputs(&calls, json!({"round": round})))
            .await
            .unwrap();
        if round < 4 {
            calls = extract_calls(event(&mut turn).await);
            assert_eq!(calls.len(), 1);
            assert!(turn.events.recv().await.is_none());
        } else {
            assert!(
                matches!(event(&mut turn).await, ActorTurnEvent::TextDelta(text) if text == "Complete after 5 rounds.")
            );
            assert!(
                matches!(event(&mut turn).await, ActorTurnEvent::Completed { usage, recovery }
                if usage.total_tokens == 7 && recovery.mode == RecoveryMode::None)
            );
            let mut next = request();
            next.previous_response_id = Some(turn.response_id);
            next.messages = vec![NormalizedMessage::new("user", "Next question")];
            let mut continued = manager.dispatch_turn(next).await.unwrap();
            assert!(
                matches!(event(&mut continued).await, ActorTurnEvent::TextDelta(text) if text == "Done.")
            );
            assert!(matches!(
                event(&mut continued).await,
                ActorTurnEvent::Completed { .. }
            ));
        }
    }
    let audit = mock.audit();
    assert_eq!(audit.results.len(), 6);
    assert!(audit.results.iter().all(|value| value["data"].is_string()));
    assert_eq!(audit.ws_opened, 1);
    assert_eq!(audit.ws_closed, 0);
    assert_eq!(audit.requests.len(), 2);
    assert_eq!(audit.requests[0].payload["target"]["type"], "new_task");
    assert!(audit.requests[1].payload["conversationId"].is_string());
    for request in &audit.requests {
        let text = request.payload["body"]["parts"][0]["text"]
            .as_str()
            .unwrap();
        assert!(text.contains(&format!("Workspace device_id: \"{}\"", request.device_id)));
    }
    assert!(
        audit.requests[1].payload["body"]["parts"][0]["text"]
            .as_str()
            .unwrap()
            .ends_with("Next question")
    );
    assert_eq!(audit.tool_catalogs[&audit.requests[0].device_id].len(), 1);
}

#[tokio::test]
async fn l1_reconnects_and_backfills_only_the_interrupted_run() {
    let (mock, dir) = setup(Scenario::StreamingDisconnect).await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "recovery", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    let mut text = String::new();
    let mut reasoning = String::new();
    loop {
        match event(&mut turn).await {
            ActorTurnEvent::TextDelta(delta) => text.push_str(&delta),
            ActorTurnEvent::ReasoningDelta(delta) => reasoning.push_str(&delta),
            ActorTurnEvent::Completed { recovery, usage } => {
                assert_eq!(recovery.mode, RecoveryMode::L1Backfill);
                assert_eq!(usage.total_tokens, 11);
                break;
            }
            _ => panic!("unexpected actor event"),
        }
    }
    assert_eq!(text, "Partial answer recovered.");
    assert_eq!(reasoning, "Thinking finished");
    assert_eq!(turn.recovery.borrow().mode, RecoveryMode::L1Backfill);
    let audit = mock.audit();
    assert_eq!(audit.ws_opened, 2);
    assert_eq!(audit.history_reads, 1);
    assert_eq!(audit.requests.len(), 1);
    assert_eq!(audit.tool_catalogs[&audit.requests[0].device_id].len(), 2);
}

#[tokio::test]
async fn l2_replays_suspended_context_and_uploads_an_attachment() {
    let (mock, dir) = setup(Scenario::SuspendedDisconnect).await;
    let mut config = mock.config(dir.path());
    config.attachment_threshold_bytes = 1_000;
    config.tool_result_max_bytes = 4_000;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "rebuild", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    let calls = loop {
        if let ActorTurnEvent::ToolCalls(calls) = event(&mut turn).await {
            break calls;
        }
    };
    drop(turn);
    wait_until(|| mock.audit().ws_closed == 1).await;
    let result = format!("HEAD {}\nTAIL", "result data\n".repeat(800));
    let mut rebuilt = manager
        .dispatch_turn(outputs(&calls, json!(result)))
        .await
        .unwrap();
    assert_eq!(rebuilt.recovery.borrow().mode, RecoveryMode::Rebuilt);
    assert!(
        matches!(event(&mut rebuilt).await, ActorTurnEvent::TextDelta(text) if text == "Rebuilt answer.")
    );
    assert!(
        matches!(event(&mut rebuilt).await, ActorTurnEvent::Completed { recovery, .. } if recovery.mode == RecoveryMode::Rebuilt)
    );
    let audit = mock.audit();
    assert!(audit.uploaded_before_rebuilt);
    assert_eq!(audit.uploads.len(), 1);
    assert_eq!(audit.uploads[0].0, "context.md");
    let uploaded = &audit.uploads[0].1;
    for excerpt in [
        "Keep original instructions",
        "Read the workspace",
        "apply_patch",
        "HEAD",
        "TAIL",
        "omitted",
    ] {
        assert!(
            uploaded.contains(excerpt),
            "missing content fragment {excerpt}"
        );
    }
    assert_eq!(audit.requests.len(), 2);
    assert!(
        audit
            .requests
            .iter()
            .all(|request| request.payload["target"]["type"] == "new_task")
    );
    assert!(audit.requests[1].payload["body"]["parts"][1]["fileRef"].is_string());
    assert_eq!(audit.ws_opened, 2);
    assert!(audit.results.is_empty());
}

#[tokio::test]
async fn l2_rebuilds_when_today_rejects_a_native_tool_result() {
    let (mock, dir) = setup(Scenario::ResultRejected).await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "rejected", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    let calls = extract_calls(event(&mut turn).await);
    let mut rebuilt = manager
        .dispatch_turn(outputs(&calls, json!("original output")))
        .await
        .unwrap();
    assert!(
        matches!(event(&mut rebuilt).await, ActorTurnEvent::TextDelta(text) if text == "Rebuilt answer.")
    );
    assert!(
        matches!(event(&mut rebuilt).await, ActorTurnEvent::Completed { recovery, .. } if recovery.mode == RecoveryMode::Rebuilt)
    );
    let audit = mock.audit();
    assert_eq!(audit.results.len(), 1);
    assert_eq!(audit.requests.len(), 2);
    assert_eq!(audit.requests[1].payload["target"]["type"], "new_task");
    assert!(
        audit.requests[1].payload["body"]["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains("original output")
    );
}

#[tokio::test]
async fn object_data_and_failed_invocation_use_the_expected_wire_shapes() {
    let (mock, dir) = setup(Scenario::Required).await;
    let mut config = mock.config(dir.path());
    config.result_data_mode = ResultDataMode::Object;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "mode", 3_600);
    let mut first = request();
    first.tool_choice = ToolChoiceSpec::Required;
    let mut turn = manager.dispatch_turn(first.clone()).await.unwrap();
    let calls = loop {
        if let ActorTurnEvent::ToolCalls(calls) = event(&mut turn).await {
            break calls;
        }
    };
    assert_eq!(mock.audit().requests.len(), 2);
    let mut turn = manager
        .dispatch_turn(outputs(&calls, json!({"structured": true})))
        .await
        .unwrap();
    drain_completed(&mut turn).await;
    first.previous_response_id = Some(turn.response_id);
    let mut turn = manager.dispatch_turn(first).await.unwrap();
    let calls = extract_calls(event(&mut turn).await);
    let mut failure = outputs(&calls, json!("Authorization: Bearer hidden-in-error"));
    failure.tool_outputs[0].is_error = true;
    let mut turn = manager.dispatch_turn(failure).await.unwrap();
    drain_completed(&mut turn).await;
    let audit = mock.audit();
    assert_eq!(audit.results[0]["data"], json!({"structured": true}));
    assert_eq!(audit.results[1]["success"], false);
    assert_eq!(audit.results[1]["error"]["code"], "TOOL_EXECUTION_ERROR");
    assert!(!audit.results[1].to_string().contains("hidden-in-error"));
}

#[tokio::test]
async fn enabled_dsml_restores_a_custom_call_and_rebuilds_after_output() {
    let (mock, dir) = setup(Scenario::Dsml).await;
    let mut config = mock.config(dir.path());
    config.enable_dsml_fallback = true;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "fallback", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    let calls = loop {
        if let ActorTurnEvent::ToolCalls(calls) = event(&mut turn).await {
            break calls;
        }
    };
    assert_eq!(calls[0].arguments, "patch\nfrom DSML");
    let mut rebuilt = manager
        .dispatch_turn(outputs(&calls, json!("applied")))
        .await
        .unwrap();
    assert_eq!(rebuilt.recovery.borrow().mode, RecoveryMode::Rebuilt);
    drain_completed(&mut rebuilt).await;
    assert!(mock.audit().results.is_empty());
}

#[tokio::test]
async fn auto_pump_stops_after_two_explicit_interruptions() {
    let (mock, dir) = setup(Scenario::Pump).await;
    let mut config = mock.config(dir.path());
    config.enable_auto_pump = true;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "pump", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    drain_completed(&mut turn).await;
    assert_eq!(mock.audit().requests.len(), 3);
}

#[tokio::test]
async fn idle_ttl_releases_device_and_removes_response_routes() {
    let (mock, dir) = setup(Scenario::Simple).await;
    let mut config = mock.config(dir.path());
    config.max_devices_per_account = 1;
    config.session_idle_ttl_ms = 90;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "ttl", 3_600);
    let mut first = manager.dispatch_turn(request()).await.unwrap();
    drain_completed(&mut first).await;
    wait_until(|| manager.session_count() == 0 && mock.audit().ws_closed == 1).await;
    let mut next = request();
    next.previous_response_id = Some(first.response_id);
    let mut turn = manager.dispatch_turn(next).await.unwrap();
    drain_completed(&mut turn).await;
    assert_eq!(mock.audit().registrations.len(), 1);
    assert_eq!(
        mock.audit().requests[1].payload["target"]["type"],
        "new_task"
    );
}

#[tokio::test]
async fn probe_checks_a_fresh_jwt_and_forces_string_result_format() {
    let (mock, dir) = setup(Scenario::Probe).await;
    let mut config = mock.config(dir.path());
    config.result_data_mode = ResultDataMode::Object;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "probe", 300);
    let report = run_probe_tools(
        &config,
        manager.accounts(),
        manager.devices(),
        Some("probe"),
    )
    .await;
    assert!(report.success, "{report:?}");
    assert_eq!(report.timings.len(), 9);
    let audit = mock.audit();
    assert_eq!(audit.exchanges["probe"], 1);
    assert_eq!(audit.results[0]["data"], "today-probe-ok");
    assert_eq!(audit.acknowledgements.len(), 1);
}

async fn setup(scenario: Scenario) -> (MockToday, tempfile::TempDir) {
    (
        MockToday::start(Faults {
            scenario,
            ..Faults::default()
        })
        .await,
        tempfile::tempdir().unwrap(),
    )
}

fn request() -> NormalizedTurnRequest {
    NormalizedTurnRequest {
        model: "glm-5.3".into(),
        instructions: "Keep original instructions".into(),
        messages: vec![NormalizedMessage::new("user", "Read the workspace")],
        tools: vec![
            NormalizedTool {
                name: "exec_command".into(),
                kind: ToolKind::Function,
                description: "Echo a message".into(),
                parameters: json!({"properties": {"command": {"type": "array"}}}),
                format: None,
            },
            NormalizedTool {
                name: "apply_patch".into(),
                kind: ToolKind::Custom,
                description: "Apply a patch".into(),
                parameters: Value::Null,
                format: Some(json!("patch text")),
            },
        ],
        ..NormalizedTurnRequest::default()
    }
}

fn outputs(calls: &[ToolCallItem], value: Value) -> NormalizedTurnRequest {
    NormalizedTurnRequest {
        session_key: Some("independent-fallback-route".into()),
        tool_outputs: calls
            .iter()
            .map(|call| ToolOutputItem::success(&call.call_id, value.clone()))
            .collect(),
        ..NormalizedTurnRequest::default()
    }
}

fn extract_calls(event: ActorTurnEvent) -> Vec<ToolCallItem> {
    match event {
        ActorTurnEvent::ToolCalls(calls) => calls,
        _ => panic!("expected a tool batch"),
    }
}

async fn event(turn: &mut TurnSubscription) -> ActorTurnEvent {
    let event = tokio::time::timeout(Duration::from_secs(5), turn.events.recv())
        .await
        .expect("actor event timed out")
        .expect("actor stream closed");
    if let ActorTurnEvent::Error { message, .. } = &event {
        panic!("{message}");
    }
    event
}

async fn drain_completed(turn: &mut TurnSubscription) {
    loop {
        match event(turn).await {
            ActorTurnEvent::Completed { .. } => return,
            ActorTurnEvent::TextDelta(_) | ActorTurnEvent::ReasoningDelta(_) => {}
            _ => panic!("unexpected actor event"),
        }
    }
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("mock condition timed out");
}

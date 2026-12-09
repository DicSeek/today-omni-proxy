mod common;

use std::time::Duration;

use common::mock_today_server::{Faults, MockToday, PATCH, Scenario};
use reqwest::StatusCode;
use serde_json::{Value, json};
use today_codex_gateway::{
    bridge::{
        ActorTurnEvent, NormalizedMessage, NormalizedTool, NormalizedTurnRequest, RecoveryMode,
        ToolCallItem, ToolChoiceSpec, ToolKind, ToolOutputItem,
    },
    config::ResultDataMode,
    diagnostics::probe_tools::run_probe_tools,
    today::{
        http_client::{MessagePart, SendMessage, TodayHttpClient},
        session_actor::TurnSubscription,
    },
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
async fn parallel_tool_results_over_tpm_send_nothing_and_can_retry() {
    check_parallel_tool_result_budget(true).await;
}

#[tokio::test]
async fn parallel_tool_results_exactly_fill_tpm_once() {
    check_parallel_tool_result_budget(false).await;
}

async fn check_parallel_tool_result_budget(reject_oversized: bool) {
    let (mock, dir) = setup(Scenario::ToolLoop).await;
    let mut config = mock.config(dir.path());
    config.upstream_tpm = 512;
    config.upstream_output_token_reserve = 1;
    config.result_data_mode = ResultDataMode::String;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "tools", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    let calls = loop {
        match event(&mut turn).await {
            ActorTurnEvent::ToolCalls(calls) => break calls,
            ActorTurnEvent::ReasoningDelta(_) | ActorTurnEvent::TextDelta(_) => {}
            _ => panic!("expected a parallel tool batch"),
        }
    };
    assert_eq!(calls.len(), 2);
    let audit = mock.audit();
    let invocation_ids = &audit.acknowledgements;
    assert_eq!(invocation_ids.len(), calls.len());
    let request = &audit.requests[0];
    let prompt = request.payload["body"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(prompt.is_ascii());
    let reserve = config.upstream_output_token_reserve;
    let remaining = config.upstream_tpm - (prompt.len() as u64).div_ceil(4) - reserve;
    let first = remaining / 2;
    let make_batch = |extra| {
        let mut batch = outputs(&calls, Value::Null);
        for ((output, id), budget) in batch
            .tool_outputs
            .iter_mut()
            .zip(invocation_ids)
            .zip([first, remaining - first + extra])
        {
            let envelope_size = json!({
                "type": "invocation.result", "invocationId": id, "success": true, "data": ""
            })
            .to_string()
            .len() as u64;
            // ASCII output pads the serialized frame to its exact token budget.
            let padding = (budget - reserve) * 4 - envelope_size;
            output.output = json!("x".repeat(padding as usize));
        }
        batch
    };

    if reject_oversized {
        let error = manager
            .dispatch_turn(make_batch(1))
            .await
            .err()
            .expect("the batch exceeds the remaining budget by one token");
        assert_eq!(error.status, Some(StatusCode::TOO_MANY_REQUESTS));
        assert!(error.to_string().contains("local upstream TPM"));
        let heartbeats = mock.audit().heartbeats;
        wait_until(|| mock.audit().heartbeats > heartbeats).await;
        assert!(mock.audit().results.is_empty());
    }

    // A batch equal to the entire remaining budget also proves that a rejection
    // left the call routes and allowance available for a retry.
    let mut resumed = manager.dispatch_turn(make_batch(0)).await.unwrap();
    assert_eq!(extract_calls(event(&mut resumed).await).len(), 1);
    let after = mock.audit();
    assert_eq!(after.ws_opened, 1);
    assert_eq!(after.results.len(), 2);
    for (frame, id) in after.results.iter().zip(invocation_ids) {
        assert_eq!(frame["invocationId"], *id);
        assert_eq!(frame["success"], true);
    }

    // An empty text part costs precisely the one-token output reserve.
    let jwt = manager.accounts().jwt("tools").await.unwrap();
    let error = TodayHttpClient::new(&config)
        .unwrap()
        .send_message(
            &jwt,
            &request.device_id,
            &SendMessage {
                client_message_id: "tpm-check".into(),
                conversation_id: None,
                parts: vec![MessagePart::Text {
                    text: String::new(),
                }],
            },
        )
        .await
        .err()
        .expect("even one extra token would exceed the budget");
    assert_eq!(error.status, Some(StatusCode::TOO_MANY_REQUESTS));
    assert!(error.to_string().contains("local upstream TPM"));
    assert_eq!(mock.audit().requests.len(), 1);
    manager.shutdown().await;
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
async fn disconnect_during_l1_backfill_releases_the_session_promptly() {
    let mock = MockToday::start(Faults {
        scenario: Scenario::StreamingDisconnect,
        history_delay_ms: 3_000,
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "disconnect", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    loop {
        if matches!(event(&mut turn).await, ActorTurnEvent::TextDelta(_)) {
            break;
        }
    }
    wait_until(|| mock.audit().history_reads > 0).await;

    drop(turn);
    let cleanup = tokio::time::timeout(Duration::from_millis(1_000), async {
        while manager.session_count() > 0 || manager.devices().leased_count("disconnect") > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        cleanup.is_ok(),
        "client disconnect during backfill must cancel recovery and release its device lease"
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn disconnect_during_periodic_backfill_poll_releases_the_session_promptly() {
    let mock = MockToday::start(Faults {
        scenario: Scenario::StreamingDisconnect,
        history_delay_ms: 3_000,
        history_running_reads: 1,
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "disconnect-poll", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    loop {
        if matches!(event(&mut turn).await, ActorTurnEvent::TextDelta(_)) {
            break;
        }
    }
    tokio::time::timeout(Duration::from_secs(4), async {
        while mock.audit().history_reads < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the delayed periodic history read should begin");

    drop(turn);
    let cleanup = tokio::time::timeout(Duration::from_millis(1_000), async {
        while manager.session_count() > 0 || manager.devices().leased_count("disconnect-poll") > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        cleanup.is_ok(),
        "client disconnect during a later history poll must cancel it and release its device lease"
    );
    manager.shutdown().await;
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
    assert_eq!(audit.uploads[0].uploaded_file["filename"], "context.md");
    let uploaded = std::str::from_utf8(&audit.uploads[0].bytes).unwrap();
    assert!(uploaded.contains("Keep original instructions"));
    assert_eq!(audit.requests.len(), 2);
    let inline = audit.requests[1].payload["body"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    for excerpt in [
        "Read the workspace",
        "apply_patch",
        "HEAD",
        "TAIL",
        "omitted",
    ] {
        assert!(
            inline.contains(excerpt),
            "missing inline fragment {excerpt}"
        );
    }
    assert!(
        audit
            .requests
            .iter()
            .all(|request| request.payload["target"]["type"] == "new_task")
    );
    assert_eq!(
        audit.requests[1].payload["body"]["parts"][1]["uploadedFile"],
        audit.uploads[0].uploaded_file
    );
    assert_eq!(audit.ws_opened, 2);
    assert!(audit.results.is_empty());
}

#[tokio::test]
async fn l2_retries_413_with_a_smaller_inline_body_when_context_is_already_attached() {
    let mock = MockToday::start(Faults {
        scenario: Scenario::SuspendedDisconnect,
        max_message_bytes: Some(2_600),
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = mock.config(dir.path());
    config.attachment_threshold_bytes = 2_100;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "shrink-rebuild", 3_600);
    let goal = "Read the workspace carefully. ".repeat(45);
    let mut initial = request();
    initial.messages[0].content = goal.clone();
    let mut turn = manager.dispatch_turn(initial).await.unwrap();
    let calls = loop {
        if let ActorTurnEvent::ToolCalls(calls) = event(&mut turn).await {
            break calls;
        }
    };
    drop(turn);
    wait_until(|| mock.audit().ws_closed == 1).await;
    assert!(mock.audit().uploads.is_empty());

    let result = "Keep this current tool output inline.\n".repeat(14);
    let mut rebuilt = manager
        .dispatch_turn(outputs(&calls, json!(result)))
        .await
        .unwrap();
    assert_eq!(rebuilt.recovery.borrow().mode, RecoveryMode::Rebuilt);
    drain_completed(&mut rebuilt).await;

    let audit = mock.audit();
    assert_eq!(audit.envelopes_rejected_413, 1);
    assert_eq!(audit.requests.len(), 2);
    assert_eq!(audit.uploads.len(), 2);
    for upload in &audit.uploads {
        assert_eq!(upload.uploaded_file["filename"], "context.md");
    }
    let parts = &audit.requests[1].payload["body"]["parts"];
    assert_eq!(parts[1]["uploadedFile"], audit.uploads[1].uploaded_file);
    let inline = parts[0]["text"].as_str().unwrap();
    assert_eq!(inline.matches(result.as_str()).count(), calls.len());
    assert!(!inline.contains(goal.as_str()));
    let archive = std::str::from_utf8(&audit.uploads[1].bytes).unwrap();
    assert!(archive.contains(goal.as_str()));
    assert_eq!(
        rebuilt.session_metrics.borrow().context_attachment_bytes,
        archive.len()
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn oversized_prompt_does_not_retry_an_identical_attachment() {
    let mock = MockToday::start(Faults {
        max_message_bytes: Some(1),
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    for threshold in [0, 1] {
        let mut config = mock.config(dir.path());
        config.attachment_threshold_bytes = threshold;
        let manager = mock.manager(&config);
        MockToday::add_account(&manager, "already-attached", 3_600);
        let error = manager.dispatch_turn(request()).await.err().unwrap();
        assert_eq!(error.status, Some(StatusCode::PAYLOAD_TOO_LARGE));
        manager.shutdown().await;
    }
    let audit = mock.audit();
    assert_eq!(audit.envelopes_rejected_413, 2);
    assert_eq!(audit.uploads.len(), 2);
    assert!(audit.requests.is_empty());
}

#[tokio::test]
async fn l2_keeps_live_base64_tool_results_and_folds_archived_results() {
    let (mock, dir) = setup(Scenario::ToolLoop).await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "base64-rebuild", 3_600);
    let mut turn = manager.dispatch_turn(request()).await.unwrap();
    let calls = loop {
        if let ActorTurnEvent::ToolCalls(calls) = event(&mut turn).await {
            break calls;
        }
    };
    let archived = "QVJD".repeat(2_400);
    let mut first_results = outputs(&calls, json!("ordinary tool result"));
    first_results.tool_outputs[0].output = json!(archived);
    let mut next = manager.dispatch_turn(first_results).await.unwrap();
    let calls = extract_calls(event(&mut next).await);

    let live = "REVG".repeat(2_400);
    let mut live_results = outputs(&calls, json!(live));
    live_results.instructions = "Use these updated instructions".into();
    let mut rebuilt = manager.dispatch_turn(live_results).await.unwrap();
    assert_eq!(rebuilt.recovery.borrow().mode, RecoveryMode::Rebuilt);
    drain_completed(&mut rebuilt).await;

    let audit = mock.audit();
    assert_eq!(audit.requests.len(), 2);
    assert_eq!(audit.results[0]["data"], archived);
    let inline = audit.requests[1].payload["body"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(inline.contains(live.as_str()));
    assert!(!inline.contains(archived.as_str()));
    assert_eq!(
        inline
            .matches("[omitted raw base64 blob: 9600 bytes]")
            .count(),
        1
    );
    manager.shutdown().await;
}

#[tokio::test]
async fn l2_rebuild_preserves_namespaced_call_identity_in_history() {
    let (mock, dir) = setup(Scenario::NamespacedSuspendedDisconnect).await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "namespaced-rebuild", 3_600);

    let mut request = request();
    request.tools = vec![NormalizedTool {
        name: "close_agent".into(),
        namespace: Some("multi_agent_v1".into()),
        kind: ToolKind::Function,
        description: "Close an agent".into(),
        parameters: json!({"type": "object", "properties": {"agent_id": {"type": "string"}}}),
        format: None,
    }];
    let mut turn = manager.dispatch_turn(request).await.unwrap();
    let calls = loop {
        if let ActorTurnEvent::ToolCalls(calls) = event(&mut turn).await {
            break calls;
        }
    };
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].namespace.as_deref(), Some("multi_agent_v1"));
    drop(turn);
    wait_until(|| mock.audit().ws_closed == 1).await;

    let mut rebuilt = manager
        .dispatch_turn(outputs(&calls, json!("agent closed")))
        .await
        .unwrap();
    assert_eq!(rebuilt.recovery.borrow().mode, RecoveryMode::Rebuilt);
    assert!(matches!(
        event(&mut rebuilt).await,
        ActorTurnEvent::TextDelta(text) if text == "Rebuilt answer."
    ));

    let prompt = mock.audit().requests[1].payload.to_string();
    let qualified_call = format!("multi_agent_v1.close_agent ({}):", calls[0].call_id);
    assert_eq!(
        prompt.matches(&qualified_call).count(),
        2,
        "the rebuilt prompt must retain the namespace on both the call and its result"
    );
    manager.shutdown().await;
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
                namespace: None,
                kind: ToolKind::Function,
                description: "Echo a message".into(),
                parameters: json!({"properties": {"command": {"type": "array"}}}),
                format: None,
            },
            NormalizedTool {
                name: "apply_patch".into(),
                namespace: None,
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

#[tokio::test]
async fn idle_websocket_keeps_pong_peer_and_closes_half_open_peer() {
    use today_codex_gateway::today::ws_client::TodayWsClient;
    let dir = tempfile::tempdir().unwrap();
    let healthy = MockToday::start(Faults::default()).await;
    let silent = MockToday::start(Faults {
        ws_blackhole_after_hello: true,
        ..Faults::default()
    })
    .await;
    let mut config = healthy.config(dir.path());
    config.heartbeat_interval_ms = 1_000;
    let client = TodayWsClient::connect(
        &config,
        &TodayHttpClient::new(&config).unwrap(),
        "seed-idle-probe",
        "healthy-device",
    )
    .await
    .unwrap();
    let mut config = silent.config(dir.path());
    config.heartbeat_interval_ms = 1_000;
    let mut half_open = TodayWsClient::connect(
        &config,
        &TodayHttpClient::new(&config).unwrap(),
        "seed-idle-probe",
        "silent-device",
    )
    .await
    .unwrap();
    // Exercise the production 90s floor with real sockets, without a test-only timeout.
    let start = tokio::time::Instant::now();
    assert!(
        tokio::time::timeout(Duration::from_secs(105), half_open.next_event())
            .await
            .unwrap()
            .is_none()
    );
    assert!(start.elapsed() >= Duration::from_secs(89));
    assert!(half_open.is_closed());
    assert!(
        !client.is_closed(),
        "Pong frames must reset the read deadline"
    );
    assert!(healthy.audit().pings >= 3);
    assert!(healthy.audit().heartbeats >= 3);
}

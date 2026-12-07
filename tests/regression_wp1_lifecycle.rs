mod common;

use std::time::Duration;

use common::{
    gateway::{Gateway, wait_until},
    mock_today_server::{Faults, MockToday, Scenario},
};
use serde_json::{Value, json};
use today_codex_gateway::bridge::{
    ActorTurnEvent, NormalizedMessage, NormalizedTool, NormalizedTurnRequest, ToolKind,
    ToolOutputItem,
};

fn tool_request(tools: bool) -> NormalizedTurnRequest {
    NormalizedTurnRequest {
        model: "glm-5.3".into(),
        messages: vec![NormalizedMessage::new("user", "offline lifecycle fixture")],
        tools: if tools {
            vec![
                NormalizedTool {
                    name: "exec_command".into(),
                    kind: ToolKind::Function,
                    description: "test".into(),
                    parameters: json!({"type": "object"}),
                    format: None,
                },
                NormalizedTool {
                    name: "apply_patch".into(),
                    kind: ToolKind::Custom,
                    description: "test".into(),
                    parameters: Value::Null,
                    format: None,
                },
            ]
        } else {
            vec![]
        },
        ..Default::default()
    }
}

#[tokio::test]
#[ignore = "pending WP1: F01"]
async fn f01_single_account_preempts_idle_sessions_and_rebuilds_evicted_session() {
    let gw = Gateway::start(Scenario::Simple).await;
    let mut first_response_id = String::new();
    for index in 0..10 {
        let response = gw
            .client
            .post(gw.url("/v1/responses"))
            .header("session_id", format!("sess-{index}"))
            .json(&json!({
                "model": "glm-5.3",
                "input": format!("independent request {index}"),
                "stream": false
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            response.status().as_u16(),
            200,
            "session {index} should succeed via idle slot preemption"
        );
        let body: Value = response.json().await.unwrap();
        if index == 0 {
            first_response_id = body["id"].as_str().unwrap().to_owned();
        }
    }

    let followup = gw
        .client
        .post(gw.url("/v1/responses"))
        .header("session_id", "sess-0")
        .json(&json!({
            "model": "glm-5.3",
            "previous_response_id": first_response_id,
            "input": "continue after preemption",
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(followup.status().as_u16(), 200);
    let _: Value = followup.json().await.unwrap();
    let audit = gw.mock.audit();
    assert_eq!(audit.requests.len(), 11);
    assert_eq!(audit.requests[10].payload["target"]["type"], "new_task");
    gw.server.shutdown().await.unwrap();
}

#[tokio::test]
#[ignore = "pending WP1: F07"]
async fn f07_late_parallel_tool_call_is_exposed_not_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults {
        scenario: Scenario::ToolLoop,
        late_tool_delay_ms: Some(180),
        ..Faults::default()
    })
    .await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "offline-late-tool", 3_600);

    let mut turn = manager.dispatch_turn(tool_request(true)).await.unwrap();
    let mut first_calls = Vec::new();
    while let Some(event) = turn.events.recv().await {
        if let ActorTurnEvent::ToolCalls(calls) = event {
            first_calls = calls;
            break;
        }
    }
    assert!(!first_calls.is_empty());

    tokio::time::sleep(Duration::from_millis(300)).await;
    let audit = mock.audit();
    assert!(
        !audit.results.iter().any(|r| r["success"] == false),
        "late parallel tool call must not be rejected as unavailable: {:?}",
        audit.results
    );

    let outputs: Vec<ToolOutputItem> = first_calls
        .iter()
        .map(|call| ToolOutputItem {
            call_id: call.call_id.clone(),
            output: json!({"ok": true}),
            is_error: false,
        })
        .collect();
    let mut next_turn = manager
        .dispatch_turn(NormalizedTurnRequest {
            model: "glm-5.3".into(),
            tool_outputs: outputs,
            ..tool_request(true)
        })
        .await
        .unwrap();
    let mut saw_late_tool = false;
    while let Some(event) = next_turn.events.recv().await {
        if let ActorTurnEvent::ToolCalls(calls) = event
            && calls.iter().any(|c| c.name == "apply_patch")
        {
            saw_late_tool = true;
            break;
        }
    }
    assert!(
        saw_late_tool,
        "late apply_patch tool call should appear in next response"
    );
    manager.shutdown().await;
}

#[tokio::test]
#[ignore = "pending WP1: F14"]
async fn f14_client_disconnect_before_tool_batch_stops_run_and_cleans_session() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults {
        scenario: Scenario::ToolLoop,
        ..Faults::default()
    })
    .await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "offline-cancel", 3_600);

    let turn = manager.dispatch_turn(tool_request(true)).await.unwrap();
    drop(turn);

    tokio::time::timeout(Duration::from_secs(1), async {
        wait_until(|| manager.session_count() == 0 && mock.audit().ws_closed >= 1).await;
    })
    .await
    .expect("dropped turn should stop run and clean up session within 1s");

    let before_progress = mock.audit().progress.len();
    tokio::time::sleep(Duration::from_millis(250)).await;
    let after_progress = mock.audit().progress.len();
    assert_eq!(before_progress, 0);
    assert_eq!(after_progress, 0);
    manager.shutdown().await;
}

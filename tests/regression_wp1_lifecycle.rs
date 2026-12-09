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
use today_codex_gateway::server::{GatewayState, start_test_server};

fn tool_request(tools: bool) -> NormalizedTurnRequest {
    NormalizedTurnRequest {
        model: "glm-5.3".into(),
        messages: vec![NormalizedMessage::new("user", "offline lifecycle fixture")],
        tools: if tools {
            vec![
                NormalizedTool {
                    name: "exec_command".into(),
                    namespace: None,
                    kind: ToolKind::Function,
                    description: "test".into(),
                    parameters: json!({"type": "object"}),
                    format: None,
                },
                NormalizedTool {
                    name: "apply_patch".into(),
                    namespace: None,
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
async fn distinct_concurrent_full_history_requests_fork_without_sharing_state() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults {
        hold_responses: true,
        ..Faults::default()
    })
    .await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "concurrent-history", 3_600);
    let request = |content| NormalizedTurnRequest {
        session_key: Some("shared-dsh-session".into()),
        messages: vec![NormalizedMessage::new("user", content)],
        ..Default::default()
    };

    let first = manager.dispatch_turn(request("first task")).await.unwrap();
    let second = manager
        .dispatch_turn(request("background task"))
        .await
        .unwrap();
    assert_ne!(first.response_id, second.response_id);
    let third = manager.dispatch_turn(request("third task")).await.unwrap();
    assert_eq!(manager.session_count(), 3);

    let duplicate = match manager.dispatch_turn(request("background task")).await {
        Err(error) => error,
        Ok(_) => panic!("an identical in-flight request must not execute twice"),
    };
    assert_eq!(
        duplicate.to_string(),
        "Today session is busy or waiting for tool outputs"
    );
    let duplicate_first = match manager.dispatch_turn(request("first task")).await {
        Err(error) => error,
        Ok(_) => panic!("switching session branches must not bypass in-flight deduplication"),
    };
    assert_eq!(
        duplicate_first.to_string(),
        "Today session is busy or waiting for tool outputs"
    );

    let mut followup = request("follow up on the first task");
    followup.previous_response_id = Some(first.response_id.clone());
    let rejected = match manager.dispatch_turn(followup).await {
        Err(error) => error,
        Ok(_) => panic!("a response must not redirect away from its running branch"),
    };
    assert_eq!(
        rejected.to_string(),
        "Today session is busy or waiting for tool outputs"
    );

    drop(first);
    drop(second);
    drop(third);
    manager.shutdown().await;
    let audit = mock.audit();
    assert_eq!(audit.requests.len(), 3);
    assert!(
        audit
            .requests
            .iter()
            .all(|request| request.payload["target"]["type"] == "new_task")
    );
}

#[tokio::test]
async fn waiting_for_tools_still_rejects_a_new_user_turn() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults {
        scenario: Scenario::ToolLoop,
        ..Faults::default()
    })
    .await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "suspended-turn", 3_600);
    let mut turn = manager
        .dispatch_turn(NormalizedTurnRequest {
            session_key: Some("suspended-dsh-session".into()),
            ..tool_request(true)
        })
        .await
        .unwrap();
    while let Some(event) = turn.events.recv().await {
        if matches!(event, ActorTurnEvent::ToolCalls(_)) {
            break;
        }
    }

    let rejected = match manager
        .dispatch_turn(NormalizedTurnRequest {
            session_key: Some("suspended-dsh-session".into()),
            messages: vec![NormalizedMessage::new(
                "user",
                "new turn before tool output",
            )],
            ..tool_request(true)
        })
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("a suspended session must wait for its tool results"),
    };
    assert_eq!(
        rejected.to_string(),
        "Today session is busy or waiting for tool outputs"
    );
    drop(turn);
    manager.shutdown().await;
}

#[tokio::test]
async fn dsh_parallel_responses_keep_the_latest_branch_when_an_old_turn_finishes_late() {
    let mock = MockToday::start(Faults {
        hold_responses: true,
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = mock.config(dir.path());
    config.turn_timeout_ms = 15_000;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "dsh-http", 3_600);
    MockToday::add_account(&manager, "dsh-http-second", 3_600);
    let server = start_test_server(GatewayState::new(config, manager.clone()))
        .await
        .unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://{}/v1/responses", server.address);
    let request = |content| {
        json!({
            "model": "glm-5.3",
            "input": content,
            "prompt_cache_key": "dsh-parallel",
            "stream": false,
        })
    };
    let first = tokio::spawn({
        let client = client.clone();
        let url = url.clone();
        async move {
            client
                .post(url)
                .json(&request("first DSH task"))
                .send()
                .await
                .unwrap()
        }
    });
    wait_until(|| mock.audit().requests.len() == 1).await;
    let second = tokio::spawn({
        let client = client.clone();
        let url = url.clone();
        async move {
            client
                .post(url)
                .json(&request("second DSH task"))
                .send()
                .await
                .unwrap()
        }
    });
    wait_until(|| mock.audit().requests.len() == 2).await;
    assert_eq!(manager.session_count(), 2);

    let latest_conversation_id = mock.held_conversation_id(1);
    mock.release_held_response(1);
    let second = second.await.unwrap();
    assert_eq!(second.status(), 200);
    mock.release_held_response(0);
    assert_eq!(first.await.unwrap().status(), 200);

    let followup = tokio::spawn(async move {
        client
            .post(url)
            .json(&request("follow-up on latest DSH task"))
            .send()
            .await
            .unwrap()
    });
    wait_until(|| mock.audit().requests.len() == 3).await;
    let audit = mock.audit();
    assert_eq!(
        audit.requests[2].payload["conversationId"],
        latest_conversation_id
    );
    assert!(audit.requests[2].payload.get("target").is_none());
    mock.release_held_response(2);
    assert_eq!(followup.await.unwrap().status(), 200);
    server.shutdown().await.unwrap();
    manager.shutdown().await;
}

#[tokio::test]
async fn completed_branches_release_their_active_routes() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults::default()).await;
    let manager = mock.manager(&mock.config(dir.path()));
    MockToday::add_account(&manager, "completed-branches", 3_600);
    let request = |content| NormalizedTurnRequest {
        session_key: Some("completed-dsh-session".into()),
        messages: vec![NormalizedMessage::new("user", content)],
        ..Default::default()
    };

    for content in ["first", "second", "third"] {
        let mut turn = manager.dispatch_turn(request(content)).await.unwrap();
        while let Some(event) = turn.events.recv().await {
            if matches!(event, ActorTurnEvent::Completed { .. }) {
                break;
            }
        }
    }
    assert_eq!(manager.session_count(), 1);
    assert_eq!(mock.audit().requests.len(), 3);
    manager.shutdown().await;
}

#[tokio::test]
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
            images: Vec::new(),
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

#[tokio::test]
async fn f01_busy_device_slots_wait_then_return_503_with_retry_after() {
    let gw = Gateway::configure(Scenario::ToolLoop, "busy-acct", |config| {
        config.max_devices_per_account = 1;
        config.device_acquire_wait_ms = 120;
    })
    .await;

    let first = gw
        .post(
            "/v1/responses",
            json!({
                "model": "glm-5.3",
                "input": "Hold slot in SuspendedWaitingTools",
                "tools": [{
                    "type": "function",
                    "name": "exec_command",
                    "description": "test",
                    "parameters": {"type": "object"}
                }],
                "stream": false
            }),
        )
        .await;
    let first_body: Value = first.json().await.unwrap();
    assert!(
        first_body["output"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["type"] == "function_call")
    );

    let start = tokio::time::Instant::now();
    let second = gw
        .client
        .post(gw.url("/v1/responses"))
        .header("session_id", "second-session")
        .json(&json!({
            "model": "glm-5.3",
            "input": "Should wait then 503",
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    let elapsed = start.elapsed();
    assert_eq!(second.status().as_u16(), 503);
    assert!(
        second.headers().contains_key(reqwest::header::RETRY_AFTER),
        "503 response should include Retry-After header"
    );
    assert!(
        elapsed >= Duration::from_millis(100),
        "expected bounded wait before 503, got {elapsed:?}"
    );
    gw.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn f01_busy_device_slot_wakes_on_release_within_wait_window() {
    let dir = tempfile::tempdir().unwrap();
    let mock = MockToday::start(Faults {
        scenario: Scenario::ToolLoop,
        ..Faults::default()
    })
    .await;
    let mut config = mock.config(dir.path());
    config.max_devices_per_account = 1;
    config.device_acquire_wait_ms = 2_000;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "wake-acct", 3_600);

    let turn1 = manager.dispatch_turn(tool_request(true)).await.unwrap();
    wait_until(|| manager.session_count() == 1).await;

    let manager_clone = manager.clone();
    let waiter =
        tokio::spawn(async move { manager_clone.dispatch_turn(tool_request(false)).await });

    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(turn1);
    wait_until(|| mock.audit().ws_closed >= 1).await;

    let mut turn2 = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter should wake promptly when slot is released")
        .unwrap()
        .unwrap();
    let mut saw_event = false;
    while let Some(event) = turn2.events.recv().await {
        if matches!(
            event,
            ActorTurnEvent::TextDelta(_)
                | ActorTurnEvent::ReasoningDelta(_)
                | ActorTurnEvent::ToolCalls(_)
                | ActorTurnEvent::Completed { .. }
        ) {
            saw_event = true;
            break;
        }
    }
    assert!(saw_event);
    manager.shutdown().await;
}

#[tokio::test]
async fn f01_concurrent_preemption_handles_multiple_waiters_cleanly() {
    let gw = Gateway::configure(Scenario::Simple, "conc-acct", |config| {
        config.max_devices_per_account = 2;
        config.device_acquire_wait_ms = 2_000;
    })
    .await;

    for index in 0..2 {
        let resp = gw
            .client
            .post(gw.url("/v1/responses"))
            .header("session_id", format!("seed-{index}"))
            .json(&json!({
                "model": "glm-5.3",
                "input": format!("seed {index}"),
                "stream": false
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200);
    }

    let mut set = tokio::task::JoinSet::new();
    for index in 0..4 {
        let client = gw.client.clone();
        let url = gw.url("/v1/responses");
        set.spawn(async move {
            let resp = client
                .post(url)
                .header("session_id", format!("concurrent-{index}"))
                .json(&json!({
                    "model": "glm-5.3",
                    "input": format!("concurrent {index}"),
                    "stream": false
                }))
                .send()
                .await
                .unwrap();
            resp.status().as_u16()
        });
    }
    while let Some(res) = set.join_next().await {
        assert_eq!(res.unwrap(), 200);
    }
    gw.server.shutdown().await.unwrap();
}

mod common;

use reqwest::header;
use serde_json::{Value, json};

use common::{gateway::Gateway, mock_today_server::Scenario};

const RESPONSE_EVENTS: &[&str] = &[
    "response.created",
    "response.in_progress",
    "response.output_item.added",
    "response.content_part.added",
    "response.output_text.delta",
    "response.output_text.done",
    "response.content_part.done",
    "response.output_item.done",
    "response.completed",
];

#[tokio::test]
async fn codex_request_options_and_namespaced_tools_preserve_the_wire_contract() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let mut tools = vec![json!({
        "type": "function",
        "name": "exec_command",
        "description": "Run a workspace command",
        "parameters": {"type": "object", "properties": {"cmd": {"type": "string"}}}
    })];
    tools.push(json!({
        "type": "namespace",
        "name": "codex_tools",
        "tools": [{"type": "function", "name": "nested_host_tool"}]
    }));

    let response = gateway
        .client
        .post(gateway.url("/v1/responses"))
        .json(&json!({
            "model": "glm-5.3",
            "instructions": "Follow the latest developer direction.",
            "input": [
                {"type": "reasoning", "id": "rs_previous", "summary": [{"type": "summary_text", "text": "Earlier reasoning"}], "encrypted_content": "opaque"},
                {"type": "message", "role": "developer", "content": "Use local tools when needed."},
                {"type": "message", "role": "assistant", "content": [{"type": "refusal", "refusal": "I cannot assist with that part."}]},
                {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Continue safely."}]}
            ],
            "tools": tools,
            "tool_choice": {
                "type": "allowed_tools",
                "mode": "auto",
                "tools": [
                    {"type": "function", "name": "exec_command"},
                    {"type": "namespace", "name": "codex_tools", "tools": [
                        {"type": "function", "name": "nested_host_tool"}
                    ]}
                ]
            },
            "stream": true,
            "store": false,
            "reasoning": {"effort": "medium", "summary": "auto"},
            "text": {"format": {"type": "text"}},
            "truncation": "auto",
            "include": ["reasoning.encrypted_content"],
            "prompt_cache_key": "wire-conformance-session",
            "service_tier": "default",
            "parallel_tool_calls": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream; charset=utf-8"
    );
    let body = response.text().await.unwrap();
    let frames = common::gateway::frames(&body);
    assert_eq!(
        frames
            .iter()
            .map(|(name, _)| name.unwrap())
            .collect::<Vec<_>>(),
        RESPONSE_EVENTS
    );
    let events: Vec<Value> = frames
        .iter()
        .enumerate()
        .map(|(sequence, (_, data))| {
            let event: Value = serde_json::from_str(data).unwrap();
            assert_eq!(event["sequence_number"], sequence);
            event
        })
        .collect();
    assert_eq!(events[4]["delta"], "Done.");
    assert_eq!(events[7]["item"], events[8]["response"]["output"][0]);

    let audit = gateway.mock.audit();
    let prompt = &audit.requests[0].payload["body"]["parts"][0]["text"];
    for text in [
        "Use local tools when needed.",
        "I cannot assist with that part.",
        "Continue safely.",
    ] {
        assert!(prompt.as_str().unwrap().contains(text), "missing {text}");
    }
    let catalog = &audit.tool_catalogs[&audit.requests[0].device_id][0]["tools"];
    assert_eq!(catalog.as_array().unwrap().len(), 2);
    assert!(
        catalog
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["capabilityId"] == "codex__exec_command")
    );
    assert!(
        catalog
            .to_string()
            .contains("codex__codex_tools__nested_host_tool")
    );
    assert!(!catalog.to_string().contains("search"));
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn namespaced_function_call_sse_and_replay_keep_response_namespace_fields() {
    let gateway = Gateway::start(Scenario::NamespacedToolCall).await;
    let tools = json!([{
        "type": "namespace",
        "name": "multi_agent_v1",
        "tools": [
            {"type": "function", "name": "close_agent", "description": "Close an agent", "parameters": {"type": "object", "properties": {"agent_id": {"type": "string"}}}},
            {"type": "function", "name": "resume_agent", "description": "Resume an agent", "parameters": {"type": "object", "properties": {"agent_id": {"type": "string"}}}},
            {"type": "function", "name": "send_input", "description": "Send input", "parameters": {"type": "object"}},
            {"type": "function", "name": "spawn_agent", "description": "Spawn an agent", "parameters": {"type": "object"}},
            {"type": "function", "name": "wait_agent", "description": "Wait for an agent", "parameters": {"type": "object"}}
        ]
    }]);
    let initial = gateway
        .client
        .post(gateway.url("/v1/responses"))
        .json(&json!({
            "model": "glm-5.3",
            "input": "Close the idle agent.",
            "tools": tools,
            "tool_choice": {
                "type": "allowed_tools",
                "mode": "required",
                "tools": [{"type": "namespace", "name": "multi_agent_v1", "tools": [
                    {"type": "function", "name": "close_agent"}
                ]}]
            },
            "stream": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(initial.status(), reqwest::StatusCode::OK);
    let body = initial.text().await.unwrap();
    let frames = common::gateway::frames(&body);
    let events: Vec<Value> = frames
        .into_iter()
        .enumerate()
        .map(|(sequence, (name, data))| {
            let event: Value = serde_json::from_str(data).unwrap();
            assert_eq!(name, event["type"].as_str());
            assert_eq!(event["sequence_number"], sequence);
            event
        })
        .collect();
    let added = events
        .iter()
        .find(|event| {
            event["type"] == "response.output_item.added"
                && event["item"]["type"] == "function_call"
        })
        .unwrap();
    assert_eq!(added["item"]["name"], "close_agent");
    assert_eq!(added["item"]["namespace"], "multi_agent_v1");
    let done = events
        .iter()
        .find(|event| event["type"] == "response.function_call_arguments.done")
        .unwrap();
    assert_eq!(done["name"], "close_agent");
    assert_eq!(done["namespace"], "multi_agent_v1");
    let terminal = events.last().unwrap();
    assert_eq!(terminal["type"], "response.completed");
    let call = terminal["response"]["output"][0].clone();
    assert_eq!(call["namespace"], "multi_agent_v1");

    let resumed: Value = gateway
        .post(
            "/v1/responses",
            json!({
                "model": "glm-5.3",
                "previous_response_id": terminal["response"]["id"],
                "tools": tools,
                "tool_choice": {
                    "type": "allowed_tools",
                    "mode": "required",
                    "tools": [{"type": "namespace", "name": "multi_agent_v1", "tools": [
                        {"type": "function", "name": "close_agent"}
                    ]}]
                },
                "input": [
                    call.clone(),
                    {"type": "function_call_output", "call_id": call["call_id"], "output": "closed"}
                ],
                "stream": false
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(resumed["status"], "completed");
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 1);
    assert_eq!(audit.results.len(), 1);
    let catalog = &audit.tool_catalogs[&audit.requests[0].device_id][0]["tools"];
    assert_eq!(catalog.as_array().unwrap().len(), 1);
    assert_eq!(
        catalog[0]["capabilityId"],
        "codex__multi_agent_v1__close_agent"
    );
    gateway.server.shutdown().await.unwrap();
}

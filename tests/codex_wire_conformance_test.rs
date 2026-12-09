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
                {"type": "tool_search_call", "arguments": {"query": "Find deferred tools"}},
                {"type": "tool_search_output", "tools": [{"type": "function", "name": "deferred_tool"}]},
                {"type": "web_search_call", "action": {"type": "search", "query": "Earlier web search"}},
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
            "max_output_tokens": 8192,
            "include": ["reasoning.encrypted_content"],
            "prompt_cache_key": "wire-conformance-session",
            "service_tier": "default",
            "parallel_tool_calls": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(
        response.headers()["x-today-ignored"],
        "reasoning.effort,reasoning.summary,truncation,service_tier,parallel_tool_calls=false,max_output_tokens,store,include,text.format"
    );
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
    let prompt = audit.requests[0].payload["body"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    for text in [
        "Use local tools when needed.",
        "I cannot assist with that part.",
        "Continue safely.",
    ] {
        assert!(prompt.contains(text), "missing {text}");
    }
    for history in [
        "Earlier reasoning",
        "Find deferred tools",
        "deferred_tool",
        "Earlier web search",
    ] {
        assert!(!prompt.contains(history), "replayed {history}");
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
async fn codex_history_replays_agent_messages_and_local_shell_results_with_images() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let image = json!({
        "type": "input_image",
        "image_url": "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC",
    });
    let action = json!({"type": "exec", "command": ["pwd"]});
    let response: Value = gateway
        .post(
            "/v1/responses",
            json!({"input": [
                {"type": "agent_message", "author": " café ", "recipient": " reviewer ", "content": [
                    {"type": "input_text", "text": "Before"},
                    image,
                    {"type": "output_text", "text": "After"}
                ]},
                {"type": "agent_message", "author": " worker ", "recipient": " ", "content": "From the worker"},
                {"type": "agent_message", "recipient": " coordinator ", "content": "For the coordinator"},
                {"type": "agent_message", "author": " ", "content": "Unlabeled text"},
                {"type": "agent_message", "author": "image-only-worker", "content": [image]},
                {"type": "local_shell_call", "call_id": "call_shell", "action": action},
                {"type": "local_shell_call_output", "call_id": "call_shell", "is_error": true, "output": [
                    {"type": "input_text", "text": "Before output image"},
                    image,
                    {"type": "input_text", "text": "After output image"}
                ]},
                {"type": "local_shell_call", "call_id": "call_named", "name": "named_shell"},
                {"type": "message", "role": "user", "content": "Continue the task."}
            ]}),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(response["status"], "completed");

    let audit = gateway.mock.audit();
    let parts = audit.requests[0].payload["body"]["parts"]
        .as_array()
        .unwrap();
    let prompt = parts[0]["text"].as_str().unwrap();
    for text in [
        "user:\n[agent_message from café to reviewer]\nBefore\n[Image 1]\nAfter",
        "user:\n[agent_message from worker]\nFrom the worker",
        "user:\n[agent_message to coordinator]\nFor the coordinator",
        "user:\nUnlabeled text",
        "user:\n\n[Image 2]\n",
        &format!("assistant tool call:\nlocal_shell (call_shell):\n{action}"),
        "tool error:\nlocal_shell (call_shell):\nBefore output image\n[Image 3]\nAfter output image",
        "assistant tool call:\nnamed_shell (call_named):\nnull",
        "user:\nContinue the task.",
    ] {
        assert!(prompt.contains(text), "missing {text}\n{prompt}");
    }
    assert!(!prompt.contains("image-only-worker"));
    assert_eq!(parts.len(), 4);
    assert_eq!(audit.uploads.len(), 1);
    for part in &parts[1..] {
        assert_eq!(part["type"], "image");
        assert_eq!(part["uploadedFile"], audit.uploads[0].uploaded_file);
    }
    assert!(audit.results.is_empty());
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn codex_history_rejects_unsupported_top_level_and_nested_content() {
    let gateway = Gateway::start(Scenario::Simple).await;
    for kind in [
        "audio",
        "video",
        "input_audio",
        "input_file",
        "unknown_item",
    ] {
        let part = json!({"type": kind});
        for item in [
            part.clone(),
            json!({"type": "agent_message", "content": [part]}),
            json!({"type": "local_shell_call_output", "call_id": "call_shell", "output": [part]}),
        ] {
            let response = gateway
                .client
                .post(gateway.url("/v1/responses"))
                .json(&json!({"input": [item]}))
                .send()
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                reqwest::StatusCode::BAD_REQUEST,
                "{item}"
            );
            let body: Value = response.json().await.unwrap();
            assert_eq!(body["error"]["type"], "invalid_request_error", "{item}");
            assert_eq!(body["error"]["code"], "invalid_request", "{item}");
            let message = body["error"]["message"].as_str().unwrap();
            assert!(message.starts_with("[TGW-REQ-400]"), "{message}");
            assert!(
                message.contains("Only text and image message content is supported"),
                "{message}"
            );
        }
    }
    assert!(gateway.mock.audit().registrations.is_empty());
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

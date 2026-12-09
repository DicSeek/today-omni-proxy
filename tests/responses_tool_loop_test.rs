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

#[tokio::test]
async fn json_rejections_distinguish_size_media_type_and_invalid_json() {
    let gateway = Gateway::start(Scenario::Simple).await;
    for path in [PATH, "/v1/chat/completions"] {
        for (content_type, body, status, code, marker) in [
            (
                "application/json",
                "x".repeat(32 * 1024 * 1024 + 1),
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "[TGW-REQ-413]",
            ),
            (
                "text/plain",
                "{}".into(),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
                "[TGW-REQ-415]",
            ),
            (
                "application/json",
                "{".into(),
                StatusCode::BAD_REQUEST,
                "invalid_json",
                "[TGW-REQ-400]",
            ),
            (
                "application/json",
                r#"{"stream":"wrong-type"}"#.into(),
                StatusCode::BAD_REQUEST,
                "invalid_json",
                "[TGW-REQ-400]",
            ),
        ] {
            let response = gateway
                .client
                .post(gateway.url(path))
                .header(header::CONTENT_TYPE, content_type)
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), status);
            let body: Value = response.json().await.unwrap();
            assert_eq!(body["error"]["code"], code);
            assert!(body["error"]["message"].as_str().unwrap().contains(marker));
        }
    }
    assert!(gateway.mock.audit().requests.is_empty());
    gateway.server.shutdown().await.unwrap();
}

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
        if round < 5 {
            let usage = &response["usage"];
            let input = usage["input_tokens"].as_u64().unwrap();
            let output = usage["output_tokens"].as_u64().unwrap();
            assert!(input > 0 && output > 0);
            assert_eq!(usage["total_tokens"], input + output);
        }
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
    let snapshot: Value = gateway
        .client
        .get(gateway.url("/ui/api/observability"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let requests = snapshot["recent_requests"].as_array().unwrap();
    assert_eq!(requests.len(), 6);
    for (request, warned) in requests.iter().zip([true, true, true, false, false, false]) {
        assert_eq!(request["loop_warning"], warned);
        assert_eq!(request["rebuild_count"], 0);
    }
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
        let response = gateway.post(PATH, json!({
            "model": "deepseek-v4.1-flash", "input": input, "tools": tools(), "stream": false
        })).await;
        assert_eq!(
            response.headers()["x-today-usage-source"],
            if round < 5 { "estimated" } else { "upstream" }
        );
        let response: Value = response.json().await.unwrap();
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

#[tokio::test]
async fn allowed_tools_choice_filters_and_requires_only_the_listed_tool() {
    assert_required_choice(
        json!({
            "type": "allowed_tools",
            "mode": "required",
            "tools": [{"type": "function", "name": "exec_command"}]
        }),
        1,
    )
    .await;
}

#[tokio::test]
async fn namespaced_tool_calls_preserve_namespace_through_continuation() {
    let gateway = Gateway::start(Scenario::NamespacedToolCall).await;
    let tool_definitions = json!([{
        "type": "namespace",
        "name": "multi_agent_v1",
        "tools": [
            {"type": "function", "name": "close_agent", "description": "Close an agent", "parameters": {"type": "object", "properties": {"agent_id": {"type": "string"}}}},
            {"type": "function", "name": "resume_agent", "description": "Resume an agent", "parameters": {"type": "object", "properties": {"agent_id": {"type": "string"}}}}
        ]
    }]);
    let first = gateway
        .post(
            PATH,
            json!({
                "model": "glm-5.3",
                "input": "Close the idle agent.",
                "tools": tool_definitions,
                "tool_choice": {
                    "type": "allowed_tools",
                    "mode": "required",
                    "tools": [{
                        "type": "function",
                        "name": "close_agent",
                        "namespace": "multi_agent_v1"
                    }]
                },
                "stream": false
            }),
        )
        .await
        .json::<Value>()
        .await
        .unwrap();
    let call = first["output"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call")
        .unwrap()
        .clone();
    assert_eq!(call["name"], "close_agent");
    assert_eq!(call["namespace"], "multi_agent_v1");
    assert_eq!(call["arguments"], r#"{"agent_id":"agent-1"}"#);

    let response = gateway
        .post(
            PATH,
            json!({
                "model": "glm-5.3",
                "previous_response_id": first["id"],
                "tools": tool_definitions,
                "tool_choice": {
                    "type": "allowed_tools",
                    "mode": "required",
                    "tools": [{
                        "type": "function",
                        "name": "close_agent",
                        "namespace": "multi_agent_v1"
                    }]
                },
                "input": [
                    call.clone(),
                    {"type": "function_call_output", "call_id": call["call_id"], "output": "closed"}
                ],
                "stream": false
            }),
        )
        .await
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(response["status"], "completed");
    assert_eq!(
        response["output"][0]["content"][0]["text"],
        "Namespace result accepted."
    );

    let audit = gateway.mock.audit();
    let catalog = &audit.tool_catalogs[&audit.requests[0].device_id][0]["tools"];
    assert_eq!(catalog.as_array().unwrap().len(), 1);
    assert_eq!(
        catalog[0]["capabilityId"],
        "codex__multi_agent_v1__close_agent"
    );
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn mcp_tools_are_rejected_with_an_explicit_limitation() {
    let gateway = Gateway::start(Scenario::Simple).await;
    for body in [
        json!({
            "input": "Search the docs.",
            "tools": [{"type": "mcp", "server_label": "docs", "name": "search"}]
        }),
        json!({
            "input": "Search the docs.",
            "tool_choice": {
                "type": "allowed_tools",
                "mode": "auto",
                "tools": [{"type": "mcp", "server_label": "docs", "name": "search"}]
            }
        }),
    ] {
        let response = gateway
            .client
            .post(gateway.url(PATH))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let error: Value = response.json().await.unwrap();
        let message = error["error"]["message"].as_str().unwrap();
        assert!(message.starts_with("[TGW-REQ-400]"), "{message}");
        assert!(message.contains("MCP tools are not supported by this gateway"));
    }
    assert!(gateway.mock.audit().requests.is_empty());
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn allowed_tools_builtin_uses_the_normalized_default_name() {
    let gateway = Gateway::configure(Scenario::Simple, "fixture-account", |config| {
        config.allow_cloud_web_search = true;
    })
    .await;
    let response = gateway
        .client
        .post(gateway.url(PATH))
        .json(&json!({
            "input": "Search if useful.",
            "tools": [{"type": "web_search_preview"}],
            "tool_choice": {
                "type": "allowed_tools",
                "mode": "auto",
                "tools": [{"type": "web_search_preview"}]
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["status"], "completed");

    let audit = gateway.mock.audit();
    let prompt = audit.requests[0].payload["body"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(prompt.contains("Cloud web search is permitted"));
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn allowed_tools_keeps_kind_identity_for_same_named_local_and_builtin_tools() {
    let gateway = Gateway::configure(Scenario::Simple, "fixture-account", |config| {
        config.allow_cloud_web_search = true;
    })
    .await;
    let local: Value = gateway
        .post(
            PATH,
            json!({
                "input": "Use only the function tool.",
                "tools": [
                    {"type": "function", "name": "web_search", "parameters": {"type": "object"}},
                    {"type": "web_search_preview"}
                ],
                "tool_choice": {
                    "type": "allowed_tools",
                    "mode": "auto",
                    "tools": [{"type": "function", "name": "web_search"}]
                }
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(local["status"], "completed");
    let audit = gateway.mock.audit();
    let catalog = audit.tool_catalogs[&audit.requests[0].device_id]
        .last()
        .unwrap();
    assert_eq!(catalog["tools"].as_array().unwrap().len(), 1);
    assert_eq!(catalog["tools"][0]["capabilityId"], "codex__web_search");
    let local_prompt = audit.requests[0].payload["body"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(local_prompt.contains("Do not use cloud built-in tools."));
    assert!(!local_prompt.contains("Cloud web search is permitted"));
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn namespace_functions_are_flattened_into_the_today_tool_catalog() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let mut declared = tools().as_array().unwrap().clone();
    declared.push(json!({
        "type": "namespace",
        "name": "local_extensions",
        "tools": [{"name": "nested_tool", "parameters": {"type": "object"}}]
    }));
    let response: Value = gateway
        .post(
            PATH,
            json!({"model": "glm-5.3", "input": "Answer", "tools": declared}),
        )
        .await
        .json()
        .await
        .unwrap();

    assert_eq!(response["status"], "completed");
    let audit = gateway.mock.audit();
    let catalog = &audit.tool_catalogs[&audit.requests[0].device_id][0]["tools"];
    assert_eq!(catalog.as_array().unwrap().len(), 3);
    assert!(catalog.to_string().contains("codex__exec_command"));
    assert!(catalog.to_string().contains("codex__apply_patch"));
    assert!(
        catalog
            .to_string()
            .contains("codex__local_extensions__nested_tool")
    );
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn same_policy_tool_resume_rebuilds_with_new_steering_message() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let first: Value = gateway
        .post(
            PATH,
            json!({
                "model": "glm-5.3",
                "input": "Inspect the workspace",
                "tools": tools(),
                "stream": false
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    let mut input = outputs(&first, "finished the inspection");
    input.push(json!({
        "type": "message",
        "role": "user",
        "content": "Steering: stop using tools and answer with this update."
    }));

    let resumed: Value = gateway
        .post(
            PATH,
            json!({
                "model": "glm-5.3",
                "input": input,
                "tools": tools(),
                "stream": false,
                "previous_response_id": first["id"]
            }),
        )
        .await
        .json()
        .await
        .unwrap();

    assert_eq!(resumed["status"], "completed");
    let audit = gateway.mock.audit();
    assert_eq!(
        audit.requests.len(),
        2,
        "steering must reach a new upstream prompt"
    );
    assert!(
        audit.requests[1]
            .payload
            .to_string()
            .contains("Steering: stop using tools"),
        "the new user message was not sent to Today"
    );
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn array_tool_output_text_is_forwarded_without_json_encoding() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let first: Value = gateway
        .post(
            PATH,
            json!({"input": "Run a tool", "tools": tools(), "stream": false}),
        )
        .await
        .json()
        .await
        .unwrap();
    let mut input = outputs(&first, "custom tool result");
    let function_output = input
        .iter_mut()
        .find(|item| item["type"] == "function_call_output")
        .unwrap();
    function_output["output"] = json!([
        {"type": "input_text", "text": "plain tool output"},
        {"type": "output_text", "text": " and continuation"}
    ]);

    let _: Value = gateway
        .post(PATH, json!({"input": input, "stream": false}))
        .await
        .json()
        .await
        .unwrap();
    let audit = gateway.mock.audit();
    assert_eq!(
        audit.results[0]["data"],
        "plain tool output and continuation"
    );
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn image_in_array_tool_output_is_uploaded_during_rebuild() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let first: Value = gateway
        .post(
            PATH,
            json!({"input": "Inspect a screenshot", "tools": tools(), "stream": false}),
        )
        .await
        .json()
        .await
        .unwrap();
    let mut input = outputs(&first, "custom tool result");
    let function_output = input
        .iter_mut()
        .find(|item| item["type"] == "function_call_output")
        .unwrap();
    function_output["output"] = json!([
        {"type": "input_text", "text": "Screenshot contents"},
        {"type": "input_image", "image_url": "data:image/png;base64,iVBORw0KGgo="}
    ]);

    let _: Value = gateway
        .post(PATH, json!({"input": input, "stream": false}))
        .await
        .json()
        .await
        .unwrap();
    let audit = gateway.mock.audit();
    assert_eq!(
        audit.requests.len(),
        2,
        "image tool output should rebuild the task"
    );
    assert_eq!(audit.uploads.len(), 1);
    assert_eq!(audit.uploads[0].uploaded_file["type"], "image");
    assert!(
        audit.requests[1]
            .payload
            .to_string()
            .contains("Screenshot contents")
    );
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn compaction_requires_a_live_unrebuilt_session_and_never_sends_ciphertext_as_text() {
    let cold = Gateway::start(Scenario::Simple).await;
    let response = cold
        .client
        .post(cold.url(PATH))
        .json(&json!({
            "input": [
                {"type": "compaction", "encrypted_content": "opaque-compaction-state"},
                {"type": "message", "role": "user", "content": "Continue with the next task."}
            ],
                "prompt_cache_key": "cold-compaction-session",
            "stream": false
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error: Value = response.json().await.unwrap();
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("resend the ordinary full conversation history")
    );
    assert_eq!(cold.manager.session_count(), 0);
    assert!(cold.mock.audit().requests.is_empty());
    cold.server.shutdown().await.unwrap();

    let warm = Gateway::start(Scenario::Simple).await;
    let cache_key = "warm-compaction-session";
    let first: Value = warm
        .post(
            PATH,
            json!({
                "input": "Remember the private sentinel ORCHID-482.",
                "prompt_cache_key": cache_key,
                "stream": false
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    let next: Value = warm
        .post(
            PATH,
            json!({
                "previous_response_id": first["id"],
                "prompt_cache_key": cache_key,
                "input": [
                    {"type": "compaction", "encrypted_content": "opaque-compaction-state"},
                    {"type": "message", "role": "user", "content": "What sentinel should I remember?"}
                ],
                "stream": false
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(next["status"], "completed");
    let audit = warm.mock.audit();
    assert_eq!(audit.requests.len(), 2);
    assert_eq!(audit.requests[0].payload["target"]["type"], "new_task");
    assert!(audit.requests[1].payload["conversationId"].is_string());
    assert_eq!(audit.ws_opened, 1);
    let prompt = audit.requests[1].payload.to_string();
    assert!(prompt.contains("What sentinel should I remember?"));
    assert!(!prompt.contains("opaque-compaction-state"));
    warm.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn assistant_refusal_content_is_preserved_in_history() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let response: Value = gateway
        .post(
            PATH,
            json!({
                "input": [
                    {"type": "message", "role": "assistant", "content": [{"type": "refusal", "refusal": "I cannot help with that request."}]},
                    {"type": "message", "role": "user", "content": "Continue safely."}
                ],
                "stream": false
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(response["status"], "completed");
    let audit = gateway.mock.audit();
    assert!(
        audit.requests[0]
            .payload
            .to_string()
            .contains("I cannot help with that request.")
    );
    gateway.server.shutdown().await.unwrap();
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
        .bearer_auth(key)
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
    assert_eq!(response["error"]["code"], "upstream_protocol_error");
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn partial_text_failure_keeps_terminal_response_consistent_with_streamed_items() {
    let gateway = Gateway::start(Scenario::FailedAfterText).await;
    let body = gateway
        .post(
            PATH,
            json!({"input": "Fail after partial text", "stream": true}),
        )
        .await
        .text()
        .await
        .unwrap();
    let events: Vec<Value> = frames(&body)
        .into_iter()
        .enumerate()
        .map(|(sequence, (name, data))| {
            let event: Value = serde_json::from_str(data).unwrap();
            assert_eq!(name, event["type"].as_str());
            assert_eq!(event["sequence_number"], sequence);
            event
        })
        .collect();
    let done_items: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "response.output_item.done")
        .map(|event| event["item"].clone())
        .collect();
    let failed = events.last().unwrap();
    assert_eq!(failed["type"], "response.failed");
    assert_eq!(failed["response"]["status"], "failed");
    assert_eq!(failed["response"]["model"], events[0]["response"]["model"]);
    assert_eq!(failed["response"]["output"], json!(done_items));
    let partial_message = failed["response"]["output"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "message")
        .unwrap();
    assert_eq!(
        partial_message["content"][0]["text"],
        "Partial answer before failure."
    );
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

mod common;

use reqwest::header;
use serde_json::{Value, json};

use common::{
    gateway::{Gateway, frames, wait_until},
    mock_today_server::{PATCH, Scenario},
};

const PATH: &str = "/v1/chat/completions";

fn request(messages: &Value, stream: bool) -> Value {
    json!({
        "model": "glm-5.3",
        "messages": messages,
        "stream": stream,
        "tools": [
            {"type": "function", "function": {
                "name": "exec_command", "parameters": {"type": "object"}
            }}
        ]
    })
}

fn chat_frames(body: &str, finish: &str) -> Vec<Value> {
    let mut frames = frames(body);
    assert_eq!(frames.pop(), Some((None, "[DONE]")));
    let chunks: Vec<Value> = frames
        .into_iter()
        .map(|(name, data)| {
            assert!(name.is_none());
            serde_json::from_str(data).unwrap()
        })
        .collect();
    assert_eq!(chunks[0]["choices"][0]["delta"]["role"], "assistant");
    for (index, chunk) in chunks.iter().enumerate() {
        assert_eq!(chunk["object"], "chat.completion.chunk");
        assert_eq!(chunk["id"], chunks[0]["id"]);
        assert_eq!(chunk["choices"][0]["index"], 0);
        assert!(chunk.get("usage").is_none());
        if index + 1 != chunks.len() {
            assert!(chunk["choices"][0]["finish_reason"].is_null());
        }
    }
    assert_eq!(
        chunks.last().unwrap()["choices"][0]["finish_reason"],
        finish
    );
    chunks
}

fn joined_delta(chunks: &[Value], field: &str) -> String {
    chunks
        .iter()
        .filter_map(|chunk| chunk["choices"][0]["delta"][field].as_str())
        .collect()
}

#[tokio::test]
async fn streamed_chat_tool_call_accepts_a_full_history_and_converges() {
    let gateway = Gateway::start(Scenario::ChatToolLoop).await;
    let mut messages = json!([
        {"role": "system", "content": "Follow the user's task."},
        {"role": "developer", "content": [{"type": "text", "text": "Use the available tool."}]},
        {"role": "assistant", "tool_calls": [
            {"id": "call_old", "type": "function", "function": {"name": "exec_command", "arguments": "{}"}}
        ]},
        {"role": "tool", "tool_call_id": "call_old", "content": "historical output"},
        {"role": "user", "content": [{"type": "text", "text": "Run the command."}]}
    ]);
    let response = gateway.post(PATH, request(&messages, true)).await;
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream; charset=utf-8"
    );
    let body = response.text().await.unwrap();
    let chunks = chat_frames(&body, "tool_calls");
    assert_eq!(
        joined_delta(&chunks, "reasoning_content"),
        "Thinking through it."
    );
    assert_eq!(joined_delta(&chunks, "content"), "Starting. ");
    let mut call = chunks
        .iter()
        .find_map(|chunk| chunk["choices"][0]["delta"]["tool_calls"].as_array())
        .unwrap()[0]
        .clone();
    assert_eq!(call["index"], 0);
    assert_eq!(call["type"], "function");
    assert_eq!(call["function"]["name"], "exec_command");
    assert_eq!(
        call["function"]["arguments"],
        r#"{"command":["echo","test"]}"#
    );
    let id = call["id"].clone();
    assert!(id.as_str().unwrap().starts_with("call_"));
    call.as_object_mut().unwrap().remove("index");
    messages.as_array_mut().unwrap().extend([
        json!({"role": "assistant", "content": "Starting. ", "tool_calls": [call]}),
        json!({"role": "tool", "tool_call_id": id, "content": [{"type": "text", "text": "fresh result"}]}),
    ]);
    let body = gateway
        .post(PATH, request(&messages, true))
        .await
        .text()
        .await
        .unwrap();
    let chunks = chat_frames(&body, "stop");
    assert_eq!(joined_delta(&chunks, "content"), "Done.");
    let audit = gateway.mock.audit();
    assert_eq!(audit.ws_opened, 1);
    assert_eq!(audit.requests.len(), 1);
    assert_eq!(audit.results.len(), 1);
    assert_eq!(audit.results[0]["data"], "fresh result");
    let prompt = audit.requests[0].payload["body"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(prompt.contains("Follow the user's task."));
    assert!(prompt.contains("Use the available tool."));
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn non_streamed_chat_returns_the_full_tool_call_and_terminal_usage() {
    let gateway = Gateway::start(Scenario::ChatToolLoop).await;
    let first = gateway
        .post(
            PATH,
            request(&json!([{"role": "user", "content": "Run the tool"}]), false),
        )
        .await;
    assert_eq!(first.headers()["x-today-usage-source"], "estimated");
    let first: Value = first.json().await.unwrap();
    assert_eq!(first["object"], "chat.completion");
    assert_eq!(first["model"], "glm-5.3");
    assert_eq!(first["choices"][0]["finish_reason"], "tool_calls");
    let first_usage = &first["usage"];
    let prompt_tokens = first_usage["prompt_tokens"].as_u64().unwrap();
    let completion_tokens = first_usage["completion_tokens"].as_u64().unwrap();
    assert!(prompt_tokens > 0 && completion_tokens > 0);
    assert_eq!(
        first_usage["total_tokens"],
        prompt_tokens + completion_tokens
    );
    let message = &first["choices"][0]["message"];
    assert_eq!(message["role"], "assistant");
    assert_eq!(message["reasoning_content"], "Thinking through it.");
    assert_eq!(message["content"], "Starting. ");
    let call = &message["tool_calls"][0];
    assert_eq!(call["function"]["name"], "exec_command");
    let second = gateway
        .post(
            PATH,
            request(
                &json!([
                    {"role": "tool", "tool_call_id": call["id"], "content": "ok"}
                ]),
                false,
            ),
        )
        .await;
    assert_eq!(second.headers()["x-today-usage-source"], "upstream");
    let second: Value = second.json().await.unwrap();
    assert_ne!(first["id"], second["id"]);
    assert_eq!(second["choices"][0]["finish_reason"], "stop");
    assert_eq!(second["choices"][0]["message"]["content"], "Done.");
    assert_eq!(second["usage"]["prompt_tokens"], 3);
    assert_eq!(second["usage"]["completion_tokens"], 4);
    assert_eq!(second["usage"]["total_tokens"], 7);
    let audit = gateway.mock.audit();
    assert_eq!(audit.ws_opened, 1);
    assert_eq!(audit.results[0]["data"], "ok");
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn chat_rebuilds_suspended_calls_and_returns_a_recovery_header() {
    let gateway = Gateway::start(Scenario::SuspendedDisconnect).await;
    let mut body = request(
        &json!([{"role": "user", "content": "Run the tools"}]),
        false,
    );
    body["tools"].as_array_mut().unwrap().push(json!({
        "type": "custom", "custom": {"name": "apply_patch", "format": {"type": "text"}}
    }));
    let first: Value = gateway.post(PATH, body).await.json().await.unwrap();
    let calls = first["choices"][0]["message"]["tool_calls"]
        .as_array()
        .unwrap();
    assert_eq!(calls.len(), 2);
    let arguments: Value =
        serde_json::from_str(calls[1]["function"]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(arguments["input"], PATCH);
    wait_until(|| gateway.mock.audit().ws_closed == 1).await;
    let results: Vec<_> = calls
        .iter()
        .map(|call| {
            json!({
                "role": "tool", "tool_call_id": call["id"], "content": "after disconnect"
            })
        })
        .collect();
    let response = gateway.post(PATH, request(&json!(results), false)).await;
    assert_eq!(response.headers()["x-today-recovery"], "rebuilt");
    let response: Value = response.json().await.unwrap();
    assert_eq!(
        response["choices"][0]["message"]["content"],
        "Rebuilt answer."
    );
    assert!(gateway.mock.audit().results.is_empty());
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn chat_reports_ignored_generation_controls_without_echoing_values() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let response = gateway
        .client
        .post(gateway.url(PATH))
        .json(&json!({
            "model": "glm-5.3",
            "messages": [{"role": "user", "content": "Say hello."}],
            "stream": true,
            "reasoning": {"effort": "private-effort", "summary": "private-summary"},
            "reasoning_effort": "private-effort",
            "reasoning_summary": "private-summary",
            "service_tier": "private-tier",
            "parallel_tool_calls": false,
            "max_output_tokens": 12,
            "max_tokens": 12,
            "max_completion_tokens": 12,
            "stream_options": {"include_usage": true}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(
        response.headers()["x-today-ignored"],
        "reasoning.effort,reasoning.summary,reasoning_effort,reasoning_summary,service_tier,parallel_tool_calls=false,max_output_tokens,max_tokens,max_completion_tokens"
    );
    let body = response.text().await.unwrap();
    assert!(!body.contains("private-effort"));
    assert!(!body.contains("private-summary"));
    assert!(!body.contains("private-tier"));
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn streamed_chat_include_usage_emits_terminal_chunk_for_tools_and_upstream_usage() {
    let gateway = Gateway::start(Scenario::ChatToolLoop).await;
    let mut first_request = request(&json!([{"role":"user","content":"Run the tool"}]), true);
    first_request["stream_options"] = json!({"include_usage": true});
    let first_body = gateway
        .post(PATH, first_request)
        .await
        .text()
        .await
        .unwrap();
    let mut first_frames = frames(&first_body);
    assert_eq!(first_frames.pop(), Some((None, "[DONE]")));
    let usage_frame: Value = serde_json::from_str(first_frames.pop().unwrap().1).unwrap();
    assert_eq!(usage_frame["choices"], json!([]));
    let first_usage = &usage_frame["usage"];
    assert!(first_usage["prompt_tokens"].as_u64().unwrap() > 0);
    assert!(first_usage["completion_tokens"].as_u64().unwrap() > 0);
    let call: Value = first_frames
        .iter()
        .filter_map(|(_, data)| serde_json::from_str::<Value>(data).ok())
        .find_map(|chunk| {
            chunk["choices"][0]["delta"]["tool_calls"]
                .as_array()
                .cloned()
        })
        .unwrap()[0]
        .clone();

    let mut second_request = request(
        &json!([{"role":"tool", "tool_call_id":call["id"], "content":"ok"}]),
        true,
    );
    second_request["stream_options"] = json!({"include_usage": true});
    let second_body = gateway
        .post(PATH, second_request)
        .await
        .text()
        .await
        .unwrap();
    let mut second_frames = frames(&second_body);
    assert_eq!(second_frames.pop(), Some((None, "[DONE]")));
    let usage_frame: Value = serde_json::from_str(second_frames.pop().unwrap().1).unwrap();
    assert_eq!(usage_frame["choices"], json!([]));
    assert_eq!(usage_frame["usage"]["prompt_tokens"], 3);
    assert_eq!(usage_frame["usage"]["completion_tokens"], 4);
    assert_eq!(usage_frame["usage"]["total_tokens"], 7);
    for (_, data) in first_frames.into_iter().chain(second_frames) {
        let chunk: Value = serde_json::from_str(data).unwrap();
        assert_eq!(chunk.get("usage"), Some(&Value::Null));
    }
    gateway.server.shutdown().await.unwrap();
}

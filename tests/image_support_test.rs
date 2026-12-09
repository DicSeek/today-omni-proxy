mod common;

use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{TimeDelta, Utc};
use common::{
    gateway::Gateway,
    mock_today_server::{Audit, MockToday, Scenario},
};
use reqwest::{Response, StatusCode, header};
use serde_json::{Value, json};
use today_codex_gateway::{
    config::{GatewayConfig, MsgApiVersion},
    today::auth::{JwtCredential, parse_session_cookie_input},
};
use tokio::{net::TcpListener, time::timeout};

const CHAT: &str = "/v1/chat/completions";
const RESPONSES: &str = "/v1/responses";
const EMPTY_TOOL_POLICY: &str =
    "No tools are enabled for this request. Respond without calling tools on any device.";
const RED: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
const GREEN: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNg+M8AAAICAQB7CYF4AAAAAElFTkSuQmCC";
const BLUE: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYPgPAAEDAQAIicLsAAAAAElFTkSuQmCC";

fn png_url(png: &str) -> String {
    format!("data:image/png;base64,{png}")
}

fn input_image(png: &str) -> Value {
    json!({"type": "input_image", "image_url": png_url(png)})
}

fn chat_image(png: &str) -> Value {
    json!({"role": "user", "content": [
        {"type": "text", "text": "Describe the color"},
        {"type": "image_url", "image_url": {"url": png_url(png), "detail": "high"}}
    ]})
}

async fn post(gateway: &Gateway, path: &str, request: Value) -> Response {
    gateway
        .client
        .post(gateway.url(path))
        .json(&request)
        .send()
        .await
        .unwrap()
}

async fn assert_bad_request(gateway: &Gateway, path: &str, request: Value, message: &str) {
    let response = post(gateway, path, request).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{message}");
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "invalid_request");
    assert!(
        body["error"]["message"].as_str().unwrap().contains(message),
        "{body}"
    );
}

fn assert_no_upstream_activity(gateway: &Gateway) {
    let audit = gateway.mock.audit();
    assert!(audit.uploads.is_empty());
    assert!(audit.requests.is_empty());
    assert!(audit.registrations.is_empty());
    assert_eq!(audit.ws_opened, 0);
}

fn v1_parts(audit: &Audit, request: usize) -> &[Value] {
    let request = &audit.requests[request];
    assert_eq!(request.version, 1);
    request.payload["body"]["parts"].as_array().unwrap()
}

fn assert_image_parts(audit: &Audit, request: usize, uploads: &[usize]) {
    let parts: Vec<_> = v1_parts(audit, request)
        .iter()
        .filter(|part| part["type"] == "image")
        .collect();
    assert_eq!(parts.len(), uploads.len());
    for (part, &upload) in parts.into_iter().zip(uploads) {
        assert_eq!(part["uploadedFile"], audit.uploads[upload].uploaded_file);
        assert!(part.get("fileRef").is_none());
    }
}

fn assert_image_only_prompt(audit: &Audit, request: usize) {
    let parts = v1_parts(audit, request);
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0]["type"], "text");
    assert_eq!(parts[0]["text"], EMPTY_TOOL_POLICY);
    assert_eq!(parts[1]["type"], "image");
}

fn image_transcript() -> Vec<Value> {
    let mut transcript = Vec::new();
    for turn in 1..=12 {
        let png = png_with_comment(format!("turn {turn}").as_bytes());
        transcript.push(json!({"role": "user", "content": [
            {"type": "text", "text": format!("Turn {turn} before")},
            input_image(&STANDARD.encode(png)),
            {"type": "text", "text": format!("Turn {turn} after")}
        ]}));
        if turn < 12 {
            transcript.push(json!({"role": "assistant", "content": "Done."}));
        }
    }
    transcript
}

fn assert_earliest_two_images_omitted(audit: &Audit, request: usize) {
    let prompt = v1_parts(audit, request)[0]["text"].as_str().unwrap();
    assert_eq!(prompt.matches("[Earlier image omitted]").count(), 2);
    for turn in 1..=2 {
        assert!(prompt.contains(&format!(
            "Turn {turn} before\n[Earlier image omitted]\nTurn {turn} after"
        )));
    }
    assert!(prompt.contains("Turn 3 before\n[Image 1]\nTurn 3 after"));
    assert!(prompt.contains("Turn 12 before\n[Image 10]\nTurn 12 after"));
}

#[tokio::test]
async fn chat_sends_single_multiple_and_image_only_requests() {
    let gateway = Gateway::start(Scenario::Simple).await;
    gateway
        .post(CHAT, json!({"messages": [chat_image(RED)]}))
        .await;
    let stream = gateway
        .post(
            CHAT,
            json!({"stream": true, "messages": [{"role": "user", "content": [
                {"type": "text", "text": "before"},
                {"type": "image_url", "image_url": png_url(GREEN)},
                {"type": "text", "text": "中间"},
                input_image(RED),
                {"type": "text", "text": "after"}
            ]}]}),
        )
        .await
        .text()
        .await
        .unwrap();
    assert!(stream.contains("Done."));
    assert!(stream.contains("data: [DONE]"));
    gateway
        .post(
            CHAT,
            json!({"messages": [{"role": "user", "content": [
                {"type": "image_url", "image_url": png_url(BLUE)}
            ]}]}),
        )
        .await;

    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 3);
    for (upload, expected) in audit.uploads.iter().zip([RED, GREEN, BLUE]) {
        assert_eq!(upload.bytes.as_ref(), STANDARD.decode(expected).unwrap());
        assert_eq!(upload.uploaded_file["mimeType"], "image/png");
        assert!(
            upload.uploaded_file["filename"]
                .as_str()
                .unwrap()
                .ends_with(".png")
        );
    }
    assert_image_parts(&audit, 0, &[0]);
    assert_image_parts(&audit, 1, &[1, 0]);
    assert_image_parts(&audit, 2, &[2]);
    assert!(
        v1_parts(&audit, 1)[0]["text"]
            .as_str()
            .unwrap()
            .contains("before\n[Image 1]\n中间\n[Image 2]\nafter")
    );
    assert_image_only_prompt(&audit, 2);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn responses_supports_nested_and_top_level_images() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let response: Value = gateway
        .post(
            RESPONSES,
            json!({"input": [
                {"role": "user", "content": [
                    {"type": "input_text", "text": "Compare these images"},
                    input_image(RED)
                ]},
                input_image(GREEN),
                {"type": "image_url", "image_url": {"url": png_url(BLUE)}}
            ]}),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(response["status"], "completed");
    gateway
        .post(RESPONSES, json!({"input": [input_image(RED)]}))
        .await;
    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 3);
    assert_image_parts(&audit, 0, &[0, 1, 2]);
    assert_image_parts(&audit, 1, &[0]);
    assert_image_only_prompt(&audit, 1);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_image_formats_roles_and_content_are_rejected() {
    let gateway = Gateway::start(Scenario::Simple).await;
    for bytes in [&b"<svg/>"[..], b"<html>text</html>", b"unknown", b""] {
        assert_bad_request(
            &gateway,
            CHAT,
            json!({"messages": [chat_image(&STANDARD.encode(bytes))]}),
            "Image bytes must be PNG, JPEG, WebP or GIF",
        )
        .await;
    }
    assert_bad_request(
        &gateway,
        CHAT,
        json!({"messages": [chat_image("not valid !!")]}),
        "Invalid image data URI",
    )
    .await;
    for role in ["system", "developer"] {
        let message = json!({"role": role, "content": [input_image(RED)]});
        for (path, key) in [(CHAT, "messages"), (RESPONSES, "input")] {
            assert_bad_request(
                &gateway,
                path,
                json!({key: [message]}),
                "System and developer messages cannot contain images",
            )
            .await;
        }
    }
    for (path, key) in [(CHAT, "messages"), (RESPONSES, "input")] {
        assert_bad_request(
            &gateway,
            path,
            json!({key: [{"role": "assistant", "content": [input_image(RED)]}]}),
            "Image content is only supported in user messages",
        )
        .await;
    }
    for (part, message) in [
        (
            json!({"type": "input_image", "file_id": "file-123"}),
            "Image file_id is not supported",
        ),
        (
            json!({"type": "input_audio", "input_audio": {"data": "AA=="}}),
            "Only text and image message content is supported",
        ),
    ] {
        for (path, key) in [(CHAT, "messages"), (RESPONSES, "input")] {
            assert_bad_request(
                &gateway,
                path,
                json!({key: [{"role": "user", "content": [part]}]}),
                message,
            )
            .await;
        }
        assert_bad_request(&gateway, RESPONSES, json!({"input": [part]}), message).await;
    }
    assert_no_upstream_activity(&gateway);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn remote_images_cannot_reach_local_or_private_targets() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    for url in [
        format!("http://127.0.0.1:{port}/image.png"),
        format!("http://[::ffff:127.0.0.1]:{port}/image.png"),
        format!("http://localhost:{port}/image.png"),
        "http://192.168.0.1/image.png".into(),
        "http://100.64.0.1/image.png".into(),
        "http://image.local/image.png".into(),
        "http://image.internal/image.png".into(),
    ] {
        assert_bad_request(
            &gateway,
            RESPONSES,
            json!({"input": [{"type": "input_image", "image_url": url}]}),
            "Could not download image from a public HTTP(S) URL",
        )
        .await;
    }
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    assert_no_upstream_activity(&gateway);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn image_count_limit_applies_to_each_message_and_to_the_turn() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let images = vec![input_image(RED); 11];
    assert_bad_request(
        &gateway,
        CHAT,
        json!({"stream": true, "messages": [{"role": "user", "content": images}]}),
        "at most 10 images",
    )
    .await;
    assert_bad_request(
        &gateway,
        RESPONSES,
        json!({"stream": true, "input": images}),
        "at most 10 images",
    )
    .await;
    assert_bad_request(
        &gateway,
        CHAT,
        json!({"stream": true, "messages": [
            {"role": "assistant", "content": null},
            {"role": "user", "content": images[..6]},
            {"role": "user", "content": images[6..]}
        ]}),
        "at most 10 images",
    )
    .await;
    assert_no_upstream_activity(&gateway);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn stateful_full_transcript_uploads_only_the_current_image_over_twelve_turns() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let transcript = image_transcript();
    for turn in 1..=12 {
        let body = gateway
            .post(
                CHAT,
                json!({
                    "prompt_cache_key": "twelve-image-turns",
                    "stream": true,
                    "messages": transcript[..2 * turn - 1],
                }),
            )
            .await
            .text()
            .await
            .unwrap();
        assert!(body.contains("Done.") && body.contains("data: [DONE]"));
        let audit = gateway.mock.audit();
        assert_eq!(audit.requests.len(), turn);
        assert_eq!(audit.uploads.len(), turn);
        assert_image_parts(&audit, turn - 1, &[turn - 1]);
        assert_eq!(
            audit.uploads[turn - 1].bytes.as_ref(),
            png_with_comment(format!("turn {turn}").as_bytes()),
        );
    }
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn stateful_rejects_invalid_new_images_before_sse_and_preserves_the_session() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let key = "validate-fresh-images";
    let old = chat_image(RED);
    gateway
        .post(CHAT, json!({"prompt_cache_key": key, "messages": [old]}))
        .await;
    let assistant = json!({"role": "assistant", "content": "Done."});
    for (fresh, error) in [
        (vec![chat_image(GREEN); 11], "at most 10 images"),
        (
            vec![chat_image("invalid-base64!!")],
            "Invalid image data URI",
        ),
        (
            vec![chat_image(&STANDARD.encode(b"unrecognized image bytes"))],
            "Image bytes must be PNG, JPEG, WebP or GIF",
        ),
        (
            vec![json!({"role": "user", "content": [{
                "type": "image_url", "image_url": "http://127.0.0.1/image.png"
            }]})],
            "Could not download image from a public HTTP(S) URL",
        ),
    ] {
        let mut messages = vec![old.clone(), assistant.clone()];
        messages.extend(fresh);
        assert_bad_request(
            &gateway,
            CHAT,
            json!({"prompt_cache_key": key, "stream": true, "messages": messages}),
            error,
        )
        .await;
    }
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 1);
    assert_eq!(audit.uploads.len(), 1);
    gateway
        .post(
            CHAT,
            json!({"prompt_cache_key": key, "messages": [old, assistant, chat_image(GREEN)]}),
        )
        .await;
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 2);
    assert_eq!(audit.uploads.len(), 2);
    assert_eq!(audit.ws_opened, 1);
    assert!(audit.requests[1].payload["conversationId"].is_string());
    assert_image_parts(&audit, 1, &[1]);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn cold_replay_keeps_the_latest_ten_images_and_marks_older_offsets() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let mut transcript = image_transcript();
    gateway.post(RESPONSES, json!({"input": transcript})).await;

    for message in transcript.iter_mut().skip(1).step_by(2) {
        message["content"] = Value::Null;
    }
    gateway.post(CHAT, json!({"messages": transcript})).await;

    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 10);
    for (index, upload) in audit.uploads.iter().enumerate() {
        assert_eq!(
            upload.bytes.as_ref(),
            png_with_comment(format!("turn {}", index + 3).as_bytes()),
        );
    }
    for request in 0..2 {
        assert_image_parts(&audit, request, &(0..10).collect::<Vec<_>>());
        assert_earliest_two_images_omitted(&audit, request);
    }
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn pending_tool_output_over_ten_images_resumes_without_uploading_history() {
    let gateway = Gateway::start(Scenario::ChatToolLoop).await;
    let mut transcript = image_transcript();
    let call = suspend_image_turn(&gateway, &transcript).await;
    transcript.push(tool_output(&call));

    let mut invalid = transcript.clone();
    invalid.push(input_image("invalid-base64!!"));
    assert_bad_request(
        &gateway,
        RESPONSES,
        json!({"stream": true, "input": invalid}),
        "Invalid image data URI",
    )
    .await;

    let response: Value = gateway
        .post(RESPONSES, json!({"input": transcript}))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(response["status"], "completed");
    let repeated: Value = gateway
        .post(RESPONSES, json!({"input": transcript}))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(response["id"], repeated["id"]);
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 1);
    assert_eq!(audit.uploads.len(), 10);
    assert_eq!(audit.results.len(), 1);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn tool_rebuild_replays_only_the_latest_two_images_with_omissions() {
    let gateway = Gateway::start(Scenario::ResultRejected).await;
    let mut transcript = image_transcript();
    let call = suspend_image_turn(&gateway, &transcript).await;
    transcript.push(tool_output(&call));
    let response = gateway.post(RESPONSES, json!({"input": transcript})).await;
    assert_eq!(response.headers()["x-today-recovery"], "rebuilt");
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["status"], "completed");

    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 2);
    assert_eq!(audit.uploads.len(), 10);
    assert_image_parts(&audit, 1, &[8, 9]);
    let prompt = v1_parts(&audit, 1)[0]["text"].as_str().unwrap();
    assert_eq!(prompt.matches("[Earlier image omitted]").count(), 10);
    assert!(prompt.contains("Turn 11 before\n[Image 1]\nTurn 11 after"));
    assert!(prompt.contains("Turn 12 before\n[Image 2]\nTurn 12 after"));
    gateway.server.shutdown().await.unwrap();
}

async fn suspend_image_turn(gateway: &Gateway, input: &[Value]) -> Value {
    let response: Value = gateway
        .post(
            RESPONSES,
            json!({
                "input": input,
                "tools": [{"type": "function", "name": "exec_command", "parameters": {"type": "object"}}]
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    response["output"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["type"] == "function_call")
        .unwrap()
        .clone()
}

fn tool_output(call: &Value) -> Value {
    json!({"type": "function_call_output", "call_id": call["call_id"], "output": "Done."})
}

#[tokio::test]
async fn oversized_image_and_oversized_json_hit_distinct_limits() {
    const MIB: usize = 1024 * 1024;
    let gateway = Gateway::start(Scenario::Simple).await;
    let mut image = vec![0; 20 * MIB + 1];
    image[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
    assert_bad_request(
        &gateway,
        RESPONSES,
        json!({"input": [input_image(&STANDARD.encode(image))]}),
        "An image may be at most 20 MiB",
    )
    .await;

    let mut json_body = b"{\"input\":\"".to_vec();
    json_body.resize(32 * MIB - 1, b'x');
    json_body.extend_from_slice(b"\"}");
    let response = gateway
        .client
        .post(gateway.url(RESPONSES))
        .header(header::CONTENT_TYPE, "application/json")
        .body(json_body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_no_upstream_activity(&gateway);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn chat_followups_submit_only_new_images_even_with_shortened_history() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let red = chat_image(RED);
    let green = chat_image(GREEN);
    let blue = chat_image(BLUE);
    for messages in [
        vec![red.clone()],
        vec![
            red.clone(),
            json!({"role": "assistant", "content": "Done."}),
            green.clone(),
        ],
        vec![red, green, blue],
    ] {
        gateway
            .post(
                CHAT,
                json!({"prompt_cache_key": "color-chat", "messages": messages}),
            )
            .await;
    }
    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 3);
    assert_eq!(audit.requests.len(), 3);
    assert_eq!(audit.requests[0].payload["target"]["type"], "new_task");
    for index in 0..3 {
        assert_image_parts(&audit, index, &[index]);
    }
    assert!(audit.requests[1].payload["conversationId"].is_string());
    assert_eq!(
        audit.requests[1].payload["conversationId"],
        audit.requests[2].payload["conversationId"]
    );
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn tool_retry_is_idempotent_only_for_the_same_image_history() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let tools = json!([
        {"type": "function", "name": "exec_command", "parameters": {"type": "object"}},
        {"type": "custom", "name": "apply_patch", "format": {"type": "text"}}
    ]);
    let initial_image = input_image(RED);
    let session_key = "tool-image-case";
    let first: Value = gateway
        .post(
            RESPONSES,
            json!({
                "prompt_cache_key": session_key, "input": [initial_image], "tools": tools
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    let outputs: Vec<_> = first["output"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| {
            let kind = match item["type"].as_str()? {
                "function_call" => "function_call_output",
                "custom_tool_call" => "custom_tool_call_output",
                _ => return None,
            };
            Some(json!({"type": kind, "call_id": item["call_id"], "output": "same result"}))
        })
        .collect();
    assert_eq!(outputs.len(), 2);
    let request = |image| {
        json!({
            "prompt_cache_key": session_key,
            "input": [initial_image, input_image(GREEN), outputs[0], input_image(image), outputs[1]]
        })
    };
    let first_submit: Value = gateway
        .post(RESPONSES, request(BLUE))
        .await
        .json()
        .await
        .unwrap();
    let repeated: Value = gateway
        .post(RESPONSES, request(BLUE))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(first_submit["id"], repeated["id"]);
    let changed: Value = gateway
        .post(RESPONSES, request(RED))
        .await
        .json()
        .await
        .unwrap();
    assert_ne!(first_submit["id"], changed["id"]);
    let audit = gateway.mock.audit();
    assert_eq!(audit.requests.len(), 3);
    assert_eq!(audit.uploads.len(), 3);
    for (upload, png) in audit.uploads.iter().zip([RED, GREEN, BLUE]) {
        assert_eq!(upload.bytes.as_ref(), STANDARD.decode(png).unwrap());
    }
    assert_image_parts(&audit, 0, &[0]);
    assert_image_parts(&audit, 1, &[1, 2]);
    let rebuilt = v1_parts(&audit, 1)[0]["text"].as_str().unwrap();
    assert_eq!(rebuilt.matches("[Earlier image omitted]").count(), 1);
    for (index, upload) in audit.uploads[1..].iter().enumerate() {
        let filename = upload.uploaded_file["filename"].as_str().unwrap();
        assert!(rebuilt.contains(&format!("- [Image {}]: {filename}", index + 1)));
    }
    assert_image_parts(&audit, 2, &[0]);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn importing_a_new_account_under_the_same_label_invalidates_its_image_cache() {
    let gateway = Gateway::start(Scenario::Simple).await;
    let request = json!({"input": [input_image(RED)]});
    gateway.post(RESPONSES, request.clone()).await;
    let replacement = "replacement-account";
    gateway
        .manager
        .accounts()
        .upsert_account(
            "fixture-account",
            parse_session_cookie_input(replacement).unwrap(),
            Some(JwtCredential {
                token: format!("seed-{replacement}"),
                expires_at: Utc::now() + TimeDelta::hours(1),
            }),
        )
        .unwrap();
    gateway.post(RESPONSES, request).await;
    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 2);
    assert_eq!(audit.uploads[0].account_id, "fixture-account");
    assert_eq!(audit.uploads[1].account_id, replacement);
    assert_image_parts(&audit, 0, &[0]);
    assert_image_parts(&audit, 1, &[1]);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn rebuild_caps_replayed_images_and_only_reuses_uploads_on_the_same_account() {
    let gateway = Gateway::configure(Scenario::Simple, "account-a", |config| {
        config.max_devices_per_account = 1;
    })
    .await;
    gateway
        .post(
            RESPONSES,
            json!({
                "prompt_cache_key": "replay-chat", "input": vec![input_image(RED); 10]
            }),
        )
        .await;
    gateway
        .post(
            RESPONSES,
            json!({
                "prompt_cache_key": "replay-chat", "input": [input_image(GREEN)]
            }),
        )
        .await;

    let occupy_slot = || {
        gateway.post(
            RESPONSES,
            json!({
                "prompt_cache_key": "other-chat", "input": "Take the idle slot"
            }),
        )
    };
    let continue_turn = || {
        gateway.post(
            RESPONSES,
            json!({
                "prompt_cache_key": "replay-chat", "input": "Continue the image task"
            }),
        )
    };
    occupy_slot().await;
    assert_eq!(
        continue_turn().await.headers()["x-today-recovery"],
        "rebuilt"
    );
    occupy_slot().await;
    gateway
        .manager
        .accounts()
        .remove_account("account-a")
        .unwrap();
    gateway
        .manager
        .devices()
        .remove_account("account-a")
        .unwrap();
    MockToday::add_account(&gateway.manager, "account-b", 3600);
    assert_eq!(
        continue_turn().await.headers()["x-today-recovery"],
        "rebuilt"
    );

    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 4);
    assert_eq!(audit.uploads[0].account_id, "account-a");
    assert_eq!(audit.uploads[1].account_id, "account-a");
    assert_eq!(audit.uploads[2].account_id, "account-b");
    assert_eq!(audit.uploads[3].account_id, "account-b");
    assert_image_parts(&audit, 0, &[0; 10]);
    assert_image_parts(&audit, 1, &[1]);
    assert_image_parts(&audit, 3, &[0, 1]);
    assert_image_parts(&audit, 5, &[2, 3]);
    for request in [3, 5] {
        let text = v1_parts(&audit, request)[0]["text"].as_str().unwrap();
        assert_eq!(text.matches("[Earlier image omitted]").count(), 9);
    }
    assert_eq!(audit.requests[3].payload["target"]["type"], "new_task");
    assert_eq!(audit.requests[5].payload["target"]["type"], "new_task");
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn v3_rejects_images_before_loading_them() {
    let gateway = Gateway::configure(Scenario::Simple, "fixture-account", |config| {
        config.msg_api_version = MsgApiVersion::V3;
    })
    .await;
    for (path, body) in [
        (CHAT, json!({"messages": [chat_image("invalid-base64!!")]})),
        (
            RESPONSES,
            json!({"input": [input_image("invalid-base64!!")]}),
        ),
    ] {
        assert_bad_request(&gateway, path, body, "TODAY_GW_MSG_API_VERSION=v1").await;
    }
    assert_no_upstream_activity(&gateway);
    gateway.server.shutdown().await.unwrap();
}

fn png_with_comment(comment: &[u8]) -> Vec<u8> {
    let mut png = STANDARD.decode(RED).unwrap();
    let iend = png.split_off(png.len() - 12);
    // Add a valid tEXt chunk and keep the original image data.
    let mut chunk = b"tEXtComment\0".to_vec();
    chunk.extend_from_slice(comment);
    let crc = chunk.iter().fold(!0u32, |crc, &byte| {
        (0..8).fold(crc ^ u32::from(byte), |crc, _| {
            (crc >> 1) ^ if crc & 1 == 0 { 0 } else { 0xedb8_8320 }
        })
    });
    png.extend_from_slice(&((chunk.len() - 4) as u32).to_be_bytes());
    png.extend(chunk);
    png.extend_from_slice(&(!crc).to_be_bytes());
    png.extend(iend);
    png
}

#[tokio::test]
async fn large_png_fits_default_tpm_and_context_upload_still_counts_bytes() {
    let default_tpm = GatewayConfig::default().upstream_tpm;
    let gateway = Gateway::configure(Scenario::Simple, "fixture-account", |config| {
        config.upstream_tpm = default_tpm;
    })
    .await;
    let png = png_with_comment(&vec![b'x'; 8 * 1024 * 1024]);
    assert!(png.len().div_ceil(4) as u64 > default_tpm);
    gateway
        .post(
            CHAT,
            json!({"messages": [chat_image(&STANDARD.encode(&png))]}),
        )
        .await;
    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 1);
    assert_eq!(audit.uploads[0].bytes.as_ref(), png);
    assert_image_parts(&audit, 0, &[0]);

    let context = "x".repeat(png.len() / 2);
    gateway.post(RESPONSES, json!({"input": &context})).await;
    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 2);
    assert_eq!(audit.uploads[1].uploaded_file["filename"], "context.md");
    assert!(audit.uploads[1].bytes.ends_with(context.as_bytes()));
    assert_eq!(audit.requests.len(), 2);

    let text_response = post(&gateway, RESPONSES, json!({"input": "x".repeat(png.len())})).await;
    assert_eq!(text_response.status(), StatusCode::BAD_REQUEST);
    assert!(!text_response.headers().contains_key(header::RETRY_AFTER));
    let body: Value = text_response.json().await.unwrap();
    assert_eq!(body["error"]["code"], "local_tpm_limit_exceeded");
    let audit = gateway.mock.audit();
    assert_eq!(audit.uploads.len(), 2);
    assert_eq!(audit.requests.len(), 2);
    gateway.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn tpm_reserves_2048_for_each_image_part() {
    let expected_tpm = 2 * 2048 + (EMPTY_TOOL_POLICY.len() as u64).div_ceil(4) + 1;
    for (budget, status) in [
        (expected_tpm - 1, StatusCode::BAD_REQUEST),
        (expected_tpm, StatusCode::OK),
    ] {
        let gateway = Gateway::configure(Scenario::Simple, "fixture-account", |config| {
            config.upstream_tpm = budget;
            config.upstream_output_token_reserve = 1;
        })
        .await;
        let response = post(
            &gateway,
            RESPONSES,
            json!({
                "input": [input_image(RED), input_image(RED)]
            }),
        )
        .await;
        assert_eq!(response.status(), status);
        let audit = gateway.mock.audit();
        assert_eq!(audit.uploads.len(), 1);
        if status == StatusCode::OK {
            assert_image_parts(&audit, 0, &[0, 0]);
        } else {
            assert!(audit.requests.is_empty());
        }
        gateway.server.shutdown().await.unwrap();
    }
}

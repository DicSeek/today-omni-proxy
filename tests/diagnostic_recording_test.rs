use serde_json::{Value, json};
use today_codex_gateway::diagnostics::recording::sanitized_shape;

#[test]
fn synthetic_recording_fixture_preserves_only_safe_ws_shape() {
    let synthetic_frame = json!({
        "type": "event.push",
        "authorization": "Bearer fixture-secret",
        "user-controlled-key-secret": "private-key-value",
        "event": {"type": "chat.message_ready.v2", "payload": {
            "message": {"body": {"parts": [{
                "type": "tool_call",
                "args": {"path": "private-source.rs", "content": "private tool input"}
            }]}}
        }},
        "tool_result": "private tool output",
    });
    let fixture_line = include_str!("fixtures/recording-shapes/synthetic-ws-message.jsonl").trim();
    let fixture: Value = serde_json::from_str(fixture_line).unwrap();

    assert_eq!(fixture["provenance"], "synthetic");
    assert_eq!(fixture["frame_shape"], sanitized_shape(&synthetic_frame));
    let rendered = fixture.to_string();
    for private in [
        "fixture-secret",
        "user-controlled-key-secret",
        "private-key-value",
        "private-source.rs",
        "private tool input",
        "private tool output",
    ] {
        assert!(!rendered.contains(private));
    }
    assert_eq!(
        fixture["frame_shape"]["fields"]["type"]["value"],
        "event.push"
    );
}

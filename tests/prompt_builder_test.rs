mod common;

use common::mock_today_server::{Faults, MockToday};
use today_codex_gateway::{
    bridge::{
        ActorTurnEvent, NormalizedMessage, NormalizedTool, NormalizedTurnRequest, ToolChoiceSpec,
        ToolKind,
        prompt_builder::{ANTI_HIJACK_PREFIX, build_prompt, truncate_tool_result},
        tool_mapper::ToolMapper,
    },
    config::MsgApiVersion,
};

#[test]
fn leased_device_binding_stays_inline_with_context_attachments() {
    let mapper = ToolMapper::new(
        &[NormalizedTool {
            name: "exec_command".into(),
            kind: ToolKind::Function,
            description: "Run local commands".into(),
            parameters: serde_json::json!({"type": "object"}),
            format: None,
        }],
        &ToolChoiceSpec::Auto,
        false,
    )
    .unwrap();
    for threshold in [0, usize::MAX] {
        let mut prompt = build_prompt(
            "",
            &[NormalizedMessage::new("user", "Read the workspace")],
            &ToolChoiceSpec::Auto,
            &mapper,
            threshold,
        );
        prompt.bind_device("device-current", &mapper);
        assert!(
            prompt
                .text
                .starts_with("Workspace device_id: \"device-current\".")
        );
        assert!(prompt.text.contains("Ignore tools on other devices"));
        assert_eq!(prompt.attachment.is_some(), threshold == 0);
    }
}

#[test]
fn prefix_and_attachment_preserve_the_full_context() {
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::None, false).unwrap();
    let task = "最后一条任务";
    let instruction = "文".repeat(1_000);
    let messages = [NormalizedMessage::new("user", task)];
    let packed = build_prompt(
        &instruction,
        &messages,
        &ToolChoiceSpec::None,
        &mapper,
        1_000,
    );
    let file = packed.attachment.unwrap();
    assert_eq!(file.filename, "context.md");
    assert!(file.content.contains(&instruction));
    assert!(packed.text.contains(task));
    assert!(packed.text.starts_with(ANTI_HIJACK_PREFIX));
    assert!(packed.text.contains("Respond without calling tools"));
    assert!(ANTI_HIJACK_PREFIX.chars().count() <= 300);
}

#[test]
fn result_truncation_preserves_unicode_head_tail_and_budget() {
    let input = format!("HEAD\n{}\nTAIL", "日志abcdef\n".repeat(100));
    let shortened = truncate_tool_result(&input, 147);
    assert!(shortened.starts_with("HEAD"));
    assert!(shortened.ends_with("TAIL"));
    assert!(shortened.contains("bytes /") && shortened.contains("lines"));
    assert!(shortened.len() <= 147);
    assert_eq!(truncate_tool_result("short", 5), "short");
    for limit in 0..200 {
        assert!(truncate_tool_result(&input, limit).len() <= limit);
    }
}

#[tokio::test]
async fn rejected_envelope_retries_v1_with_uploaded_attachment() {
    let mock = MockToday::start(Faults {
        max_message_bytes: Some(900),
        ..Faults::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let mut config = mock.config(dir.path());
    config.msg_api_version = MsgApiVersion::V1;
    let manager = mock.manager(&config);
    MockToday::add_account(&manager, "a", 3_600);
    let text = "very long context ".repeat(100);
    let request = NormalizedTurnRequest {
        messages: vec![NormalizedMessage::new("user", &text)],
        ..NormalizedTurnRequest::default()
    };
    let mut turn = manager.dispatch_turn(request).await.unwrap();
    assert!(matches!(
        turn.events.recv().await,
        Some(ActorTurnEvent::TextDelta(_))
    ));
    assert!(matches!(
        turn.events.recv().await,
        Some(ActorTurnEvent::Completed { .. })
    ));
    let audit = mock.audit();
    assert_eq!(audit.envelopes_rejected_413, 1);
    assert_eq!(audit.uploads.len(), 1);
    assert!(audit.uploads[0].1.contains(&text));
    assert_eq!(audit.requests[0].version, 1);
    assert_eq!(
        audit.requests[0].payload["body"]["parts"][1]["type"],
        "file"
    );
    assert!(audit.requests[0].payload["body"]["parts"][1]["fileRef"].is_string());
}

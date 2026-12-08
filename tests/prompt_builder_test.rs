mod common;

use common::mock_today_server::{Faults, MockToday};
use today_codex_gateway::{
    bridge::{
        ActorTurnEvent, MessageImage, NormalizedImage, NormalizedMessage, NormalizedTool,
        NormalizedTurnRequest, ToolChoiceSpec, ToolKind,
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
            namespace: None,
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
        assert!(
            prompt
                .text
                .contains("Call codex__* tools only on this device")
        );
        assert!(prompt.text.contains("Ignore tools on other devices"));
        assert!(prompt.text.contains(
            "Do not mention internal workspace device_id values, codex__* tool prefixes, or DeviceInvoke routing in user-facing replies."
        ));
        assert_eq!(prompt.attachment.is_some(), threshold == 0);
    }
}

#[test]
fn empty_catalog_policy_covers_text_and_pure_images() {
    let mut image_only = NormalizedMessage::new("user", "");
    image_only.images.push(fixture_image(None));
    let web_search = [NormalizedTool {
        name: "web_search".into(),
        namespace: None,
        kind: ToolKind::WebSearch,
        description: String::new(),
        parameters: serde_json::Value::Null,
        format: None,
    }];
    for (allow_web_search, policy) in [
        (
            false,
            "No tools are enabled for this request. Respond without calling tools on any device.",
        ),
        (
            true,
            "No local workspace tools are enabled for this request. Do not call device tools. Cloud web search is permitted.",
        ),
    ] {
        let tools = if allow_web_search {
            web_search.as_slice()
        } else {
            &[]
        };
        let mapper = ToolMapper::new(tools, &ToolChoiceSpec::Auto, allow_web_search).unwrap();
        assert!(mapper.tools.is_empty());
        let mut image_prompt = build_prompt(
            "",
            std::slice::from_ref(&image_only),
            &ToolChoiceSpec::Auto,
            &mapper,
            usize::MAX,
        );
        assert!(image_prompt.text.is_empty());
        image_prompt.bind_device("device-current", &mapper);
        assert_eq!(image_prompt.text, policy);
        assert_eq!(image_prompt.images.len(), 1);

        let mut text_prompt = build_prompt(
            "",
            &[NormalizedMessage::new("user", "Read the workspace")],
            &ToolChoiceSpec::Auto,
            &mapper,
            usize::MAX,
        );
        let body = text_prompt.text.clone();
        text_prompt.bind_device("device-current", &mapper);
        assert_eq!(text_prompt.text, format!("{policy}\n{body}"));
    }
}

fn fixture_image(text_offset: Option<usize>) -> MessageImage {
    MessageImage::loaded(
        NormalizedImage {
            filename: "fixture.png".into(),
            mime_type: "image/png".into(),
            bytes: axum::body::Bytes::from_static(b"fixture"),
            sha256: "fixture".into(),
        },
        text_offset,
    )
}

#[test]
fn prompt_replaces_earlier_images_at_their_offsets_and_numbers_kept_images() {
    let mut message = NormalizedMessage::new("user", "前中后");
    message.images.push(fixture_image(Some("前".len())));
    message.images.push(fixture_image(Some("前中".len())));
    let mut later = NormalizedMessage::new("user", "");
    later.images = vec![fixture_image(None); 9];
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let prompt = build_prompt(
        "",
        &[message, later],
        &ToolChoiceSpec::Auto,
        &mapper,
        usize::MAX,
    );
    assert_eq!(prompt.images.len(), 10);
    assert!(
        prompt
            .text
            .contains("前\n[Earlier image omitted]\n中\n[Image 1]\n后")
    );
    assert!(prompt.text.contains("[Image 10]"));
}

#[test]
fn image_only_replay_keeps_the_omission_notice() {
    let mut message = NormalizedMessage::new("user", "");
    message.images = vec![fixture_image(None); 11];
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let prompt = build_prompt("", &[message], &ToolChoiceSpec::Auto, &mapper, usize::MAX);
    assert_eq!(prompt.images.len(), 10);
    assert!(prompt.text.contains("[Earlier image omitted]"));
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
    assert!(
        std::str::from_utf8(&file.bytes)
            .unwrap()
            .contains(&instruction)
    );
    assert_eq!(file.mime_type, "text/markdown");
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
    assert!(
        std::str::from_utf8(&audit.uploads[0].bytes)
            .unwrap()
            .contains(&text)
    );
    assert_eq!(audit.requests[0].version, 1);
    assert_eq!(
        audit.requests[0].payload["body"]["parts"][1]["type"],
        "file"
    );
    assert_eq!(
        audit.requests[0].payload["body"]["parts"][1]["uploadedFile"],
        audit.uploads[0].uploaded_file
    );
}

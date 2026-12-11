mod common;

use common::mock_today_server::{Faults, MockToday};
use today_codex_gateway::{
    bridge::{
        ActorTurnEvent, MessageImage, NormalizedImage, NormalizedMessage, NormalizedTool,
        NormalizedTurnRequest, ToolChoiceSpec, ToolKind,
        prompt_builder::{
            ANTI_HIJACK_PREFIX, REBUILD_HANDOFF, RebuildPromptOptions, build_prompt,
            build_rebuild_prompt, truncate_tool_result,
        },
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
fn harness_words_are_rewritten_in_instructions_and_system_roles_only() {
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let codex_formatting = [
        "- Leave no blank line before the first bullet under a header.",
        "- Use `-` followed by a space for every bullet.",
        "- Merge related points when possible; avoid a bullet for every trivial detail.",
        "- Apply to inline examples and to bullet keywords if the keyword itself is a literal file/command.",
        "- For subsections (e.g., “Binaries” under “Rust Workspace”), introduce with a bolded keyword bullet, then list items under it.",
        "- Don’t cram unrelated keywords into a single bullet; split for clarity.",
        "For casual greetings, acknowledgements, or other one-off conversational messages that are not delivering substantive information or structured results, respond naturally without section headers or bullet formatting.",
    ]
    .join("\n");
    let words = "bullet Bullet BULLET bUlLeT bullets bulletproof bullet_point bullet1";
    let expected =
        "list item List item LIST ITEM list item bullets bulletproof bullet_point bullet1";
    let unchanged = "let bullet = 1; // Bullet BULLET bullets bulletproof";
    let mut messages = vec![NormalizedMessage::new("developer", &codex_formatting)];
    for role in ["developer", "DEVELOPER", "system", "SyStEm"] {
        messages.push(NormalizedMessage::new(role, words));
    }
    for role in ["user", "assistant", "tool result"] {
        messages.push(NormalizedMessage::new(role, unchanged));
    }
    for threshold in [0, usize::MAX] {
        let prompt = build_prompt(words, &messages, &ToolChoiceSpec::Auto, &mapper, threshold);
        let body = prompt
            .attachment
            .as_ref()
            .map(|file| std::str::from_utf8(&file.bytes).unwrap())
            .unwrap_or(&prompt.text);
        assert!(body.contains(&format!("Instructions:\n{expected}")));
        assert!(body.contains(&codex_formatting.replace("bullet", "list item")));
        for role in ["developer", "DEVELOPER", "system", "SyStEm"] {
            assert!(body.contains(&format!("{role}:\n{expected}")));
        }
        for role in ["user", "assistant", "tool result"] {
            assert!(body.contains(&format!("{role}:\n{unchanged}")));
        }
        if threshold == 0 {
            assert!(prompt.text.contains(unchanged), "user summary is unchanged");
        }
    }
    assert_eq!(messages[0].content, codex_formatting);
}

#[test]
fn harness_rewriting_preserves_original_multibyte_image_offsets() {
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let mut message = NormalizedMessage::new("developer", "前 bullet 中 Bullet 后 BULLET");
    message.images.push(fixture_image(Some("前 bullet ".len())));
    message
        .images
        .push(fixture_image(Some("前 bullet 中 Bullet ".len())));
    let messages = [message];
    let expected = "前 list item \n[Image 1]\n中 List item \n[Image 2]\n后 LIST ITEM";
    let prompt = build_prompt("", &messages, &ToolChoiceSpec::Auto, &mapper, usize::MAX);
    assert!(prompt.text.contains(expected));
    assert_eq!(prompt.images.len(), 2);
    let rebuilt = build_rebuild_prompt(
        "",
        &messages,
        &ToolChoiceSpec::Auto,
        &mapper,
        0,
        RebuildPromptOptions {
            hot_tail_min_count: 1,
            hot_tail_bytes: 512,
            max_images: 2,
        },
    );
    assert!(rebuilt.text.contains(expected));
    assert_eq!(rebuilt.images.len(), 2);
    assert_eq!(messages[0].images[0].text_offset, Some("前 bullet ".len()));
}

#[test]
fn rebuild_rewrites_inline_and_archived_harness_text() {
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let messages = [
        NormalizedMessage::new("developer", "cold bullet bullets bulletproof"),
        NormalizedMessage::new("user", "let bullet = 1;"),
        NormalizedMessage::new("SYSTEM", "hot Bullet"),
        NormalizedMessage::new("tool result", "BULLET result"),
    ];
    for threshold in [0, usize::MAX] {
        let prompt = build_rebuild_prompt(
            "Use a BULLET.",
            &messages,
            &ToolChoiceSpec::Auto,
            &mapper,
            threshold,
            RebuildPromptOptions {
                hot_tail_min_count: 2,
                hot_tail_bytes: 0,
                max_images: 2,
            },
        );
        let archive = prompt
            .attachment
            .as_ref()
            .map(|file| std::str::from_utf8(&file.bytes).unwrap());
        assert_eq!(archive.is_some(), threshold == 0);
        let cold = archive.unwrap_or(&prompt.text);
        assert!(cold.contains("Instructions:\nUse a LIST ITEM."));
        assert!(cold.contains("developer:\ncold list item bullets bulletproof"));
        assert!(cold.contains("user:\nlet bullet = 1;"));
        assert!(prompt.text.contains("SYSTEM:\nhot List item"));
        assert!(prompt.text.contains("tool result:\nBULLET result"));
        if threshold == 0 {
            assert!(
                prompt
                    .text
                    .contains("Initial goal (earlier): let bullet = 1;")
            );
        }
    }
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
fn rebuild_archives_cold_text_and_keeps_complete_latest_tool_results_inline() {
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let mut result = NormalizedMessage::new("tool result", "view_image (call_latest):\nnew frame");
    let mut image = fixture_image(None);
    image.label =
        Some("latest output of view_image (call_latest, path: D:\\out\\verify.jpg)".into());
    result.images.push(image);
    let messages = vec![
        NormalizedMessage::new("user", "Create the video"),
        NormalizedMessage::new("assistant", format!("old build {}", "cold ".repeat(20_000))),
        NormalizedMessage::new(
            "assistant tool call",
            "view_image (call_latest): D:\\out\\verify.jpg",
        ),
        result,
    ];
    let prompt = build_rebuild_prompt(
        "workspace instructions",
        &messages,
        &ToolChoiceSpec::Auto,
        &mapper,
        65_536,
        RebuildPromptOptions {
            hot_tail_min_count: 2,
            hot_tail_bytes: 100,
            max_images: 2,
        },
    );
    let archive = String::from_utf8(prompt.attachment.unwrap().bytes.to_vec()).unwrap();
    assert!(archive.contains("workspace instructions") && archive.contains("old build"));
    assert!(!archive.contains("call_latest"));
    assert!(
        prompt
            .text
            .contains("view_image (call_latest): D:\\out\\verify.jpg")
    );
    assert!(
        prompt
            .text
            .contains("view_image (call_latest):\nnew frame\n[Image 1]")
    );
    assert!(
        prompt
            .text
            .contains("[Image 1]: latest output of view_image")
    );
    assert!(
        prompt
            .text
            .contains("Initial goal (earlier): Create the video")
    );
    assert!(!prompt.text.contains("old build"));
    assert!(!prompt.text.contains("Continue the previous task"));
    assert_eq!(prompt.text.matches(REBUILD_HANDOFF).count(), 1);
    assert_eq!(prompt.images.len(), 1);
}

#[test]
fn rebuild_scopes_images_and_keeps_manifest_aligned_for_inline_and_archived_prompts() {
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let mut messages = vec![NormalizedMessage::new("user", "Review output")];
    for index in 0..9 {
        let mut message = NormalizedMessage::new("tool result", format!("frame {index}"));
        let mut image = fixture_image(Some(0));
        image.label = Some(format!("frame {index}"));
        message.images.push(image);
        messages.push(message);
    }
    for threshold in [512, usize::MAX] {
        let prompt = build_rebuild_prompt(
            "",
            &messages,
            &ToolChoiceSpec::Auto,
            &mapper,
            threshold,
            RebuildPromptOptions {
                hot_tail_min_count: 1,
                hot_tail_bytes: 24_576,
                max_images: 2,
            },
        );
        assert_eq!(prompt.images.len(), 2);
        assert!(prompt.text.contains("[Image 1]: frame 7"));
        assert!(prompt.text.contains("[Image 2]: frame 8"));
        assert!(!prompt.text.contains("[Image 3]"));
        assert!(prompt.text.contains("\n[Image 2]\nframe 8"));
        assert_eq!(prompt.text.matches(REBUILD_HANDOFF).count(), 1);
    }
}

#[test]
fn rebuild_keeps_all_new_images_even_when_the_configured_window_is_smaller() {
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let mut old = NormalizedMessage::new("user", "old frame");
    old.images.push(fixture_image(None));
    let mut current = NormalizedMessage::new("tool result", "new image batch");
    current.images = vec![fixture_image(None); 4];
    let prompt = build_rebuild_prompt(
        "",
        &[old, current],
        &ToolChoiceSpec::Auto,
        &mapper,
        usize::MAX,
        RebuildPromptOptions {
            hot_tail_min_count: 1,
            hot_tail_bytes: 24_576,
            max_images: 2,
        },
    );
    assert_eq!(prompt.images.len(), 4);
    assert!(prompt.text.contains("old frame\n[Earlier image omitted]"));
    assert!(prompt.text.contains("[Image 4]"));
}

#[test]
fn oversized_optional_turn_is_shortened_and_keeps_unicode_and_image_anchor() {
    let mapper = ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap();
    let original = format!("HEAD {} TAIL", "文".repeat(40_000));
    let mut message = NormalizedMessage::new("user", &original);
    message.images.push(fixture_image(Some(original.len() / 2)));
    let prompt = build_rebuild_prompt(
        "",
        &[message],
        &ToolChoiceSpec::Auto,
        &mapper,
        65_536,
        RebuildPromptOptions {
            hot_tail_min_count: 0,
            hot_tail_bytes: 512,
            max_images: 2,
        },
    );
    assert!(prompt.text.len() < 2_000);
    assert!(prompt.text.contains("HEAD") && prompt.text.contains("TAIL"));
    assert!(prompt.text.contains("[Image 1]"));
    assert_eq!(prompt.images.len(), 1);
    let archive = String::from_utf8(prompt.attachment.unwrap().bytes.to_vec()).unwrap();
    // Image insertion can divide the original text, but its head/tail and entire
    // body remain in the archive instead of being discarded by truncation.
    assert!(archive.contains("HEAD") && archive.contains("TAIL"));
    assert_eq!(archive.matches('文').count(), 40_000);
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

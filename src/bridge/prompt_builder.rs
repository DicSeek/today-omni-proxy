use std::{borrow::Cow, fmt::Write as _, sync::OnceLock};

use axum::body::Bytes;
use regex::{Captures, Regex};

use super::{
    media::{MAX_IMAGES, images_to_skip},
    tool_mapper::ToolMapper,
    types::{NormalizedImage, NormalizedMessage, ToolChoiceSpec},
};

pub const ANTI_HIJACK_PREFIX: &str = "Use the local Codex workspace tools named codex__* for all file reads and writes, command execution, and patches. Never use cloud built-in tools for these actions.";

/// Avoid an upstream false positive in client harness instructions while
/// preserving user text, tool output, and words such as `bullets` unchanged.
fn sanitize_upstream_harness_text(text: &str) -> Cow<'_, str> {
    static WORD: OnceLock<Regex> = OnceLock::new();
    WORD.get_or_init(|| Regex::new(r"(?i)\bbullet\b").expect("valid harness word regex"))
        .replace_all(text, |captures: &Captures<'_>| match &captures[0] {
            "Bullet" => "List item",
            "BULLET" => "LIST ITEM",
            _ => "list item",
        })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentKind {
    File,
    Image,
}

#[derive(Clone, PartialEq, Eq)]
pub struct AttachmentPayload {
    pub filename: String,
    pub bytes: Bytes,
    pub mime_type: String,
    pub kind: AttachmentKind,
    pub sha256: Option<String>,
}

impl AttachmentPayload {
    pub fn context_markdown(text: impl Into<String>) -> Self {
        Self {
            filename: "context.md".into(),
            bytes: Bytes::from(text.into()),
            mime_type: "text/markdown".into(),
            kind: AttachmentKind::File,
            sha256: None,
        }
    }
}

impl From<&NormalizedImage> for AttachmentPayload {
    fn from(image: &NormalizedImage) -> Self {
        Self {
            filename: image.filename.clone(),
            bytes: image.bytes.clone(),
            mime_type: image.mime_type.clone(),
            kind: AttachmentKind::Image,
            sha256: Some(image.sha256.clone()),
        }
    }
}

pub struct PromptPayload {
    pub text: String,
    pub images: Vec<AttachmentPayload>,
    pub attachment: Option<AttachmentPayload>,
}

#[derive(Clone, Copy, Debug)]
pub struct RebuildPromptOptions {
    pub hot_tail_min_count: usize,
    pub hot_tail_bytes: usize,
    pub max_images: usize,
}

pub const REBUILD_HANDOFF: &str = "Handoff: Earlier history is archived in context.md (if attached), and the latest tool calls/results are shown inline above. Resume strictly from the latest tool result. Do not repeat completed commands, builds, renders, or image checks. If the user's request is already satisfied, summarize the outcome and finish directly.";

impl PromptPayload {
    /// Keep routing instructions inline even when the context is an attachment.
    pub fn bind_device(&mut self, device_id: &str, mapper: &ToolMapper) {
        if mapper.tools.is_empty() {
            if self.text.is_empty() && self.images.is_empty() {
                return;
            }
            let policy = if mapper.allow_cloud_web_search {
                "No local workspace tools are enabled for this request. Do not call device tools. Cloud web search is permitted."
            } else {
                "No tools are enabled for this request. Respond without calling tools on any device."
            };
            self.text = if self.text.is_empty() {
                policy.to_owned()
            } else {
                format!("{policy}\n{}", self.text)
            };
            return;
        }
        let device = serde_json::to_string(device_id).expect("device ID serializes as a string");
        self.text = format!(
            "Workspace device_id: {device}. Call codex__* tools only on this device. Ignore tools on other devices, even when their names match.\n\
             Do not mention internal workspace device_id values, codex__* tool prefixes, or DeviceInvoke routing in user-facing replies.\n{}",
            self.text
        );
    }
}

pub fn build_prompt(
    instructions: &str,
    messages: &[NormalizedMessage],
    choice: &ToolChoiceSpec,
    mapper: &ToolMapper,
    attachment_threshold_bytes: usize,
) -> PromptPayload {
    let prefix = routing_prefix(choice, mapper);
    let mut body = prefix.clone();
    if !instructions.is_empty() {
        body.push_str("\n\nInstructions:\n");
        body.push_str(&sanitize_upstream_harness_text(instructions));
    }
    let images = render_messages(&mut body, messages, true);
    if instructions.is_empty() && *choice == ToolChoiceSpec::Auto && images_only(messages, &images)
    {
        body.clear();
    }
    let initial_user = messages
        .iter()
        .find(|message| message.role == "user")
        .map(|message| message.content.as_str())
        .unwrap_or_default();
    let mut prompt = split_prompt(body, &prefix, initial_user, attachment_threshold_bytes);
    prompt.images = images;
    prompt
}

fn routing_prefix(choice: &ToolChoiceSpec, mapper: &ToolMapper) -> String {
    let mut prefix = ANTI_HIJACK_PREFIX.to_owned();
    if mapper.allow_cloud_web_search {
        prefix.push_str(" Cloud web search is permitted for web research.");
    } else {
        prefix.push_str(" Do not use cloud built-in tools.");
    }
    match choice {
        ToolChoiceSpec::None => prefix.push_str("\nRespond without calling tools."),
        ToolChoiceSpec::Required => {
            prefix.push_str("\nCall at least one available tool before completing this task.")
        }
        ToolChoiceSpec::Named(reference) => {
            if let Some(capability) =
                mapper.capability_id_in(reference.namespace.as_deref(), &reference.name)
            {
                prefix.push_str(&format!("\nCall {capability} to perform this task."));
            } else if mapper.allow_cloud_web_search {
                prefix.push_str("\nUse cloud web search for this task.");
            }
        }
        ToolChoiceSpec::Allowed { required: true, .. } => {
            prefix.push_str("\nCall at least one allowed tool before completing this task.")
        }
        ToolChoiceSpec::Allowed {
            required: false, ..
        } => {}
        ToolChoiceSpec::Auto => {}
    }
    prefix
}

/// Recovery keeps the latest tool interaction inline, with explicit image origins.
/// Older text is archived only when the complete prompt exceeds the attachment threshold.
pub fn build_rebuild_prompt(
    instructions: &str,
    messages: &[NormalizedMessage],
    choice: &ToolChoiceSpec,
    mapper: &ToolMapper,
    attachment_threshold_bytes: usize,
    options: RebuildPromptOptions,
) -> PromptPayload {
    let prefix = routing_prefix(choice, mapper);
    let instructions = sanitize_upstream_harness_text(instructions);
    let mandatory_start = messages.len().saturating_sub(options.hot_tail_min_count);
    let mut scoped = messages.to_vec();
    scope_rebuild_images(&mut scoped, mandatory_start, options.max_images);
    let mut body = prefix.clone();
    if !instructions.is_empty() {
        body.push_str("\n\nInstructions:\n");
        body.push_str(&instructions);
    }
    let manifest = image_manifest(&scoped);
    if !manifest.is_empty() {
        body.push_str("\n\n");
        body.push_str(&manifest);
    }
    let images = render_messages(&mut body, &scoped, true);
    body.push_str("\n\n");
    body.push_str(REBUILD_HANDOFF);
    if body.len() <= attachment_threshold_bytes {
        return PromptPayload {
            text: body,
            images,
            attachment: None,
        };
    }

    let mut hot_start = mandatory_start;
    let mut hot_bytes = scoped[mandatory_start..]
        .iter()
        .map(message_text_bytes)
        .sum::<usize>();
    for index in (0..mandatory_start).rev() {
        let candidate_bytes = message_text_bytes(&scoped[index]);
        if hot_bytes.saturating_add(candidate_bytes) <= options.hot_tail_bytes {
            hot_start = index;
            hot_bytes = hot_bytes.saturating_add(candidate_bytes);
        } else {
            // Keep at least the latest turn inline even when a single result is large.
            if hot_start == scoped.len() {
                hot_start = index;
            }
            break;
        }
    }
    // Do not expand the hot window across unrelated older turns merely to keep
    // an optional historical image. All images actually uploaded must have an
    // inline anchor, so omit any that ended up in the cold prefix.
    for image in scoped[..hot_start]
        .iter_mut()
        .flat_map(|message| &mut message.images)
    {
        image.omit();
    }
    let manifest = image_manifest(&scoped);

    let mut archive = String::new();
    if !instructions.is_empty() {
        archive.push_str("Instructions:\n");
        archive.push_str(&instructions);
        archive.push_str("\n\n");
    }
    archive.push_str("Earlier conversation:");
    let mut cold = scoped[..hot_start].to_vec();
    for image in cold.iter_mut().flat_map(|message| &mut message.images) {
        image.omit();
    }
    render_messages(&mut archive, &cold, true);

    let mandatory_bytes = scoped[mandatory_start..]
        .iter()
        .map(message_text_bytes)
        .sum::<usize>();
    let optional_count = mandatory_start.saturating_sub(hot_start);
    let hot_budget = if attachment_threshold_bytes == 0 {
        // 413 retry: archive optional text aggressively; mandatory tool messages
        // remain complete even if the upstream rejects an exceptionally large one.
        options.hot_tail_bytes.min(128)
    } else {
        options.hot_tail_bytes
    };
    let optional_budget = hot_budget
        .saturating_sub(mandatory_bytes)
        .checked_div(optional_count)
        .unwrap_or(0);
    for message in &mut scoped[hot_start..mandatory_start] {
        if message.content.len() > optional_budget {
            archive.push_str("\n\nFull text of a shortened inline turn:");
            let mut archived = message.clone();
            for image in &mut archived.images {
                image.omit();
            }
            render_messages(&mut archive, std::slice::from_ref(&archived), true);
            let offsets: Vec<_> = message
                .images
                .iter()
                .map(|image| image.text_offset.unwrap_or(message.content.len()))
                .collect();
            let (text, offsets) =
                truncate_tool_result_with_offsets(&message.content, optional_budget, &offsets);
            message.content = text;
            for (image, offset) in message.images.iter_mut().zip(offsets) {
                image.text_offset = Some(offset);
            }
        }
    }

    let initial_goal = messages
        .iter()
        .find(|message| message.role == "user")
        .map(|message| {
            one_line_excerpt(
                &message.content,
                if attachment_threshold_bytes == 0 {
                    64
                } else {
                    200
                },
            )
        })
        .unwrap_or_default();
    let mut text = format!(
        "{prefix}\n\n[Task state]\nInitial goal (earlier): {initial_goal}\nArchived earlier messages in context.md: {hot_start}"
    );
    if !manifest.is_empty() {
        text.push_str("\n\n");
        text.push_str(&manifest);
    }
    text.push_str("\n\n[Latest turns (inline)]");
    let images = render_messages(&mut text, &scoped[hot_start..], true);
    text.push_str("\n\n");
    text.push_str(REBUILD_HANDOFF);
    PromptPayload {
        text,
        images,
        attachment: Some(AttachmentPayload::context_markdown(archive)),
    }
}

fn scope_rebuild_images(
    messages: &mut [NormalizedMessage],
    mandatory_start: usize,
    max_images: usize,
) {
    let current_images = messages[mandatory_start..]
        .iter()
        .flat_map(|message| &message.images)
        .filter(|image| image.as_loaded().is_some())
        .count();
    let mut remaining = current_images
        .max(max_images.clamp(1, MAX_IMAGES))
        .min(MAX_IMAGES);
    // Apply the upload byte budget as well as the count before constructing the manifest.
    let mut skip_for_bytes = images_to_skip(messages);
    for image in messages.iter_mut().flat_map(|message| &mut message.images) {
        if image.as_loaded().is_some() && skip_for_bytes > 0 {
            skip_for_bytes -= 1;
            image.omit();
        }
    }
    for image in messages
        .iter_mut()
        .rev()
        .flat_map(|message| message.images.iter_mut().rev())
    {
        if image.as_loaded().is_some() {
            if remaining == 0 {
                image.omit();
            } else {
                remaining -= 1;
            }
        }
    }
}

fn image_manifest(messages: &[NormalizedMessage]) -> String {
    let mut entries = String::new();
    let mut number = 0;
    for message in messages {
        for image in &message.images {
            if let Some(loaded) = image.as_loaded() {
                number += 1;
                let label = image.label.as_deref().unwrap_or(&loaded.filename);
                let label = one_line_excerpt(label, 512);
                let _ = write!(entries, "\n- [Image {number}]: {label}");
            }
        }
    }
    if entries.is_empty() {
        entries
    } else {
        format!("[Attached image manifest]\nAttached images in this message:{entries}")
    }
}

fn message_text_bytes(message: &NormalizedMessage) -> usize {
    message.content.len() + message.role.len() + message.images.len() * 32 + 4
}

fn one_line_excerpt(text: &str, max_chars: usize) -> String {
    let mut excerpt = String::new();
    let mut previous_space = true;
    let mut count = 0;
    for character in text.chars() {
        let is_space = character.is_whitespace();
        if is_space && previous_space {
            continue;
        }
        if count == max_chars {
            break;
        }
        excerpt.push(if is_space { ' ' } else { character });
        count += 1;
        previous_space = is_space;
    }
    excerpt.trim_end().to_owned()
}

pub(crate) fn build_followup_prompt(
    messages: &[NormalizedMessage],
    attachment_threshold_bytes: usize,
) -> PromptPayload {
    let mut body = String::new();
    let images = render_messages(&mut body, messages, false);
    if images_only(messages, &images) {
        body.clear();
    }
    let mut prompt = split_prompt(body, ANTI_HIJACK_PREFIX, "", attachment_threshold_bytes);
    prompt.images = images;
    prompt
}

fn images_only(messages: &[NormalizedMessage], images: &[AttachmentPayload]) -> bool {
    !images.is_empty()
        && images.len()
            == messages
                .iter()
                .map(|message| message.images.len())
                .sum::<usize>()
        && messages
            .iter()
            .all(|message| message.content.trim().is_empty())
}

fn render_messages(
    body: &mut String,
    messages: &[NormalizedMessage],
    include_roles: bool,
) -> Vec<AttachmentPayload> {
    let mut skip = images_to_skip(messages);
    let mut images = Vec::new();
    for (index, message) in messages.iter().enumerate() {
        if include_roles || index > 0 {
            body.push_str("\n\n");
        }
        if include_roles {
            body.push_str(&message.role);
            body.push_str(":\n");
        }
        let mut start = 0;
        for image in &message.images {
            let end = floor_boundary(
                &message.content,
                image.text_offset.unwrap_or(message.content.len()),
            )
            .max(start);
            // Offsets belong to the original content. Rewrite only after slicing
            // so a longer replacement cannot move or invalidate image anchors.
            render_message_text(body, &message.role, &message.content[start..end]);
            match image.as_loaded() {
                Some(_) if skip > 0 => {
                    skip -= 1;
                    body.push_str("\n[Earlier image omitted]\n");
                }
                Some(image) => {
                    images.push(image.into());
                    let _ = write!(body, "\n[Image {}]\n", images.len());
                }
                None => body.push_str("\n[Earlier image omitted]\n"),
            }
            start = end;
        }
        render_message_text(body, &message.role, &message.content[start..]);
    }
    images
}

fn render_message_text(body: &mut String, role: &str, text: &str) {
    if role.eq_ignore_ascii_case("developer") || role.eq_ignore_ascii_case("system") {
        body.push_str(&sanitize_upstream_harness_text(text));
    } else {
        body.push_str(text);
    }
}

pub fn split_prompt(
    text: String,
    prefix: &str,
    task: &str,
    attachment_threshold_bytes: usize,
) -> PromptPayload {
    if text.len() <= attachment_threshold_bytes {
        return PromptPayload {
            text,
            images: Vec::new(),
            attachment: None,
        };
    }
    let excerpt = &task[..floor_boundary(task, 300)];
    let short = if excerpt.is_empty() {
        format!("{prefix}\nRead context.md for the task context and latest results.")
    } else {
        format!(
            "{prefix}\nRead context.md for the full context. Initial goal (earlier):\n{excerpt}"
        )
    };
    PromptPayload {
        text: short,
        images: Vec::new(),
        attachment: Some(AttachmentPayload::context_markdown(text)),
    }
}

pub fn truncate_tool_result(text: &str, max_bytes: usize) -> String {
    truncate_tool_result_with_offsets(text, max_bytes, &[]).0
}

/// Truncates text while keeping media anchors attached to their surviving
/// text positions. Anchors inside removed text move immediately after the
/// omission marker; if the result has to collapse to a compact marker, all
/// anchors move to its end in their original vector order.
pub fn truncate_tool_result_with_offsets(
    text: &str,
    max_bytes: usize,
    offsets: &[usize],
) -> (String, Vec<usize>) {
    if text.len() <= max_bytes {
        return (text.to_owned(), offsets.to_vec());
    }
    let mut head = floor_boundary(text, max_bytes.saturating_mul(60) / 100);
    let mut tail = ceil_boundary(text, text.len() - max_bytes.saturating_mul(35) / 100);
    loop {
        let omitted = &text[head..tail];
        let lines = omitted.bytes().filter(|&byte| byte == b'\n').count();
        let notice = format!(
            "\n[… omitted {} bytes / {} lines …]\n",
            omitted.len(),
            lines
        );
        let payload = head + text.len() - tail;
        if payload + notice.len() <= max_bytes {
            let result = format!("{}{}{}", &text[..head], notice, &text[tail..]);
            let notice_end = head + notice.len();
            let mapped = offsets
                .iter()
                .map(|&offset| {
                    if offset <= head {
                        offset
                    } else if offset >= tail {
                        notice_end + offset.saturating_sub(tail)
                    } else {
                        notice_end
                    }
                })
                .collect();
            return (result, mapped);
        }
        if payload == 0 {
            let compact = format!("…{}B/{}L", omitted.len(), lines);
            let result = compact[..floor_boundary(&compact, max_bytes)].to_owned();
            return (result.clone(), vec![result.len(); offsets.len()]);
        }
        let keep = payload.saturating_sub(payload + notice.len() - max_bytes);
        let keep_head = keep.saturating_mul(60).div_ceil(95);
        head = floor_boundary(text, head.min(keep_head));
        tail = ceil_boundary(text, tail.max(text.len() - (keep - keep_head)));
    }
}

pub(crate) fn floor_boundary(text: &str, mut index: usize) -> usize {
    index = index.min(text.len());
    while !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

pub(crate) fn ceil_boundary(text: &str, mut index: usize) -> usize {
    index = index.min(text.len());
    while !text.is_char_boundary(index) {
        index += 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn harness_text_without_matches_is_borrowed() {
        for text in [
            "",
            "ordinary instructions",
            "bullets bulletproof bullet_point",
        ] {
            assert!(
                matches!(sanitize_upstream_harness_text(text), Cow::Borrowed(value) if value == text)
            );
        }
    }

    #[test]
    fn followup_rewrites_harness_text_without_touching_tool_output() {
        let messages = [
            NormalizedMessage::new("DeVeLoPeR", "Use a bullet."),
            NormalizedMessage::new("SYSTEM", "Bullet formatting"),
            NormalizedMessage::new("user", "let bullet = 1;"),
            NormalizedMessage::new("tool result", "bullet output"),
        ];
        let expected =
            "Use a list item.\n\nList item formatting\n\nlet bullet = 1;\n\nbullet output";
        for threshold in [0, usize::MAX] {
            let prompt = build_followup_prompt(&messages, threshold);
            let body = prompt
                .attachment
                .as_ref()
                .map(|file| std::str::from_utf8(&file.bytes).unwrap())
                .unwrap_or(&prompt.text);
            assert_eq!(body, expected);
        }
    }
}

use std::fmt::Write as _;

use axum::body::Bytes;

use super::{
    media::images_to_skip,
    tool_mapper::ToolMapper,
    types::{NormalizedImage, NormalizedMessage, ToolChoiceSpec},
};

pub const ANTI_HIJACK_PREFIX: &str = "Use the local Codex workspace tools named codex__* for all file reads and writes, command execution, and patches. Never use cloud built-in tools for these actions.";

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
    let mut body = prefix.clone();
    if !instructions.is_empty() {
        body.push_str("\n\nInstructions:\n");
        body.push_str(instructions);
    }
    let images = render_messages(&mut body, messages, true);
    if instructions.is_empty() && *choice == ToolChoiceSpec::Auto && images_only(messages, &images)
    {
        body.clear();
    }
    let last_user = messages
        .iter()
        .rev()
        .find(|message| message.role == "user")
        .map(|message| message.content.as_str())
        .unwrap_or_default();
    let mut prompt = split_prompt(body, &prefix, last_user, attachment_threshold_bytes);
    prompt.images = images;
    prompt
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
            body.push_str(&message.content[start..end]);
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
        body.push_str(&message.content[start..]);
    }
    images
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
        format!("{prefix}\nRead context.md and continue the task described there.")
    } else {
        format!("{prefix}\nRead context.md for the full context. Latest task excerpt:\n{excerpt}")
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

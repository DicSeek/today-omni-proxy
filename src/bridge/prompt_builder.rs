use super::{
    tool_mapper::ToolMapper,
    types::{NormalizedMessage, ToolChoiceSpec},
};

pub const ANTI_HIJACK_PREFIX: &str = "Use the local Codex workspace tools named codex__* for all file reads and writes, command execution, and patches. Never use cloud built-in tools for these actions.";

#[derive(Clone, PartialEq, Eq)]
pub struct AttachmentPayload {
    pub filename: String,
    pub content: String,
}

pub struct PromptPayload {
    pub text: String,
    pub attachment: Option<AttachmentPayload>,
}

impl PromptPayload {
    /// Keep routing instructions inline even when the context is an attachment.
    pub fn bind_device(&mut self, device_id: &str, mapper: &ToolMapper) {
        if mapper.tools.is_empty() {
            if self.text.is_empty() {
                return;
            }
            let policy = if mapper.allow_cloud_web_search {
                "No local workspace tools are enabled for this request. Do not call device tools. Cloud web search is permitted."
            } else {
                "No tools are enabled for this request. Respond without calling tools on any device."
            };
            self.text = format!("{policy}\n{}", self.text);
            return;
        }
        let device = serde_json::to_string(device_id).expect("device ID serializes as a string");
        self.text = format!(
            "Workspace device_id: {device}. Call codex__* tools only on this device. Ignore tools on other devices, even when their names match.\n{}",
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
        ToolChoiceSpec::Named(name) => {
            if let Some(capability) = mapper.capability_id(name) {
                prefix.push_str(&format!("\nCall {capability} to perform this task."));
            } else if mapper.allow_cloud_web_search {
                prefix.push_str("\nUse cloud web search for this task.");
            }
        }
        ToolChoiceSpec::Auto => {}
    }
    let mut body = prefix.clone();
    if !instructions.is_empty() {
        body.push_str("\n\nInstructions:\n");
        body.push_str(instructions);
    }
    for message in messages {
        body.push_str("\n\n");
        body.push_str(&message.role);
        body.push_str(":\n");
        body.push_str(&message.content);
    }
    let last_user = messages
        .iter()
        .rev()
        .find(|message| message.role == "user")
        .map(|message| message.content.as_str())
        .unwrap_or_default();
    split_prompt(body, &prefix, last_user, attachment_threshold_bytes)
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
        attachment: Some(AttachmentPayload {
            filename: "context.md".into(),
            content: text,
        }),
    }
}

pub fn truncate_tool_result(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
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
            return format!("{}{}{}", &text[..head], notice, &text[tail..]);
        }
        if payload == 0 {
            let compact = format!("…{}B/{}L", omitted.len(), lines);
            return compact[..floor_boundary(&compact, max_bytes)].to_owned();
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

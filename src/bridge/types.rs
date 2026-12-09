use axum::body::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct NormalizedTurnRequest {
    pub model: String,
    pub instructions: String,
    pub messages: Vec<NormalizedMessage>,
    pub tools: Vec<NormalizedTool>,
    pub tool_choice: ToolChoiceSpec,
    pub tool_outputs: Vec<ToolOutputItem>,
    #[serde(default)]
    pub has_compaction: bool,
    pub previous_response_id: Option<String>,
    pub session_key: Option<String>,
    pub preferred_account_id: Option<String>,
    pub tools_specified: bool,
    pub tool_choice_specified: bool,
    pub instructions_specified: bool,
}

impl NormalizedTurnRequest {
    pub(crate) fn routing_fingerprint(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        for field in [&self.model, &self.instructions] {
            hasher.update(field.len().to_le_bytes());
            hasher.update(field.as_bytes());
        }
        hasher.update(history_fingerprint(&self.messages));
        hasher.update(serde_json::to_vec(&self.tools).unwrap_or_default());
        hasher.update(serde_json::to_vec(&self.tool_choice).unwrap_or_default());
        hasher.update([self.has_compaction as u8]);
        hasher.finalize().into()
    }

    pub(crate) fn can_fork(&self) -> bool {
        self.session_key.is_some()
            && self.previous_response_id.is_none()
            && self.tool_outputs.is_empty()
            && !self.has_compaction
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct NormalizedMessage {
    pub role: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<MessageImage>,
}

impl NormalizedMessage {
    pub fn new(role: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: role.into(),
            content: content.into(),
            images: Vec::new(),
        }
    }

    pub(crate) fn is_empty_assistant(&self) -> bool {
        self.role == "assistant" && self.content.is_empty() && self.images.is_empty()
    }

    pub(crate) fn fingerprint(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hash_field(&mut hasher, &self.role);
        hash_field(&mut hasher, &self.content);
        hasher.update(self.images.len().to_le_bytes());
        for image in &self.images {
            hasher.update(image.fingerprint());
            hasher.update(
                image
                    .text_offset
                    .unwrap_or(self.content.len())
                    .to_le_bytes(),
            );
        }
        hasher.finalize().into()
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct MessageImage {
    /// Human-readable origin used only in prompts, never in replay identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Byte offset in the message text. Images without an offset follow the text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_offset: Option<usize>,
    #[serde(flatten)]
    pub(crate) data: ImageData,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(crate) enum ImageData {
    Reference {
        source: String,
        fingerprint: [u8; 32],
    },
    Omitted {
        fingerprint: [u8; 32],
    },
    // Preserve the serialized shape of an already decoded image.
    #[serde(untagged)]
    Loaded {
        #[serde(flatten)]
        image: NormalizedImage,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_fingerprint: Option<[u8; 32]>,
    },
}

impl MessageImage {
    pub fn loaded(image: NormalizedImage, text_offset: Option<usize>) -> Self {
        Self {
            label: None,
            text_offset,
            data: ImageData::Loaded {
                image,
                source_fingerprint: None,
            },
        }
    }

    pub(crate) fn reference(source: &str, text_offset: usize) -> Self {
        Self {
            label: None,
            text_offset: Some(text_offset),
            data: ImageData::Reference {
                source: source.to_owned(),
                fingerprint: Sha256::digest(source.as_bytes()).into(),
            },
        }
    }

    pub(crate) fn as_loaded(&self) -> Option<&NormalizedImage> {
        match &self.data {
            ImageData::Loaded { image, .. } => Some(image),
            _ => None,
        }
    }

    pub(crate) fn omit(&mut self) {
        self.data = ImageData::Omitted {
            fingerprint: self.fingerprint(),
        };
    }

    pub(crate) fn fingerprint(&self) -> [u8; 32] {
        match &self.data {
            ImageData::Reference { fingerprint, .. }
            | ImageData::Omitted { fingerprint }
            | ImageData::Loaded {
                source_fingerprint: Some(fingerprint),
                ..
            } => *fingerprint,
            ImageData::Loaded { image, .. } => {
                let mut hasher = Sha256::new();
                hash_field(&mut hasher, &image.sha256);
                hash_field(&mut hasher, &image.mime_type);
                hasher.finalize().into()
            }
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct NormalizedImage {
    pub filename: String,
    pub mime_type: String,
    #[serde(with = "image_bytes")]
    pub bytes: Bytes,
    pub sha256: String,
}

pub(crate) fn history_fingerprint<'a>(
    messages: impl IntoIterator<Item = &'a NormalizedMessage>,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for message in messages {
        hasher.update(message.fingerprint());
    }
    hasher.finalize().into()
}

fn hash_field(hasher: &mut Sha256, field: &str) {
    hasher.update(field.len().to_le_bytes());
    hasher.update(field.as_bytes());
}

mod image_bytes {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        bytes: &Bytes,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Bytes, D::Error> {
        Vec::<u8>::deserialize(deserializer).map(Bytes::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_signature_includes_ordered_image_digests_and_mime_types() {
        let image = |sha256: &str| NormalizedImage {
            filename: "image.png".into(),
            mime_type: "image/png".into(),
            bytes: Bytes::new(),
            sha256: sha256.into(),
        };
        let mut original = NormalizedMessage::new("user", "Same caption");
        original.images = vec![
            MessageImage::loaded(image("first-digest"), None),
            MessageImage::loaded(image("second-digest"), None),
        ];
        let signature = history_fingerprint([&original]);

        let mut changed = original.clone();
        changed.images.swap(0, 1);
        assert_ne!(signature, history_fingerprint([&changed]));
        changed.images[0] = MessageImage::loaded(image("third-digest"), None);
        assert_ne!(signature, history_fingerprint([&changed]));
        changed = original.clone();
        let mut first = image("first-digest");
        first.mime_type = "image/webp".into();
        changed.images[0] = MessageImage::loaded(first, None);
        assert_ne!(signature, history_fingerprint([&changed]));
        let mut first = image("first-digest");
        first.filename = "renamed.png".into();
        changed.images[0] = MessageImage::loaded(first, None);
        assert_eq!(signature, history_fingerprint([&changed]));
        changed.images[0].label = Some("latest output of view_image (call_new)".into());
        assert_eq!(signature, history_fingerprint([&changed]));
    }

    #[test]
    fn decoded_image_deserializes_from_the_existing_wire_shape() {
        let value = serde_json::json!({
            "role": "user",
            "content": "Caption",
            "images": [{
                "filename": "image.png",
                "mime_type": "image/png",
                "bytes": [137, 80],
                "sha256": "digest",
                "text_offset": 3,
            }],
        });
        let message: NormalizedMessage = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(message.images[0].text_offset, Some(3));
        assert_eq!(
            message.images[0].as_loaded().unwrap().bytes.as_ref(),
            [137, 80]
        );
        assert_eq!(serde_json::to_value(message).unwrap(), value);
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedTool {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub kind: ToolKind,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub parameters: Value,
    #[serde(default)]
    pub format: Option<Value>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolKind {
    Function,
    Custom,
    LocalShell,
    WebSearch,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolChoiceSpec {
    #[default]
    Auto,
    None,
    Required,
    Named(ToolReference),
    Allowed {
        tools: Vec<ToolReference>,
        required: bool,
    },
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ToolReference {
    pub kind: ToolKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub name: String,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCallItem {
    pub call_id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub kind: ToolKind,
    /// Custom calls carry the exact input as a JSON string. Other calls carry an object.
    pub arguments: Value,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolOutputItem {
    pub call_id: String,
    pub output: Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<MessageImage>,
    #[serde(default)]
    pub is_error: bool,
}

impl ToolOutputItem {
    pub fn success(call_id: impl Into<String>, output: impl Into<Value>) -> Self {
        Self {
            call_id: call_id.into(),
            output: output.into(),
            images: Vec::new(),
            is_error: false,
        }
    }
}

#[derive(Clone)]
pub enum ActorTurnEvent {
    ReasoningDelta(String),
    TextDelta(String),
    ToolCalls(Vec<ToolCallItem>),
    Completed {
        usage: TokenUsage,
        recovery: RecoveryMeta,
    },
    Error {
        message: String,
        recovery: RecoveryMeta,
    },
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryMode {
    #[default]
    None,
    L1Backfill,
    Rebuilt,
}

impl RecoveryMode {
    pub fn response_header(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::L1Backfill => Some("l1_backfill"),
            Self::Rebuilt => Some("rebuilt"),
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct RecoveryMeta {
    pub mode: RecoveryMode,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub reasoning_tokens: u64,
    pub cached_input_tokens: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageSource {
    Upstream,
    Estimated,
}

impl UsageSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Upstream => "upstream",
            Self::Estimated => "estimated",
        }
    }
}

/// Prefer authoritative upstream usage; estimate only when all token totals are absent.
pub fn resolve_usage(
    mut upstream: TokenUsage,
    fallback_input: u64,
    fallback_output: u64,
    fallback_reasoning: u64,
) -> (TokenUsage, UsageSource) {
    if upstream.input_tokens > 0 || upstream.output_tokens > 0 || upstream.total_tokens > 0 {
        if upstream.total_tokens == 0 {
            upstream.total_tokens = upstream.input_tokens.saturating_add(upstream.output_tokens);
        }
        (upstream, UsageSource::Upstream)
    } else {
        (
            TokenUsage {
                input_tokens: fallback_input,
                output_tokens: fallback_output,
                total_tokens: fallback_input.saturating_add(fallback_output),
                reasoning_tokens: fallback_reasoning,
                cached_input_tokens: 0,
            },
            UsageSource::Estimated,
        )
    }
}

#[cfg(test)]
mod usage_tests {
    use super::*;

    #[test]
    fn estimates_missing_usage_and_preserves_upstream_fields() {
        let (estimated, source) = resolve_usage(TokenUsage::default(), 100, 20, 4);
        assert_eq!(source, UsageSource::Estimated);
        assert_eq!(estimated.input_tokens, 100);
        assert_eq!(estimated.output_tokens, 20);
        assert_eq!(estimated.total_tokens, 120);
        assert_eq!(estimated.reasoning_tokens, 4);
        assert_eq!(estimated.cached_input_tokens, 0);

        let real = TokenUsage {
            input_tokens: 8,
            output_tokens: 3,
            reasoning_tokens: 1,
            cached_input_tokens: 2,
            ..TokenUsage::default()
        };
        let (resolved, source) = resolve_usage(real, 100, 20, 4);
        assert_eq!(source, UsageSource::Upstream);
        assert_eq!(
            resolved,
            TokenUsage {
                total_tokens: 11,
                ..real
            }
        );
        let total_only = TokenUsage {
            total_tokens: 12,
            ..TokenUsage::default()
        };
        assert_eq!(resolve_usage(total_only, 100, 20, 4).0, total_only);
    }

    #[test]
    fn usage_totals_saturate_without_overflow() {
        let (usage, _) = resolve_usage(TokenUsage::default(), u64::MAX, 1, 0);
        assert_eq!(usage.total_tokens, u64::MAX);
    }
}

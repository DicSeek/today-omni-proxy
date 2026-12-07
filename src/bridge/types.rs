use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct NormalizedTurnRequest {
    pub model: String,
    pub instructions: String,
    pub messages: Vec<NormalizedMessage>,
    pub tools: Vec<NormalizedTool>,
    pub tool_choice: ToolChoiceSpec,
    pub tool_outputs: Vec<ToolOutputItem>,
    pub previous_response_id: Option<String>,
    pub session_key: Option<String>,
    pub preferred_account_id: Option<String>,
    pub tools_specified: bool,
    pub tool_choice_specified: bool,
    pub instructions_specified: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct NormalizedMessage {
    pub role: String,
    pub content: String,
}

impl NormalizedMessage {
    pub fn new(role: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: role.into(),
            content: content.into(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedTool {
    pub name: String,
    pub kind: ToolKind,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub parameters: Value,
    #[serde(default)]
    pub format: Option<Value>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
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
    Named(String),
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolCallItem {
    pub call_id: String,
    pub name: String,
    pub kind: ToolKind,
    /// Custom calls carry the exact input as a JSON string. Other calls carry an object.
    pub arguments: Value,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolOutputItem {
    pub call_id: String,
    pub output: Value,
    #[serde(default)]
    pub is_error: bool,
}

impl ToolOutputItem {
    pub fn success(call_id: impl Into<String>, output: impl Into<Value>) -> Self {
        Self {
            call_id: call_id.into(),
            output: output.into(),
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

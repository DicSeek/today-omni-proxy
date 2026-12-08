use std::{collections::HashMap, convert::Infallible, time::Duration};

use axum::{
    Json,
    extract::rejection::JsonRejection,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response, Sse, sse::Event},
};
use futures_util::Stream;
use serde_json::{Value, json};

use crate::{
    bridge::{
        NormalizedMessage, NormalizedTool, NormalizedTurnRequest, RecoveryMode, ToolCallItem,
        ToolChoiceSpec, ToolKind, ToolOutputItem,
    },
    security::redact::redact_text,
    today::{
        http_client::{HttpErrorKind, TodayHttpError},
        session_actor::{SessionManager, TurnSubscription},
    },
};

pub(super) struct ApiError {
    pub status: StatusCode,
    kind: &'static str,
    code: &'static str,
    message: &'static str,
    retry_after: Option<Duration>,
}

impl ApiError {
    pub fn new(
        status: StatusCode,
        kind: &'static str,
        code: &'static str,
        message: &'static str,
    ) -> Self {
        Self {
            status,
            kind,
            code,
            message,
            retry_after: None,
        }
    }

    pub fn with_retry_after(mut self, retry_after: Option<Duration>) -> Self {
        self.retry_after = retry_after;
        self
    }

    pub fn invalid(message: &'static str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_request",
            message,
        )
    }

    pub fn upstream() -> Self {
        Self::new(
            StatusCode::BAD_GATEWAY,
            "server_error",
            "today_upstream_error",
            "Today could not complete the turn",
        )
    }

    pub fn detail(&self) -> Value {
        json!({"message": redact_text(self.message), "type": self.kind, "code": self.code})
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.status, Json(json!({"error": self.detail()}))).into_response();
        if let Some(delay) = self.retry_after {
            let secs = delay.as_secs().max(1);
            if let Ok(value) = HeaderValue::from_str(&secs.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
        }
        response
    }
}

impl From<JsonRejection> for ApiError {
    fn from(error: JsonRejection) -> Self {
        let status = match error.status() {
            StatusCode::UNPROCESSABLE_ENTITY => StatusCode::BAD_REQUEST,
            status => status,
        };
        Self::new(
            status,
            "invalid_request_error",
            "invalid_json",
            "Expected a valid JSON request",
        )
    }
}

impl From<TodayHttpError> for ApiError {
    fn from(error: TodayHttpError) -> Self {
        if error.status == Some(StatusCode::TOO_MANY_REQUESTS) {
            let message = if error.kind == HttpErrorKind::Unavailable
                && error
                    .to_string()
                    .starts_with("local upstream TPM budget exhausted")
            {
                "Local gateway TPM limit reached (adjust TODAY_UPSTREAM_TPM to increase)"
            } else {
                "Today quota or rate limit reached"
            };
            return Self::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_error",
                "rate_limit_exceeded",
                message,
            )
            .with_retry_after(error.retry_after);
        }
        match error.kind {
            HttpErrorKind::Configuration => Self::invalid("Invalid Today tool configuration"),
            HttpErrorKind::Unavailable => match error.to_string().as_str() {
                "tool output has no suspended Today call" => {
                    Self::invalid("Tool output has no suspended Today call")
                }
                "tool outputs belong to different Today sessions" => {
                    Self::invalid("Tool outputs belong to different Today sessions")
                }
                "unexpected or duplicate Today tool output" => {
                    Self::invalid("Unexpected or duplicate Today tool output")
                }
                "outputs for all pending Today tool calls are required" => {
                    Self::invalid("Outputs for all pending Today tool calls are required")
                }
                "unknown previous_response_id" => Self::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "previous_response_not_found",
                    "Unknown previous_response_id",
                ),
                "Today session is busy or waiting for tool outputs" => Self::new(
                    StatusCode::CONFLICT,
                    "invalid_request_error",
                    "session_busy",
                    "Today session is busy or waiting for tool outputs",
                ),
                _ => Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "today_unavailable",
                    "Today account or session is unavailable",
                )
                .with_retry_after(error.retry_after),
            },
            _ => Self::upstream(),
        }
    }
}

pub(super) fn session_key(prompt_cache_key: Option<String>, headers: &HeaderMap) -> Option<String> {
    ["session_id", "x-codex-session-id"]
        .iter()
        .find_map(|name| {
            let key = headers.get(*name)?.to_str().ok()?.trim();
            (!key.is_empty()).then(|| key.to_owned())
        })
        .or_else(|| prompt_cache_key.filter(|key| !key.trim().is_empty()))
}

pub(super) fn with_recovery(mut response: Response, mode: RecoveryMode) -> Response {
    if let Some(value) = mode.response_header() {
        response
            .headers_mut()
            .insert("x-today-recovery", HeaderValue::from_static(value));
    }
    response
}

pub(super) fn sse(
    events: impl Stream<Item = Result<Event, Infallible>> + Send + 'static,
) -> Response {
    let mut response = Sse::new(events)
        .keep_alive(
            axum::response::sse::KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keepalive"),
        )
        .into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
}

pub(super) fn text_content(value: &Value) -> Result<String, ApiError> {
    match value {
        Value::String(text) => Ok(text.clone()),
        Value::Null => Ok(String::new()),
        Value::Array(parts) => {
            let mut text = String::new();
            for part in parts {
                match part["type"].as_str() {
                    Some("input_text" | "output_text" | "text") | None
                        if part["text"].is_string() =>
                    {
                        text.push_str(part["text"].as_str().unwrap_or_default());
                    }
                    _ => return Err(ApiError::invalid("Only text message content is supported")),
                }
            }
            Ok(text)
        }
        _ => Err(ApiError::invalid("Invalid message content")),
    }
}

pub(super) fn field<'a>(value: &'a Value, key: &str) -> Result<&'a str, ApiError> {
    value[key]
        .as_str()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ApiError::invalid("A required input field is missing or invalid"))
}

pub(super) fn tool_kind(value: &Value) -> Result<ToolKind, ApiError> {
    match value["type"].as_str() {
        Some("function") => Ok(ToolKind::Function),
        Some("custom") => Ok(ToolKind::Custom),
        Some("local_shell") => Ok(ToolKind::LocalShell),
        Some(
            "web_search"
            | "web_search_preview"
            | "web_search_2025_08_26"
            | "web_search_preview_2025_03_11",
        ) => Ok(ToolKind::WebSearch),
        _ => Err(ApiError::invalid("Unsupported tool type")),
    }
}

pub(super) fn normalize_tools(
    values: &[Value],
    nested: bool,
) -> Result<Vec<NormalizedTool>, ApiError> {
    values
        .iter()
        .map(|value| {
            let kind = tool_kind(value)?;
            let tool = match kind {
                ToolKind::Function if nested => &value["function"],
                ToolKind::Custom if nested => &value["custom"],
                _ => value,
            };
            let name = match kind {
                ToolKind::LocalShell => tool["name"].as_str().unwrap_or("local_shell"),
                ToolKind::WebSearch => tool["name"].as_str().unwrap_or("web_search"),
                _ => field(tool, "name")?,
            };
            Ok(NormalizedTool {
                name: name.into(),
                kind,
                description: tool["description"].as_str().unwrap_or_default().into(),
                parameters: tool["parameters"].clone(),
                format: tool.get("format").cloned(),
            })
        })
        .collect()
}

pub(super) fn tool_choice(
    value: &Value,
    tools: &[NormalizedTool],
    nested: bool,
) -> Result<ToolChoiceSpec, ApiError> {
    match value {
        Value::Null => Ok(ToolChoiceSpec::Auto),
        Value::String(choice) => match choice.as_str() {
            "auto" => Ok(ToolChoiceSpec::Auto),
            "none" => Ok(ToolChoiceSpec::None),
            "required" => Ok(ToolChoiceSpec::Required),
            _ => Err(ApiError::invalid("Invalid tool_choice")),
        },
        Value::Object(_) => {
            let kind = tool_kind(value)?;
            let name = if nested {
                field(&value[field(value, "type")?], "name")?
            } else {
                field(value, "name")?
            };
            if !tools
                .iter()
                .any(|tool| tool.name == name && tool.kind == kind)
            {
                return Err(ApiError::invalid("The requested tool is absent from tools"));
            }
            Ok(ToolChoiceSpec::Named(name.into()))
        }
        _ => Err(ApiError::invalid("Invalid tool_choice")),
    }
}

pub(super) fn tool_arguments(call: &ToolCallItem) -> String {
    if call.kind == ToolKind::Custom {
        json!({"input": call.arguments}).to_string()
    } else {
        call.arguments.to_string()
    }
}

pub(super) fn history_arguments(arguments: &str) -> Value {
    serde_json::from_str(arguments).unwrap_or_else(|_| Value::from(arguments))
}

pub(super) enum InputItem {
    Message(NormalizedMessage),
    Call(ToolCallItem),
    Output(ToolOutputItem),
}

pub(super) async fn dispatch(
    sessions: &SessionManager,
    mut request: NormalizedTurnRequest,
    items: Vec<InputItem>,
) -> Result<TurnSubscription, ApiError> {
    // A full transcript may contain results from already completed batches.
    let pending = sessions.pending_tool_calls(items.iter().filter_map(|item| match item {
        InputItem::Output(output) => Some(output.call_id.as_str()),
        _ => None,
    }));
    let latest_start = items
        .iter()
        .rposition(|item| !matches!(item, InputItem::Output(_)))
        .map_or(0, |index| index + 1);
    let mut rebuild_from_transcript = false;
    if pending.is_empty() && latest_start < items.len() {
        let trailing_outputs: Vec<ToolOutputItem> = items[latest_start..]
            .iter()
            .filter_map(|item| match item {
                InputItem::Output(output) => Some(output.clone()),
                _ => None,
            })
            .collect();
        if let Some(replayed) = sessions
            .lookup_idempotent_tool_outputs(&trailing_outputs, request.session_key.as_deref())
        {
            return Ok(replayed);
        }
        if latest_start > 0 {
            rebuild_from_transcript = true;
        }
    }
    let is_current = |index, output: &ToolOutputItem| {
        if rebuild_from_transcript {
            false
        } else if pending.is_empty() {
            index >= latest_start
        } else {
            pending.contains(output.call_id.as_str())
        }
    };
    let first_current = if rebuild_from_transcript {
        None
    } else {
        items.iter().enumerate().position(
            |(index, item)| matches!(item, InputItem::Output(output) if is_current(index, output)),
        )
    };
    let mut call_names = HashMap::new();
    for (index, item) in items.iter().enumerate() {
        match item {
            InputItem::Output(output) if is_current(index, output) => {
                request.tool_outputs.push(output.clone())
            }
            // The actor already has the previous transcript when resuming a tool batch.
            _ if first_current
                .is_some_and(|first| index <= first || !matches!(item, InputItem::Message(_))) => {}
            InputItem::Message(message) => request.messages.push(message.clone()),
            InputItem::Call(call) => {
                call_names.insert(call.call_id.as_str(), call.name.as_str());
                request.messages.push(NormalizedMessage::new(
                    "assistant tool call",
                    format!("{} ({}):\n{}", call.name, call.call_id, call.arguments),
                ));
            }
            InputItem::Output(output) => {
                let name = call_names
                    .get(output.call_id.as_str())
                    .copied()
                    .unwrap_or("tool");
                let text = output
                    .output
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| output.output.to_string());
                request.messages.push(NormalizedMessage::new(
                    if output.is_error {
                        "tool error"
                    } else {
                        "tool result"
                    },
                    format!("{name} ({}):\n{text}", output.call_id),
                ));
            }
        }
    }
    sessions.dispatch_turn(request).await.map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limit_errors_distinguish_local_tpm_from_upstream_429() {
        for (kind, source_message, message) in [
            (
                HttpErrorKind::Unavailable,
                "local upstream TPM budget exhausted (conservative estimate)",
                "Local gateway TPM limit reached (adjust TODAY_UPSTREAM_TPM to increase)",
            ),
            (
                HttpErrorKind::HttpStatus,
                "send message v1 returned HTTP 429",
                "Today quota or rate limit reached",
            ),
            (
                HttpErrorKind::Unavailable,
                "OTP send cooldown is active",
                "Today quota or rate limit reached",
            ),
        ] {
            let mut error = TodayHttpError::new(kind, source_message);
            error.status = Some(StatusCode::TOO_MANY_REQUESTS);
            error.retry_after = Some(Duration::from_secs(17));

            let api_error = ApiError::from(error);
            assert_eq!(
                api_error.detail(),
                json!({
                    "message": message,
                    "type": "rate_limit_error",
                    "code": "rate_limit_exceeded",
                }),
            );
            let response = api_error.into_response();
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(response.headers()[header::RETRY_AFTER], "17");
        }
    }
}

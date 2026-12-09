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
        MessageImage, NormalizedMessage, NormalizedTool, NormalizedTurnRequest, RecoveryMode,
        ToolCallItem, ToolChoiceSpec, ToolKind, ToolOutputItem, ToolReference, history_fingerprint,
        media::{IMAGES_REQUIRE_V1, ImageError, MAX_IMAGES},
    },
    config::MsgApiVersion,
    security::redact::redact_text,
    today::{
        http_client::{HttpErrorKind, LOCAL_TPM_LIMIT_EXCEEDED_PREFIX, TodayHttpError},
        session_actor::{SessionManager, ToolIdempotencyKey, TurnDispatchError, TurnSubscription},
    },
};

pub(super) struct ApiError {
    pub status: StatusCode,
    kind: &'static str,
    code: &'static str,
    message: String,
    retry_after: Option<Duration>,
}

impl ApiError {
    pub fn new(
        status: StatusCode,
        kind: &'static str,
        code: &'static str,
        message: impl Into<String>,
    ) -> Self {
        let message = message.into();
        Self {
            status,
            kind,
            code,
            message: structured_message(status, code, message),
            retry_after: None,
        }
    }

    pub fn with_retry_after(mut self, retry_after: Option<Duration>) -> Self {
        if let Some(delay) = retry_after {
            self.message.push_str(&format!(
                " 建议等待约 {} 秒后重试。",
                delay.as_secs().max(1)
            ));
        }
        self.retry_after = retry_after;
        self
    }

    pub fn invalid(message: &'static str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_request",
            format!("[TGW-REQ-400] 请求参数无效（{message}）。请修正请求内容后重试。"),
        )
    }

    pub fn upstream() -> Self {
        Self::new(
            StatusCode::BAD_GATEWAY,
            "server_error",
            "upstream_protocol_error",
            "[TGW-UP-502] 上游响应异常，网关未能完成请求。请查看 /ui 中的最近请求记录和错误阶段。",
        )
    }

    pub fn detail(&self) -> Value {
        json!({"message": redact_text(&self.message), "type": self.kind, "code": self.code})
    }
}

fn structured_message(status: StatusCode, code: &'static str, message: String) -> String {
    if message.starts_with("[TGW-") {
        return message;
    }
    match code {
        "invalid_json" => "[TGW-REQ-400] 请求体不是有效 JSON。请检查语法和编码后重试。".into(),
        "payload_too_large" => {
            "[TGW-REQ-413] 请求体超过本地 32 MiB 上限。请压缩上下文或减少图片数量后重试。".into()
        }
        "unsupported_media_type" => {
            "[TGW-REQ-415] 请求头的 Content-Type 必须是 application/json。".into()
        }
        "not_found" => "[TGW-API-404] 请求的 API 路由不存在。请检查请求路径。".into(),
        "forbidden_host" => {
            "[TGW-SEC-403] 请求 Host 不在本地网关允许范围内。请通过绑定地址访问网关。".into()
        }
        "invalid_api_key" => {
            "[TGW-AUTH-401] 缺少或错误的本地网关 API Key。请检查客户端中的网关凭据。".into()
        }
        _ => {
            let category = match status.as_u16() {
                400 => "REQ-400",
                401 => "AUTH-401",
                403 => "SEC-403",
                404 => "API-404",
                409 => "SESSION-409",
                429 => "BUDGET-429",
                500..=599 => "GW-5XX",
                _ => "API-ERROR",
            };
            format!("[TGW-{category}] {message}")
        }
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
        let code = match status {
            StatusCode::PAYLOAD_TOO_LARGE => "payload_too_large",
            StatusCode::UNSUPPORTED_MEDIA_TYPE => "unsupported_media_type",
            _ => "invalid_json",
        };
        Self::new(
            status,
            "invalid_request_error",
            code,
            "Expected a valid JSON request",
        )
    }
}

impl From<TodayHttpError> for ApiError {
    fn from(error: TodayHttpError) -> Self {
        if error.status == Some(StatusCode::TOO_MANY_REQUESTS) {
            let is_local_budget = error.kind == HttpErrorKind::Unavailable
                && error
                    .to_string()
                    .starts_with("local upstream TPM budget exhausted");
            let (code, message) = if is_local_budget {
                (
                    "local_tpm_limit_exceeded",
                    "[TGW-BUDGET-429] 本地一分钟 TPM 预算暂时用尽。请等待片刻后重试；如持续出现，请在 config.toml 中调整 upstream_tpm 后重启网关。",
                )
            } else {
                (
                    "rate_limit_exceeded",
                    "[TGW-UP-429] 上游返回限流响应，网关不会切换账号重发。请等待片刻后重试，并遵守上游服务的速率限制。",
                )
            };
            return Self::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit_error",
                code,
                message,
            )
            .with_retry_after(error.retry_after);
        }
        match error.kind {
            HttpErrorKind::Configuration
                if error.status == Some(StatusCode::BAD_REQUEST)
                    && error
                        .to_string()
                        .starts_with(LOCAL_TPM_LIMIT_EXCEEDED_PREFIX) =>
            {
                Self::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "local_tpm_limit_exceeded",
                    "[TGW-BUDGET-400] 当前请求估算用量超过本地单分钟 TPM 上限。请在 Codex 中执行 /compact 压缩上下文，或调整 TODAY_GW_UPSTREAM_TPM（兼容变量 TODAY_UPSTREAM_TPM）后重启网关。",
                )
            }
            HttpErrorKind::Configuration => Self::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_gateway_configuration",
                "[TGW-GW-400] 当前请求与本地 Today 工具配置不兼容。请检查本地工具配置后重试。",
            ),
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
                    "[TGW-SESSION-404] 找不到 previous_response_id 对应的会话。请提供有效的会话标识，或重发完整对话历史。",
                ),
                "Today session is busy or waiting for tool outputs" => Self::new(
                    StatusCode::CONFLICT,
                    "invalid_request_error",
                    "session_busy",
                    "[TGW-SESSION-409] 会话仍在处理请求或等待工具结果。请先提交当前轮所需的工具结果，再发送下一轮请求。",
                ),
                "all connector device slots are busy" => Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "device_slots_busy",
                    "[TGW-DEV-503] 所有 Today 设备槽位当前都在使用。请稍后重试，或在 /ui 检查活跃会话。",
                )
                .with_retry_after(error.retry_after),
                message
                    if message.contains("cooling down or quarantined")
                        || message.contains("no usable Today account") =>
                {
                    Self::new(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "server_error",
                        "account_quarantined",
                        "[TGW-ACC-403] 当前没有可用的 Today 账号；账号可能处于冷却、隔离或失效状态。请在 /ui 检查账号状态并稍后重试。网关不会因限流或风控响应而自动切号重发。",
                    )
                }
                _ => Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "today_unavailable",
                    "[TGW-GW-503] Today 账号或会话当前不可用。请在 /ui 检查状态，等待服务恢复后重试。",
                )
                .with_retry_after(error.retry_after),
            },
            HttpErrorKind::HttpStatus
                if matches!(error.status, Some(StatusCode::UNAUTHORIZED)) =>
            {
                Self::new(
                    StatusCode::UNAUTHORIZED,
                    "authentication_error",
                    "account_authentication_failed",
                    "[TGW-ACC-401] Today 账号凭据已失效或刷新失败。请打开 /ui 重新登录或导入本人桌面端凭据。",
                )
            }
            HttpErrorKind::HttpStatus
                if error.status == Some(StatusCode::BAD_REQUEST)
                    && error.to_string().starts_with("synchronize connector tools") =>
            {
                Self::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "tool_catalog_rejected",
                    "[TGW-TOOLS-400] 上游拒绝当前工具目录。请减少客户端启用的工具数量后重试。",
                )
            }
            HttpErrorKind::HttpStatus
                if error.status == Some(StatusCode::FORBIDDEN)
                    || error.status.is_some_and(|status| status.as_u16() == 451)
                    || error.enforcement =>
            {
                let status = if error.enforcement {
                    StatusCode::FORBIDDEN
                } else {
                    error.status.unwrap_or(StatusCode::SERVICE_UNAVAILABLE)
                };
                Self::new(
                    status,
                    "permission_error",
                    "account_quarantined",
                    "[TGW-ACC-403] 上游已拒绝当前账号请求，网关已停止该账号上的本次操作且不会切号重发。请在 /ui 检查账号状态并遵守上游服务条款。",
                )
            }
            HttpErrorKind::InvalidResponse => Self::upstream(),
            HttpErrorKind::Transport => Self::upstream(),
            HttpErrorKind::Storage => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "gateway_storage_error",
                "[TGW-GW-503] 网关无法访问本地数据存储。请检查数据目录权限与磁盘空间后重启网关。",
            ),
            HttpErrorKind::HttpStatus => Self::upstream(),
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

pub(super) const UNSUPPORTED_CONTENT: &str = "Only text and image message content is supported";

pub(super) struct MessageContent<'a> {
    role: &'a str,
    pub text: String,
    images: Vec<(&'a str, usize)>,
}

impl<'a> MessageContent<'a> {
    pub fn new(role: &'a str, text: String) -> Self {
        Self {
            role,
            text,
            images: Vec::new(),
        }
    }

    pub fn prepend_text(&mut self, prefix: &str) {
        self.text.insert_str(0, prefix);
        for (_, offset) in &mut self.images {
            *offset += prefix.len();
        }
    }

    fn normalize(self) -> NormalizedMessage {
        let mut message = NormalizedMessage::new(self.role, self.text);
        message.images = self
            .images
            .into_iter()
            .map(|(source, offset)| MessageImage::reference(source, offset))
            .collect();
        message
    }
}

pub(super) fn message_content<'a>(
    role: &'a str,
    value: &'a Value,
) -> Result<MessageContent<'a>, ApiError> {
    match value {
        Value::String(text) => Ok(MessageContent::new(role, text.clone())),
        Value::Null => Ok(MessageContent::new(role, String::new())),
        Value::Array(parts) => message_parts(role, parts),
        _ => Err(ApiError::invalid("Invalid message content")),
    }
}

pub(super) fn message_parts<'a>(
    role: &'a str,
    parts: &'a [Value],
) -> Result<MessageContent<'a>, ApiError> {
    let mut content = MessageContent::new(role, String::new());
    for part in parts {
        match part["type"].as_str() {
            Some("input_text" | "output_text" | "text") | None if part["text"].is_string() => {
                content
                    .text
                    .push_str(part["text"].as_str().unwrap_or_default());
            }
            Some("refusal") if role == "assistant" && part["refusal"].is_string() => {
                content
                    .text
                    .push_str(part["refusal"].as_str().unwrap_or_default());
            }
            Some(kind @ ("image_url" | "input_image")) => {
                if matches!(role, "system" | "developer") {
                    return Err(ApiError::invalid(
                        "System and developer messages cannot contain images",
                    ));
                }
                if !matches!(role, "user" | "tool result") {
                    return Err(ApiError::invalid(
                        "Image content is only supported in user messages and tool results",
                    ));
                }
                if content.images.len() == MAX_IMAGES {
                    return Err(ApiError::invalid(ImageError::TooMany.message()));
                }
                let url = &part["image_url"];
                let source = url
                    .as_str()
                    .or_else(|| url["url"].as_str())
                    .filter(|source| !source.trim().is_empty())
                    .ok_or_else(|| {
                        if kind == "input_image" && !part["file_id"].is_null() {
                            ApiError::invalid(
                                "Image file_id is not supported. Pass a data: URI or an http(s) URL in image_url",
                            )
                        } else {
                            ApiError::invalid("Image input requires a valid image_url")
                        }
                    })?;
                content.images.push((source, content.text.len()));
            }
            _ => return Err(ApiError::invalid(UNSUPPORTED_CONTENT)),
        }
    }
    Ok(content)
}

pub(super) fn tool_output_content(value: &Value) -> Result<(Value, Vec<MessageImage>), ApiError> {
    let Value::Array(parts) = value else {
        return Ok((value.clone(), Vec::new()));
    };
    let content = message_parts("tool result", parts)?;
    let images: Vec<MessageImage> = content
        .images
        .into_iter()
        .map(|(source, offset)| MessageImage::reference(source, offset))
        .collect();
    Ok((Value::String(content.text), images))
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

fn normalized_tool_name(value: &Value, kind: ToolKind) -> Result<String, ApiError> {
    match kind {
        ToolKind::LocalShell => Ok(value["name"].as_str().unwrap_or("local_shell").into()),
        ToolKind::WebSearch => Ok(value["name"].as_str().unwrap_or("web_search").into()),
        _ => Ok(field(value, "name")?.into()),
    }
}

pub(super) fn normalize_tools(
    values: &[Value],
    nested: bool,
) -> Result<Vec<NormalizedTool>, ApiError> {
    let mut tools = Vec::new();
    for value in values {
        append_normalized_tool(value, nested, None, &mut tools)?;
    }
    Ok(tools)
}

fn append_normalized_tool(
    value: &Value,
    nested: bool,
    namespace: Option<&str>,
    tools: &mut Vec<NormalizedTool>,
) -> Result<(), ApiError> {
    match value["type"].as_str() {
        Some("namespace") => {
            let namespace = field(value, "name")?;
            let nested_tools = value["tools"]
                .as_array()
                .ok_or_else(|| ApiError::invalid("Namespace tools must be an array"))?;
            for nested_tool in nested_tools {
                append_normalized_tool(nested_tool, false, Some(namespace), tools)?;
            }
            return Ok(());
        }
        Some("mcp") => {
            return Err(ApiError::invalid(
                "MCP tools are not supported by this gateway",
            ));
        }
        _ => {}
    }

    let kind = if namespace.is_some() && value["type"].is_null() {
        ToolKind::Function
    } else {
        tool_kind(value)?
    };
    let tool = match kind {
        ToolKind::Function if nested => &value["function"],
        ToolKind::Custom if nested => &value["custom"],
        _ => value,
    };
    tools.push(NormalizedTool {
        name: normalized_tool_name(tool, kind)?,
        namespace: namespace
            .map(str::to_owned)
            .or_else(|| value["namespace"].as_str().map(str::to_owned)),
        kind,
        description: tool["description"].as_str().unwrap_or_default().into(),
        parameters: tool["parameters"].clone(),
        format: tool.get("format").cloned(),
    });
    Ok(())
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
            if value["type"] == "allowed_tools" {
                let required = match value["mode"].as_str() {
                    Some("auto") => false,
                    Some("required") => true,
                    _ => return Err(ApiError::invalid("Invalid allowed_tools mode")),
                };
                let allowed = value["tools"]
                    .as_array()
                    .ok_or_else(|| ApiError::invalid("allowed_tools requires a tools array"))?;
                let mut allowed_tools = Vec::with_capacity(allowed.len());
                for entry in allowed {
                    append_allowed_tool(entry, None, tools, &mut allowed_tools)?;
                }
                return Ok(ToolChoiceSpec::Allowed {
                    tools: allowed_tools,
                    required,
                });
            }
            if value["type"] == "mcp" {
                return Err(ApiError::invalid(
                    "MCP tools are not supported by this gateway",
                ));
            }
            let kind = tool_kind(value)?;
            let name = if nested {
                field(&value[field(value, "type")?], "name")?
            } else {
                field(value, "name")?
            };
            let reference = ToolReference {
                kind,
                namespace: value["namespace"].as_str().map(str::to_owned),
                name: name.into(),
            };
            if !tools.iter().any(|tool| {
                tool.name == reference.name
                    && tool.kind == reference.kind
                    && tool.namespace == reference.namespace
            }) {
                return Err(ApiError::invalid("The requested tool is absent from tools"));
            }
            Ok(ToolChoiceSpec::Named(reference))
        }
        _ => Err(ApiError::invalid("Invalid tool_choice")),
    }
}

fn append_allowed_tool(
    value: &Value,
    namespace: Option<&str>,
    available: &[NormalizedTool],
    allowed: &mut Vec<ToolReference>,
) -> Result<(), ApiError> {
    match value["type"].as_str() {
        Some("namespace") => {
            let namespace = field(value, "name")?;
            let nested_tools = value["tools"]
                .as_array()
                .ok_or_else(|| ApiError::invalid("Namespace tools must be an array"))?;
            for nested_tool in nested_tools {
                append_allowed_tool(nested_tool, Some(namespace), available, allowed)?;
            }
            return Ok(());
        }
        Some("mcp") => {
            return Err(ApiError::invalid(
                "MCP tools are not supported by this gateway",
            ));
        }
        _ => {}
    }
    let kind = if namespace.is_some() && value["type"].is_null() {
        ToolKind::Function
    } else {
        tool_kind(value)?
    };
    let name = normalized_tool_name(value, kind)?;
    let namespace = namespace
        .map(str::to_owned)
        .or_else(|| value["namespace"].as_str().map(str::to_owned));
    let reference = ToolReference {
        kind,
        namespace,
        name,
    };
    if !available.iter().any(|tool| {
        tool.kind == reference.kind
            && tool.namespace == reference.namespace
            && tool.name == reference.name
    }) {
        return Err(ApiError::invalid("An allowed tool is absent from tools"));
    }
    if !allowed.contains(&reference) {
        allowed.push(reference);
    }
    Ok(())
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

pub(super) enum InputItem<M> {
    Message(M),
    Call(ToolCallItem),
    Output(ToolOutputItem),
}

pub(super) async fn dispatch(
    sessions: &SessionManager,
    mut request: NormalizedTurnRequest,
    input: Vec<InputItem<MessageContent<'_>>>,
    msg_api_version: MsgApiVersion,
) -> Result<TurnSubscription, ApiError> {
    if msg_api_version == MsgApiVersion::V3
        && input.iter().any(|item| match item {
            InputItem::Message(message) => !message.images.is_empty(),
            InputItem::Output(output) => !output.images.is_empty(),
            InputItem::Call(_) => false,
        })
    {
        return Err(ApiError::invalid(IMAGES_REQUIRE_V1));
    }
    let items: Vec<_> = input
        .into_iter()
        .map(|item| match item {
            InputItem::Message(message) => InputItem::Message(message.normalize()),
            InputItem::Call(call) => InputItem::Call(call),
            InputItem::Output(output) => InputItem::Output(output),
        })
        .collect();

    let outputs: Vec<_> = items
        .iter()
        .filter_map(|item| match item {
            InputItem::Output(output) => Some(output),
            _ => None,
        })
        .collect();
    let pending = sessions.pending_tool_calls(outputs.iter().map(|output| output.call_id.as_str()));
    // Hash the submitted messages and results before routing drops historical items.
    let idempotency_key = (!outputs.is_empty()).then(|| {
        let history = history_fingerprint(items.iter().filter_map(|item| match item {
            InputItem::Message(message) => Some(message),
            _ => None,
        }));
        ToolIdempotencyKey::new(
            outputs.iter().copied(),
            request.session_key.as_deref(),
            history,
        )
    });
    if pending.is_empty()
        && let Some(replayed) = idempotency_key
            .as_ref()
            .and_then(|key| sessions.lookup_idempotent_tool_outputs(key))
    {
        return Ok(replayed);
    }
    // A full transcript may contain results from already completed batches.
    let outputs_only = outputs.len() == items.len();
    let is_current = |output: &ToolOutputItem| {
        if pending.is_empty() {
            outputs_only
        } else {
            pending.contains(output.call_id.as_str())
        }
    };
    let first_current = items
        .iter()
        .position(|item| matches!(item, InputItem::Output(output) if is_current(output)));
    let mut call_names = HashMap::new();
    for (index, item) in items.into_iter().enumerate() {
        match item {
            InputItem::Output(output) if is_current(&output) => request.tool_outputs.push(output),
            InputItem::Message(message) => {
                // The actor filters replayed images when a transcript includes tool outputs.
                if first_current.is_none_or(|first| index > first) || !message.images.is_empty() {
                    request.messages.push(message);
                }
            }
            _ if first_current.is_some() => {}
            InputItem::Call(call) => {
                let name = call
                    .namespace
                    .as_deref()
                    .map(|namespace| format!("{namespace}.{}", call.name))
                    .unwrap_or_else(|| call.name.clone());
                request.messages.push(NormalizedMessage::new(
                    "assistant tool call",
                    format!("{name} ({}):\n{}", call.call_id, call.arguments),
                ));
                call_names.insert(call.call_id, name);
            }
            InputItem::Output(output) => {
                let name = call_names
                    .get(&output.call_id)
                    .map(String::as_str)
                    .unwrap_or("tool");
                let text = match output.output {
                    Value::String(text) => text,
                    value => value.to_string(),
                };
                let prefix = format!("{name} ({}):\n", output.call_id);
                let mut message = NormalizedMessage::new(
                    if output.is_error {
                        "tool error"
                    } else {
                        "tool result"
                    },
                    format!("{prefix}{text}"),
                );
                message.images = output.images;
                for image in &mut message.images {
                    image.text_offset = Some(
                        prefix.len() + image.text_offset.unwrap_or(text.len()).min(text.len()),
                    );
                }
                request.messages.push(message);
            }
        }
    }
    sessions
        .dispatch_turn_with_key(request, idempotency_key)
        .await
        .map_err(|error| match error {
            TurnDispatchError::Today(error) => error.into(),
            TurnDispatchError::InvalidImage(error) => ApiError::invalid(error.message()),
            TurnDispatchError::CompactionContextUnavailable => ApiError::invalid(
                "Compaction context is unavailable; resend the ordinary full conversation history",
            ),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_local_tpm_error_maps_to_actionable_bad_request() {
        let mut error = TodayHttpError::new(
            HttpErrorKind::Configuration,
            &format!("{LOCAL_TPM_LIMIT_EXCEEDED_PREFIX}: estimated 21 tokens > UPSTREAM_TPM 20"),
        );
        error.status = Some(StatusCode::BAD_REQUEST);

        let api_error = ApiError::from(error);
        let detail = api_error.detail();
        assert_eq!(detail["type"], "invalid_request_error");
        assert_eq!(detail["code"], "local_tpm_limit_exceeded");
        let message = detail["message"].as_str().unwrap();
        for guidance in [
            "[TGW-BUDGET-400]",
            "TODAY_GW_UPSTREAM_TPM",
            "TODAY_UPSTREAM_TPM",
            "/compact",
        ] {
            assert!(message.contains(guidance), "{message}");
        }
        let response = api_error.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!response.headers().contains_key(header::RETRY_AFTER));
    }

    #[test]
    fn rate_limit_errors_distinguish_local_tpm_from_upstream_429() {
        for (kind, source_message, code, marker) in [
            (
                HttpErrorKind::Unavailable,
                "local upstream TPM budget exhausted (conservative estimate)",
                "local_tpm_limit_exceeded",
                "[TGW-BUDGET-429]",
            ),
            (
                HttpErrorKind::HttpStatus,
                "send message v1 returned HTTP 429",
                "rate_limit_exceeded",
                "[TGW-UP-429]",
            ),
            (
                HttpErrorKind::Unavailable,
                "OTP send cooldown is active",
                "rate_limit_exceeded",
                "[TGW-UP-429]",
            ),
        ] {
            let mut error = TodayHttpError::new(kind, source_message);
            error.status = Some(StatusCode::TOO_MANY_REQUESTS);
            error.retry_after = Some(Duration::from_secs(17));

            let api_error = ApiError::from(error);
            let detail = api_error.detail();
            assert_eq!(detail["type"], "rate_limit_error");
            assert_eq!(detail["code"], code);
            assert!(detail["message"].as_str().unwrap().contains(marker));
            assert!(detail["message"].as_str().unwrap().contains("17 秒"));
            let response = api_error.into_response();
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(response.headers()[header::RETRY_AFTER], "17");
        }
    }

    #[tokio::test]
    async fn turn_bytes_over_24_mib_map_to_invalid_request_before_subscription() {
        use base64::{Engine, engine::general_purpose::STANDARD};

        use crate::{config::GatewayConfig, security::secret_store::StorageMode};

        let dir = tempfile::tempdir().unwrap();
        let sessions = SessionManager::open(
            GatewayConfig {
                data_dir: dir.path().to_path_buf(),
                ..GatewayConfig::default()
            },
            StorageMode::Plain,
        )
        .unwrap();
        let mut image = vec![0; 12 * 1024 * 1024 + 1];
        image[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
        let source = format!("data:image/png;base64,{}", STANDARD.encode(image));
        let image_message = || {
            let mut message = MessageContent::new("user", String::new());
            message.images.push((&source, 0));
            InputItem::Message(message)
        };

        // This much inline base64 exceeds the HTTP JSON body limit. Exercise dispatch directly.
        let Err(error) = dispatch(
            &sessions,
            NormalizedTurnRequest::default(),
            vec![
                InputItem::Message(MessageContent::new("assistant", "Previous turn".into())),
                image_message(),
                image_message(),
            ],
            MsgApiVersion::V1,
        )
        .await
        else {
            panic!("oversized turn returned a subscription");
        };
        let detail = error.detail();
        assert_eq!(detail["type"], "invalid_request_error");
        assert_eq!(detail["code"], "invalid_request");
        assert!(
            detail["message"]
                .as_str()
                .unwrap()
                .contains("Images in one turn may total at most 24 MiB")
        );
        assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
        sessions.shutdown().await;
    }

    #[test]
    fn account_and_session_failures_keep_actionable_codes_and_http_statuses() {
        let mut unauthorized = TodayHttpError::new(HttpErrorKind::HttpStatus, "upstream 401");
        unauthorized.status = Some(StatusCode::UNAUTHORIZED);
        let api_error = ApiError::from(unauthorized);
        assert_eq!(api_error.status, StatusCode::UNAUTHORIZED);
        assert_eq!(api_error.detail()["code"], "account_authentication_failed");
        assert!(
            api_error.detail()["message"]
                .as_str()
                .unwrap()
                .starts_with("[TGW-ACC-401]")
        );

        let mut forbidden = TodayHttpError::new(HttpErrorKind::HttpStatus, "upstream 403");
        forbidden.status = Some(StatusCode::FORBIDDEN);
        forbidden.enforcement = true;
        let api_error = ApiError::from(forbidden);
        assert_eq!(api_error.status, StatusCode::FORBIDDEN);
        assert_eq!(api_error.detail()["code"], "account_quarantined");
        assert!(
            api_error.detail()["message"]
                .as_str()
                .unwrap()
                .contains("不会切号重发")
        );

        let busy = TodayHttpError::new(
            HttpErrorKind::Unavailable,
            "Today session is busy or waiting for tool outputs",
        );
        let api_error = ApiError::from(busy);
        assert_eq!(api_error.status, StatusCode::CONFLICT);
        assert_eq!(api_error.detail()["code"], "session_busy");
        assert!(
            api_error.detail()["message"]
                .as_str()
                .unwrap()
                .starts_with("[TGW-SESSION-409]")
        );
    }
}

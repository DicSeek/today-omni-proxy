use std::collections::VecDeque;

use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response, sse::Event},
};
use chrono::Utc;
use futures_util::stream;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::bridge::{
    ActorTurnEvent, NormalizedTurnRequest, TokenUsage, ToolCallItem, ToolKind, ToolOutputItem,
    UsageSource, resolve_usage,
};

use super::{
    GatewayState,
    observability::{estimate_json_tokens, estimate_text_tokens, with_ignored_fields_header},
    protocol::{
        ApiError, InputItem, dispatch, field, history_arguments, message_content, normalize_tools,
        session_key, sse, tool_arguments, tool_choice, with_recovery,
    },
};

#[derive(Deserialize, Default)]
#[serde(default)]
pub(super) struct Request {
    model: String,
    messages: Vec<Value>,
    tools: Option<Vec<Value>>,
    tool_choice: Value,
    stream: bool,
    prompt_cache_key: Option<String>,
    reasoning: Option<Value>,
    reasoning_effort: Option<Value>,
    reasoning_summary: Option<Value>,
    service_tier: Option<Value>,
    parallel_tool_calls: Option<bool>,
    max_output_tokens: Option<Value>,
    max_tokens: Option<Value>,
    max_completion_tokens: Option<Value>,
    stream_options: Option<Value>,
}

pub(super) async fn handle(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Result<Json<Request>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = body?;
    let ignored_fields = state
        .observability
        .note_ignored_fields(&ignored_chat_fields(&body));
    match handle_request(state, headers, body).await {
        Ok(response) => Ok(with_ignored_fields_header(response, &ignored_fields)),
        Err(error) => Ok(with_ignored_fields_header(
            error.into_response(),
            &ignored_fields,
        )),
    }
}

async fn handle_request(
    state: GatewayState,
    headers: HeaderMap,
    body: Request,
) -> Result<Response, ApiError> {
    let tools_specified = body.tools.is_some();
    let tools = normalize_tools(body.tools.as_deref().unwrap_or(&[]), true)?;
    let tool_choice_specified = !body.tool_choice.is_null();
    let tool_choice = tool_choice(&body.tool_choice, &tools, true)?;
    if body.messages.is_empty() {
        return Err(ApiError::invalid("Chat messages are required"));
    }
    let estimated_tokens = body
        .messages
        .iter()
        .chain(body.tools.iter().flatten())
        .fold(estimate_text_tokens(&body.model), |sum, value| {
            sum.saturating_add(estimate_json_tokens(value))
        });
    let mut items = Vec::new();
    let mut instructions = Vec::new();
    for message in &body.messages {
        let role = field(message, "role")?;
        match role {
            "system" | "developer" => {
                instructions.push(message_content(role, &message["content"])?.text)
            }
            "user" | "assistant" => {
                let content = message_content(role, &message["content"])?;
                items.push(InputItem::Message(content));
                if role == "assistant"
                    && let Some(calls) = message["tool_calls"].as_array()
                {
                    for call in calls {
                        let function = &call["function"];
                        let arguments = function["arguments"]
                            .as_str()
                            .map(history_arguments)
                            .ok_or_else(|| {
                                ApiError::invalid("Invalid historical function arguments")
                            })?;
                        items.push(InputItem::Call(ToolCallItem {
                            call_id: field(call, "id")?.into(),
                            name: field(function, "name")?.into(),
                            namespace: call["namespace"].as_str().map(str::to_owned),
                            kind: ToolKind::Function,
                            arguments,
                        }));
                    }
                }
            }
            "tool" => items.push(InputItem::Output(ToolOutputItem {
                call_id: field(message, "tool_call_id")?.into(),
                output: message_content(role, &message["content"])?.text.into(),
                images: Vec::new(),
                is_error: message["is_error"].as_bool().unwrap_or_default(),
            })),
            _ => return Err(ApiError::invalid("Unsupported Chat message role")),
        }
    }
    let instructions_specified = !instructions.is_empty();
    let request = NormalizedTurnRequest {
        model: body.model,
        instructions: instructions.join("\n\n"),
        tools,
        tool_choice,
        session_key: session_key(body.prompt_cache_key, &headers),
        tools_specified,
        tool_choice_specified,
        instructions_specified,
        ..Default::default()
    };
    let mut observation =
        state
            .observability
            .begin("/v1/chat/completions", &request.model, estimated_tokens);
    let mut turn = match dispatch(
        &state.sessions,
        request,
        items,
        state.config.msg_api_version,
    )
    .await
    {
        Ok(turn) => turn,
        Err(error) => {
            let detail = error.detail();
            observation.finish(error.status.as_u16(), detail["code"].as_str(), "none");
            return Err(error);
        }
    };
    let projection = Projection {
        id: turn.response_id.replacen("resp_", "chatcmpl-", 1),
        model: turn.model.clone(),
        created: Utc::now().timestamp(),
        include_usage: body
            .stream_options
            .as_ref()
            .is_some_and(|options| options["include_usage"] == true),
        fallback_input_tokens: estimated_tokens.max(turn.estimated_input_tokens),
        emitted_text_tokens: 0,
        emitted_reasoning_tokens: 0,
        emitted_tool_tokens: 0,
        usage_source: None,
    };
    if body.stream {
        let mode = turn.recovery.borrow().mode;
        let initial = projection.chunk(json!({"role": "assistant"}), Value::Null);
        let frames = VecDeque::from([initial.to_string()]);
        let events = stream::unfold(
            (projection, turn, frames, false, observation),
            move |(mut projection, mut turn, mut frames, mut finished, mut observation)| async move {
                if frames.is_empty() && !finished {
                    match turn.events.recv().await {
                        Some(ActorTurnEvent::ReasoningDelta(delta)) => {
                            observation.first_byte();
                            projection.emitted_reasoning_tokens = projection
                                .emitted_reasoning_tokens
                                .saturating_add(estimate_text_tokens(&delta));
                            frames.push_back(
                                projection
                                    .chunk(json!({"reasoning_content": delta}), Value::Null)
                                    .to_string(),
                            );
                        }
                        Some(ActorTurnEvent::TextDelta(delta)) => {
                            observation.first_byte();
                            projection.emitted_text_tokens = projection
                                .emitted_text_tokens
                                .saturating_add(estimate_text_tokens(&delta));
                            frames.push_back(
                                projection
                                    .chunk(json!({"content": delta}), Value::Null)
                                    .to_string(),
                            );
                        }
                        Some(ActorTurnEvent::ToolCalls(calls)) => {
                            observation.first_byte();
                            for (index, call) in calls.iter().enumerate() {
                                projection.estimate_call(call);
                                let mut call = function_call(call);
                                call["index"] = json!(index);
                                frames.push_back(
                                    projection
                                        .chunk(json!({"tool_calls": [call]}), Value::Null)
                                        .to_string(),
                                );
                            }
                            frames.push_back(
                                projection.chunk(json!({}), json!("tool_calls")).to_string(),
                            );
                            let usage = projection.usage(TokenUsage::default());
                            observation.set_usage_source(projection.usage_source.unwrap());
                            observation.set_session_metrics(&turn.session_metrics.borrow());
                            let recovery = recovery_name(turn.recovery.borrow().mode);
                            observation.finish(StatusCode::OK.as_u16(), None, recovery);
                            if projection.include_usage {
                                frames.push_back(projection.usage_chunk(usage).to_string());
                            }
                            finished = true;
                        }
                        Some(ActorTurnEvent::Completed { usage, .. }) => {
                            observation.first_byte();
                            let usage = projection.usage(usage);
                            observation.set_usage_source(projection.usage_source.unwrap());
                            observation.set_session_metrics(&turn.session_metrics.borrow());
                            let recovery = recovery_name(turn.recovery.borrow().mode);
                            observation.finish(StatusCode::OK.as_u16(), None, recovery);
                            frames
                                .push_back(projection.chunk(json!({}), json!("stop")).to_string());
                            if projection.include_usage {
                                frames.push_back(projection.usage_chunk(usage).to_string());
                            }
                            finished = true;
                        }
                        Some(ActorTurnEvent::Error { .. }) | None => {
                            observation.set_session_metrics(&turn.session_metrics.borrow());
                            let recovery = recovery_name(turn.recovery.borrow().mode);
                            observation.finish(
                                StatusCode::BAD_GATEWAY.as_u16(),
                                Some("upstream_protocol_error"),
                                recovery,
                            );
                            frames.push_back(
                                json!({"error": ApiError::upstream().detail()}).to_string(),
                            );
                            finished = true;
                        }
                    }
                    if finished {
                        frames.push_back("[DONE]".into());
                    }
                }
                let frame = Event::default().data(frames.pop_front()?);
                Some((Ok(frame), (projection, turn, frames, finished, observation)))
            },
        );
        Ok(with_recovery(sse(events), mode))
    } else {
        let mut projection = projection;
        let mut text = String::new();
        let mut reasoning = String::new();
        let response = loop {
            match turn.events.recv().await {
                Some(ActorTurnEvent::ReasoningDelta(delta)) => {
                    observation.first_byte();
                    projection.emitted_reasoning_tokens = projection
                        .emitted_reasoning_tokens
                        .saturating_add(estimate_text_tokens(&delta));
                    reasoning.push_str(&delta)
                }
                Some(ActorTurnEvent::TextDelta(delta)) => {
                    observation.first_byte();
                    projection.emitted_text_tokens = projection
                        .emitted_text_tokens
                        .saturating_add(estimate_text_tokens(&delta));
                    text.push_str(&delta)
                }
                Some(ActorTurnEvent::ToolCalls(calls)) => {
                    observation.first_byte();
                    for call in &calls {
                        projection.estimate_call(call);
                    }
                    let usage = projection.usage(TokenUsage::default());
                    observation.set_usage_source(projection.usage_source.unwrap());
                    observation.set_session_metrics(&turn.session_metrics.borrow());
                    let recovery = recovery_name(turn.recovery.borrow().mode);
                    observation.finish(StatusCode::OK.as_u16(), None, recovery);
                    let calls = calls.iter().map(function_call).collect();
                    break Json(projection.completion(text, reasoning, calls, usage))
                        .into_response();
                }
                Some(ActorTurnEvent::Completed { usage, .. }) => {
                    observation.first_byte();
                    let usage = projection.usage(usage);
                    observation.set_usage_source(projection.usage_source.unwrap());
                    observation.set_session_metrics(&turn.session_metrics.borrow());
                    let recovery = recovery_name(turn.recovery.borrow().mode);
                    observation.finish(StatusCode::OK.as_u16(), None, recovery);
                    break Json(projection.completion(text, reasoning, Vec::new(), usage))
                        .into_response();
                }
                Some(ActorTurnEvent::Error { .. }) | None => {
                    observation.set_session_metrics(&turn.session_metrics.borrow());
                    let recovery = recovery_name(turn.recovery.borrow().mode);
                    observation.finish(
                        StatusCode::BAD_GATEWAY.as_u16(),
                        Some("upstream_protocol_error"),
                        recovery,
                    );
                    break ApiError::upstream().into_response();
                }
            }
        };
        let mut response = response;
        if let Some(source) = projection.usage_source {
            response.headers_mut().insert(
                "x-today-usage-source",
                source.as_str().parse().expect("static usage source header"),
            );
        }
        let mode = turn.recovery.borrow().mode;
        Ok(with_recovery(response, mode))
    }
}

fn ignored_chat_fields(body: &Request) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if let Some(reasoning) = body.reasoning.as_ref() {
        for (key, name) in [
            ("effort", "reasoning.effort"),
            ("summary", "reasoning.summary"),
        ] {
            if reasoning.get(key).is_some_and(|value| !value.is_null()) {
                fields.push(name);
            }
        }
    }
    if body
        .reasoning_effort
        .as_ref()
        .is_some_and(|value| !value.is_null())
    {
        fields.push("reasoning_effort");
    }
    if body
        .reasoning_summary
        .as_ref()
        .is_some_and(|value| !value.is_null())
    {
        fields.push("reasoning_summary");
    }
    if body
        .service_tier
        .as_ref()
        .is_some_and(|value| !value.is_null())
    {
        fields.push("service_tier");
    }
    if body.parallel_tool_calls == Some(false) {
        fields.push("parallel_tool_calls=false");
    }
    if body
        .max_output_tokens
        .as_ref()
        .is_some_and(|value| !value.is_null())
    {
        fields.push("max_output_tokens");
    }
    if body
        .max_tokens
        .as_ref()
        .is_some_and(|value| !value.is_null())
    {
        fields.push("max_tokens");
    }
    if body
        .max_completion_tokens
        .as_ref()
        .is_some_and(|value| !value.is_null())
    {
        fields.push("max_completion_tokens");
    }
    fields
}

fn recovery_name(mode: crate::bridge::RecoveryMode) -> &'static str {
    match mode {
        crate::bridge::RecoveryMode::None => "none",
        crate::bridge::RecoveryMode::L1Backfill => "l1_backfill",
        crate::bridge::RecoveryMode::Rebuilt => "rebuilt",
    }
}

fn function_call(call: &ToolCallItem) -> Value {
    let mut value = json!({
        "id": call.call_id, "type": "function",
        "function": {"name": call.name, "arguments": tool_arguments(call)}
    });
    if let Some(namespace) = &call.namespace {
        value["namespace"] = json!(namespace);
    }
    value
}

struct Projection {
    id: String,
    model: String,
    created: i64,
    include_usage: bool,
    fallback_input_tokens: u64,
    emitted_text_tokens: u64,
    emitted_reasoning_tokens: u64,
    emitted_tool_tokens: u64,
    usage_source: Option<UsageSource>,
}

impl Projection {
    fn estimate_call(&mut self, call: &ToolCallItem) {
        self.emitted_tool_tokens = self.emitted_tool_tokens.saturating_add(
            estimate_text_tokens(&call.name)
                .saturating_add(estimate_text_tokens(&tool_arguments(call))),
        );
    }

    fn usage(&mut self, upstream: TokenUsage) -> TokenUsage {
        let output = self
            .emitted_text_tokens
            .saturating_add(self.emitted_reasoning_tokens)
            .saturating_add(self.emitted_tool_tokens);
        let (usage, source) = resolve_usage(
            upstream,
            self.fallback_input_tokens,
            output,
            self.emitted_reasoning_tokens,
        );
        self.usage_source = Some(source);
        usage
    }

    fn usage_chunk(&self, usage: TokenUsage) -> Value {
        json!({
            "id": self.id, "object": "chat.completion.chunk", "created": self.created,
            "model": self.model, "choices": [], "usage": chat_usage(usage)
        })
    }

    fn chunk(&self, delta: Value, finish: Value) -> Value {
        let mut chunk = json!({
            "id": self.id, "object": "chat.completion.chunk", "created": self.created, "model": self.model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]
        });
        if self.include_usage {
            chunk["usage"] = Value::Null;
        }
        chunk
    }

    fn completion(
        &self,
        text: String,
        reasoning: String,
        calls: Vec<Value>,
        usage: TokenUsage,
    ) -> Value {
        let mut message =
            json!({"role": "assistant", "content": (!text.is_empty()).then_some(text)});
        if !reasoning.is_empty() {
            message["reasoning_content"] = json!(reasoning);
        }
        let finish = if calls.is_empty() {
            "stop"
        } else {
            message["tool_calls"] = json!(calls);
            "tool_calls"
        };
        json!({
            "id": self.id, "object": "chat.completion", "created": self.created, "model": self.model,
            "choices": [{"index": 0, "message": message, "finish_reason": finish}],
            "usage": chat_usage(usage)
        })
    }
}

fn chat_usage(usage: TokenUsage) -> Value {
    json!({
        "prompt_tokens": usage.input_tokens,
        "completion_tokens": usage.output_tokens,
        "total_tokens": usage.total_tokens,
        "prompt_tokens_details": {"cached_tokens": usage.cached_input_tokens},
        "completion_tokens_details": {"reasoning_tokens": usage.reasoning_tokens}
    })
}

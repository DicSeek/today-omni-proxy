use std::collections::VecDeque;

use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::HeaderMap,
    response::{IntoResponse, Response, sse::Event},
};
use chrono::Utc;
use futures_util::stream;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::bridge::{
    ActorTurnEvent, NormalizedTurnRequest, TokenUsage, ToolCallItem, ToolKind, ToolOutputItem,
};

use super::{
    GatewayState,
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
}

pub(super) async fn handle(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Result<Json<Request>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = body?;
    let tools_specified = body.tools.is_some();
    let tools = normalize_tools(body.tools.as_deref().unwrap_or(&[]), true)?;
    let tool_choice_specified = !body.tool_choice.is_null();
    let tool_choice = tool_choice(&body.tool_choice, &tools, true)?;
    if body.messages.is_empty() {
        return Err(ApiError::invalid("Chat messages are required"));
    }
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
    let mut turn = dispatch(
        &state.sessions,
        request,
        items,
        state.config.msg_api_version,
    )
    .await?;
    let projection = Projection {
        id: turn.response_id.replacen("resp_", "chatcmpl-", 1),
        model: turn.model.clone(),
        created: Utc::now().timestamp(),
    };
    if body.stream {
        let mode = turn.recovery.borrow().mode;
        let initial = projection.chunk(json!({"role": "assistant"}), Value::Null);
        let frames = VecDeque::from([initial.to_string()]);
        let events = stream::unfold(
            (projection, turn, frames, false),
            |(projection, mut turn, mut frames, mut finished)| async move {
                if frames.is_empty() && !finished {
                    match turn.events.recv().await {
                        Some(ActorTurnEvent::ReasoningDelta(delta)) => {
                            frames.push_back(
                                projection
                                    .chunk(json!({"reasoning_content": delta}), Value::Null)
                                    .to_string(),
                            );
                        }
                        Some(ActorTurnEvent::TextDelta(delta)) => {
                            frames.push_back(
                                projection
                                    .chunk(json!({"content": delta}), Value::Null)
                                    .to_string(),
                            );
                        }
                        Some(ActorTurnEvent::ToolCalls(calls)) => {
                            for (index, call) in calls.iter().enumerate() {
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
                            finished = true;
                        }
                        Some(ActorTurnEvent::Completed { .. }) => {
                            frames
                                .push_back(projection.chunk(json!({}), json!("stop")).to_string());
                            finished = true;
                        }
                        Some(ActorTurnEvent::Error { .. }) | None => {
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
                Some((Ok(frame), (projection, turn, frames, finished)))
            },
        );
        Ok(with_recovery(sse(events), mode))
    } else {
        let mut text = String::new();
        let mut reasoning = String::new();
        let response = loop {
            match turn.events.recv().await {
                Some(ActorTurnEvent::ReasoningDelta(delta)) => reasoning.push_str(&delta),
                Some(ActorTurnEvent::TextDelta(delta)) => text.push_str(&delta),
                Some(ActorTurnEvent::ToolCalls(calls)) => {
                    let calls = calls.iter().map(function_call).collect();
                    break Json(projection.completion(
                        text,
                        reasoning,
                        calls,
                        TokenUsage::default(),
                    ))
                    .into_response();
                }
                Some(ActorTurnEvent::Completed { usage, .. }) => {
                    break Json(projection.completion(text, reasoning, Vec::new(), usage))
                        .into_response();
                }
                Some(ActorTurnEvent::Error { .. }) | None => {
                    break ApiError::upstream().into_response();
                }
            }
        };
        let mode = turn.recovery.borrow().mode;
        Ok(with_recovery(response, mode))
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
}

impl Projection {
    fn chunk(&self, delta: Value, finish: Value) -> Value {
        json!({
            "id": self.id, "object": "chat.completion.chunk", "created": self.created, "model": self.model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]
        })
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
            "usage": {
                "prompt_tokens": usage.input_tokens,
                "completion_tokens": usage.output_tokens,
                "total_tokens": usage.total_tokens,
                "prompt_tokens_details": {"cached_tokens": usage.cached_input_tokens},
                "completion_tokens_details": {"reasoning_tokens": usage.reasoning_tokens}
            }
        })
    }
}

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
use sha2::{Digest, Sha256};

use crate::{
    bridge::{
        ActorTurnEvent, NormalizedTurnRequest, TokenUsage, ToolCallItem, ToolKind, ToolOutputItem,
    },
    today::session_actor::TurnSubscription,
};

use super::{
    GatewayState,
    protocol::{
        ApiError, InputItem, MessageContent, UNSUPPORTED_CONTENT, dispatch, field,
        history_arguments, message_content, message_parts, normalize_tools, session_key, sse,
        tool_choice, tool_output_content, with_recovery,
    },
};

#[derive(Deserialize, Default)]
#[serde(default)]
pub(super) struct Request {
    model: String,
    instructions: Option<String>,
    input: Value,
    tools: Option<Vec<Value>>,
    tool_choice: Value,
    stream: bool,
    previous_response_id: Option<String>,
    prompt_cache_key: Option<String>,
}

pub(super) async fn handle(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Result<Json<Request>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(body) = body?;
    let tools_specified = body.tools.is_some();
    let tools = normalize_tools(body.tools.as_deref().unwrap_or(&[]), false)?;
    let tool_choice_specified = !body.tool_choice.is_null();
    let tool_choice = tool_choice(&body.tool_choice, &tools, false)?;
    let ParsedInput {
        items,
        has_compaction,
    } = input_items(&body.input)?;
    if items.is_empty() && body.previous_response_id.is_none() && !has_compaction {
        return Err(ApiError::invalid("Responses input is required"));
    }
    let instructions_specified = body.instructions.is_some();
    let request = NormalizedTurnRequest {
        model: body.model,
        instructions: body.instructions.unwrap_or_default(),
        tools,
        tool_choice,
        previous_response_id: body.previous_response_id,
        session_key: session_key(body.prompt_cache_key, &headers),
        tools_specified,
        tool_choice_specified,
        instructions_specified,
        has_compaction,
        ..Default::default()
    };
    let mut turn = dispatch(
        &state.sessions,
        request,
        items,
        state.config.msg_api_version,
    )
    .await?;
    let projection = Projection::new(&turn);
    if body.stream {
        let mode = turn.recovery.borrow().mode;
        let events = stream::unfold(
            (projection, turn),
            |(mut projection, mut turn)| async move {
                let event = projection.next(&mut turn).await?;
                let name = event["type"].as_str().expect("Responses event type");
                let frame = Event::default().event(name).data(event.to_string());
                Some((Ok(frame), (projection, turn)))
            },
        );
        Ok(with_recovery(sse(events), mode))
    } else {
        let mut projection = projection;
        while let Some(event) = projection.next(&mut turn).await {
            if let Some(status) = match event["type"].as_str() {
                Some("response.completed") => Some(StatusCode::OK),
                Some("response.failed") => Some(StatusCode::BAD_GATEWAY),
                _ => None,
            } {
                let mode = turn.recovery.borrow().mode;
                return Ok(with_recovery(
                    (status, Json(event["response"].clone())).into_response(),
                    mode,
                ));
            }
        }
        Err(ApiError::upstream())
    }
}

struct ParsedInput<'a> {
    items: Vec<InputItem<MessageContent<'a>>>,
    has_compaction: bool,
}

fn input_items(input: &Value) -> Result<ParsedInput<'_>, ApiError> {
    match input {
        Value::String(text) => Ok(ParsedInput {
            items: vec![InputItem::Message(MessageContent::new(
                "user",
                text.clone(),
            ))],
            has_compaction: false,
        }),
        Value::Null => Ok(ParsedInput {
            items: Vec::new(),
            has_compaction: false,
        }),
        Value::Array(items) => {
            let mut parsed = Vec::new();
            let mut has_compaction = false;
            for item in items {
                let kind = item["type"].as_str().unwrap_or("message");
                match kind {
                    "message" => {
                        let role = field(item, "role")?;
                        if !matches!(role, "user" | "assistant" | "system" | "developer") {
                            return Err(ApiError::invalid("Unsupported Responses message role"));
                        }
                        parsed.push(InputItem::Message(message_content(role, &item["content"])?));
                    }
                    "agent_message" => {
                        let mut content = message_content("user", &item["content"])?;
                        if !content.text.is_empty() {
                            let label = |key: &str| item[key].as_str().unwrap_or_default().trim();
                            let prefix = match (label("author"), label("recipient")) {
                                ("", "") => None,
                                (author, "") => Some(format!("[agent_message from {author}]\n")),
                                ("", recipient) => {
                                    Some(format!("[agent_message to {recipient}]\n"))
                                }
                                (author, recipient) => {
                                    Some(format!("[agent_message from {author} to {recipient}]\n"))
                                }
                            };
                            if let Some(prefix) = prefix {
                                content.prepend_text(&prefix);
                            }
                        }
                        parsed.push(InputItem::Message(content));
                    }
                    "input_image" | "image_url" | "input_text" | "output_text" | "text" => {
                        parsed.push(InputItem::Message(message_parts(
                            "user",
                            std::slice::from_ref(item),
                        )?));
                    }
                    "function_call" | "custom_tool_call" => {
                        let custom = kind == "custom_tool_call";
                        let arguments = if custom {
                            item["input"].as_str().map(Value::from)
                        } else {
                            item["arguments"].as_str().map(history_arguments)
                        }
                        .ok_or_else(|| ApiError::invalid("Invalid historical tool call input"))?;
                        parsed.push(InputItem::Call(ToolCallItem {
                            call_id: field(item, "call_id")?.into(),
                            name: field(item, "name")?.into(),
                            namespace: item["namespace"].as_str().map(str::to_owned),
                            kind: if custom {
                                ToolKind::Custom
                            } else {
                                ToolKind::Function
                            },
                            arguments,
                        }));
                    }
                    "local_shell_call" => parsed.push(InputItem::Call(ToolCallItem {
                        call_id: field(item, "call_id")?.into(),
                        name: item["name"].as_str().unwrap_or("local_shell").into(),
                        namespace: None,
                        kind: ToolKind::LocalShell,
                        arguments: item.get("action").cloned().unwrap_or(Value::Null),
                    })),
                    "function_call_output"
                    | "custom_tool_call_output"
                    | "local_shell_call_output" => {
                        let output = item
                            .get("output")
                            .ok_or_else(|| ApiError::invalid("Tool output is required"))?;
                        let (output, images) = tool_output_content(output)?;
                        parsed.push(InputItem::Output(ToolOutputItem {
                            call_id: field(item, "call_id")?.into(),
                            output,
                            images,
                            is_error: item["is_error"].as_bool().unwrap_or_default(),
                        }));
                    }
                    "reasoning" | "tool_search_call" | "tool_search_output" | "web_search_call" => {
                    }
                    "compaction" => has_compaction = true,
                    _ => return Err(ApiError::invalid(UNSUPPORTED_CONTENT)),
                }
            }
            Ok(ParsedInput {
                items: parsed,
                has_compaction,
            })
        }
        _ => Err(ApiError::invalid(
            "Responses input must be text or an array",
        )),
    }
}

#[derive(Clone, Copy, PartialEq)]
enum TextKind {
    Reasoning,
    Message,
}

struct TextItem {
    id: String,
    kind: TextKind,
    text: String,
}

impl TextItem {
    fn part(&self) -> Value {
        match self.kind {
            TextKind::Reasoning => json!({"type": "summary_text", "text": self.text}),
            TextKind::Message => {
                json!({"type": "output_text", "text": self.text, "annotations": [], "logprobs": []})
            }
        }
    }

    fn item(&self, done: bool) -> Value {
        let status = if done { "completed" } else { "in_progress" };
        let parts = if done { vec![self.part()] } else { Vec::new() };
        match self.kind {
            TextKind::Reasoning => json!({"id": self.id, "type": "reasoning", "summary": parts}),
            TextKind::Message => {
                json!({"id": self.id, "type": "message", "role": "assistant", "status": status, "content": parts})
            }
        }
    }

    fn event(
        &self,
        index: usize,
        reasoning_name: &'static str,
        message_name: &'static str,
    ) -> (&'static str, Value) {
        match self.kind {
            TextKind::Reasoning => (
                reasoning_name,
                json!({"item_id": self.id, "output_index": index, "summary_index": 0}),
            ),
            TextKind::Message => (
                message_name,
                json!({"item_id": self.id, "output_index": index, "content_index": 0}),
            ),
        }
    }
}

struct Projection {
    id: String,
    model: String,
    created: i64,
    sequence: u64,
    events: VecDeque<Value>,
    output: Vec<Value>,
    text: Option<TextItem>,
    finished: bool,
}

impl Projection {
    fn new(turn: &TurnSubscription) -> Self {
        let mut projection = Self {
            id: turn.response_id.clone(),
            model: turn.model.clone(),
            created: Utc::now().timestamp(),
            sequence: 0,
            events: VecDeque::new(),
            output: Vec::new(),
            text: None,
            finished: false,
        };
        let response = projection.response("in_progress", Value::Null, Value::Null);
        projection.emit("response.created", json!({"response": response}));
        projection.emit("response.in_progress", json!({"response": response}));
        projection
    }

    async fn next(&mut self, turn: &mut TurnSubscription) -> Option<Value> {
        while self.events.is_empty() && !self.finished {
            match turn.events.recv().await {
                Some(ActorTurnEvent::ReasoningDelta(delta)) => {
                    self.delta(TextKind::Reasoning, &delta)
                }
                Some(ActorTurnEvent::TextDelta(delta)) => self.delta(TextKind::Message, &delta),
                Some(ActorTurnEvent::ToolCalls(calls)) => {
                    self.finish_text();
                    for call in calls {
                        self.tool_call(call);
                    }
                    self.complete(TokenUsage::default());
                }
                Some(ActorTurnEvent::Completed { usage, .. }) => self.complete(usage),
                Some(ActorTurnEvent::Error { .. }) | None => {
                    self.finish_text();
                    let response =
                        self.response("failed", Value::Null, ApiError::upstream().detail());
                    self.emit("response.failed", json!({"response": response}));
                    self.finished = true;
                }
            }
        }
        self.events.pop_front()
    }

    fn emit(&mut self, name: &'static str, mut event: Value) {
        event["type"] = json!(name);
        event["sequence_number"] = json!(self.sequence);
        self.sequence += 1;
        self.events.push_back(event);
    }

    fn response(&self, status: &str, usage: Value, error: Value) -> Value {
        json!({
            "id": self.id, "object": "response", "created_at": self.created, "status": status,
            "model": &self.model, "output": &self.output,
            "parallel_tool_calls": true, "usage": usage, "error": error, "incomplete_details": null
        })
    }

    fn delta(&mut self, kind: TextKind, delta: &str) {
        let index = if self.text.as_ref().is_some_and(|item| item.kind == kind) {
            self.output.len()
        } else {
            self.finish_text();
            let index = self.output.len();
            let prefix = if kind == TextKind::Reasoning {
                "rs"
            } else {
                "msg"
            };
            let item = TextItem {
                id: deterministic_item_id(prefix, &self.id, index, ""),
                kind,
                text: String::new(),
            };
            self.emit(
                "response.output_item.added",
                json!({"output_index": index, "item": item.item(false)}),
            );
            let (name, mut event) = item.event(
                index,
                "response.reasoning_summary_part.added",
                "response.content_part.added",
            );
            event["part"] = item.part();
            self.emit(name, event);
            self.text = Some(item);
            index
        };
        let item = self.text.as_mut().expect("text item opened");
        item.text.push_str(delta);
        let (name, mut event) = item.event(
            index,
            "response.reasoning_summary_text.delta",
            "response.output_text.delta",
        );
        event["delta"] = json!(delta);
        if kind == TextKind::Message {
            event["logprobs"] = json!([]);
        }
        self.emit(name, event);
    }

    fn finish_text(&mut self) {
        if let Some(item) = self.text.take() {
            let index = self.output.len();
            let (name, mut event) = item.event(
                index,
                "response.reasoning_summary_text.done",
                "response.output_text.done",
            );
            event["text"] = json!(item.text);
            if item.kind == TextKind::Message {
                event["logprobs"] = json!([]);
            }
            self.emit(name, event);
            let (name, mut event) = item.event(
                index,
                "response.reasoning_summary_part.done",
                "response.content_part.done",
            );
            event["part"] = item.part();
            self.emit(name, event);
            self.finish_item(item.item(true));
        }
    }

    fn tool_call(&mut self, call: ToolCallItem) {
        let custom = call.kind == ToolKind::Custom;
        let (prefix, kind, field, delta_name, done_name, input) = if custom {
            (
                "ctc",
                "custom_tool_call",
                "input",
                "response.custom_tool_call_input.delta",
                "response.custom_tool_call_input.done",
                call.arguments
                    .as_str()
                    .expect("custom tool argument is a string")
                    .to_owned(),
            )
        } else {
            (
                "fc",
                "function_call",
                "arguments",
                "response.function_call_arguments.delta",
                "response.function_call_arguments.done",
                call.arguments.to_string(),
            )
        };
        let index = self.output.len();
        let id = deterministic_item_id(prefix, &self.id, index, &call.call_id);
        let mut item = json!({"id": id, "type": kind, "name": call.name, "call_id": call.call_id, "status": "in_progress", (field): ""});
        if let Some(namespace) = &call.namespace {
            item["namespace"] = json!(namespace);
        }
        self.emit(
            "response.output_item.added",
            json!({"output_index": index, "item": item}),
        );
        self.emit(
            delta_name,
            json!({"item_id": id, "output_index": index, "delta": input}),
        );
        let mut done = json!({"item_id": id, "output_index": index, (field): input});
        if !custom {
            done["name"] = json!(call.name);
        }
        if let Some(namespace) = &call.namespace {
            done["namespace"] = json!(namespace);
        }
        self.emit(done_name, done);
        item[field] = json!(input);
        item["status"] = json!("completed");
        self.finish_item(item);
    }

    fn finish_item(&mut self, item: Value) {
        self.emit(
            "response.output_item.done",
            json!({"output_index": self.output.len(), "item": item}),
        );
        self.output.push(item);
    }

    fn complete(&mut self, usage: TokenUsage) {
        self.finish_text();
        let response = self.response(
            "completed",
            json!({
                "input_tokens": usage.input_tokens,
                "input_tokens_details": {"cached_tokens": usage.cached_input_tokens},
                "output_tokens": usage.output_tokens,
                "output_tokens_details": {"reasoning_tokens": usage.reasoning_tokens},
                "total_tokens": usage.total_tokens
            }),
            Value::Null,
        );
        self.emit("response.completed", json!({"response": response}));
        self.finished = true;
    }
}

fn deterministic_item_id(prefix: &str, response_id: &str, index: usize, extra: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(response_id.as_bytes());
    hasher.update(b":");
    hasher.update(index.to_le_bytes());
    hasher.update(b":");
    hasher.update(extra.as_bytes());
    let digest = hasher.finalize();
    format!("{prefix}_{}", hex::encode(&digest[..16]))
}

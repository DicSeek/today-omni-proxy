use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::Instant,
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

use crate::{
    bridge::TokenUsage,
    config::{GatewayConfig, ResultDataMode},
    security::redact::redact_text,
};

use super::{
    constants,
    http_client::{HttpErrorKind, TodayHttpClient, TodayHttpError, WsTicket, string_from},
};

const MAX_WS_FRAME_BYTES: usize = 4 * 1024 * 1024;

pub struct InvocationRequest {
    pub origin_id: String,
    pub seq: Option<u64>,
    pub invocation_id: String,
    pub capability_id: String,
    pub conversation_id: Option<String>,
    pub client_message_id: Option<String>,
    pub run_id: Option<String>,
    pub args: Value,
}

#[derive(Clone, Default)]
pub struct EventScope {
    pub conversation_id: Option<String>,
    pub client_message_id: Option<String>,
    pub origin_client_message_ids: Vec<String>,
    pub run_id: Option<String>,
}

impl EventScope {
    pub fn from_value(value: &Value) -> Self {
        let role = string_from(value, &["role", "authorRole"])
            .or_else(|| string_from(&value["author"], &["role", "type"]));
        let is_assistant = matches!(
            role.as_deref(),
            Some("assistant" | "agent" | "model" | "ai")
        );
        let client_id_keys: &[&str] = if is_assistant {
            &[
                "originClientMessageId",
                "inReplyToClientMessageId",
                "requestClientMessageId",
            ]
        } else {
            &[
                "originClientMessageId",
                "inReplyToClientMessageId",
                "requestClientMessageId",
                "clientMessageId",
            ]
        };
        let origin_client_message_ids = value
            .get("originClientMessageIds")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        Self {
            conversation_id: string_from(value, &["conversationId", "threadId"])
                .or_else(|| string_from(&value["conversation"], &["id"])),
            client_message_id: string_from(value, client_id_keys),
            origin_client_message_ids,
            run_id: string_from(value, &["runId"]).or_else(|| string_from(&value["run"], &["id"])),
        }
    }

    pub fn matches_client_message(&self, expected: &str) -> bool {
        if !self.origin_client_message_ids.is_empty() {
            self.origin_client_message_ids
                .iter()
                .any(|id| id == expected)
        } else {
            self.client_message_id
                .as_deref()
                .is_none_or(|id| id == expected)
        }
    }

    fn fill(&mut self, other: Self) {
        self.conversation_id = self.conversation_id.take().or(other.conversation_id);
        self.client_message_id = self.client_message_id.take().or(other.client_message_id);
        if self.origin_client_message_ids.is_empty() {
            self.origin_client_message_ids = other.origin_client_message_ids;
        } else {
            for id in other.origin_client_message_ids {
                if !self.origin_client_message_ids.contains(&id) {
                    self.origin_client_message_ids.push(id);
                }
            }
        }
        self.run_id = self.run_id.take().or(other.run_id);
    }
}

#[derive(Default)]
pub struct MessageUpdate {
    pub event_id: Option<String>,
    pub message_id: Option<String>,
    pub scope: EventScope,
    pub text: Option<String>,
    pub reasoning: Option<String>,
    pub text_delta: Option<String>,
    pub reasoning_delta: Option<String>,
    pub is_done: bool,
    pub usage: Option<TokenUsage>,
}

impl MessageUpdate {
    pub fn from_value(value: &Value) -> Self {
        let message = value.get("message").unwrap_or(value);
        let role = string_from(message, &["role", "authorRole"])
            .or_else(|| string_from(&message["author"], &["role", "type"]));
        let mut scope = EventScope::from_value(value);
        if value.get("message").is_some() {
            let mut inner = EventScope::from_value(message);
            if role.as_deref() != Some("user") {
                inner.client_message_id = string_from(
                    message,
                    &[
                        "originClientMessageId",
                        "inReplyToClientMessageId",
                        "requestClientMessageId",
                    ],
                );
            }
            scope.fill(inner);
        }
        let mut update = Self {
            message_id: string_from(message, &["messageId", "id"])
                .or_else(|| string_from(value, &["messageId"])),
            scope,
            ..Self::default()
        };
        if role
            .as_deref()
            .is_some_and(|role| !matches!(role, "assistant" | "agent" | "model" | "ai"))
        {
            return update;
        }
        let is_final = |obj: &Value| {
            obj.get("isFinal").and_then(Value::as_bool) == Some(true)
                || matches!(
                    obj.get("state").and_then(Value::as_str),
                    Some("completed" | "interrupted")
                )
                || matches!(
                    obj.get("status").and_then(Value::as_str),
                    Some("completed" | "interrupted")
                )
        };
        update.is_done = is_final(message) || is_final(value);
        update.usage = value
            .get("usage")
            .or_else(|| message.get("usage"))
            .filter(|usage| usage.is_object())
            .map(parse_usage);
        let body = message.get("body").unwrap_or(message);
        update.text = string_from(body, &["text", "content", "answer"]);
        update.reasoning = string_from(body, &["reasoning", "thinking", "reasoningText"]);
        let legacy_messages = if value.get("message").is_none() {
            value.get("messages").and_then(Value::as_array)
        } else {
            None
        };
        if let Some(parts) = body["parts"]
            .as_array()
            .or_else(|| body["content"].as_array())
            .or(legacy_messages)
        {
            let mut text_buf = String::new();
            let mut reasoning = String::new();
            for part in parts {
                if let Some(content_obj) = part.get("content").filter(|c| c.is_object()) {
                    let content = extract_content_text(content_obj);
                    if let Some(content) = content {
                        let is_thinking = content_obj.get("presentation").and_then(Value::as_str)
                            == Some("thinking")
                            || matches!(
                                part["type"].as_str(),
                                Some("reasoning" | "thinking" | "reasoning_text")
                            );
                        if is_thinking {
                            reasoning.push_str(&content);
                        } else {
                            let allowed_type = part
                                .get("messageType")
                                .and_then(Value::as_str)
                                .is_none_or(|mt| matches!(mt, "turn" | "text" | "markdown"));
                            if allowed_type {
                                text_buf.push_str(&content);
                            }
                        }
                        continue;
                    }
                }
                if let Some(content) =
                    string_from(part, &["text", "content", "value", "thinking", "reasoning"])
                {
                    match part["type"].as_str() {
                        Some("text" | "output_text" | "answer") => text_buf.push_str(&content),
                        Some("reasoning" | "thinking" | "reasoning_text") => {
                            reasoning.push_str(&content)
                        }
                        _ => {}
                    }
                }
            }
            if update.text.is_none() && !text_buf.is_empty() {
                update.text = Some(text_buf);
            }
            if update.reasoning.is_none() && !reasoning.is_empty() {
                update.reasoning = Some(reasoning);
            }
        }
        update.text_delta = string_from(value, &["textDelta", "contentDelta"])
            .or_else(|| string_from(&value["delta"], &["text", "content"]));
        update.reasoning_delta = string_from(value, &["reasoningDelta", "thinkingDelta"])
            .or_else(|| string_from(&value["delta"], &["thinking", "reasoning"]));
        update
    }

    pub fn has_content(&self) -> bool {
        self.text.is_some()
            || self.reasoning.is_some()
            || self.text_delta.is_some()
            || self.reasoning_delta.is_some()
    }
}

pub enum WsEvent {
    Message(MessageUpdate),
    Presentation(EventScope),
    Completed {
        scope: EventScope,
        usage: TokenUsage,
    },
    Failed {
        scope: EventScope,
        message: String,
    },
    Invocation(InvocationRequest),
    InvocationCancel(String),
}

pub fn parse_ws_event(frame: &Value) -> Option<WsEvent> {
    match frame["type"].as_str()? {
        "invocation.request" => {
            let data = frame
                .get("payload")
                .or_else(|| frame.get("data"))
                .unwrap_or(frame);
            let field =
                |keys: &[&str]| string_from(data, keys).or_else(|| string_from(frame, keys));
            let invocation_id = field(&["invocationId"])?;
            let origin_id = string_from(frame, &["id", "originId"])
                .or_else(|| field(&["originId", "id"]))
                .unwrap_or_else(|| invocation_id.clone());
            Some(WsEvent::Invocation(InvocationRequest {
                origin_id,
                seq: frame.get("seq").and_then(Value::as_u64),
                invocation_id,
                capability_id: field(&["capabilityId"])?,
                conversation_id: field(&["conversationId"]),
                client_message_id: field(&[
                    "originClientMessageId",
                    "requestClientMessageId",
                    "clientMessageId",
                ]),
                run_id: field(&["runId"]),
                args: data
                    .get("args")
                    .or_else(|| frame.get("args"))
                    .cloned()
                    .unwrap_or(Value::Null),
            }))
        }
        "invocation.cancel" => {
            let data = frame
                .get("payload")
                .or_else(|| frame.get("data"))
                .unwrap_or(frame);
            Some(WsEvent::InvocationCancel(
                string_from(data, &["invocationId"])
                    .or_else(|| string_from(frame, &["invocationId"]))?,
            ))
        }
        "event.push" => {
            let envelope = frame
                .get("event")
                .or_else(|| frame.get("payload"))
                .or_else(|| frame.get("data"))
                .unwrap_or(frame);
            let event = envelope
                .get("event")
                .filter(|event| event.is_object())
                .unwrap_or(envelope);
            let kind = event
                .as_str()
                .or_else(|| {
                    event
                        .get("type")
                        .and_then(Value::as_str)
                        .filter(|kind| *kind != "event.push")
                })
                .or_else(|| {
                    ["eventType", "eventName", "name"]
                        .iter()
                        .find_map(|key| event[key].as_str())
                })
                .or_else(|| envelope.get("event").and_then(Value::as_str))
                .or_else(|| {
                    ["eventType", "eventName", "name"]
                        .iter()
                        .find_map(|key| frame[key].as_str())
                })?;
            let data = event
                .get("payload")
                .or_else(|| event.get("data"))
                .or_else(|| envelope.get("payload"))
                .or_else(|| envelope.get("data"))
                .or_else(|| frame.get("payload"))
                .or_else(|| frame.get("data"))
                .unwrap_or(event);
            let mut scope = EventScope::from_value(data);
            scope.fill(EventScope::from_value(event));
            scope.fill(EventScope::from_value(frame));
            match kind {
                "chat.message_ready.v2" | "chat.message_updated.v2" => {
                    let mut update = MessageUpdate::from_value(data);
                    update.scope.fill(scope);
                    update.event_id = string_from(frame, &["id", "eventId"])
                        .or_else(|| string_from(event, &["eventId", "id"]));
                    Some(WsEvent::Message(update))
                }
                "chat.presentation.updated.v1" => Some(WsEvent::Presentation(scope)),
                "chat.run_completed.v2" => {
                    let usage = parse_usage(
                        data.get("usage")
                            .or_else(|| data["run"].get("usage"))
                            .unwrap_or(data),
                    );
                    Some(WsEvent::Completed { scope, usage })
                }
                "chat.run_failed.v2" => {
                    let message = string_from(&data["error"], &["message"])
                        .or_else(|| string_from(data, &["message", "error"]))
                        .unwrap_or_else(|| "Today run failed".into());
                    Some(WsEvent::Failed {
                        scope,
                        message: redact_text(&message),
                    })
                }
                _ => {
                    tracing::debug!(
                        event_kind = %redact_text(kind),
                        "ignored unrecognized Today WS event.push"
                    );
                    None
                }
            }
        }
        other => {
            if other == "error" {
                let msg = string_from(frame, &["message", "error"])
                    .or_else(|| string_from(&frame["error"], &["message"]))
                    .unwrap_or_else(|| "unknown error".into());
                tracing::debug!(error = %redact_text(&msg), "received Today WS error frame");
            }
            None
        }
    }
}

fn extract_content_text(content_obj: &Value) -> Option<String> {
    if let Some(arr) = content_obj.get("text").and_then(Value::as_array) {
        let joined: String = arr.iter().filter_map(Value::as_str).collect();
        (!joined.is_empty()).then_some(joined)
    } else {
        string_from(
            content_obj,
            &["text", "content", "value", "thinking", "reasoning"],
        )
    }
}

fn event_push_kind(frame: &Value) -> Option<&str> {
    let envelope = frame
        .get("event")
        .or_else(|| frame.get("payload"))
        .or_else(|| frame.get("data"))
        .unwrap_or(frame);
    let event = envelope
        .get("event")
        .filter(|event| event.is_object())
        .unwrap_or(envelope);
    event
        .as_str()
        .or_else(|| {
            event
                .get("type")
                .and_then(Value::as_str)
                .filter(|kind| *kind != "event.push")
        })
        .or_else(|| {
            ["eventType", "eventName", "name"]
                .iter()
                .find_map(|key| event[key].as_str())
        })
        .or_else(|| envelope.get("event").and_then(Value::as_str))
        .or_else(|| {
            ["eventType", "eventName", "name"]
                .iter()
                .find_map(|key| frame[key].as_str())
        })
}

fn build_event_push_receipt(frame: &Value) -> Option<Value> {
    if frame["type"].as_str() != Some("event.push") {
        return None;
    }
    let origin_id = frame.get("id").and_then(Value::as_str)?;
    let origin_type = event_push_kind(frame).unwrap_or("event.push");
    let mut receipt = json!({
        "type": "client.received",
        "originId": origin_id,
        "originType": origin_type,
    });
    if let Some(seq) = frame.get("seq").and_then(Value::as_u64) {
        receipt["originSeq"] = json!(seq);
    }
    if let Some(ts) = frame.get("timestamp").filter(|v| !v.is_null()) {
        receipt["originTimestamp"] = ts.clone();
    }
    Some(receipt)
}

fn emit_ws_frame(frame: &Value, event_tx: &mpsc::UnboundedSender<WsEvent>) -> bool {
    if frame["type"].as_str() == Some("event.push")
        && event_push_kind(frame) == Some("chat.presentation.updated.v1")
    {
        let envelope = frame
            .get("event")
            .or_else(|| frame.get("payload"))
            .or_else(|| frame.get("data"))
            .unwrap_or(frame);
        let event = envelope
            .get("event")
            .filter(|event| event.is_object())
            .unwrap_or(envelope);
        let data = event
            .get("payload")
            .or_else(|| event.get("data"))
            .or_else(|| envelope.get("payload"))
            .or_else(|| envelope.get("data"))
            .or_else(|| frame.get("payload"))
            .or_else(|| frame.get("data"))
            .unwrap_or(event);
        let mut scope = EventScope::from_value(data);
        scope.fill(EventScope::from_value(event));
        scope.fill(EventScope::from_value(frame));
        if let Some(current) = data.get("working").and_then(|w| w.get("current"))
            && let Some(content_obj) = current.get("content").filter(|c| c.is_object())
            && content_obj.get("presentation").and_then(Value::as_str) == Some("thinking")
            && let Some(thinking) = extract_content_text(content_obj)
            && event_tx
                .send(WsEvent::Message(MessageUpdate {
                    scope: scope.clone(),
                    reasoning: Some(thinking),
                    ..MessageUpdate::default()
                }))
                .is_err()
        {
            return false;
        }
        return event_tx.send(WsEvent::Presentation(scope)).is_ok();
    }
    let Some(event) = parse_ws_event(frame) else {
        return true;
    };
    event_tx.send(event).is_ok()
}

pub(crate) fn parse_usage(value: &Value) -> TokenUsage {
    let number = |key: &str, alias: &str| {
        value[key]
            .as_u64()
            .or_else(|| value[alias].as_u64())
            .unwrap_or_default()
    };
    let input_tokens = number("inputTokens", "input_tokens");
    let output_tokens = number("outputTokens", "output_tokens");
    let total = number("totalTokens", "total_tokens");
    TokenUsage {
        input_tokens,
        output_tokens,
        total_tokens: if total == 0 {
            input_tokens.saturating_add(output_tokens)
        } else {
            total
        },
        reasoning_tokens: number("reasoningTokens", "reasoning_tokens"),
        cached_input_tokens: number("cachedInputTokens", "cached_input_tokens"),
    }
}

struct Outgoing {
    value: Value,
    sent: oneshot::Sender<bool>,
}

pub struct TodayWsClient {
    send: mpsc::Sender<Outgoing>,
    events: mpsc::UnboundedReceiver<WsEvent>,
    task: JoinHandle<()>,
    data_mode: ResultDataMode,
    send_timeout: Duration,
}

impl TodayWsClient {
    pub async fn connect(
        config: &GatewayConfig,
        http: &TodayHttpClient,
        jwt: &str,
        device_id: &str,
    ) -> Result<Self, TodayHttpError> {
        let limit = Duration::from_millis(config.ws_connect_timeout_ms);
        tokio::time::timeout(limit, Self::handshake(config, http, jwt, device_id))
            .await
            .map_err(|_| ws_error("Today WebSocket handshake timed out"))?
    }

    async fn handshake(
        config: &GatewayConfig,
        http: &TodayHttpClient,
        jwt: &str,
        device_id: &str,
    ) -> Result<Self, TodayHttpError> {
        crate::init_crypto_provider();
        let ticket = http.create_ws_ticket(jwt, device_id).await?;
        let url = websocket_url(&config.ws_base_url, ticket)?;
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|_| ws_error("invalid Today WebSocket URL"))?;
        request.headers_mut().extend(
            constants::request_headers(&config.app_version, None, Some(device_id))
                .map_err(|_| ws_error("invalid Today WebSocket headers"))?,
        );
        let (mut socket, _) = connect_async(request)
            .await
            .map_err(|_| ws_error("Today WebSocket connection failed"))?;
        socket
            .send(text_frame(&json!({
                "type": "device.hello",
                "deviceId": device_id,
                "messageProtocolVersion": "canonical-v1",
            })))
            .await
            .map_err(|_| ws_error("Today WebSocket hello failed"))?;
        let (event_tx, events) = mpsc::unbounded_channel();
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    if text.len() > MAX_WS_FRAME_BYTES {
                        tracing::warn!(
                            bytes = text.len(),
                            limit = MAX_WS_FRAME_BYTES,
                            "dropped oversized Today WebSocket handshake frame"
                        );
                        continue;
                    }
                    if let Ok(frame) = serde_json::from_str::<Value>(&text) {
                        if frame["type"] == "cloud.hello_ack" {
                            if frame["success"] == false || frame["payload"]["success"] == false {
                                return Err(ws_error("Today WebSocket hello was rejected"));
                            }
                            break;
                        }
                        if let Some(receipt) = build_event_push_receipt(&frame) {
                            let _ = socket.send(text_frame(&receipt)).await;
                        }
                        let _ = emit_ws_frame(&frame, &event_tx);
                    }
                }
                Some(Ok(Message::Ping(_))) => {
                    socket
                        .flush()
                        .await
                        .map_err(|_| ws_error("Today WebSocket pong failed"))?;
                }
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => {
                    return Err(ws_error(
                        "Today WebSocket closed before hello acknowledgement",
                    ));
                }
                _ => {}
            }
        }
        socket
            .send(text_frame(
                &json!({"type": "client.status", "inChat": true}),
            ))
            .await
            .map_err(|_| ws_error("Today WebSocket client status failed"))?;

        let (send, mut outgoing) = mpsc::channel::<Outgoing>(32);
        let (receipt_tx, mut receipts) = mpsc::channel::<Value>(64);
        let (flush, mut flushes) = mpsc::channel::<()>(1);
        let (mut sink, mut source) = socket.split();
        let heartbeat = Duration::from_millis(config.heartbeat_interval_ms.max(1));
        let limit = Duration::from_millis(config.ws_connect_timeout_ms);
        let heartbeat_frame = json!({"type": "device.heartbeat", "deviceId": device_id});
        let task = tokio::spawn(async move {
            let writer = async move {
                let mut ticks = tokio::time::interval_at(Instant::now() + heartbeat, heartbeat);
                ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        frame = outgoing.recv() => {
                            let Some(frame) = frame else { return };
                            if frame.sent.is_closed() { continue; }
                            let ok = tokio::time::timeout(limit, sink.send(text_frame(&frame.value)))
                                .await.is_ok_and(|result| result.is_ok());
                            let _ = frame.sent.send(ok);
                            if !ok { return; }
                        }
                        receipt = receipts.recv() => {
                            let Some(receipt) = receipt else { continue };
                            if !tokio::time::timeout(limit, sink.send(text_frame(&receipt)))
                                .await.is_ok_and(|result| result.is_ok()) { return; }
                        }
                        _ = ticks.tick() => {
                            if !tokio::time::timeout(limit, sink.send(text_frame(&heartbeat_frame)))
                                .await.is_ok_and(|result| result.is_ok()) { return; }
                        }
                        flush = flushes.recv() => {
                            if flush.is_none() || !tokio::time::timeout(limit, sink.flush())
                                .await.is_ok_and(|result| result.is_ok()) { return; }
                        }
                    }
                }
            };
            let receiver = async move {
                while let Some(Ok(frame)) = source.next().await {
                    match frame {
                        Message::Text(text) => {
                            if text.len() > MAX_WS_FRAME_BYTES {
                                tracing::warn!(
                                    bytes = text.len(),
                                    limit = MAX_WS_FRAME_BYTES,
                                    "dropped oversized Today WebSocket frame"
                                );
                                continue;
                            }
                            if let Ok(frame) = serde_json::from_str::<Value>(&text) {
                                if let Some(receipt) = build_event_push_receipt(&frame) {
                                    let _ = receipt_tx.try_send(receipt);
                                }
                                if !emit_ws_frame(&frame, &event_tx) {
                                    return;
                                }
                            }
                        }
                        Message::Ping(_) => {
                            let _ = flush.try_send(());
                        }
                        Message::Close(_) => return,
                        _ => {}
                    }
                }
            };
            tokio::select! { _ = writer => {}, _ = receiver => {} }
        });
        Ok(Self {
            send,
            events,
            task,
            data_mode: config.result_data_mode,
            send_timeout: limit,
        })
    }

    pub async fn next_event(&mut self) -> Option<WsEvent> {
        self.events.recv().await
    }

    pub(super) async fn shutdown(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }

    pub fn is_closed(&self) -> bool {
        self.events.is_closed() || self.task.is_finished()
    }

    pub async fn send_invocation_ack(
        &self,
        request: &InvocationRequest,
    ) -> Result<(), TodayHttpError> {
        self.write(json!({"type": "invocation.ack", "invocationId": request.invocation_id}))
            .await?;
        let mut receipt = json!({
            "type": "client.received",
            "originId": request.origin_id,
            "originType": "invocation.request",
        });
        if let Some(seq) = request.seq {
            receipt["originSeq"] = json!(seq);
        }
        self.write(receipt).await
    }

    pub async fn send_invocation_progress(
        &self,
        invocation_id: &str,
    ) -> Result<(), TodayHttpError> {
        self.write(json!({"type": "invocation.progress", "invocationId": invocation_id}))
            .await
    }

    pub async fn send_invocation_result(
        &self,
        invocation_id: &str,
        output: Result<Value, &str>,
    ) -> Result<(), TodayHttpError> {
        let frame = match output {
            Ok(data) => {
                let data = match (self.data_mode, data) {
                    (ResultDataMode::String, Value::String(text)) => Value::String(text),
                    (ResultDataMode::String, value) => Value::String(value.to_string()),
                    (ResultDataMode::Object, value) if value.is_object() => value,
                    (ResultDataMode::Object, value) => json!({"output": value}),
                };
                json!({"type": "invocation.result", "invocationId": invocation_id, "success": true, "data": data})
            }
            Err(message) => json!({
                "type": "invocation.result", "invocationId": invocation_id, "success": false,
                "error": {"code": "TOOL_EXECUTION_ERROR", "message": redact_text(message)},
            }),
        };
        self.write(frame).await
    }

    async fn write(&self, value: Value) -> Result<(), TodayHttpError> {
        let sent = tokio::time::timeout(self.send_timeout, async {
            let (tx, rx) = oneshot::channel();
            self.send.send(Outgoing { value, sent: tx }).await.ok()?;
            rx.await.ok().filter(|&sent| sent)
        })
        .await;
        if matches!(sent, Ok(Some(true))) {
            Ok(())
        } else {
            Err(ws_error("Today WebSocket could not send a frame"))
        }
    }
}

impl Drop for TodayWsClient {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn text_frame(value: &Value) -> Message {
    Message::Text(value.to_string().into())
}

fn websocket_url(base: &str, ticket: WsTicket) -> Result<Url, TodayHttpError> {
    let mut url = Url::parse(base).map_err(|_| ws_error("invalid Today WebSocket URL"))?;
    if url.path() == "/" {
        url.set_path(constants::WS_PATH);
    }
    if let Some(advertised) = ticket.websocket_url
        && let Ok(candidate) = url.join(&advertised)
        && candidate.scheme() == url.scheme()
        && candidate.host() == url.host()
        && candidate.port_or_known_default() == url.port_or_known_default()
        && candidate.username().is_empty()
        && candidate.password().is_none()
    {
        url = candidate;
    }
    url.set_fragment(None);
    let params: Vec<_> = url
        .query_pairs()
        .into_owned()
        .filter(|(name, _)| name != "ticket")
        .collect();
    url.query_pairs_mut()
        .clear()
        .extend_pairs(params)
        .append_pair("ticket", &ticket.ticket);
    Ok(url)
}

fn ws_error(message: &str) -> TodayHttpError {
    TodayHttpError::new(HttpErrorKind::Transport, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_message_update_filters_parts_and_emits_done() {
        let frame = json!({
            "type": "event.push",
            "id": "evt-1",
            "seq": 42,
            "timestamp": 1700000000,
            "event": {
                "type": "chat.message_updated.v2",
                "payload": {
                    "threadId": "thread-1",
                    "originClientMessageIds": ["user-cmid-1"],
                    "usage": {
                        "inputTokens": 2,
                        "outputTokens": 5,
                        "totalTokens": 7
                    },
                    "message": {
                        "id": "msg-1",
                        "role": "assistant",
                        "clientMessageId": "assistant-own-cmid",
                        "isFinal": true,
                        "state": "completed",
                        "body": {
                            "parts": [
                                {
                                    "messageType": "card",
                                    "content": { "text": ["ignored card"] }
                                },
                                {
                                    "messageType": "turn",
                                    "content": {
                                        "presentation": "thinking",
                                        "text": ["think-", "part"]
                                    }
                                },
                                {
                                    "messageType": "turn",
                                    "content": {
                                        "text": ["hello ", "world"]
                                    }
                                }
                            ]
                        }
                    }
                }
            }
        });
        let (tx, mut rx) = mpsc::unbounded_channel();
        assert!(emit_ws_frame(&frame, &tx));
        match rx.try_recv().unwrap() {
            WsEvent::Message(update) => {
                assert!(update.is_done);
                assert_eq!(update.text.as_deref(), Some("hello world"));
                assert_eq!(update.reasoning.as_deref(), Some("think-part"));
                assert_eq!(update.scope.conversation_id.as_deref(), Some("thread-1"));
                assert!(update.scope.matches_client_message("user-cmid-1"));
                assert!(!update.scope.matches_client_message("assistant-own-cmid"));
                assert_eq!(
                    update.usage,
                    Some(TokenUsage {
                        input_tokens: 2,
                        output_tokens: 5,
                        total_tokens: 7,
                        ..TokenUsage::default()
                    })
                );
            }
            _ => panic!("expected WsEvent::Message"),
        }
        assert!(rx.try_recv().is_err());
        let receipt = build_event_push_receipt(&frame).unwrap();
        assert_eq!(receipt["type"], "client.received");
        assert_eq!(receipt["originId"], "evt-1");
        assert_eq!(receipt["originType"], "chat.message_updated.v2");
        assert_eq!(receipt["originSeq"], 42);
    }

    #[test]
    fn user_echo_does_not_mark_is_done() {
        let frame = json!({
            "type": "event.push",
            "id": "evt-user",
            "event": {
                "type": "chat.message_ready.v2",
                "payload": {
                    "message": {
                        "role": "user",
                        "clientMessageId": "user-cmid-1",
                        "isFinal": true,
                        "state": "completed",
                        "body": { "parts": [{ "type": "text", "text": "echo" }] }
                    }
                }
            }
        });
        let (tx, mut rx) = mpsc::unbounded_channel();
        assert!(emit_ws_frame(&frame, &tx));
        match rx.try_recv().unwrap() {
            WsEvent::Message(update) => {
                assert!(!update.is_done);
                assert!(update.text.is_none());
            }
            _ => panic!("expected WsEvent::Message"),
        }
        assert!(rx.try_recv().is_err());
    }
}

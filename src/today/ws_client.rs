use std::{sync::Arc, time::Duration};

use futures_util::{Sink, SinkExt, StreamExt};
use reqwest::Url;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::Instant,
};
use tokio_tungstenite::{
    Connector, client_async_tls_with_config, connect_async_tls_with_config,
    tungstenite::{
        Error as WsError, Message, client::IntoClientRequest, protocol::WebSocketConfig,
    },
};

use crate::{
    bridge::TokenUsage,
    config::{GatewayConfig, ResultDataMode},
    diagnostics::recording::{self, Direction, Transport},
    security::redact::redact_text,
};

use super::{
    constants,
    http_client::{
        HttpErrorKind, TodayHttpClient, TodayHttpError, WsTicket, parse_retry_after, string_from,
    },
    request_control::estimate_text_tokens,
};

const MAX_WS_FRAME_BYTES: usize = 4 * 1024 * 1024;

fn websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_WS_FRAME_BYTES))
        .max_frame_size(Some(MAX_WS_FRAME_BYTES))
}

/// The TLS connector for one identity, or `None` when the wire profile is off.
///
/// The WebSocket is the longest-lived connection this process holds, so it has to carry
/// the same transport profile as the REST client of the same identity. A per-account
/// ClientHello on REST next to the default rustls one on the socket would be two
/// machines for one account, which is the correlation the wire layer exists to remove.
fn tls_connector(
    layer: &super::stealth::StealthLayer,
    identity: &str,
) -> Result<Option<Connector>, TodayHttpError> {
    let Some(profile) = layer.tls_config(identity) else {
        return Ok(None);
    };
    let profile = profile.map_err(|_| ws_error("cannot initialize the TLS fingerprint profile"))?;
    Ok(Some(Connector::Rustls(Arc::new(profile))))
}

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
        // Protocol provenance:
        // - The camelCase keys below are wire fields emitted by the local mock
        //   server and covered by WS recovery tests. `threadId`, nested
        //   `conversation.id`, and nested `run.id` are defensive decoder aliases.
        // - No live-capture fixture confirms those aliases; missing scope fields
        //   remain `None` and are handled by actor matching.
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
        error: TodayHttpError,
    },
    Invocation(InvocationRequest),
    InvocationCancel(String),
}

pub fn parse_ws_event(frame: &Value) -> Option<WsEvent> {
    parse_ws_event_with_secrets(frame, &[])
}

fn parse_ws_event_with_secrets(frame: &Value, secrets: &[&str]) -> Option<WsEvent> {
    // Protocol provenance:
    // - Event names and camelCase fields are exercised by the in-repository WS
    //   fixtures/tests; the envelope aliases (`payload`/`data`, `eventType`, etc.)
    //   are defensive parser fallbacks, not live-capture-verified variants.
    // - Unknown event names are ignored (`None`) so new upstream events do not
    //   become fabricated message content.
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
                "chat.run_failed.v2" | "error" => Some(WsEvent::Failed {
                    scope,
                    error: frame_error(data, secrets),
                }),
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
                return Some(WsEvent::Failed {
                    scope: EventScope::from_value(frame),
                    error: frame_error(frame, secrets),
                });
            }
            None
        }
    }
}

fn frame_error(frame: &Value, secrets: &[&str]) -> TodayHttpError {
    let data = frame
        .get("payload")
        .or_else(|| frame.get("data"))
        .unwrap_or(frame);
    let root = data.get("error").unwrap_or(data);
    let mut error = TodayHttpError::new(
        HttpErrorKind::HttpStatus,
        &format!(
            "Today WebSocket rejected request: {}",
            crate::security::redact::redact_status_text(&root.to_string(), secrets.iter().copied())
                .chars()
                .take(512)
                .collect::<String>()
        ),
    );
    let code = string_from(root, &["code", "errorCode"])
        .or_else(|| string_from(data, &["code", "errorCode"]))
        .unwrap_or_default()
        .to_ascii_uppercase();
    error.status = [root, data, frame]
        .into_iter()
        .find_map(|value| {
            ["status", "statusCode", "httpStatus", "code"]
                .into_iter()
                .find_map(|key| {
                    let value = value.get(key)?;
                    let number = value.as_u64().or_else(|| value.as_str()?.parse().ok())?;
                    u16::try_from(number)
                        .ok()
                        .and_then(|number| reqwest::StatusCode::from_u16(number).ok())
                })
        })
        .or(match code.as_str() {
            "RATE_LIMITED" | "RATE_LIMIT_EXCEEDED" | "TOO_MANY_REQUESTS" => {
                Some(reqwest::StatusCode::TOO_MANY_REQUESTS)
            }
            "FORBIDDEN" | "ACCOUNT_BANNED" | "RESTRICTED_ACCOUNT" | "VERIFY_REQUIRED"
            | "CAPTCHA_REQUIRED" | "CHALLENGE_REQUIRED" => Some(reqwest::StatusCode::FORBIDDEN),
            "UNAUTHORIZED" | "AUTH_EXPIRED" => Some(reqwest::StatusCode::UNAUTHORIZED),
            _ => None,
        });
    error.retry_after = [root, data, frame].into_iter().find_map(|value| {
        value
            .get("retryAfter")
            .or_else(|| value.get("retry_after"))
            .and_then(|value| value.as_u64().or_else(|| value.as_str()?.parse().ok()))
            .map(Duration::from_secs)
    });
    error.enforcement = super::http_client::enforcement_signal(&root.to_string());
    error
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
    let Some(origin_id) = frame["id"].as_str().filter(|id| !id.trim().is_empty()) else {
        tracing::debug!("skipped Today WebSocket event receipt with missing or invalid origin ID");
        return None;
    };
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

fn queue_event_receipt(frame: &Value, receipts: &mpsc::Sender<Value>) {
    if let Some(receipt) = build_event_push_receipt(frame)
        && let Err(error) = receipts.try_send(receipt)
    {
        tracing::debug!(%error, "dropped Today WebSocket event receipt");
    }
}

#[cfg(test)]
fn emit_ws_frame(frame: &Value, event_tx: &mpsc::UnboundedSender<WsEvent>) -> bool {
    emit_ws_frame_with_secrets(frame, event_tx, &[])
}

fn emit_ws_frame_with_secrets(
    frame: &Value,
    event_tx: &mpsc::UnboundedSender<WsEvent>,
    secrets: &[&str],
) -> bool {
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
    let Some(event) = parse_ws_event_with_secrets(frame, secrets) else {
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
    message: Message,
    invocation_receipt: Option<Value>,
    sent: oneshot::Sender<bool>,
}

async fn send_receipt(
    sink: &mut (impl Sink<Message, Error = WsError> + Unpin),
    receipt: Value,
    limit: Duration,
) -> Result<(), WsError> {
    recording::record_frame(
        Transport::WebSocket,
        Direction::Outbound,
        "websocket",
        &receipt,
    );
    let text = match serde_json::to_string(&receipt) {
        Ok(text) => text,
        Err(error) => {
            tracing::warn!(%error, "dropped Today WebSocket receipt during serialization");
            return Ok(());
        }
    };
    match tokio::time::timeout(limit, sink.send(Message::Text(text.into()))).await {
        Ok(Ok(())) => {}
        Ok(Err(error @ (WsError::WriteBufferFull(_) | WsError::Capacity(_)))) => {
            tracing::warn!(%error, "dropped Today WebSocket receipt at the write buffer");
        }
        Err(_) => {
            // A timed-out send can leave frame bytes buffered in the sink.
            tracing::warn!("Today WebSocket receipt write timed out with delivery unconfirmed");
        }
        Ok(Err(error)) => {
            tracing::warn!(%error, "Today WebSocket transport failed while writing a receipt");
            return Err(error);
        }
    }
    Ok(())
}

/// Re-arms itself after every beat with a freshly jittered interval.
///
/// A fixed-period interval is the simplest tell an upstream can measure: a client that
/// sends a heartbeat every exactly 30000 ms is a process, not a person's machine.
struct HeartbeatClock {
    identity: String,
    nominal: Duration,
    next: Instant,
}

impl HeartbeatClock {
    fn new(identity: String, nominal: Duration) -> Self {
        let gap = super::stealth::global().heartbeat(&identity, nominal);
        Self {
            identity,
            nominal,
            next: Instant::now() + gap,
        }
    }

    #[cfg(test)]
    fn at(identity: &str, nominal: Duration, next: Instant) -> Self {
        Self {
            identity: identity.to_owned(),
            nominal,
            next,
        }
    }

    /// Cancel safe: the deadline only moves once the sleep has actually elapsed.
    async fn tick(&mut self) {
        tokio::time::sleep_until(self.next).await;
        let gap = super::stealth::global().heartbeat(&self.identity, self.nominal);
        self.next = Instant::now() + gap;
    }
}

async fn ws_writer(
    mut sink: impl Sink<Message, Error = WsError> + Unpin,
    mut outgoing: mpsc::Receiver<Outgoing>,
    mut receipts: mpsc::Receiver<Value>,
    mut flushes: mpsc::Receiver<()>,
    mut clock: HeartbeatClock,
    heartbeat: Message,
    limit: Duration,
) {
    loop {
        // Flush tungstenite's automatic Pong and prioritize liveness and tool traffic.
        tokio::select! {
            biased;
            Some(()) = flushes.recv() => {
                if !tokio::time::timeout(limit, sink.flush())
                    .await.is_ok_and(|result| result.is_ok()) { return; }
            }
            _ = clock.tick() => {
                if !tokio::time::timeout(limit, sink.send(Message::Ping(Vec::new().into())))
                    .await.is_ok_and(|result| result.is_ok()) { return; }
                if !tokio::time::timeout(limit, sink.send(heartbeat.clone()))
                    .await.is_ok_and(|result| result.is_ok()) { return; }
            }
            frame = outgoing.recv() => {
                let Some(frame) = frame else { return };
                if frame.sent.is_closed() { continue; }
                let ok = tokio::time::timeout(limit, sink.send(frame.message))
                    .await.is_ok_and(|result| result.is_ok());
                let _ = frame.sent.send(ok);
                if !ok { return; }
                if let Some(receipt) = frame.invocation_receipt
                    && send_receipt(&mut sink, receipt, limit).await.is_err()
                {
                    return;
                }
            }
            Some(receipt) = receipts.recv() => {
                if send_receipt(&mut sink, receipt, limit).await.is_err() { return; }
            }
        }
    }
}

pub struct TodayWsClient {
    control: std::sync::Arc<super::request_control::RequestControl>,
    send: mpsc::Sender<Outgoing>,
    events: mpsc::UnboundedReceiver<WsEvent>,
    task: JoinHandle<()>,
    data_mode: ResultDataMode,
    send_timeout: Duration,
    output_token_reserve: u64,
}

impl TodayWsClient {
    pub async fn connect(
        config: &GatewayConfig,
        http: &TodayHttpClient,
        jwt: &str,
        device_id: &str,
    ) -> Result<Self, TodayHttpError> {
        let limit = Duration::from_millis(config.ws_connect_timeout_ms);
        let result = tokio::time::timeout(limit, Self::handshake(config, http, jwt, device_id))
            .await
            .map_err(|_| ws_error("Today WebSocket handshake timed out"))?;
        if let Err(error) = &result {
            http.control
                .record(
                    http.control.account_for_jwt(jwt).as_deref(),
                    if error.enforcement {
                        Ok(reqwest::StatusCode::FORBIDDEN)
                    } else {
                        error.status.ok_or(())
                    },
                    error.retry_after,
                    error.enforcement,
                )
                .await;
        }
        result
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
            constants::request_headers(config, None, Some(device_id))
                .map_err(|_| ws_error("invalid Today WebSocket headers"))?,
        );
        let mut cookie_url = url.clone();
        let _ = cookie_url.set_scheme(if url.scheme() == "wss" {
            "https"
        } else {
            "http"
        });
        let jar = http.control.cookie_jar(jwt);
        if let Some(jar) = &jar {
            use reqwest::cookie::CookieStore;
            if let Some(cookies) = jar.cookies(&cookie_url) {
                let mut cookies = cookies;
                cookies.set_sensitive(true);
                request.headers_mut().insert("cookie", cookies);
            }
        }
        let _permit = http.control.acquire().await?;
        let ws_config = websocket_config();
        // The transport profile follows the account, exactly as the REST client for the
        // same JWT does; an unbound JWT falls back to the egress name that the shared
        // process client uses, so both surfaces still agree on one identity.
        let proxy = http.proxy_for_jwt(jwt);
        let identity = http
            .control
            .account_for_jwt(jwt)
            .unwrap_or_else(|| proxy.clone().unwrap_or_else(|| "process".to_owned()));
        let connector = tls_connector(super::stealth::global(), &identity)?;
        let connection = if let Some(proxy) = &proxy {
            let stream = proxy_tunnel(proxy, &url).await?;
            client_async_tls_with_config(request, stream, Some(ws_config), connector).await
        } else {
            connect_async_tls_with_config(request, Some(ws_config), false, connector).await
        };
        let connection = connection.map_err(|error| {
            let mut failure = ws_error("Today WebSocket connection failed");
            if let tokio_tungstenite::tungstenite::Error::Http(response) = error {
                failure.kind = HttpErrorKind::HttpStatus;
                failure.status = reqwest::StatusCode::from_u16(response.status().as_u16()).ok();
                failure.retry_after = parse_retry_after(response.headers());
                if let Some(body) = response.body() {
                    failure.enforcement =
                        super::http_client::enforcement_signal(&String::from_utf8_lossy(body));
                }
            }
            failure
        });
        let (mut socket, response) = connection?;
        drop(_permit);
        if let Some(jar) = jar {
            for value in response.headers().get_all("set-cookie") {
                if let Ok(value) = value.to_str() {
                    jar.add_cookie_str(value, &cookie_url);
                }
            }
        }
        socket
            .send(text_frame(&json!({
                "type": "device.hello",
                "deviceId": device_id,
                "messageProtocolVersion": "canonical-v1",
            })))
            .await
            .map_err(|_| ws_error("Today WebSocket hello failed"))?;
        let (event_tx, events) = mpsc::unbounded_channel();
        let (receipt_tx, receipts) = mpsc::channel::<Value>(64);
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
                        recording::record_frame(
                            Transport::WebSocket,
                            Direction::Inbound,
                            "websocket",
                            &frame,
                        );
                        if frame["type"] == "cloud.hello_ack" {
                            if frame["success"] == false || frame["payload"]["success"] == false {
                                return Err(frame_error(&frame, &[jwt]));
                            }
                            break;
                        }
                        if let Some(WsEvent::Failed { error, .. }) =
                            parse_ws_event_with_secrets(&frame, &[jwt])
                        {
                            return Err(error);
                        }
                        queue_event_receipt(&frame, &receipt_tx);
                        let _ = emit_ws_frame_with_secrets(&frame, &event_tx, &[jwt]);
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
        let (send, outgoing) = mpsc::channel::<Outgoing>(32);
        let (flush, flushes) = mpsc::channel::<()>(1);
        let (sink, mut source) = socket.split();
        let nominal_heartbeat = Duration::from_millis(config.heartbeat_interval_ms.max(1));
        let limit = Duration::from_millis(config.ws_connect_timeout_ms);
        let read_idle = Duration::from_millis(
            config
                .heartbeat_interval_ms
                .saturating_mul(3)
                .saturating_add(config.ws_connect_timeout_ms)
                .max(90_000),
        );
        let heartbeat_frame =
            text_frame(&json!({"type": "device.heartbeat", "deviceId": device_id}));
        let heartbeat_clock = HeartbeatClock::new(format!("dev:{device_id}"), nominal_heartbeat);
        let jwt_secret = jwt.to_owned();
        let task = tokio::spawn(async move {
            let writer = ws_writer(
                sink,
                outgoing,
                receipts,
                flushes,
                heartbeat_clock,
                heartbeat_frame,
                limit,
            );
            let receiver = async move {
                loop {
                    // Restart the deadline on every received frame, including Pong.
                    let frame = match tokio::time::timeout(read_idle, source.next()).await {
                        Ok(Some(Ok(frame))) => frame,
                        Ok(_) => return,
                        Err(_) => {
                            tracing::warn!(
                                idle_ms = read_idle.as_millis(),
                                "Today WebSocket read idle timeout"
                            );
                            return;
                        }
                    };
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
                                recording::record_frame(
                                    Transport::WebSocket,
                                    Direction::Inbound,
                                    "websocket",
                                    &frame,
                                );
                                queue_event_receipt(&frame, &receipt_tx);
                                if !emit_ws_frame_with_secrets(
                                    &frame,
                                    &event_tx,
                                    &[jwt_secret.as_str()],
                                ) {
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
            control: http.control.clone(),
            send,
            events,
            task,
            data_mode: config.result_data_mode,
            send_timeout: limit,
            output_token_reserve: config.upstream_output_token_reserve,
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
        let ack = json!({"type": "invocation.ack", "invocationId": request.invocation_id});
        let mut receipt = json!({
            "type": "client.received",
            "originId": request.origin_id,
            "originType": "invocation.request",
        });
        if let Some(seq) = request.seq {
            receipt["originSeq"] = json!(seq);
        }
        self.write(text_frame(&ack), Some(receipt)).await
    }

    pub async fn send_invocation_progress(
        &self,
        invocation_id: &str,
    ) -> Result<(), TodayHttpError> {
        self.write(
            text_frame(&json!({"type": "invocation.progress", "invocationId": invocation_id})),
            None,
        )
        .await
    }

    pub async fn send_invocation_result(
        &self,
        invocation_id: &str,
        output: Result<Value, &str>,
    ) -> Result<(), TodayHttpError> {
        let frame = self.invocation_result_frame(invocation_id, output);
        self.reserve_invocation_results(std::slice::from_ref(&frame))?;
        self.send_reserved_invocation_result(frame).await
    }

    pub(super) fn invocation_result_frame(
        &self,
        invocation_id: &str,
        output: Result<Value, &str>,
    ) -> String {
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
        recording::record_frame(
            Transport::WebSocket,
            Direction::Outbound,
            "websocket",
            &frame,
        );
        frame.to_string()
    }

    pub(super) fn reserve_invocation_results(
        &self,
        frames: &[String],
    ) -> Result<(), TodayHttpError> {
        if frames.is_empty() {
            return Ok(());
        }
        let output_reserve = u128::from(self.output_token_reserve);
        let estimate = frames.iter().fold(0u128, |total, frame| {
            total.saturating_add(u128::from(estimate_text_tokens(frame)) + output_reserve)
        });
        self.control.reserve_tpm(estimate)
    }

    /// Writes a frame already covered by `reserve_invocation_results`.
    pub(super) async fn send_reserved_invocation_result(
        &self,
        text: String,
    ) -> Result<(), TodayHttpError> {
        self.write(Message::Text(text.into()), None).await
    }

    async fn write(
        &self,
        message: Message,
        invocation_receipt: Option<Value>,
    ) -> Result<(), TodayHttpError> {
        let sent = tokio::time::timeout(self.send_timeout, async {
            let (tx, rx) = oneshot::channel();
            self.send
                .send(Outgoing {
                    message,
                    invocation_receipt,
                    sent: tx,
                })
                .await
                .ok()?;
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
    recording::record_frame(
        Transport::WebSocket,
        Direction::Outbound,
        "websocket",
        value,
    );
    Message::Text(value.to_string().into())
}

async fn proxy_tunnel(proxy: &str, target: &Url) -> Result<TcpStream, TodayHttpError> {
    use base64::Engine;
    let proxy = Url::parse(proxy).map_err(|_| ws_error("invalid WebSocket proxy"))?;
    let proxy_host = proxy
        .host_str()
        .ok_or_else(|| ws_error("invalid WebSocket proxy"))?
        .trim_start_matches('[')
        .trim_end_matches(']');
    let target_host = target
        .host_str()
        .ok_or_else(|| ws_error("invalid WebSocket target"))?
        .trim_start_matches('[')
        .trim_end_matches(']');
    let host = if target_host.contains(':') {
        format!("[{target_host}]")
    } else {
        target_host.to_owned()
    };
    let authority = format!("{host}:{}", target.port_or_known_default().unwrap_or(443));
    let mut stream = TcpStream::connect((proxy_host, proxy.port_or_known_default().unwrap_or(80)))
        .await
        .map_err(|_| ws_error("WebSocket proxy connection failed"))?;
    let mut headers = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if !proxy.username().is_empty() {
        let credentials = format!(
            "{}:{}",
            decode_proxy_credential(proxy.username()),
            decode_proxy_credential(proxy.password().unwrap_or(""))
        );
        headers.push_str(&format!(
            "Proxy-Authorization: Basic {}\r\n",
            base64::engine::general_purpose::STANDARD.encode(credentials)
        ));
    }
    headers.push_str("\r\n");
    stream
        .write_all(headers.as_bytes())
        .await
        .map_err(|_| ws_error("WebSocket proxy CONNECT failed"))?;
    let mut response = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        stream
            .read_exact(&mut byte)
            .await
            .map_err(|_| ws_error("WebSocket proxy CONNECT failed"))?;
        response.push(byte[0]);
        if response.len() > 16384 {
            return Err(ws_error("WebSocket proxy headers exceeded limit"));
        }
        if response.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let status = String::from_utf8_lossy(&response)
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok());
    if status != Some(200) {
        return Err(ws_error("WebSocket proxy refused CONNECT"));
    }
    Ok(stream)
}

fn decode_proxy_credential(encoded: &str) -> String {
    let mut decoded = Vec::new();
    let bytes = encoded.as_bytes();
    let mut position = 0;
    while position < bytes.len() {
        if bytes[position] == b'%'
            && position + 2 < bytes.len()
            && let Ok(value) = u8::from_str_radix(&encoded[position + 1..position + 3], 16)
        {
            decoded.push(value);
            position += 3;
            continue;
        }
        decoded.push(bytes[position]);
        position += 1;
    }
    String::from_utf8_lossy(&decoded).into_owned()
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

    #[test]
    fn ws_error_event_preserves_451_and_challenge_signal() {
        let event = parse_ws_event(&json!({
            "type": "error",
            "status": 451,
            "error": {"code": "challenge_required", "message": "challenge required"}
        }))
        .unwrap();
        match event {
            WsEvent::Failed { error, .. } => {
                assert_eq!(
                    error.status,
                    Some(reqwest::StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS)
                );
                assert!(error.enforcement);
            }
            _ => panic!("expected a typed WS failure"),
        }
    }

    #[test]
    fn ws_error_event_maps_rate_limit_code_without_http_status() {
        let event = parse_ws_event(&json!({
            "type": "error",
            "error": {"code": "RATE_LIMITED", "retryAfter": 12, "message": "slow down"}
        }))
        .unwrap();
        match event {
            WsEvent::Failed { error, .. } => {
                assert_eq!(error.status, Some(reqwest::StatusCode::TOO_MANY_REQUESTS));
                assert_eq!(error.retry_after, Some(Duration::from_secs(12)));
            }
            _ => panic!("expected a typed WS failure"),
        }
    }

    #[test]
    fn ws_error_event_redacts_known_unlabeled_short_credentials() {
        let secret = "short%cookie";
        let event = parse_ws_event_with_secrets(
            &json!({
                "type": "error",
                "error": {"code": "AUTH_ERR", "message": format!("rejected {secret}")}
            }),
            &[secret],
        )
        .unwrap();
        match event {
            WsEvent::Failed { error, .. } => {
                assert!(!error.to_string().contains(secret));
                assert!(error.to_string().contains("[REDACTED]"));
            }
            _ => panic!("expected a typed WS failure"),
        }
    }

    #[tokio::test]
    async fn connected_tool_frames_and_receipts_bypass_http_admission_and_keep_tpm() {
        use axum::{
            Json, Router,
            extract::{
                WebSocketUpgrade,
                ws::{Message as ServerMessage, WebSocket},
            },
            routing::{get, post},
        };
        use std::{collections::HashMap, sync::Arc};
        use tokio::{net::TcpListener, sync::Notify, time::timeout};

        const STREAM_RECEIPTS: usize = 32;
        const INVOCATIONS: usize = 4;

        async fn serve_frames(
            mut socket: WebSocket,
            stream: Arc<Notify>,
            observe: mpsc::UnboundedSender<Value>,
        ) {
            let Some(Ok(ServerMessage::Text(hello))) = socket.recv().await else {
                panic!("expected device.hello");
            };
            assert_eq!(
                serde_json::from_str::<Value>(&hello).unwrap()["type"],
                "device.hello"
            );
            for frame in [
                json!({"type": "event.push", "id": "before-hello-ack"}),
                json!({"type": "cloud.hello_ack"}),
            ] {
                socket
                    .send(ServerMessage::Text(frame.to_string().into()))
                    .await
                    .unwrap();
            }
            stream.notified().await;
            for frame in (0..STREAM_RECEIPTS)
                .map(|index| json!({"type": "event.push", "id": format!("event-{index}")}))
                .chain((0..INVOCATIONS).map(|index| {
                    json!({
                        "type": "invocation.request",
                        "id": format!("origin-{index}"),
                        "invocationId": format!("tool-{index}"),
                        "capabilityId": "test-tool",
                    })
                }))
            {
                socket
                    .send(ServerMessage::Text(frame.to_string().into()))
                    .await
                    .unwrap();
            }
            while let Some(Ok(message)) = socket.recv().await {
                match message {
                    ServerMessage::Text(text) => {
                        if observe.send(serde_json::from_str(&text).unwrap()).is_err() {
                            break;
                        }
                    }
                    ServerMessage::Ping(payload) => {
                        if socket.send(ServerMessage::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    ServerMessage::Close(_) => break,
                    _ => {}
                }
            }
        }

        let stream = Arc::new(Notify::new());
        let (observe, mut observed) = mpsc::unbounded_channel::<Value>();
        let app = Router::new()
            .route(
                constants::WS_TICKET,
                post(|| async { Json(json!({"ticket": "local-test-ticket"})) }),
            )
            .route(
                constants::WS_PATH,
                get({
                    let stream = stream.clone();
                    move |upgrade: WebSocketUpgrade| {
                        let stream = stream.clone();
                        let observe = observe.clone();
                        async move {
                            upgrade.on_upgrade(move |socket| serve_frames(socket, stream, observe))
                        }
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = GatewayConfig {
            api_base_url: format!("http://{address}"),
            ws_base_url: format!("ws://{address}"),
            ws_connect_timeout_ms: 5_000,
            heartbeat_interval_ms: 30,
            upstream_rpm: 60,
            upstream_max_concurrent: 1,
            upstream_jitter_ms: 0,
            upstream_tpm: 500,
            upstream_output_token_reserve: 64,
            ..GatewayConfig::default()
        };
        let http = TodayHttpClient::new(&config).unwrap();
        let mut ws = TodayWsClient::connect(&config, &http, "test-jwt", "test-device")
            .await
            .unwrap();
        let _http_permit = http.control.acquire().await.unwrap();
        http.control.reserve_tokens(100).unwrap();
        http.control
            .observe(
                Ok(reqwest::StatusCode::TOO_MANY_REQUESTS),
                Some(Duration::from_secs(60)),
            )
            .await;
        stream.notify_one();

        timeout(Duration::from_secs(3), async {
            for _ in 0..INVOCATIONS {
                let Some(WsEvent::Invocation(request)) = ws.next_event().await else {
                    panic!("expected a tool invocation");
                };
                ws.send_invocation_ack(&request).await.unwrap();
                ws.send_invocation_progress(&request.invocation_id)
                    .await
                    .unwrap();
                ws.send_invocation_result(&request.invocation_id, Ok(json!("ok")))
                    .await
                    .unwrap();
            }
            let error = ws
                .send_invocation_result("over-budget", Ok(json!("ok")))
                .await
                .unwrap_err();
            assert_eq!(error.status, Some(reqwest::StatusCode::TOO_MANY_REQUESTS));
            assert_eq!(error.kind, HttpErrorKind::Unavailable);

            let expected = [
                ("client.received", 1 + STREAM_RECEIPTS + INVOCATIONS),
                ("invocation.ack", INVOCATIONS),
                ("invocation.progress", INVOCATIONS),
                ("invocation.result", INVOCATIONS),
                ("device.heartbeat", 1),
            ];
            let mut counts = HashMap::<String, usize>::new();
            while expected
                .iter()
                .any(|(kind, min)| counts.get(*kind).unwrap_or(&0) < min)
            {
                let frame = observed.recv().await.expect("WebSocket closed");
                *counts
                    .entry(frame["type"].as_str().unwrap().to_owned())
                    .or_default() += 1;
            }
            assert!(!ws.is_closed());
        })
        .await
        .expect("WebSocket frames must flow while the HTTP permit is held");
        server.abort();
    }

    use tokio::io::DuplexStream;
    use tokio_tungstenite::{
        WebSocketStream,
        tungstenite::protocol::{Role, WebSocketConfig},
    };

    async fn websocket_pair(
        client_config: Option<WebSocketConfig>,
    ) -> (WebSocketStream<DuplexStream>, WebSocketStream<DuplexStream>) {
        let (client, server) = tokio::io::duplex(8192);
        (
            WebSocketStream::from_raw_socket(client, Role::Client, client_config).await,
            WebSocketStream::from_raw_socket(server, Role::Server, None).await,
        )
    }

    #[tokio::test]
    async fn writer_prioritizes_pong_heartbeat_and_outgoing_over_pending_receipts() {
        let (mut socket, mut peer) = websocket_pair(None).await;
        let payload = b"ping".to_vec().into();
        let ping = Message::Ping(payload);
        peer.send(ping.clone()).await.unwrap();
        assert_eq!(socket.next().await.unwrap().unwrap(), ping);
        let (sink, _) = socket.split();
        let (send, outgoing) = mpsc::channel(1);
        let (send_receipt, receipts) = mpsc::channel(64);
        let (flush, flushes) = mpsc::channel(1);
        let (sent, confirmed) = oneshot::channel();
        let tool = text_frame(&json!({"type": "invocation.progress", "invocationId": "tool"}));
        send.try_send(Outgoing {
            message: tool.clone(),
            invocation_receipt: None,
            sent,
        })
        .unwrap();
        flush.try_send(()).unwrap();
        for index in 0..48 {
            send_receipt
                .try_send(json!({"type": "client.received", "originId": index}))
                .unwrap();
        }

        let period = Duration::from_secs(60);
        let heartbeat = text_frame(&json!({"type": "device.heartbeat"}));
        let writer = tokio::spawn(ws_writer(
            sink,
            outgoing,
            receipts,
            flushes,
            HeartbeatClock::at("test", period, Instant::now() - Duration::from_secs(1)),
            heartbeat.clone(),
            Duration::from_secs(2),
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            for expected in [
                Message::Pong(b"ping".to_vec().into()),
                Message::Ping(Vec::new().into()),
                heartbeat,
                tool,
                text_frame(&json!({"type": "client.received", "originId": 0})),
            ] {
                assert_eq!(peer.next().await.unwrap().unwrap(), expected);
            }
            assert!(confirmed.await.unwrap());
        })
        .await
        .unwrap();
        drop(send);
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn writer_continues_after_receipt_buffer_error_and_exits_on_disconnection() {
        let client_config = WebSocketConfig::default()
            .write_buffer_size(0)
            .max_write_buffer_size(256);
        let (socket, mut peer) = websocket_pair(Some(client_config)).await;
        let (sink, _) = socket.split();
        let (send, outgoing) = mpsc::channel(1);
        let (send_receipt, receipts) = mpsc::channel(2);
        let (_flush, flushes) = mpsc::channel(1);
        let invalid = json!({"type": "client.received", "originId": "x".repeat(256)});
        let valid = json!({"type": "client.received", "originId": "event"});
        let (sent, confirmed) = oneshot::channel();
        let ack = text_frame(&json!({"type": "invocation.ack", "invocationId": "tool"}));
        send.try_send(Outgoing {
            message: ack.clone(),
            invocation_receipt: Some(invalid.clone()),
            sent,
        })
        .unwrap();
        send_receipt.try_send(invalid).unwrap();
        send_receipt.try_send(valid.clone()).unwrap();

        let period = Duration::from_secs(60);
        let writer = tokio::spawn(ws_writer(
            sink,
            outgoing,
            receipts,
            flushes,
            HeartbeatClock::at("test", period, Instant::now() + period),
            text_frame(&json!({"type": "device.heartbeat"})),
            Duration::from_secs(2),
        ));
        tokio::time::timeout(Duration::from_secs(2), async {
            assert_eq!(peer.next().await.unwrap().unwrap(), ack);
            assert!(confirmed.await.unwrap());
            assert_eq!(peer.next().await.unwrap().unwrap(), text_frame(&valid));
            assert!(!writer.is_finished());

            drop(peer);
            send_receipt.try_send(valid).unwrap();
            writer.await.unwrap();
        })
        .await
        .expect("the writer should survive receipt errors and exit on transport failure");
    }

    #[tokio::test]
    async fn proxy_connect_uses_target_authority_and_decoded_credentials() {
        use base64::Engine;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = listener.local_addr().unwrap();
        let proxy = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(socket.read_u8().await.unwrap());
            }
            let headers = String::from_utf8(headers).unwrap();
            assert!(headers.starts_with("CONNECT example.test:443 HTTP/1.1\r\n"));
            let authorization = headers
                .lines()
                .find_map(|line| line.strip_prefix("Proxy-Authorization: Basic "))
                .unwrap();
            assert_eq!(
                base64::engine::general_purpose::STANDARD
                    .decode(authorization)
                    .unwrap(),
                b"user:"
            );
            socket
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
        });
        let target = Url::parse("wss://example.test/ws").unwrap();
        let stream = proxy_tunnel(&format!("http://us%65r@{proxy_address}"), &target)
            .await
            .unwrap();
        drop(stream);
        proxy.await.unwrap();
    }

    #[tokio::test]
    async fn handshake_429_parses_retry_after_date() {
        use axum::{
            Json, Router,
            routing::{get, post},
        };
        let retry = (chrono::Utc::now() + chrono::TimeDelta::minutes(2)).to_rfc2822();
        let app = Router::new()
            .route(
                constants::WS_TICKET,
                post(|| async { Json(json!({"ticket": "test-ticket"})) }),
            )
            .route(
                constants::WS_PATH,
                get(move || {
                    let retry = retry.clone();
                    async move {
                        (
                            reqwest::StatusCode::TOO_MANY_REQUESTS,
                            [("retry-after", retry)],
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = GatewayConfig {
            api_base_url: format!("http://{address}"),
            ws_base_url: format!("ws://{address}"),
            upstream_rpm: 60_000,
            upstream_qps: 1_000,
            upstream_jitter_ms: 0,
            ..Default::default()
        };
        let http = TodayHttpClient::new(&config).unwrap();
        let error = TodayWsClient::connect(&config, &http, "test-jwt", "device")
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, Some(reqwest::StatusCode::TOO_MANY_REQUESTS));
        assert!((115..=120).contains(&error.retry_after.unwrap().as_secs()));
        server.abort();
    }

    #[tokio::test]
    async fn oversized_frame_is_rejected_from_header_without_reading_payload() {
        use tokio_tungstenite::{
            WebSocketStream,
            tungstenite::{error::CapacityError, protocol::Role},
        };
        let (client, mut server) = tokio::io::duplex(64);
        let mut socket =
            WebSocketStream::from_raw_socket(client, Role::Client, Some(websocket_config())).await;
        // Advertise a frame over 4 MiB but send no body and keep the connection open.
        // A reader that waits for the payload instead of rejecting the header will time out.
        let size = MAX_WS_FRAME_BYTES as u64 + 1;
        server.write_all(&[0x82, 127]).await.unwrap();
        server.write_all(&size.to_be_bytes()).await.unwrap();
        let error = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(error, WsError::Capacity(CapacityError::MessageTooLong { size: actual, max_size }) if actual == size as usize && max_size == MAX_WS_FRAME_BYTES)
        );
    }
}

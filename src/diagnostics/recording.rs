//! Opt-in, shape-only recording of parsed upstream frames for local regression work.
//!
//! Recording is disabled unless `TODAY_GW_RECORD_FIXTURES=1` and
//! `TODAY_GW_RECORD_FIXTURES_DIR` names a destination directory. Frame payloads are
//! never written: strings are omitted except a small protocol discriminator allowlist,
//! and tool inputs/results plus content-bearing fields are replaced wholesale.

use std::{
    collections::BTreeMap,
    env,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::{LazyLock, Mutex, OnceLock},
    time::{SystemTime, UNIX_EPOCH},
};

use serde_json::{Map, Value, json};

const MAX_RECORD_BYTES: usize = 16 * 1024;
const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
const MAX_RECORDS: usize = 4096;
const MAX_OBJECT_FIELDS: usize = 128;
const MAX_ARRAY_ITEMS: usize = 16;
const RECORD_FILE: &str = "transport-shapes.jsonl";

static SINKS: LazyLock<Mutex<BTreeMap<PathBuf, SinkState>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));

// Configuration is fixed on first use; restart the process after changing it.
static RECORDING_DIRECTORY: OnceLock<Option<PathBuf>> = OnceLock::new();

fn recording_directory() -> Option<&'static Path> {
    RECORDING_DIRECTORY
        .get_or_init(|| {
            if env::var("TODAY_GW_RECORD_FIXTURES").as_deref() != Ok("1") {
                return None;
            }
            env::var("TODAY_GW_RECORD_FIXTURES_DIR")
                .ok()
                .filter(|directory| !directory.trim().is_empty())
                .map(PathBuf::from)
        })
        .as_deref()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Transport {
    Http,
    WebSocket,
}

impl Transport {
    fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::WebSocket => "websocket",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    Outbound,
    Inbound,
}

impl Direction {
    fn as_str(self) -> &'static str {
        match self {
            Self::Outbound => "outbound",
            Self::Inbound => "inbound",
        }
    }
}

#[derive(Default)]
struct SinkState {
    bytes: u64,
    records: usize,
}

/// Records the schema shape of a parsed JSON frame when explicit local opt-in is set.
///
/// This function intentionally accepts `Value`, not a byte/string buffer, so callers
/// must parse a frame before it can reach the recorder. Recording errors are ignored
/// and never affect request handling.
pub fn record_frame(transport: Transport, direction: Direction, endpoint: &str, payload: &Value) {
    let Some(directory) = recording_directory() else {
        return;
    };

    let envelope = json!({
        "schema_version": 1,
        "transport": transport.as_str(),
        "direction": direction.as_str(),
        "endpoint": sanitize_endpoint(endpoint),
        "recorded_unix_ms": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
        "frame_shape": sanitized_shape(payload),
    });
    let Ok(mut line) = serde_json::to_vec(&envelope) else {
        return;
    };
    line.push(b'\n');
    if line.len() > MAX_RECORD_BYTES {
        return;
    }
    let _ = append_record(directory, &line);
}

/// Produces a shape-only representation suitable for checked-in synthetic fixtures.
///
/// No user or model text, credentials, tool names, tool parameters, or tool results are
/// retained. Only the `type` discriminator for known protocol event families survives.
pub fn sanitized_shape(value: &Value) -> Value {
    shape_value(value, None)
}

fn shape_value(value: &Value, key: Option<&str>) -> Value {
    if key.is_some_and(is_content_or_tool_payload_key) {
        return json!({"kind": "omitted"});
    }
    match value {
        Value::Object(object) => {
            let mut fields = Map::new();
            let mut unknown_field_count = 0;
            for (name, child) in object.iter().take(MAX_OBJECT_FIELDS) {
                let Some(safe_name) = sanitized_field_name(name) else {
                    unknown_field_count += 1;
                    continue;
                };
                let child_shape = if is_credential_key(name) {
                    json!({"kind": "redacted"})
                } else {
                    shape_value(child, Some(name))
                };
                fields.insert(safe_name, child_shape);
            }
            json!({
                "kind": "object",
                "fields": fields,
                "unknown_field_count": unknown_field_count,
                "truncated": object.len() > MAX_OBJECT_FIELDS,
            })
        }
        Value::Array(items) => json!({
            "kind": "array",
            "length": items.len(),
            "items": items
                .iter()
                .take(MAX_ARRAY_ITEMS)
                .map(|item| shape_value(item, None))
                .collect::<Vec<_>>(),
            "truncated": items.len() > MAX_ARRAY_ITEMS,
        }),
        Value::String(text) => match key {
            Some("type") if is_safe_protocol_type(text) => json!({"kind": "string", "value": text}),
            Some("method") if is_http_method(text) => json!({"kind": "string", "value": text}),
            _ => json!({"kind": "string", "omitted": true}),
        },
        Value::Number(_) => json!({"kind": "number"}),
        Value::Bool(_) => json!({"kind": "boolean"}),
        Value::Null => json!({"kind": "null"}),
    }
}

fn is_content_or_tool_payload_key(key: &str) -> bool {
    matches!(
        key.to_ascii_lowercase().replace('-', "_").as_str(),
        "args"
            | "arguments"
            | "parameters"
            | "tool_input"
            | "tool_result"
            | "tool_results"
            | "result"
            | "results"
            | "input"
            | "output"
            | "data"
            | "text"
            | "content"
            | "prompt"
            | "reasoning"
            | "thinking"
            | "answer"
            | "description"
            | "input_schema"
    )
}

fn is_credential_key(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase().replace(['-', '_'], "");
    [
        "authorization",
        "cookie",
        "sessiontoken",
        "accesstoken",
        "refreshtoken",
        "idtoken",
        "token",
        "jwt",
        "ticket",
        "phone",
        "apikey",
        "encryptedkey",
    ]
    .iter()
    .any(|needle| normalized.contains(needle))
}

fn is_safe_protocol_type(value: &str) -> bool {
    value.len() <= 80
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        && (value.starts_with("chat.")
            || value.starts_with("invocation.")
            || matches!(
                value,
                "event.push" | "device.hello" | "device.heartbeat" | "error"
            ))
}

fn is_http_method(value: &str) -> bool {
    matches!(value, "GET" | "POST" | "PUT" | "PATCH" | "DELETE")
}

fn sanitized_field_name(name: &str) -> Option<String> {
    if is_credential_key(name) {
        return Some("[redacted_field]".into());
    }
    const PROTOCOL_KEYS: &[&str] = &[
        "type",
        "event",
        "payload",
        "message",
        "body",
        "parts",
        "seq",
        "success",
        "id",
        "originId",
        "originSeq",
        "originType",
        "eventId",
        "eventType",
        "eventName",
        "name",
        "role",
        "author",
        "authorRole",
        "isFinal",
        "state",
        "status",
        "statusCode",
        "httpStatus",
        "code",
        "error",
        "usage",
        "inputTokens",
        "outputTokens",
        "totalTokens",
        "reasoningTokens",
        "cachedInputTokens",
        "run",
        "runId",
        "messageId",
        "conversationId",
        "threadId",
        "clientMessageId",
        "originClientMessageId",
        "originClientMessageIds",
        "inReplyToClientMessageId",
        "requestClientMessageId",
        "invocationId",
        "capabilityId",
        "deviceId",
        "messageProtocolVersion",
        "clientPlatform",
        "clientType",
        "platform",
        "version",
        "notificationEnabled",
        "clientMachineId",
        "target",
        "surface",
        "isMainChat",
        "bodyType",
        "args",
        "arguments",
        "parameters",
        "tool_input",
        "tool_result",
        "tool_results",
        "result",
        "results",
        "input",
        "output",
        "data",
        "text",
        "content",
        "prompt",
        "reasoning",
        "thinking",
        "answer",
        "description",
        "input_schema",
        "method",
    ];
    PROTOCOL_KEYS.contains(&name).then(|| name.to_owned())
}

fn sanitize_endpoint(endpoint: &str) -> String {
    let safe = endpoint.len() <= 96
        && endpoint.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'/' | b'.' | b' ')
        });
    if safe {
        endpoint.to_owned()
    } else {
        "unknown".into()
    }
}

fn append_record(directory: &Path, line: &[u8]) -> std::io::Result<bool> {
    fs::create_dir_all(directory)?;
    let path = directory.join(RECORD_FILE);
    let Ok(mut sinks) = SINKS.lock() else {
        return Ok(false);
    };
    if !sinks.contains_key(&path) {
        let mut state = SinkState::default();
        if let Ok(file) = File::open(&path) {
            state.bytes = file.metadata()?.len();
            state.records = BufReader::new(file).lines().count();
        }
        sinks.insert(path.clone(), state);
    }
    let state = sinks.get_mut(&path).expect("sink state inserted");
    if state.records >= MAX_RECORDS
        || state.bytes.saturating_add(line.len() as u64) > MAX_FILE_BYTES
    {
        return Ok(false);
    }
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(line)?;
    state.records += 1;
    state.bytes += line.len() as u64;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shape_only_recording_drops_sensitive_payloads_and_caps_output() {
        let frame = json!({
            "type": "event.push",
            "authorization": "Bearer secret-auth",
            "event": {"type": "chat.message_ready.v2", "payload": {
                "message": {"body": {
                    "text": "private prompt and model response",
                    "parts": [{"type": "tool_call", "args": {"path": "private.rs"}}]
                }}
            }},
            "tool_result": {"output": "private tool output"}
        });
        let shape = sanitized_shape(&frame).to_string();
        for private in [
            "secret-auth",
            "private prompt",
            "private.rs",
            "private tool output",
        ] {
            assert!(!shape.contains(private));
        }
        assert!(shape.contains("chat.message_ready.v2"));
        assert!(shape.contains("[redacted_field]"));
        assert!(shape.len() < MAX_RECORD_BYTES);
    }
}

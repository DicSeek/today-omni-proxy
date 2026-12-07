use std::{fmt, time::Duration};

use axum::http::StatusCode;
use reqwest::{Client, Method, RequestBuilder, Response, Url, multipart};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    bridge::prompt_builder::AttachmentPayload,
    config::{GatewayConfig, MsgApiVersion},
    security::redact::{redact_status_text, redact_text},
};

use super::constants;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HttpErrorKind {
    Configuration,
    Transport,
    HttpStatus,
    InvalidResponse,
    Storage,
    Unavailable,
}

#[derive(Clone)]
pub struct TodayHttpError {
    pub kind: HttpErrorKind,
    pub status: Option<StatusCode>,
    pub retry_after: Option<Duration>,
    message: String,
}

impl TodayHttpError {
    pub(crate) fn new(kind: HttpErrorKind, message: &str) -> Self {
        Self {
            kind,
            status: None,
            retry_after: None,
            message: redact_text(message),
        }
    }

    pub(crate) fn invalid(operation: &str) -> Self {
        Self::new(
            HttpErrorKind::InvalidResponse,
            &format!("{operation} returned an invalid response"),
        )
    }

    pub(crate) fn from_response(operation: &str, response: &Response) -> Self {
        let status = response.status();
        let mut error = Self::new(
            HttpErrorKind::HttpStatus,
            &format!("{operation} returned HTTP {}", status.as_u16()),
        );
        error.status = Some(status);
        error.retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| {
                value
                    .parse::<u64>()
                    .ok()
                    .map(Duration::from_secs)
                    .or_else(|| {
                        let at = chrono::DateTime::parse_from_rfc2822(value).ok()?;
                        (at.with_timezone(&chrono::Utc) - chrono::Utc::now())
                            .to_std()
                            .ok()
                    })
            });
        error
    }

    pub(crate) async fn from_response_with_detail(operation: &str, response: Response) -> Self {
        let mut error = Self::from_response(operation, &response);
        let Ok(body) = response.text().await else {
            return error;
        };
        if let Some(detail) = extract_error_detail(&body) {
            let safe = redact_status_text(&detail, std::iter::empty());
            let collapsed = collapse_whitespace(&safe);
            let clipped: String = collapsed.chars().take(240).collect();
            if !clipped.is_empty() {
                error.message = format!("{} ({clipped})", error.message);
            }
        }
        error
    }
}

impl fmt::Display for TodayHttpError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl fmt::Debug for TodayHttpError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TodayHttpError")
            .field("kind", &self.kind)
            .field("status", &self.status)
            .field("retry_after", &self.retry_after)
            .field("message", &self.message)
            .finish()
    }
}

impl std::error::Error for TodayHttpError {}

pub(crate) fn build_client(config: &GatewayConfig) -> Result<Client, TodayHttpError> {
    config
        .validate()
        .map_err(|error| TodayHttpError::new(HttpErrorKind::Configuration, &error.to_string()))?;
    crate::init_crypto_provider();
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_millis(config.ws_connect_timeout_ms))
        .timeout(Duration::from_millis(config.turn_timeout_ms))
        .build()
        .map_err(|_| {
            TodayHttpError::new(
                HttpErrorKind::Configuration,
                "cannot initialize Today HTTP client",
            )
        })
}

pub(crate) async fn send(
    request: RequestBuilder,
    operation: &str,
) -> Result<Response, TodayHttpError> {
    request.send().await.map_err(|error| {
        let detail = if error.is_timeout() {
            "timed out"
        } else {
            "transport failed"
        };
        TodayHttpError::new(HttpErrorKind::Transport, &format!("{operation} {detail}"))
    })
}

pub(crate) async fn response_json(
    response: Response,
    operation: &str,
) -> Result<Value, TodayHttpError> {
    if !response.status().is_success() {
        return Err(TodayHttpError::from_response_with_detail(operation, response).await);
    }
    if response.status() == StatusCode::NO_CONTENT {
        return Ok(Value::Null);
    }
    response
        .json()
        .await
        .map_err(|_| TodayHttpError::invalid(operation))
}

#[derive(Clone)]
pub struct TodayHttpClient {
    client: Client,
    base: String,
    app_version: String,
    msg_api_version: MsgApiVersion,
}

pub struct WsTicket {
    pub ticket: String,
    pub websocket_url: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeviceRegistration {
    name: String,
    client_platform: &'static str,
    client_type: &'static str,
    platform: &'static str,
    version: &'static str,
    notification_enabled: bool,
    client_machine_id: String,
}

impl DeviceRegistration {
    pub fn connector(client_machine_id: String) -> Self {
        Self {
            name: "Codex Workspace Connector".into(),
            client_platform: "linux",
            client_type: "linux-connector",
            platform: "linux",
            version: "2.0.0",
            notification_enabled: false,
            client_machine_id,
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum MessagePart {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "file")]
    File {
        #[serde(rename = "fileRef")]
        file_ref: Value,
    },
}

#[derive(Clone)]
pub struct SendMessage {
    pub client_message_id: String,
    pub conversation_id: Option<String>,
    pub parts: Vec<MessagePart>,
}

#[derive(Default)]
pub struct MessageReceipt {
    pub conversation_id: Option<String>,
    pub run_id: Option<String>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PricingStatus {
    pub plan: Value,
    pub usage: PricingUsage,
    pub reset_at: Value,
    #[serde(alias = "modelOptions", alias = "availableModels")]
    pub models: Vec<Value>,
    #[serde(alias = "modelOptionId", alias = "activeModelOptionId")]
    pub active_model_id: Option<String>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct PricingUsage {
    pub progress: f64,
}

impl TodayHttpClient {
    pub fn new(config: &GatewayConfig) -> Result<Self, TodayHttpError> {
        Ok(Self {
            client: build_client(config)?,
            base: config.api_base_url.trim_end_matches('/').into(),
            app_version: config.app_version.clone(),
            msg_api_version: config.msg_api_version,
        })
    }

    fn request(
        &self,
        method: Method,
        path: &str,
        jwt: &str,
        device_id: Option<&str>,
    ) -> Result<RequestBuilder, TodayHttpError> {
        let headers =
            constants::request_headers(&self.app_version, Some(jwt), device_id).map_err(|_| {
                TodayHttpError::new(
                    HttpErrorKind::Configuration,
                    "invalid Today request headers",
                )
            })?;
        Ok(self
            .client
            .request(method, format!("{}{path}", self.base))
            .headers(headers))
    }

    pub async fn create_ws_ticket(
        &self,
        jwt: &str,
        device_id: &str,
    ) -> Result<WsTicket, TodayHttpError> {
        let operation = "create WebSocket ticket";
        let response = send(
            self.request(Method::POST, constants::WS_TICKET, jwt, Some(device_id))?
                .json(&json!({"deviceId": device_id})),
            operation,
        )
        .await?;
        let header_url = response
            .headers()
            .get("x-websocket-url")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let value = response_json(response, operation).await?;
        let data = value.get("data").unwrap_or(&value);
        let ticket = string_from(data, &["ticket", "wsTicket"])
            .filter(|ticket| !ticket.is_empty())
            .ok_or_else(|| TodayHttpError::invalid(operation))?;
        Ok(WsTicket {
            ticket,
            websocket_url: header_url.or_else(|| string_from(data, &["websocketUrl", "wsUrl"])),
        })
    }

    pub async fn register_device(
        &self,
        jwt: &str,
        registration: &DeviceRegistration,
    ) -> Result<String, TodayHttpError> {
        let operation = "register connector device";
        let response = send(
            self.request(Method::POST, constants::DEVICES, jwt, None)?
                .json(registration),
            operation,
        )
        .await?;
        let value = response_json(response, operation).await?;
        let data = value.get("data").unwrap_or(&value);
        string_from(data.get("device").unwrap_or(data), &["id", "deviceId"])
            .filter(|id| !id.is_empty())
            .ok_or_else(|| TodayHttpError::invalid(operation))
    }

    pub async fn put_device_tools(
        &self,
        jwt: &str,
        device_id: &str,
        catalog: &Value,
    ) -> Result<(), TodayHttpError> {
        let operation = "synchronize connector tools";
        let mut url = Url::parse(&format!("{}{}", self.base, constants::DEVICES))
            .map_err(|_| TodayHttpError::invalid(operation))?;
        url.path_segments_mut()
            .map_err(|_| TodayHttpError::invalid(operation))?
            .push(device_id)
            .push("tools");
        let headers = constants::request_headers(&self.app_version, Some(jwt), Some(device_id))
            .map_err(|_| {
                TodayHttpError::new(HttpErrorKind::Configuration, "invalid connector headers")
            })?;
        let response = send(
            self.client.put(url).headers(headers).json(catalog),
            operation,
        )
        .await?;
        success(response, operation).await
    }

    pub async fn send_message(
        &self,
        jwt: &str,
        device_id: &str,
        message: &SendMessage,
    ) -> Result<MessageReceipt, TodayHttpError> {
        let operation = "send message";
        let (path, payload) = match self.msg_api_version {
            MsgApiVersion::V1 => {
                let parts: Vec<Value> = message
                    .parts
                    .iter()
                    .map(|part| {
                        let id = Uuid::new_v4().to_string();
                        match part {
                            MessagePart::Text { text } => json!({
                                "id": id,
                                "type": "text",
                                "text": text,
                            }),
                            MessagePart::File { file_ref } => json!({
                                "id": id,
                                "type": "file",
                                "fileRef": file_ref,
                            }),
                        }
                    })
                    .collect();
                let payload = if let Some(conversation_id) = &message.conversation_id {
                    json!({
                        "isMainChat": false,
                        "conversationId": conversation_id,
                        "clientMessageId": message.client_message_id,
                        "body": {"parts": parts},
                    })
                } else {
                    json!({
                        "clientMessageId": message.client_message_id,
                        "body": {"parts": parts},
                        "target": {"type": "new_task", "surface": "task_panel"},
                    })
                };
                (constants::MESSAGES_V1, payload)
            }
            MsgApiVersion::V3 => {
                if message
                    .parts
                    .iter()
                    .any(|part| matches!(part, MessagePart::File { .. }))
                {
                    return Err(TodayHttpError::new(
                        HttpErrorKind::InvalidResponse,
                        "send message v3 does not support file attachments",
                    ));
                }
                let text = message
                    .parts
                    .iter()
                    .filter_map(|part| match part {
                        MessagePart::Text { text } => Some(text.as_str()),
                        MessagePart::File { .. } => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n\n");
                let mut payload = json!({
                    "clientMessageId": message.client_message_id,
                    "bodyType": "text",
                    "body": {"text": text},
                });
                if let Some(conversation_id) = &message.conversation_id {
                    payload["conversationId"] = json!(conversation_id);
                }
                (constants::MESSAGES_V3, payload)
            }
        };
        let response = send(
            self.request(Method::POST, path, jwt, Some(device_id))?
                .json(&payload),
            operation,
        )
        .await?;
        if !response.status().is_success() {
            return Err(TodayHttpError::from_response_with_detail(operation, response).await);
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|_| TodayHttpError::invalid(operation))?;
        let value = if bytes.iter().all(u8::is_ascii_whitespace) {
            Value::Null
        } else {
            serde_json::from_slice::<Value>(&bytes)
                .map_err(|_| TodayHttpError::invalid(operation))?
        };
        let data = value.get("data").unwrap_or(&value);
        Ok(MessageReceipt {
            conversation_id: string_from(data, &["conversationId"])
                .or_else(|| string_from(&data["conversation"], &["id"]))
                .or_else(|| string_from(&data["message"], &["conversationId"]))
                .or_else(|| message.conversation_id.clone()),
            run_id: string_from(data, &["runId"]).or_else(|| string_from(&data["run"], &["id"])),
        })
    }

    pub async fn upload_file(
        &self,
        jwt: &str,
        device_id: &str,
        file: &AttachmentPayload,
    ) -> Result<Value, TodayHttpError> {
        let operation = "upload context attachment";
        let part = multipart::Part::bytes(file.content.as_bytes().to_vec())
            .file_name(file.filename.clone())
            .mime_str("text/markdown")
            .map_err(|_| TodayHttpError::invalid(operation))?;
        let response = send(
            self.request(Method::POST, constants::FILES, jwt, Some(device_id))?
                .multipart(
                    multipart::Form::new()
                        .text("source", "chat")
                        .text("purpose", "chat_attachment")
                        .part("file", part),
                ),
            operation,
        )
        .await?;
        let value = response_json(response, operation).await?;
        let data = value.get("data").unwrap_or(&value);
        data["uploadedFile"]
            .get("fileRef")
            .or_else(|| data["file"].get("fileRef"))
            .filter(|value| !value.is_null())
            .cloned()
            .ok_or_else(|| TodayHttpError::invalid(operation))
    }

    pub async fn list_conversation_messages(
        &self,
        jwt: &str,
        device_id: &str,
        conversation_id: &str,
    ) -> Result<Vec<Value>, TodayHttpError> {
        let operation = "list conversation messages";
        let response = send(
            self.request(
                Method::GET,
                constants::CONVERSATION_MESSAGES,
                jwt,
                Some(device_id),
            )?
            .query(&[("conversationId", conversation_id)]),
            operation,
        )
        .await?;
        let value = response_json(response, operation).await?;
        let data = value.get("data").unwrap_or(&value);
        data.as_array()
            .or_else(|| data["messages"].as_array())
            .or_else(|| data["items"].as_array())
            .cloned()
            .ok_or_else(|| TodayHttpError::invalid(operation))
    }

    pub async fn switch_model_option(
        &self,
        jwt: &str,
        model_id: &str,
    ) -> Result<(), TodayHttpError> {
        let operation = "switch model option";
        let response = send(
            self.request(Method::PUT, constants::MODEL_OPTION, jwt, None)?
                .json(&json!({"optionId": model_id})),
            operation,
        )
        .await?;
        success(response, operation).await
    }

    pub async fn get_pricing_status(&self, jwt: &str) -> Result<PricingStatus, TodayHttpError> {
        let value = self.get_pricing(jwt, constants::PRICING_STATUS).await?;
        parse_pricing_status(&value)
    }

    pub async fn get_pricing_resets(&self, jwt: &str) -> Result<Value, TodayHttpError> {
        self.get_pricing(jwt, constants::PRICING_RESETS).await
    }

    async fn get_pricing(&self, jwt: &str, path: &str) -> Result<Value, TodayHttpError> {
        let operation = "get pricing information";
        let response = send(self.request(Method::GET, path, jwt, None)?, operation).await?;
        response_json(response, operation).await
    }
}

async fn success(response: Response, operation: &str) -> Result<(), TodayHttpError> {
    if response.status().is_success() {
        Ok(())
    } else {
        Err(TodayHttpError::from_response_with_detail(operation, response).await)
    }
}

fn extract_error_detail(body: &str) -> Option<String> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        let code_from = |obj: &Value| {
            ["code", "errorCode"].iter().find_map(|key| {
                let field = obj.get(*key)?;
                if let Some(s) = field.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    Some(s.to_owned())
                } else if let Some(n) = field.as_i64() {
                    Some(n.to_string())
                } else {
                    field.as_u64().map(|n| n.to_string())
                }
            })
        };
        let msg_from = |obj: &Value| {
            ["message", "msg", "detail", "error_description"]
                .iter()
                .find_map(|key| {
                    obj.get(*key)
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                })
        };
        let (code, msg) = if let Some(err_str) = value
            .get("error")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            (code_from(&value), Some(err_str.to_owned()))
        } else {
            let root = value.get("error").unwrap_or(&value);
            let code = code_from(root).or_else(|| code_from(&value));
            let msg = msg_from(root).or_else(|| msg_from(&value));
            (code, msg)
        };
        let formatted = match (code, msg) {
            (Some(c), Some(m)) => Some(format!("{c}: {m}")),
            (Some(c), None) => Some(c),
            (None, Some(m)) => Some(m),
            (None, None) => None,
        };
        return formatted.or_else(|| {
            Some(serde_json::to_string(&value).unwrap_or_else(|_| trimmed.to_owned()))
        });
    }
    Some(trimmed.to_owned())
}

fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) fn parse_pricing_status(value: &Value) -> Result<PricingStatus, TodayHttpError> {
    let data = value.get("data").unwrap_or(value);
    let status = data.get("status").filter(|v| v.is_object()).unwrap_or(data);
    if !status.is_object() {
        return Err(TodayHttpError::invalid("pricing status"));
    }

    let plan = status
        .get("display")
        .and_then(|display| display.get("title"))
        .filter(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
        .cloned()
        .or_else(|| status.get("plan").cloned())
        .unwrap_or(Value::Null);

    let usage = PricingUsage {
        progress: parse_usage_progress(status.get("usage")),
    };

    let reset_at = [
        status.get("usage").and_then(|u| u.get("resetAt")),
        status.get("resetAt"),
        status.get("currentPeriodEndAt"),
        status.get("entitlementEndsAt"),
    ]
    .into_iter()
    .flatten()
    .find(|v| !v.is_null() && v.as_str().is_none_or(|s| !s.trim().is_empty()))
    .cloned()
    .unwrap_or(Value::Null);

    let (models, mut active_model_id) = parse_model_options(status);
    if active_model_id.is_none() {
        active_model_id = string_from(
            status,
            &["activeModelId", "modelOptionId", "activeModelOptionId"],
        )
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    }

    Ok(PricingStatus {
        plan,
        usage,
        reset_at,
        models,
        active_model_id,
    })
}

fn parse_usage_progress(usage: Option<&Value>) -> f64 {
    let Some(usage) = usage.filter(|v| v.is_object()) else {
        return 0.0;
    };
    let raw = usage
        .get("progress")
        .and_then(Value::as_f64)
        .or_else(|| usage.get("usedPercent").and_then(Value::as_f64))
        .or_else(|| {
            usage
                .get("items")
                .and_then(Value::as_array)
                .and_then(|items| items.first())
                .and_then(|item| item.get("usedPercent"))
                .and_then(Value::as_f64)
        })
        .unwrap_or(0.0);
    if !raw.is_finite() {
        return 0.0;
    }
    let is_percent_scale = usage.get("progressText").is_some()
        || usage.get("breakdown").is_some()
        || usage.get("items").is_some()
        || usage.get("usedPercent").is_some()
        || raw > 1.0;
    let normalized = if is_percent_scale { raw / 100.0 } else { raw };
    normalized.clamp(0.0, 1.0)
}

fn is_option_unavailable(item: &Value) -> bool {
    item.get("disabled").and_then(Value::as_bool) == Some(true)
        || item.get("locked").and_then(Value::as_bool) == Some(true)
        || item.get("available").and_then(Value::as_bool) == Some(false)
}

fn filter_model_options(items: &[Value]) -> Vec<Value> {
    items
        .iter()
        .filter(|item| !is_option_unavailable(item))
        .cloned()
        .collect()
}

fn parse_model_options(status: &Value) -> (Vec<Value>, Option<String>) {
    if let Some(model_options) = status.get("modelOptions").and_then(Value::as_object) {
        let raw_options = model_options.get("options").and_then(Value::as_array);
        let selected = model_options
            .get("selectedOptionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .filter(|selected_id| {
                raw_options.is_none_or(|items| {
                    !items.iter().any(|item| {
                        is_option_unavailable(item)
                            && ["id", "optionId", "modelId"].iter().any(|field| {
                                item.get(*field)
                                    .and_then(Value::as_str)
                                    .is_some_and(|id| id.trim() == *selected_id)
                            })
                    })
                })
            })
            .map(str::to_owned);
        let models = raw_options
            .map(|items| filter_model_options(items))
            .unwrap_or_default();
        return (models, selected);
    }

    for key in ["models", "modelOptions", "availableModels"] {
        if let Some(items) = status.get(key).and_then(Value::as_array) {
            return (filter_model_options(items), None);
        }
    }

    (Vec::new(), None)
}

pub(crate) fn string_from(value: &Value, fields: &[&str]) -> Option<String> {
    fields
        .iter()
        .find_map(|field| value.get(field).and_then(Value::as_str))
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use axum::{Router, http::StatusCode, routing::post};
    use tokio::net::TcpListener;

    use super::*;

    async fn send_with_mock_error(status: StatusCode, body: &'static str) -> TodayHttpError {
        let app = Router::new().route(
            constants::MESSAGES_V1,
            post(move || async move { (status, body) }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let config = GatewayConfig {
            api_base_url: format!("http://{addr}"),
            auth_base_url: format!("http://{addr}"),
            ws_base_url: format!("ws://{addr}"),
            ..GatewayConfig::default()
        };
        let client = TodayHttpClient::new(&config).unwrap();
        let err = client
            .send_message(
                "jwt-test",
                "dev-test",
                &SendMessage {
                    client_message_id: "msg-1".into(),
                    conversation_id: None,
                    parts: vec![MessagePart::Text {
                        text: "hello".into(),
                    }],
                },
            )
            .await
            .err()
            .expect("mock server should return HTTP error");
        server.abort();
        err
    }

    #[tokio::test]
    async fn send_message_error_extracts_nested_json_error_code_and_message() {
        let err = send_with_mock_error(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"code":"INVALID_PAYLOAD","message":"target is invalid\n  please check"}}"#,
        )
        .await;
        assert_eq!(err.status, Some(StatusCode::BAD_REQUEST));
        assert_eq!(
            err.to_string(),
            "send message returned HTTP 400 (INVALID_PAYLOAD: target is invalid please check)"
        );
    }

    #[tokio::test]
    async fn send_message_error_extracts_numeric_code_and_msg() {
        let err = send_with_mock_error(
            StatusCode::BAD_REQUEST,
            r#"{"code":40012,"msg":"model option is not enabled"}"#,
        )
        .await;
        assert_eq!(
            err.to_string(),
            "send message returned HTTP 400 (40012: model option is not enabled)"
        );
    }

    #[tokio::test]
    async fn send_message_error_falls_back_to_plain_text_body() {
        let err = send_with_mock_error(
            StatusCode::BAD_REQUEST,
            "bad request:\n  missing target field",
        )
        .await;
        assert_eq!(
            err.to_string(),
            "send message returned HTTP 400 (bad request: missing target field)"
        );
    }

    #[tokio::test]
    async fn send_message_error_redacts_sensitive_tokens_and_phone_numbers() {
        let err = send_with_mock_error(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"code":"AUTH_ERR","message":"rejected Bearer secret-bearer-val token=secret-tok-val eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjMifQ.sig_val_123 for +86 13800138000"}}"#,
        )
        .await;
        let rendered = err.to_string();
        assert!(rendered.starts_with("send message returned HTTP 400 (AUTH_ERR:"));
        assert!(rendered.contains("[REDACTED]"));
        assert!(!rendered.contains("secret-bearer-val"));
        assert!(!rendered.contains("secret-tok-val"));
        assert!(!rendered.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert!(!rendered.contains("13800138000"));
    }

    #[tokio::test]
    async fn send_message_v1_and_v3_and_upload_match_live_protocol() {
        use std::sync::{Arc, Mutex};

        use axum::{
            Json,
            extract::{Multipart, State},
            http::HeaderMap,
        };

        #[derive(Default)]
        struct Captured {
            v1_headers: Vec<(String, String)>,
            v1_bodies: Vec<Value>,
            v3_bodies: Vec<Value>,
            upload_fields: Vec<(String, String)>,
        }

        let captured = Arc::new(Mutex::new(Captured::default()));
        let app = Router::new()
            .route(
                constants::MESSAGES_V1,
                post(
                    |State(state): State<Arc<Mutex<Captured>>>,
                     headers: HeaderMap,
                     Json(body): Json<Value>| async move {
                        let mut guard = state.lock().unwrap();
                        guard.v1_headers = headers
                            .iter()
                            .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
                            .collect();
                        guard.v1_bodies.push(body);
                        Json(json!({"conversationId": "conv-1", "runId": "run-1"}))
                    },
                ),
            )
            .route(
                constants::MESSAGES_V3,
                post(
                    |State(state): State<Arc<Mutex<Captured>>>, Json(body): Json<Value>| async move {
                        state.lock().unwrap().v3_bodies.push(body);
                        Json(json!({"conversationId": "conv-3", "runId": "run-3"}))
                    },
                ),
            )
            .route(
                constants::FILES,
                post(
                    |State(state): State<Arc<Mutex<Captured>>>, mut multipart: Multipart| async move {
                        while let Ok(Some(field)) = multipart.next_field().await {
                            let name = field.name().unwrap_or_default().to_owned();
                            let value = field.text().await.unwrap_or_default();
                            state.lock().unwrap().upload_fields.push((name, value));
                        }
                        Json(json!({"file": {"fileRef": "ref-from-file-key"}}))
                    },
                ),
            )
            .with_state(captured.clone());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let mut config = GatewayConfig {
            api_base_url: format!("http://{addr}"),
            auth_base_url: format!("http://{addr}"),
            ws_base_url: format!("ws://{addr}"),
            ..GatewayConfig::default()
        };
        let v1_client = TodayHttpClient::new(&config).unwrap();
        v1_client
            .send_message(
                "jwt-test",
                "dev-test",
                &SendMessage {
                    client_message_id: "cmid-1".into(),
                    conversation_id: None,
                    parts: vec![MessagePart::Text {
                        text: "hello v1".into(),
                    }],
                },
            )
            .await
            .unwrap();
        v1_client
            .send_message(
                "jwt-test",
                "dev-test",
                &SendMessage {
                    client_message_id: "cmid-2".into(),
                    conversation_id: Some("conv-1".into()),
                    parts: vec![MessagePart::Text {
                        text: "follow up".into(),
                    }],
                },
            )
            .await
            .unwrap();

        let uploaded = v1_client
            .upload_file(
                "jwt-test",
                "dev-test",
                &AttachmentPayload {
                    filename: "context.md".into(),
                    content: "doc".into(),
                },
            )
            .await
            .unwrap();
        assert_eq!(uploaded, json!("ref-from-file-key"));

        config.msg_api_version = MsgApiVersion::V3;
        let v3_client = TodayHttpClient::new(&config).unwrap();
        v3_client
            .send_message(
                "jwt-test",
                "dev-test",
                &SendMessage {
                    client_message_id: "cmid-3".into(),
                    conversation_id: None,
                    parts: vec![
                        MessagePart::Text {
                            text: "part1".into(),
                        },
                        MessagePart::Text {
                            text: "part2".into(),
                        },
                    ],
                },
            )
            .await
            .unwrap();

        server.abort();
        let guard = captured.lock().unwrap();
        assert!(
            guard
                .v1_headers
                .iter()
                .any(|(k, v)| k == "accept" && v == "application/json")
        );
        assert!(
            guard
                .v1_headers
                .iter()
                .any(|(k, v)| k == "x-client-capabilities" && v == constants::CLIENT_CAPABILITIES)
        );

        let first_v1 = &guard.v1_bodies[0];
        assert_eq!(
            first_v1["target"],
            json!({"type": "new_task", "surface": "task_panel"})
        );
        assert!(first_v1.get("isMainChat").is_none());
        assert!(
            first_v1["body"]["parts"][0]["id"]
                .as_str()
                .is_some_and(|id| !id.is_empty())
        );

        let second_v1 = &guard.v1_bodies[1];
        assert_eq!(second_v1["isMainChat"], json!(false));
        assert_eq!(second_v1["conversationId"], json!("conv-1"));
        assert!(second_v1.get("target").is_none());

        let v3 = &guard.v3_bodies[0];
        assert_eq!(v3["bodyType"], json!("text"));
        assert_eq!(v3["body"]["text"], json!("part1\n\npart2"));
        assert!(v3.get("target").is_none());
        assert!(v3.get("isMainChat").is_none());

        assert!(
            guard
                .upload_fields
                .iter()
                .any(|(k, v)| k == "source" && v == "chat")
        );
        assert!(
            guard
                .upload_fields
                .iter()
                .any(|(k, v)| k == "purpose" && v == "chat_attachment")
        );
    }

    #[tokio::test]
    async fn send_message_v3_rejects_file_attachments() {
        let config = GatewayConfig {
            msg_api_version: MsgApiVersion::V3,
            ..GatewayConfig::default()
        };
        let client = TodayHttpClient::new(&config).unwrap();
        let err = client
            .send_message(
                "jwt-test",
                "dev-test",
                &SendMessage {
                    client_message_id: "cmid-v3-file".into(),
                    conversation_id: None,
                    parts: vec![
                        MessagePart::Text {
                            text: "hello".into(),
                        },
                        MessagePart::File {
                            file_ref: json!("file-ref-1"),
                        },
                    ],
                },
            )
            .await
            .err()
            .expect("v3 should reject file attachments");
        assert_eq!(err.kind, HttpErrorKind::InvalidResponse);
        assert!(
            err.to_string()
                .contains("v3 does not support file attachments")
        );
    }

    #[test]
    fn parse_pricing_status_unwraps_data_status_model_options_and_normalizes_usage() {
        let payload = json!({
            "data": {
                "status": {
                    "plan": { "id": "pro" },
                    "display": { "title": "Pro" },
                    "usage": {
                        "progress": 42.5,
                        "progressText": "42.5%",
                        "resetAt": "2030-05-01T00:00:00Z"
                    },
                    "modelOptions": {
                        "selectedOptionId": "model.minimax-m4",
                        "options": [
                            { "id": "mode.power", "disabled": false },
                            { "id": "model.locked", "locked": true },
                            { "id": "model.disabled", "disabled": true },
                            { "id": "model.unavail", "available": false },
                            { "id": "model.glm-5.4", "disabled": false }
                        ]
                    }
                }
            }
        });
        let parsed = parse_pricing_status(&payload).unwrap();
        assert_eq!(parsed.plan, json!("Pro"));
        assert!((parsed.usage.progress - 0.425).abs() < 1e-9);
        assert_eq!(parsed.reset_at, json!("2030-05-01T00:00:00Z"));
        assert_eq!(parsed.active_model_id.as_deref(), Some("model.minimax-m4"));
        let ids: Vec<_> = parsed
            .models
            .iter()
            .filter_map(|v| v.get("id").and_then(Value::as_str))
            .collect();
        assert_eq!(ids, ["mode.power", "model.glm-5.4"]);
    }

    #[test]
    fn parse_pricing_status_excludes_all_unavailable_options() {
        let payload = json!({
            "data": {
                "status": {
                    "usage": { "usedPercent": 100 },
                    "modelOptions": {
                        "options": [
                            { "id": "model.a", "disabled": true },
                            { "id": "model.b", "locked": true }
                        ]
                    }
                }
            }
        });
        let parsed = parse_pricing_status(&payload).unwrap();
        assert!((parsed.usage.progress - 1.0).abs() < 1e-9);
        assert!(parsed.models.is_empty());
    }
}

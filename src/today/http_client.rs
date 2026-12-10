use std::{fmt, sync::Arc, time::Duration};

use super::request_control::{RequestControl, estimate_text_tokens, estimate_utf8_bytes_tokens};
use axum::http::StatusCode;
use reqwest::{Client, Method, RequestBuilder, Response, Url, header::HeaderMap, multipart};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    bridge::{
        media::MAX_IMAGE_BYTES,
        prompt_builder::{AttachmentKind, AttachmentPayload},
    },
    config::{GatewayConfig, MsgApiVersion},
    diagnostics::recording::{self, Direction, Transport},
    security::redact::{redact_status_text, redact_text},
};

use super::constants;
use super::stealth::{ClientOs, DevicePersona};

pub(crate) const LOCAL_TPM_LIMIT_EXCEEDED_PREFIX: &str =
    "local upstream TPM limit exceeded by single request";

pub(crate) fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get("retry-after")?.to_str().ok()?.trim();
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
}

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
    pub enforcement: bool,
    message: String,
}

impl TodayHttpError {
    pub(crate) fn new(kind: HttpErrorKind, message: &str) -> Self {
        Self {
            kind,
            status: None,
            retry_after: None,
            enforcement: false,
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
        // Protocol provenance:
        // - `Retry-After` accepts either delta-seconds or an RFC 2822 date, as
        //   implemented here; absent or invalid values leave the delay unset.
        // - This is local client policy, not a claim about a captured Today response.
        error.retry_after = parse_retry_after(response.headers());
        error
    }

    pub(crate) async fn from_response_with_detail_and_secrets(
        operation: &str,
        response: Response,
        secrets: &[&str],
    ) -> Self {
        let mut error = Self::from_response(operation, &response);
        let Ok(body) = limited_body(response).await else {
            return error;
        };
        if let Ok(value) = serde_json::from_slice::<Value>(&body) {
            recording::record_frame(Transport::Http, Direction::Inbound, operation, &value);
        }
        let body = String::from_utf8_lossy(&body).into_owned();
        error.enforcement = enforcement_signal(&body);
        if let Some(detail) = extract_error_detail(&body) {
            let safe = redact_status_text(&detail, secrets.iter().copied());
            if safe == "[REDACTED]" {
                error.message = safe;
            } else {
                let collapsed = collapse_whitespace(&safe);
                let clipped: String = collapsed.chars().take(240).collect();
                if !clipped.is_empty() {
                    error.message = format!("{} ({clipped})", error.message);
                }
            }
        }
        error
    }
}

pub(crate) fn enforcement_signal(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    [
        "captcha",
        "cf-chl-",
        "challenge",
        "challenge_required",
        "challenge required",
        "banned",
        "account restriction",
        "account restricted",
        "temporarily blocked",
        "account banned",
        "account is banned",
        "account has been banned",
        "account_banned",
        "account suspended",
        "account disabled",
        "封禁",
        "封号",
        "账号受限",
        "风控",
        "人机验证",
    ]
    .iter()
    .any(|signal| message.contains(signal))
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
    build_account_client(config, config.upstream_proxy.as_deref())
}

pub(crate) fn build_account_client(
    config: &GatewayConfig,
    proxy: Option<&str>,
) -> Result<Client, TodayHttpError> {
    build_client_with_jar(config, proxy, Arc::new(reqwest::cookie::Jar::default()))
}

pub(crate) fn build_client_with_jar(
    config: &GatewayConfig,
    proxy: Option<&str>,
    jar: Arc<reqwest::cookie::Jar>,
) -> Result<Client, TodayHttpError> {
    build_client_for_identity(config, proxy, jar, proxy.unwrap_or("process"))
}

/// Builds one client for one identity.
///
/// The identity selects the transport profile, so two accounts issuing the same request
/// body do not present the same TLS and HTTP/2 shape. The client is cached per account
/// upstream, which keeps the profile stable for the life of that account.
pub(crate) fn build_client_for_identity(
    config: &GatewayConfig,
    proxy: Option<&str>,
    jar: Arc<reqwest::cookie::Jar>,
    identity: &str,
) -> Result<Client, TodayHttpError> {
    config
        .validate()
        .map_err(|error| TodayHttpError::new(HttpErrorKind::Configuration, &error.to_string()))?;
    crate::init_crypto_provider();

    let mut builder = Client::builder()
        .no_proxy()
        .cookie_provider(jar)
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_millis(config.ws_connect_timeout_ms))
        .timeout(Duration::from_millis(config.turn_timeout_ms));
    if let Some(proxy) = proxy {
        builder = builder.proxy(reqwest::Proxy::all(proxy).map_err(|_| {
            TodayHttpError::new(HttpErrorKind::Configuration, "invalid upstream proxy")
        })?);
    }
    let stealth = super::stealth::global();
    if stealth.enabled() {
        builder = super::stealth::wire::apply(stealth.wire(), builder, stealth.wire_roll(identity))
            .map_err(|_| {
                TodayHttpError::new(
                    HttpErrorKind::Configuration,
                    "cannot initialize the TLS fingerprint profile",
                )
            })?;
    }
    builder.build().map_err(|_| {
        TodayHttpError::new(
            HttpErrorKind::Configuration,
            "cannot initialize Today HTTP client",
        )
    })
}

/// Payload size the rhythm is drawn for when the caller cannot state one.
///
/// The gate admits a request before its body is serialized, so the layer uses the size of
/// a typical turn instead of pretending to know the exact one.
const ADMISSION_PAYLOAD_HINT: usize = 512;

/// Operations whose body a person typed, and only those inherit a human gap.
fn paced_payload(operation: &str) -> bool {
    matches!(operation, "send message" | "upload chat attachment")
}

pub(crate) async fn send_with_secrets(
    request: RequestBuilder,
    operation: &str,
    control: &Arc<RequestControl>,
    secrets: &[&str],
) -> Result<Response, TodayHttpError> {
    // The JWT in the secret list is the only account anchor this layer has; the governor
    // already maps it to an account for client and cookie routing.
    let identity = secrets
        .first()
        .copied()
        .and_then(|secret| control.account_for_jwt(secret));
    // A message a person types carries the rhythm; connector machinery does not.
    let permit = if paced_payload(operation) {
        control
            .acquire_paced(identity.as_deref(), ADMISSION_PAYLOAD_HINT)
            .await?
    } else {
        control.acquire().await?
    };
    let result = request.send().await;
    let retry_after = result
        .as_ref()
        .ok()
        .and_then(|response| TodayHttpError::from_response(operation, response).retry_after);
    control
        .record(
            identity.as_deref(),
            result.as_ref().map(|r| r.status()).map_err(|_| ()),
            retry_after,
            false,
        )
        .await;
    let mut response = result.map_err(|error| {
        let detail = if error.is_timeout() {
            "timed out"
        } else {
            "transport failed"
        };
        TodayHttpError::new(HttpErrorKind::Transport, &format!("{operation} {detail}"))
    })?;
    if response.status().is_client_error() || response.status().is_server_error() {
        let error =
            TodayHttpError::from_response_with_detail_and_secrets(operation, response, secrets)
                .await;
        if error.enforcement {
            control
                .record(
                    identity.as_deref(),
                    Ok(StatusCode::FORBIDDEN),
                    error.retry_after,
                    true,
                )
                .await;
        }
        return Err(error);
    }
    let status = response.status();
    let headers = response.headers().clone();
    let body = limited_body(response).await?;
    let text = String::from_utf8_lossy(&body);
    let html = headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("text/html"));
    let enforcement = if html {
        enforcement_signal(&text)
    } else if let Ok(value) = serde_json::from_slice::<Value>(&body) {
        value
            .get("error")
            .is_some_and(|error| enforcement_signal(&error.to_string()))
            || value.get("success") == Some(&Value::Bool(false)) && enforcement_signal(&text)
    } else {
        false
    };
    if enforcement {
        control
            .record(identity.as_deref(), Ok(StatusCode::FORBIDDEN), None, true)
            .await;
        let mut error = TodayHttpError::new(
            HttpErrorKind::HttpStatus,
            "Today requires account verification or has restricted this account",
        );
        error.status = Some(StatusCode::FORBIDDEN);
        error.enforcement = true;
        return Err(error);
    }
    let mut buffered = axum::http::Response::new(body);
    *buffered.status_mut() = status;
    *buffered.headers_mut() = headers;
    response = Response::from(buffered);
    response.extensions_mut().insert(Arc::new(permit));
    Ok(response)
}

async fn limited_body(mut response: Response) -> Result<Vec<u8>, TodayHttpError> {
    const LIMIT: usize = 8 * 1024 * 1024;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| {
        TodayHttpError::new(
            HttpErrorKind::Transport,
            "Today response body transport failed",
        )
    })? {
        if chunk.len() > LIMIT.saturating_sub(bytes.len()) {
            return Err(TodayHttpError::new(
                HttpErrorKind::InvalidResponse,
                "Today response body exceeded 8 MiB limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(crate) async fn response_json_with_secrets(
    response: Response,
    operation: &str,
    secrets: &[&str],
) -> Result<Value, TodayHttpError> {
    if !response.status().is_success() {
        return Err(TodayHttpError::from_response_with_detail_and_secrets(
            operation, response, secrets,
        )
        .await);
    }
    if response.status() == StatusCode::NO_CONTENT {
        return Ok(Value::Null);
    }
    let value = response
        .json::<Value>()
        .await
        .map_err(|_| TodayHttpError::invalid(operation))?;
    recording::record_frame(Transport::Http, Direction::Inbound, operation, &value);
    Ok(value)
}

#[derive(Clone)]
pub struct TodayHttpClient {
    pub(crate) control: Arc<RequestControl>,
    client: Client,
    config: GatewayConfig,
    base: String,
    app_version: String,
    msg_api_version: MsgApiVersion,
    output_token_reserve: u64,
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
    client_type: String,
    platform: &'static str,
    version: String,
    notification_enabled: bool,
    client_machine_id: String,
}

impl DeviceRegistration {
    /// Registers the persona of one account slot.
    ///
    /// Name and machine id come from the persona, so a slot keeps the same identity across
    /// restarts; platform and client type come from the process OS, so registration, REST
    /// headers and the WebSocket handshake cannot disagree on them.
    pub fn from_persona(persona: &DevicePersona, os: ClientOs, app_version: &str) -> Self {
        Self {
            name: persona.device_name.clone(),
            client_platform: os.as_str(),
            client_type: os.client_type(),
            platform: os.as_str(),
            version: app_version.to_owned(),
            notification_enabled: false,
            client_machine_id: persona.machine_id.clone(),
        }
    }

    /// The registration payload this gateway sent before personas existed.
    ///
    /// Rollback has to restore the identity the upstream already knows, not merely stop
    /// deriving a new one: the machine id keeps its old shape and the display name keeps
    /// its bracketed suffix.
    pub fn legacy(client_machine_id: String) -> Self {
        let os = std::env::consts::OS;
        let suffix: String = client_machine_id
            .chars()
            .rev()
            .take(12)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        Self {
            name: format!("Codex Workspace Connector [{suffix}]"),
            client_platform: os,
            client_type: format!("{os}-connector"),
            platform: os,
            version: GatewayConfig::default().app_version,
            notification_enabled: false,
            client_machine_id,
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum MessagePart {
    Text {
        text: String,
    },
    File {
        #[serde(rename = "uploadedFile")]
        uploaded_file: Value,
    },
    Image {
        #[serde(rename = "uploadedFile")]
        uploaded_file: Value,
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
            config: config.clone(),
            control: RequestControl::shared(config),
            base: config.api_base_url.trim_end_matches('/').into(),
            app_version: config.app_version.clone(),
            msg_api_version: config.msg_api_version,
            output_token_reserve: config.upstream_output_token_reserve,
        })
    }

    /// The identity profile this client speaks with: one process, one machine.
    ///
    /// The layer is process-wide on purpose. Every client this process builds -- every
    /// account, every proxy -- presents the same OS, locale and clock, because they would
    /// all be the same host upstream as well.
    pub fn stealth(&self) -> &'static super::stealth::StealthLayer {
        super::stealth::global()
    }

    pub(crate) fn circuit_breaker_remaining(&self) -> Option<Duration> {
        self.control.circuit_remaining()
    }

    pub(crate) fn upstream_budget_usage(&self) -> (u64, u64, u64) {
        self.control.budget_usage()
    }

    pub(crate) fn proxy_for_jwt(&self, jwt: &str) -> Option<String> {
        self.control
            .account_for_jwt(jwt)
            .and_then(|account| self.config.account_proxies.get(&account).cloned())
            .or_else(|| self.config.upstream_proxy.clone())
    }

    fn client_for_jwt(&self, jwt: &str) -> Result<Client, TodayHttpError> {
        let Some(account) = self.control.account_for_jwt(jwt) else {
            if !self.config.account_proxies.is_empty() {
                return Err(TodayHttpError::new(
                    HttpErrorKind::Configuration,
                    "JWT has no account proxy binding",
                ));
            }
            return Ok(self.client.clone());
        };
        self.control.client_for_account(&self.config, &account)
    }

    fn request(
        &self,
        method: Method,
        path: &str,
        jwt: &str,
        device_id: Option<&str>,
    ) -> Result<RequestBuilder, TodayHttpError> {
        let headers =
            constants::request_headers(&self.config, Some(jwt), device_id).map_err(|_| {
                TodayHttpError::new(
                    HttpErrorKind::Configuration,
                    "invalid Today request headers",
                )
            })?;
        Ok(self
            .client_for_jwt(jwt)?
            .request(method, format!("{}{path}", self.base))
            .headers(headers))
    }

    pub async fn create_ws_ticket(
        &self,
        jwt: &str,
        device_id: &str,
    ) -> Result<WsTicket, TodayHttpError> {
        let operation = "create WebSocket ticket";
        let payload = json!({"deviceId": device_id});
        recording::record_frame(Transport::Http, Direction::Outbound, operation, &payload);
        let response = send_with_secrets(
            self.request(Method::POST, constants::WS_TICKET, jwt, Some(device_id))?
                .json(&payload),
            operation,
            &self.control,
            &[jwt],
        )
        .await?;
        let header_url = response
            .headers()
            .get("x-websocket-url")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let value = response_json_with_secrets(response, operation, &[jwt]).await?;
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
        let mut registration =
            serde_json::to_value(registration).map_err(|_| TodayHttpError::invalid(operation))?;
        registration["version"] = json!(self.app_version);
        recording::record_frame(
            Transport::Http,
            Direction::Outbound,
            operation,
            &registration,
        );
        let response = send_with_secrets(
            self.request(Method::POST, constants::DEVICES, jwt, None)?
                .json(&registration),
            operation,
            &self.control,
            &[jwt],
        )
        .await?;
        let value = response_json_with_secrets(response, operation, &[jwt]).await?;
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
        recording::record_frame(Transport::Http, Direction::Outbound, operation, catalog);
        let mut url = Url::parse(&format!("{}{}", self.base, constants::DEVICES))
            .map_err(|_| TodayHttpError::invalid(operation))?;
        url.path_segments_mut()
            .map_err(|_| TodayHttpError::invalid(operation))?
            .push(device_id)
            .push("tools");
        let headers = constants::request_headers(&self.config, Some(jwt), Some(device_id))
            .map_err(|_| {
                TodayHttpError::new(HttpErrorKind::Configuration, "invalid connector headers")
            })?;
        let response = send_with_secrets(
            self.client_for_jwt(jwt)?
                .put(url)
                .headers(headers)
                .json(catalog),
            operation,
            &self.control,
            &[jwt],
        )
        .await?;
        success_with_secrets(response, operation, &[jwt]).await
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
                if !(1..=100).contains(&message.parts.len()) {
                    return Err(TodayHttpError::new(
                        HttpErrorKind::InvalidResponse,
                        "send message v1 requires 1 to 100 parts",
                    ));
                }
                #[derive(Serialize)]
                struct Part<'a> {
                    id: String,
                    #[serde(flatten)]
                    content: &'a MessagePart,
                }
                let parts: Vec<_> = message
                    .parts
                    .iter()
                    .map(|part| Part {
                        id: Uuid::new_v4().to_string(),
                        content: part,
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
                if message.parts.iter().any(|part| {
                    matches!(part, MessagePart::File { .. } | MessagePart::Image { .. })
                }) {
                    return Err(TodayHttpError::new(
                        HttpErrorKind::InvalidResponse,
                        "send message v3 does not support file attachments or images. Use TODAY_GW_MSG_API_VERSION=v1",
                    ));
                }
                let text = message
                    .parts
                    .iter()
                    .filter_map(|part| match part {
                        MessagePart::Text { text } => Some(text.as_str()),
                        MessagePart::File { .. } | MessagePart::Image { .. } => None,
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
        let input_estimate = message.parts.iter().fold(0u64, |total, part| {
            total.saturating_add(match part {
                MessagePart::Text { text } => estimate_text_tokens(text),
                MessagePart::File { .. } => 4096,
                MessagePart::Image { .. } => 2048,
            })
        });
        self.control
            .reserve_tokens(input_estimate.saturating_add(self.output_token_reserve))?;
        recording::record_frame(Transport::Http, Direction::Outbound, operation, &payload);
        let response = send_with_secrets(
            self.request(Method::POST, path, jwt, Some(device_id))?
                .json(&payload),
            operation,
            &self.control,
            &[jwt],
        )
        .await?;
        if !response.status().is_success() {
            return Err(TodayHttpError::from_response_with_detail_and_secrets(
                operation,
                response,
                &[jwt],
            )
            .await);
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
        recording::record_frame(Transport::Http, Direction::Inbound, operation, &value);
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
        let operation = "upload chat attachment";
        let length = file.bytes.len();
        if file.kind == AttachmentKind::Image && length > MAX_IMAGE_BYTES {
            return Err(TodayHttpError::new(
                HttpErrorKind::InvalidResponse,
                "upload chat image exceeds 20 MiB",
            ));
        }
        if file.kind == AttachmentKind::File {
            self.control
                .reserve_tokens(estimate_utf8_bytes_tokens(&file.bytes))?;
        }
        let part = multipart::Part::stream_with_length(file.bytes.clone(), length as u64)
            .file_name(file.filename.clone())
            .mime_str(&file.mime_type)
            .map_err(|_| TodayHttpError::invalid(operation))?;
        let response = send_with_secrets(
            self.request(Method::POST, constants::FILES, jwt, Some(device_id))?
                .multipart(
                    multipart::Form::new()
                        .text("source", "chat")
                        .text("purpose", "chat_attachment")
                        .part("file", part),
                ),
            operation,
            &self.control,
            &[jwt],
        )
        .await?;
        let value = response_json_with_secrets(response, operation, &[jwt]).await?;
        uploaded_file(&value)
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
        let response = send_with_secrets(
            self.request(
                Method::GET,
                constants::CONVERSATION_MESSAGES,
                jwt,
                Some(device_id),
            )?
            .query(&[("conversationId", conversation_id)]),
            operation,
            &self.control,
            &[jwt],
        )
        .await?;
        let value = response_json_with_secrets(response, operation, &[jwt]).await?;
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
        let payload = json!({"optionId": model_id});
        recording::record_frame(Transport::Http, Direction::Outbound, operation, &payload);
        let response = send_with_secrets(
            self.request(Method::PUT, constants::MODEL_OPTION, jwt, None)?
                .json(&payload),
            operation,
            &self.control,
            &[jwt],
        )
        .await?;
        success_with_secrets(response, operation, &[jwt]).await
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
        let response = send_with_secrets(
            self.request(Method::GET, path, jwt, None)?,
            operation,
            &self.control,
            &[jwt],
        )
        .await?;
        response_json_with_secrets(response, operation, &[jwt]).await
    }
}

async fn success_with_secrets(
    response: Response,
    operation: &str,
    secrets: &[&str],
) -> Result<(), TodayHttpError> {
    if response.status().is_success() {
        Ok(())
    } else {
        Err(
            TodayHttpError::from_response_with_detail_and_secrets(operation, response, secrets)
                .await,
        )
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

fn uploaded_file(value: &Value) -> Option<&Value> {
    ["/file", "/data/file", "/data/uploadedFile", "/uploadedFile"]
        .iter()
        .filter_map(|path| value.pointer(path))
        .find(|file| {
            let reference = &file["fileRef"];
            reference["fileId"].is_string() && reference["versionId"].is_string()
        })
}

#[cfg(test)]
mod tests {
    use axum::{Router, http::StatusCode, routing::post};
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn retry_after_accepts_seconds_dates_and_rejects_invalid_values() {
        let mut headers = HeaderMap::new();
        assert_eq!(parse_retry_after(&headers), None);
        for seconds in [0, 86_400, u64::MAX] {
            headers.insert("retry-after", seconds.to_string().parse().unwrap());
            assert_eq!(
                parse_retry_after(&headers),
                Some(Duration::from_secs(seconds))
            );
        }
        for value in [
            "-1",
            "invalid",
            "18446744073709551616",
            "Wed, 01 Jan 2020 00:00:00 +0000",
        ] {
            headers.insert("retry-after", value.parse().unwrap());
            assert_eq!(parse_retry_after(&headers), None);
        }
        let future = chrono::Utc::now() + chrono::TimeDelta::minutes(2);
        headers.insert("retry-after", future.to_rfc2822().parse().unwrap());
        let duration = parse_retry_after(&headers).unwrap();
        assert!((118..=120).contains(&duration.as_secs()));
    }

    async fn send_with_mock_error(status: StatusCode, body: &'static str) -> TodayHttpError {
        send_with_mock_error_and_jwt(status, body.to_owned(), "jwt-test").await
    }

    async fn send_with_mock_error_and_jwt(
        status: StatusCode,
        body: String,
        jwt: &str,
    ) -> TodayHttpError {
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
                jwt,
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
    async fn send_message_error_redacts_unlabeled_short_credential_echo() {
        let jwt = "short%cookie".to_owned();
        let body = format!(r#"{{"error":{{"message":"credential rejected: {jwt}"}}}}"#);
        let err = send_with_mock_error_and_jwt(StatusCode::UNAUTHORIZED, body, &jwt).await;
        assert!(!err.to_string().contains(&jwt));
        assert!(err.to_string().contains("[REDACTED]"));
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
            upload_metadata: Option<(String, String)>,
        }

        let file = uploaded_fixture("context.md", "text/markdown", "text");
        let image = uploaded_fixture("image.png", "image/png", "image");
        let upload_response = json!({"file": file});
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
                        (
                            StatusCode::ACCEPTED,
                            Json(json!({"conversationId": "conv-1", "runId": "run-1"})),
                        )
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
                    move |State(state): State<Arc<Mutex<Captured>>>, mut multipart: Multipart| {
                        let upload_response = upload_response.clone();
                        async move {
                            while let Ok(Some(field)) = multipart.next_field().await {
                                let name = field.name().unwrap_or_default().to_owned();
                                let metadata = field.file_name().zip(field.content_type())
                                    .map(|(filename, mime)| (filename.to_owned(), mime.to_owned()));
                                let value = field.text().await.unwrap_or_default();
                                let mut state = state.lock().unwrap();
                                state.upload_fields.push((name, value));
                                if metadata.is_some() {
                                    state.upload_metadata = metadata;
                                }
                            }
                            (StatusCode::CREATED, Json(upload_response))
                        }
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
        let uploaded = v1_client
            .upload_file(
                "jwt-test",
                "dev-test",
                &AttachmentPayload::context_markdown("doc"),
            )
            .await
            .unwrap();
        assert_eq!(uploaded, file);

        v1_client
            .send_message(
                "jwt-test",
                "dev-test",
                &SendMessage {
                    client_message_id: "cmid-2".into(),
                    conversation_id: Some("conv-1".into()),
                    parts: vec![
                        MessagePart::Text {
                            text: "follow up".into(),
                        },
                        MessagePart::File {
                            uploaded_file: uploaded,
                        },
                        MessagePart::Image {
                            uploaded_file: image.clone(),
                        },
                    ],
                },
            )
            .await
            .unwrap();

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
        // The identity layer decides the header set; this test only pins the parts every
        // shape shares. The rest is checked against the persona the client actually used.
        let persona = crate::today::stealth::global().persona_for_device(Some("dev-test"));
        let minimal = persona.header_order == crate::today::stealth::persona::HeaderOrder::Minimal;
        assert!(
            guard
                .v1_headers
                .iter()
                .any(|(k, v)| k == "accept" && v.starts_with("application/json"))
        );
        assert!(
            guard
                .v1_headers
                .iter()
                .any(|(k, v)| k == "x-client-platform" && v == std::env::consts::OS)
        );
        assert_eq!(
            guard
                .v1_headers
                .iter()
                .any(|(k, _)| k == "x-client-capabilities"),
            !minimal,
            "capabilities must follow the header shape"
        );
        assert!(
            guard
                .v1_headers
                .iter()
                .all(|(k, v)| k != "x-client-capabilities" || v == constants::CLIENT_CAPABILITIES)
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
        let parts = second_v1["body"]["parts"].as_array().unwrap();
        assert_eq!(parts[1]["type"], "file");
        assert_eq!(parts[1]["uploadedFile"], file);
        assert_eq!(parts[2]["type"], "image");
        assert_eq!(parts[2]["uploadedFile"], image);
        assert!(parts.iter().all(|part| part.get("fileRef").is_none()));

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
        assert_eq!(
            guard.upload_metadata,
            Some(("context.md".into(), "text/markdown".into()))
        );
        assert!(guard.upload_fields.contains(&("file".into(), "doc".into())));
    }

    fn uploaded_fixture(filename: &str, mime_type: &str, kind: &str) -> Value {
        json!({
            "id": "file-id",
            "url": "https://example.test/attachment",
            "downloadUrl": "https://example.test/download",
            "fileRef": {"fileId": "file-id", "versionId": "version-id"},
            "filename": filename,
            "mimeType": mime_type,
            "size": 3,
            "type": kind,
            "source": "chat",
            "storagePath": "attachments/file-id"
        })
    }

    #[test]
    fn upload_response_preserves_the_file_object_in_all_envelopes() {
        let file = uploaded_fixture("context.md", "text/markdown", "text");
        for envelope in [
            json!({"file": file}),
            json!({"data": {"file": file}}),
            json!({"data": {"uploadedFile": file}}),
            json!({"uploadedFile": file}),
        ] {
            assert_eq!(uploaded_file(&envelope), Some(&file));
        }
        assert!(uploaded_file(&json!({"file": {"fileRef": "file-id"}})).is_none());
    }

    #[tokio::test]
    async fn send_message_v3_rejects_file_and_image_attachments_before_reserving_tpm() {
        let config = GatewayConfig {
            msg_api_version: MsgApiVersion::V3,
            upstream_tpm: 1,
            ..GatewayConfig::default()
        };
        let client = TodayHttpClient::new(&config).unwrap();
        for part in [
            MessagePart::File {
                uploaded_file: uploaded_fixture("context.md", "text/markdown", "text"),
            },
            MessagePart::Image {
                uploaded_file: uploaded_fixture("image.png", "image/png", "image"),
            },
        ] {
            let err = client
                .send_message(
                    "jwt-test",
                    "dev-test",
                    &SendMessage {
                        client_message_id: "cmid-v3-attachment".into(),
                        conversation_id: None,
                        parts: vec![part],
                    },
                )
                .await
                .err()
                .expect("v3 should reject attachments");
            assert_eq!(err.kind, HttpErrorKind::InvalidResponse);
            assert!(err.to_string().contains("TODAY_GW_MSG_API_VERSION=v1"));
        }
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

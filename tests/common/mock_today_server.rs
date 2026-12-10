use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{
        DefaultBodyLimit, Multipart, Path, Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use chrono::Utc;
use futures_util::SinkExt;
use serde_json::{Value, json};
use today_codex_gateway::{
    config::GatewayConfig,
    security::secret_store::StorageMode,
    today::{
        auth::{JwtCredential, parse_session_cookie_input},
        session_actor::SessionManager,
    },
};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
use uuid::Uuid;

const MAX_FILE_BYTES: usize = 20 * 1024 * 1024;

pub const PATCH: &str =
    "*** Begin Patch\n*** Update File: example.txt\n@@\n-old\n+新\n*** End Patch\n";

#[derive(Clone, Copy, Default)]
pub enum Scenario {
    #[default]
    Simple,
    ToolLoop,
    ChatToolLoop,
    StreamingDisconnect,
    SuspendedDisconnect,
    ResultRejected,
    Probe,
    Dsml,
    Pump,
    Required,
    Failed,
    FailedAfterText,
    NamespacedToolCall,
    NamespacedSuspendedDisconnect,
}

#[derive(Clone, Default)]
pub struct Faults {
    pub ws_blackhole_after_hello: bool,
    pub scenario: Scenario,
    pub message_delay_ms: u64,
    pub hold_responses: bool,
    pub exchange_delay_ms: Option<u64>,
    pub tools_delay_ms: Option<u64>,
    pub tools_failure_status: Option<StatusCode>,
    pub late_tool_delay_ms: Option<u64>,
    pub live_resume_ticks: bool,
    pub history_delay_ms: u64,
    pub history_running_reads: usize,
    pub max_message_bytes: Option<usize>,
    pub rate_limited_account: Option<String>,
    pub rate_limited_message_account: Option<String>,
    pub expired_account: Option<String>,
    pub pricing_override: Option<Value>,
}

#[derive(Clone)]
pub struct MessageAudit {
    pub account_id: String,
    pub device_id: String,
    pub payload: Value,
    pub version: u8,
    pub observed_model: Option<String>,
}

#[derive(Clone)]
pub struct UploadAudit {
    pub account_id: String,
    pub uploaded_file: Value,
    pub bytes: Bytes,
}

#[derive(Clone, Default)]
pub struct Audit {
    pub exchanges: HashMap<String, usize>,
    pub registrations: Vec<Value>,
    pub model_log: Vec<String>,
    pub tool_catalogs: HashMap<String, Vec<Value>>,
    pub uploads: Vec<UploadAudit>,
    pub requests: Vec<MessageAudit>,
    pub envelopes_rejected_413: usize,
    pub history_reads: usize,
    pub ws_opened: usize,
    pub ws_closed: usize,
    pub heartbeats: usize,
    pub pings: usize,
    pub progress: Vec<String>,
    pub acknowledgements: Vec<String>,
    pub received: Vec<String>,
    pub results: Vec<Value>,
    pub uploaded_before_rebuilt: bool,
}

#[derive(Clone)]
struct Run {
    conversation_id: String,
    client_message_id: String,
    run_id: String,
    group: usize,
    pending: HashSet<String>,
}

impl Run {
    fn scope(&self) -> Value {
        json!({
            "conversationId": self.conversation_id,
            "clientMessageId": self.client_message_id,
            "runId": self.run_id,
        })
    }

    fn message(&self, text: &str, reasoning: &str) -> Value {
        let mut scope = self.scope();
        scope["message"] = json!({
            "id": format!("message-{}", self.run_id),
            "role": "assistant",
            "body": {"parts": [
                {"type": "reasoning", "text": reasoning},
                {"type": "text", "text": text},
                {"type": "tool_card", "text": "cloud-only-card"}
            ]}
        });
        scope
    }
}

enum ServerFrame {
    Json(Value),
    Close,
}

#[derive(Default)]
struct ServerData {
    audit: Audit,
    models: HashMap<String, String>,
    devices: HashMap<String, String>,
    tickets: HashMap<String, String>,
    connected: HashMap<String, mpsc::UnboundedSender<ServerFrame>>,
    runs: HashMap<String, Run>,
    held_runs: Vec<(String, Run)>,
    histories: HashMap<String, Vec<Value>>,
    serial: usize,
}

impl ServerData {
    fn next(&mut self, kind: &str) -> String {
        self.serial += 1;
        format!("{kind}-{}", self.serial)
    }

    fn send(&self, device: &str, frame: ServerFrame) {
        if let Some(sender) = self.connected.get(device) {
            let _ = sender.send(frame);
        }
    }

    fn event(&self, device: &str, kind: &str, payload: Value) {
        self.send(
            device,
            ServerFrame::Json(json!({
                "type": "event.push", "event": {"type": kind, "payload": payload},
            })),
        );
    }
}

#[derive(Clone)]
struct MockState {
    data: Arc<Mutex<ServerData>>,
    faults: Faults,
}

pub struct MockToday {
    state: MockState,
    address: std::net::SocketAddr,
    server: JoinHandle<()>,
}

/// Turns the human rhythm off for the mock harness, once per test binary.
///
/// The mock asserts on protocol only and gives a WebSocket handshake one second, while a
/// drawn human gap is a real second or more. Pacing here would silently convert protocol
/// assertions into timing assertions. The stealth tests that measure the distribution
/// build their own layer instead of reading the environment, so they stay unaffected.
pub fn quiet_rhythm() {
    static QUIET: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    QUIET.get_or_init(|| {
        // SAFETY: called before any request of this binary runs, and the stealth layer
        // reads the environment exactly once, when the process first touches it.
        unsafe { std::env::set_var("STEALTH_PACE", "off") };
    });
}

impl MockToday {
    pub async fn start(faults: Faults) -> Self {
        quiet_rhythm();
        let state = MockState {
            data: Arc::default(),
            faults,
        };
        let app = Router::new()
            .route("/api/auth/phone-number/send-otp", post(send_otp))
            .route("/api/auth/phone-number/verify", post(verify_otp))
            .route("/api/token", post(exchange))
            .route("/registry/devices", post(register))
            .route("/registry/devices/{device}/tools", put(tools))
            .route("/ws-ticket", post(ticket))
            .route("/ws", get(websocket))
            .route("/v1/messages", post(message_v1))
            .route("/v3/messages", post(message_v3))
            .route("/v1/files", post(upload))
            .route("/v1/conversations/messages", get(history))
            .route("/v1/pricing/model-option", put(model))
            .route("/v1/pricing/status", get(pricing))
            .route("/v1/pricing/resets", get(resets))
            .layer(DefaultBodyLimit::max(MAX_FILE_BYTES + 4096))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            state,
            address,
            server,
        }
    }

    pub fn config(&self, dir: &std::path::Path) -> GatewayConfig {
        let http = format!("http://{}", self.address);
        GatewayConfig {
            auth_base_url: http.clone(),
            api_base_url: http,
            ws_base_url: format!("ws://{}", self.address),
            data_dir: dir.into(),
            coalesce_window_ms: 60,
            coalesce_max_ms: 150,
            heartbeat_interval_ms: 30,
            progress_interval_ms: 35,
            turn_timeout_ms: 4_000,
            ws_connect_timeout_ms: 1_000,
            upstream_rpm: 1_000_000,
            upstream_qps: 1_000_000,
            upstream_tpm: u64::MAX,
            upstream_jitter_ms: 0,
            ..GatewayConfig::default()
        }
    }

    pub fn release_held_response(&self, index: usize) {
        let data = self.state.data.lock().unwrap();
        let (device, run) = data.held_runs[index].clone();
        finish(&data, &device, &run, "Done.");
    }

    pub fn held_conversation_id(&self, index: usize) -> String {
        self.state.data.lock().unwrap().held_runs[index]
            .1
            .conversation_id
            .clone()
    }

    pub fn address(&self) -> std::net::SocketAddr {
        self.address
    }

    pub fn manager(&self, config: &GatewayConfig) -> SessionManager {
        SessionManager::open(config.clone(), StorageMode::Plain).unwrap()
    }

    pub fn audit(&self) -> Audit {
        self.state.data.lock().unwrap().audit.clone()
    }

    pub fn add_account(manager: &SessionManager, account: &str, lifetime_secs: i64) {
        manager
            .accounts()
            .upsert_account(
                account,
                parse_session_cookie_input(account).unwrap(),
                Some(JwtCredential {
                    token: format!("seed-{account}"),
                    expires_at: Utc::now() + chrono::TimeDelta::seconds(lifetime_secs),
                }),
            )
            .unwrap();
    }
}

impl Drop for MockToday {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn send_otp(Json(payload): Json<Value>) -> StatusCode {
    if payload["phoneNumber"].as_str().is_some() {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::BAD_REQUEST
    }
}

async fn verify_otp(Json(payload): Json<Value>) -> Response {
    if payload["code"] != "123456" {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut response = (
        StatusCode::FOUND,
        [(header::LOCATION, "/unhandled-login-redirect")],
    )
        .into_response();
    let session = [
        "__Secure-better-auth.session_token",
        "otp-session; Path=/; Secure; HttpOnly",
    ]
    .join("=");
    let token = ["token", "otp-token; Path=/"].join("=");
    for cookie in [session, token] {
        response
            .headers_mut()
            .append(header::SET_COOKIE, cookie.parse().unwrap());
    }
    response
}

async fn exchange(
    State(state): State<MockState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    if payload != json!({"audience": "https://api.todayai.cn", "expiresIn": 3600}) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let account = headers
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once('='))
        .map(|(_, account)| account)
        .unwrap_or_default()
        .to_owned();
    *state
        .data
        .lock()
        .unwrap()
        .audit
        .exchanges
        .entry(account.clone())
        .or_default() += 1;
    tokio::time::sleep(Duration::from_millis(
        state.faults.exchange_delay_ms.unwrap_or(75),
    ))
    .await;
    if state.faults.rate_limited_account.as_ref() == Some(&account) {
        return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "20")]).into_response();
    }
    if state.faults.expired_account.as_ref() == Some(&account) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if account.is_empty() {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    Json(json!({"token": format!("fresh-{account}"), "expiresAt": Utc::now().timestamp() + 3600}))
        .into_response()
}

fn account(headers: &HeaderMap) -> &str {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .and_then(|value| {
            value
                .strip_prefix("seed-")
                .or_else(|| value.strip_prefix("fresh-"))
        })
        .unwrap_or_default()
}

fn device(headers: &HeaderMap) -> &str {
    headers
        .get("x-device-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

async fn register(
    State(state): State<MockState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    if account(&headers).is_empty()
        || ["clientType", "clientPlatform", "platform", "version"]
            .iter()
            .zip([
                format!("{}-connector", std::env::consts::OS),
                std::env::consts::OS.into(),
                std::env::consts::OS.into(),
                "2.0.0".into(),
            ])
            .any(|(key, value)| payload[*key] != value)
        || payload["notificationEnabled"] != false
        || headers
            .get("x-client-platform")
            .is_none_or(|value| value != std::env::consts::OS)
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Some(machine) = payload["clientMachineId"].as_str() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let mut data = state.data.lock().unwrap();
    let machine = format!("{}:{machine}", account(&headers));
    let id = if let Some(id) = data.devices.get(&machine) {
        id.clone()
    } else {
        let id = data.next("device");
        data.devices.insert(machine, id.clone());
        id
    };
    data.audit.registrations.push(payload);
    Json(json!({"device": {"id": id}})).into_response()
}

async fn tools(
    State(state): State<MockState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> StatusCode {
    if let Some(delay_ms) = state.faults.tools_delay_ms {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    let mut data = state.data.lock().unwrap();
    if id != device(&headers)
        || !data.connected.contains_key(&id)
        || !payload["connectorSnapshot"]["connectors"].is_array()
    {
        return StatusCode::CONFLICT;
    }
    data.audit
        .tool_catalogs
        .entry(id)
        .or_default()
        .push(payload);
    if let Some(status) = state.faults.tools_failure_status {
        return status;
    }
    StatusCode::NO_CONTENT
}

async fn ticket(
    State(state): State<MockState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    let device = device(&headers);
    if device.is_empty() || payload["deviceId"] != device || account(&headers).is_empty() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut data = state.data.lock().unwrap();
    let ticket = data.next("ticket");
    data.tickets.insert(ticket.clone(), device.into());
    (
        [("x-websocket-url", "/ws")],
        Json(json!({"ticket": ticket})),
    )
        .into_response()
}

async fn model(
    State(state): State<MockState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> StatusCode {
    let Some(option) = payload["optionId"].as_str() else {
        return StatusCode::BAD_REQUEST;
    };
    let account = account(&headers).to_owned();
    let mut data = state.data.lock().unwrap();
    data.audit.model_log.push(format!("PUT {account} {option}"));
    data.models.insert(account, option.into());
    StatusCode::NO_CONTENT
}

async fn pricing(State(state): State<MockState>, headers: HeaderMap) -> Json<Value> {
    if let Some(override_json) = &state.faults.pricing_override {
        return Json(override_json.clone());
    }
    let account = account(&headers);
    let data = state.data.lock().unwrap();
    let progress = if account == "low-usage" { 0.1 } else { 0.75 };
    Json(json!({
        "plan": {"name": "mock"},
        "usage": {"progress": progress},
        "resetAt": (account != "reset-fallback").then_some("2030-01-01T00:00:00Z"),
        "availableModels": ["model.glm-5.3", "model.deepseek-v4.1-flash", {"optionId": "model.dynamic-test"}, "model.dynamic-test"],
        "activeModelId": data.models.get(account),
    }))
}

async fn resets() -> Json<Value> {
    Json(json!({"resets": ["2030-01-01T00:00:00Z"]}))
}

async fn upload(
    State(state): State<MockState>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Response {
    let mut source = None;
    let mut purpose = None;
    let mut file = None;
    while let Ok(Some(field)) = multipart.next_field().await {
        match field.name() {
            Some("source") => source = field.text().await.ok(),
            Some("purpose") => purpose = field.text().await.ok(),
            Some("file") => {
                let filename = field.file_name().unwrap_or_default().to_owned();
                let mime = field.content_type().unwrap_or_default().to_owned();
                file = field
                    .bytes()
                    .await
                    .ok()
                    .map(|bytes| (filename, mime, bytes));
            }
            _ => return StatusCode::BAD_REQUEST.into_response(),
        }
    }
    let Some((filename, mime, bytes)) = file else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let account = account(&headers);
    if source.as_deref() != Some("chat")
        || purpose.as_deref() != Some("chat_attachment")
        || account.is_empty()
        || filename.is_empty()
        || mime.is_empty()
        || bytes.len() > MAX_FILE_BYTES
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut data = state.data.lock().unwrap();
    let id = data.next("file");
    let path = format!("uploads/{id}/{filename}");
    let mut uploaded_file = json!({
        "id": id,
        "url": format!("https://mock-today.test/{path}"),
        "downloadUrl": format!("https://mock-today.test/download/{id}"),
        "fileRef": {"fileId": id, "versionId": "v1"},
        "filename": filename,
        "mimeType": mime,
        "size": bytes.len(),
        "type": if mime.starts_with("image/") { "image" } else { "text" },
        "source": "chat",
        "path": path,
        "storagePath": path,
    });
    if mime.starts_with("image/") {
        uploaded_file["width"] = json!(1);
        uploaded_file["height"] = json!(1);
    }
    data.audit.uploads.push(UploadAudit {
        account_id: account.into(),
        uploaded_file: uploaded_file.clone(),
        bytes,
    });
    (StatusCode::CREATED, Json(json!({"file": uploaded_file}))).into_response()
}

async fn history(
    State(state): State<MockState>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Value> {
    state.data.lock().unwrap().audit.history_reads += 1;
    if state.faults.history_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(state.faults.history_delay_ms)).await;
    }
    let data = state.data.lock().unwrap();
    let mut messages = query
        .get("conversationId")
        .and_then(|id| data.histories.get(id))
        .cloned();
    if data.audit.history_reads <= state.faults.history_running_reads
        && let Some(messages) = messages.as_mut()
    {
        for message in messages {
            message["runStatus"] = json!("running");
        }
    }
    Json(json!({"messages": messages}))
}

async fn message_v1(
    State(state): State<MockState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    post_message(state, headers, payload, 1).await
}

async fn message_v3(
    State(state): State<MockState>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    post_message(state, headers, payload, 3).await
}

async fn post_message(
    state: MockState,
    headers: HeaderMap,
    payload: Value,
    version: u8,
) -> Response {
    let device = device(&headers).to_owned();
    let account = account(&headers).to_owned();
    if state.faults.rate_limited_message_account.as_ref() == Some(&account) {
        return (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "20")]).into_response();
    }
    let text_bytes = payload["body"]["parts"]
        .as_array()
        .map(|parts| {
            parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .map(str::len)
                .sum::<usize>()
        })
        .unwrap_or_default();
    {
        let mut data = state.data.lock().unwrap();
        if version == 1 && !valid_v1_parts(&payload["body"]["parts"], &account, &data.audit) {
            return StatusCode::BAD_REQUEST.into_response();
        }
        if state
            .faults
            .max_message_bytes
            .is_some_and(|max| text_bytes > max)
        {
            data.audit.envelopes_rejected_413 += 1;
            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        let model = data.models.get(&account).cloned().unwrap_or_default();
        data.audit
            .model_log
            .push(format!("POST start {account} {model}"));
    }
    if state.faults.message_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(state.faults.message_delay_ms)).await;
    }
    let mut data = state.data.lock().unwrap();
    let observed_model = data.models.get(&account).cloned();
    data.audit.model_log.push(format!(
        "POST end {account} {}",
        observed_model.as_deref().unwrap_or_default()
    ));
    let starts_new = payload["target"]["type"] == "new_task";
    let conversation_id = if starts_new {
        data.next("conversation")
    } else {
        let Some(id) = payload["conversationId"].as_str() else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        id.to_owned()
    };
    let Some(client_message_id) = payload["clientMessageId"].as_str() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let run_id = data.next("run");
    let mut run = Run {
        conversation_id: conversation_id.clone(),
        client_message_id: client_message_id.into(),
        run_id: run_id.clone(),
        group: 0,
        pending: HashSet::new(),
    };
    data.audit.requests.push(MessageAudit {
        account_id: account,
        device_id: device.clone(),
        payload,
        version,
        observed_model,
    });
    let first = data.audit.requests.len() == 1;
    match state.faults.scenario {
        Scenario::ToolLoop
        | Scenario::SuspendedDisconnect
        | Scenario::ChatToolLoop
        | Scenario::NamespacedSuspendedDisconnect
            if first =>
        {
            data.event(
                &device,
                "chat.message_ready.v2",
                run.message("", "Thinking"),
            );
            data.event(&device, "chat.presentation.updated.v1", run.scope());
            data.event(
                &device,
                "chat.message_updated.v2",
                run.message("Starting. ", "Thinking through it."),
            );
            data.event(
                &device,
                "chat.message_updated.v2",
                run.message("Starting. ", "Thinking through it."),
            );
            let capabilities: &[&str] = match state.faults.scenario {
                Scenario::ChatToolLoop => &["codex__exec_command"],
                Scenario::NamespacedSuspendedDisconnect => &["codex__multi_agent_v1__close_agent"],
                _ => &["codex__exec_command", "codex__apply_patch"],
            };
            send_group(
                &data,
                &device,
                &mut run,
                capabilities,
                state.faults.late_tool_delay_ms,
            );
            if matches!(
                state.faults.scenario,
                Scenario::SuspendedDisconnect | Scenario::NamespacedSuspendedDisconnect
            ) && let Some(sender) = data.connected.get(&device).cloned()
            {
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(220)).await;
                    let _ = sender.send(ServerFrame::Close);
                });
            }
        }
        Scenario::StreamingDisconnect if first => {
            data.event(
                &device,
                "chat.message_ready.v2",
                run.message("Partial ", "Thinking"),
            );
            let mut recovered = run.message("Partial answer recovered.", "Thinking finished");
            recovered["runStatus"] = if state.faults.live_resume_ticks {
                json!("running")
            } else {
                json!("completed")
            };
            recovered["usage"] = json!({"inputTokens": 4, "outputTokens": 7});
            data.histories.insert(conversation_id.clone(), vec![
                json!({"id": "other-message", "role": "assistant", "text": "LEAK_FROM_OTHER_RUN", "clientMessageId": "other", "runStatus": "completed"}),
                recovered,
            ]);
            data.send(&device, ServerFrame::Close);
        }
        Scenario::Probe => send_group(&data, &device, &mut run, &["codex__probe_echo"], None),
        Scenario::NamespacedToolCall if first => {
            send_group(
                &data,
                &device,
                &mut run,
                &["codex__multi_agent_v1__close_agent"],
                None,
            );
        }
        Scenario::ResultRejected if first => {
            send_group(&data, &device, &mut run, &["codex__exec_command"], None);
        }
        Scenario::SuspendedDisconnect
        | Scenario::ResultRejected
        | Scenario::NamespacedSuspendedDisconnect => {
            data.audit.uploaded_before_rebuilt = !data.audit.uploads.is_empty();
            finish(&data, &device, &run, "Rebuilt answer.");
        }
        Scenario::Dsml if first => finish(
            &data,
            &device,
            &run,
            "<｜DSML｜invoke name=\"codex__apply_patch\"><｜DSML｜parameter name=\"input\" string=\"true\">patch\nfrom DSML</｜DSML｜parameter></｜DSML｜invoke>",
        ),
        Scenario::Pump => finish(&data, &device, &run, "Work continues [continue]"),
        Scenario::Required if !first => {
            send_group(&data, &device, &mut run, &["codex__exec_command"], None)
        }
        Scenario::Failed => {
            let mut scope = run.scope();
            scope["error"] = json!({"message": "raw-private-error-fixture"});
            data.event(&device, "chat.run_failed.v2", scope);
        }
        Scenario::FailedAfterText => {
            data.event(
                &device,
                "chat.message_ready.v2",
                run.message("Partial answer before failure.", "Thinking"),
            );
            let mut scope = run.scope();
            scope["error"] = json!({"message": "raw-private-error-fixture"});
            data.event(&device, "chat.run_failed.v2", scope);
        }
        _ => {
            if !state.faults.hold_responses {
                finish(&data, &device, &run, "Done.")
            } else {
                data.held_runs.push((device.clone(), run.clone()));
            }
        }
    }
    data.runs.insert(device, run);
    (
        StatusCode::ACCEPTED,
        Json(json!({"conversationId": conversation_id, "runId": run_id})),
    )
        .into_response()
}

fn valid_v1_parts(parts: &Value, account: &str, audit: &Audit) -> bool {
    parts.as_array().is_some_and(|parts| {
        (1..=100).contains(&parts.len())
            && parts.iter().all(|part| {
                let valid_id = part["id"]
                    .as_str()
                    .is_some_and(|id| Uuid::parse_str(id).is_ok());
                valid_id
                    && match part["type"].as_str() {
                        Some("text") => part["text"].is_string(),
                        Some(kind @ ("file" | "image")) => {
                            let file = &part["uploadedFile"];
                            part.get("fileRef").is_none()
                                && ((kind == "image") == (file["type"] == "image"))
                                && audit.uploads.iter().any(|upload| {
                                    upload.account_id == account && &upload.uploaded_file == file
                                })
                        }
                        _ => false,
                    }
            })
    })
}

fn finish(data: &ServerData, device: &str, run: &Run, text: &str) {
    data.event(device, "chat.message_updated.v2", run.message(text, ""));
    let mut scope = run.scope();
    scope["usage"] = json!({"inputTokens": 3, "outputTokens": 4, "totalTokens": 7});
    data.event(device, "chat.run_completed.v2", scope);
}

fn send_group(
    data: &ServerData,
    device: &str,
    run: &mut Run,
    capabilities: &[&str],
    late_tool_delay_ms: Option<u64>,
) {
    run.group += 1;
    for (index, capability) in capabilities.iter().enumerate() {
        let id = format!("{}-{}-{index}", run.run_id, run.group);
        let args = match *capability {
            "codex__apply_patch" => json!({"input": PATCH}),
            "codex__probe_echo" => json!({"input": "today-probe-ok"}),
            "codex__multi_agent_v1__close_agent" => json!({"agent_id": "agent-1"}),
            _ => json!({"command": ["echo", "test"]}),
        };
        run.pending.insert(id.clone());
        let mut frame = run.scope();
        frame["type"] = json!("invocation.request");
        frame["id"] = json!(format!("origin-{id}"));
        frame["seq"] = json!(run.group * 10 + index);
        frame["invocationId"] = json!(id);
        frame["capabilityId"] = json!(capability);
        frame["args"] = args;
        if index > 0
            && let Some(delay_ms) = late_tool_delay_ms
            && let Some(sender) = data.connected.get(device).cloned()
        {
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                let _ = sender.send(ServerFrame::Json(frame));
            });
        } else {
            data.send(device, ServerFrame::Json(frame));
        }
    }
}

async fn websocket(
    State(state): State<MockState>,
    Query(query): Query<HashMap<String, String>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let device = query
        .get("ticket")
        .and_then(|ticket| state.data.lock().unwrap().tickets.remove(ticket));
    let Some(device) = device else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    upgrade
        .on_upgrade(move |socket| ws_loop(socket, state, device))
        .into_response()
}

async fn ws_loop(mut socket: WebSocket, state: MockState, device: String) {
    let Some(Ok(Message::Text(hello))) = socket.recv().await else {
        return;
    };
    let frame: Value = serde_json::from_str(&hello).unwrap();
    if frame["type"] != "device.hello" || frame["deviceId"] != device {
        return;
    }
    let (send, mut frames) = mpsc::unbounded_channel();
    {
        let mut data = state.data.lock().unwrap();
        data.audit.ws_opened += 1;
        data.connected.insert(device.clone(), send.clone());
    }
    let _ = socket
        .send(Message::Text(
            json!({"type": "cloud.hello_ack"}).to_string().into(),
        ))
        .await;
    if matches!(state.faults.scenario, Scenario::StreamingDisconnect)
        && state.faults.live_resume_ticks
        && state.data.lock().unwrap().audit.ws_opened >= 2
    {
        let emitter = state.clone();
        let recovered_device = device.clone();
        tokio::spawn(async move {
            let mut text = "Partial answer recovered.".to_owned();
            for index in 0..30 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                text.push_str(&format!(" tick{index}"));
                let data = emitter.data.lock().unwrap();
                if let Some(run) = data.runs.get(&recovered_device) {
                    data.event(
                        &recovered_device,
                        "chat.message_updated.v2",
                        run.message(&text, "Thinking finished"),
                    );
                }
            }
            let data = emitter.data.lock().unwrap();
            if let Some(run) = data.runs.get(&recovered_device) {
                finish(&data, &recovered_device, run, &text);
            }
        });
    }
    loop {
        tokio::select! {
            frame = frames.recv() => match frame {
                Some(ServerFrame::Json(value)) => {
                    if socket.send(Message::Text(value.to_string().into())).await.is_err() { break; }
                }
                Some(ServerFrame::Close) => {
                    let _ = socket.send(Message::Close(None)).await;
                    break;
                }
                None => break,
            },
            frame = socket.recv(), if !state.faults.ws_blackhole_after_hello => match frame {
                Some(Ok(Message::Ping(_))) => {
                    state.data.lock().unwrap().audit.pings += 1;
                    // Flush the protocol's automatic Pong even with no application traffic.
                    if socket.flush().await.is_err() { break; }
                }
                Some(Ok(Message::Text(text))) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    handle_client_frame(&state, &device, frame);
                }
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                _ => {}
            }
        }
    }
    let mut data = state.data.lock().unwrap();
    data.audit.ws_closed += 1;
    if data
        .connected
        .get(&device)
        .is_some_and(|current| current.same_channel(&send))
    {
        data.connected.remove(&device);
    }
}

fn handle_client_frame(state: &MockState, device: &str, frame: Value) {
    let mut data = state.data.lock().unwrap();
    let id = frame["invocationId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    match frame["type"].as_str() {
        Some("device.heartbeat") => data.audit.heartbeats += 1,
        Some("invocation.progress") => data.audit.progress.push(id),
        Some("invocation.ack") => data.audit.acknowledgements.push(id),
        Some("client.received") => data
            .audit
            .received
            .push(frame["originId"].as_str().unwrap_or_default().to_owned()),
        Some("invocation.result") => {
            data.audit.results.push(frame);
            if let Some(mut run) = data.runs.remove(device) {
                if run.pending.remove(&id) && run.pending.is_empty() {
                    match state.faults.scenario {
                        Scenario::ToolLoop if run.group < 5 => {
                            send_group(
                                &data,
                                device,
                                &mut run,
                                &["codex__exec_command"],
                                state.faults.late_tool_delay_ms,
                            );
                        }
                        Scenario::ToolLoop => {
                            finish(&data, device, &run, "Starting. Complete after 5 rounds.")
                        }
                        Scenario::ChatToolLoop => finish(&data, device, &run, "Starting. Done."),
                        Scenario::Probe => finish(&data, device, &run, "today-probe-ok"),
                        Scenario::NamespacedToolCall => {
                            finish(&data, device, &run, "Namespace result accepted.")
                        }
                        Scenario::ResultRejected => {
                            let mut rejected = run.scope();
                            rejected["error"] = json!({"message": "invocation result rejected"});
                            data.event(device, "chat.run_failed.v2", rejected);
                        }
                        _ => finish(&data, device, &run, "Done."),
                    }
                }
                data.runs.insert(device.into(), run);
            }
        }
        _ => {}
    }
}

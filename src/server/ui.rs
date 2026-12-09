use std::{collections::HashMap, hint::black_box, net::IpAddr, path::PathBuf, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Request, State, rejection::JsonRejection},
    http::{HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{
    diagnostics::probe_tools::run_probe_tools_with_options,
    security::redact::redact_text,
    today::{
        account_pool::{AccountSnapshot, AccountStatus},
        auth::{
            TodayAuth, import_desktop_credentials, import_desktop_credentials_from,
            parse_session_cookie_input,
        },
        constants::MODEL_CATALOG,
        http_client::HttpErrorKind,
    },
};

use super::http_server::{GatewayState, collect_model_catalog, matches_key};

const UI_HTML: &str = include_str!("ui.html");

struct UiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    retry_after: Option<u64>,
}

impl UiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: redact_text(&message.into()),
            retry_after: None,
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }

    fn from_state(state: &GatewayState, status: StatusCode, code: &'static str, msg: &str) -> Self {
        Self::new(status, code, state.public_text(msg))
    }
}

impl IntoResponse for UiError {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            Json(json!({
                "error": {
                    "code": self.code,
                    "message": self.message
                }
            })),
        )
            .into_response();
        if let Some(seconds) = self.retry_after
            && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
        {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
        response
    }
}

impl From<JsonRejection> for UiError {
    fn from(error: JsonRejection) -> Self {
        let status = match error.status() {
            StatusCode::UNPROCESSABLE_ENTITY => StatusCode::BAD_REQUEST,
            status => status,
        };
        let (code, message) = match status {
            StatusCode::PAYLOAD_TOO_LARGE => (
                "payload_too_large",
                "请求体超过本地管理接口 1 MiB 上限。请减少请求内容后重试。",
            ),
            StatusCode::UNSUPPORTED_MEDIA_TYPE => (
                "unsupported_media_type",
                "请求头的 Content-Type 必须是 application/json。",
            ),
            _ => ("invalid_json", "请求 JSON 格式无效"),
        };
        Self::new(status, code, message)
    }
}

pub(super) fn router(state: GatewayState) -> Router<GatewayState> {
    let api = Router::new()
        .route("/status", get(status))
        .route("/observability", get(observability))
        .route("/diagnostics", get(diagnostics))
        .route("/accounts/send-otp", post(send_otp))
        .route("/accounts/verify-otp", post(verify_otp))
        .route("/accounts/cookie", post(import_cookie))
        .route("/accounts/import-desktop", post(import_desktop))
        .route("/accounts/refresh-quota", post(refresh_quota))
        .route("/accounts/{id}", delete(delete_account))
        .route("/probe-tools", post(probe_tools))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .fallback(|| async {
            UiError::new(StatusCode::NOT_FOUND, "not_found", "未知管理接口")
        });

    Router::new()
        .route("/ui", get(serve_ui))
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        .nest("/ui/api", api)
        .layer(middleware::from_fn_with_state(state, ui_security_guard))
}

async fn ui_security_guard(
    State(state): State<GatewayState>,
    request: Request,
    next: Next,
) -> Result<Response, UiError> {
    if !request.headers().contains_key(header::HOST) {
        return Err(UiError::new(
            StatusCode::FORBIDDEN,
            "forbidden_host",
            "缺少 Host 头",
        ));
    }
    if let Some(host_value) = request.headers().get(header::HOST) {
        let raw_host = host_value
            .to_str()
            .map_err(|_| UiError::new(StatusCode::FORBIDDEN, "forbidden_host", "非法 Host 头"))?;
        if !is_allowed_host(raw_host, state.config.host) {
            return Err(UiError::new(
                StatusCode::FORBIDDEN,
                "forbidden_host",
                "禁止非本地或未授权 Host 访问管理页",
            ));
        }
    }

    if !state.config.host.is_loopback() {
        let Some(expected) = state
            .config
            .api_key
            .as_deref()
            .filter(|key| !key.is_empty())
            .map(|key| Sha256::digest(key.as_bytes()).into())
        else {
            return Err(UiError::new(
                StatusCode::FORBIDDEN,
                "ui_disabled",
                "非回环地址未配置 API Key，已禁用本地管理页",
            ));
        };
        let headers = request.headers();
        let bearer = headers
            .get(header::AUTHORIZATION)
            .map(|value| value.as_bytes())
            .and_then(|bytes| bytes.split_at_checked(7))
            .filter(|(prefix, _)| prefix.eq_ignore_ascii_case(b"Bearer "))
            .map(|(_, key)| key);
        let api_key = headers.get("x-api-key").map(|value| value.as_bytes());
        let valid = bearer.is_some_and(|key| matches_key(&expected, key))
            | api_key.is_some_and(|key| matches_key(&expected, key));
        if !valid {
            return Err(UiError::new(
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
                "缺少或无效的网关 API Key",
            ));
        }
    }

    if request.uri().path().starts_with("/ui/api/")
        && matches!(
            *request.method(),
            Method::POST | Method::DELETE | Method::PUT | Method::PATCH
        )
    {
        let provided = request
            .headers()
            .get("x-today-ui-token")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        if !constant_time_eq(provided.as_bytes(), state.ui_csrf_token.as_bytes()) {
            return Err(UiError::new(
                StatusCode::FORBIDDEN,
                "csrf_invalid",
                "缺少或无效的 X-Today-UI-Token",
            ));
        }
    }

    Ok(next.run(request).await)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= black_box(x ^ y);
    }
    diff == 0
}

pub(super) fn is_allowed_host(raw_host: &str, bound_host: IpAddr) -> bool {
    let Some(host) = extract_host_name(raw_host) else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "[::1]" {
        return true;
    }
    match bound_host {
        IpAddr::V4(v4) => host == v4.to_string(),
        IpAddr::V6(v6) => host.eq_ignore_ascii_case(&format!("[{v6}]")),
    }
}

fn extract_host_name(raw_host: &str) -> Option<&str> {
    let trimmed = raw_host.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        let end = rest.find(']')?;
        let after = &rest[end + 1..];
        if let Some(port) = after.strip_prefix(':') {
            if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
        } else if !after.is_empty() {
            return None;
        }
        return Some(&trimmed[..=end + 1]);
    }
    if let Some((host, port)) = trimmed.rsplit_once(':') {
        if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        return (!host.is_empty()).then_some(host);
    }
    Some(trimmed)
}

async fn serve_ui(State(state): State<GatewayState>) -> Response {
    let html = UI_HTML.replace("__TODAY_UI_CSRF_TOKEN__", &state.ui_csrf_token);
    let mut response = (StatusCode::OK, html).into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        ),
    );
    response
}

pub fn display_host(host: IpAddr) -> String {
    if host.is_unspecified() {
        if host.is_ipv6() {
            "[::1]".into()
        } else {
            "127.0.0.1".into()
        }
    } else if host.is_ipv6() {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

fn account_summary(state: &GatewayState, account: &AccountSnapshot) -> Value {
    let devices = state.sessions.devices().snapshots(&account.account_id);
    let id = state.public_text(&account.account_id);
    json!({
        "id": id,
        "label": id,
        "status": account.status,
        "status_reason": account.status_reason.as_deref().map(|r| state.public_text(r)),
        "active_model": account.active_model_id.as_deref().map(|m| state.public_text(m)),
        "jwt_expires_at": account.jwt_expires_at,
        "quota_plan": account.quota_plan.as_deref().map(|p| state.public_text(p)),
        "quota_progress": account.usage_progress,
        "quota_reset_at": account.reset_at,
        "cooldown_until": account.cooldown_until,
        "device_count": devices.len(),
        "active_device_slots": devices.iter().filter(|device| device.leased).count(),
    })
}

fn all_account_summaries(state: &GatewayState) -> Vec<Value> {
    state
        .sessions
        .accounts()
        .snapshots()
        .iter()
        .map(|account| account_summary(state, account))
        .collect()
}

async fn status(State(state): State<GatewayState>) -> Json<Value> {
    let listen_url = format!(
        "http://{}:{}",
        display_host(state.config.host),
        state.config.port
    );
    let api_key_enabled = state
        .config
        .api_key
        .as_deref()
        .is_some_and(|key| !key.is_empty());
    let recommended_model = MODEL_CATALOG[0].1;

    let accounts = state.sessions.accounts();
    if accounts.snapshots().iter().any(|account| {
        account.status == AccountStatus::Active && account.available_models.is_empty()
    }) {
        accounts.ensure_models_fresh(Duration::from_secs(60)).await;
    }
    let models = collect_model_catalog(&state);

    let env_key_line = if api_key_enabled {
        "\nenv_key = \"TODAY_GW_API_KEY\""
    } else {
        ""
    };
    let codex_config_toml = format!(
        "[model_providers.today]\nname = \"Today AI Local Gateway\"\nbase_url = \"{listen_url}/v1\"\nwire_api = \"responses\"\nrequires_openai_auth = false{env_key_line}"
    );
    let codex_command = format!("codex -c model_provider=today -c model={recommended_model}");

    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "listen_url": listen_url,
        "api_key_enabled": api_key_enabled,
        "active_sessions": state.sessions.session_count(),
        "accounts": all_account_summaries(&state),
        "recommended_model": recommended_model,
        "models": models,
        "effective_config": effective_config(&state),
        "observability": state.observability.snapshot_with_budget_usage(
            &state.config,
            Some(state.sessions.upstream_budget_usage()),
        ),
        "global_circuit_remaining_ms": state
            .sessions
            .circuit_breaker_remaining()
            .map(|duration| duration.as_millis()),
        "codex_config_toml": codex_config_toml,
        "codex_command": codex_command,
    }))
}

fn effective_config(state: &GatewayState) -> Value {
    let config = &state.config;
    json!({
        "host": config.host.to_string(),
        "port": config.port,
        "data_dir": config.data_dir,
        "api_key_enabled": config.api_key.as_deref().is_some_and(|key| !key.is_empty()),
        "msg_api_version": config.msg_api_version,
        "result_data_mode": config.result_data_mode,
        "default_model": config.default_model,
        "fallback_unknown_model": config.fallback_unknown_model,
        "model_aliases": config.model_aliases,
        "upstream_rpm": config.upstream_rpm,
        "upstream_qps": config.upstream_qps,
        "upstream_tpm": config.upstream_tpm,
        "upstream_max_concurrent": config.upstream_max_concurrent,
        "max_devices_per_account": config.max_devices_per_account,
        "config_sources": config.config_sources,
    })
}

async fn diagnostics(State(state): State<GatewayState>) -> Json<Value> {
    let accounts: Vec<_> = state
        .sessions
        .accounts()
        .snapshots()
        .into_iter()
        .map(|account| {
            let devices = state.sessions.devices().snapshots(&account.account_id);
            json!({
                "label": state.public_text(&account.account_id),
                "status": account.status,
                "quota_progress": account.usage_progress,
                "quota_reset_at": account.reset_at,
                "cooldown_until": account.cooldown_until,
                "active_device_slots": devices.iter().filter(|device| device.leased).count(),
                "device_slots": devices.len(),
            })
        })
        .collect();
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "os": std::env::consts::OS,
        "architecture": std::env::consts::ARCH,
        "config": effective_config(&state),
        "accounts": accounts,
        "observability": state.observability.snapshot_with_budget_usage(
            &state.config,
            Some(state.sessions.upstream_budget_usage()),
        ),
        "last_probe": state.observability.last_probe_snapshot(),
        "logs": crate::security::redact::recent_redacted_log_snapshot(),
    }))
}

async fn observability(State(state): State<GatewayState>) -> Json<Value> {
    let mut snapshot =
        serde_json::to_value(state.observability.snapshot_with_budget_usage(
            &state.config,
            Some(state.sessions.upstream_budget_usage()),
        ))
        .unwrap_or_default();
    snapshot["global_circuit_remaining_ms"] = json!(
        state
            .sessions
            .circuit_breaker_remaining()
            .map(|duration| duration.as_millis())
    );
    Json(snapshot)
}

#[derive(Deserialize)]
struct SendOtpRequest {
    phone: String,
    #[serde(default)]
    label: Option<String>,
}

async fn send_otp(
    State(state): State<GatewayState>,
    body: Result<Json<SendOtpRequest>, JsonRejection>,
) -> Result<Json<Value>, UiError> {
    let Json(req) = body?;
    let phone = req.phone.trim();
    if phone.is_empty() {
        return Err(UiError::bad_request("手机号不能为空"));
    }
    let auth = TodayAuth::new(&state.config)
        .and_then(|auth| {
            auth.for_account(
                req.label
                    .as_deref()
                    .filter(|label| !label.trim().is_empty())
                    .map(str::trim)
                    .unwrap_or(phone),
            )
        })
        .map_err(|e| {
            UiError::from_state(
                &state,
                StatusCode::BAD_GATEWAY,
                "auth_init_failed",
                &e.to_string(),
            )
        })?;
    auth.send_phone_otp(phone).await.map_err(|e| {
        let mut error = UiError::from_state(
            &state,
            match (e.status, e.kind) {
                (Some(StatusCode::TOO_MANY_REQUESTS), _) => StatusCode::TOO_MANY_REQUESTS,
                (_, HttpErrorKind::Unavailable) => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::BAD_GATEWAY,
            },
            "send_otp_failed",
            &e.to_string(),
        );
        error.retry_after = e
            .retry_after
            .map(|duration| duration.as_secs().saturating_add(1));
        error
    })?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize)]
struct VerifyOtpRequest {
    phone: String,
    code: String,
    #[serde(default)]
    label: Option<String>,
}

async fn verify_otp(
    State(state): State<GatewayState>,
    body: Result<Json<VerifyOtpRequest>, JsonRejection>,
) -> Result<Json<Value>, UiError> {
    let Json(req) = body?;
    let phone = req.phone.trim();
    let code = req.code.trim();
    if phone.is_empty() || code.is_empty() {
        return Err(UiError::bad_request("手机号和验证码不能为空"));
    }
    let label = normalize_label(req.label);
    let auth = TodayAuth::new(&state.config)
        .and_then(|auth| auth.for_account(&label))
        .map_err(|e| {
            UiError::from_state(
                &state,
                StatusCode::BAD_GATEWAY,
                "auth_init_failed",
                &e.to_string(),
            )
        })?;
    let verified = auth.verify_phone_otp(phone, code).await.map_err(|e| {
        UiError::from_state(
            &state,
            StatusCode::BAD_GATEWAY,
            "verify_otp_failed",
            &e.to_string(),
        )
    })?;
    let jwt = auth
        .exchange_jwt(&verified.session_cookie)
        .await
        .map_err(|e| {
            UiError::from_state(
                &state,
                StatusCode::BAD_GATEWAY,
                "exchange_jwt_failed",
                &e.to_string(),
            )
        })?;
    state
        .sessions
        .accounts()
        .upsert_account(label.clone(), verified.session_cookie, Some(jwt))
        .map_err(|e| {
            let status = if e.kind == HttpErrorKind::Configuration {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            UiError::from_state(&state, status, "save_account_failed", &e.to_string())
        })?;
    let _ = tokio::time::timeout(
        Duration::from_secs(5),
        state.sessions.accounts().refresh_pricing(&label),
    )
    .await;
    let summary = find_account_summary(&state, &label)?;
    Ok(Json(json!({ "account": summary })))
}

#[derive(Deserialize)]
struct CookieRequest {
    cookie: String,
    #[serde(default)]
    label: Option<String>,
}

async fn import_cookie(
    State(state): State<GatewayState>,
    body: Result<Json<CookieRequest>, JsonRejection>,
) -> Result<Json<Value>, UiError> {
    let Json(req) = body?;
    let raw_cookie = req.cookie.trim();
    if raw_cookie.is_empty() {
        return Err(UiError::bad_request("Cookie 或 session_token 不能为空"));
    }
    let label = normalize_label(req.label);
    let cookie = parse_session_cookie_input(raw_cookie).map_err(|e| {
        UiError::from_state(
            &state,
            StatusCode::BAD_REQUEST,
            "invalid_cookie",
            &e.to_string(),
        )
    })?;
    let auth = TodayAuth::new(&state.config)
        .and_then(|auth| auth.for_account(&label))
        .map_err(|e| {
            UiError::from_state(
                &state,
                StatusCode::BAD_GATEWAY,
                "auth_init_failed",
                &e.to_string(),
            )
        })?;
    let jwt = auth.exchange_jwt(&cookie).await.map_err(|e| {
        UiError::from_state(
            &state,
            StatusCode::BAD_GATEWAY,
            "exchange_jwt_failed",
            &e.to_string(),
        )
    })?;
    state
        .sessions
        .accounts()
        .upsert_account(label.clone(), cookie, Some(jwt))
        .map_err(|e| {
            let status = if e.kind == HttpErrorKind::Configuration {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            UiError::from_state(&state, status, "save_account_failed", &e.to_string())
        })?;
    let _ = tokio::time::timeout(
        Duration::from_secs(5),
        state.sessions.accounts().refresh_pricing(&label),
    )
    .await;
    let summary = find_account_summary(&state, &label)?;
    Ok(Json(json!({ "account": summary })))
}

#[derive(Deserialize)]
struct ImportDesktopRequest {
    #[serde(default)]
    app_data_dir: Option<String>,
    #[serde(default)]
    label: Option<String>,
}

async fn import_desktop(
    State(state): State<GatewayState>,
    body: Result<Json<ImportDesktopRequest>, JsonRejection>,
) -> Result<Json<Value>, UiError> {
    let Json(req) = body?;
    let label = normalize_label(req.label);
    let dir = req
        .app_data_dir
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let verified = match dir.as_deref() {
        Some(path) => import_desktop_credentials_from(path),
        None => import_desktop_credentials(),
    }
    .map_err(|e| {
        UiError::from_state(
            &state,
            StatusCode::BAD_REQUEST,
            "import_desktop_failed",
            &e.to_string(),
        )
    })?;
    let auth = TodayAuth::new(&state.config)
        .and_then(|auth| auth.for_account(&label))
        .map_err(|e| {
            UiError::from_state(
                &state,
                StatusCode::BAD_GATEWAY,
                "auth_init_failed",
                &e.to_string(),
            )
        })?;
    let jwt = auth
        .exchange_jwt(&verified.session_cookie)
        .await
        .map_err(|e| {
            UiError::from_state(
                &state,
                StatusCode::BAD_GATEWAY,
                "exchange_jwt_failed",
                &e.to_string(),
            )
        })?;
    state
        .sessions
        .accounts()
        .upsert_account(label.clone(), verified.session_cookie, Some(jwt))
        .map_err(|e| {
            let status = if e.kind == HttpErrorKind::Configuration {
                StatusCode::CONFLICT
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            UiError::from_state(&state, status, "save_account_failed", &e.to_string())
        })?;
    let _ = tokio::time::timeout(
        Duration::from_secs(5),
        state.sessions.accounts().refresh_pricing(&label),
    )
    .await;
    let summary = find_account_summary(&state, &label)?;
    Ok(Json(json!({ "account": summary })))
}

#[derive(Default, Deserialize)]
struct RefreshQuotaRequest {
    #[serde(default)]
    account_id: Option<String>,
}

async fn refresh_quota(
    State(state): State<GatewayState>,
    body: Bytes,
) -> Result<Json<Value>, UiError> {
    let req: RefreshQuotaRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        RefreshQuotaRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|_| {
            UiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_json",
                "请求 JSON 格式无效",
            )
        })?
    };
    let target = req
        .account_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let accounts = state.sessions.accounts();
    let mut errors: HashMap<String, String> = HashMap::new();
    if let Some(id) = target {
        if let Err(err) = accounts.refresh_pricing(&id).await {
            if err.kind == HttpErrorKind::Unavailable && err.to_string().contains("not found") {
                return Err(UiError::from_state(
                    &state,
                    StatusCode::NOT_FOUND,
                    "account_not_found",
                    "未找到指定账号",
                ));
            }
            errors.insert(state.public_text(&id), state.public_text(&err.to_string()));
        }
    } else {
        for account in accounts.snapshots() {
            if let Err(err) = accounts.refresh_pricing(&account.account_id).await {
                errors.insert(
                    state.public_text(&account.account_id),
                    state.public_text(&err.to_string()),
                );
            }
        }
    }
    Ok(Json(json!({
        "accounts": all_account_summaries(&state),
        "errors": errors,
    })))
}

async fn delete_account(
    State(state): State<GatewayState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, UiError> {
    let trimmed = id.trim();
    if trimmed.is_empty() {
        return Err(UiError::bad_request("账号 ID 不能为空"));
    }
    state
        .sessions
        .accounts()
        .remove_account(trimmed)
        .map_err(|e| {
            let status = if e.kind == HttpErrorKind::Unavailable {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::BAD_REQUEST
            };
            UiError::from_state(&state, status, "delete_account_failed", &e.to_string())
        })?;
    if let Err(err) = state.sessions.devices().remove_account(trimmed) {
        tracing::warn!(
            account = %state.public_text(trimmed),
            error = %state.public_text(&err.to_string()),
            "failed to clear connector device slots for removed account"
        );
    }
    Ok(Json(json!({
        "ok": true,
        "deleted": state.public_text(trimmed),
    })))
}

#[derive(Deserialize)]
struct ProbeToolsRequest {
    #[serde(default)]
    account: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default = "default_probe_timeout")]
    timeout_sec: u64,
}

fn default_probe_timeout() -> u64 {
    30
}

impl Default for ProbeToolsRequest {
    fn default() -> Self {
        Self {
            account: None,
            model: None,
            timeout_sec: default_probe_timeout(),
        }
    }
}

async fn probe_tools(
    State(state): State<GatewayState>,
    body: Bytes,
) -> Result<Json<Value>, UiError> {
    let req: ProbeToolsRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        ProbeToolsRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|_| {
            UiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_json",
                "请求 JSON 格式无效",
            )
        })?
    };
    let account = req
        .account
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let model = req
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let timeout_sec = req.timeout_sec.clamp(1, 120);
    let mut report = run_probe_tools_with_options(
        &state.config,
        state.sessions.accounts(),
        state.sessions.devices(),
        account,
        model,
        Duration::from_secs(timeout_sec),
    )
    .await;
    report.diagnostic = report.diagnostic.map(|d| state.public_text(&d));
    let report = json!(report);
    state.observability.set_last_probe(report.clone());
    Ok(Json(report))
}

fn normalize_label(label: Option<String>) -> String {
    label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_owned()
}

fn find_account_summary(state: &GatewayState, label: &str) -> Result<Value, UiError> {
    state
        .sessions
        .accounts()
        .snapshots()
        .into_iter()
        .find(|account| account.account_id == label)
        .map(|account| account_summary(state, &account))
        .ok_or_else(|| {
            UiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "account_missing",
                "账号保存后未找到",
            )
        })
}

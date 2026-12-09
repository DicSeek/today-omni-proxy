use std::{
    collections::BTreeSet,
    future::Future,
    hint::black_box,
    io,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};
use uuid::Uuid;

use crate::{
    config::GatewayConfig,
    today::{
        account_pool::AccountStatus,
        constants::{MODEL_CATALOG, model_alias},
        session_actor::SessionManager,
    },
};

use super::{
    chat_adapter, observability::ObservabilityHub, protocol::ApiError, responses_adapter, ui,
};

#[derive(Clone)]
pub struct GatewayState {
    pub config: GatewayConfig,
    pub sessions: SessionManager,
    pub observability: ObservabilityHub,
    pub ui_csrf_token: String,
}

impl GatewayState {
    pub fn new(config: GatewayConfig, sessions: SessionManager) -> Self {
        let ui_csrf_token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        Self {
            config,
            sessions,
            observability: ObservabilityHub::default(),
            ui_csrf_token,
        }
    }

    pub(super) fn public_text(&self, value: &str) -> String {
        self.sessions
            .accounts()
            .redact_status_text(value, self.config.api_key.as_deref())
    }
}

pub fn build_router(state: GatewayState) -> Router {
    let expected = state
        .config
        .api_key
        .as_ref()
        .filter(|key| !key.is_empty())
        .map(|key| Sha256::digest(key.as_bytes()).into());
    let api = Router::new()
        .route("/models", get(models))
        .route("/responses", post(responses_adapter::handle))
        .route("/chat/completions", post(chat_adapter::handle))
        .layer(DefaultBodyLimit::max(32 * 1024 * 1024))
        .fallback(|| async {
            ApiError::new(
                StatusCode::NOT_FOUND,
                "invalid_request_error",
                "not_found",
                "Unknown API route",
            )
        })
        .layer(middleware::from_fn_with_state(expected, authenticate))
        .layer(middleware::from_fn_with_state(
            state.config.host,
            guard_v1_host,
        ));
    Router::new()
        .route(
            "/",
            get(|| async { (StatusCode::FOUND, [(header::LOCATION, "/ui")]) }),
        )
        .route(
            "/health",
            get(health).layer(middleware::from_fn_with_state(
                state.config.host,
                guard_v1_host,
            )),
        )
        .route("/health/live", get(health_live))
        .route("/health/ready", get(health_ready))
        .nest("/v1", api)
        .merge(ui::router(state.clone()))
        .with_state(state)
}

async fn guard_v1_host(
    State(bound_host): State<IpAddr>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if !request.headers().contains_key(header::HOST) {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "invalid_request_error",
            "forbidden_host",
            "Missing Host header",
        ));
    }
    if let Some(host_value) = request.headers().get(header::HOST) {
        let raw_host = host_value.to_str().map_err(|_| {
            ApiError::new(
                StatusCode::FORBIDDEN,
                "invalid_request_error",
                "forbidden_host",
                "Invalid Host header",
            )
        })?;
        if !ui::is_allowed_host(raw_host, bound_host) {
            return Err(ApiError::new(
                StatusCode::FORBIDDEN,
                "invalid_request_error",
                "forbidden_host",
                "Untrusted Host header",
            ));
        }
    }
    Ok(next.run(request).await)
}

async fn authenticate(
    State(expected): State<Option<[u8; 32]>>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if let Some(expected) = expected
        && !has_valid_key(request.headers(), &expected)
    {
        return Err(ApiError::new(
            StatusCode::UNAUTHORIZED,
            "invalid_request_error",
            "invalid_api_key",
            "Missing or invalid gateway API key",
        ));
    }
    Ok(next.run(request).await)
}

pub(super) fn matches_key(expected: &[u8; 32], key: &[u8]) -> bool {
    let digest = Sha256::digest(key);
    let mut difference = 0;
    for (&expected, &supplied) in expected.iter().zip(digest.iter()) {
        difference |= black_box(expected ^ supplied);
    }
    difference == 0
}

pub(super) fn has_valid_key(headers: &HeaderMap, expected: &[u8; 32]) -> bool {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .map(|value| value.as_bytes())
        .and_then(|bytes| bytes.split_at_checked(7))
        .filter(|(prefix, _)| prefix.eq_ignore_ascii_case(b"Bearer "))
        .map(|(_, key)| key);
    let api_key = headers.get("x-api-key").map(|value| value.as_bytes());
    bearer.is_some_and(|key| matches_key(expected, key))
        | api_key.is_some_and(|key| matches_key(expected, key))
}

struct ReadinessSummary {
    ready: bool,
    reason: &'static str,
    active_accounts: usize,
    total_accounts: usize,
    available_slots: usize,
    max_slots_per_account: usize,
}

fn evaluate_readiness(state: &GatewayState) -> ReadinessSummary {
    let snapshots = state.sessions.accounts().snapshots();
    let total_accounts = snapshots.len();
    let max_slots_per_account = state.sessions.devices().max_slots();
    let mut active_accounts = 0usize;
    let mut available_slots = 0usize;
    for account in &snapshots {
        if account.status == AccountStatus::Active {
            active_accounts += 1;
            let leased = state.sessions.devices().leased_count(&account.account_id);
            let idle = state.sessions.idle_lease_count(&account.account_id);
            available_slots += max_slots_per_account
                .saturating_sub(leased)
                .saturating_add(idle);
        }
    }
    let (ready, reason) = if active_accounts == 0 {
        (false, "no active Today account")
    } else if available_slots == 0 {
        (false, "all connector device slots are busy")
    } else {
        (true, "ready")
    };
    ReadinessSummary {
        ready,
        reason,
        active_accounts,
        total_accounts,
        available_slots,
        max_slots_per_account,
    }
}

async fn health_live() -> (StatusCode, Json<Value>) {
    (
        StatusCode::OK,
        Json(json!({ "status": "ok", "live": true })),
    )
}

async fn health_ready(State(state): State<GatewayState>) -> (StatusCode, Json<Value>) {
    let summary = evaluate_readiness(&state);
    let status = if summary.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(json!({
            "status": if summary.ready { "ok" } else { "unavailable" },
            "ready": summary.ready,
            "reason": summary.reason,
            "active_accounts": summary.active_accounts,
            "total_accounts": summary.total_accounts,
            "available_slots": summary.available_slots,
            "max_slots_per_account": summary.max_slots_per_account
        })),
    )
}

async fn health(State(state): State<GatewayState>, headers: HeaderMap) -> Json<Value> {
    let readiness = evaluate_readiness(&state);
    let full = match state
        .config
        .api_key
        .as_deref()
        .filter(|key| !key.is_empty())
    {
        Some(key) => has_valid_key(&headers, &Sha256::digest(key.as_bytes()).into()),
        None => state.config.host.is_loopback(),
    };
    if !full {
        return Json(json!({
            "status": "ok",
            "live": true,
            "ready": readiness.ready,
            "active_sessions": state.sessions.session_count(),
        }));
    }
    let accounts: Vec<_> = state
        .sessions
        .accounts()
        .snapshots()
        .into_iter()
        .map(|account| {
            let devices = state.sessions.devices().snapshots(&account.account_id);
            json!({
                "account_id": state.public_text(&account.account_id),
                "status": account.status,
                "status_reason": account.status_reason.as_deref().map(|reason| state.public_text(reason)),
                "active_model_id": account.active_model_id.as_deref().map(|id| state.public_text(id)),
                "usage_progress": account.usage_progress,
                "device_count": devices.len(),
                "leased_device_count": devices.iter().filter(|device| device.leased).count()
            })
        })
        .collect();
    Json(json!({
        "status": "ok",
        "live": true,
        "ready": readiness.ready,
        "version": env!("CARGO_PKG_VERSION"),
        "active_sessions": state.sessions.session_count(),
        "accounts": accounts
    }))
}

pub(super) fn collect_model_catalog(state: &GatewayState) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut models = Vec::new();
    for account in state
        .sessions
        .accounts()
        .snapshots()
        .into_iter()
        .filter(|account| account.status == AccountStatus::Active)
    {
        for id in account
            .available_models
            .into_iter()
            .chain(account.active_model_id)
        {
            if state.public_text(&id) == id {
                let alias = model_alias(&id);
                if !alias.is_empty() && seen.insert(alias.clone()) {
                    models.push(alias);
                }
            }
        }
    }
    if models.is_empty() {
        MODEL_CATALOG
            .iter()
            .map(|(_, alias)| (*alias).to_owned())
            .collect()
    } else {
        models
    }
}

async fn models(State(state): State<GatewayState>) -> Json<Value> {
    state
        .sessions
        .accounts()
        .ensure_models_fresh(Duration::from_secs(60))
        .await;
    let data: Vec<_> = collect_model_catalog(&state)
        .into_iter()
        .map(|id| json!({"id": id, "object": "model", "created": 0, "owned_by": "today"}))
        .collect();
    Json(json!({"object": "list", "data": data}))
}

pub async fn bind_listener(config: &GatewayConfig) -> io::Result<TcpListener> {
    TcpListener::bind((config.host, config.port)).await
}

pub async fn run_server(
    state: GatewayState,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let listener = bind_listener(&state.config).await?;
    serve_listener(listener, state, shutdown).await
}

pub async fn serve_listener(
    listener: TcpListener,
    state: GatewayState,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let address = listener.local_addr()?;
    tracing::info!(%address, "Today gateway listening");
    let sessions = state.sessions.clone();
    sessions.accounts().start_refresh_worker();
    let (stop_http, stopping) = oneshot::channel();
    let http = axum::serve(listener, build_router(state))
        .with_graceful_shutdown(async {
            let _ = stopping.await;
        })
        .into_future();
    tokio::pin!(http);
    tokio::select! {
        _ = shutdown => {
            let _ = stop_http.send(());
            let (result, ()) = tokio::join!(http, sessions.shutdown());
            result
        }
        result = &mut http => {
            sessions.shutdown().await;
            result
        }
    }
}

pub struct TestServer {
    pub address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl TestServer {
    pub async fn shutdown(self) -> io::Result<()> {
        let _ = self.stop.send(());
        self.task.await.map_err(io::Error::other)?
    }
}

pub async fn start_test_server(state: GatewayState) -> io::Result<TestServer> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (stop, stopping) = oneshot::channel();
    let task = tokio::spawn(serve_listener(listener, state, async {
        let _ = stopping.await;
    }));
    Ok(TestServer {
        address,
        stop,
        task,
    })
}

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use chrono::{DateTime, TimeDelta, Utc};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, oneshot, watch};
use uuid::Uuid;

use crate::{
    config::GatewayConfig,
    security::secret_store::{SecretStore, StorageMode},
};

use super::{
    auth::{JwtCredential, SessionCookie, TodayAuth},
    background_tasks::BackgroundTasks,
    constants::{model_alias, normalize_model_id},
    http_client::{HttpErrorKind, PricingStatus, TodayHttpClient, TodayHttpError},
};

const REFRESH_MARGIN: TimeDelta = TimeDelta::minutes(10);
const DEFAULT_COOLDOWN: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
    #[default]
    Active,
    AuthExpired,
    Cooldown,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
struct AccountState {
    status: AccountStatus,
    cooldown_until: Option<DateTime<Utc>>,
    active_model_id: Option<String>,
    usage_progress: f64,
    available_models: Vec<String>,
    reset_at: Option<DateTime<Utc>>,
    #[serde(default)]
    quota_plan: Option<String>,
}

impl Default for AccountState {
    fn default() -> Self {
        Self {
            status: AccountStatus::Active,
            cooldown_until: None,
            active_model_id: None,
            usage_progress: 0.0,
            available_models: Vec::new(),
            reset_at: None,
            quota_plan: None,
        }
    }
}

impl AccountState {
    fn available(&self, now: DateTime<Utc>) -> bool {
        self.status != AccountStatus::AuthExpired
            && self.cooldown_until.is_none_or(|until| until <= now)
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct AccountRecord {
    session_cookie: SessionCookie,
    jwt: Option<String>,
    expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    revision: String,
    #[serde(default)]
    state: AccountState,
}

#[derive(Clone, Debug)]
pub struct AccountSnapshot {
    pub account_id: String,
    pub status: AccountStatus,
    pub cooldown_until: Option<DateTime<Utc>>,
    pub active_model_id: Option<String>,
    pub usage_progress: f64,
    pub jwt_expires_at: Option<DateTime<Utc>>,
    pub available_models: Vec<String>,
    pub reset_at: Option<DateTime<Utc>>,
    pub quota_plan: Option<String>,
}

type RefreshResult = Result<String, TodayHttpError>;
type RefreshReceiver = watch::Receiver<Option<RefreshResult>>;

struct RefreshFlight {
    revision: String,
    receiver: RefreshReceiver,
}

#[derive(Default)]
struct AccountLocks {
    refresh: AsyncMutex<Option<RefreshFlight>>,
    model: AsyncMutex<Option<(String, String)>>,
}

struct PoolInner {
    records: Mutex<BTreeMap<String, AccountRecord>>,
    locks: Mutex<HashMap<String, Arc<AccountLocks>>>,
    quota_refreshed_at: Mutex<HashMap<String, Instant>>,
    worker: std::sync::Once,
    tasks: BackgroundTasks,
    store: SecretStore,
    auth: TodayAuth,
    http: TodayHttpClient,
}

#[derive(Clone)]
pub struct AccountPool(Arc<PoolInner>);

impl AccountPool {
    pub fn open(config: &GatewayConfig, mode: StorageMode) -> Result<Self, TodayHttpError> {
        let store = SecretStore::new(config.data_dir.join("accounts.json"), mode);
        Self::new(
            store,
            TodayAuth::new(config)?,
            TodayHttpClient::new(config)?,
        )
    }

    pub fn new(
        store: SecretStore,
        auth: TodayAuth,
        http: TodayHttpClient,
    ) -> Result<Self, TodayHttpError> {
        let records = store.load().map_err(storage_error)?.unwrap_or_default();
        Ok(Self(Arc::new(PoolInner {
            records: Mutex::new(records),
            locks: Mutex::default(),
            quota_refreshed_at: Mutex::default(),
            worker: std::sync::Once::new(),
            tasks: BackgroundTasks::default(),
            store,
            auth,
            http,
        })))
    }

    pub fn start_refresh_worker(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        self.0.worker.call_once(|| {
            let pool = Arc::downgrade(&self.0);
            self.0.tasks.spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(30));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    interval.tick().await;
                    let Some(inner) = pool.upgrade() else { return };
                    let owner = Self(inner);
                    let now = Utc::now();
                    let due: Vec<_> = owner
                        .0
                        .records
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|(_, record)| {
                            record.state.available(now)
                                && record
                                    .expires_at
                                    .is_none_or(|expiry| expiry <= now + REFRESH_MARGIN)
                        })
                        .map(|(id, _)| id.clone())
                        .collect();
                    futures_util::future::join_all(due.iter().map(|id| owner.jwt(id))).await;
                }
            });
        });
    }

    pub(super) async fn shutdown(&self) {
        self.0.tasks.shutdown().await;
    }

    pub fn upsert_account(
        &self,
        account_id: impl Into<String>,
        session_cookie: SessionCookie,
        jwt: Option<JwtCredential>,
    ) -> Result<(), TodayHttpError> {
        let id = account_id.into();
        if id.trim().is_empty() {
            return Err(TodayHttpError::new(
                HttpErrorKind::Configuration,
                "account ID is empty",
            ));
        }
        let record = AccountRecord {
            session_cookie,
            expires_at: jwt.as_ref().map(|jwt| jwt.expires_at),
            jwt: jwt.map(|jwt| jwt.token),
            revision: Uuid::new_v4().to_string(),
            state: AccountState::default(),
        };
        self.update(|records| {
            records.insert(id.clone(), record);
            Ok(())
        })?;
        self.0.quota_refreshed_at.lock().unwrap().remove(&id);
        Ok(())
    }

    pub fn remove_account(&self, account_id: &str) -> Result<(), TodayHttpError> {
        let id = account_id.trim();
        if id.is_empty() {
            return Err(TodayHttpError::new(
                HttpErrorKind::Configuration,
                "account ID is empty",
            ));
        }
        self.update(|records| {
            if records.remove(id).is_none() {
                return Err(TodayHttpError::new(
                    HttpErrorKind::Unavailable,
                    "Today account was not found",
                ));
            }
            Ok(())
        })?;
        self.0.locks.lock().unwrap().remove(id);
        self.0.quota_refreshed_at.lock().unwrap().remove(id);
        Ok(())
    }

    pub fn snapshots(&self) -> Vec<AccountSnapshot> {
        let now = Utc::now();
        self.0
            .records
            .lock()
            .unwrap()
            .iter()
            .map(|(account_id, record)| AccountSnapshot {
                account_id: account_id.clone(),
                status: if record.state.available(now) {
                    AccountStatus::Active
                } else {
                    record.state.status
                },
                cooldown_until: record.state.cooldown_until.filter(|until| *until > now),
                active_model_id: record.state.active_model_id.clone(),
                usage_progress: record.state.usage_progress,
                jwt_expires_at: record.expires_at,
                available_models: record.state.available_models.clone(),
                reset_at: record.state.reset_at,
                quota_plan: record.state.quota_plan.clone(),
            })
            .collect()
    }

    pub fn redact_status_text(&self, text: &str, gateway_key: Option<&str>) -> String {
        let records = self.0.records.lock().unwrap();
        let secrets = records.values().flat_map(|record| {
            [Some(record.session_cookie.token()), record.jwt.as_deref()]
                .into_iter()
                .flatten()
        });
        crate::security::redact::redact_status_text(text, secrets.chain(gateway_key))
    }

    pub fn resolve_model_id(&self, requested: &str) -> String {
        let trimmed = requested.trim();
        if trimmed.is_empty() {
            return normalize_model_id(trimmed);
        }
        let requested_alias = model_alias(trimmed);
        let records = self.0.records.lock().unwrap();
        for record in records.values() {
            if let Some(found) = record
                .state
                .available_models
                .iter()
                .chain(record.state.active_model_id.iter())
                .find(|candidate| candidate.eq_ignore_ascii_case(trimmed))
            {
                return found.clone();
            }
        }
        for record in records.values() {
            if let Some(found) = record
                .state
                .available_models
                .iter()
                .chain(record.state.active_model_id.iter())
                .find(|candidate| model_alias(candidate).eq_ignore_ascii_case(&requested_alias))
            {
                return found.clone();
            }
        }
        normalize_model_id(trimmed)
    }

    pub async fn ensure_models_fresh(&self, ttl: Duration) {
        let now = Utc::now();
        let due: Vec<String> = {
            let records = self.0.records.lock().unwrap();
            let refreshed = self.0.quota_refreshed_at.lock().unwrap();
            records
                .iter()
                .filter(|(id, record)| {
                    record.state.available(now)
                        && (record.state.available_models.is_empty()
                            || refreshed
                                .get(*id)
                                .is_none_or(|instant| instant.elapsed() >= ttl))
                })
                .map(|(id, _)| id.clone())
                .collect()
        };
        if due.is_empty() {
            return;
        }
        futures_util::future::join_all(due.into_iter().map(|id| async move {
            let _ = tokio::time::timeout(Duration::from_secs(5), self.refresh_pricing(&id)).await;
        }))
        .await;
    }

    pub fn select_account(
        &self,
        target_model_id: &str,
        preferred_account_id: Option<&str>,
    ) -> Option<String> {
        self.ranked_accounts(target_model_id, preferred_account_id)
            .into_iter()
            .next()
    }

    pub(crate) fn ranked_accounts(
        &self,
        target_model_id: &str,
        preferred_account_id: Option<&str>,
    ) -> Vec<String> {
        let target = self.resolve_model_id(target_model_id);
        let mut accounts: Vec<_> = self
            .snapshots()
            .into_iter()
            .filter(|account| account.status == AccountStatus::Active)
            .collect();
        accounts.sort_by(|a, b| {
            let priorities = |account: &AccountSnapshot| {
                (
                    preferred_account_id == Some(account.account_id.as_str()),
                    account.active_model_id.as_deref() == Some(target.as_str()),
                )
            };
            priorities(b)
                .cmp(&priorities(a))
                .then_with(|| a.usage_progress.total_cmp(&b.usage_progress))
                .then_with(|| a.account_id.cmp(&b.account_id))
        });
        accounts
            .into_iter()
            .map(|account| account.account_id)
            .collect()
    }

    pub async fn jwt(&self, account_id: &str) -> Result<String, TodayHttpError> {
        let locks = self.locks(account_id);
        let mut refresh = {
            let mut flight = locks.refresh.lock().await;
            let mut record = self.record(account_id)?;
            if let Some(active) = flight
                .as_ref()
                .filter(|active| active.revision == record.revision)
            {
                active.receiver.clone()
            } else {
                let now = Utc::now();
                if !record.state.available(now) {
                    return Err(TodayHttpError::new(
                        HttpErrorKind::Unavailable,
                        "Today account is unavailable",
                    ));
                }
                if record
                    .expires_at
                    .is_some_and(|expiry| expiry > now + REFRESH_MARGIN)
                    && let Some(jwt) = record.jwt.take()
                {
                    return Ok(jwt);
                }
                let (tx, rx) = watch::channel(None);
                *flight = Some(RefreshFlight {
                    revision: record.revision.clone(),
                    receiver: rx.clone(),
                });
                let pool = self.clone();
                let account_id = account_id.to_owned();
                let locks = locks.clone();
                self.0.tasks.spawn(async move {
                    let result = pool.refresh(&account_id, &record).await;
                    let mut flight = locks.refresh.lock().await;
                    tx.send_replace(Some(result));
                    if flight
                        .as_ref()
                        .is_some_and(|active| active.revision == record.revision)
                    {
                        *flight = None;
                    }
                });
                rx
            }
        };
        loop {
            if let Some(result) = refresh.borrow_and_update().clone() {
                return result;
            }
            refresh.changed().await.map_err(|_| {
                TodayHttpError::new(HttpErrorKind::Unavailable, "Today JWT refresh stopped")
            })?;
        }
    }

    pub async fn run_with_model_lock<T, F, Fut>(
        &self,
        account_id: &str,
        target_model_id: &str,
        task: F,
    ) -> Result<T, TodayHttpError>
    where
        F: FnOnce(String) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, TodayHttpError>> + Send + 'static,
        T: Send + 'static,
    {
        let pool = self.clone();
        let account_id = account_id.to_owned();
        let target = self.resolve_model_id(target_model_id);
        let (reply, result) = oneshot::channel();
        // A downstream cancellation cannot release the model lock during an upstream POST.
        self.0.tasks.spawn(async move {
            let locks = pool.locks(&account_id);
            let mut verified_model = locks.model.lock().await;
            if !reply.is_closed() {
                let outcome = pool
                    .run_locked(&account_id, target, task, &reply, &mut verified_model)
                    .await;
                let _ = reply.send(outcome);
            }
        });
        result.await.map_err(|_| {
            TodayHttpError::new(HttpErrorKind::Unavailable, "Today model task stopped")
        })?
    }

    async fn run_locked<T, F, Fut>(
        &self,
        account_id: &str,
        target: String,
        task: F,
        reply: &oneshot::Sender<Result<T, TodayHttpError>>,
        verified_model: &mut Option<(String, String)>,
    ) -> Result<T, TodayHttpError>
    where
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<T, TodayHttpError>>,
    {
        let revision = self.record(account_id)?.revision;
        let jwt = self.jwt(account_id).await?;
        if self.record(account_id)?.revision != revision {
            return Err(account_changed());
        }
        if !verified_model
            .as_ref()
            .is_some_and(|(rev, model)| rev == &revision && model == &target)
        {
            // Clear the cached model before the PUT, since cancellation can leave its outcome unknown.
            *verified_model = None;
            self.update_state_for(account_id, Some(&revision), |state| {
                state.active_model_id = None
            })?;
            if let Err(error) = self.0.http.switch_model_option(&jwt, &target).await {
                self.record_request_error(account_id, &error)?;
                return Err(error);
            }
            self.update_state_for(account_id, Some(&revision), |state| {
                state.active_model_id = Some(target.clone())
            })?;
            *verified_model = Some((revision.clone(), target));
        }
        if self.record(account_id)?.revision != revision {
            return Err(account_changed());
        }
        if reply.is_closed() {
            return Err(TodayHttpError::new(
                HttpErrorKind::Unavailable,
                "Today model task was cancelled before dispatch",
            ));
        }
        let result = task(jwt).await;
        if let Err(error) = &result {
            self.record_request_error(account_id, error)?;
        }
        result
    }

    pub async fn refresh_pricing(&self, account_id: &str) -> Result<PricingStatus, TodayHttpError> {
        let locks = self.locks(account_id);
        let mut verified_model = locks.model.lock().await;
        let revision = self.record(account_id)?.revision;
        let jwt = self.jwt(account_id).await?;
        let status = match self.0.http.get_pricing_status(&jwt).await {
            Ok(status) => status,
            Err(error) => {
                self.record_request_error(account_id, &error)?;
                return Err(error);
            }
        };
        let model = status
            .active_model_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        let mut seen_models = HashSet::new();
        let mut available_models = Vec::new();
        for id in status
            .models
            .iter()
            .filter_map(|model| {
                model.as_str().or_else(|| {
                    ["id", "optionId", "modelId"]
                        .iter()
                        .find_map(|field| model[*field].as_str())
                })
            })
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            if seen_models.insert(id.to_owned()) {
                available_models.push(id.to_owned());
            }
        }
        let mut reset_at = super::auth::parse_expiry(&status.reset_at);
        if reset_at.is_none()
            && let Ok(resets) = self.0.http.get_pricing_resets(&jwt).await
        {
            let data = resets.get("data").unwrap_or(&resets);
            reset_at = super::auth::parse_expiry(&data["resetAt"]).or_else(|| {
                let resets = data.as_array().or_else(|| data["resets"].as_array())?;
                let now = Utc::now();
                resets
                    .iter()
                    .filter_map(|entry| {
                        super::auth::parse_expiry(entry)
                            .or_else(|| super::auth::parse_expiry(&entry["resetAt"]))
                    })
                    .filter(|at| *at >= now)
                    .min()
            });
        }
        let quota_plan = status
            .plan
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                ["name", "title", "id", "plan", "tier"]
                    .iter()
                    .find_map(|field| {
                        status.plan[*field]
                            .as_str()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                    })
            });
        self.update_state_for(account_id, Some(&revision), |state| {
            state.usage_progress = status.usage.progress;
            state.available_models = available_models;
            state.reset_at = reset_at;
            state.quota_plan = quota_plan;
            if let Some(model) = &model {
                state.active_model_id = Some(model.clone());
            }
        })?;
        if let Some(model) = model {
            *verified_model = Some((revision, model));
        }
        self.0
            .quota_refreshed_at
            .lock()
            .unwrap()
            .insert(account_id.to_owned(), Instant::now());
        Ok(status)
    }

    pub(crate) fn record_request_error(
        &self,
        account_id: &str,
        error: &TodayHttpError,
    ) -> Result<(), TodayHttpError> {
        if error.status == Some(StatusCode::TOO_MANY_REQUESTS) {
            self.update_state_for(account_id, None, |state| apply_failure(state, error, false))?;
        }
        Ok(())
    }

    async fn refresh(&self, account_id: &str, previous: &AccountRecord) -> RefreshResult {
        let result = self.0.auth.exchange_jwt(&previous.session_cookie).await;
        self.update(|records| {
            let record = records
                .get_mut(account_id)
                .filter(|record| record.revision == previous.revision)
                .ok_or_else(account_changed)?;
            match &result {
                Ok(jwt) => {
                    record.jwt = Some(jwt.token.clone());
                    record.expires_at = Some(jwt.expires_at);
                    if record.state.available(Utc::now()) {
                        record.state.status = AccountStatus::Active;
                        record.state.cooldown_until = None;
                    }
                }
                Err(error) => apply_failure(&mut record.state, error, true),
            }
            Ok(())
        })?;
        result.map(|jwt| jwt.token)
    }

    fn record(&self, account_id: &str) -> Result<AccountRecord, TodayHttpError> {
        self.0
            .records
            .lock()
            .unwrap()
            .get(account_id)
            .cloned()
            .ok_or_else(|| {
                TodayHttpError::new(HttpErrorKind::Unavailable, "Today account was not found")
            })
    }

    fn locks(&self, account_id: &str) -> Arc<AccountLocks> {
        self.0
            .locks
            .lock()
            .unwrap()
            .entry(account_id.to_owned())
            .or_default()
            .clone()
    }

    fn update_state_for(
        &self,
        account_id: &str,
        revision: Option<&str>,
        change: impl FnOnce(&mut AccountState),
    ) -> Result<(), TodayHttpError> {
        self.update(|records| {
            let record = records
                .get_mut(account_id)
                .filter(|record| revision.is_none_or(|expected| expected == record.revision))
                .ok_or_else(account_changed)?;
            change(&mut record.state);
            Ok(())
        })
    }

    fn update(
        &self,
        change: impl FnOnce(&mut BTreeMap<String, AccountRecord>) -> Result<(), TodayHttpError>,
    ) -> Result<(), TodayHttpError> {
        let mut records = self.0.records.lock().unwrap();
        let mut next = records.clone();
        change(&mut next)?;
        self.0.store.save(&next).map_err(storage_error)?;
        *records = next;
        Ok(())
    }
}

fn account_changed() -> TodayHttpError {
    TodayHttpError::new(
        HttpErrorKind::Unavailable,
        "Today account changed during an upstream operation",
    )
}

fn apply_failure(state: &mut AccountState, error: &TodayHttpError, refresh: bool) {
    match error.status {
        Some(StatusCode::TOO_MANY_REQUESTS) => {
            let retry = error
                .retry_after
                .unwrap_or(DEFAULT_COOLDOWN)
                .max(Duration::from_secs(1));
            let retry = TimeDelta::from_std(retry).unwrap_or(TimeDelta::MAX);
            state.status = AccountStatus::Cooldown;
            state.cooldown_until = Some(
                Utc::now()
                    .checked_add_signed(retry)
                    .unwrap_or(DateTime::<Utc>::MAX_UTC),
            );
        }
        Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) if refresh => {
            state.status = AccountStatus::AuthExpired;
            state.cooldown_until = None;
        }
        _ => {}
    }
}

pub(super) fn storage_error(
    error: crate::security::secret_store::SecretStoreError,
) -> TodayHttpError {
    TodayHttpError::new(HttpErrorKind::Storage, &error.to_string())
}

#[cfg(test)]
mod tests {
    use axum::{Json, Router, routing::get};
    use serde_json::json;
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn resolve_model_id_maps_cached_aliases_and_preserves_mode_prefix() {
        let app = Router::new().route(
            "/v1/pricing/status",
            get(|| async {
                Json(json!({
                    "data": {
                        "status": {
                            "display": { "title": "Pro" },
                            "usage": {
                                "progress": 25,
                                "progressText": "25%",
                                "resetAt": "2030-05-01T00:00:00Z"
                            },
                            "modelOptions": {
                                "selectedOptionId": "model.minimax-m4",
                                "options": [
                                    { "id": "mode.power", "disabled": false },
                                    { "id": "model.minimax-m4", "disabled": false },
                                    { "id": "model.skip", "disabled": true },
                                    { "id": "model.glm-5.4", "disabled": false }
                                ]
                            }
                        }
                    }
                }))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = TempDir::new().unwrap();
        let config = GatewayConfig {
            api_base_url: format!("http://{addr}"),
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
        pool.upsert_account(
            "acct",
            crate::today::auth::parse_session_cookie_input("better-auth.session_token=tok")
                .unwrap(),
            Some(JwtCredential {
                token: "jwt".into(),
                expires_at: Utc::now() + TimeDelta::hours(1),
            }),
        )
        .unwrap();

        pool.refresh_pricing("acct").await.unwrap();
        let snap = pool.snapshots().into_iter().next().unwrap();
        assert_eq!(
            snap.available_models,
            vec!["mode.power", "model.minimax-m4", "model.glm-5.4"]
        );
        assert_eq!(snap.active_model_id.as_deref(), Some("model.minimax-m4"));
        assert!((snap.usage_progress - 0.25).abs() < 1e-9);
        assert_eq!(pool.resolve_model_id("power"), "mode.power");
        assert_eq!(pool.resolve_model_id("MODE.POWER"), "mode.power");
        assert_eq!(pool.resolve_model_id("minimax-m4"), "model.minimax-m4");
        assert_eq!(pool.resolve_model_id("GLM-5.4"), "model.glm-5.4");
        assert_eq!(pool.resolve_model_id("mode.uncached"), "mode.uncached");
        assert_eq!(pool.resolve_model_id("custom-new"), "model.custom-new");

        server.abort();
    }
}

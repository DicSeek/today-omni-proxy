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

use crate::{
    config::GatewayConfig,
    security::{
        redact::redact_text,
        secret_store::{FileFingerprint, SecretStore, StorageMode},
    },
};

use super::{
    auth::{JwtCredential, SessionCookie, TodayAuth, jwt_subject},
    background_tasks::BackgroundTasks,
    constants::{model_alias, normalize_model_id},
    http_client::{HttpErrorKind, PricingStatus, TodayHttpClient, TodayHttpError},
    stealth::{self, Decision},
};

const REFRESH_MARGIN: TimeDelta = TimeDelta::minutes(10);
const DEFAULT_COOLDOWN: Duration = Duration::from_secs(60);
const PRICING_NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(12);
const HOT_RELOAD_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
    #[default]
    Active,
    AuthExpired,
    Cooldown,
    Quarantined,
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
    #[serde(default)]
    status_reason: Option<String>,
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
            status_reason: None,
        }
    }
}

impl AccountState {
    fn available(&self, now: DateTime<Utc>) -> bool {
        !matches!(
            self.status,
            AccountStatus::AuthExpired | AccountStatus::Quarantined
        ) && self.cooldown_until.is_none_or(|until| until <= now)
    }
}

fn deserialize_revision<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Rev {
        Num(u64),
        Str(String),
    }
    match Option::<Rev>::deserialize(deserializer)? {
        Some(Rev::Num(n)) => Ok(n),
        Some(Rev::Str(s)) => Ok(s.parse::<u64>().unwrap_or(1)),
        None => Ok(0),
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct AccountRecord {
    session_cookie: SessionCookie,
    jwt: Option<String>,
    expires_at: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "deserialize_revision")]
    revision: u64,
    #[serde(default)]
    user_id: Option<String>,
    #[serde(default)]
    jwt_generation: u64,
    #[serde(default)]
    deleted: bool,
    #[serde(default)]
    state: AccountState,
}

#[derive(Clone, Debug)]
pub struct AccountSnapshot {
    pub account_id: String,
    pub user_id: Option<String>,
    pub status: AccountStatus,
    pub status_reason: Option<String>,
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
type PricingLockMap = Mutex<HashMap<(String, u64), Arc<AsyncMutex<()>>>>;

struct RefreshFlight {
    revision: u64,
    jwt_generation: u64,
    receiver: RefreshReceiver,
}

const MAX_ACCOUNT_COOLDOWN: Duration = Duration::from_secs(1800);

#[derive(Default)]
struct AccountLocks {
    refresh: AsyncMutex<Option<RefreshFlight>>,
    model: AsyncMutex<Option<(u64, String)>>,
}

struct PoolInner {
    records: Mutex<BTreeMap<String, AccountRecord>>,
    locks: Mutex<HashMap<String, Arc<AccountLocks>>>,
    pricing_locks: PricingLockMap,
    quota_refreshed_at: Mutex<HashMap<String, Instant>>,
    quota_negative_until: Mutex<HashMap<(String, u64), Instant>>,
    disk_fingerprint: Mutex<Option<FileFingerprint>>,
    worker: std::sync::Once,
    tasks: BackgroundTasks,
    store: SecretStore,
    auth: TodayAuth,
    http: TodayHttpClient,
    model_settings: ModelSettings,
}

#[derive(Clone, Default)]
struct ModelSettings {
    default_model: Option<String>,
    fallback_unknown_model: bool,
    aliases: BTreeMap<String, String>,
}

#[derive(Clone)]
pub struct AccountPool(Arc<PoolInner>);

impl AccountPool {
    pub fn open(config: &GatewayConfig, mode: StorageMode) -> Result<Self, TodayHttpError> {
        let store = SecretStore::new(config.data_dir.join("accounts.json"), mode);
        Self::new_with_model_settings(
            store,
            TodayAuth::new(config)?,
            TodayHttpClient::new(config)?,
            ModelSettings {
                default_model: config.default_model.clone(),
                fallback_unknown_model: config.fallback_unknown_model,
                aliases: config.model_aliases.clone(),
            },
        )
    }

    pub fn new(
        store: SecretStore,
        auth: TodayAuth,
        http: TodayHttpClient,
    ) -> Result<Self, TodayHttpError> {
        Self::new_with_model_settings(store, auth, http, ModelSettings::default())
    }

    fn new_with_model_settings(
        store: SecretStore,
        auth: TodayAuth,
        http: TodayHttpClient,
        model_settings: ModelSettings,
    ) -> Result<Self, TodayHttpError> {
        let records = store.load().map_err(storage_error)?.unwrap_or_default();
        let disk_fingerprint = store.fingerprint().map_err(storage_error)?;
        Ok(Self(Arc::new(PoolInner {
            records: Mutex::new(records),
            locks: Mutex::default(),
            pricing_locks: Mutex::default(),
            quota_refreshed_at: Mutex::default(),
            quota_negative_until: Mutex::default(),
            disk_fingerprint: Mutex::new(disk_fingerprint),
            worker: std::sync::Once::new(),
            tasks: BackgroundTasks::default(),
            store,
            auth,
            http,
            model_settings,
        })))
    }

    pub fn reload_from_disk(&self) -> Result<bool, TodayHttpError> {
        let current_fp = self.0.store.fingerprint().map_err(storage_error)?;
        if *self.0.disk_fingerprint.lock().unwrap() == current_fp {
            return Ok(false);
        }
        let _file_lock = self.0.store.lock().map_err(storage_error)?;
        let disk: BTreeMap<String, AccountRecord> = self
            .0
            .store
            .load()
            .map_err(storage_error)?
            .unwrap_or_default();
        let fp = self.0.store.fingerprint().map_err(storage_error)?;
        let mut records = self.0.records.lock().unwrap();
        let mut changed = false;
        let existing_keys: Vec<String> = records.keys().cloned().collect();
        for key in existing_keys {
            if !disk.contains_key(&key) {
                records.remove(&key);
                changed = true;
            }
        }
        for (id, disk_rec) in disk {
            let should_take = records
                .get(&id)
                .is_none_or(|mem_rec| disk_rec.revision > mem_rec.revision);
            if should_take {
                records.insert(id, disk_rec);
                changed = true;
            }
        }
        *self.0.disk_fingerprint.lock().unwrap() = fp;
        Ok(changed)
    }

    pub fn start_refresh_worker(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        self.0.worker.call_once(|| {
            let pool = Arc::downgrade(&self.0);
            self.0.tasks.spawn(async move {
                let mut interval = tokio::time::interval(HOT_RELOAD_INTERVAL);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut ticks: u64 = 0;
                loop {
                    interval.tick().await;
                    let Some(inner) = pool.upgrade() else { return };
                    let owner = Self(inner);
                    let _ = owner.reload_from_disk();
                    ticks = ticks.wrapping_add(1);
                    if ticks % 15 != 1 {
                        continue;
                    }
                    let now = Utc::now();
                    let due: Vec<_> = owner
                        .0
                        .records
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|(_, record)| {
                            !record.deleted
                                && record.state.available(now)
                                && record
                                    .expires_at
                                    .is_none_or(|expiry| expiry <= now + REFRESH_MARGIN)
                        })
                        .map(|(id, _)| id.clone())
                        .collect();
                    for id in due {
                        let _ = owner.jwt(&id).await;
                    }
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
        let user_id = jwt.as_ref().and_then(|cred| jwt_subject(&cred.token));
        let mut subject_to_clear = None;
        self.update(|records| {
            if let Some(uid) = user_id.as_deref()
                && let Some((existing_id, _)) = records
                    .iter()
                    .find(|(k, r)| !r.deleted && *k != &id && r.user_id.as_deref() == Some(uid))
            {
                return Err(TodayHttpError::new(
                    HttpErrorKind::Configuration,
                    &format!(
                        "upstream user '{uid}' is already imported under account '{existing_id}'"
                    ),
                ));
            }
            let prev = records.get(&id);
            let next_rev = prev.map_or(1, |r| r.revision.saturating_add(1).max(1));
            let next_gen = prev.map_or(1, |r| r.jwt_generation.saturating_add(1).max(1));
            let record = AccountRecord {
                session_cookie,
                expires_at: jwt.as_ref().map(|jwt| jwt.expires_at),
                jwt: jwt.map(|jwt| jwt.token),
                revision: next_rev,
                user_id: user_id.clone(),
                jwt_generation: next_gen,
                deleted: false,
                state: AccountState::default(),
            };
            subject_to_clear = Some(subject_key(&id, Some(&record)));
            records.insert(id.clone(), record);
            Ok(())
        })?;
        self.0.http.control.unbind_account(&id);
        if let Some(key) = subject_to_clear {
            self.0.quota_refreshed_at.lock().unwrap().remove(&key);
            self.0
                .quota_negative_until
                .lock()
                .unwrap()
                .retain(|(k, _), _| k != &key);
        }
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
        let mut removed_key = None;
        self.update(|records| {
            let Some(record) = records.get_mut(id).filter(|r| !r.deleted) else {
                return Err(TodayHttpError::new(
                    HttpErrorKind::Unavailable,
                    "Today account was not found",
                ));
            };
            removed_key = Some(subject_key(id, Some(record)));
            record.deleted = true;
            record.revision = record.revision.saturating_add(1).max(1);
            record.session_cookie = SessionCookie::default();
            record.jwt = None;
            record.expires_at = None;
            record.user_id = None;
            record.state = AccountState::default();
            Ok(())
        })?;
        self.0.http.control.unbind_account(id);
        if let Some(key) = removed_key {
            self.0.locks.lock().unwrap().remove(&key);
            self.0.quota_refreshed_at.lock().unwrap().remove(&key);
            self.0
                .quota_negative_until
                .lock()
                .unwrap()
                .retain(|(k, _), _| k != &key);
        }
        Ok(())
    }

    pub fn snapshots(&self) -> Vec<AccountSnapshot> {
        let now = Utc::now();
        self.0
            .records
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, record)| !record.deleted)
            .map(|(account_id, record)| {
                let available = record.state.available(now);
                AccountSnapshot {
                    account_id: account_id.clone(),
                    user_id: record.user_id.clone(),
                    status: if available {
                        AccountStatus::Active
                    } else {
                        record.state.status
                    },
                    status_reason: if available {
                        None
                    } else {
                        record.state.status_reason.clone()
                    },
                    cooldown_until: record.state.cooldown_until.filter(|until| *until > now),
                    active_model_id: record.state.active_model_id.clone(),
                    usage_progress: record.state.usage_progress,
                    jwt_expires_at: record.expires_at,
                    available_models: record.state.available_models.clone(),
                    reset_at: record.state.reset_at,
                    quota_plan: record.state.quota_plan.clone(),
                }
            })
            .collect()
    }

    pub fn account_available(&self, account_id: &str) -> bool {
        self.0
            .records
            .lock()
            .unwrap()
            .get(account_id)
            .is_some_and(|record| !record.deleted && record.state.available(Utc::now()))
    }

    pub fn redact_status_text(&self, text: &str, gateway_key: Option<&str>) -> String {
        let records = self.0.records.lock().unwrap();
        let secrets = records
            .values()
            .filter(|record| !record.deleted)
            .flat_map(|record| {
                [Some(record.session_cookie.token()), record.jwt.as_deref()]
                    .into_iter()
                    .flatten()
            });
        crate::security::redact::redact_status_text(text, secrets.chain(gateway_key))
    }

    pub fn resolve_model_id(&self, requested: &str) -> String {
        let trimmed = requested.trim();
        let configured_target = self
            .0
            .model_settings
            .aliases
            .iter()
            .find(|(alias, _)| alias.eq_ignore_ascii_case(trimmed))
            .map(|(_, target)| target.trim());
        let effective = if trimmed.is_empty() {
            self.0
                .model_settings
                .default_model
                .as_deref()
                .unwrap_or(trimmed)
        } else {
            configured_target.unwrap_or(trimmed)
        };
        if effective.is_empty() {
            return normalize_model_id(effective);
        }
        let requested_alias = model_alias(effective);
        let records = self.0.records.lock().unwrap();
        for record in records.values().filter(|r| !r.deleted) {
            if let Some(found) = record
                .state
                .available_models
                .iter()
                .chain(record.state.active_model_id.iter())
                .find(|candidate| candidate.eq_ignore_ascii_case(effective))
            {
                return found.clone();
            }
        }
        for record in records.values().filter(|r| !r.deleted) {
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
        if self.0.model_settings.fallback_unknown_model
            && !trimmed.is_empty()
            && let Some(default_model) = self.0.model_settings.default_model.as_deref()
        {
            return normalize_model_id(default_model);
        }
        normalize_model_id(effective)
    }

    pub async fn ensure_models_fresh(&self, ttl: Duration) {
        let now = Utc::now();
        let now_inst = Instant::now();
        let due: Vec<String> = {
            let records = self.0.records.lock().unwrap();
            let refreshed = self.0.quota_refreshed_at.lock().unwrap();
            let negative = self.0.quota_negative_until.lock().unwrap();
            records
                .iter()
                .filter(|(id, record)| {
                    if record.deleted || !record.state.available(now) {
                        return false;
                    }
                    let key = subject_key(id, Some(record));
                    if negative
                        .get(&(key.clone(), record.jwt_generation))
                        .is_some_and(|until| *until > now_inst)
                    {
                        return false;
                    }
                    refreshed
                        .get(&key)
                        .is_none_or(|instant| instant.elapsed() >= ttl)
                })
                .map(|(id, _)| id.clone())
                .collect()
        };
        if due.is_empty() {
            return;
        }
        futures_util::future::join_all(due.into_iter().map(|id| async move {
            let _ = tokio::time::timeout(
                Duration::from_secs(5),
                self.refresh_pricing_if_stale(&id, ttl),
            )
            .await;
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
        let target_alias = model_alias(&target);
        let refreshed_keys: HashSet<String> = self
            .0
            .quota_refreshed_at
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        let mut accounts: Vec<_> = self
            .snapshots()
            .into_iter()
            .filter(|account| {
                if account.status != AccountStatus::Active {
                    return false;
                }
                if account.usage_progress >= 1.0 - f64::EPSILON {
                    return false;
                }
                let key = match account.user_id.as_deref().filter(|s| !s.is_empty()) {
                    Some(uid) => format!("user:{uid}"),
                    None => format!("acct:{}", account.account_id),
                };
                let has_catalog =
                    !account.available_models.is_empty() || refreshed_keys.contains(&key);
                if has_catalog {
                    account.available_models.iter().any(|candidate| {
                        candidate.eq_ignore_ascii_case(&target)
                            || model_alias(candidate).eq_ignore_ascii_case(&target_alias)
                    })
                } else {
                    true
                }
            })
            .collect();
        // A quarantined identity sorts last but is never dropped: pushing traffic through
        // it re-burns it, while dropping it would let a single-account pool claim there is
        // no account at all. The weighting below is untouched; this is one more tiebreak.
        let stealth = stealth::global();
        accounts.sort_by(|a, b| {
            let priorities = |account: &AccountSnapshot| {
                (
                    preferred_account_id == Some(account.account_id.as_str()),
                    account.active_model_id.as_deref() == Some(target.as_str()),
                )
            };
            let quarantined = |account: &AccountSnapshot| {
                matches!(
                    stealth.decision(&account.account_id),
                    Decision::Reject { .. }
                ) as u8
            };
            priorities(b)
                .cmp(&priorities(a))
                .then_with(|| quarantined(a).cmp(&quarantined(b)))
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
            if let Some(active) = flight.as_ref().filter(|active| {
                active.revision == record.revision
                    && active.jwt_generation == record.jwt_generation
                    && active.receiver.has_changed().is_ok()
            }) {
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
                    self.0.http.control.bind_jwt(&jwt, account_id);
                    return Ok(jwt);
                }
                let (tx, rx) = watch::channel(None);
                *flight = Some(RefreshFlight {
                    revision: record.revision,
                    jwt_generation: record.jwt_generation,
                    receiver: rx.clone(),
                });
                let pool = self.clone();
                let account_id = account_id.to_owned();
                let locks = locks.clone();
                self.0.tasks.spawn(async move {
                    let result = pool.refresh(&account_id, &record, false).await;
                    let mut flight = locks.refresh.lock().await;
                    tx.send_replace(Some(result));
                    if flight.as_ref().is_some_and(|active| {
                        active.revision == record.revision
                            && active.jwt_generation == record.jwt_generation
                    }) {
                        *flight = None;
                    }
                });
                rx
            }
        };
        loop {
            if let Some(result) = refresh.borrow_and_update().clone() {
                if let Ok(jwt) = &result {
                    self.0.http.control.bind_jwt(jwt, account_id);
                }
                return result;
            }
            refresh.changed().await.map_err(|_| {
                TodayHttpError::new(HttpErrorKind::Unavailable, "Today JWT refresh stopped")
            })?;
        }
    }

    pub async fn refresh_on_unauthorized(
        &self,
        account_id: &str,
        failed_jwt: &str,
    ) -> Result<String, TodayHttpError> {
        let locks = self.locks(account_id);
        let mut refresh = {
            let mut flight = locks.refresh.lock().await;
            let record = self.record(account_id)?;
            let now = Utc::now();
            if !record.state.available(now) {
                return Err(TodayHttpError::new(
                    HttpErrorKind::Unavailable,
                    "Today account is unavailable",
                ));
            }
            if record.jwt.as_deref().is_some_and(|jwt| jwt != failed_jwt)
                && record
                    .expires_at
                    .is_some_and(|expiry| expiry > now + REFRESH_MARGIN)
                && let Some(jwt) = record.jwt
            {
                self.0.http.control.bind_jwt(&jwt, account_id);
                return Ok(jwt);
            }
            if let Some(active) = flight.as_ref().filter(|active| {
                active.revision == record.revision
                    && active.jwt_generation == record.jwt_generation
                    && active.receiver.has_changed().is_ok()
            }) {
                active.receiver.clone()
            } else {
                let record = self.invalidate_jwt(account_id, record.revision)?;
                let (tx, rx) = watch::channel(None);
                *flight = Some(RefreshFlight {
                    revision: record.revision,
                    jwt_generation: record.jwt_generation,
                    receiver: rx.clone(),
                });
                let pool = self.clone();
                let account_id = account_id.to_owned();
                let locks = locks.clone();
                self.0.tasks.spawn(async move {
                    let result = pool.refresh(&account_id, &record, true).await;
                    let mut flight = locks.refresh.lock().await;
                    tx.send_replace(Some(result));
                    if flight.as_ref().is_some_and(|active| {
                        active.revision == record.revision
                            && active.jwt_generation == record.jwt_generation
                    }) {
                        *flight = None;
                    }
                });
                rx
            }
        };
        loop {
            if let Some(result) = refresh.borrow_and_update().clone() {
                if let Ok(jwt) = &result {
                    self.0.http.control.bind_jwt(jwt, account_id);
                }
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
        F: FnMut(String) -> Fut + Send + 'static,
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
        mut task: F,
        reply: &oneshot::Sender<Result<T, TodayHttpError>>,
        verified_model: &mut Option<(u64, String)>,
    ) -> Result<T, TodayHttpError>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<T, TodayHttpError>>,
    {
        let revision = self.record(account_id)?.revision;
        let mut jwt = self.jwt(account_id).await?;
        if self.record(account_id)?.revision != revision {
            return Err(account_changed());
        }
        if !verified_model
            .as_ref()
            .is_some_and(|(rev, model)| rev == &revision && model == &target)
        {
            // Clear the cached model before the PUT, since cancellation can leave its outcome unknown.
            *verified_model = None;
            self.update_state_for(account_id, Some(revision), |state| {
                state.active_model_id = None
            })?;
            if let Err(error) = self.0.http.switch_model_option(&jwt, &target).await {
                if error.status == Some(StatusCode::UNAUTHORIZED) {
                    jwt = self.refresh_on_unauthorized(account_id, &jwt).await?;
                    if let Err(error2) = self.0.http.switch_model_option(&jwt, &target).await {
                        if error2.status == Some(StatusCode::UNAUTHORIZED) {
                            self.mark_auth_expired(account_id, &error2)?;
                        } else {
                            self.record_request_error(account_id, &error2)?;
                        }
                        return Err(error2);
                    }
                } else {
                    self.record_request_error(account_id, &error)?;
                    return Err(error);
                }
            }
            self.update_state_for(account_id, Some(revision), |state| {
                state.active_model_id = Some(target.clone())
            })?;
            *verified_model = Some((revision, target));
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
        match task(jwt.clone()).await {
            Ok(value) => Ok(value),
            Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
                let new_jwt = self.refresh_on_unauthorized(account_id, &jwt).await?;
                match task(new_jwt).await {
                    Ok(value) => Ok(value),
                    Err(error2) => {
                        if error2.status == Some(StatusCode::UNAUTHORIZED) {
                            self.mark_auth_expired(account_id, &error2)?;
                        } else {
                            self.record_request_error(account_id, &error2)?;
                        }
                        Err(error2)
                    }
                }
            }
            Err(error) => {
                self.record_request_error(account_id, &error)?;
                Err(error)
            }
        }
    }

    pub async fn refresh_pricing(&self, account_id: &str) -> Result<PricingStatus, TodayHttpError> {
        let record = self.record(account_id)?;
        let key = subject_key(account_id, Some(&record));
        let pricing_lock = self.pricing_lock(&key, record.jwt_generation);
        let _flight = pricing_lock.lock().await;
        self.refresh_pricing_locked(account_id).await
    }

    async fn refresh_pricing_if_stale(
        &self,
        account_id: &str,
        ttl: Duration,
    ) -> Result<(), TodayHttpError> {
        let record = self.record(account_id)?;
        let key = subject_key(account_id, Some(&record));
        let jwt_gen = record.jwt_generation;
        let pricing_lock = self.pricing_lock(&key, jwt_gen);
        let _flight = pricing_lock.lock().await;
        let current = self.record(account_id)?;
        if !current.state.available(Utc::now()) {
            return Ok(());
        }
        let current_key = subject_key(account_id, Some(&current));
        if self
            .0
            .quota_refreshed_at
            .lock()
            .unwrap()
            .get(&current_key)
            .is_some_and(|instant| instant.elapsed() < ttl)
        {
            return Ok(());
        }
        if self
            .0
            .quota_negative_until
            .lock()
            .unwrap()
            .get(&(current_key, current.jwt_generation))
            .is_some_and(|until| *until > Instant::now())
        {
            return Ok(());
        }
        self.refresh_pricing_locked(account_id).await.map(|_| ())
    }

    async fn refresh_pricing_locked(
        &self,
        account_id: &str,
    ) -> Result<PricingStatus, TodayHttpError> {
        let locks = self.locks(account_id);
        let mut verified_model = locks.model.lock().await;
        let record = self.record(account_id)?;
        let revision = record.revision;
        let key = subject_key(account_id, Some(&record));
        let jwt_gen = record.jwt_generation;
        let mut jwt = self.jwt(account_id).await?;
        let status = match self.0.http.get_pricing_status(&jwt).await {
            Ok(status) => status,
            Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
                match self.refresh_on_unauthorized(account_id, &jwt).await {
                    Ok(new_jwt) => {
                        jwt = new_jwt;
                        match self.0.http.get_pricing_status(&jwt).await {
                            Ok(status) => status,
                            Err(error2) => {
                                if error2.status == Some(StatusCode::UNAUTHORIZED) {
                                    self.mark_auth_expired(account_id, &error2)?;
                                } else {
                                    self.record_request_error(account_id, &error2)?;
                                }
                                self.0.quota_negative_until.lock().unwrap().insert(
                                    (key, jwt_gen),
                                    Instant::now() + PRICING_NEGATIVE_CACHE_TTL,
                                );
                                return Err(error2);
                            }
                        }
                    }
                    Err(refresh_err) => {
                        self.0
                            .quota_negative_until
                            .lock()
                            .unwrap()
                            .insert((key, jwt_gen), Instant::now() + PRICING_NEGATIVE_CACHE_TTL);
                        return Err(refresh_err);
                    }
                }
            }
            Err(error) => {
                self.record_request_error(account_id, &error)?;
                self.0
                    .quota_negative_until
                    .lock()
                    .unwrap()
                    .insert((key, jwt_gen), Instant::now() + PRICING_NEGATIVE_CACHE_TTL);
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
        self.update_state_for(account_id, Some(revision), |state| {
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
        let refreshed_record = self.record(account_id)?;
        let refreshed_key = subject_key(account_id, Some(&refreshed_record));
        self.0
            .quota_negative_until
            .lock()
            .unwrap()
            .remove(&(refreshed_key.clone(), refreshed_record.jwt_generation));
        self.0
            .quota_refreshed_at
            .lock()
            .unwrap()
            .insert(refreshed_key, Instant::now());
        Ok(status)
    }

    pub(crate) fn record_request_error(
        &self,
        account_id: &str,
        error: &TodayHttpError,
    ) -> Result<(), TodayHttpError> {
        if error.kind == HttpErrorKind::Unavailable {
            return Ok(());
        }
        if error.enforcement || super::http_client::enforcement_signal(&error.to_string()) {
            return self.update_state_for(account_id, None, |state| {
                state.status = AccountStatus::Quarantined;
                state.cooldown_until = None;
                state.status_reason = Some(redact_text(&error.to_string()));
            });
        }
        match error.status {
            Some(StatusCode::TOO_MANY_REQUESTS) => {
                self.update(|records| {
                    let target_uid = records
                        .get(account_id)
                        .filter(|r| !r.deleted)
                        .and_then(|r| r.user_id.clone());
                    let record = records
                        .get_mut(account_id)
                        .filter(|r| !r.deleted)
                        .ok_or_else(account_changed)?;
                    apply_failure(&mut record.state, error, false);
                    let cooldown = record.state.cooldown_until;
                    let reason = record.state.status_reason.clone();
                    if let Some(uid) = target_uid {
                        for (id, other) in records.iter_mut() {
                            if id != account_id
                                && !other.deleted
                                && other.user_id.as_deref() == Some(uid.as_str())
                            {
                                other.state.status = AccountStatus::Cooldown;
                                other.state.cooldown_until = cooldown;
                                other.state.status_reason = reason.clone();
                            }
                        }
                    }
                    Ok(())
                })?;
            }
            Some(StatusCode::FORBIDDEN | StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS) => {
                self.update_state_for(account_id, None, |state| {
                    apply_failure(state, error, false);
                })?;
            }
            Some(StatusCode::UNAUTHORIZED) => {
                if let Ok(record) = self.record(account_id) {
                    let _ = self.invalidate_jwt(account_id, record.revision);
                }
            }
            _ => {}
        }
        self.note_identity_advice(account_id);
        Ok(())
    }

    /// Asks the sentinel what this failure means for the account's identity and records
    /// the answer in the log only.
    ///
    /// The pool's own weighting and cooldown arithmetic stay exactly as they were: the
    /// sentinel answers a different question, namely whether rotating this identity would
    /// look like evading the upstream, and whether the upstream is still asking for a
    /// human on it. Acting on that answer is the caller's job, not a ranking change.
    fn note_identity_advice(&self, account_id: &str) {
        let stealth = stealth::global();
        if let Decision::Reject {
            posture,
            retry_after,
        } = stealth.decision(account_id)
        {
            tracing::warn!(
                account_id,
                posture = posture.as_str(),
                retry_after_ms = retry_after.as_millis() as u64,
                "identity is quarantined upstream; wait on it instead of issuing requests"
            );
        }
        if !stealth.rotation_allowed(account_id) {
            tracing::warn!(
                account_id,
                "identity is inside its sticky window; keep the registered device instead of rotating"
            );
        }
    }

    pub(crate) fn mark_auth_expired(
        &self,
        account_id: &str,
        error: &TodayHttpError,
    ) -> Result<(), TodayHttpError> {
        self.update_state_for(account_id, None, |state| {
            state.status = AccountStatus::AuthExpired;
            state.cooldown_until = None;
            state.status_reason = Some(redact_text(&error.to_string()));
        })
    }

    fn invalidate_jwt(
        &self,
        account_id: &str,
        expected_revision: u64,
    ) -> Result<AccountRecord, TodayHttpError> {
        let mut updated = None;
        self.update(|records| {
            let record = records
                .get_mut(account_id)
                .filter(|record| !record.deleted && record.revision == expected_revision)
                .ok_or_else(account_changed)?;
            record.jwt = None;
            record.expires_at = None;
            record.jwt_generation = record.jwt_generation.saturating_add(1).max(1);
            updated = Some(record.clone());
            Ok(())
        })?;
        updated.ok_or_else(account_changed)
    }

    async fn refresh(
        &self,
        account_id: &str,
        previous: &AccountRecord,
        expire_on_failure: bool,
    ) -> RefreshResult {
        let result = self
            .0
            .auth
            .for_account(account_id)?
            .exchange_jwt(&previous.session_cookie)
            .await;
        self.update(|records| {
            let record = records
                .get_mut(account_id)
                .filter(|record| !record.deleted && record.revision == previous.revision)
                .ok_or_else(account_changed)?;
            match &result {
                Ok(jwt) => {
                    record.jwt = Some(jwt.token.clone());
                    record.expires_at = Some(jwt.expires_at);
                    record.jwt_generation = record.jwt_generation.saturating_add(1).max(1);
                    if record.user_id.is_none() {
                        record.user_id = jwt_subject(&jwt.token);
                    }
                    if record.state.available(Utc::now()) {
                        record.state.status = AccountStatus::Active;
                        record.state.cooldown_until = None;
                        record.state.status_reason = None;
                    }
                }
                Err(error) => {
                    apply_failure(&mut record.state, error, true);
                    if expire_on_failure
                        && matches!(
                            error.status,
                            Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
                        )
                    {
                        record.state.status = AccountStatus::AuthExpired;
                        record.state.cooldown_until = None;
                        record.state.status_reason = Some(redact_text(&error.to_string()));
                    }
                }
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
            .filter(|record| !record.deleted)
            .cloned()
            .ok_or_else(|| {
                TodayHttpError::new(HttpErrorKind::Unavailable, "Today account was not found")
            })
    }

    pub(super) fn account_revision(&self, account_id: &str) -> Result<u64, TodayHttpError> {
        self.record(account_id).map(|record| record.revision)
    }

    fn locks(&self, account_id: &str) -> Arc<AccountLocks> {
        let key = {
            let records = self.0.records.lock().unwrap();
            subject_key(account_id, records.get(account_id).filter(|r| !r.deleted))
        };
        self.0.locks.lock().unwrap().entry(key).or_default().clone()
    }

    fn pricing_lock(&self, subject_key: &str, jwt_generation: u64) -> Arc<AsyncMutex<()>> {
        self.0
            .pricing_locks
            .lock()
            .unwrap()
            .entry((subject_key.to_owned(), jwt_generation))
            .or_default()
            .clone()
    }

    fn update_state_for(
        &self,
        account_id: &str,
        revision: Option<u64>,
        change: impl FnOnce(&mut AccountState),
    ) -> Result<(), TodayHttpError> {
        self.update(|records| {
            let record = records
                .get_mut(account_id)
                .filter(|record| {
                    !record.deleted && revision.is_none_or(|expected| expected == record.revision)
                })
                .ok_or_else(account_changed)?;
            change(&mut record.state);
            Ok(())
        })
    }

    fn update(
        &self,
        change: impl FnOnce(&mut BTreeMap<String, AccountRecord>) -> Result<(), TodayHttpError>,
    ) -> Result<(), TodayHttpError> {
        let _file_lock = self.0.store.lock().map_err(storage_error)?;
        let mut records = self.0.records.lock().unwrap();
        let mut disk: BTreeMap<String, AccountRecord> = self
            .0
            .store
            .load()
            .map_err(storage_error)?
            .unwrap_or_default();
        change(&mut disk)?;
        self.0.store.save(&disk).map_err(storage_error)?;
        let fp = self.0.store.fingerprint().map_err(storage_error)?;
        *records = disk;
        *self.0.disk_fingerprint.lock().unwrap() = fp;
        Ok(())
    }
}

fn subject_key(account_id: &str, record: Option<&AccountRecord>) -> String {
    match record
        .and_then(|r| r.user_id.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(uid) => format!("user:{uid}"),
        None => format!("acct:{account_id}"),
    }
}

fn account_changed() -> TodayHttpError {
    TodayHttpError::new(
        HttpErrorKind::Unavailable,
        "Today account changed during an upstream operation",
    )
}

fn apply_failure(state: &mut AccountState, error: &TodayHttpError, refresh: bool) {
    let reason = Some(redact_text(&error.to_string()));
    if error.enforcement || super::http_client::enforcement_signal(&error.to_string()) {
        state.status = AccountStatus::Quarantined;
        state.cooldown_until = None;
        state.status_reason = reason;
        return;
    }
    match error.status {
        Some(StatusCode::TOO_MANY_REQUESTS) => {
            let retry = error
                .retry_after
                .unwrap_or(DEFAULT_COOLDOWN)
                .max(Duration::from_secs(1));
            if retry > MAX_ACCOUNT_COOLDOWN {
                tracing::warn!(
                    original_secs = retry.as_secs(),
                    clamped_secs = MAX_ACCOUNT_COOLDOWN.as_secs(),
                    "clamping account cooldown Retry-After"
                );
            }
            let retry = TimeDelta::seconds(retry.min(MAX_ACCOUNT_COOLDOWN).as_secs() as i64);
            state.status = AccountStatus::Cooldown;
            state.cooldown_until = Some(Utc::now() + retry);
            state.status_reason = reason;
        }
        Some(StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) if refresh => {
            state.status = AccountStatus::AuthExpired;
            state.cooldown_until = None;
            state.status_reason = reason;
        }
        Some(StatusCode::FORBIDDEN | StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS) => {
            state.status = AccountStatus::Quarantined;
            state.cooldown_until = None;
            state.status_reason = reason;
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

    #[test]
    fn account_cooldown_clamps_day_and_maximum_retry_after() {
        for seconds in [86_400, u64::MAX] {
            let mut state = AccountState::default();
            let mut error = TodayHttpError::new(HttpErrorKind::HttpStatus, "rate limited");
            error.status = Some(StatusCode::TOO_MANY_REQUESTS);
            error.retry_after = Some(Duration::from_secs(seconds));
            let before = Utc::now();
            apply_failure(&mut state, &error, false);
            let until = state.cooldown_until.unwrap();
            assert_eq!(state.status, AccountStatus::Cooldown);
            assert!(until >= before + TimeDelta::minutes(30));
            assert!(until <= Utc::now() + TimeDelta::minutes(30));
            let encoded = serde_json::to_string(&state).unwrap();
            let restored: AccountState = serde_json::from_str(&encoded).unwrap();
            assert_eq!(restored.cooldown_until, Some(until));
        }
    }

    #[tokio::test]
    async fn jwt_refresh_recovers_after_panicked_and_cancelled_flights() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route("/api/token", axum::routing::post({
            let calls = calls.clone();
            move || {
                let calls = calls.clone();
                async move {
                    let index = calls.fetch_add(1, Ordering::SeqCst);
                    Json(json!({"token": format!("fresh-{index}"), "expiresAt": Utc::now().timestamp() + 3600}))
                }
            }
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = TempDir::new().unwrap();
        let config = GatewayConfig {
            auth_base_url: format!("http://{address}"),
            data_dir: dir.path().to_path_buf(),
            upstream_rpm: 60_000,
            upstream_qps: 1_000,
            upstream_jitter_ms: 0,
            ..Default::default()
        };
        let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
        for unauthorized in [false, true] {
            for panic_task in [false, true] {
                pool.upsert_account(
                    "acct",
                    crate::today::auth::parse_session_cookie_input(
                        "better-auth.session_token=test",
                    )
                    .unwrap(),
                    Some(JwtCredential {
                        token: "old-jwt".into(),
                        expires_at: Utc::now() - TimeDelta::seconds(1),
                    }),
                )
                .unwrap();
                let record = pool.record("acct").unwrap();
                let locks = pool.locks("acct");
                let (tx, mut rx) = watch::channel(None);
                *locks.refresh.lock().await = Some(RefreshFlight {
                    revision: record.revision,
                    jwt_generation: record.jwt_generation,
                    receiver: rx.clone(),
                });
                let task = tokio::spawn(async move {
                    let _sender = tx;
                    if panic_task {
                        panic!("simulated refresh panic");
                    }
                    std::future::pending::<()>().await;
                });
                if !panic_task {
                    task.abort();
                }
                let error = task.await.unwrap_err();
                assert_eq!(error.is_panic(), panic_task);
                assert!(
                    tokio::time::timeout(Duration::from_secs(2), rx.changed())
                        .await
                        .unwrap()
                        .is_err()
                );
                let before = calls.load(Ordering::SeqCst);
                let refreshed = tokio::time::timeout(Duration::from_secs(5), async {
                    if unauthorized {
                        pool.refresh_on_unauthorized("acct", "old-jwt").await
                    } else {
                        pool.jwt("acct").await
                    }
                })
                .await
                .unwrap()
                .unwrap();
                assert_eq!(refreshed, format!("fresh-{before}"));
                assert_eq!(calls.load(Ordering::SeqCst), before + 1);
                assert!(locks.refresh.lock().await.is_none());
            }
        }
        pool.0.tasks.shutdown().await;
        server.abort();
    }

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
            default_model: Some("glm-5.4".into()),
            fallback_unknown_model: true,
            model_aliases: BTreeMap::from([("gpt-5-codex".into(), "glm-5.4".into())]),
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
        assert_eq!(pool.resolve_model_id("mode.uncached"), "model.glm-5.4");
        assert_eq!(pool.resolve_model_id("gpt-5-codex"), "model.glm-5.4");
        assert_eq!(pool.resolve_model_id("GPT-5-CODEX"), "model.glm-5.4");
        assert_eq!(pool.resolve_model_id("custom-new"), "model.glm-5.4");
        assert_eq!(pool.resolve_model_id(""), "model.glm-5.4");

        server.abort();
    }

    #[tokio::test]
    async fn refresh_on_unauthorized_does_not_expire_account_on_transient_5xx() {
        let app = Router::new().route(
            "/api/token",
            axum::routing::post(|| async {
                (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({ "error": "upstream bad gateway" })),
                )
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = TempDir::new().unwrap();
        let config = GatewayConfig {
            auth_base_url: format!("http://{addr}"),
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
        pool.upsert_account(
            "acct",
            crate::today::auth::parse_session_cookie_input("better-auth.session_token=tok")
                .unwrap(),
            Some(JwtCredential {
                token: "old-jwt".into(),
                expires_at: Utc::now() + TimeDelta::hours(1),
            }),
        )
        .unwrap();

        let err = pool
            .refresh_on_unauthorized("acct", "old-jwt")
            .await
            .unwrap_err();
        assert_eq!(err.status, Some(StatusCode::BAD_GATEWAY));

        let snap = pool.snapshots().into_iter().next().unwrap();
        assert_eq!(snap.status, AccountStatus::Active);

        server.abort();
    }

    #[test]
    fn remove_account_clears_session_cookie_in_disk_tombstone() {
        let dir = TempDir::new().unwrap();
        let config = GatewayConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let pool = AccountPool::open(&config, StorageMode::Plain).unwrap();
        let secret = "super-secret-cookie-value-12345";
        pool.upsert_account(
            "acct",
            crate::today::auth::parse_session_cookie_input(&format!(
                "better-auth.session_token={secret}"
            ))
            .unwrap(),
            Some(JwtCredential {
                token: "jwt-token-xyz".into(),
                expires_at: Utc::now() + TimeDelta::hours(1),
            }),
        )
        .unwrap();

        pool.remove_account("acct").unwrap();
        assert!(pool.snapshots().is_empty());

        let raw = std::fs::read_to_string(dir.path().join("accounts.json")).unwrap();
        assert!(
            !raw.contains(secret),
            "tombstone must not retain session_cookie token"
        );
        assert!(
            !raw.contains("jwt-token-xyz"),
            "tombstone must not retain jwt"
        );
    }
}

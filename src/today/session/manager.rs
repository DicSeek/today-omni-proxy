use std::{
    collections::{HashMap, HashSet, VecDeque},
    hash::Hash,
    sync::{Arc, Mutex},
    time::Duration,
};

use reqwest::StatusCode;
use serde_json::Value;
use tokio::{
    sync::{Mutex as AsyncMutex, mpsc, oneshot, watch},
    task::JoinSet,
    time::Instant,
};
use uuid::Uuid;

use crate::{
    bridge::{
        NormalizedTurnRequest, history_fingerprint,
        media::{IMAGES_REQUIRE_V1, load_image, prepare_images},
    },
    config::{GatewayConfig, MsgApiVersion},
    security::secret_store::StorageMode,
    today::{
        account_pool::AccountPool,
        device_pool::DevicePool,
        http_client::{HttpErrorKind, TodayHttpClient, TodayHttpError},
    },
};

pub(super) struct ActiveRoute {
    pub(super) fingerprint: [u8; 32],
    pub(super) session_key: String,
    pub(super) awaiting_tools: bool,
}

use super::actor::TodaySessionActor;
use super::{
    CachedTurnOutcome, Command, IDEMPOTENCY_CACHE_CAPACITY, IMAGE_UPLOAD_CACHE_CAPACITY,
    KNOWN_RESPONSES_CAPACITY, ToolIdempotencyKey, TurnDispatchError, TurnSubscription,
};

#[derive(Clone)]
pub(super) struct ActorHandle {
    pub(super) id: String,
    pub(super) sender: mpsc::Sender<Command>,
}

pub(super) struct IdleLease {
    pub(super) account_id: String,
    pub(super) idle_since: Instant,
}

pub(super) struct LruCache<K, V> {
    capacity: usize,
    order: VecDeque<K>,
    pub(super) map: HashMap<K, V>,
}

impl<K: Clone + Eq + Hash, V> LruCache<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::with_capacity(capacity),
            map: HashMap::with_capacity(capacity),
        }
    }

    pub(super) fn get(&mut self, key: &K) -> Option<&V> {
        if self.map.contains_key(key) {
            self.order.retain(|item| item != key);
            self.order.push_back(key.clone());
            self.map.get(key)
        } else {
            None
        }
    }

    pub(super) fn contains(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    pub(super) fn insert(&mut self, key: K, value: V) {
        if self.map.contains_key(&key) {
            self.order.retain(|item| item != &key);
        } else if self.order.len() >= self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.map.remove(&oldest);
        }
        self.order.push_back(key.clone());
        self.map.insert(key, value);
    }
}

pub(super) struct CachedUpload {
    pub(super) uploaded_file: Value,
    pub(super) expires_at: Instant,
    pub(super) account_revision: u64,
}

type ImageUploadCache = LruCache<(String, String), Arc<AsyncMutex<Option<CachedUpload>>>>;

pub(super) struct Routes {
    pub(super) actors: HashMap<String, ActorHandle>,
    pub(super) calls: HashMap<String, ActorHandle>,
    pub(super) responses: HashMap<String, ActorHandle>,
    pub(super) sessions: HashMap<String, ActorHandle>,
    pub(super) idle_leases: HashMap<String, IdleLease>,
    pub(super) completed_tool_turns: LruCache<ToolIdempotencyKey, CachedTurnOutcome>,
    pub(super) known_responses: LruCache<String, ()>,
    pub(super) turns: HashMap<String, ActiveRoute>,
    pub(super) active_sessions: HashMap<String, HashSet<String>>,
    pub(super) selected_sessions: HashMap<String, String>,
    pub(super) tasks: JoinSet<()>,
}

impl Default for Routes {
    fn default() -> Self {
        Self {
            actors: HashMap::new(),
            calls: HashMap::new(),
            responses: HashMap::new(),
            sessions: HashMap::new(),
            idle_leases: HashMap::new(),
            completed_tool_turns: LruCache::new(IDEMPOTENCY_CACHE_CAPACITY),
            known_responses: LruCache::new(KNOWN_RESPONSES_CAPACITY),
            turns: HashMap::new(),
            active_sessions: HashMap::new(),
            selected_sessions: HashMap::new(),
            tasks: JoinSet::new(),
        }
    }
}

pub(super) struct ManagerInner {
    pub(super) config: GatewayConfig,
    pub(super) accounts: AccountPool,
    pub(super) devices: DevicePool,
    pub(super) http: TodayHttpClient,
    pub(super) routes: Mutex<Routes>,
    pub(super) image_uploads: Mutex<ImageUploadCache>,
    pub(super) stop: watch::Sender<bool>,
    pub(super) shutdown: AsyncMutex<()>,
}

#[derive(Clone)]
pub struct SessionManager(pub(super) Arc<ManagerInner>);

impl SessionManager {
    pub fn open(config: GatewayConfig, mode: StorageMode) -> Result<Self, TodayHttpError> {
        let http = TodayHttpClient::new(&config)?;
        let accounts = AccountPool::open(&config, mode)?;
        let devices = DevicePool::open(&config, mode)?;
        Self::new(config, accounts, devices, http)
    }

    pub fn new(
        config: GatewayConfig,
        accounts: AccountPool,
        devices: DevicePool,
        http: TodayHttpClient,
    ) -> Result<Self, TodayHttpError> {
        config.validate().map_err(|error| {
            TodayHttpError::new(HttpErrorKind::Configuration, &error.to_string())
        })?;
        Ok(Self(Arc::new(ManagerInner {
            config,
            accounts,
            devices,
            http,
            routes: Mutex::default(),
            image_uploads: Mutex::new(LruCache::new(IMAGE_UPLOAD_CACHE_CAPACITY)),
            stop: watch::channel(false).0,
            shutdown: AsyncMutex::default(),
        })))
    }

    pub fn accounts(&self) -> &AccountPool {
        &self.0.accounts
    }

    pub fn devices(&self) -> &DevicePool {
        &self.0.devices
    }

    pub fn session_count(&self) -> usize {
        self.0.routes.lock().unwrap().actors.len()
    }

    pub fn circuit_breaker_remaining(&self) -> Option<Duration> {
        self.0.http.circuit_breaker_remaining()
    }

    pub fn upstream_budget_usage(&self) -> (u64, u64, u64) {
        self.0.http.upstream_budget_usage()
    }

    pub fn idle_lease_count(&self, account_id: &str) -> usize {
        self.0
            .routes
            .lock()
            .unwrap()
            .idle_leases
            .values()
            .filter(|lease| lease.account_id == account_id)
            .count()
    }

    pub(crate) fn pending_tool_calls<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a str>,
    ) -> HashSet<String> {
        let routes = self.0.routes.lock().unwrap();
        ids.into_iter()
            .filter(|id| routes.calls.contains_key(*id))
            .map(str::to_owned)
            .collect()
    }

    pub(crate) fn lookup_idempotent_tool_outputs(
        &self,
        key: &ToolIdempotencyKey,
    ) -> Option<TurnSubscription> {
        let outcome = self
            .0
            .routes
            .lock()
            .unwrap()
            .completed_tool_turns
            .get(key)
            .cloned()?;
        Some(super::actor::replay_outcome(outcome))
    }

    pub async fn shutdown(&self) {
        let _shutdown = self.0.shutdown.lock().await;
        let mut tasks = {
            let mut routes = self.0.routes.lock().unwrap();
            self.0.stop.send_replace(true);
            std::mem::take(&mut routes.tasks)
        };
        tokio::join!(
            self.0.accounts.shutdown(),
            self.0.devices.shutdown(),
            async { while tasks.join_next().await.is_some() {} },
        );
    }

    pub async fn dispatch_turn(
        &self,
        request: NormalizedTurnRequest,
    ) -> Result<TurnSubscription, TodayHttpError> {
        let key = (!request.tool_outputs.is_empty()).then(|| {
            ToolIdempotencyKey::new(
                &request.tool_outputs,
                request.session_key.as_deref(),
                history_fingerprint(&request.messages),
            )
        });
        self.dispatch_turn_with_key(request, key)
            .await
            .map_err(|error| match error {
                TurnDispatchError::Today(error) => error,
                TurnDispatchError::InvalidImage(error) => {
                    let mut error =
                        TodayHttpError::new(HttpErrorKind::Configuration, error.message());
                    error.status = Some(StatusCode::BAD_REQUEST);
                    error
                }
                TurnDispatchError::CompactionContextUnavailable => {
                    let mut error = TodayHttpError::new(
                        HttpErrorKind::Configuration,
                        "Compaction context is unavailable; resend the ordinary full conversation history",
                    );
                    error.status = Some(StatusCode::BAD_REQUEST);
                    error
                }
            })
    }

    pub(crate) async fn dispatch_turn_with_key(
        &self,
        request: NormalizedTurnRequest,
        idempotency_key: Option<ToolIdempotencyKey>,
    ) -> Result<TurnSubscription, TurnDispatchError> {
        tracing::debug!(
            session_key = request.session_key.is_some(),
            previous_response_id = request.previous_response_id.is_some(),
            tool_outputs = request.tool_outputs.len(),
            messages = request.messages.len(),
            "Routing Today turn"
        );
        if self.0.config.msg_api_version == MsgApiVersion::V3
            && request
                .messages
                .iter()
                .any(|message| !message.images.is_empty())
        {
            return Err(
                TodayHttpError::new(HttpErrorKind::Configuration, IMAGES_REQUIRE_V1).into(),
            );
        }
        let idempotency_key = idempotency_key.filter(|_| !request.tool_outputs.is_empty());
        let mut request = request;
        let request_fingerprint = request.can_fork().then(|| {
            let turn_start = request
                .messages
                .iter()
                .rposition(|message| {
                    matches!(
                        message.role.as_str(),
                        "assistant" | "assistant tool call" | "tool result" | "tool error"
                    )
                })
                .map_or(0, |index| index + 1);
            (request.routing_fingerprint(), turn_start)
        });
        if let Some((_, turn_start)) = request_fingerprint {
            let mut current_turn = request.messages.split_off(turn_start);
            prepare_images(&mut current_turn, 0, load_image)
                .await
                .map_err(TurnDispatchError::InvalidImage)?;
            request.messages.append(&mut current_turn);
        }
        let actor = {
            let mut routes = self.0.routes.lock().unwrap();
            if *self.0.stop.borrow() {
                return Err(
                    super::actor::actor_error("Today session manager is shutting down").into(),
                );
            }
            let actor = if !request.tool_outputs.is_empty() {
                let mut actors = request.tool_outputs.iter().map(|output| {
                    routes.calls.get(&output.call_id).ok_or_else(|| {
                        super::actor::actor_error("tool output has no suspended Today call")
                    })
                });
                match actors.next().expect("at least one tool output") {
                    Ok(found) => {
                        for candidate in actors {
                            if candidate?.id != found.id {
                                return Err(super::actor::actor_error(
                                    "tool outputs belong to different Today sessions",
                                )
                                .into());
                            }
                        }
                        found.clone()
                    }
                    Err(err) => {
                        if let Some(outcome) = idempotency_key
                            .as_ref()
                            .and_then(|key| routes.completed_tool_turns.get(key))
                            .cloned()
                        {
                            return Ok(super::actor::replay_outcome(outcome));
                        }
                        return Err(err.into());
                    }
                }
            } else if let Some(prev_id) = request.previous_response_id.as_ref() {
                if let Some(actor) = routes
                    .responses
                    .get(prev_id)
                    .filter(|actor| !actor.sender.is_closed())
                {
                    actor.clone()
                } else if routes.known_responses.contains(prev_id) {
                    if let Some(actor) = request
                        .session_key
                        .as_ref()
                        .and_then(|key| routes.sessions.get(key))
                        .filter(|actor| !actor.sender.is_closed())
                    {
                        actor.clone()
                    } else {
                        self.spawn_actor(&mut routes, request.session_key.as_deref())
                    }
                } else {
                    return Err(super::actor::actor_error("unknown previous_response_id").into());
                }
            } else if let Some((fingerprint, _)) = request_fingerprint {
                let session_key = request.session_key.as_ref().expect("forkable key");
                let selected_id = routes.selected_sessions.get(session_key);
                let current = selected_id
                    .and_then(|id| routes.actors.get(id))
                    .or_else(|| routes.sessions.get(session_key))
                    .filter(|actor| !actor.sender.is_closed());
                let awaiting_tools = request
                    .session_key
                    .as_ref()
                    .and_then(|key| routes.active_sessions.get(key))
                    .into_iter()
                    .flatten()
                    .find(|id| {
                        routes
                            .turns
                            .get(*id)
                            .is_some_and(|active| active.awaiting_tools)
                    });
                if awaiting_tools.is_some() {
                    return Err(super::actor::actor_error(
                        "Today session is busy or waiting for tool outputs",
                    )
                    .into());
                }
                let mut active_ids = request
                    .session_key
                    .as_ref()
                    .and_then(|key| routes.active_sessions.get(key))
                    .into_iter()
                    .flatten();
                let same_request = active_ids.find(|id| {
                    routes
                        .turns
                        .get(*id)
                        .is_some_and(|active| active.fingerprint == fingerprint)
                });
                let selected = same_request
                    .and_then(|id| routes.actors.get(id))
                    .or_else(|| current.filter(|actor| !routes.turns.contains_key(&actor.id)))
                    .cloned();
                let actor = if let Some(actor) = selected {
                    actor
                } else {
                    tracing::info!(
                        "Forking a distinct concurrent request onto an independent Today session"
                    );
                    self.spawn_actor(&mut routes, request.session_key.as_deref())
                };
                let session_key = request
                    .session_key
                    .clone()
                    .expect("forkable request has key");
                routes.turns.insert(
                    actor.id.clone(),
                    ActiveRoute {
                        fingerprint,
                        session_key: session_key.clone(),
                        awaiting_tools: false,
                    },
                );
                routes
                    .active_sessions
                    .entry(session_key.clone())
                    .or_default()
                    .insert(actor.id.clone());
                routes
                    .selected_sessions
                    .insert(session_key.clone(), actor.id.clone());
                actor
            } else if let Some(actor) = request
                .session_key
                .as_ref()
                .and_then(|key| routes.sessions.get(key))
                .filter(|actor| !actor.sender.is_closed())
            {
                actor.clone()
            } else {
                self.spawn_actor(&mut routes, request.session_key.as_deref())
            };
            if let Some(key) = request.session_key.as_ref() {
                routes.sessions.insert(key.clone(), actor.clone());
            }
            actor
        };
        let (reply, response) = oneshot::channel();
        tracing::debug!(actor_id = %actor.id, "Routed Today turn");
        actor
            .sender
            .send(Command::Turn {
                request: Box::new(request),
                idempotency_key,
                reply,
            })
            .await
            .map_err(|_| super::actor::actor_error("Today session has closed"))?;
        response
            .await
            .map_err(|_| super::actor::actor_error("Today session has closed"))?
    }

    fn spawn_actor(&self, routes: &mut Routes, session_key: Option<&str>) -> ActorHandle {
        let (sender, commands) = mpsc::channel(8);
        let handle = ActorHandle {
            id: Uuid::new_v4().to_string(),
            sender,
        };
        routes.actors.insert(handle.id.clone(), handle.clone());
        if let Some(key) = session_key {
            routes.sessions.insert(key.into(), handle.clone());
        }
        let actor = TodaySessionActor::new(handle.id.clone(), Arc::downgrade(&self.0), &self.0);
        while routes.tasks.try_join_next().is_some() {}
        routes
            .tasks
            .spawn(actor.run(commands, self.0.stop.subscribe()));
        handle
    }
}

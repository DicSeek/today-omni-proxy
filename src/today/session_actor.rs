use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::pending,
    hash::Hash,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use reqwest::StatusCode;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::{
    sync::{Mutex as AsyncMutex, mpsc, oneshot, watch},
    task::JoinSet,
    time::{Instant, sleep_until, timeout},
};
use uuid::Uuid;

use crate::{
    bridge::{
        ActorTurnEvent, MessageImage, NormalizedMessage, NormalizedTool, NormalizedTurnRequest,
        RecoveryMeta, RecoveryMode, TokenUsage, ToolCallItem, ToolChoiceSpec, ToolOutputItem,
        fallback_parser::{has_interruption_marker, parse_fallback_calls},
        history_fingerprint,
        media::{IMAGES_REQUIRE_V1, ImageError, images_to_skip, load_image, prepare_images},
        prompt_builder::{
            AttachmentPayload, PromptPayload, build_followup_prompt, build_prompt,
            truncate_tool_result, truncate_tool_result_with_offsets,
        },
        tool_mapper::ToolMapper,
    },
    config::{GatewayConfig, MsgApiVersion},
    security::{redact::redact_text, secret_store::StorageMode},
};

use super::{
    account_pool::AccountPool,
    device_pool::{DeviceLease, DevicePool},
    http_client::{HttpErrorKind, MessagePart, SendMessage, TodayHttpClient, TodayHttpError},
    ws_client::{
        EventScope, InvocationRequest, MessageUpdate, TodayWsClient, WsEvent, parse_usage,
    },
};

const MAX_BACKFILL_RECONNECTS: u8 = 3;
const BACKFILL_DELAYS_MS: [u64; 5] = [500, 1_000, 2_000, 4_000, 8_000];
const HISTORY_BYTES: usize = 512 * 1024;
const HISTORY_FINGERPRINT_WINDOW: usize = 8_192;
const REBUILD_INSTRUCTION_BYTES: usize = 128 * 1024;
const IDEMPOTENCY_CACHE_CAPACITY: usize = 256;
const KNOWN_RESPONSES_CAPACITY: usize = 1024;
const IMAGE_UPLOAD_CACHE_CAPACITY: usize = 64;
const IMAGE_UPLOAD_CACHE_TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActorState {
    Idle,
    Connecting,
    Streaming,
    CoalescingTools,
    SuspendedWaitingTools,
    CompletedIdle,
    Rebuilding,
    Failed,
}

pub struct TurnSubscription {
    pub response_id: String,
    pub model: String,
    pub events: mpsc::UnboundedReceiver<ActorTurnEvent>,
    pub recovery: watch::Receiver<RecoveryMeta>,
}

impl TurnSubscription {
    pub fn into_event_stream(
        self,
    ) -> tokio_stream::wrappers::UnboundedReceiverStream<ActorTurnEvent> {
        tokio_stream::wrappers::UnboundedReceiverStream::new(self.events)
    }
}

enum Command {
    Turn {
        request: Box<NormalizedTurnRequest>,
        idempotency_key: Option<ToolIdempotencyKey>,
        reply: oneshot::Sender<Result<TurnSubscription, TurnDispatchError>>,
    },
    Preempt {
        reply: oneshot::Sender<bool>,
    },
}

pub(crate) enum TurnDispatchError {
    Today(TodayHttpError),
    InvalidImage(ImageError),
    CompactionContextUnavailable,
}

impl From<TodayHttpError> for TurnDispatchError {
    fn from(error: TodayHttpError) -> Self {
        Self::Today(error)
    }
}

enum TurnSetupError {
    Failed(TodayHttpError),
    ResumeRateLimited(TodayHttpError),
}

#[derive(Clone)]
struct ActorHandle {
    id: String,
    sender: mpsc::Sender<Command>,
}

struct IdleLease {
    account_id: String,
    idle_since: Instant,
}

struct LruCache<K, V> {
    capacity: usize,
    order: VecDeque<K>,
    map: HashMap<K, V>,
}

impl<K: Clone + Eq + Hash, V> LruCache<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::with_capacity(capacity),
            map: HashMap::with_capacity(capacity),
        }
    }

    fn get(&mut self, key: &K) -> Option<&V> {
        if self.map.contains_key(key) {
            self.order.retain(|item| item != key);
            self.order.push_back(key.clone());
            self.map.get(key)
        } else {
            None
        }
    }

    fn contains(&self, key: &K) -> bool {
        self.map.contains_key(key)
    }

    fn insert(&mut self, key: K, value: V) {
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

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) struct ToolIdempotencyKey {
    session_key: Option<String>,
    outputs: Vec<(String, [u8; 32], bool)>,
    history: [u8; 32],
}

#[derive(Clone)]
struct CachedTurnOutcome {
    response_id: String,
    model: String,
    recovery: RecoveryMeta,
    events: Vec<ActorTurnEvent>,
}

impl ToolIdempotencyKey {
    pub(crate) fn new<'a>(
        outputs: impl IntoIterator<Item = &'a ToolOutputItem>,
        session_key: Option<&str>,
        history: [u8; 32],
    ) -> Self {
        let mut items: Vec<(String, [u8; 32], bool)> = outputs
            .into_iter()
            .map(|output| {
                let encoded = serde_json::to_vec(&output.output).unwrap_or_default();
                let mut hasher = Sha256::new();
                hasher.update((encoded.len() as u64).to_le_bytes());
                hasher.update(encoded);
                hasher.update((output.images.len() as u64).to_le_bytes());
                for image in &output.images {
                    hasher.update(image.fingerprint());
                    hasher.update(image.text_offset.unwrap_or(usize::MAX).to_le_bytes());
                }
                let digest: [u8; 32] = hasher.finalize().into();
                (output.call_id.clone(), digest, output.is_error)
            })
            .collect();
        items.sort_unstable();
        Self {
            session_key: session_key.map(str::to_owned),
            outputs: items,
            history,
        }
    }
}

struct CachedUpload {
    uploaded_file: Value,
    expires_at: Instant,
    account_revision: u64,
}

type ImageUploadCache = LruCache<(String, String), Arc<AsyncMutex<Option<CachedUpload>>>>;

struct Routes {
    actors: HashMap<String, ActorHandle>,
    calls: HashMap<String, ActorHandle>,
    responses: HashMap<String, ActorHandle>,
    sessions: HashMap<String, ActorHandle>,
    idle_leases: HashMap<String, IdleLease>,
    completed_tool_turns: LruCache<ToolIdempotencyKey, CachedTurnOutcome>,
    known_responses: LruCache<String, ()>,
    tasks: JoinSet<()>,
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
            tasks: JoinSet::new(),
        }
    }
}

struct ManagerInner {
    config: GatewayConfig,
    accounts: AccountPool,
    devices: DevicePool,
    http: TodayHttpClient,
    routes: Mutex<Routes>,
    image_uploads: Mutex<ImageUploadCache>,
    stop: watch::Sender<bool>,
    shutdown: AsyncMutex<()>,
}

#[derive(Clone)]
pub struct SessionManager(Arc<ManagerInner>);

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
        Some(replay_outcome(outcome))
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
        let actor = {
            let mut routes = self.0.routes.lock().unwrap();
            if *self.0.stop.borrow() {
                return Err(actor_error("Today session manager is shutting down").into());
            }
            if !request.tool_outputs.is_empty() {
                let mut actors = request.tool_outputs.iter().map(|output| {
                    routes
                        .calls
                        .get(&output.call_id)
                        .ok_or_else(|| actor_error("tool output has no suspended Today call"))
                });
                match actors.next().expect("at least one tool output") {
                    Ok(found) => {
                        for candidate in actors {
                            if candidate?.id != found.id {
                                return Err(actor_error(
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
                            return Ok(replay_outcome(outcome));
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
                    return Err(actor_error("unknown previous_response_id").into());
                }
            } else if let Some(actor) = request
                .session_key
                .as_ref()
                .and_then(|key| routes.sessions.get(key))
                .filter(|actor| !actor.sender.is_closed())
            {
                actor.clone()
            } else {
                self.spawn_actor(&mut routes, request.session_key.as_deref())
            }
        };
        let (reply, response) = oneshot::channel();
        actor
            .sender
            .send(Command::Turn {
                request: Box::new(request),
                idempotency_key,
                reply,
            })
            .await
            .map_err(|_| actor_error("Today session has closed"))?;
        response
            .await
            .map_err(|_| actor_error("Today session has closed"))?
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

struct ActiveTurn {
    response_id: String,
    model_name: String,
    events: mpsc::UnboundedSender<ActorTurnEvent>,
    recovery: watch::Sender<RecoveryMeta>,
    deadline: Instant,
    text: String,
    required_retry: bool,
    pump_count: u8,
    backfill_reconnects: u8,
    backfill_polls: u8,
    ws_live_progress: bool,
    idempotency_key: Option<ToolIdempotencyKey>,
    recorded_events: Vec<ActorTurnEvent>,
}

struct PendingCall {
    call: ToolCallItem,
    upstream_id: Option<String>,
    cancelled: bool,
}

#[derive(Default)]
struct TextCursor {
    text: String,
    reasoning: String,
}

#[derive(Default)]
struct RunCursor {
    client_message_id: String,
    run_id: Option<String>,
    seen_events: HashSet<String>,
    messages: HashMap<String, TextCursor>,
    last_message_id: Option<String>,
}

pub struct TodaySessionActor {
    id: String,
    manager: Weak<ManagerInner>,
    config: GatewayConfig,
    accounts: AccountPool,
    devices: DevicePool,
    http: TodayHttpClient,
    state: ActorState,
    ws: Option<TodayWsClient>,
    binding: Option<DeviceLease>,
    mapper: Option<ToolMapper>,
    model: String,
    tools: Vec<NormalizedTool>,
    tool_choice: ToolChoiceSpec,
    instructions: String,
    history: Vec<NormalizedMessage>,
    // Keep a bounded suffix for shortened transcript overlap; the rolling
    // digest and count cover full transcripts after older messages are evicted.
    history_fingerprints: VecDeque<[u8; 32]>,
    history_fingerprint_count: usize,
    history_fingerprint_digest: [u8; 32],
    batch_history: Vec<NormalizedMessage>,
    conversation_id: Option<String>,
    cursor: RunCursor,
    turn: Option<ActiveTurn>,
    awaiting_calls: Vec<PendingCall>,
    queued_calls: Vec<PendingCall>,
    seen_invocations: HashSet<String>,
    coalesce_start: Option<Instant>,
    coalesce_deadline: Option<Instant>,
    progress_deadline: Option<Instant>,
    backfill_deadline: Option<Instant>,
    idle_deadline: Instant,
    batch_needs_rebuild: bool,
    resumed_native: bool,
    evicted: bool,
}

impl TodaySessionActor {
    fn new(id: String, manager: Weak<ManagerInner>, deps: &ManagerInner) -> Self {
        Self {
            id,
            manager,
            config: deps.config.clone(),
            accounts: deps.accounts.clone(),
            devices: deps.devices.clone(),
            http: deps.http.clone(),
            state: ActorState::Idle,
            ws: None,
            binding: None,
            mapper: None,
            model: String::new(),
            tools: Vec::new(),
            tool_choice: ToolChoiceSpec::Auto,
            instructions: String::new(),
            history: Vec::new(),
            history_fingerprints: VecDeque::new(),
            history_fingerprint_count: 0,
            history_fingerprint_digest: [0; 32],
            batch_history: Vec::new(),
            conversation_id: None,
            cursor: RunCursor::default(),
            turn: None,
            awaiting_calls: Vec::new(),
            queued_calls: Vec::new(),
            seen_invocations: HashSet::new(),
            coalesce_start: None,
            coalesce_deadline: None,
            progress_deadline: None,
            backfill_deadline: None,
            idle_deadline: after(deps.config.session_idle_ttl_ms),
            batch_needs_rebuild: false,
            resumed_native: false,
            evicted: false,
        }
    }

    async fn run(mut self, commands: mpsc::Receiver<Command>, mut stop: watch::Receiver<bool>) {
        let stopping = tokio::select! {
            biased;
            _ = stop.wait_for(|stopping| *stopping) => true,
            _ = self.process(commands) => false,
        };
        if stopping {
            self.fail("Today session is shutting down");
        }
        if let Some(ws) = self.ws.take() {
            ws.shutdown().await;
        }
    }

    async fn process(&mut self, mut commands: mpsc::Receiver<Command>) {
        loop {
            let turn_deadline = self.turn.as_ref().map(|turn| turn.deadline);
            let idle_deadline = self.turn.is_none().then_some(self.idle_deadline);
            let turn_closed = async {
                if let Some(turn) = &self.turn {
                    turn.events.closed().await;
                } else {
                    pending::<()>().await;
                }
            };
            tokio::select! {
                biased;
                _ = wait_for(turn_deadline) => self.fail("Today turn timed out"),
                _ = turn_closed => {
                    self.abort_disconnected_consumer().await;
                    break;
                }
                _ = wait_for(idle_deadline) => break,
                _ = wait_for(self.coalesce_deadline) => self.emit_batch().await,
                _ = wait_for(self.progress_deadline) => self.progress().await,
                _ = wait_for(self.backfill_deadline) => {
                    if let Some(consumer) = self.turn.as_ref().map(|turn| turn.events.clone()) {
                        tokio::select! {
                            biased;
                            _ = consumer.closed() => self.abort_disconnected_consumer().await,
                            result = self.poll_backfill() => {
                                if let Err(error) = result { self.fail(&error.to_string()); }
                            }
                        }
                    } else if let Err(error) = self.poll_backfill().await {
                        self.fail(&error.to_string());
                    }
                }
                command = commands.recv() => {
                    let Some(command) = command else { break };
                    self.handle_command(command).await;
                }
                event = next_ws(&mut self.ws) => {
                    let action = async {
                        if let Some(event) = event {
                            self.handle_ws(event).await
                        } else if let Some(consumer) = self.turn.as_ref().map(|turn| turn.events.clone()) {
                            tokio::select! {
                                biased;
                                _ = consumer.closed() => {
                                    self.abort_disconnected_consumer().await;
                                    Ok(())
                                }
                                _ = self.disconnected() => Ok(()),
                            }
                        } else {
                            self.disconnected().await;
                            Ok(())
                        }
                    };
                    let result = if let Some(deadline) = turn_deadline {
                        tokio::time::timeout_at(deadline, action).await
                            .unwrap_or_else(|_| Err(actor_error("Today turn timed out")))
                    } else {
                        action.await
                    };
                    if let Err(error) = result { self.fail(&error.to_string()); }
                }
            }
            if self.state == ActorState::Failed {
                break;
            }
        }
    }

    async fn handle_command(&mut self, command: Command) {
        match command {
            Command::Preempt { reply } => {
                if self.state == ActorState::CompletedIdle {
                    self.clear_idle_lease();
                    if let Some(ws) = self.ws.take() {
                        ws.shutdown().await;
                    }
                    self.binding.take();
                    self.conversation_id = None;
                    self.evicted = true;
                    let _ = reply.send(true);
                } else {
                    let _ = reply.send(false);
                }
            }
            Command::Turn {
                request,
                idempotency_key,
                reply,
            } => {
                self.handle_turn_command(*request, idempotency_key, reply)
                    .await;
            }
        }
    }

    async fn handle_turn_command(
        &mut self,
        mut request: NormalizedTurnRequest,
        idempotency_key: Option<ToolIdempotencyKey>,
        mut reply: oneshot::Sender<Result<TurnSubscription, TurnDispatchError>>,
    ) {
        if reply.is_closed() {
            return;
        }
        if request.has_compaction && !self.can_continue_compaction_request(&request) {
            let _ = reply.send(Err(TurnDispatchError::CompactionContextUnavailable));
            if self.state == ActorState::Idle
                && self.conversation_id.is_none()
                && self.binding.is_none()
            {
                self.state = ActorState::Failed;
                self.remove_all_routes();
            }
            return;
        }
        let allowed = if request.tool_outputs.is_empty() {
            matches!(self.state, ActorState::Idle | ActorState::CompletedIdle)
        } else {
            matches!(
                self.state,
                ActorState::SuspendedWaitingTools | ActorState::Rebuilding
            )
        };
        if !allowed {
            let _ = reply.send(Err(actor_error(
                "Today session is busy or waiting for tool outputs",
            )
            .into()));
            return;
        }
        if let Err(error) = self.validate_outputs(&request.tool_outputs) {
            let _ = reply.send(Err(error.into()));
            return;
        }
        let mapper = if request.tool_outputs.is_empty() {
            match ToolMapper::new(
                &request.tools,
                &request.tool_choice,
                self.config.allow_cloud_web_search,
            ) {
                Ok(mapper) => Some(mapper),
                Err(error) => {
                    let _ = reply.send(Err(TodayHttpError::new(
                        HttpErrorKind::Configuration,
                        &error.to_string(),
                    )
                    .into()));
                    return;
                }
            }
        } else {
            let tools_provided = request.tools_specified || !request.tools.is_empty();
            let choice_provided =
                request.tool_choice_specified || request.tool_choice != ToolChoiceSpec::Auto;
            if tools_provided || choice_provided {
                let tools_ref = if tools_provided {
                    &request.tools
                } else {
                    &self.tools
                };
                let choice_ref = if choice_provided {
                    &request.tool_choice
                } else {
                    &self.tool_choice
                };
                match ToolMapper::new(tools_ref, choice_ref, self.config.allow_cloud_web_search) {
                    Ok(mapper) => Some(mapper),
                    Err(error) => {
                        let _ = reply.send(Err(TodayHttpError::new(
                            HttpErrorKind::Configuration,
                            &error.to_string(),
                        )
                        .into()));
                        return;
                    }
                }
            } else {
                None
            }
        };
        let image_result = tokio::select! {
            biased;
            _ = reply.closed() => return,
            result = self.prepare_turn_images(&mut request) => result,
        };
        if let Err(error) = image_result {
            if self.state == ActorState::Idle && request.session_key.is_none() {
                self.state = ActorState::Failed;
            }
            let _ = reply.send(Err(TurnDispatchError::InvalidImage(error)));
            return;
        }
        let response_id = format!("resp_{}", Uuid::new_v4().simple());
        let (events, receiver) = mpsc::unbounded_channel();
        let (recovery, recovery_updates) = watch::channel(RecoveryMeta::default());
        let session_key = request.session_key.clone();
        let requested_model = request.model.trim().to_owned();
        let model_name = if requested_model.is_empty() {
            self.model.clone()
        } else {
            requested_model
        };
        let turn = ActiveTurn {
            response_id: response_id.clone(),
            model_name: model_name.clone(),
            events,
            recovery,
            deadline: after(self.config.turn_timeout_ms),
            text: String::new(),
            required_retry: false,
            pump_count: 0,
            backfill_reconnects: 0,
            backfill_polls: 0,
            ws_live_progress: false,
            idempotency_key,
            recorded_events: Vec::new(),
        };
        let limit = Duration::from_millis(self.config.turn_timeout_ms);
        let result = tokio::select! {
            biased;
            _ = reply.closed() => Err(TurnSetupError::Failed(actor_error("Today consumer disconnected"))),
            res = timeout(limit, async {
                if request.tool_outputs.is_empty() {
                    self.clear_idle_lease();
                    self.turn = Some(turn);
                    self.begin(request, mapper.expect("begin has mapper"))
                        .await
                        .map_err(TurnSetupError::Failed)
                } else {
                    self.resume(request, mapper, turn).await
                }
            }) => res.unwrap_or_else(|_| Err(TurnSetupError::Failed(actor_error("Today turn setup timed out")))),
        };
        match result {
            Ok(()) => {
                let model = if model_name.is_empty() {
                    self.model.clone()
                } else {
                    model_name
                };
                if let Some(turn) = &mut self.turn {
                    turn.model_name = model.clone();
                }
                self.register_response(&response_id, session_key);
                if reply
                    .send(Ok(TurnSubscription {
                        response_id,
                        model,
                        events: receiver,
                        recovery: recovery_updates,
                    }))
                    .is_err()
                {
                    self.abort_disconnected_consumer().await;
                }
            }
            Err(TurnSetupError::ResumeRateLimited(error)) => {
                let _ = reply.send(Err(error.into()));
            }
            Err(TurnSetupError::Failed(error)) => {
                self.fail(&error.to_string());
                let _ = reply.send(Err(error.into()));
            }
        }
    }

    fn can_continue_compaction_request(&self, request: &NormalizedTurnRequest) -> bool {
        if self.state != ActorState::CompletedIdle
            || self.conversation_id.is_none()
            || self.evicted
            || self.ws.as_ref().is_none_or(TodayWsClient::is_closed)
            || request.messages.is_empty()
            || !request.tool_outputs.is_empty()
            || request
                .messages
                .iter()
                .any(|message| !message.images.is_empty())
        {
            return false;
        }
        let model_unchanged = request.model.trim().is_empty()
            || self.accounts.resolve_model_id(&request.model) == self.model;
        let instructions_unchanged = !(request.instructions_specified
            || !request.instructions.is_empty())
            || request.instructions == self.instructions;
        let tools_unchanged =
            !(request.tools_specified || !request.tools.is_empty()) || request.tools == self.tools;
        let choice_unchanged = !(request.tool_choice_specified
            || request.tool_choice != ToolChoiceSpec::Auto)
            || request.tool_choice == self.tool_choice;
        model_unchanged && instructions_unchanged && tools_unchanged && choice_unchanged
    }

    fn validate_outputs(&self, outputs: &[ToolOutputItem]) -> Result<(), TodayHttpError> {
        if outputs.is_empty() {
            return Ok(());
        }
        let mut ids = HashSet::new();
        for output in outputs {
            if !ids.insert(output.call_id.as_str())
                || !self
                    .awaiting_calls
                    .iter()
                    .any(|pending| pending.call.call_id == output.call_id)
            {
                return Err(actor_error("unexpected or duplicate Today tool output"));
            }
        }
        if self
            .awaiting_calls
            .iter()
            .any(|pending| !pending.cancelled && !ids.contains(pending.call.call_id.as_str()))
        {
            return Err(actor_error(
                "outputs for all pending Today tool calls are required",
            ));
        }
        Ok(())
    }

    async fn prepare_turn_images(
        &self,
        request: &mut NormalizedTurnRequest,
    ) -> Result<(), ImageError> {
        if !request.tool_outputs.is_empty() || request.messages.len() > 1 {
            self.drop_replayed_messages(&mut request.messages);
        }
        let turn_start = if self.state == ActorState::Idle {
            request
                .messages
                .iter()
                .rposition(|message| {
                    matches!(
                        message.role.as_str(),
                        "assistant" | "assistant tool call" | "tool result" | "tool error"
                    )
                })
                .map_or(0, |index| index + 1)
        } else {
            0
        };
        let output_image_start = request.messages.len();
        let output_count = request.tool_outputs.len();
        for output in &mut request.tool_outputs {
            request.messages.push(NormalizedMessage {
                role: "tool result".into(),
                content: output.output.as_str().unwrap_or_default().to_owned(),
                images: std::mem::take(&mut output.images),
            });
        }
        prepare_images(&mut request.messages, turn_start, load_image).await?;
        let output_messages = request.messages.split_off(output_image_start);
        for (output, message) in request
            .tool_outputs
            .iter_mut()
            .zip(output_messages.into_iter().take(output_count))
        {
            output.images = message.images;
        }
        request
            .messages
            .retain(|message| !message.is_empty_assistant());
        Ok(())
    }

    async fn begin(
        &mut self,
        request: NormalizedTurnRequest,
        mapper: ToolMapper,
    ) -> Result<(), TodayHttpError> {
        self.state = ActorState::Connecting;
        self.model = self.accounts.resolve_model_id(&request.model);
        self.tools = request.tools;
        self.tool_choice = request.tool_choice;
        let instructions_changed =
            self.instructions != request.instructions && !request.instructions.is_empty();
        if instructions_changed {
            self.instructions = request.instructions;
        }
        self.mapper = Some(mapper);
        let was_evicted = std::mem::take(&mut self.evicted);
        if was_evicted {
            self.set_recovery(RecoveryMode::Rebuilt);
        }
        self.ensure_connected(request.preferred_account_id.as_deref())
            .await?;
        let new_task = self.conversation_id.is_none();
        let fresh = request.messages;
        let replay = new_task && !self.history.is_empty();
        let instructions = if was_evicted || replay {
            truncate_tool_result(&self.instructions, REBUILD_INSTRUCTION_BYTES)
        } else if new_task || instructions_changed {
            self.instructions.clone()
        } else {
            String::new()
        };
        if replay {
            self.set_recovery(RecoveryMode::Rebuilt);
            let mut full_history = self.history.clone();
            full_history.extend(fresh.iter().cloned());
            self.post_prompt(&instructions, &full_history, true).await?;
        } else {
            self.post_prompt(&instructions, &fresh, new_task).await?;
        }
        self.extend_history(fresh);
        Ok(())
    }

    async fn resume(
        &mut self,
        request: NormalizedTurnRequest,
        new_mapper: Option<ToolMapper>,
        turn: ActiveTurn,
    ) -> Result<(), TurnSetupError> {
        let model = (!request.model.trim().is_empty())
            .then(|| self.accounts.resolve_model_id(&request.model))
            .filter(|model| model != &self.model);
        let instructions_changed = (request.instructions_specified
            || !request.instructions.is_empty())
            && request.instructions != self.instructions;
        let tools_changed =
            (request.tools_specified || !request.tools.is_empty()) && request.tools != self.tools;
        let tool_choice_changed = (request.tool_choice_specified
            || request.tool_choice != ToolChoiceSpec::Auto)
            && request.tool_choice != self.tool_choice;
        let policy_changed =
            model.is_some() || instructions_changed || tools_changed || tool_choice_changed;

        let mut native = !policy_changed
            && self.state == ActorState::SuspendedWaitingTools
            && self.ws.as_ref().is_some_and(|ws| !ws.is_closed())
            && request.messages.is_empty()
            && request
                .tool_outputs
                .iter()
                .all(|output| output.images.is_empty())
            && self
                .awaiting_calls
                .iter()
                .all(|call| call.cancelled || call.upstream_id.is_some());
        let fresh = request.messages;
        // Native invocation results have no image part. Send new images in a rebuilt task.
        native &= fresh.iter().all(|message| message.images.is_empty());
        let ws = self.ws.as_ref().filter(|_| native);

        let mut outputs: HashMap<_, _> = request
            .tool_outputs
            .into_iter()
            .map(|output| (output.call_id.clone(), output))
            .collect();
        let mut tool_history = Vec::new();
        let mut frames = Vec::new();
        for call in &self.awaiting_calls {
            let Some(output) = outputs
                .remove(&call.call.call_id)
                .filter(|_| !call.cancelled)
            else {
                continue;
            };
            let text = output
                .output
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| output.output.to_string());
            let image_offsets: Vec<_> = output
                .images
                .iter()
                .map(|image| image.text_offset.unwrap_or(text.len()).min(text.len()))
                .collect();
            let (shortened, mut image_offsets) = truncate_tool_result_with_offsets(
                &text,
                self.config.tool_result_max_bytes,
                &image_offsets,
            );
            let label = if output.is_error {
                "tool error"
            } else {
                "tool result"
            };
            let context = if output.is_error {
                redact_text(&shortened)
            } else {
                shortened.clone()
            };
            if output.is_error && context != shortened {
                // Redaction may change byte lengths. Keep the images, but move
                // their anchors to the safe end of the redacted text.
                image_offsets.fill(context.len());
            }
            let prefix = format!(
                "{} ({}):\n",
                qualified_tool_name(call.call.namespace.as_deref(), &call.call.name),
                call.call.call_id
            );
            let mut result = NormalizedMessage::new(label, format!("{prefix}{context}"));
            result.images = output.images;
            for (image, offset) in result.images.iter_mut().zip(image_offsets) {
                image.text_offset = Some(prefix.len() + offset);
            }
            tool_history.push(result);
            if let Some(ws) = ws {
                let id = call.upstream_id.as_deref().expect("native invocation ID");
                let outcome = if output.is_error {
                    Err(shortened.as_str())
                } else if shortened == text {
                    Ok(output.output)
                } else {
                    Ok(Value::String(shortened))
                };
                frames.push(ws.invocation_result_frame(id, outcome));
            }
        }

        // Leave the suspended turn and its call routes intact if TPM admission fails.
        if let Some(ws) = ws
            && !frames.is_empty()
        {
            self.ensure_resume_account_available()?;
            ws.reserve_invocation_results(&frames)
                .map_err(TurnSetupError::ResumeRateLimited)?;
        }
        self.clear_idle_lease();
        self.turn = Some(turn);
        if instructions_changed {
            self.instructions = request.instructions;
        }
        if let Some(model) = model {
            self.model = model;
        }
        if tools_changed {
            self.tools = request.tools;
        }
        if tool_choice_changed {
            self.tool_choice = request.tool_choice;
        }
        if let Some(mapper) = new_mapper
            && (tools_changed || tool_choice_changed)
        {
            self.mapper = Some(mapper);
        }
        let pending = std::mem::take(&mut self.awaiting_calls);
        self.remove_call_routes(&pending);
        self.progress_deadline = None;
        self.batch_history
            .extend(tool_history.into_iter().chain(fresh));

        if let Some(ws) = ws {
            for frame in frames {
                self.ensure_resume_account_available()?;
                if ws.send_reserved_invocation_result(frame).await.is_err() {
                    native = false;
                    break;
                }
            }
        }
        if native {
            self.resumed_native = true;
            if !self.queued_calls.is_empty() {
                self.state = ActorState::CoalescingTools;
                let now = Instant::now();
                let started = *self.coalesce_start.get_or_insert(now);
                self.coalesce_deadline = Some(
                    (now + Duration::from_millis(self.config.coalesce_window_ms))
                        .min(started + Duration::from_millis(self.config.coalesce_max_ms)),
                );
            } else {
                self.state = ActorState::Streaming;
            }
            Ok(())
        } else {
            if let Some(ws) = self.ws.take() {
                ws.shutdown().await;
            }
            self.queued_calls.clear();
            self.rebuild().await.map_err(TurnSetupError::Failed)
        }
    }

    fn ensure_resume_account_available(&self) -> Result<(), TurnSetupError> {
        if self
            .binding
            .as_ref()
            .is_none_or(|lease| !self.accounts.account_available(lease.account_id()))
        {
            return Err(TurnSetupError::Failed(actor_error(
                "Today account is cooling down or quarantined",
            )));
        }
        Ok(())
    }

    async fn ensure_connected(&mut self, preferred: Option<&str>) -> Result<(), TodayHttpError> {
        let mapper = self.mapper.as_ref().expect("turn has a tool mapper");
        if let Some(mut lease) = self.binding.take() {
            let account_id = lease.account_id().to_owned();
            if !self.accounts.account_available(&account_id) {
                self.binding = Some(lease);
                return Err(actor_error("Today account is cooling down or quarantined"));
            }
            let mut jwt = self.accounts.jwt(&account_id).await?;
            if self.ws.as_ref().is_none_or(TodayWsClient::is_closed) {
                let device_id = lease.device_id().to_owned();
                let ws = connect_ws_with_retry(
                    &self.config,
                    &self.http,
                    &self.accounts,
                    &account_id,
                    &mut jwt,
                    &device_id,
                )
                .await?;
                lease.invalidate_tool_sync().await;
                self.ws = Some(ws);
            }
            let res =
                sync_tools_with_retry(&self.accounts, &account_id, &mut jwt, &mut lease, mapper)
                    .await;
            self.binding = Some(lease);
            return res;
        }
        let wait_deadline =
            Instant::now() + Duration::from_millis(self.config.device_acquire_wait_ms);
        loop {
            let notified = self.devices.slot_notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let accounts = self.accounts.ranked_accounts(&self.model, preferred);
            if accounts.is_empty() {
                return Err(actor_error("no usable Today account or connector device"));
            }
            let mut any_busy = false;
            let mut failure: Option<TodayHttpError> = None;
            for account in accounts {
                let mut jwt = match self.accounts.jwt(&account).await {
                    Ok(jwt) => jwt,
                    Err(error) => {
                        let _ = self.accounts.record_request_error(&account, &error);
                        failure = Some(error);
                        continue;
                    }
                };
                let mut retried_acquire = false;
                let acquired = loop {
                    match self
                        .devices
                        .try_acquire(&account, &jwt, &mapper.tools_hash)
                        .await
                    {
                        Ok(Some(lease)) => break Ok(Some(lease)),
                        Ok(None) => {
                            if self.try_preempt_idle(&account).await {
                                continue;
                            }
                            any_busy = true;
                            break Ok(None);
                        }
                        Err(error)
                            if error.status == Some(StatusCode::UNAUTHORIZED)
                                && !retried_acquire =>
                        {
                            retried_acquire = true;
                            match self.accounts.refresh_on_unauthorized(&account, &jwt).await {
                                Ok(new_jwt) => jwt = new_jwt,
                                Err(refresh_err) => {
                                    failure = Some(refresh_err);
                                    break Err(());
                                }
                            }
                        }
                        Err(error) => {
                            record_auth_or_request_error(&self.accounts, &account, &error);
                            failure = Some(error);
                            break Err(());
                        }
                    }
                };
                let Ok(Some(mut lease)) = acquired else {
                    continue;
                };
                let device_id = lease.device_id().to_owned();
                let ws = match connect_ws_with_retry(
                    &self.config,
                    &self.http,
                    &self.accounts,
                    &account,
                    &mut jwt,
                    &device_id,
                )
                .await
                {
                    Ok(ws) => ws,
                    Err(error) => {
                        if error.status.is_some_and(|status| {
                            status == StatusCode::TOO_MANY_REQUESTS
                                || status == StatusCode::FORBIDDEN
                                || status == StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
                        }) || error.enforcement
                            || error.kind == HttpErrorKind::Unavailable
                        {
                            return Err(error);
                        }
                        failure = Some(error);
                        continue;
                    }
                };
                lease.invalidate_tool_sync().await;
                if let Err(error) =
                    sync_tools_with_retry(&self.accounts, &account, &mut jwt, &mut lease, mapper)
                        .await
                {
                    failure = Some(error);
                    continue;
                }
                self.binding = Some(lease);
                self.ws = Some(ws);
                return Ok(());
            }
            if !any_busy {
                return Err(failure.unwrap_or_else(|| {
                    actor_error("no usable Today account or connector device")
                }));
            }
            if self.turn.as_ref().is_some_and(|t| t.events.is_closed()) {
                return Err(actor_error("Today consumer disconnected"));
            }
            let now = Instant::now();
            if now >= wait_deadline {
                return Err(device_pool_busy_error(self.config.device_acquire_wait_ms));
            }
            let consumer_closed = async {
                if let Some(turn) = &self.turn {
                    turn.events.closed().await;
                } else {
                    pending::<()>().await;
                }
            };
            tokio::select! {
                biased;
                _ = consumer_closed => {
                    return Err(actor_error("Today consumer disconnected"));
                }
                _ = &mut notified => {}
                _ = sleep_until(wait_deadline) => {
                    return Err(device_pool_busy_error(self.config.device_acquire_wait_ms));
                }
            }
        }
    }

    async fn try_preempt_idle(&self, account_id: &str) -> bool {
        loop {
            let candidate = self.manager.upgrade().and_then(|manager| {
                let mut routes = manager.routes.lock().unwrap();
                let victim_id = routes
                    .idle_leases
                    .iter()
                    .filter(|(_, info)| info.account_id == account_id)
                    .min_by_key(|(_, info)| info.idle_since)
                    .map(|(id, _)| id.clone())?;
                routes.idle_leases.remove(&victim_id);
                routes.actors.get(&victim_id).cloned()
            });
            let Some(actor) = candidate else {
                return false;
            };
            let (reply, rx) = oneshot::channel();
            if actor.sender.send(Command::Preempt { reply }).await.is_err() {
                continue;
            }
            if rx.await.unwrap_or(false) {
                return true;
            }
        }
    }

    async fn post_prompt(
        &mut self,
        instructions: &str,
        messages: &[NormalizedMessage],
        new_task: bool,
    ) -> Result<(), TodayHttpError> {
        let mapper = self.mapper.as_ref().expect("turn has a tool mapper");
        let lease = self.binding.as_ref().expect("connected actor has a lease");
        let supports_attachments = self.config.msg_api_version != MsgApiVersion::V3;
        let make_prompt = |threshold| {
            let mut prompt =
                if new_task || !instructions.is_empty() || self.tool_choice != ToolChoiceSpec::Auto
                {
                    build_prompt(instructions, messages, &self.tool_choice, mapper, threshold)
                } else {
                    build_followup_prompt(messages, threshold)
                };
            prompt.bind_device(lease.device_id(), mapper);
            prompt
        };
        let threshold = if supports_attachments {
            self.config.attachment_threshold_bytes
        } else {
            usize::MAX
        };
        let mut prompt = make_prompt(threshold);
        let client_message_id = Uuid::new_v4().to_string();
        let conversation_id = if new_task {
            None
        } else {
            self.conversation_id.clone()
        };
        let account = lease.account_id();
        let device = lease.device_id();
        let account_revision = self.accounts.account_revision(account)?;
        let receipt = loop {
            let parts = self
                .upload_parts(account, account_revision, device, &prompt)
                .await?;
            let message = SendMessage {
                client_message_id: client_message_id.clone(),
                conversation_id: conversation_id.clone(),
                parts,
            };
            let pin = lease.pin();
            let http = self.http.clone();
            let device_id = device.to_owned();
            let accounts = self.accounts.clone();
            let account_id = account.to_owned();
            let attempt = self
                .accounts
                .run_with_model_lock(account, &self.model, move |jwt| {
                    let pin = pin.clone();
                    let http = http.clone();
                    let device_id = device_id.clone();
                    let message = message.clone();
                    let accounts = accounts.clone();
                    let account_id = account_id.clone();
                    async move {
                        let _pin = pin;
                        if accounts.account_revision(&account_id)? != account_revision {
                            return Err(actor_error(
                                "Today account changed during an upstream operation",
                            ));
                        }
                        http.send_message(&jwt, &device_id, &message).await
                    }
                })
                .await;
            match attempt {
                Ok(receipt) => break receipt,
                Err(error)
                    if supports_attachments
                        && error.status == Some(StatusCode::PAYLOAD_TOO_LARGE)
                        && prompt.attachment.is_none()
                        && !prompt.text.is_empty() =>
                {
                    prompt = make_prompt(0);
                }
                Err(error) => return Err(error),
            }
        };
        self.conversation_id = receipt.conversation_id.or(conversation_id);
        self.cursor = RunCursor {
            client_message_id,
            run_id: receipt.run_id,
            ..RunCursor::default()
        };
        self.seen_invocations.clear();
        self.resumed_native = false;
        self.backfill_deadline = None;
        self.state = ActorState::Streaming;
        Ok(())
    }

    async fn upload_parts(
        &self,
        account: &str,
        account_revision: u64,
        device: &str,
        prompt: &PromptPayload,
    ) -> Result<Vec<MessagePart>, TodayHttpError> {
        let mut parts = Vec::new();
        if !prompt.text.is_empty() || (prompt.images.is_empty() && prompt.attachment.is_none()) {
            parts.push(MessagePart::Text {
                text: prompt.text.clone(),
            });
        }
        if let Some(attachment) = &prompt.attachment {
            let uploaded_file = self.upload_attachment(account, device, attachment).await?;
            parts.push(MessagePart::File { uploaded_file });
        }
        for image in &prompt.images {
            let uploaded_file = self
                .upload_image(account, account_revision, device, image)
                .await?;
            parts.push(MessagePart::Image { uploaded_file });
        }
        Ok(parts)
    }

    async fn upload_image(
        &self,
        account: &str,
        account_revision: u64,
        device: &str,
        image: &AttachmentPayload,
    ) -> Result<Value, TodayHttpError> {
        let Some((manager, hash)) = self.manager.upgrade().zip(image.sha256.as_ref()) else {
            return self.upload_attachment(account, device, image).await;
        };
        let key = (account.to_owned(), hash.clone());
        let slot = {
            let mut cache = manager.image_uploads.lock().unwrap();
            cache.get(&key).cloned().unwrap_or_else(|| {
                let slot = Arc::new(AsyncMutex::new(None));
                cache.insert(key, slot.clone());
                slot
            })
        };
        // A per-image lock lets concurrent sessions share a successful upload.
        let mut entry = slot.lock().await;
        if let Some(entry) = entry.as_ref().filter(|entry| {
            entry.account_revision == account_revision && entry.expires_at > Instant::now()
        }) {
            return Ok(entry.uploaded_file.clone());
        }
        let uploaded_file = self.upload_attachment(account, device, image).await?;
        *entry = Some(CachedUpload {
            uploaded_file: uploaded_file.clone(),
            expires_at: Instant::now() + IMAGE_UPLOAD_CACHE_TTL,
            account_revision,
        });
        Ok(uploaded_file)
    }

    async fn upload_attachment(
        &self,
        account: &str,
        device: &str,
        attachment: &AttachmentPayload,
    ) -> Result<Value, TodayHttpError> {
        let jwt = self.accounts.jwt(account).await?;
        match self.http.upload_file(&jwt, device, attachment).await {
            Ok(uploaded_file) => Ok(uploaded_file),
            Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
                let new_jwt = self.accounts.refresh_on_unauthorized(account, &jwt).await?;
                self.http
                    .upload_file(&new_jwt, device, attachment)
                    .await
                    .inspect_err(|error| {
                        record_auth_or_request_error(&self.accounts, account, error)
                    })
            }
            Err(error) => {
                self.accounts.record_request_error(account, &error)?;
                Err(error)
            }
        }
    }

    async fn rebuild(&mut self) -> Result<(), TodayHttpError> {
        self.state = ActorState::Rebuilding;
        self.set_recovery(RecoveryMode::Rebuilt);
        self.ws.take();
        self.backfill_deadline = None;
        if let Err(error) = self.ensure_connected(None).await {
            let preferred = self
                .binding
                .take()
                .map(|lease| lease.account_id().to_owned());
            self.ws.take();
            if preferred.is_none() {
                return Err(error);
            }
            self.ensure_connected(preferred.as_deref()).await?;
        }
        let instructions = truncate_tool_result(&self.instructions, REBUILD_INSTRUCTION_BYTES);
        let mut history = self.history.clone();
        history.extend(self.batch_history.iter().cloned());
        history.push(NormalizedMessage::new(
            "system", "Continue the previous task using the tool results in this context. Avoid repeating completed actions.",
        ));
        self.post_prompt(&instructions, &history, true).await
    }

    async fn handle_ws(&mut self, event: WsEvent) -> Result<(), TodayHttpError> {
        match event {
            WsEvent::Message(update) => {
                let is_done = update.is_done;
                let usage = update.usage;
                let matches = self.matches_scope(&update.scope);
                let (ok, progressed) = self.apply_message(update);
                if !ok {
                    self.abort_disconnected_consumer().await;
                    return Ok(());
                }
                if matches
                    && progressed
                    && let Some(turn) = &mut self.turn
                {
                    turn.ws_live_progress = true;
                }
                if is_done
                    && matches
                    && self.state == ActorState::Streaming
                    && self
                        .turn
                        .as_ref()
                        .is_some_and(|turn| !turn.text.trim().is_empty())
                {
                    self.upstream_terminal(Ok(usage.unwrap_or_default()))
                        .await?;
                }
            }
            WsEvent::Presentation(scope) if self.is_running() && self.matches_scope(&scope) => {
                self.observe_scope(&scope)
            }
            WsEvent::Completed { scope, usage } if self.matches_scope(&scope) => {
                if self.is_running() {
                    self.observe_scope(&scope);
                }
                self.upstream_terminal(Ok(usage)).await?;
            }
            WsEvent::Failed { scope, error } if self.matches_scope(&scope) => {
                if let Some(lease) = self.binding.as_ref() {
                    let _ = self
                        .accounts
                        .record_request_error(lease.account_id(), &error);
                }
                self.http
                    .control
                    .observe(
                        if error.enforcement {
                            Ok(StatusCode::FORBIDDEN)
                        } else {
                            error.status.ok_or(())
                        },
                        error.retry_after,
                    )
                    .await;
                if error.enforcement
                    || error.status.is_some_and(|status| {
                        matches!(
                            status,
                            StatusCode::TOO_MANY_REQUESTS
                                | StatusCode::FORBIDDEN
                                | StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS
                        )
                    })
                {
                    if let Some(ws) = self.ws.take() {
                        ws.shutdown().await;
                    }
                    self.fail(&error.to_string());
                    return Ok(());
                }
                self.upstream_terminal(Err(error.to_string())).await?;
            }
            WsEvent::Invocation(request) => self.receive_invocation(request).await?,
            WsEvent::InvocationCancel(id) => self.cancel_invocation(&id),
            _ => {}
        }
        Ok(())
    }

    async fn upstream_terminal(
        &mut self,
        outcome: Result<TokenUsage, String>,
    ) -> Result<(), TodayHttpError> {
        match self.state {
            ActorState::CoalescingTools => self.batch_needs_rebuild = true,
            ActorState::SuspendedWaitingTools => self.mark_rebuilding(),
            ActorState::Streaming => match outcome {
                Ok(usage) => self.finish(usage).await?,
                Err(_) if self.resumed_native => self.rebuild().await?,
                Err(message) => self.fail(&message),
            },
            _ => {}
        }
        Ok(())
    }

    async fn receive_invocation(
        &mut self,
        request: InvocationRequest,
    ) -> Result<(), TodayHttpError> {
        let ws = self.ws.as_ref().expect("invocation has a WebSocket");
        if ws.send_invocation_ack(&request).await.is_err() {
            self.disconnected().await;
            return Ok(());
        }
        if self.seen_invocations.contains(&request.invocation_id) {
            return Ok(());
        }
        let scope = EventScope {
            conversation_id: request.conversation_id,
            run_id: request.run_id,
            client_message_id: request.client_message_id,
            origin_client_message_ids: Vec::new(),
        };
        let mapped = if self.can_accept_invocation() && self.matches_scope(&scope) {
            self.mapper.as_ref().and_then(|mapper| {
                mapper
                    .tool_call(
                        format!("call_{}", Uuid::new_v4().simple()),
                        &request.capability_id,
                        request.args,
                    )
                    .ok()
            })
        } else {
            None
        };
        let Some(call) = mapped else {
            let _ = ws
                .send_invocation_result(
                    &request.invocation_id,
                    Err("tool is unavailable in this turn"),
                )
                .await;
            return Ok(());
        };
        self.observe_scope(&scope);
        self.seen_invocations.insert(request.invocation_id.clone());
        self.queued_calls.push(PendingCall {
            call,
            upstream_id: Some(request.invocation_id),
            cancelled: false,
        });
        if self.is_running() {
            self.state = ActorState::CoalescingTools;
            self.backfill_deadline = None;
            let now = Instant::now();
            let started = *self.coalesce_start.get_or_insert(now);
            self.coalesce_deadline = Some(
                (now + Duration::from_millis(self.config.coalesce_window_ms))
                    .min(started + Duration::from_millis(self.config.coalesce_max_ms)),
            );
        }
        Ok(())
    }

    fn cancel_invocation(&mut self, id: &str) {
        if let Some(pos) = self
            .queued_calls
            .iter()
            .position(|call| call.upstream_id.as_deref() == Some(id))
        {
            self.queued_calls.remove(pos);
            if self.state == ActorState::CoalescingTools && self.queued_calls.is_empty() {
                self.coalesce_start = None;
                self.coalesce_deadline = None;
                if self.batch_needs_rebuild {
                    self.fail("Today run ended after cancelling its pending tools");
                } else {
                    self.state = ActorState::Streaming;
                }
            }
        } else if let Some(call) = self
            .awaiting_calls
            .iter_mut()
            .find(|call| call.upstream_id.as_deref() == Some(id))
        {
            call.cancelled = true;
        }
    }

    async fn emit_batch(&mut self) {
        self.coalesce_start = None;
        self.coalesce_deadline = None;
        self.backfill_deadline = None;
        let batch = std::mem::take(&mut self.queued_calls);
        let calls: Vec<_> = batch.iter().map(|pending| pending.call.clone()).collect();
        self.awaiting_calls = batch;
        if let Some(mut turn) = self.turn.take() {
            let previous_batch = std::mem::take(&mut self.batch_history);
            self.extend_history(previous_batch);
            if !turn.text.is_empty() {
                self.extend_history(vec![NormalizedMessage::new("assistant", turn.text.clone())]);
            }
            self.batch_history = calls
                .iter()
                .map(|call| {
                    let arguments = truncate_tool_result(
                        &call.arguments.to_string(),
                        self.config.tool_result_max_bytes,
                    );
                    NormalizedMessage::new(
                        "assistant tool call",
                        format!(
                            "{} ({}):\n{arguments}",
                            qualified_tool_name(call.namespace.as_deref(), &call.name),
                            call.call_id
                        ),
                    )
                })
                .collect();
            self.register_calls(&calls);
            if self.batch_needs_rebuild {
                self.mark_rebuilding();
            } else {
                self.state = ActorState::SuspendedWaitingTools;
                self.progress_deadline = Some(after(self.config.progress_interval_ms));
            }
            self.batch_needs_rebuild = false;
            self.idle_deadline = after(self.config.session_idle_ttl_ms);
            let event = ActorTurnEvent::ToolCalls(calls);
            if let Some(key) = turn.idempotency_key.take() {
                turn.recorded_events.push(event.clone());
                self.record_completed_tool_turn(
                    key,
                    CachedTurnOutcome {
                        response_id: turn.response_id.clone(),
                        model: turn.model_name.clone(),
                        recovery: turn.recovery.borrow().clone(),
                        events: turn.recorded_events,
                    },
                );
            }
            if turn.events.send(event).is_err() {
                self.abort_disconnected_consumer().await;
            }
        }
    }

    async fn progress(&mut self) {
        let Some(ws) = &self.ws else {
            self.mark_rebuilding();
            return;
        };
        for call in self.awaiting_calls.iter().chain(&self.queued_calls) {
            if !call.cancelled
                && let Some(id) = &call.upstream_id
                && ws.send_invocation_progress(id).await.is_err()
            {
                self.mark_rebuilding();
                return;
            }
        }
        self.progress_deadline = Some(after(self.config.progress_interval_ms));
    }

    fn mark_rebuilding(&mut self) {
        self.ws.take();
        self.progress_deadline = None;
        self.state = ActorState::Rebuilding;
    }

    async fn disconnected(&mut self) {
        self.ws.take();
        match self.state {
            ActorState::SuspendedWaitingTools => self.mark_rebuilding(),
            ActorState::CoalescingTools => self.batch_needs_rebuild = true,
            ActorState::Streaming => {
                if let Err(error) = self.recover_stream().await {
                    self.fail(&error.to_string());
                }
            }
            _ => {}
        }
    }

    async fn recover_stream(&mut self) -> Result<(), TodayHttpError> {
        let deadline = self.turn.as_ref().expect("streaming turn").deadline;
        if self.conversation_id.is_none() && self.resumed_native {
            return self.rebuild().await;
        }
        loop {
            let turn = self.turn.as_mut().expect("streaming turn");
            if turn.backfill_reconnects >= MAX_BACKFILL_RECONNECTS {
                return Err(actor_error(
                    "Today streaming WebSocket could not be recovered",
                ));
            }
            turn.backfill_reconnects += 1;
            let mapper = self.mapper.as_ref().expect("turn has a mapper");
            let mut lease = self.binding.take().expect("streaming connector");
            let conversation = self
                .conversation_id
                .as_deref()
                .ok_or_else(|| actor_error("Today run has no conversation cursor for backfill"));
            let recovered = tokio::time::timeout_at(deadline, async {
                let conversation = conversation?;
                let account_id = lease.account_id().to_owned();
                let device_id = lease.device_id().to_owned();
                let mut jwt = self.accounts.jwt(&account_id).await?;
                let ws = connect_ws_with_retry(
                    &self.config,
                    &self.http,
                    &self.accounts,
                    &account_id,
                    &mut jwt,
                    &device_id,
                )
                .await?;
                lease.invalidate_tool_sync().await;
                sync_tools_with_retry(&self.accounts, &account_id, &mut jwt, &mut lease, mapper)
                    .await?;
                let history = list_messages_with_retry(
                    &self.http,
                    &self.accounts,
                    &account_id,
                    &mut jwt,
                    &device_id,
                    conversation,
                )
                .await;
                Ok::<_, TodayHttpError>((ws, history))
            })
            .await;
            self.binding = Some(lease);
            match recovered {
                Ok(Ok((ws, history))) => {
                    self.ws = Some(ws);
                    self.set_recovery(RecoveryMode::L1Backfill);
                    if let Some(turn) = &mut self.turn {
                        turn.ws_live_progress = false;
                        turn.backfill_polls = 1;
                    }
                    self.backfill_deadline =
                        Some(Instant::now() + Duration::from_millis(BACKFILL_DELAYS_MS[0]));
                    self.receive_backfill(history).await?;
                    return Ok(());
                }
                Ok(Err(error)) if error.kind == HttpErrorKind::Transport => {
                    let jitter = u64::from(uuid::Uuid::new_v4().as_bytes()[0]) % 750;
                    tokio::time::sleep(Duration::from_millis(1_000 + jitter)).await;
                }
                Ok(Err(error)) => return Err(error),
                Err(_) => return Err(actor_error("Today stream recovery timed out")),
            }
        }
    }

    async fn poll_backfill(&mut self) -> Result<(), TodayHttpError> {
        self.backfill_deadline = None;
        let lease = self.binding.as_ref().expect("backfill has a connector");
        let Some(conversation) = &self.conversation_id else {
            return Ok(());
        };
        let account_id = lease.account_id().to_owned();
        let device_id = lease.device_id().to_owned();
        let deadline = self.turn.as_ref().expect("backfill has a turn").deadline;
        let history = tokio::time::timeout_at(deadline, async {
            let mut jwt = self.accounts.jwt(&account_id).await?;
            Ok::<_, TodayHttpError>(
                list_messages_with_retry(
                    &self.http,
                    &self.accounts,
                    &account_id,
                    &mut jwt,
                    &device_id,
                    conversation,
                )
                .await,
            )
        })
        .await
        .map_err(|_| actor_error("Today history backfill timed out"))??;
        let added = self.receive_backfill(history).await?;
        if self.state == ActorState::Streaming
            && let Some(turn) = &mut self.turn
            && turn.recovery.borrow().mode != RecoveryMode::None
        {
            if turn.ws_live_progress && !added {
                return Ok(());
            }
            if let Some(&delay_ms) = BACKFILL_DELAYS_MS.get(turn.backfill_polls as usize) {
                turn.backfill_polls += 1;
                turn.ws_live_progress = false;
                self.backfill_deadline = Some(Instant::now() + Duration::from_millis(delay_ms));
            }
        }
        Ok(())
    }

    async fn receive_backfill(
        &mut self,
        result: Result<Vec<Value>, TodayHttpError>,
    ) -> Result<bool, TodayHttpError> {
        match result {
            Ok(history) => self.apply_backfill(&history).await,
            Err(error)
                if error.kind == HttpErrorKind::Transport
                    || error.status.is_some_and(|status| {
                        status == StatusCode::NOT_FOUND || status.is_server_error()
                    }) =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    async fn apply_backfill(&mut self, history: &[Value]) -> Result<bool, TodayHttpError> {
        let mut within_run = false;
        let mut terminal = None;
        let mut added = false;
        for entry in history {
            let mut update = MessageUpdate::from_value(entry);
            let message = entry.get("message").unwrap_or(entry);
            let is_user = message["role"] == "user" || message["author"]["role"] == "user";
            if is_user {
                within_run = self.matches_cloud_scope(&update.scope)
                    && update
                        .scope
                        .matches_client_message(&self.cursor.client_message_id);
                continue;
            }
            if !self.matches_cloud_scope(&update.scope) {
                continue;
            }
            let matches_client = !update.scope.origin_client_message_ids.is_empty()
                && update
                    .scope
                    .matches_client_message(&self.cursor.client_message_id)
                || update.scope.client_message_id.as_deref()
                    == Some(&self.cursor.client_message_id);
            let matches_run = (self.cursor.run_id.is_some()
                && self.cursor.run_id == update.scope.run_id)
                || update
                    .message_id
                    .as_ref()
                    .is_some_and(|id| self.cursor.messages.contains_key(id));
            if !(matches_client || matches_run || within_run && self.matches_scope(&update.scope)) {
                continue;
            }
            if matches_run {
                update.scope.client_message_id = None;
            }
            let (ok, progressed) = self.apply_message(update);
            if !ok {
                self.abort_disconnected_consumer().await;
                return Ok(false);
            }
            added |= progressed;
            let status = entry["runStatus"]
                .as_str()
                .or_else(|| entry["run"]["status"].as_str())
                .or_else(|| message["status"].as_str());
            match status {
                Some("failed" | "cancelled" | "canceled") => {
                    terminal = Some(Err("Today run failed during recovery".into()))
                }
                Some("completed" | "done" | "succeeded") => {
                    terminal = Some(Ok(parse_usage(
                        entry
                            .get("usage")
                            .or_else(|| entry["run"].get("usage"))
                            .unwrap_or(entry),
                    )));
                }
                _ if entry["completed"] == true => terminal = Some(Ok(TokenUsage::default())),
                _ => {}
            }
        }
        if let Some(terminal) = terminal {
            self.upstream_terminal(terminal).await?;
        }
        Ok(added)
    }

    fn apply_message(&mut self, update: MessageUpdate) -> (bool, bool) {
        if !self.is_running() || !self.matches_scope(&update.scope) {
            return (true, false);
        }
        self.observe_scope(&update.scope);
        if !update.has_content() {
            return (true, false);
        }
        if let Some(id) = update.event_id
            && !self.cursor.seen_events.insert(id)
        {
            return (true, false);
        }
        let message_id = if let Some(id) = update.message_id {
            self.cursor.last_message_id = Some(id.clone());
            if !self.cursor.messages.contains_key(&id)
                && let Some(cursor) = self.cursor.messages.remove("")
            {
                self.cursor.messages.insert(id.clone(), cursor);
            }
            id
        } else {
            self.cursor.last_message_id.clone().unwrap_or_default()
        };
        let cursor = self.cursor.messages.entry(message_id).or_default();
        let reasoning = append_update(
            &mut cursor.reasoning,
            update.reasoning,
            update.reasoning_delta,
        );
        let text = append_update(&mut cursor.text, update.text, update.text_delta);
        let progressed = reasoning.is_some() || text.is_some();
        if let Some(turn) = &mut self.turn {
            if let Some(reasoning) = reasoning {
                let event = ActorTurnEvent::ReasoningDelta(reasoning);
                if turn.idempotency_key.is_some() {
                    turn.recorded_events.push(event.clone());
                }
                if turn.events.send(event).is_err() {
                    return (false, progressed);
                }
            }
            if let Some(text) = text {
                turn.text.push_str(&text);
                let event = ActorTurnEvent::TextDelta(text);
                if turn.idempotency_key.is_some() {
                    turn.recorded_events.push(event.clone());
                }
                if turn.events.send(event).is_err() {
                    return (false, progressed);
                }
            }
        }
        (true, progressed)
    }

    async fn finish(&mut self, usage: TokenUsage) -> Result<(), TodayHttpError> {
        let turn = self.turn.as_ref().expect("running turn");
        let mapper = self.mapper.as_ref().expect("turn has a tool mapper");
        let fallback: Vec<_> = parse_fallback_calls(&turn.text, self.config.enable_dsml_fallback)
            .into_iter()
            .filter_map(|candidate| {
                let capability = mapper
                    .capability_id(&candidate.capability_id)
                    .unwrap_or(&candidate.capability_id);
                mapper
                    .tool_call(
                        format!("call_{}", Uuid::new_v4().simple()),
                        capability,
                        candidate.args,
                    )
                    .ok()
                    .map(|call| PendingCall {
                        call,
                        upstream_id: None,
                        cancelled: false,
                    })
            })
            .collect();
        if !fallback.is_empty() {
            self.queued_calls = fallback;
            self.batch_needs_rebuild = true;
            self.emit_batch().await;
            return Ok(());
        }
        let required = matches!(
            self.tool_choice,
            ToolChoiceSpec::Required
                | ToolChoiceSpec::Named(_)
                | ToolChoiceSpec::Allowed { required: true, .. }
        ) && !mapper.tools.is_empty()
            && self.seen_invocations.is_empty()
            && !self.resumed_native;
        let retry_required = required && !turn.required_retry;
        let pump = !required
            && self.config.enable_auto_pump
            && turn.pump_count < self.config.auto_pump_max
            && has_interruption_marker(&turn.text);
        if retry_required || pump {
            let turn = self.turn.as_mut().expect("running turn");
            turn.required_retry |= retry_required;
            turn.pump_count += u8::from(pump);
            let text = std::mem::take(&mut turn.text);
            let message = if retry_required {
                "Continue by calling the requested workspace tool."
            } else {
                "Continue the unfinished response from where you stopped."
            };
            let messages = vec![NormalizedMessage::new("user", message)];
            self.extend_history(vec![NormalizedMessage::new("assistant", text)]);
            self.post_prompt("", &messages, self.conversation_id.is_none())
                .await?;
            self.extend_history(messages);
            return Ok(());
        }
        if required {
            return Err(actor_error(
                "Today completed without calling the required tool",
            ));
        }
        let mut turn = self.turn.take().expect("running turn");
        let previous_batch = std::mem::take(&mut self.batch_history);
        self.extend_history(previous_batch);
        if !turn.text.is_empty() {
            self.extend_history(vec![NormalizedMessage::new("assistant", turn.text.clone())]);
        }
        self.backfill_deadline = None;
        self.state = ActorState::CompletedIdle;
        self.idle_deadline = after(self.config.session_idle_ttl_ms);
        self.register_idle_lease();
        let recovery = turn.recovery.borrow().clone();
        let event = ActorTurnEvent::Completed { usage, recovery };
        if let Some(key) = turn.idempotency_key.take() {
            turn.recorded_events.push(event.clone());
            self.record_completed_tool_turn(
                key,
                CachedTurnOutcome {
                    response_id: turn.response_id.clone(),
                    model: turn.model_name.clone(),
                    recovery: turn.recovery.borrow().clone(),
                    events: turn.recorded_events,
                },
            );
        }
        if turn.events.send(event).is_err() {
            self.abort_disconnected_consumer().await;
        }
        Ok(())
    }

    fn is_running(&self) -> bool {
        matches!(
            self.state,
            ActorState::Streaming | ActorState::CoalescingTools
        )
    }

    fn can_accept_invocation(&self) -> bool {
        matches!(
            self.state,
            ActorState::Streaming | ActorState::CoalescingTools | ActorState::SuspendedWaitingTools
        )
    }

    fn matches_scope(&self, scope: &EventScope) -> bool {
        self.matches_cloud_scope(scope)
            && scope.matches_client_message(&self.cursor.client_message_id)
    }

    fn matches_cloud_scope(&self, scope: &EventScope) -> bool {
        !conflicts(&self.conversation_id, &scope.conversation_id)
            && !conflicts(&self.cursor.run_id, &scope.run_id)
    }

    fn observe_scope(&mut self, scope: &EventScope) {
        if self.conversation_id.is_none() {
            self.conversation_id = scope.conversation_id.clone();
        }
        if self.cursor.run_id.is_none() {
            self.cursor.run_id = scope.run_id.clone();
        }
    }

    fn set_recovery(&self, mode: RecoveryMode) {
        if let Some(turn) = &self.turn
            && (mode == RecoveryMode::Rebuilt || turn.recovery.borrow().mode == RecoveryMode::None)
        {
            turn.recovery.send_replace(RecoveryMeta { mode });
        }
    }

    fn fail(&mut self, message: &str) {
        self.state = ActorState::Failed;
        self.clear_idle_lease();
        if let Some(turn) = self.turn.take() {
            let recovery = turn.recovery.borrow().clone();
            let _ = turn.events.send(ActorTurnEvent::Error {
                message: redact_text(message),
                recovery,
            });
        }
    }

    async fn abort_disconnected_consumer(&mut self) {
        self.state = ActorState::Failed;
        self.turn.take();
        self.coalesce_start = None;
        self.coalesce_deadline = None;
        self.progress_deadline = None;
        self.backfill_deadline = None;
        self.clear_idle_lease();
        let awaiting = std::mem::take(&mut self.awaiting_calls);
        self.remove_call_routes(&awaiting);
        self.queued_calls.clear();
        if let Some(ws) = self.ws.take() {
            ws.shutdown().await;
        }
        self.binding.take();
        self.remove_all_routes();
    }

    fn register_idle_lease(&self) {
        if let Some(lease) = &self.binding {
            let account_id = lease.account_id().to_owned();
            self.update_routes(|routes, _| {
                routes.idle_leases.insert(
                    self.id.clone(),
                    IdleLease {
                        account_id,
                        idle_since: Instant::now(),
                    },
                );
            });
            self.devices.notify_slot_available();
        }
    }

    fn clear_idle_lease(&self) {
        self.update_routes(|routes, _| {
            routes.idle_leases.remove(&self.id);
        });
    }

    fn remove_all_routes(&self) {
        if let Some(manager) = self.manager.upgrade() {
            let mut routes = manager.routes.lock().unwrap();
            routes.idle_leases.remove(&self.id);
            routes.calls.retain(|_, actor| actor.id != self.id);
            routes.responses.retain(|_, actor| actor.id != self.id);
            routes.sessions.retain(|_, actor| actor.id != self.id);
            routes.actors.remove(&self.id);
        }
    }

    fn drop_replayed_messages(&self, messages: &mut Vec<NormalizedMessage>) {
        if let Some(overlap) = self.full_transcript_overlap(messages) {
            messages.drain(..overlap);
            return;
        }
        let mut past = self.history_fingerprints.iter();
        // A client can replay a shortened transcript that omits earlier replies.
        let overlap = messages
            .iter()
            .take_while(|message| {
                if message.is_empty_assistant() {
                    return true;
                }
                let fingerprint = message.fingerprint();
                past.any(|old| *old == fingerprint)
            })
            .count();
        messages.drain(..overlap);
    }

    fn extend_history(&mut self, messages: Vec<NormalizedMessage>) {
        for mut message in messages {
            // Keep the original signature after dropping replay text or images.
            let fingerprint = message.fingerprint();
            self.history_fingerprint_digest =
                extend_fingerprint_digest(self.history_fingerprint_digest, fingerprint);
            self.history_fingerprint_count = self.history_fingerprint_count.saturating_add(1);
            if self.history_fingerprints.len() == HISTORY_FINGERPRINT_WINDOW {
                self.history_fingerprints.pop_front();
            }
            self.history_fingerprints.push_back(fingerprint);
            if message.content.len() > HISTORY_BYTES / 2 {
                message.content = truncate_tool_result(&message.content, HISTORY_BYTES / 2);
                for image in &mut message.images {
                    image.text_offset = None;
                }
            }
            self.history.push(message);
        }
        let mut bytes = 0usize;
        let keep = self
            .history
            .iter()
            .rev()
            .take_while(|message| {
                bytes = bytes.saturating_add(
                    message.content.len()
                        + message.role.len()
                        + 4
                        + message.images.len() * std::mem::size_of::<MessageImage>(),
                );
                bytes <= HISTORY_BYTES
            })
            .count();
        self.history.drain(..self.history.len() - keep);
        let mut skip = images_to_skip(&self.history);
        for message in &mut self.history {
            if skip == 0 {
                break;
            }
            for image in &mut message.images {
                if skip > 0 && image.as_loaded().is_some() {
                    image.omit();
                    skip -= 1;
                }
            }
        }
    }

    fn register_response(&self, response_id: &str, session_key: Option<String>) {
        self.update_routes(|routes, actor| {
            routes.responses.insert(response_id.into(), actor.clone());
            routes.known_responses.insert(response_id.into(), ());
            if let Some(key) = session_key {
                routes.sessions.entry(key).or_insert(actor);
            }
        });
    }

    fn record_completed_tool_turn(&self, key: ToolIdempotencyKey, outcome: CachedTurnOutcome) {
        self.update_routes(|routes, _| {
            routes.completed_tool_turns.insert(key, outcome);
        });
    }

    fn register_calls(&self, calls: &[ToolCallItem]) {
        self.update_routes(|routes, actor| {
            for call in calls {
                routes.calls.insert(call.call_id.clone(), actor.clone());
            }
        });
    }

    fn remove_call_routes(&self, calls: &[PendingCall]) {
        self.update_routes(|routes, _| {
            for call in calls {
                routes.calls.remove(&call.call.call_id);
            }
        });
    }

    fn update_routes(&self, change: impl FnOnce(&mut Routes, ActorHandle)) {
        if let Some(manager) = self.manager.upgrade() {
            let mut routes = manager.routes.lock().unwrap();
            if let Some(actor) = routes.actors.get(&self.id).cloned() {
                change(&mut routes, actor);
            }
        }
    }

    fn full_transcript_overlap(&self, messages: &[NormalizedMessage]) -> Option<usize> {
        let count = self.history_fingerprint_count;
        if count == 0 || count > messages.len() {
            return None;
        }
        let digest = messages
            .iter()
            .take(count)
            .fold([0; 32], |digest, message| {
                extend_fingerprint_digest(digest, message.fingerprint())
            });
        (digest == self.history_fingerprint_digest).then_some(count)
    }
}

impl Drop for TodaySessionActor {
    fn drop(&mut self) {
        self.ws.take();
        self.binding.take();
        self.remove_all_routes();
    }
}

fn replay_outcome(outcome: CachedTurnOutcome) -> TurnSubscription {
    let (tx, rx) = mpsc::unbounded_channel();
    for event in outcome.events {
        let _ = tx.send(event);
    }
    let (_recovery_tx, recovery) = watch::channel(outcome.recovery);
    TurnSubscription {
        response_id: outcome.response_id,
        model: outcome.model,
        events: rx,
        recovery,
    }
}

fn append_update(
    current: &mut String,
    snapshot: Option<String>,
    delta: Option<String>,
) -> Option<String> {
    if let Some(snapshot) = snapshot {
        let suffix = snapshot.strip_prefix(current.as_str())?;
        if suffix.is_empty() {
            return None;
        }
        let suffix = suffix.to_owned();
        *current = snapshot;
        Some(suffix)
    } else {
        let delta = delta.filter(|delta| !delta.is_empty())?;
        current.push_str(&delta);
        Some(delta)
    }
}

fn qualified_tool_name(namespace: Option<&str>, name: &str) -> String {
    namespace
        .map(|namespace| format!("{namespace}.{name}"))
        .unwrap_or_else(|| name.to_owned())
}

fn extend_fingerprint_digest(previous: [u8; 32], fingerprint: [u8; 32]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"today-codex-gateway/history-fingerprint/v1");
    digest.update(previous);
    digest.update(fingerprint);
    digest.finalize().into()
}

fn conflicts(a: &Option<String>, b: &Option<String>) -> bool {
    a.as_ref().zip(b.as_ref()).is_some_and(|(a, b)| a != b)
}

async fn next_ws(ws: &mut Option<TodayWsClient>) -> Option<WsEvent> {
    if let Some(ws) = ws {
        ws.next_event().await
    } else {
        pending().await
    }
}

async fn wait_for(at: Option<Instant>) {
    if let Some(at) = at {
        sleep_until(at).await
    } else {
        pending().await
    }
}

fn after(ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(ms)
}

fn record_auth_or_request_error(accounts: &AccountPool, account_id: &str, error: &TodayHttpError) {
    if error.status == Some(StatusCode::UNAUTHORIZED) {
        let _ = accounts.mark_auth_expired(account_id, error);
    } else {
        let _ = accounts.record_request_error(account_id, error);
    }
}

async fn connect_ws_with_retry(
    config: &GatewayConfig,
    http: &TodayHttpClient,
    accounts: &AccountPool,
    account_id: &str,
    jwt: &mut String,
    device_id: &str,
) -> Result<TodayWsClient, TodayHttpError> {
    match TodayWsClient::connect(config, http, jwt, device_id).await {
        Ok(ws) => Ok(ws),
        Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
            *jwt = accounts.refresh_on_unauthorized(account_id, jwt).await?;
            TodayWsClient::connect(config, http, jwt, device_id)
                .await
                .inspect_err(|err2| record_auth_or_request_error(accounts, account_id, err2))
        }
        Err(error) => {
            let _ = accounts.record_request_error(account_id, &error);
            Err(error)
        }
    }
}

async fn sync_tools_with_retry(
    accounts: &AccountPool,
    account_id: &str,
    jwt: &mut String,
    lease: &mut DeviceLease,
    mapper: &ToolMapper,
) -> Result<(), TodayHttpError> {
    match lease.sync_tools(jwt, mapper).await {
        Ok(()) => Ok(()),
        Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
            *jwt = accounts.refresh_on_unauthorized(account_id, jwt).await?;
            lease
                .sync_tools(jwt, mapper)
                .await
                .inspect_err(|err2| record_auth_or_request_error(accounts, account_id, err2))
        }
        Err(error) => {
            let _ = accounts.record_request_error(account_id, &error);
            Err(error)
        }
    }
}

async fn list_messages_with_retry(
    http: &TodayHttpClient,
    accounts: &AccountPool,
    account_id: &str,
    jwt: &mut String,
    device_id: &str,
    conversation_id: &str,
) -> Result<Vec<Value>, TodayHttpError> {
    match http
        .list_conversation_messages(jwt, device_id, conversation_id)
        .await
    {
        Ok(history) => Ok(history),
        Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
            *jwt = accounts.refresh_on_unauthorized(account_id, jwt).await?;
            http.list_conversation_messages(jwt, device_id, conversation_id)
                .await
                .inspect_err(|err2| record_auth_or_request_error(accounts, account_id, err2))
        }
        Err(error) => {
            let _ = accounts.record_request_error(account_id, &error);
            Err(error)
        }
    }
}

fn actor_error(message: &str) -> TodayHttpError {
    TodayHttpError::new(HttpErrorKind::Unavailable, message)
}

fn device_pool_busy_error(wait_ms: u64) -> TodayHttpError {
    let mut error = TodayHttpError::new(
        HttpErrorKind::Unavailable,
        "all connector device slots are busy",
    );
    error.status = Some(StatusCode::SERVICE_UNAVAILABLE);
    let retry_secs = (wait_ms / 1000).clamp(1, 5);
    error.retry_after = Some(Duration::from_secs(retry_secs));
    error
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_actor() -> (
        SessionManager,
        TodaySessionActor,
        mpsc::UnboundedReceiver<ActorTurnEvent>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let config = GatewayConfig {
            data_dir: dir.path().to_path_buf(),
            ..GatewayConfig::default()
        };
        let manager = SessionManager::open(config, StorageMode::Plain).unwrap();
        let mut actor =
            TodaySessionActor::new("test-actor".into(), Arc::downgrade(&manager.0), &manager.0);
        let (events, rx) = mpsc::unbounded_channel();
        let (recovery, _) = watch::channel(RecoveryMeta::default());
        actor.turn = Some(ActiveTurn {
            response_id: "resp-test".into(),
            model_name: "glm-5.3".into(),
            events,
            recovery,
            deadline: after(60_000),
            text: String::new(),
            required_retry: false,
            pump_count: 0,
            backfill_reconnects: 0,
            backfill_polls: 0,
            ws_live_progress: false,
            idempotency_key: None,
            recorded_events: Vec::new(),
        });
        actor.mapper = Some(ToolMapper::new(&[], &ToolChoiceSpec::Auto, false).unwrap());
        actor.cursor = RunCursor {
            client_message_id: "cmid-1".into(),
            run_id: Some("run-1".into()),
            ..RunCursor::default()
        };
        actor.state = ActorState::Streaming;
        (manager, actor, rx, dir)
    }

    #[tokio::test]
    async fn history_fingerprint_window_stays_bounded() {
        let (manager, mut actor, _, _dir) = test_actor();
        actor.extend_history(
            (0..30_000)
                .map(|index| NormalizedMessage::new("user", format!("message-{index:020}")))
                .collect(),
        );
        assert!(actor.history_fingerprints.len() <= HISTORY_FINGERPRINT_WINDOW);
        assert_eq!(actor.history_fingerprint_count, 30_000);
        manager.shutdown().await;
    }

    #[test]
    fn tool_output_idempotency_key_includes_ordered_image_content() {
        use crate::bridge::NormalizedImage;

        let image = |sha256: &str| {
            MessageImage::loaded(
                NormalizedImage {
                    filename: "result.png".into(),
                    mime_type: "image/png".into(),
                    bytes: axum::body::Bytes::from_static(b"png"),
                    sha256: sha256.into(),
                },
                Some(4),
            )
        };
        let first = ToolOutputItem {
            call_id: "call-1".into(),
            output: Value::String("same text".into()),
            images: vec![image("red")],
            is_error: false,
        };
        let second = ToolOutputItem {
            images: vec![image("green")],
            ..first.clone()
        };
        let first_key = ToolIdempotencyKey::new([&first], None, [0; 32]);
        let second_key = ToolIdempotencyKey::new([&second], None, [0; 32]);
        assert!(first_key != second_key);
    }

    #[tokio::test]
    async fn full_history_replay_after_eviction_keeps_only_new_messages() {
        let (manager, mut actor, _, _dir) = test_actor();
        let original: Vec<_> = (0..9_000)
            .map(|index| {
                NormalizedMessage::new(
                    if index % 2 == 0 { "user" } else { "assistant" },
                    format!("message-{index}: {}", "x".repeat(128)),
                )
            })
            .collect();
        // Force both prompt-history eviction and eviction from the bounded
        // recent-fingerprint window, while accumulating the prefix digest.
        actor.extend_history(original[..4_500].to_vec());
        actor.extend_history(original[4_500..].to_vec());
        assert!(actor.history.len() < original.len());
        assert_eq!(actor.history_fingerprints.len(), HISTORY_FINGERPRINT_WINDOW);
        assert_eq!(actor.history_fingerprint_count, original.len());

        let mut replay = original.clone();
        replay.push(NormalizedMessage::new(
            "user",
            "new question after eviction",
        ));
        actor.drop_replayed_messages(&mut replay);
        assert_eq!(replay.len(), 1, "evicted transcript must not be resent");
        assert_eq!(replay[0].content, "new question after eviction");

        let mut shortened = original[8_100..].to_vec();
        shortened.push(NormalizedMessage::new(
            "user",
            "new question after eviction",
        ));
        actor.drop_replayed_messages(&mut shortened);
        assert_eq!(
            shortened.len(),
            1,
            "recent shortened overlap is still removed"
        );

        let mut edited = original;
        edited[0].content.push_str("edited old turn");
        let edited_len = edited.len();
        actor.drop_replayed_messages(&mut edited);
        assert_eq!(edited.len(), edited_len, "edited history is not a replay");
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn replayed_image_sources_are_dropped_before_loading_in_followups_and_tool_outputs() {
        use crate::bridge::NormalizedImage;

        let (manager, mut actor, _, _dir) = test_actor();
        let pixels = axum::body::Bytes::from(vec![0; 3 * 1024 * 1024]);
        let mut replay = Vec::new();
        for index in 0..12 {
            let mut message = NormalizedMessage::new("user", "");
            // The original source is no longer usable. Use the bytes from its prior load.
            message.images.push(MessageImage::reference(
                &format!("file:///expired-{index}.png"),
                0,
            ));
            replay.push(message.clone());
            prepare_images(std::slice::from_mut(&mut message), 0, async |_, _| {
                Ok(NormalizedImage {
                    filename: "image.png".into(),
                    mime_type: "image/png".into(),
                    bytes: pixels.clone(),
                    sha256: String::new(),
                })
            })
            .await
            .unwrap();
            actor.extend_history(vec![message]);
        }
        assert_eq!(images_to_skip(&actor.history), 0);
        assert_eq!(
            actor
                .history
                .iter()
                .filter(|message| message.images[0].as_loaded().is_some())
                .count(),
            8,
        );

        actor.state = ActorState::CompletedIdle;
        let mut followup = NormalizedTurnRequest {
            messages: replay.clone(),
            ..Default::default()
        };
        let mut new = NormalizedMessage::new("user", "");
        new.images.push(MessageImage::reference(
            "data:image/png;base64,iVBORw0KGgo=",
            0,
        ));
        followup.messages.push(new);
        actor.prepare_turn_images(&mut followup).await.unwrap();
        assert_eq!(followup.messages.len(), 1);
        assert!(followup.messages[0].images[0].as_loaded().is_some());

        actor.state = ActorState::SuspendedWaitingTools;
        let mut tool_output = NormalizedTurnRequest {
            messages: replay,
            tool_outputs: vec![ToolOutputItem::success("call-id", "result")],
            ..Default::default()
        };
        actor.prepare_turn_images(&mut tool_output).await.unwrap();
        assert!(tool_output.messages.is_empty());
        manager.shutdown().await;
    }

    fn done_update(message_id: &str, text: Option<&str>, reasoning: Option<&str>) -> MessageUpdate {
        MessageUpdate {
            message_id: Some(message_id.to_owned()),
            scope: EventScope {
                run_id: Some("run-1".into()),
                client_message_id: Some("cmid-1".into()),
                ..EventScope::default()
            },
            text: text.map(str::to_owned),
            reasoning: reasoning.map(str::to_owned),
            is_done: true,
            usage: Some(TokenUsage {
                input_tokens: 2,
                output_tokens: 3,
                total_tokens: 5,
                ..TokenUsage::default()
            }),
            ..MessageUpdate::default()
        }
    }

    #[tokio::test]
    async fn is_done_message_converges_only_when_streaming_with_non_empty_text() {
        let (_manager, mut actor, mut rx, _dir) = test_actor();

        actor
            .handle_ws(WsEvent::Message(done_update(
                "msg-1",
                None,
                Some("only thinking"),
            )))
            .await
            .unwrap();
        assert_eq!(actor.state, ActorState::Streaming);
        assert!(matches!(
            rx.try_recv().unwrap(),
            ActorTurnEvent::ReasoningDelta(text) if text == "only thinking"
        ));
        assert!(rx.try_recv().is_err());

        actor
            .handle_ws(WsEvent::Message(done_update("msg-2", Some("   "), None)))
            .await
            .unwrap();
        assert_eq!(actor.state, ActorState::Streaming);
        assert!(matches!(
            rx.try_recv().unwrap(),
            ActorTurnEvent::TextDelta(text) if text == "   "
        ));
        assert!(rx.try_recv().is_err());

        actor
            .handle_ws(WsEvent::Message(done_update(
                "msg-3",
                Some("final answer"),
                None,
            )))
            .await
            .unwrap();
        assert_eq!(actor.state, ActorState::CompletedIdle);
        assert!(matches!(
            rx.try_recv().unwrap(),
            ActorTurnEvent::TextDelta(text) if text == "final answer"
        ));
        assert!(matches!(
            rx.try_recv().unwrap(),
            ActorTurnEvent::Completed { usage, .. } if usage.total_tokens == 5
        ));
    }

    #[tokio::test]
    async fn is_done_message_does_not_trigger_rebuild_while_waiting_for_tools() {
        let (_manager, mut actor, _rx, _dir) = test_actor();
        actor.state = ActorState::CoalescingTools;
        actor
            .handle_ws(WsEvent::Message(done_update(
                "msg-1",
                Some("partial"),
                None,
            )))
            .await
            .unwrap();
        assert_eq!(actor.state, ActorState::CoalescingTools);
        assert!(!actor.batch_needs_rebuild);

        actor.state = ActorState::SuspendedWaitingTools;
        actor
            .handle_ws(WsEvent::Message(done_update(
                "msg-2",
                Some("partial"),
                None,
            )))
            .await
            .unwrap();
        assert_eq!(actor.state, ActorState::SuspendedWaitingTools);
    }
}

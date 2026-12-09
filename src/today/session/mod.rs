use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot, watch};

use crate::{
    bridge::{
        ActorTurnEvent, NormalizedTurnRequest, RecoveryMeta, ToolOutputItem, media::ImageError,
    },
    today::http_client::TodayHttpError,
};

mod actor;
mod manager;
pub mod observability;
pub(crate) mod recovery;

pub use actor::TodaySessionActor;
pub use manager::SessionManager;

const MAX_BACKFILL_RECONNECTS: u8 = 3;
const BACKFILL_DELAYS_MS: [u64; 5] = [500, 1_000, 2_000, 4_000, 8_000];
const HISTORY_BYTES: usize = 512 * 1024;
const HISTORY_FINGERPRINT_WINDOW: usize = 8_192;
const REBUILD_INSTRUCTION_BYTES: usize = 128 * 1024;
const IDEMPOTENCY_CACHE_CAPACITY: usize = 256;
const KNOWN_RESPONSES_CAPACITY: usize = 1024;
const IMAGE_UPLOAD_CACHE_CAPACITY: usize = 64;
const IMAGE_UPLOAD_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(30 * 60);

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
    pub estimated_input_tokens: u64,
    pub events: mpsc::UnboundedReceiver<ActorTurnEvent>,
    pub recovery: watch::Receiver<RecoveryMeta>,
    pub session_metrics: watch::Receiver<SessionTurnMetrics>,
}

#[derive(Clone, Debug)]
pub struct SessionTurnMetrics {
    pub rebuild_reason: &'static str,
    pub context_attachment_bytes: usize,
    pub rebuild_count: u32,
    pub loop_warning: bool,
}

impl Default for SessionTurnMetrics {
    fn default() -> Self {
        Self {
            rebuild_reason: "none",
            context_attachment_bytes: 0,
            rebuild_count: 0,
            loop_warning: false,
        }
    }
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

#[derive(Clone, Eq, Hash, PartialEq)]
pub(crate) struct ToolIdempotencyKey {
    session_key: Option<String>,
    outputs: Vec<(String, [u8; 32], bool)>,
    history: [u8; 32],
}

#[derive(Clone)]
pub(super) struct CachedTurnOutcome {
    pub(super) response_id: String,
    pub(super) model: String,
    pub(super) estimated_input_tokens: u64,
    pub(super) recovery: RecoveryMeta,
    pub(super) session_metrics: SessionTurnMetrics,
    pub(super) events: Vec<ActorTurnEvent>,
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

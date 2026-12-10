//! One governor shared by all auth, API and WS clients in a gateway instance.
use super::http_client::{HttpErrorKind, LOCAL_TPM_LIMIT_EXCEEDED_PREFIX, TodayHttpError};
use super::stealth::{self, Decision, Posture, Signal};
use crate::config::GatewayConfig;
use reqwest::StatusCode;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

const TPM_WINDOW: Duration = Duration::from_secs(60);
const QPS_WINDOW: Duration = Duration::from_secs(1);
const MAX_CIRCUIT_RETRY_AFTER: Duration = Duration::from_secs(600);

pub(crate) fn estimate_utf8_bytes_tokens(bytes: &[u8]) -> u64 {
    let ascii = bytes.iter().filter(|byte| byte.is_ascii()).count() as u64;
    let non_ascii = bytes.len() as u64 - ascii;
    ascii.div_ceil(4).saturating_add(non_ascii.div_ceil(2))
}

pub(crate) fn estimate_text_tokens(text: &str) -> u64 {
    estimate_utf8_bytes_tokens(text.as_bytes())
}

pub(crate) struct RequestControl {
    permits: Arc<Semaphore>,
    state: Mutex<State>,
    tokens: Mutex<VecDeque<(Instant, u64)>>,
    admission: AsyncMutex<()>,
    interval: Duration,
    jitter_ms: u64,
    tpm: u64,
    jwt_accounts: Mutex<HashMap<String, String>>,
    account_clients: Mutex<HashMap<String, (reqwest::Client, Arc<reqwest::cookie::Jar>)>>,
    otp: Mutex<(HashMap<String, Instant>, Option<Instant>)>,
}

struct State {
    next_request: Instant,
    requests: VecDeque<Instant>,
    failures: u8,
    open_until: Option<Instant>,
}

impl RequestControl {
    pub(crate) fn shared(config: &GatewayConfig) -> Arc<Self> {
        static REGISTRY: OnceLock<Mutex<HashMap<String, Weak<RequestControl>>>> = OnceLock::new();
        let key = format!(
            "{}|{}|{}",
            config.api_base_url, config.auth_base_url, config.ws_base_url
        );
        let mut registry = REGISTRY.get_or_init(Mutex::default).lock().unwrap();
        registry.retain(|_, value| value.strong_count() > 0);
        if let Some(control) = registry.get(&key).and_then(Weak::upgrade) {
            return control;
        }
        let control = Arc::new(Self {
            permits: Arc::new(Semaphore::new(config.upstream_max_concurrent)),
            state: Mutex::new(State {
                next_request: Instant::now(),
                requests: VecDeque::new(),
                failures: 0,
                open_until: None,
            }),
            tokens: Mutex::default(),
            admission: AsyncMutex::new(()),
            interval: Duration::from_secs_f64(
                (60.0 / config.upstream_rpm as f64).max(1.0 / config.upstream_qps as f64),
            ),
            jitter_ms: config.upstream_jitter_ms,
            tpm: config.upstream_tpm,
            jwt_accounts: Mutex::default(),
            account_clients: Mutex::default(),
            otp: Mutex::default(),
        });
        registry.insert(key, Arc::downgrade(&control));
        control
    }

    pub(crate) fn bind_jwt(&self, jwt: &str, account: &str) {
        use sha2::{Digest, Sha256};
        let mut map = self.jwt_accounts.lock().unwrap();
        map.retain(|_, bound| bound != account);
        map.insert(
            hex::encode(Sha256::digest(jwt.as_bytes())),
            account.to_owned(),
        );
    }

    pub(crate) fn unbind_account(&self, account: &str) {
        self.jwt_accounts
            .lock()
            .unwrap()
            .retain(|_, bound| bound != account);
        self.account_clients.lock().unwrap().remove(account);
    }

    pub(crate) fn client_for_account(
        &self,
        config: &GatewayConfig,
        account: &str,
    ) -> Result<reqwest::Client, TodayHttpError> {
        let mut clients = self.account_clients.lock().unwrap();
        if let Some(client) = clients.get(account) {
            return Ok(client.0.clone());
        }
        let proxy = config
            .account_proxies
            .get(account)
            .map(String::as_str)
            .or(config.upstream_proxy.as_deref());
        let jar = Arc::new(reqwest::cookie::Jar::default());
        // The account, not the proxy, selects the wire profile: two accounts sharing one
        // egress still present two TLS identities, which is what the upstream correlates.
        let client =
            super::http_client::build_client_for_identity(config, proxy, jar.clone(), account)?;
        clients.insert(account.to_owned(), (client.clone(), jar));
        Ok(client)
    }

    pub(crate) fn cookie_jar(&self, jwt: &str) -> Option<Arc<reqwest::cookie::Jar>> {
        let account = self.account_for_jwt(jwt)?;
        self.account_clients
            .lock()
            .unwrap()
            .get(&account)
            .map(|(_, jar)| jar.clone())
    }

    pub(crate) fn account_for_jwt(&self, jwt: &str) -> Option<String> {
        use sha2::{Digest, Sha256};
        self.jwt_accounts
            .lock()
            .unwrap()
            .get(&hex::encode(Sha256::digest(jwt.as_bytes())))
            .cloned()
    }

    pub(crate) fn reserve_otp(&self, normalized_phone: &str) -> Result<(), TodayHttpError> {
        use sha2::{Digest, Sha256};
        let key = hex::encode(Sha256::digest(normalized_phone.as_bytes()));
        let now = Instant::now();
        let mut otp = self.otp.lock().unwrap();
        otp.0.retain(|_, until| *until > now);
        let until = otp.0.get(&key).copied().into_iter().chain(otp.1).max();
        if let Some(until) = until.filter(|until| *until > now) {
            let mut error =
                TodayHttpError::new(HttpErrorKind::Unavailable, "OTP send cooldown is active");
            error.status = Some(StatusCode::TOO_MANY_REQUESTS);
            error.retry_after = Some(until.duration_since(now));
            return Err(error);
        }
        // Reserve before I/O and keep reservations on timeout or failure.
        otp.0.insert(key, now + Duration::from_secs(60));
        otp.1 = Some(now + Duration::from_secs(5));
        Ok(())
    }

    /// Admission for one upstream request.
    ///
    /// Control-plane calls travel here: a ticket, a handshake or a registration is
    /// connector machinery, not a message somebody typed, so it never inherits a typing
    /// pause and never spends a connect budget waiting for one.
    pub(crate) async fn acquire(&self) -> Result<OwnedSemaphorePermit, TodayHttpError> {
        // No payload: an unpaced admission never consults the rhythm.
        self.admit(None, 0).await
    }

    /// Admission for a message a person would have written.
    ///
    /// The drawn rhythm is spacing between two sends of one identity: the first message of
    /// a session goes out at once, and only a second message inside the gap waits for the
    /// rest of it.
    pub(crate) async fn acquire_paced(
        &self,
        identity: Option<&str>,
        payload_bytes: usize,
    ) -> Result<OwnedSemaphorePermit, TodayHttpError> {
        self.admit(identity, payload_bytes).await
    }

    async fn admit(
        &self,
        identity: Option<&str>,
        payload_bytes: usize,
    ) -> Result<OwnedSemaphorePermit, TodayHttpError> {
        let permit = self.permits.clone().acquire_owned().await.map_err(|_| {
            TodayHttpError::new(
                HttpErrorKind::Unavailable,
                "upstream request capacity unavailable",
            )
        })?;
        // Keep admission serialized while sleeping; reservations cannot accumulate
        // into a burst when tasks are cancelled or the runtime is stalled.
        let _admission = self.admission.lock().await;
        let wait = {
            let state = self.state.lock().unwrap();
            Self::check_circuit(&state)?;
            state.next_request.saturating_duration_since(Instant::now())
        };
        // Spacing, not a metronome. The admission interval already carries the configured
        // request rate, so a drawn human gap is a floor next to it, not an addition on top:
        // adjacent sends differ, while a busy gateway is not slowed to a crawl.
        let stealth = stealth::global();
        let (human, jitter) = match identity {
            Some(identity) => (
                stealth.wait_before_send(identity, payload_bytes),
                Duration::ZERO,
            ),
            // With the layer switched off, keep the original uniform jitter so the rollback
            // is the old behaviour rather than a new one.
            None if !stealth.enabled() => {
                let random = u128::from_le_bytes(*uuid::Uuid::new_v4().as_bytes());
                let jitter = (random % (u128::from(self.jitter_ms) + 1)) as u64;
                (Duration::ZERO, Duration::from_millis(jitter))
            }
            None => (Duration::ZERO, Duration::ZERO),
        };
        tokio::time::sleep(wait.max(human) + jitter).await;
        let mut state = self.state.lock().unwrap();
        Self::check_circuit(&state)?;
        if state.open_until.take().is_some() {
            state.failures = 0;
        }
        state.next_request = Instant::now() + self.interval;
        let admitted_at = Instant::now();
        state.requests.push_back(admitted_at);
        while state
            .requests
            .front()
            .is_some_and(|at| admitted_at.saturating_duration_since(*at) >= TPM_WINDOW)
        {
            state.requests.pop_front();
        }
        Ok(permit)
    }

    fn check_circuit(state: &State) -> Result<(), TodayHttpError> {
        if let Some(until) = state.open_until.filter(|until| *until > Instant::now()) {
            let mut error =
                TodayHttpError::new(HttpErrorKind::Unavailable, "upstream circuit is open");
            error.retry_after = Some(until.saturating_duration_since(Instant::now()));
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn circuit_remaining(&self) -> Option<Duration> {
        let now = Instant::now();
        self.state
            .lock()
            .unwrap()
            .open_until
            .filter(|until| *until > now)
            .map(|until| until.saturating_duration_since(now))
    }

    /// Returns admitted upstream HTTP/WebSocket requests and reserved TPM use in their windows.
    pub(crate) fn budget_usage(&self) -> (u64, u64, u64) {
        let now = Instant::now();
        let (rpm, qps) = {
            let mut state = self.state.lock().unwrap();
            while state
                .requests
                .front()
                .is_some_and(|at| now.saturating_duration_since(*at) >= TPM_WINDOW)
            {
                state.requests.pop_front();
            }
            let rpm = state.requests.len() as u64;
            let qps = state
                .requests
                .iter()
                .filter(|at| now.saturating_duration_since(**at) < QPS_WINDOW)
                .count() as u64;
            (rpm, qps)
        };
        let tpm = {
            let mut tokens = self.tokens.lock().unwrap();
            while tokens
                .front()
                .is_some_and(|(at, _)| now.saturating_duration_since(*at) >= TPM_WINDOW)
            {
                tokens.pop_front();
            }
            tokens
                .iter()
                .fold(0u64, |used, (_, count)| used.saturating_add(*count))
        };
        (rpm, qps, tpm)
    }

    pub(crate) async fn observe(
        &self,
        outcome: Result<StatusCode, ()>,
        retry_after: Option<Duration>,
    ) {
        self.record(None, outcome, retry_after, false).await;
    }

    /// Records one upstream outcome against the shared circuit and, when the identity is
    /// known, against that identity's trust ledger.
    ///
    /// The two ledgers answer different questions: the circuit asks "may this egress send
    /// anything at all", the sentinel asks "may this account still act". Enforcement pages
    /// are recorded as challenges rather than plain forbidden responses because the
    /// upstream is asking for a human, not refusing a resource.
    pub(crate) async fn record(
        &self,
        identity: Option<&str>,
        outcome: Result<StatusCode, ()>,
        retry_after: Option<Duration>,
        enforcement: bool,
    ) {
        let mut state = self.state.lock().unwrap();
        match outcome {
            Ok(
                StatusCode::TOO_MANY_REQUESTS
                | StatusCode::FORBIDDEN
                | StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS,
            ) => {
                // A shared egress must stop even if other accounts are available.
                let delay = retry_after
                    .unwrap_or(Duration::from_secs(60))
                    .max(Duration::from_secs(1));
                if delay > MAX_CIRCUIT_RETRY_AFTER {
                    tracing::warn!(
                        original_secs = delay.as_secs(),
                        clamped_secs = MAX_CIRCUIT_RETRY_AFTER.as_secs(),
                        "clamping upstream circuit Retry-After"
                    );
                }
                let until = Instant::now() + delay.min(MAX_CIRCUIT_RETRY_AFTER);
                state.open_until = Some(
                    state
                        .open_until
                        .map_or(until, |previous| previous.max(until)),
                );
            }
            Err(()) => Self::failure(&mut state),
            Ok(status) if status.is_server_error() => Self::failure(&mut state),
            Ok(_) => state.failures = 0,
        }
        drop(state);
        let Some(identity) = identity else {
            return;
        };
        let signal = match outcome {
            Ok(StatusCode::UNAUTHORIZED) => Signal::AuthExpired,
            Ok(StatusCode::TOO_MANY_REQUESTS) => Signal::RateLimited,
            Ok(StatusCode::FORBIDDEN | StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS) => {
                if enforcement {
                    Signal::Challenge
                } else {
                    Signal::Forbidden
                }
            }
            Ok(status) if status.is_server_error() => Signal::Transport,
            Ok(_) => Signal::Ok,
            Err(()) => Signal::Transport,
        };
        let layer = stealth::global();
        let posture = layer.observe(identity, signal, retry_after);
        if posture >= Posture::Throttled {
            tracing::warn!(
                identity,
                posture = posture.as_str(),
                "identity trust degraded: the scheduler must not rotate away from it"
            );
        }
        if let Decision::Reject { retry_after, .. } = layer.decision(identity) {
            tracing::warn!(
                identity,
                retry_after_ms = retry_after.as_millis() as u64,
                "identity is quarantined; only waiting on the same identity is allowed"
            );
        }
    }

    /// Checks the HTTP circuit and reserves estimated tokens for an API request.
    pub(crate) fn reserve_tokens(&self, estimate: u64) -> Result<(), TodayHttpError> {
        let state = self.state.lock().unwrap();
        Self::check_circuit(&state)?;
        self.reserve_tpm(u128::from(estimate))
    }

    /// Applies the shared TPM budget independently of HTTP request admission.
    pub(crate) fn reserve_tpm(&self, estimate: u128) -> Result<(), TodayHttpError> {
        let mut tokens = self.tokens.lock().unwrap();
        self.reserve_tokens_at(&mut tokens, estimate, Instant::now())
    }

    fn reserve_tokens_at(
        &self,
        tokens: &mut VecDeque<(Instant, u64)>,
        estimate: u128,
        now: Instant,
    ) -> Result<(), TodayHttpError> {
        if estimate > u128::from(self.tpm) {
            let mut error = TodayHttpError::new(
                HttpErrorKind::Configuration,
                &format!(
                    "{LOCAL_TPM_LIMIT_EXCEEDED_PREFIX}: estimated {estimate} tokens > UPSTREAM_TPM {}",
                    self.tpm
                ),
            );
            error.status = Some(StatusCode::BAD_REQUEST);
            return Err(error);
        }
        while tokens
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) >= TPM_WINDOW)
        {
            tokens.pop_front();
        }
        let used = tokens
            .iter()
            .fold(0u64, |total, (_, count)| total.saturating_add(*count));
        let fits = |used| estimate <= u128::from(self.tpm.saturating_sub(used));
        if !fits(used) {
            let mut retry_after = TPM_WINDOW;
            let mut remaining = used;
            for &(at, count) in tokens.iter() {
                remaining = remaining.saturating_sub(count);
                if fits(remaining) {
                    let wait = (at + TPM_WINDOW).saturating_duration_since(now);
                    let seconds = wait.as_secs() + u64::from(wait.subsec_nanos() != 0);
                    retry_after = Duration::from_secs(seconds.max(1));
                    break;
                }
            }
            tracing::warn!(
                estimate,
                used,
                tpm = self.tpm,
                retry_after_secs = retry_after.as_secs(),
                "local upstream TPM budget exhausted"
            );
            let mut error = TodayHttpError::new(
                HttpErrorKind::Unavailable,
                "local upstream TPM budget exhausted (conservative estimate)",
            );
            error.status = Some(StatusCode::TOO_MANY_REQUESTS);
            error.retry_after = Some(retry_after);
            return Err(error);
        }
        tokens.push_back((now, estimate as u64));
        Ok(())
    }

    fn failure(state: &mut State) {
        state.failures = state.failures.saturating_add(1);
        if state.failures >= 5 {
            state.open_until = Some(Instant::now() + Duration::from_secs(30));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn control(tpm: u64) -> Arc<RequestControl> {
        let mut config = GatewayConfig::default();
        let suffix = uuid::Uuid::new_v4();
        config.auth_base_url = format!("https://auth-{suffix}.example.test");
        config.api_base_url = format!("https://api-{suffix}.example.test");
        config.ws_base_url = format!("wss://ws-{suffix}.example.test");
        config.upstream_rpm = 60;
        config.upstream_qps = 60;
        config.upstream_tpm = tpm;
        config.upstream_jitter_ms = 0;
        RequestControl::shared(&config)
    }

    #[test]
    fn budget_snapshot_reports_admitted_requests_and_reserved_tokens() {
        let control = control(100);
        let now = Instant::now();
        control.state.lock().unwrap().requests.extend([
            now - Duration::from_secs(2),
            now - Duration::from_millis(500),
        ]);
        control
            .tokens
            .lock()
            .unwrap()
            .extend([(now - Duration::from_secs(2), 10), (now, 20)]);

        assert_eq!(control.budget_usage(), (2, 1, 30));
    }

    #[test]
    fn binding_new_jwt_removes_only_the_same_accounts_old_tokens() {
        let control = control(100);
        control.bind_jwt("first", "account-a");
        control.bind_jwt("other", "account-b");
        control.bind_jwt("replacement", "account-a");
        assert_eq!(control.account_for_jwt("first"), None);
        assert_eq!(
            control.account_for_jwt("replacement").as_deref(),
            Some("account-a")
        );
        assert_eq!(
            control.account_for_jwt("other").as_deref(),
            Some("account-b")
        );
        assert_eq!(control.jwt_accounts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn circuit_clamps_day_and_maximum_retry_after() {
        for seconds in [86_400, u64::MAX] {
            let control = control(100);
            control
                .observe(
                    Ok(StatusCode::TOO_MANY_REQUESTS),
                    Some(Duration::from_secs(seconds)),
                )
                .await;
            let error = control.acquire().await.err().unwrap();
            let delay = error.retry_after.unwrap();
            assert!(delay <= MAX_CIRCUIT_RETRY_AFTER);
            assert!(delay > MAX_CIRCUIT_RETRY_AFTER - Duration::from_secs(5));
        }
    }

    #[tokio::test]
    async fn global_429_breaker_honors_retry_after_and_denies_queued_work() {
        let control = control(20);
        control
            .observe(
                Ok(StatusCode::TOO_MANY_REQUESTS),
                Some(Duration::from_secs(17)),
            )
            .await;
        let error = control.acquire().await.err().unwrap();
        assert_eq!(error.kind, HttpErrorKind::Unavailable);
        assert!(error.retry_after.unwrap() >= Duration::from_secs(16));
    }

    #[test]
    fn otp_cooldown_applies_per_phone_and_across_phone_bursts() {
        let control = control(20);
        control.reserve_otp("+8613800000000").unwrap();
        let same_phone = control.reserve_otp("+8613800000000").unwrap_err();
        assert_eq!(same_phone.status, Some(StatusCode::TOO_MANY_REQUESTS));
        let other_phone = control.reserve_otp("+8613900000000").unwrap_err();
        assert_eq!(other_phone.status, Some(StatusCode::TOO_MANY_REQUESTS));
    }

    #[test]
    fn conservative_tpm_budget_rejects_excess_input() {
        let control = control(20);
        control.reserve_tokens(10).unwrap();
        assert_eq!(
            control.reserve_tokens(11).unwrap_err().status,
            Some(StatusCode::TOO_MANY_REQUESTS)
        );
    }

    #[test]
    fn tpm_rejects_totals_beyond_u64_max_without_charging() {
        let control = control(u64::MAX);
        let limit = u128::from(u64::MAX);
        assert_eq!(
            control.reserve_tpm(limit + 1).unwrap_err().status,
            Some(StatusCode::BAD_REQUEST),
        );
        control.reserve_tpm(limit).unwrap();
        assert_eq!(
            control.reserve_tpm(1).unwrap_err().status,
            Some(StatusCode::TOO_MANY_REQUESTS),
        );
    }

    #[test]
    fn token_estimates_group_ascii_and_non_ascii_bytes() {
        for (text, estimate) in [
            ("", 0),
            ("hello world", 3),
            (r#"{"ok":true}"#, 3),
            ("中", 2),
            ("中文", 3),
            ("a中", 3),
        ] {
            assert_eq!(
                estimate_utf8_bytes_tokens(text.as_bytes()),
                estimate,
                "{text:?}"
            );
            assert_eq!(estimate_text_tokens(text), estimate, "{text:?}");
        }
        assert_eq!(estimate_utf8_bytes_tokens(b"\x00\x7f\x80\xff"), 2);
    }

    #[test]
    fn tpm_retry_after_waits_for_sufficient_expirations() {
        let control = control(20);
        let start = Instant::now();
        let now = start + Duration::from_secs(60);
        let mut tokens = VecDeque::from([
            (start, 20),
            (start + Duration::from_secs(5), 5),
            (start + Duration::from_millis(14_750), 9),
            (start + Duration::from_secs(50), 6),
        ]);
        let error = control.reserve_tokens_at(&mut tokens, 12, now).unwrap_err();
        assert_eq!(error.kind, HttpErrorKind::Unavailable);
        assert_eq!(error.status, Some(StatusCode::TOO_MANY_REQUESTS));
        assert_eq!(error.retry_after, Some(Duration::from_secs(15)));
        assert_eq!(tokens.len(), 3);
        control
            .reserve_tokens_at(&mut tokens, 12, now + Duration::from_secs(15))
            .unwrap();
    }

    #[test]
    fn oversized_tpm_request_is_rejected_without_charging_the_window() {
        let control = control(20);
        let error = control.reserve_tokens(21).unwrap_err();
        assert_eq!(error.kind, HttpErrorKind::Configuration);
        assert_eq!(error.status, Some(StatusCode::BAD_REQUEST));
        assert_eq!(error.retry_after, None);
        assert_eq!(
            error.to_string(),
            format!("{LOCAL_TPM_LIMIT_EXCEEDED_PREFIX}: estimated 21 tokens > UPSTREAM_TPM 20")
        );
        control.reserve_tokens(20).unwrap();
    }

    /// Section 14: a 403 pins the identity and holds the local circuit only for the
    /// upstream's window. The same account is retryable afterwards — the gateway waits,
    /// it does not die and it does not rotate to a fresh device.
    #[tokio::test]
    async fn a_forbidden_identity_is_pinned_and_still_retryable() {
        let control = control(100_000);
        let identity = format!("acct-{}", uuid::Uuid::new_v4());
        control
            .record(
                Some(&identity),
                Ok(StatusCode::FORBIDDEN),
                Some(Duration::from_millis(250)),
                false,
            )
            .await;

        let stealth = stealth::global();
        assert!(
            !stealth.rotation_allowed(&identity),
            "a 403 must pin the identity it was served to"
        );
        let wait = match stealth.decision(&identity) {
            Decision::Delay(wait) => wait,
            Decision::Reject { retry_after, .. } => retry_after,
            other => panic!("expected the identity to wait, got {other:?}"),
        };
        assert!(
            wait >= Duration::from_secs(9 * 60),
            "the cooldown must outlast the retry window, got {wait:?}"
        );

        // The shared circuit refuses until the upstream's window closes, and it says when.
        let early = control.acquire().await.expect_err("the circuit must hold");
        assert!(early.retry_after.is_some());

        tokio::time::sleep(Duration::from_millis(1_100)).await;
        let permit = control
            .acquire()
            .await
            .expect("the same account can still be retried locally");
        drop(permit);
        assert!(
            !stealth.rotation_allowed(&identity),
            "waiting must not silently release the pin"
        );
    }
}

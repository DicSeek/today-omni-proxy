use std::{
    collections::{HashSet, VecDeque},
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

use axum::{http::HeaderValue, response::Response};
use chrono::{SecondsFormat, Utc};
use serde::Serialize;
use serde_json::Value;

use crate::{config::GatewayConfig, security::redact::redact_text};

const REQUEST_CAPACITY: usize = 50;
const BUDGET_EVENT_CAPACITY: usize = 10_000;
const BUDGET_WINDOW: Duration = Duration::from_secs(60);
const QPS_WINDOW: Duration = Duration::from_secs(1);
const DRIFT_FAILURE_THRESHOLD: u32 = 3;

static LOGGED_IGNORED_FIELDS: LazyLock<Mutex<HashSet<&'static str>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

#[derive(Clone, Default)]
pub struct ObservabilityHub {
    inner: Arc<Mutex<Inner>>,
}

#[derive(Default)]
struct Inner {
    requests: VecDeque<StoredRequest>,
    budget_events: VecDeque<BudgetEvent>,
    next_request_id: u64,
    consecutive_protocol_failures: u32,
    upstream_drift_alert: Option<UpstreamDriftAlert>,
    last_probe: Option<Value>,
}

struct BudgetEvent {
    at: Instant,
    estimated_tokens: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct RequestMetricRecord {
    pub timestamp: String,
    pub endpoint: String,
    pub model: String,
    pub account_label: Option<String>,
    pub status: u16,
    pub first_byte_ms: Option<u64>,
    pub total_ms: u64,
    pub estimated_tokens: u64,
    pub usage_source: String,
    pub recovery: String,
    pub rebuild_reason: String,
    pub context_attachment_bytes: usize,
    pub rebuild_count: u32,
    pub loop_warning: bool,
    pub error_code: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct BudgetUsage {
    pub used: u64,
    pub limit: u64,
    pub percent: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct BudgetPercentages {
    pub rpm: BudgetUsage,
    pub qps: BudgetUsage,
    pub tpm: BudgetUsage,
}

#[derive(Clone, Debug, Serialize)]
pub struct UpstreamDriftAlert {
    pub message: String,
    pub consecutive_failures: u32,
    pub latest_error_code: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ObservabilitySnapshot {
    /// Newest request first; contains at most 50 metadata-only entries.
    pub recent_requests: Vec<RequestMetricRecord>,
    pub budget: BudgetPercentages,
    pub upstream_drift_alert: Option<UpstreamDriftAlert>,
    pub last_probe: Option<Value>,
}

impl ObservabilityHub {
    pub fn begin(
        &self,
        endpoint: &'static str,
        model: &str,
        estimated_tokens: u64,
    ) -> RequestObservation {
        let started = Instant::now();
        let request_id = {
            let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
            inner.next_request_id = inner.next_request_id.wrapping_add(1);
            inner.budget_events.push_back(BudgetEvent {
                at: started,
                estimated_tokens,
            });
            prune_budget_events(&mut inner.budget_events, started);
            if inner.budget_events.len() > BUDGET_EVENT_CAPACITY {
                inner.budget_events.pop_front();
            }
            inner.next_request_id
        };
        RequestObservation {
            hub: self.clone(),
            request_id,
            started,
            first_byte_at: None,
            endpoint: endpoint.to_owned(),
            model: safe_model_name(model),
            estimated_tokens,
            usage_source: None,
            account_label: None,
            session_metrics: super::SessionTurnMetrics::default(),
            finished: false,
        }
    }

    /// Returns the newest request metadata and estimated use of configured budgets.
    /// Usage counts inbound API turns; it does not expose request or response content.
    pub fn snapshot(&self, config: &GatewayConfig) -> ObservabilitySnapshot {
        self.snapshot_with_budget_usage(config, None)
    }

    /// Uses admitted upstream requests and token reservations from RequestControl when provided.
    /// This is the live server path; omission retains the API-turn approximation used by tests or
    /// detached consumers that do not have access to the shared request controller.
    pub fn snapshot_with_budget_usage(
        &self,
        config: &GatewayConfig,
        upstream_usage: Option<(u64, u64, u64)>,
    ) -> ObservabilitySnapshot {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        prune_budget_events(&mut inner.budget_events, now);
        let estimated_rpm_used = inner.budget_events.len() as u64;
        let estimated_qps_used = inner
            .budget_events
            .iter()
            .filter(|event| now.saturating_duration_since(event.at) < QPS_WINDOW)
            .count() as u64;
        let estimated_tpm_used = inner.budget_events.iter().fold(0u64, |used, event| {
            used.saturating_add(event.estimated_tokens)
        });
        let (rpm_used, qps_used, tpm_used) =
            upstream_usage.unwrap_or((estimated_rpm_used, estimated_qps_used, estimated_tpm_used));
        let recent_requests = inner
            .requests
            .iter()
            .rev()
            .map(|request| request.record.clone())
            .collect();
        ObservabilitySnapshot {
            recent_requests,
            budget: BudgetPercentages {
                rpm: budget_usage(rpm_used, config.upstream_rpm.into()),
                qps: budget_usage(qps_used, config.upstream_qps.into()),
                tpm: budget_usage(tpm_used, config.upstream_tpm),
            },
            upstream_drift_alert: inner.upstream_drift_alert.clone(),
            last_probe: inner.last_probe.clone(),
        }
    }

    /// Stores a probe report after redacting every string leaf. A successful manual
    /// probe clears an existing drift alert; a failed probe leaves it visible.
    pub fn set_last_probe(&self, report: Value) {
        let success = report.get("success") == Some(&Value::Bool(true));
        let report = redact_value(report);
        let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        inner.last_probe = Some(report);
        if success {
            inner.consecutive_protocol_failures = 0;
            inner.upstream_drift_alert = None;
        }
    }

    pub fn last_probe_snapshot(&self) -> Option<Value> {
        self.inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .last_probe
            .clone()
    }

    /// Adds supported field names to the x-today-ignored header and emits one
    /// field-only info log per process. Values and request content are never logged.
    pub fn note_ignored_fields(&self, fields: &[&'static str]) -> Vec<&'static str> {
        let mut included = HashSet::new();
        fields
            .iter()
            .copied()
            .filter(|field| included.insert(*field))
            .inspect(|field| {
                let should_log = LOGGED_IGNORED_FIELDS
                    .lock()
                    .map(|mut logged| logged.insert(field))
                    .unwrap_or(false);
                if should_log {
                    tracing::info!(field = *field, "request parameter is accepted but ignored");
                }
            })
            .collect()
    }
}

pub fn with_ignored_fields_header(mut response: Response, fields: &[&str]) -> Response {
    if !fields.is_empty()
        && let Ok(value) = HeaderValue::from_str(&fields.join(","))
    {
        response.headers_mut().insert("x-today-ignored", value);
    }
    response
}

pub struct RequestObservation {
    hub: ObservabilityHub,
    request_id: u64,
    started: Instant,
    first_byte_at: Option<Instant>,
    endpoint: String,
    model: String,
    estimated_tokens: u64,
    usage_source: Option<crate::bridge::UsageSource>,
    account_label: Option<String>,
    session_metrics: super::SessionTurnMetrics,
    finished: bool,
}

impl RequestObservation {
    pub fn set_usage_source(&mut self, source: crate::bridge::UsageSource) {
        self.usage_source = Some(source);
    }

    /// Copies scalar session diagnostics without storing tool arguments or content.
    pub fn set_session_metrics(&mut self, metrics: &super::SessionTurnMetrics) {
        self.session_metrics = metrics.clone();
    }

    /// Marks the first generated content/tool delta, excluding stream setup frames.
    pub fn first_byte(&mut self) {
        self.first_byte_at.get_or_insert_with(Instant::now);
    }

    /// Allows a caller to attach a local account label if it is available without
    /// exposing the underlying account identifier.
    pub fn set_account_label(&mut self, label: Option<&str>) {
        self.account_label = label.map(safe_model_name);
    }

    pub fn finish(&mut self, status: u16, error_code: Option<&str>, recovery: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        let completed_at = Instant::now();
        let error_code = error_code.map(safe_identifier);
        let record = RequestMetricRecord {
            timestamp: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            endpoint: self.endpoint.clone(),
            model: self.model.clone(),
            account_label: self.account_label.clone(),
            status,
            first_byte_ms: self
                .first_byte_at
                .map(|at| millis(at.saturating_duration_since(self.started))),
            total_ms: millis(completed_at.saturating_duration_since(self.started)),
            estimated_tokens: self.estimated_tokens,
            usage_source: self
                .usage_source
                .map_or("unknown", crate::bridge::UsageSource::as_str)
                .to_owned(),
            recovery: safe_recovery(recovery),
            rebuild_reason: safe_rebuild_reason(self.session_metrics.rebuild_reason).to_owned(),
            context_attachment_bytes: self.session_metrics.context_attachment_bytes,
            rebuild_count: self.session_metrics.rebuild_count,
            loop_warning: self.session_metrics.loop_warning,
            error_code: error_code.clone(),
        };
        let mut inner = self
            .hub
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if status >= 500 && error_code.as_deref() == Some("upstream_protocol_error") {
            inner.consecutive_protocol_failures =
                inner.consecutive_protocol_failures.saturating_add(1);
            let failures = inner.consecutive_protocol_failures;
            if failures >= DRIFT_FAILURE_THRESHOLD {
                inner.upstream_drift_alert = Some(UpstreamDriftAlert {
                    message: "连续请求出现上游协议异常，请检查最近请求记录和失败阶段；手动自检成功后会清除此提示。".into(),
                    consecutive_failures: failures,
                    latest_error_code: error_code,
                });
            }
        } else {
            inner.consecutive_protocol_failures = 0;
        }
        let index = inner
            .requests
            .iter()
            .position(|existing| existing.request_id == self.request_id);
        if let Some(index) = index {
            inner.requests.remove(index);
        }
        inner.requests.push_back(StoredRequest {
            request_id: self.request_id,
            record,
        });
        if inner.requests.len() > REQUEST_CAPACITY {
            inner.requests.pop_front();
        }
    }
}

impl Drop for RequestObservation {
    fn drop(&mut self) {
        if !self.finished {
            self.finish(499, Some("client_disconnected"), "none");
        }
    }
}

struct StoredRequest {
    request_id: u64,
    record: RequestMetricRecord,
}

pub const IMAGE_ESTIMATED_TOKENS: u64 = 1_024;

pub fn estimate_text_tokens(text: &str) -> u64 {
    let ascii = text.bytes().filter(u8::is_ascii).count() as u64;
    let other = text.len() as u64 - ascii;
    ascii.div_ceil(4).saturating_add(other.div_ceil(2))
}

pub fn estimate_json_tokens(value: &Value) -> u64 {
    fn visit(value: &Value, parent_key: Option<&str>) -> u64 {
        match value {
            Value::Object(values)
                if values
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| matches!(kind, "input_image" | "image_url" | "image")) =>
            {
                IMAGE_ESTIMATED_TOKENS
            }
            Value::Object(_)
                if matches!(parent_key, Some("image_url" | "input_image" | "image")) =>
            {
                IMAGE_ESTIMATED_TOKENS
            }
            Value::String(text)
                if text.starts_with("data:image/")
                    || matches!(parent_key, Some("image_url" | "input_image" | "image")) =>
            {
                IMAGE_ESTIMATED_TOKENS
            }
            Value::String(text) if parent_key != Some("data") && !text.starts_with("data:") => {
                estimate_text_tokens(text)
            }
            Value::Array(values) => values.iter().fold(0u64, |sum, item| {
                sum.saturating_add(visit(item, parent_key))
            }),
            Value::Object(values) => values.iter().fold(0u64, |sum, (key, item)| {
                sum.saturating_add(visit(item, Some(key)))
            }),
            _ => 0,
        }
    }
    visit(value, None)
}

fn safe_rebuild_reason(reason: &str) -> &str {
    match reason {
        "tool_image" | "policy_change" | "ws_disconnect" | "compaction_reset" => reason,
        _ => "none",
    }
}

fn budget_usage(used: u64, limit: u64) -> BudgetUsage {
    let percent = if limit == 0 {
        0.0
    } else {
        (used as f64 * 100.0 / limit as f64).round()
    };
    BudgetUsage {
        used,
        limit,
        percent,
    }
}

fn prune_budget_events(events: &mut VecDeque<BudgetEvent>, now: Instant) {
    while events
        .front()
        .is_some_and(|event| now.saturating_duration_since(event.at) >= BUDGET_WINDOW)
    {
        events.pop_front();
    }
}

fn safe_model_name(value: &str) -> String {
    let value = value.trim();
    if !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:/-".contains(&byte))
    {
        redact_text(value)
    } else {
        "unknown".into()
    }
}

fn safe_identifier(value: &str) -> String {
    let value = value.trim();
    if !value.is_empty()
        && value.len() <= 80
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
    {
        value.to_owned()
    } else {
        "unknown_error".into()
    }
}

fn safe_recovery(value: &str) -> String {
    match value {
        "l1_backfill" | "rebuilt" => value.to_owned(),
        _ => "none".into(),
    }
}

fn redact_value(value: Value) -> Value {
    match value {
        Value::String(text) => Value::String(redact_text(&text)),
        Value::Array(values) => Value::Array(values.into_iter().map(redact_value).collect()),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, redact_value(value)))
                .collect(),
        ),
        value => value,
    }
}

fn millis(value: Duration) -> u64 {
    u64::try_from(value.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn snapshot_contains_bounded_metadata_and_budget_use_only() {
        let hub = ObservabilityHub::default();
        for _ in 0..55 {
            let mut request = hub.begin("/v1/responses", "glm-5.3", 40);
            request.first_byte();
            request.finish(200, None, "none");
        }

        let snapshot = hub.snapshot(&GatewayConfig::default());
        assert_eq!(snapshot.recent_requests.len(), REQUEST_CAPACITY);
        assert_eq!(snapshot.recent_requests[0].endpoint, "/v1/responses");
        assert_eq!(snapshot.recent_requests[0].estimated_tokens, 40);
        assert_eq!(snapshot.budget.rpm.used, 55);
        assert_eq!(snapshot.budget.tpm.used, 55 * 40);
        let serialized = serde_json::to_string(&snapshot).unwrap();
        assert!(!serialized.contains("request body"));
    }

    #[test]
    fn request_metrics_capture_session_diagnostics_without_arbitrary_reasons() {
        let hub = ObservabilityHub::default();
        let mut request = hub.begin("/v1/responses", "glm-5.3", 40);
        request.set_usage_source(crate::bridge::UsageSource::Estimated);
        request.set_session_metrics(&super::super::SessionTurnMetrics {
            rebuild_reason: "tool_image",
            context_attachment_bytes: 12_345,
            rebuild_count: 5,
            loop_warning: true,
        });
        request.finish(200, None, "rebuilt");
        let snapshot = hub.snapshot(&GatewayConfig::default());
        let record = &snapshot.recent_requests[0];
        assert_eq!(record.usage_source, "estimated");
        assert_eq!(record.rebuild_reason, "tool_image");
        assert_eq!(record.context_attachment_bytes, 12_345);
        assert_eq!(record.rebuild_count, 5);
        assert!(record.loop_warning);

        let mut request = hub.begin("/v1/responses", "glm-5.3", 1);
        request.set_session_metrics(&super::super::SessionTurnMetrics {
            rebuild_reason: "unexpected contents",
            ..Default::default()
        });
        request.finish(500, None, "none");
        let snapshot = hub.snapshot(&GatewayConfig::default());
        assert_eq!(snapshot.recent_requests[0].rebuild_reason, "none");
        assert_eq!(snapshot.recent_requests[0].usage_source, "unknown");
    }

    #[test]
    fn live_budget_snapshot_prefers_shared_upstream_controller_usage() {
        let hub = ObservabilityHub::default();
        let mut request = hub.begin("/v1/responses", "glm-5.3", 40);
        request.finish(200, None, "none");

        let snapshot = hub.snapshot_with_budget_usage(&GatewayConfig::default(), Some((7, 3, 900)));
        assert_eq!(snapshot.budget.rpm.used, 7);
        assert_eq!(snapshot.budget.qps.used, 3);
        assert_eq!(snapshot.budget.tpm.used, 900);
    }

    #[test]
    fn repeated_protocol_failures_raise_alert_until_successful_manual_probe() {
        let hub = ObservabilityHub::default();
        for _ in 0..DRIFT_FAILURE_THRESHOLD {
            let mut request = hub.begin("/v1/responses", "glm-5.3", 1);
            request.finish(502, Some("upstream_protocol_error"), "none");
        }
        assert_eq!(
            hub.snapshot(&GatewayConfig::default())
                .upstream_drift_alert
                .unwrap()
                .consecutive_failures,
            3
        );

        hub.set_last_probe(json!({"success": false, "diagnostic": "Bearer probe-secret"}));
        assert!(
            hub.last_probe_snapshot()
                .unwrap()
                .to_string()
                .contains("[REDACTED]")
        );
        assert!(
            hub.snapshot(&GatewayConfig::default())
                .upstream_drift_alert
                .is_some()
        );

        hub.set_last_probe(json!({"success": true}));
        assert!(
            hub.snapshot(&GatewayConfig::default())
                .upstream_drift_alert
                .is_none()
        );
    }

    #[test]
    fn token_estimate_budgets_images_without_counting_inline_payloads() {
        let estimate = estimate_json_tokens(&json!({
            "input": "abc",
            "image_url": {"url": "data:image/png;base64,secret-image-payload"}
        }));
        assert_eq!(estimate, 1 + IMAGE_ESTIMATED_TOKENS);
        for image in [
            json!({"type": "input_image", "image_url": "data:image/png;base64,payload"}),
            json!({"type": "image_url", "image_url": {"url": "https://example.com/image.png"}}),
            json!("data:image/png;base64,payload"),
        ] {
            assert_eq!(estimate_json_tokens(&image), IMAGE_ESTIMATED_TOKENS);
        }
    }
}

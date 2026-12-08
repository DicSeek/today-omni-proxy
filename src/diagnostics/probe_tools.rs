use std::time::Duration;

use serde::Serialize;
use serde_json::{Value, json};
use tokio::time::{Instant, timeout};
use uuid::Uuid;

use crate::{
    bridge::{NormalizedTool, ToolChoiceSpec, ToolKind, tool_mapper::ToolMapper},
    config::{GatewayConfig, ResultDataMode},
    security::redact::redact_text,
    today::{
        account_pool::AccountPool,
        constants::MODEL_CATALOG,
        device_pool::DevicePool,
        http_client::{HttpErrorKind, MessagePart, SendMessage, TodayHttpClient, TodayHttpError},
        ws_client::{EventScope, TodayWsClient, WsEvent},
    },
};

pub const PROBE_TIMEOUT: Duration = Duration::from_secs(35);
const CAPABILITY: &str = "codex__probe_echo";
const MARKER: &str = "today-probe-ok";

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeStage {
    Jwt,
    RegisterDevice,
    WebsocketHello,
    SyncTools,
    SendMessage,
    InvocationRequest,
    InvocationAck,
    InvocationResult,
    TerminalReply,
}

#[derive(Debug, Serialize)]
pub struct ProbeTiming {
    pub stage: ProbeStage,
    pub elapsed_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct ProbeReport {
    pub success: bool,
    pub elapsed_ms: u64,
    pub timings: Vec<ProbeTiming>,
    pub failed_stage: Option<ProbeStage>,
    pub diagnostic: Option<String>,
}

pub async fn run_probe_tools(
    config: &GatewayConfig,
    accounts: &AccountPool,
    devices: &DevicePool,
    account_id: Option<&str>,
) -> ProbeReport {
    run_probe_tools_with_options(config, accounts, devices, account_id, None, PROBE_TIMEOUT).await
}

pub async fn run_probe_tools_with_options(
    config: &GatewayConfig,
    accounts: &AccountPool,
    devices: &DevicePool,
    account_id: Option<&str>,
    model: Option<&str>,
    deadline: Duration,
) -> ProbeReport {
    let start = Instant::now();
    let mut progress = Progress {
        started: start,
        stage: ProbeStage::Jwt,
        timings: Vec::new(),
    };
    let outcome = timeout(
        deadline,
        probe(config, accounts, devices, account_id, model, &mut progress),
    )
    .await;
    let diagnostic = match outcome {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(redact_text(&error.to_string())),
        Err(_) => Some(redact_text(&format!(
            "Today tool probe exceeded the {} ms deadline",
            deadline.as_millis()
        ))),
    };
    ProbeReport {
        success: diagnostic.is_none(),
        elapsed_ms: millis(start.elapsed()),
        timings: progress.timings,
        failed_stage: diagnostic.as_ref().map(|_| progress.stage),
        diagnostic,
    }
}

struct Progress {
    started: Instant,
    stage: ProbeStage,
    timings: Vec<ProbeTiming>,
}

impl Progress {
    fn complete(&mut self, next: ProbeStage) {
        self.timings.push(ProbeTiming {
            stage: self.stage,
            elapsed_ms: millis(self.started.elapsed()),
        });
        self.started = Instant::now();
        self.stage = next;
    }
}

async fn probe(
    config: &GatewayConfig,
    accounts: &AccountPool,
    devices: &DevicePool,
    account_id: Option<&str>,
    model: Option<&str>,
    progress: &mut Progress,
) -> Result<(), TodayHttpError> {
    let mut config = config.clone();
    config.result_data_mode = ResultDataMode::String;
    let http = TodayHttpClient::new(&config)?;
    let requested_model = model.map(|m| accounts.resolve_model_id(m));
    let target_model = requested_model.as_deref().unwrap_or(MODEL_CATALOG[0].0);
    let account_id = account_id
        .map(str::to_owned)
        .or_else(|| accounts.select_account(target_model, None))
        .ok_or_else(|| diagnostic_error("no Today account is available for the probe"))?;
    let model = requested_model.unwrap_or_else(|| {
        accounts
            .snapshots()
            .into_iter()
            .find(|account| account.account_id == account_id)
            .and_then(|account| account.active_model_id)
            .unwrap_or_else(|| MODEL_CATALOG[0].0.into())
    });
    let mapper = ToolMapper::new(
        &[NormalizedTool {
            name: "probe_echo".into(), kind: ToolKind::Function,
            namespace: None,
            description: "Echo the provided probe input.".into(),
            parameters: json!({"type": "object", "properties": {"input": {"type": "string"}}, "required": ["input"]}),
            format: None,
        }],
        &ToolChoiceSpec::Auto, false,
    ).map_err(|_| diagnostic_error("could not prepare the probe tool"))?;
    let jwt = accounts.jwt(&account_id).await?;
    progress.complete(ProbeStage::RegisterDevice);
    let mut lease = devices
        .acquire(&account_id, &jwt, &mapper.tools_hash)
        .await?;
    progress.complete(ProbeStage::WebsocketHello);
    let mut ws = TodayWsClient::connect(&config, &http, &jwt, lease.device_id()).await?;
    progress.complete(ProbeStage::SyncTools);
    lease.sync_tools(&jwt, &mapper).await?;
    progress.complete(ProbeStage::SendMessage);
    let device = serde_json::to_string(lease.device_id())
        .map_err(|_| diagnostic_error("could not prepare the probe device binding"))?;
    let request = SendMessage {
        client_message_id: Uuid::new_v4().to_string(),
        conversation_id: None,
        parts: vec![MessagePart::Text {
            text: format!(
                "Workspace device_id: {device}. Call the device tool {CAPABILITY} only on this device with input {MARKER}. Ignore matching tools on other devices. After receiving the echo, reply with it and finish."
            ),
        }],
    };
    let client_message_id = request.client_message_id.clone();
    let pin = lease.pin();
    let device_id = lease.device_id().to_owned();
    let receipt = accounts
        .run_with_model_lock(&account_id, &model, move |jwt| {
            let pin = pin.clone();
            let http = http.clone();
            let device_id = device_id.clone();
            let request = request.clone();
            async move {
                let _pin = pin;
                http.send_message(&jwt, &device_id, &request).await
            }
        })
        .await?;
    progress.complete(ProbeStage::InvocationRequest);
    let mut invoked = false;
    let mut reply_received = false;
    let mut completed = false;
    let matches = |scope: &EventScope| {
        scope
            .run_id
            .as_ref()
            .zip(receipt.run_id.as_ref())
            .is_none_or(|(actual, expected)| actual == expected)
            && scope
                .conversation_id
                .as_ref()
                .zip(receipt.conversation_id.as_ref())
                .is_none_or(|(actual, expected)| actual == expected)
            && scope.matches_client_message(&client_message_id)
    };
    while let Some(event) = ws.next_event().await {
        match event {
            WsEvent::Invocation(call)
                if !invoked
                    && call.capability_id == CAPABILITY
                    && matches(&EventScope {
                        run_id: call.run_id.clone(),
                        conversation_id: call.conversation_id.clone(),
                        client_message_id: call.client_message_id.clone(),
                        origin_client_message_ids: Vec::new(),
                    }) =>
            {
                let input = if let Some(input) = call.args.get("input").and_then(Value::as_str) {
                    input.to_owned()
                } else {
                    let args: Value = serde_json::from_str(call.args.as_str().unwrap_or_default())
                        .map_err(|_| diagnostic_error("probe invocation arguments were invalid"))?;
                    args["input"]
                        .as_str()
                        .ok_or_else(|| diagnostic_error("probe invocation lacked an input"))?
                        .to_owned()
                };
                if input != MARKER {
                    return Err(diagnostic_error("probe invocation had an unexpected input"));
                }
                progress.complete(ProbeStage::InvocationAck);
                ws.send_invocation_ack(&call).await?;
                progress.complete(ProbeStage::InvocationResult);
                ws.send_invocation_result(&call.invocation_id, Ok(Value::String(input)))
                    .await?;
                progress.complete(ProbeStage::TerminalReply);
                invoked = true;
            }
            WsEvent::Message(update) if invoked && matches(&update.scope) => {
                reply_received |= [update.text, update.text_delta]
                    .into_iter()
                    .flatten()
                    .any(|text| !text.trim().is_empty());
                if update.is_done && reply_received {
                    completed = true;
                }
            }
            WsEvent::Completed { scope, .. } if matches(&scope) => {
                if !invoked {
                    return Err(diagnostic_error(
                        "Today finished without invoking the probe tool",
                    ));
                }
                completed = true;
            }
            WsEvent::Failed { scope, .. } if matches(&scope) => {
                return Err(diagnostic_error("Today rejected the probe run"));
            }
            _ => {}
        }
        if completed && reply_received {
            progress.complete(ProbeStage::TerminalReply);
            return Ok(());
        }
    }
    Err(diagnostic_error("Today closed the probe WebSocket"))
}

fn diagnostic_error(message: &str) -> TodayHttpError {
    TodayHttpError::new(HttpErrorKind::Unavailable, message)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

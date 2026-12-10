use reqwest::header::HeaderMap;

// Protocol provenance:
// - These paths are the gateway's current client contract; the mock upstream in
//   tests/common/mock_today_server.rs mirrors the exercised routes and payload flow.
// - The repository has no live-capture fixture for these endpoints, so paths
//   should be rechecked when Today changes its client protocol.
// - Missing or malformed response fields are handled by operation-specific
//   decoders in auth.rs, account_pool.rs, http_client.rs, and ws_client.rs.
pub const SEND_OTP: &str = "/api/auth/phone-number/send-otp";
pub const VERIFY_OTP: &str = "/api/auth/phone-number/verify";
pub const TOKEN: &str = "/api/token";
pub const TOKEN_AUDIENCE: &str = "https://api.todayai.cn";
pub const WS_TICKET: &str = "/ws-ticket";
pub const WS_PATH: &str = "/ws";
pub const DEVICES: &str = "/registry/devices";
pub const MESSAGES_V1: &str = "/v1/messages";
pub const MESSAGES_V3: &str = "/v3/messages";
pub const FILES: &str = "/v1/files";
pub const CONVERSATION_MESSAGES: &str = "/v1/conversations/messages";
pub const MODEL_OPTION: &str = "/v1/pricing/model-option";
pub const PRICING_STATUS: &str = "/v1/pricing/status";
pub const PRICING_RESETS: &str = "/v1/pricing/resets";
// Protocol provenance:
// - `x-client-capabilities` is emitted by `request_headers`; its exact local
//   value is asserted by the HTTP-client unit test, not verified by a live capture.
// - No partial-value fallback is applied because the client sends one header.
pub const CLIENT_CAPABILITIES: &str = "chat.automation_card.v1,chat.brief_card.v1,chat.browser.v1,chat.connector_automation_card.v1,chat.connector_auth_card.v1,chat.follow_up_recommendations.v1,chat.qa_single_select.immediate.v1,chat.qa_cardflow_single.v1,chat.message_reactions.unicode.v1,connectors.account_management.v1,pricing.cn_usage_locked_recovery.v1";

pub const MODEL_CATALOG: [(&str, &str); 3] = [
    ("model.deepseek-v4.1-flash", "deepseek-v4.1-flash"),
    ("model.minimax-m31-flash", "minimax-m31-flash"),
    ("model.glm-5.3", "glm-5.3"),
];

pub fn model_alias(id: &str) -> String {
    let id = id.trim();
    id.strip_prefix("model.")
        .or_else(|| id.strip_prefix("mode."))
        .unwrap_or(id)
        .to_owned()
}

pub fn normalize_model_id(model: &str) -> String {
    let model = model.trim();
    if model.is_empty() {
        return MODEL_CATALOG[0].0.into();
    }
    if let Some((id, _)) = MODEL_CATALOG
        .iter()
        .find(|(id, alias)| model.eq_ignore_ascii_case(id) || model.eq_ignore_ascii_case(alias))
    {
        return (*id).into();
    }
    if model.starts_with("model.") || model.starts_with("mode.") {
        model.into()
    } else {
        format!("model.{model}")
    }
}

/// Header block for one upstream call.
///
/// The identity-dependent part lives in the stealth layer: which persona answers depends
/// on the device the call is made *for*, so a request never borrows another slot's client
/// shape. Platform and version still come from the gateway config, which keeps the
/// registration payload, every REST call and the WebSocket handshake byte-identical on
/// those two fields.
pub fn request_headers(
    config: &crate::config::GatewayConfig,
    jwt: Option<&str>,
    device_id: Option<&str>,
) -> Result<HeaderMap, reqwest::header::InvalidHeaderValue> {
    let stealth = super::stealth::global();
    let persona = stealth.persona_for_device(device_id);
    stealth.headers(config, &persona, jwt, device_id)
}

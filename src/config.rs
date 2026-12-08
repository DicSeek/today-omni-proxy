use std::{collections::BTreeMap, env, net::IpAddr, path::PathBuf, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::security::redact::redact_text;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MsgApiVersion {
    #[default]
    V1,
    V3,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ResultDataMode {
    #[default]
    String,
    Object,
}

macro_rules! parse_options {
    ($ty:ty, $($name:literal => $value:expr),+) => {
        impl FromStr for $ty {
            type Err = ();

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value.to_ascii_lowercase().as_str() {
                    $($name => Ok($value),)+
                    _ => Err(()),
                }
            }
        }
    };
}

parse_options!(MsgApiVersion, "v1" => Self::V1, "v3" => Self::V3);
parse_options!(ResultDataMode, "string" => Self::String, "object" => Self::Object);

#[derive(Clone)]
pub struct GatewayConfig {
    pub auth_base_url: String,
    pub api_base_url: String,
    pub ws_base_url: String,
    pub host: IpAddr,
    pub port: u16,
    pub api_key: Option<String>,
    pub data_dir: PathBuf,
    pub app_version: String,
    pub user_agent: Option<String>,
    pub msg_api_version: MsgApiVersion,
    pub result_data_mode: ResultDataMode,
    pub coalesce_window_ms: u64,
    pub coalesce_max_ms: u64,
    pub heartbeat_interval_ms: u64,
    pub progress_interval_ms: u64,
    pub session_idle_ttl_ms: u64,
    pub turn_timeout_ms: u64,
    pub ws_connect_timeout_ms: u64,
    pub device_acquire_wait_ms: u64,
    pub attachment_threshold_bytes: usize,
    pub tool_result_max_bytes: usize,
    pub max_devices_per_account: usize,
    pub upstream_rpm: u32,
    pub upstream_tpm: u64,
    pub upstream_output_token_reserve: u64,
    pub upstream_qps: u32,
    pub upstream_max_concurrent: usize,
    pub upstream_jitter_ms: u64,
    pub upstream_proxy: Option<String>,
    pub account_proxies: BTreeMap<String, String>,
    pub auto_pump_max: u8,
    pub allow_cloud_web_search: bool,
    pub enable_auto_pump: bool,
    pub enable_dsml_fallback: bool,
    pub log_level: String,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            auth_base_url: "https://auth.todayai.cn".into(),
            api_base_url: "https://api.todayai.cn".into(),
            ws_base_url: "wss://api.todayai.cn".into(),
            host: IpAddr::from([127, 0, 0, 1]),
            port: 8787,
            api_key: None,
            data_dir: dirs::data_local_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("today-codex-gateway"),
            app_version: "2.0.0".into(),
            user_agent: None,
            msg_api_version: MsgApiVersion::V1,
            result_data_mode: ResultDataMode::String,
            coalesce_window_ms: 120,
            coalesce_max_ms: 350,
            heartbeat_interval_ms: 30_000,
            progress_interval_ms: 20_000,
            session_idle_ttl_ms: 1_800_000,
            turn_timeout_ms: 300_000,
            ws_connect_timeout_ms: 15_000,
            device_acquire_wait_ms: 30_000,
            attachment_threshold_bytes: 65_536,
            tool_result_max_bytes: 122_880,
            max_devices_per_account: 3,
            upstream_rpm: 60,
            upstream_tpm: 2_000_000,
            upstream_output_token_reserve: 4096,
            upstream_qps: 2,
            upstream_max_concurrent: 4,
            upstream_jitter_ms: 250,
            upstream_proxy: None,
            account_proxies: BTreeMap::new(),
            auto_pump_max: 2,
            allow_cloud_web_search: false,
            enable_auto_pump: false,
            enable_dsml_fallback: false,
            log_level: "info".into(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid gateway setting {0}")]
pub struct ConfigError(String);

impl GatewayConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let mut config = Self::default();
        macro_rules! setting {
            ($field:ident, $name:literal) => {
                if let Some(value) = read_setting($name)? {
                    config.$field = value.parse().map_err(|_| invalid($name))?;
                }
            };
            (bool $field:ident, $name:literal) => {
                if let Some(value) = read_setting($name)? {
                    config.$field = match value.to_ascii_lowercase().as_str() {
                        "true" | "1" | "yes" => true,
                        "false" | "0" | "no" => false,
                        _ => return Err(invalid($name)),
                    };
                }
            };
        }

        setting!(auth_base_url, "AUTH_BASE_URL");
        setting!(api_base_url, "API_BASE_URL");
        setting!(ws_base_url, "WS_BASE_URL");
        setting!(host, "HOST");
        setting!(port, "PORT");
        config.api_key = read_setting("API_KEY")?.filter(|value| !value.is_empty());
        setting!(data_dir, "DATA_DIR");
        setting!(app_version, "APP_VERSION");
        config.user_agent = read_setting("USER_AGENT")?.filter(|value| !value.is_empty());
        setting!(msg_api_version, "MSG_API_VERSION");
        setting!(result_data_mode, "RESULT_DATA_MODE");
        setting!(coalesce_window_ms, "COALESCE_WINDOW_MS");
        setting!(coalesce_max_ms, "COALESCE_MAX_MS");
        setting!(heartbeat_interval_ms, "HEARTBEAT_INTERVAL_MS");
        setting!(progress_interval_ms, "PROGRESS_INTERVAL_MS");
        setting!(session_idle_ttl_ms, "SESSION_IDLE_TTL_MS");
        setting!(turn_timeout_ms, "TURN_TIMEOUT_MS");
        setting!(ws_connect_timeout_ms, "WS_CONNECT_TIMEOUT_MS");
        setting!(device_acquire_wait_ms, "DEVICE_ACQUIRE_WAIT_MS");
        setting!(attachment_threshold_bytes, "ATTACHMENT_THRESHOLD_BYTES");
        setting!(tool_result_max_bytes, "TOOL_RESULT_MAX_BYTES");
        setting!(max_devices_per_account, "MAX_DEVICES_PER_ACCOUNT");
        setting!(upstream_rpm, "UPSTREAM_RPM");
        setting!(upstream_tpm, "UPSTREAM_TPM");
        setting!(
            upstream_output_token_reserve,
            "UPSTREAM_OUTPUT_TOKEN_RESERVE"
        );
        setting!(upstream_qps, "UPSTREAM_QPS");
        setting!(upstream_max_concurrent, "UPSTREAM_MAX_CONCURRENT");
        setting!(upstream_jitter_ms, "UPSTREAM_JITTER_MS");
        config.upstream_proxy =
            read_setting("UPSTREAM_PROXY")?.filter(|value| !value.trim().is_empty());
        if let Some(value) = read_setting("ACCOUNT_PROXIES")? {
            config.account_proxies =
                serde_json::from_str(&value).map_err(|_| invalid("ACCOUNT_PROXIES"))?;
        }
        setting!(auto_pump_max, "AUTO_PUMP_MAX");
        setting!(bool allow_cloud_web_search, "ALLOW_CLOUD_WEB_SEARCH");
        setting!(bool enable_auto_pump, "ENABLE_AUTO_PUMP");
        setting!(bool enable_dsml_fallback, "ENABLE_DSML_FALLBACK");
        setting!(log_level, "LOG_LEVEL");
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if let Some(user_agent) = &self.user_agent {
            reqwest::header::HeaderValue::from_str(user_agent)
                .map_err(|_| invalid("USER_AGENT"))?;
        }
        if !self.host.is_loopback()
            && self
                .api_key
                .as_deref()
                .map(str::trim)
                .is_none_or(str::is_empty)
        {
            return Err(invalid("API_KEY"));
        }
        for (name, value, schemes) in [
            ("AUTH_BASE_URL", &self.auth_base_url, ["http", "https"]),
            ("API_BASE_URL", &self.api_base_url, ["http", "https"]),
            ("WS_BASE_URL", &self.ws_base_url, ["ws", "wss"]),
        ] {
            let url = reqwest::Url::parse(value).map_err(|_| invalid(name))?;
            if !schemes.contains(&url.scheme())
                || url.host().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.fragment().is_some()
                || url.query().is_some()
            {
                return Err(invalid(name));
            }
        }
        for (name, value) in [
            ("COALESCE_WINDOW_MS", self.coalesce_window_ms),
            ("COALESCE_MAX_MS", self.coalesce_max_ms),
            ("HEARTBEAT_INTERVAL_MS", self.heartbeat_interval_ms),
            ("PROGRESS_INTERVAL_MS", self.progress_interval_ms),
            ("SESSION_IDLE_TTL_MS", self.session_idle_ttl_ms),
            ("TURN_TIMEOUT_MS", self.turn_timeout_ms),
            ("WS_CONNECT_TIMEOUT_MS", self.ws_connect_timeout_ms),
        ] {
            if value == 0 {
                return Err(invalid(name));
            }
        }
        if self.max_devices_per_account == 0 {
            return Err(invalid("MAX_DEVICES_PER_ACCOUNT"));
        }
        if self.upstream_rpm == 0
            || self.upstream_qps == 0
            || self.upstream_tpm == 0
            || self.upstream_output_token_reserve == 0
        {
            return Err(invalid("UPSTREAM_RPM/UPSTREAM_QPS"));
        }
        if self.upstream_max_concurrent == 0 {
            return Err(invalid("UPSTREAM_MAX_CONCURRENT"));
        }
        for proxy in self
            .upstream_proxy
            .iter()
            .chain(self.account_proxies.values())
        {
            let url = reqwest::Url::parse(proxy)
                .map_err(|_| invalid("UPSTREAM_PROXY/ACCOUNT_PROXIES"))?;
            // Both HTTP and WebSocket use the same HTTP CONNECT transport.
            if url.scheme() != "http"
                || url.host_str().is_none()
                || url.query().is_some()
                || url.fragment().is_some()
                || url.path() != "/"
            {
                return Err(invalid("UPSTREAM_PROXY/ACCOUNT_PROXIES"));
            }
        }
        Ok(())
    }
}

fn invalid(name: &str) -> ConfigError {
    ConfigError(redact_text(&format!("TODAY_{name}")))
}

fn read_setting(name: &str) -> Result<Option<String>, ConfigError> {
    for key in [format!("TODAY_GW_{name}"), format!("TODAY_{name}")] {
        match env::var(key) {
            Ok(value) => return Ok(Some(value)),
            Err(env::VarError::NotPresent) => {}
            Err(env::VarError::NotUnicode(_)) => return Err(invalid(name)),
        }
    }
    Ok(None)
}

use std::{collections::BTreeMap, env, fs, net::IpAddr, path::PathBuf, str::FromStr};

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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigSource {
    #[default]
    Default,
    File,
    Env,
    EnvLegacy,
    Cli,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FileConfig {
    auth_base_url: Option<String>,
    api_base_url: Option<String>,
    ws_base_url: Option<String>,
    host: Option<IpAddr>,
    port: Option<u16>,
    app_version: Option<String>,
    user_agent: Option<String>,
    msg_api_version: Option<MsgApiVersion>,
    result_data_mode: Option<ResultDataMode>,
    coalesce_window_ms: Option<u64>,
    coalesce_max_ms: Option<u64>,
    heartbeat_interval_ms: Option<u64>,
    progress_interval_ms: Option<u64>,
    session_idle_ttl_ms: Option<u64>,
    turn_timeout_ms: Option<u64>,
    ws_connect_timeout_ms: Option<u64>,
    device_acquire_wait_ms: Option<u64>,
    attachment_threshold_bytes: Option<usize>,
    rebuild_hot_tail_bytes: Option<usize>,
    rebuild_max_images: Option<usize>,
    tool_result_max_bytes: Option<usize>,
    max_devices_per_account: Option<usize>,
    upstream_rpm: Option<u32>,
    upstream_tpm: Option<u64>,
    upstream_output_token_reserve: Option<u64>,
    upstream_qps: Option<u32>,
    upstream_max_concurrent: Option<usize>,
    upstream_jitter_ms: Option<u64>,
    upstream_proxy: Option<String>,
    account_proxies: Option<BTreeMap<String, String>>,
    auto_pump_max: Option<u8>,
    allow_cloud_web_search: Option<bool>,
    enable_auto_pump: Option<bool>,
    enable_dsml_fallback: Option<bool>,
    log_level: Option<String>,
    default_model: Option<String>,
    fallback_unknown_model: Option<bool>,
    model_aliases: Option<BTreeMap<String, String>>,
}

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
    pub rebuild_hot_tail_bytes: usize,
    pub rebuild_max_images: usize,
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
    pub default_model: Option<String>,
    pub fallback_unknown_model: bool,
    pub model_aliases: BTreeMap<String, String>,
    pub auto_pump_max: u8,
    pub allow_cloud_web_search: bool,
    pub enable_auto_pump: bool,
    pub enable_dsml_fallback: bool,
    pub log_level: String,
    /// Per-setting origin for the effective configuration. Secret values are not included here.
    pub config_sources: BTreeMap<String, ConfigSource>,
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
            rebuild_hot_tail_bytes: 24_576,
            rebuild_max_images: 2,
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
            default_model: None,
            fallback_unknown_model: false,
            model_aliases: BTreeMap::new(),
            auto_pump_max: 2,
            allow_cloud_web_search: false,
            enable_auto_pump: false,
            enable_dsml_fallback: false,
            log_level: "info".into(),
            config_sources: default_sources(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid gateway setting {0}")]
pub struct ConfigError(String);

impl GatewayConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_env_with_cli_data_dir(None)
    }

    /// Loads defaults, the selected data directory's config.toml, and environment overrides.
    /// The CLI-provided directory is resolved before reading config.toml so `--data-dir` selects
    /// both the data and configuration files.
    pub fn from_env_with_cli_data_dir(
        cli_data_dir: Option<&std::path::Path>,
    ) -> Result<Self, ConfigError> {
        let mut config = Self::default();
        let data_dir_setting = read_setting("DATA_DIR")?;
        if let Some(dir) = cli_data_dir {
            config.data_dir = dir.to_path_buf();
            config
                .config_sources
                .insert("data_dir".into(), ConfigSource::Cli);
        } else if let Some((value, source)) = data_dir_setting {
            config.data_dir = value.parse().map_err(|_| invalid("DATA_DIR"))?;
            config.config_sources.insert("data_dir".into(), source);
        }

        let config_path = config.data_dir.join("config.toml");
        match fs::read_to_string(&config_path) {
            Ok(contents) => {
                let file: FileConfig = toml::from_str(&contents).map_err(|error| {
                    ConfigError(format!(
                        "invalid config.toml: {}",
                        redact_text(&error.to_string())
                    ))
                })?;
                config.apply_file(file);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(ConfigError("cannot read config.toml".into())),
        }

        macro_rules! setting {
            ($field:ident, $name:literal) => {
                if let Some((value, source)) = read_setting($name)? {
                    config.$field = value.parse().map_err(|_| invalid($name))?;
                    config
                        .config_sources
                        .insert(stringify!($field).into(), source);
                }
            };
            (bool $field:ident, $name:literal) => {
                if let Some((value, source)) = read_setting($name)? {
                    config.$field = match value.to_ascii_lowercase().as_str() {
                        "true" | "1" | "yes" => true,
                        "false" | "0" | "no" => false,
                        _ => return Err(invalid($name)),
                    };
                    config
                        .config_sources
                        .insert(stringify!($field).into(), source);
                }
            };
        }

        setting!(auth_base_url, "AUTH_BASE_URL");
        setting!(api_base_url, "API_BASE_URL");
        setting!(ws_base_url, "WS_BASE_URL");
        setting!(host, "HOST");
        setting!(port, "PORT");
        if let Some((value, source)) = read_setting("API_KEY")? {
            config.api_key = (!value.is_empty()).then_some(value);
            config.config_sources.insert("api_key".into(), source);
        }
        setting!(app_version, "APP_VERSION");
        if let Some((value, source)) = read_setting("USER_AGENT")? {
            config.user_agent = (!value.is_empty()).then_some(value);
            config.config_sources.insert("user_agent".into(), source);
        }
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
        setting!(rebuild_hot_tail_bytes, "REBUILD_HOT_TAIL_BYTES");
        setting!(rebuild_max_images, "REBUILD_MAX_IMAGES");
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
        if let Some((value, source)) = read_setting("UPSTREAM_PROXY")? {
            config.upstream_proxy = (!value.trim().is_empty()).then_some(value);
            config
                .config_sources
                .insert("upstream_proxy".into(), source);
        }
        if let Some((value, source)) = read_setting("ACCOUNT_PROXIES")? {
            config.account_proxies =
                serde_json::from_str(&value).map_err(|_| invalid("ACCOUNT_PROXIES"))?;
            config
                .config_sources
                .insert("account_proxies".into(), source);
        }
        if let Some((value, source)) = read_setting("DEFAULT_MODEL")? {
            config.default_model = nonempty(value);
            config.config_sources.insert("default_model".into(), source);
        }
        setting!(bool fallback_unknown_model, "FALLBACK_UNKNOWN_MODEL");
        if let Some((value, source)) = read_setting("MODEL_ALIASES")? {
            config.model_aliases =
                serde_json::from_str(&value).map_err(|_| invalid("MODEL_ALIASES"))?;
            config.config_sources.insert("model_aliases".into(), source);
        }
        setting!(auto_pump_max, "AUTO_PUMP_MAX");
        setting!(bool allow_cloud_web_search, "ALLOW_CLOUD_WEB_SEARCH");
        setting!(bool enable_auto_pump, "ENABLE_AUTO_PUMP");
        setting!(bool enable_dsml_fallback, "ENABLE_DSML_FALLBACK");
        setting!(log_level, "LOG_LEVEL");
        config.validate()?;
        Ok(config)
    }

    fn apply_file(&mut self, file: FileConfig) {
        macro_rules! apply {
            ($($field:ident),+ $(,)?) => {$({
                if let Some(value) = file.$field {
                    self.$field = value;
                    self.config_sources.insert(stringify!($field).into(), ConfigSource::File);
                }
            })+};
        }
        apply!(
            auth_base_url,
            api_base_url,
            ws_base_url,
            host,
            port,
            app_version,
            msg_api_version,
            result_data_mode,
            coalesce_window_ms,
            coalesce_max_ms,
            heartbeat_interval_ms,
            progress_interval_ms,
            session_idle_ttl_ms,
            turn_timeout_ms,
            ws_connect_timeout_ms,
            device_acquire_wait_ms,
            attachment_threshold_bytes,
            rebuild_hot_tail_bytes,
            rebuild_max_images,
            tool_result_max_bytes,
            max_devices_per_account,
            upstream_rpm,
            upstream_tpm,
            upstream_output_token_reserve,
            upstream_qps,
            upstream_max_concurrent,
            upstream_jitter_ms,
            account_proxies,
            auto_pump_max,
            allow_cloud_web_search,
            enable_auto_pump,
            enable_dsml_fallback,
            log_level,
            fallback_unknown_model,
            model_aliases,
        );
        if let Some(value) = file.user_agent {
            self.user_agent = Some(value);
            self.config_sources
                .insert("user_agent".into(), ConfigSource::File);
        }
        if let Some(value) = file.upstream_proxy {
            self.upstream_proxy = Some(value);
            self.config_sources
                .insert("upstream_proxy".into(), ConfigSource::File);
        }
        if let Some(value) = file.default_model {
            self.default_model = Some(value);
            self.config_sources
                .insert("default_model".into(), ConfigSource::File);
        }
    }

    pub fn source_for(&self, setting: &str) -> ConfigSource {
        self.config_sources
            .get(setting)
            .copied()
            .unwrap_or_default()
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
        if self.rebuild_hot_tail_bytes == 0 {
            return Err(invalid("REBUILD_HOT_TAIL_BYTES"));
        }
        if self.tool_result_max_bytes == 0 {
            return Err(invalid("TOOL_RESULT_MAX_BYTES"));
        }
        if !(1..=10).contains(&self.rebuild_max_images) {
            return Err(invalid("REBUILD_MAX_IMAGES"));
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
        if self
            .default_model
            .as_deref()
            .is_some_and(|model| model.trim().is_empty())
            || self
                .model_aliases
                .iter()
                .any(|(alias, target)| alias.trim().is_empty() || target.trim().is_empty())
        {
            return Err(invalid("DEFAULT_MODEL/MODEL_ALIASES"));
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

fn nonempty(value: String) -> Option<String> {
    let value = value.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn read_setting(name: &str) -> Result<Option<(String, ConfigSource)>, ConfigError> {
    for (key, source) in [
        (format!("TODAY_GW_{name}"), ConfigSource::Env),
        (format!("TODAY_{name}"), ConfigSource::EnvLegacy),
    ] {
        match env::var(&key) {
            Ok(value) => {
                if source == ConfigSource::EnvLegacy {
                    tracing::info!(
                        setting = name,
                        "TODAY_{name} is deprecated; use TODAY_GW_{name}"
                    );
                }
                return Ok(Some((value, source)));
            }
            Err(env::VarError::NotPresent) => {}
            Err(env::VarError::NotUnicode(_)) => return Err(invalid(name)),
        }
    }
    Ok(None)
}

fn default_sources() -> BTreeMap<String, ConfigSource> {
    [
        "auth_base_url",
        "api_base_url",
        "ws_base_url",
        "host",
        "port",
        "api_key",
        "data_dir",
        "app_version",
        "user_agent",
        "msg_api_version",
        "result_data_mode",
        "coalesce_window_ms",
        "coalesce_max_ms",
        "heartbeat_interval_ms",
        "progress_interval_ms",
        "session_idle_ttl_ms",
        "turn_timeout_ms",
        "ws_connect_timeout_ms",
        "device_acquire_wait_ms",
        "attachment_threshold_bytes",
        "rebuild_hot_tail_bytes",
        "rebuild_max_images",
        "tool_result_max_bytes",
        "max_devices_per_account",
        "upstream_rpm",
        "upstream_tpm",
        "upstream_output_token_reserve",
        "upstream_qps",
        "upstream_max_concurrent",
        "upstream_jitter_ms",
        "upstream_proxy",
        "account_proxies",
        "default_model",
        "fallback_unknown_model",
        "model_aliases",
        "auto_pump_max",
        "allow_cloud_web_search",
        "enable_auto_pump",
        "enable_dsml_fallback",
        "log_level",
    ]
    .into_iter()
    .map(|name| (name.to_owned(), ConfigSource::Default))
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_result_limit_must_be_positive() {
        let mut config = GatewayConfig {
            tool_result_max_bytes: 0,
            ..Default::default()
        };
        assert!(
            config
                .validate()
                .unwrap_err()
                .to_string()
                .contains("TOOL_RESULT_MAX_BYTES")
        );
        config.tool_result_max_bytes = 1;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn config_parse_error_keeps_location_and_redacts_secret() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("config.toml"),
            "api_key = \"config-secret\" extra\n",
        )
        .unwrap();
        let error = GatewayConfig::from_env_with_cli_data_dir(Some(dir.path()))
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("line 1"));
        assert!(error.contains("column"));
        assert!(error.contains("api_key"));
        assert!(!error.contains("config-secret"));
    }

    #[test]
    fn config_file_overrides_defaults_and_records_its_source() {
        let source = r#"
port = 9000
rebuild_hot_tail_bytes = 8192
rebuild_max_images = 3
default_model = "glm-5.3"
fallback_unknown_model = true

[model_aliases]
"gpt-5-codex" = "glm-5.3"
"claude-sonnet-4-5" = "glm-5.3"
"#;
        let file: FileConfig = toml::from_str(source).unwrap();
        let mut config = GatewayConfig::default();
        config.apply_file(file);

        assert_eq!(config.port, 9000);
        assert_eq!(config.rebuild_hot_tail_bytes, 8192);
        assert_eq!(config.rebuild_max_images, 3);
        assert_eq!(config.default_model.as_deref(), Some("glm-5.3"));
        assert!(config.fallback_unknown_model);
        assert_eq!(config.model_aliases.len(), 2);
        assert_eq!(config.source_for("port"), ConfigSource::File);
        assert_eq!(config.source_for("model_aliases"), ConfigSource::File);
        assert_eq!(
            config.source_for("rebuild_hot_tail_bytes"),
            ConfigSource::File
        );
        assert_eq!(config.source_for("rebuild_max_images"), ConfigSource::File);
        assert_eq!(config.source_for("upstream_tpm"), ConfigSource::Default);
    }

    #[test]
    fn rebuild_settings_validate_image_window_and_inline_budget() {
        let mut config = GatewayConfig::default();
        assert_eq!(config.rebuild_hot_tail_bytes, 24_576);
        assert_eq!(config.rebuild_max_images, 2);
        assert!(config.validate().is_ok());
        config.rebuild_hot_tail_bytes = 0;
        assert!(config.validate().is_err());
        config.rebuild_hot_tail_bytes = 1;
        for max_images in [0, 11] {
            config.rebuild_max_images = max_images;
            assert!(config.validate().is_err());
        }
    }
}

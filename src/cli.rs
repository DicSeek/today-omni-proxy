use std::{
    fs,
    fs::OpenOptions,
    io::{self, IsTerminal, Write},
    net::IpAddr,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use clap::{Parser, Subcommand, error::ErrorKind};
#[cfg(windows)]
use serde::Deserialize;
use serde::Serialize;
#[cfg(windows)]
use sha2::{Digest, Sha256};
use today_codex_gateway::{
    config::{ConfigSource, GatewayConfig},
    diagnostics::probe_tools::{PROBE_TIMEOUT, run_probe_tools_with_options},
    security::{redact::redact_text, secret_store::StorageMode},
    server::{GatewayState, bind_listener, display_host, serve_listener},
    today::{
        account_pool::{AccountPool, AccountStatus},
        auth::{
            SessionCookie, TodayAuth, import_desktop_credentials, import_desktop_credentials_from,
            parse_session_cookie_input,
        },
        device_pool::DevicePool,
        session_actor::SessionManager,
    },
};
use toml_edit::{DocumentMut, Item, Table, value};
#[cfg(windows)]
use windows_sys::Win32::{
    Foundation::{CloseHandle, ERROR_ALREADY_EXISTS, GetLastError, HANDLE},
    Storage::FileSystem::{MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW},
    System::Threading::CreateMutexW,
};

#[derive(Parser)]
#[command(
    name = "today-gw",
    version,
    about = "Local Today AI gateway for OpenAI-compatible clients"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Start the HTTP gateway.
    Serve {
        /// Listen address, default 127.0.0.1.
        #[arg(long)]
        host: Option<IpAddr>,
        /// Listen port, default 8787.
        #[arg(long)]
        port: Option<u16>,
        /// Local gateway key. TODAY_GW_API_KEY also works.
        #[arg(long)]
        api_key: Option<String>,
        /// Directory for accounts and devices.
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Open the local web admin UI in the default browser after startup.
        #[arg(long)]
        open_ui: bool,
    },
    /// Use a Today phone number and one-time code.
    Login {
        #[arg(long)]
        phone: Option<String>,
        /// Already received one-time code.
        #[arg(long)]
        code: Option<String>,
        #[arg(long, default_value = "default")]
        label: String,
    },
    /// Import a Today session Cookie or bare session token.
    Cookie {
        /// Read from standard input when omitted.
        #[arg(long)]
        cookie: Option<String>,
        #[arg(long, default_value = "default")]
        label: String,
    },
    /// Import the current user's Today CN desktop session on Windows.
    ImportDesktop {
        #[arg(long)]
        app_data_dir: Option<PathBuf>,
        #[arg(long, default_value = "default")]
        label: String,
    },
    /// Show locally stored account and device status.
    Status {
        #[arg(long)]
        refresh_quota: bool,
        #[arg(long)]
        json: bool,
    },
    /// Check the native Today device-tool round trip.
    ProbeTools {
        #[arg(long)]
        account: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long, default_value_t = PROBE_TIMEOUT.as_secs(), value_parser = clap::value_parser!(u64).range(1..))]
        timeout_sec: u64,
        #[arg(long)]
        json: bool,
    },
    /// Preview and optionally install the local gateway provider in Codex CLI configuration.
    InitCodex,
}

pub async fn run() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) =>
        {
            print!("{}", redact_text(&error.to_string()));
            return ExitCode::SUCCESS;
        }
        Err(_) => {
            // Clap diagnostics may reproduce an arbitrary argument, including a credential.
            eprintln!("参数无效。运行 today-gw <子命令> --help 查看用法。");
            return ExitCode::from(2);
        }
    };
    let is_double_click = cli.command.is_none();
    match execute(cli.command).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{}", redact_text(&error.to_string()));
            if is_double_click {
                eprintln!(
                    "\n启动失败：请检查当前监听端口（默认 8787）是否被其他程序占用，或设置环境变量 TODAY_GW_PORT 后重试。"
                );
                pause_on_double_click_error();
            }
            ExitCode::FAILURE
        }
    }
}

async fn execute(command: Option<Command>) -> anyhow::Result<ExitCode> {
    let cli_data_dir = match command.as_ref() {
        Some(Command::Serve { data_dir, .. }) => data_dir.as_deref(),
        _ => None,
    };
    let config = GatewayConfig::from_env_with_cli_data_dir(cli_data_dir)?;
    let Some(command) = command else {
        serve_gateway(config, None, None, None, None, true).await?;
        return Ok(ExitCode::SUCCESS);
    };
    match command {
        Command::Serve {
            host,
            port,
            api_key,
            data_dir,
            open_ui,
        } => {
            serve_gateway(config, host, port, api_key, data_dir, open_ui).await?;
        }
        Command::Login { phone, code, label } => {
            let auth = TodayAuth::new(&config)?.for_account(&label)?;
            let phone = read_input(phone, "请输入 Today 手机号")?;
            if code.is_none() {
                auth.send_phone_otp(&phone).await?;
                eprintln!("验证码已发送。");
            }
            let code = read_input(code, "请输入验证码")?;
            let verified = auth.verify_phone_otp(&phone, &code).await?;
            save_account(&config, &auth, label, verified.session_cookie).await?;
        }
        Command::Cookie { cookie, label } => {
            let cookie =
                parse_session_cookie_input(&read_input(cookie, "请输入 Cookie 或 session_token")?)?;
            let auth = TodayAuth::new(&config)?.for_account(&label)?;
            save_account(&config, &auth, label, cookie).await?;
        }
        Command::ImportDesktop {
            app_data_dir,
            label,
        } => {
            let verified = match app_data_dir.as_deref() {
                Some(dir) => import_desktop_credentials_from(dir)?,
                None => import_desktop_credentials()?,
            };
            let auth = TodayAuth::new(&config)?.for_account(&label)?;
            save_account(&config, &auth, label, verified.session_cookie).await?;
        }
        Command::Status {
            refresh_quota,
            json,
        } => return status(&config, refresh_quota, json).await,
        Command::ProbeTools {
            account,
            model,
            timeout_sec,
            json,
        } => {
            let accounts = AccountPool::open(&config, StorageMode::Auto)?;
            let devices = DevicePool::open(&config, StorageMode::Auto)?;
            let report = run_probe_tools_with_options(
                &config,
                &accounts,
                &devices,
                account.as_deref(),
                model.as_deref(),
                Duration::from_secs(timeout_sec),
            )
            .await;
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!(
                    "工具探针{}，共耗时 {} ms",
                    if report.success { "成功" } else { "失败" },
                    report.elapsed_ms
                );
                for timing in &report.timings {
                    println!("  {:?}  {} ms", timing.stage, timing.elapsed_ms);
                }
                if let Some(stage) = report.failed_stage {
                    println!("  失败阶段 {stage:?}");
                }
                if let Some(message) = &report.diagnostic {
                    println!("  {}", redact_text(message));
                }
            }
            return Ok(if report.success {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            });
        }
        Command::InitCodex => init_codex(&config)?,
    }
    Ok(ExitCode::SUCCESS)
}

fn read_input(input: Option<String>, prompt: &str) -> anyhow::Result<String> {
    let mut value = input.unwrap_or_default();
    if value.is_empty() {
        if io::stdin().is_terminal() {
            eprint!("{prompt}\n> ");
            io::stderr().flush()?;
        }
        io::stdin().read_line(&mut value)?;
    }
    let value = value.trim();
    anyhow::ensure!(!value.is_empty(), "缺少必填输入");
    Ok(value.to_owned())
}

struct CodexConfigChange {
    key: &'static str,
    had_value: bool,
    new_value: Option<String>,
}

fn init_codex(config: &GatewayConfig) -> anyhow::Result<()> {
    anyhow::ensure!(
        io::stdin().is_terminal() && io::stderr().is_terminal(),
        "init-codex requires an interactive terminal so you can review and confirm the changes"
    );
    let home =
        dirs::home_dir().ok_or_else(|| anyhow::anyhow!("cannot locate the home directory"))?;
    let target = home.join(".codex").join("config.toml");
    let original_bytes = match fs::read(&target) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let original_text = match original_bytes.as_deref() {
        Some(bytes) => std::str::from_utf8(bytes)
            .map_err(|_| anyhow::anyhow!("Codex config.toml is not valid UTF-8"))?,
        None => "",
    };
    let (updated, changes) = prepare_codex_config(original_text, config)?;
    if changes.is_empty() {
        println!("Codex 的 Today 网关配置已是最新，无需修改。");
        return Ok(());
    }

    print_codex_config_diff(&target, &changes);
    if original_bytes.is_none() {
        eprintln!("目标文件当前不存在；确认后将创建该文件。");
    }
    eprint!("确认应用并写入？[y/N] ");
    io::stderr().flush()?;
    let mut answer = String::new();
    io::stdin().read_line(&mut answer)?;
    if !matches!(answer.trim(), "y" | "Y") {
        println!("未修改 Codex 配置。");
        return Ok(());
    }

    let current_bytes = match fs::read(&target) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    anyhow::ensure!(
        current_bytes == original_bytes,
        "Codex config.toml changed during review; no write was made. Run init-codex again to review the new contents."
    );

    let parent = target
        .parent()
        .ok_or_else(|| anyhow::anyhow!("cannot determine the Codex config directory"))?;
    fs::create_dir_all(parent)?;
    if let Some(original) = original_bytes.as_deref() {
        let backup = write_timestamped_backup(&target, original)?;
        println!("原配置已备份至 {}", backup.display());
    }
    write_atomically(&target, updated.as_bytes())?;
    println!("已更新 {}", target.display());
    if config.api_key.is_some() {
        println!("Codex 使用 TODAY_GW_API_KEY；请在启动 Codex 的终端中设置该变量。");
    }
    Ok(())
}

fn prepare_codex_config(
    original: &str,
    config: &GatewayConfig,
) -> anyhow::Result<(String, Vec<CodexConfigChange>)> {
    let mut document = original.parse::<DocumentMut>().map_err(|_| {
        anyhow::anyhow!("Codex config.toml contains invalid TOML; no changes were made")
    })?;

    let providers = document
        .as_table_mut()
        .entry("model_providers")
        .or_insert(Item::Table(Table::new()))
        .as_table_mut()
        .ok_or_else(|| anyhow::anyhow!("model_providers must be a TOML table"))?;
    let provider = providers
        .entry("today")
        .or_insert(Item::Table(Table::new()))
        .as_table_mut()
        .ok_or_else(|| anyhow::anyhow!("model_providers.today must be a TOML table"))?;

    let base_url = format!(
        "{}/v1",
        local_ui_url(config.host, config.port)
            .strip_suffix("/ui")
            .expect("local UI URL has the expected suffix")
    );
    let env_key = match (config.api_key.is_some(), config.source_for("api_key")) {
        (true, ConfigSource::EnvLegacy) => Some("TODAY_API_KEY".to_owned()),
        (true, _) => Some("TODAY_GW_API_KEY".to_owned()),
        (false, _) => None,
    };

    let mut changes = Vec::new();
    set_provider_value(
        provider,
        "name",
        value("Today AI Local Gateway"),
        &mut changes,
    )?;
    set_provider_value(provider, "base_url", value(base_url), &mut changes)?;
    set_provider_value(provider, "wire_api", value("responses"), &mut changes)?;
    set_provider_value(provider, "requires_openai_auth", value(false), &mut changes)?;
    if let Some(env_key) = env_key {
        set_provider_value(provider, "env_key", value(env_key), &mut changes)?;
    } else if provider.remove("env_key").is_some() {
        changes.push(CodexConfigChange {
            key: "env_key",
            had_value: true,
            new_value: None,
        });
    }

    Ok((document.to_string(), changes))
}

fn set_provider_value(
    provider: &mut Table,
    key: &'static str,
    mut next: Item,
    changes: &mut Vec<CodexConfigChange>,
) -> anyhow::Result<()> {
    let current = provider.get(key);
    let already_matches =
        current.is_some_and(|current| match (next.as_value(), current.as_value()) {
            (Some(next), Some(current)) => {
                next.as_str()
                    .zip(current.as_str())
                    .is_some_and(|(a, b)| a == b)
                    || next
                        .as_bool()
                        .zip(current.as_bool())
                        .is_some_and(|(a, b)| a == b)
            }
            _ => false,
        });
    if already_matches {
        return Ok(());
    }

    if let Some(current) = current {
        let current_value = current
            .as_value()
            .ok_or_else(|| anyhow::anyhow!("model_providers.today.{key} must be a TOML value"))?;
        let next_value = next
            .as_value_mut()
            .expect("provider values are created as TOML scalar values");
        *next_value.decor_mut() = current_value.decor().clone();
    }

    let display_value = next.to_string();
    let had_value = current.is_some();
    if let Some(current) = provider.get_mut(key) {
        *current = next;
    } else {
        provider.insert(key, next);
    }
    changes.push(CodexConfigChange {
        key,
        had_value,
        new_value: Some(display_value),
    });
    Ok(())
}

fn print_codex_config_diff(target: &Path, changes: &[CodexConfigChange]) {
    let color = io::stdout().is_terminal();
    println!("--- {} ([model_providers.today])", target.display());
    println!("+++ proposed ([model_providers.today])");
    println!("@@ provider fields @@");
    for change in changes {
        if change.had_value {
            let line = format!("- {} = <existing value hidden>", change.key);
            if color {
                println!("\x1b[31m{line}\x1b[0m");
            } else {
                println!("{line}");
            }
        }
        if let Some(value) = &change.new_value {
            let line = format!("+ {} = {}", change.key, value);
            if color {
                println!("\x1b[32m{line}\x1b[0m");
            } else {
                println!("{line}");
            }
        }
    }
}

fn write_timestamped_backup(target: &Path, bytes: &[u8]) -> std::io::Result<PathBuf> {
    let timestamp = chrono::Utc::now().format("%Y%m%d-%H%M%S-%6f");
    let base = format!("config.toml.bak.{timestamp}");
    let parent = target
        .parent()
        .ok_or_else(|| std::io::Error::other("cannot determine backup directory"))?;
    for suffix in 0..1000_u16 {
        let file_name = if suffix == 0 {
            base.clone()
        } else {
            format!("{base}-{suffix}")
        };
        let backup = parent.join(file_name);
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&backup)
        {
            Ok(mut file) => {
                if let Err(error) = file.write_all(bytes).and_then(|()| file.sync_all()) {
                    let _ = fs::remove_file(&backup);
                    return Err(error);
                }
                return Ok(backup);
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(std::io::Error::other(
        "could not allocate a unique backup filename",
    ))
}

fn write_atomically(target: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = target
        .parent()
        .ok_or_else(|| std::io::Error::other("cannot determine config directory"))?;
    let file_name = target
        .file_name()
        .ok_or_else(|| std::io::Error::other("config path has no file name"))?;
    let mut last_error = None;
    for suffix in 0..100_u16 {
        let temp_name = format!(
            "{}.{}.{}.tmp",
            file_name.to_string_lossy(),
            std::process::id(),
            suffix
        );
        let temp = parent.join(temp_name);
        let mut file = match OpenOptions::new().write(true).create_new(true).open(&temp) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        };
        if let Err(error) = file.write_all(bytes).and_then(|()| file.sync_all()) {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        drop(file);
        if let Err(error) = replace_file(&temp, target) {
            let _ = fs::remove_file(&temp);
            last_error = Some(error);
            break;
        }
        return Ok(());
    }
    Err(last_error.unwrap_or_else(|| std::io::Error::other("could not allocate a temporary file")))
}

#[cfg(windows)]
fn replace_file(source: &Path, destination: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;

    let source: Vec<u16> = source.as_os_str().encode_wide().chain(Some(0)).collect();
    let destination: Vec<u16> = destination
        .as_os_str()
        .encode_wide()
        .chain(Some(0))
        .collect();
    let result = unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if result == 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(windows))]
fn replace_file(source: &Path, destination: &Path) -> std::io::Result<()> {
    fs::rename(source, destination)
}

async fn save_account(
    config: &GatewayConfig,
    auth: &TodayAuth,
    label: String,
    cookie: SessionCookie,
) -> anyhow::Result<()> {
    let jwt = auth.for_account(&label)?.exchange_jwt(&cookie).await?;
    let accounts = AccountPool::open(config, StorageMode::Auto)?;
    accounts.upsert_account(label, cookie, Some(jwt))?;
    println!("Today 账号已保存。");
    Ok(())
}

#[derive(Serialize)]
struct AccountView {
    account_id: String,
    status: AccountStatus,
    active_model_id: Option<String>,
    available_models: Vec<String>,
    usage_progress: f64,
    jwt_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    reset_at: Option<chrono::DateTime<chrono::Utc>>,
    cooldown_until: Option<chrono::DateTime<chrono::Utc>>,
    devices: Vec<String>,
    quota_error: Option<String>,
}

async fn status(
    config: &GatewayConfig,
    refresh_quota: bool,
    json: bool,
) -> anyhow::Result<ExitCode> {
    #[cfg(not(windows))]
    eprintln!(
        "提示：Linux 版凭据以 0600 权限明文 JSON 落盘，未使用 DPAPI 加密。请保护数据目录及备份。"
    );
    let accounts = AccountPool::open(config, StorageMode::Auto)?;
    let devices = DevicePool::open(config, StorageMode::Auto)?;
    let mut errors = std::collections::HashMap::new();
    if refresh_quota {
        for account in accounts.snapshots() {
            if let Err(error) = accounts.refresh_pricing(&account.account_id).await {
                errors.insert(account.account_id, redact_text(&error.to_string()));
            }
        }
    }
    let success = errors.is_empty();
    let public_text = |text: &str| accounts.redact_status_text(text, config.api_key.as_deref());
    let views: Vec<_> = accounts
        .snapshots()
        .into_iter()
        .map(|account| {
            let devices = devices
                .snapshots(&account.account_id)
                .into_iter()
                .map(|device| public_text(&device.device_id))
                .collect();
            AccountView {
                account_id: public_text(&account.account_id),
                status: account.status,
                active_model_id: account.active_model_id.as_deref().map(public_text),
                available_models: account
                    .available_models
                    .iter()
                    .map(|id| public_text(id))
                    .collect(),
                usage_progress: account.usage_progress,
                jwt_expires_at: account.jwt_expires_at,
                reset_at: account.reset_at,
                cooldown_until: account.cooldown_until,
                devices,
                quota_error: errors.remove(&account.account_id),
            }
        })
        .collect();
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({"accounts": views}))?
        );
    } else if views.is_empty() {
        println!("账号池为空。");
    } else {
        for account in views {
            println!(
                "{}  {:?}  {}",
                account.account_id,
                account.status,
                account.active_model_id.as_deref().unwrap_or("无模型记录")
            );
            println!(
                "  JWT 到期 {}，配额进度 {:.1}%，额度重置 {}，冷却结束 {}",
                display_time(account.jwt_expires_at),
                account.usage_progress * 100.0,
                display_time(account.reset_at),
                display_time(account.cooldown_until),
            );
            println!("  设备数 {}", account.devices.len());
            for device in account.devices {
                println!("    {device}");
            }
            if let Some(error) = account.quota_error {
                println!("  刷新额度失败。{error}");
            }
        }
    }
    Ok(if success {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn display_time(time: Option<chrono::DateTime<chrono::Utc>>) -> String {
    time.map(|time| time.to_rfc3339())
        .unwrap_or_else(|| "未知".into())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    if let Ok(mut terminate) =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

async fn serve_gateway(
    mut config: GatewayConfig,
    host: Option<IpAddr>,
    port: Option<u16>,
    api_key: Option<String>,
    data_dir: Option<PathBuf>,
    open_ui: bool,
) -> anyhow::Result<()> {
    if let Some(host) = host {
        config.host = host;
        config
            .config_sources
            .insert("host".into(), ConfigSource::Cli);
    }
    if let Some(port) = port {
        config.port = port;
        config
            .config_sources
            .insert("port".into(), ConfigSource::Cli);
    }
    if let Some(key) = api_key {
        config.api_key = (!key.is_empty()).then_some(key);
        config
            .config_sources
            .insert("api_key".into(), ConfigSource::Cli);
    }
    if let Some(dir) = data_dir {
        config.data_dir = dir;
        config
            .config_sources
            .insert("data_dir".into(), ConfigSource::Cli);
    }
    config.validate()?;
    // Touch the identity layer before the listener opens: its one-line profile summary is
    // logged at startup instead of at the first upstream request, so a bad STEALTH_OS or a
    // stale version is visible now and not three hours into a session.
    let _ = today_codex_gateway::today::stealth::global();
    #[cfg(windows)]
    let instance_lock = match acquire_instance_lock(&config.data_dir)? {
        InstanceAcquisition::Acquired(lock) => lock,
        InstanceAcquisition::AlreadyRunning(info_path) => {
            let ui_url = existing_instance_ui_url(&info_path, &config);
            open_browser(&ui_url);
            return Ok(());
        }
    };
    #[cfg(not(windows))]
    let InstanceAcquisition::Acquired(instance_lock) = acquire_instance_lock(&config.data_dir)?;
    let sessions = SessionManager::open(config.clone(), StorageMode::Auto)?;
    let state = GatewayState::new(config.clone(), sessions);
    let listener = bind_listener(&config).await?;
    let addr = listener.local_addr()?;
    let ui_url = local_ui_url(addr.ip(), addr.port());
    instance_lock.write_info(addr.ip(), addr.port())?;
    println!("Today AI 本地网关已启动：http://{addr}");
    println!("本地管理页：{ui_url}");
    println!("按 Ctrl+C 停止网关并退出。");
    if open_ui {
        let url = ui_url.clone();
        std::thread::spawn(move || open_browser(&url));
    }
    serve_listener(listener, state, shutdown_signal()).await?;
    Ok(())
}

enum InstanceAcquisition {
    Acquired(InstanceLock),
    #[cfg(windows)]
    AlreadyRunning(PathBuf),
}

#[cfg(windows)]
#[derive(Serialize, Deserialize)]
struct InstanceInfo {
    host: IpAddr,
    port: u16,
}

#[cfg(windows)]
struct InstanceLock {
    handle: HANDLE,
    info_path: PathBuf,
}

#[cfg(not(windows))]
struct InstanceLock;

/// The named mutex is only enabled on Windows; other platforms retain their existing bind behavior.
fn acquire_instance_lock(data_dir: &Path) -> anyhow::Result<InstanceAcquisition> {
    #[cfg(windows)]
    {
        fs::create_dir_all(data_dir)?;
        let canonical_dir = fs::canonicalize(data_dir)?;
        let identity = canonical_dir.to_string_lossy().to_lowercase();
        let digest = Sha256::digest(identity.as_bytes());
        let name = format!("Local\\TodayCodexGateway-{}", hex::encode(digest));
        let wide_name: Vec<u16> = name.encode_utf16().chain(std::iter::once(0)).collect();
        // The kernel object exists while any process holds a handle and is removed automatically
        // after crashes. The sidecar below stores only the running listener address.
        let handle = unsafe { CreateMutexW(std::ptr::null(), 0, wide_name.as_ptr()) };
        if handle.is_null() {
            return Err(std::io::Error::last_os_error().into());
        }
        let already_exists = unsafe { GetLastError() } == ERROR_ALREADY_EXISTS;
        let info_path = canonical_dir.join("today-gw-instance.json");
        if already_exists {
            unsafe { CloseHandle(handle) };
            return Ok(InstanceAcquisition::AlreadyRunning(info_path));
        }

        let lock = InstanceLock { handle, info_path };
        match fs::remove_file(&lock.info_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        Ok(InstanceAcquisition::Acquired(lock))
    }
    #[cfg(not(windows))]
    {
        let _ = data_dir;
        Ok(InstanceAcquisition::Acquired(InstanceLock))
    }
}

impl InstanceLock {
    fn write_info(&self, host: IpAddr, port: u16) -> std::io::Result<()> {
        #[cfg(windows)]
        {
            let bytes =
                serde_json::to_vec(&InstanceInfo { host, port }).map_err(std::io::Error::other)?;
            let temp_path = self
                .info_path
                .with_extension(format!("json.{}.tmp", std::process::id()));
            match fs::remove_file(&temp_path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
            fs::write(&temp_path, bytes)?;
            match fs::remove_file(&self.info_path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    let _ = fs::remove_file(&temp_path);
                    return Err(error);
                }
            }
            if let Err(error) = fs::rename(&temp_path, &self.info_path) {
                let _ = fs::remove_file(&temp_path);
                return Err(error);
            }
        }
        #[cfg(not(windows))]
        {
            let _ = (host, port);
        }
        Ok(())
    }
}

impl Drop for InstanceLock {
    fn drop(&mut self) {
        #[cfg(windows)]
        {
            let _ = fs::remove_file(&self.info_path);
            unsafe { CloseHandle(self.handle) };
        }
    }
}

#[cfg(windows)]
fn existing_instance_ui_url(info_path: &Path, config: &GatewayConfig) -> String {
    fs::read_to_string(info_path)
        .ok()
        .and_then(|contents| serde_json::from_str::<InstanceInfo>(&contents).ok())
        .filter(|info| info.port != 0)
        .map(|info| local_ui_url(info.host, info.port))
        .unwrap_or_else(|| local_ui_url(config.host, config.port))
}

fn local_ui_url(host: IpAddr, port: u16) -> String {
    let local_host = if host.is_unspecified() {
        match host {
            IpAddr::V4(_) => IpAddr::from([127, 0, 0, 1]),
            IpAddr::V6(_) => IpAddr::from(std::net::Ipv6Addr::LOCALHOST),
        }
    } else {
        host
    };
    format!("http://{}:{port}/ui", display_host(local_host))
}

fn open_browser(url: &str) {
    if !url.starts_with("http://") {
        return;
    }
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("rundll32")
            .args(["url.dll,FileProtocolHandler", url])
            .spawn();
    }
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(url).spawn();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = std::process::Command::new("xdg-open").arg(url).spawn();
    }
}

fn pause_on_double_click_error() {
    if io::stdin().is_terminal() {
        eprint!("按回车键退出…");
        let _ = io::stderr().flush();
        let mut line = String::new();
        let _ = io::stdin().read_line(&mut line);
    }
}

#[cfg(test)]
mod codex_init_tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn prepared_config_updates_provider_and_keeps_comments_and_other_settings() {
        let original = "# Keep this comment\r\n[model_providers]\r\n\r\n[model_providers.today]\r\nname = 'Old Name' # provider label\r\nbase_url = \"http://old.example/v1\"\r\nwire_api = \"chat\"\r\nrequires_openai_auth = true\r\nenv_key = \"super-secret-token-value\"\r\n\r\n[other]\r\nmodel = \"keep-me\"\r\n";
        let config = GatewayConfig {
            api_key: Some("this-secret-must-never-be-printed".into()),
            ..GatewayConfig::default()
        };
        let (updated, changes) = prepare_codex_config(original, &config).unwrap();

        assert!(updated.contains("# Keep this comment"));
        assert!(updated.contains("# provider label"));
        assert!(updated.contains("[other]\nmodel = \"keep-me\""));
        assert!(updated.contains("Today AI Local Gateway\" # provider label"));
        assert!(updated.contains("env_key = \"TODAY_GW_API_KEY\""));
        assert!(!updated.contains("this-secret-must-never-be-printed"));
        assert!(!updated.contains("super-secret-token-value"));
        assert!(changes.iter().all(|change| {
            change
                .new_value
                .as_deref()
                .is_none_or(|value| !value.contains("secret"))
        }));
    }

    #[test]
    fn no_auth_removes_env_key_and_identical_config_has_no_diff() {
        let no_auth = GatewayConfig::default();
        let original = r#"
[model_providers.today]
name = "Today AI Local Gateway"
base_url = "http://127.0.0.1:8787/v1"
wire_api = "responses"
requires_openai_auth = false
env_key = "TODAY_GW_API_KEY"
"#;
        let (updated, changes) = prepare_codex_config(original, &no_auth).unwrap();
        assert!(changes.iter().any(|change| change.key == "env_key"));
        assert!(!updated.contains("env_key"));

        let (same, changes) = prepare_codex_config(&updated, &no_auth).unwrap();
        assert!(changes.is_empty());
        assert_eq!(same, updated);
    }

    #[test]
    fn atomic_write_replaces_existing_config_without_a_partial_file() {
        let dir = TempDir::new().unwrap();
        let target = dir.path().join("config.toml");
        fs::write(&target, "old = true\n").unwrap();
        write_atomically(&target, b"new = true\n").unwrap();
        assert_eq!(fs::read_to_string(target).unwrap(), "new = true\n");
    }
}

#[cfg(all(test, windows))]
mod instance_lock_tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn named_mutex_tracks_owner_and_stale_metadata_is_replaced() {
        let dir = TempDir::new().unwrap();
        let info_path = dir.path().join("today-gw-instance.json");
        fs::write(&info_path, "stale metadata").unwrap();

        let InstanceAcquisition::Acquired(lock) = acquire_instance_lock(dir.path()).unwrap() else {
            panic!("the first process should own the lock");
        };
        assert!(!info_path.exists());
        assert!(matches!(
            acquire_instance_lock(dir.path()).unwrap(),
            InstanceAcquisition::AlreadyRunning(_)
        ));

        lock.write_info(IpAddr::from([127, 0, 0, 1]), 9876).unwrap();
        assert_eq!(
            existing_instance_ui_url(
                &info_path,
                &GatewayConfig {
                    port: 8787,
                    ..GatewayConfig::default()
                }
            ),
            "http://127.0.0.1:9876/ui"
        );

        drop(lock);
        assert!(!info_path.exists());
        assert!(matches!(
            acquire_instance_lock(dir.path()).unwrap(),
            InstanceAcquisition::Acquired(_)
        ));
    }
}

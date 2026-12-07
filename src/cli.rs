use std::{
    io::{self, IsTerminal, Write},
    net::IpAddr,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use clap::{Parser, Subcommand, error::ErrorKind};
use serde::Serialize;
use today_codex_gateway::{
    config::GatewayConfig,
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
    let config = GatewayConfig::from_env()?;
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
    }
    if let Some(port) = port {
        config.port = port;
    }
    if let Some(key) = api_key {
        config.api_key = (!key.is_empty()).then_some(key);
    }
    if let Some(dir) = data_dir {
        config.data_dir = dir;
    }
    config.validate()?;
    let sessions = SessionManager::open(config.clone(), StorageMode::Auto)?;
    let state = GatewayState::new(config.clone(), sessions);
    let listener = bind_listener(&config).await?;
    let addr = listener.local_addr()?;
    let ui_url = format!("http://{}:{}/ui", display_host(addr.ip()), addr.port());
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

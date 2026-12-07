mod cli;

use std::process::ExitCode;

use today_codex_gateway::{init_crypto_provider, security::redact::init_logging};

#[tokio::main]
async fn main() -> ExitCode {
    init_crypto_provider();
    let level = std::env::var("TODAY_GW_LOG_LEVEL")
        .or_else(|_| std::env::var("TODAY_LOG_LEVEL"))
        .unwrap_or_else(|_| "info".into());
    init_logging(&level);
    cli::run().await
}

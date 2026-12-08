#[allow(dead_code)]
#[path = "common/mock_today_server.rs"]
mod mock_today_server;

use std::{
    env, fs,
    net::TcpListener,
    process::{Child, Command, Stdio},
    time::Duration,
};

use mock_today_server::{Faults, MockToday, Scenario};
use tempfile::TempDir;
use today_codex_gateway::{
    security::secret_store::StorageMode, today::session_actor::SessionManager,
};

#[tokio::test]
async fn real_codex_cli_completes_a_local_responses_round_trip() {
    let Ok(codex) = env::var("TODAY_GW_CODEX_BIN") else {
        eprintln!("skipping real Codex CLI E2E; set TODAY_GW_CODEX_BIN to opt in");
        return;
    };

    let temp = TempDir::new().expect("temporary E2E directory");
    let workspace = temp.path().join("workspace");
    let codex_home = temp.path().join("codex-home");
    let data_dir = temp.path().join("today-data");
    fs::create_dir_all(&workspace).expect("temporary Codex workspace");
    fs::create_dir_all(&codex_home).expect("temporary CODEX_HOME");
    let mock = MockToday::start(Faults {
        scenario: Scenario::Simple,
        ..Faults::default()
    })
    .await;
    let config = mock.config(&data_dir);
    let manager = SessionManager::open(config, StorageMode::Plain)
        .expect("seed account pool for the real binary");
    MockToday::add_account(&manager, "codex-cli-e2e", 3_600);
    drop(manager);

    let gateway_port = reserve_port();
    let gateway_base = format!("http://127.0.0.1:{gateway_port}");
    let upstream_base = format!("http://{}", mock.address());
    let config_path = codex_home.join("config.toml");
    fs::write(
        &config_path,
        format!(
            "model_provider = \"today_local\"\nmodel = \"glm-5.3\"\n\
             [model_providers.today_local]\nname = \"Local Today gateway E2E\"\n\
             base_url = \"{gateway_base}/v1\"\nwire_api = \"responses\"\n\
             requires_openai_auth = false\n"
        ),
    )
    .expect("temporary Codex provider config");

    let _gateway = GatewayProcess(
        Command::new(env!("CARGO_BIN_EXE_today-gw"))
            .args([
                "serve",
                "--host",
                "127.0.0.1",
                "--port",
                &gateway_port.to_string(),
                "--data-dir",
            ])
            .arg(&data_dir)
            .env("TODAY_GW_AUTH_BASE_URL", &upstream_base)
            .env("TODAY_GW_API_BASE_URL", &upstream_base)
            .env(
                "TODAY_GW_WS_BASE_URL",
                upstream_base.replacen("http://", "ws://", 1),
            )
            .env("TODAY_GW_MSG_API_VERSION", "v1")
            .env("TODAY_GW_LOG_LEVEL", "warn")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("launch compiled today-gw binary"),
    );

    wait_for_gateway(&gateway_base).await;
    let child = tokio::process::Command::new(&codex)
        .args([
            "exec",
            "--ephemeral",
            "--json",
            "--sandbox",
            "read-only",
            "--cd",
        ])
        .arg(&workspace)
        .args(["--model", "glm-5.3", "--skip-git-repo-check"])
        .arg("Reply with exactly Done.")
        .env("CODEX_HOME", &codex_home)
        .env_remove("OPENAI_API_KEY")
        .env_remove("OPENAI_BASE_URL")
        .env_remove("CODEX_API_KEY")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("launch real Codex CLI with isolated configuration");
    let output = tokio::time::timeout(Duration::from_secs(180), child.wait_with_output())
        .await
        .expect("real Codex CLI timed out")
        .expect("collect Codex CLI output");
    assert!(
        output.status.success(),
        "Codex CLI failed (stdout: {}, stderr: {})",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let audit = mock.audit();
    assert!(
        !audit.requests.is_empty(),
        "Codex should start an upstream turn"
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("Done."),
        "Codex did not receive the mock response: {}",
        String::from_utf8_lossy(&output.stdout)
    );
}

struct GatewayProcess(Child);

impl Drop for GatewayProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn reserve_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("reserve a local gateway port")
        .local_addr()
        .expect("read the reserved port")
        .port()
}

async fn wait_for_gateway(base: &str) {
    let client = reqwest::Client::new();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if client
                .get(format!("{base}/health/ready"))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("compiled gateway did not become ready");
}

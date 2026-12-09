use std::process::Command;

fn status_command(dir: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_today-gw"));
    for (name, _) in std::env::vars_os() {
        let upper = name.to_string_lossy().to_ascii_uppercase();
        if upper.starts_with("TODAY_") {
            command.env_remove(name);
        }
    }
    command
        .env("TODAY_GW_DATA_DIR", dir)
        .env("TODAY_GW_AUTH_BASE_URL", "http://127.0.0.1:1")
        .env("TODAY_GW_API_BASE_URL", "http://127.0.0.1:1")
        .env("TODAY_GW_WS_BASE_URL", "ws://127.0.0.1:1")
        .args(["status", "--json"]);
    command
}

#[test]
fn status_json_remains_parseable_with_platform_storage_notice() {
    let dir = tempfile::tempdir().unwrap();
    let output = status_command(dir.path()).output().unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["accounts"], serde_json::json!([]));
    #[cfg(not(windows))]
    {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("0600") && stderr.contains("明文 JSON") && stderr.contains("DPAPI")
        );
    }
}

#[test]
fn corrupt_credentials_produce_actionable_cli_error_without_overwriting_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("accounts.json");
    let corrupt = "{private-credential";
    std::fs::write(&path, corrupt).unwrap();
    let output = status_command(dir.path()).output().unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("accounts.json") && stderr.contains("备份") && stderr.contains("重新登录")
    );
    assert!(!stderr.contains("private-credential"));
    assert_eq!(std::fs::read_to_string(path).unwrap(), corrupt);
}

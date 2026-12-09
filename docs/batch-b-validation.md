# Batch B validation

Baseline: `v1.1.1` (`e0fd613`). Rust 1.100.0 alignment was already completed in batch A.

## WebSocket prerequisite

On 2026-12-09, an idle authenticated connection to the real Today upstream completed
`device.hello` and three sequential RFC 6455 Ping and application heartbeat probes.
Matching Pong replies arrived in 41, 35 and 58 ms; all three `device.heartbeat`
probes received a heartbeat acknowledgement within five seconds. Probes were
separated by ten seconds of idle time. No conversation, prompt or tool call was sent.
Credentials and existing device IDs stayed in memory; no local account or device
store was modified and no protocol payloads were recorded.

Based on these observations, the writer sends Ping alongside each application
heartbeat. Every received frame resets the read deadline to
`max(3 * HEARTBEAT_INTERVAL_MS + WS_CONNECT_TIMEOUT_MS, 90000)` milliseconds.
Expiry ends the connection through the existing recovery path. The mock regression
uses real sockets and the production 90-second floor to compare an idle Pong peer
with a peer that stops reading after hello. This sample confirms the tested upstream
endpoint; deployments using a different proxy should verify that it forwards Pong.

## Dependency policy

`cargo-deny` 0.22.3 denies vulnerability advisories by default. The older
`vulnerability = "deny"` and `unmaintained = "warn"` settings are no longer valid.
Only the known chrono maintenance notice RUSTSEC-2026-0543 is temporarily exempted,
pending batch C's migration. Yanked releases and duplicate dependency versions are
warnings, as specified by the plan. License checks include the workspace's
GPL-3.0-only license and compatible dependency licenses. The release metadata gate
continues to enforce GPL-3.0-only for workspace members.

## HTTP and local storage contracts

`/health`, `/v1/*` and `/ui/*` require a trusted Host. With an API key configured,
anonymous health responses contain exactly `status`, `live`, `ready` and
`active_sessions`; either valid Bearer or x-api-key credentials enable full details.
Local loopback without an API key retains full details. The live/ready probe routes
retain their previous behavior.

Recording configuration is read once per process; no repository test changes its
environment at runtime. Linux status emits its plaintext credential notice to
stderr so JSON stdout remains machine-readable. Invalid credential documents are
left intact and errors include the redacted path and recovery instructions.

## Dependency checks

Install the CI-pinned auditor with `cargo install cargo-deny --version 0.22.3 --locked`,
then run `cargo deny --locked check`. Dependabot checks Cargo dependencies and GitHub
Actions weekly. Vulnerability alerts are enabled in the GitHub repository settings.

## Local validation

- `cargo fmt --all -- --check`: passed.
- `cargo clippy --locked --all-targets -- -D warnings`: passed.
- `cargo test --locked`: 227 tests passed on Windows, including the 90-second idle
  connection regression and CLI storage tests. The opt-in real Codex CLI test
  returns early when its executable environment variable is unset.
- `cargo deny --locked check` (0.22.3): advisories, bans, licenses and sources passed;
  duplicate-version and yanked serde-family warnings remain visible.
- Dependabot alerts: enabled and confirmed through the repository API.

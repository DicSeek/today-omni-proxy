# Configuration

The gateway reads `config.toml` from its data directory. The default data directory is
`%LOCALAPPDATA%\today-codex-gateway` on Windows and the platform's local application data
directory on other systems. Set `TODAY_GW_DATA_DIR` or pass `today-gw serve --data-dir <path>` to
choose a different directory; the explicit `--data-dir` also selects the location of
`config.toml`.

For each setting, values are selected in this order:

1. An explicit `serve` command line option.
2. A `TODAY_GW_*` environment variable.
3. The matching legacy `TODAY_*` environment variable. The gateway logs a deprecation notice.
4. The value in `config.toml`.
5. The built-in default.

`API_KEY` is intentionally accepted only through the command line or environment. Keep proxy
credentials and other sensitive values in environment variables where possible.

Example `config.toml`:

```toml
host = "127.0.0.1"
port = 8787
upstream_rpm = 60
upstream_qps = 2
upstream_tpm = 2000000
upstream_max_concurrent = 4
default_model = "glm-5.3"
fallback_unknown_model = false

[model_aliases]
"gpt-5-codex" = "glm-5.3"
"gpt-5.3-codex" = "glm-5.3"
"claude-sonnet-4-5" = "glm-5.3"
```

Configured aliases are matched without regard to letter case, then resolved against the models
reported by the local account pool. `default_model` is used when a request omits its model. Set
`fallback_unknown_model = true` to route an unrecognized model name to that default. Model names
and aliases can also be set with `TODAY_GW_DEFAULT_MODEL`, `TODAY_GW_FALLBACK_UNKNOWN_MODEL`, and
`TODAY_GW_MODEL_ALIASES` (the last accepts a JSON object).

The admin UI can report each effective setting's source (`default`, `file`, `env`, `env_legacy`, or
`cli`) without exposing secret values.

## Device and rebuild limits

| Environment suffix | TOML key | Default | Meaning |
| --- | --- | --- | --- |
| `DEVICE_ACQUIRE_WAIT_MS` | `device_acquire_wait_ms` | `30000` | Maximum milliseconds to wait for an available device slot. |
| `REBUILD_HOT_TAIL_BYTES` | `rebuild_hot_tail_bytes` | `24576` | Byte budget retained during context rebuild; must be greater than zero. |
| `REBUILD_MAX_IMAGES` | `rebuild_max_images` | `2` | Number of recent images retained during rebuild; range 1–10. |

`TOOL_RESULT_MAX_BYTES` controls the per-result truncation budget and must be greater than zero.

## Stealth layer

The stealth layer is configured only through `STEALTH_*` environment variables: it is read once,
on first use, and it is deliberately not part of `config.toml`, the `TODAY_GW_*` mapping, or the
admin UI's setting sources. Restart the process to change it. See
[stealth-layer-design.md](stealth-layer-design.md) for the invariants it maintains and §15 for what
is actually implemented.

| Variable | Default | Meaning |
| --- | --- | --- |
| `STEALTH_ENABLED` | `1` | Master switch. `0` restores the pre-stealth identity surface: one process-wide user agent, one device name shape, and the original admission jitter. |
| `STEALTH_OS` | host | `windows`, `macos`, or `linux`. A value that differs from the host OS is only coherent if the egress address matches it. |
| `STEALTH_LOCALE` | `zh-CN` | Drives `accept-language`. |
| `STEALTH_TZ` | `Asia/Shanghai` | Drives `x-timezone`. Keep it consistent with `STEALTH_LOCALE` and the egress region. |
| `STEALTH_SEED` | `0` | Identity-space seed. Changing it replaces every derived device identity. |
| `STEALTH_UA` | empty | Pins the user agent, overriding the derived one. |
| `STEALTH_PACE` | `normal` | `off`, `normal`, or `paranoid`. Controls the spacing between message-shaped requests. `off` also stops the derived jitter entirely. |
| `STEALTH_STICKY_MIN` | `30` | Minutes during which a degraded identity is kept instead of being replaced. |
| `STEALTH_SENTINEL` | `1` | Posture tracking. `0` keeps the circuit breaker but stops consulting the sentinel. |
| `STEALTH_WIRE` | `1` | TLS fingerprint profile. `0` falls back to the default `reqwest`/rustls stack. |
| `STEALTH_TLS13_ONLY` | `0` | Restricts the fingerprint profile to TLS 1.3. |
| `STEALTH_ALPN` | `http/1.1` | ALPN list. This build has no HTTP/2 stack, so `h2` is filtered out rather than advertised. |

`STEALTH_ENABLED=0` is the whole-layer rollback: it restores the pre-stealth user agent, device
naming, and admission jitter, and it forces `STEALTH_WIRE`, `STEALTH_SENTINEL` and the rhythm
sampling off — a partially stealthed surface would be more conspicuous than either endpoint, so the
master switch wins over the individual ones. While `STEALTH_ENABLED=1`, the three sub-switches are
independent, and any one of them can be turned off without disturbing the others.

The gateway logs one summary line at startup (`stealth profile os=… version=… locale=… tz=…
fingerprint=… tls=… rhythm=… enabled=…`) so a running process can be identified from its logs
alone.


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

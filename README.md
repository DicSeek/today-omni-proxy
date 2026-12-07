# Today Omni Proxy (`today-codex-gateway`)

`today-omni-proxy` 是一个基于 Rust 2024 的全能 **Today AI 本地反代 / Today2API 网关**，通过 Today AI 国服原生设备工具通道（Device Tool RPC），为 **Codex CLI** 和各类 OpenAI 兼容客户端原生提供多轮、并行工具调用能力。

- `/v1/responses` 支持 SSE、非流式 JSON、思考摘要、并行函数调用和 `apply_patch` 等自由格式工具。多行工具输入按原文传递。
- `/v1/chat/completions` 支持流式和非流式工具调用，并通过 `reasoning_content` 返回思考内容。
- `/v1/models` 汇总内置模型别名、完整 `model.*` ID 和账号池已记录的可用模型。`/health`、`/health/live`、`/health/ready` 分别提供综合状态、进程存活探针与就绪状态（含活跃账号与设备槽位检查）。
- `/ui` 提供零外部依赖的极简中文 Web 管理页（支持账号登录/导入/删除、额度刷新、`probe-tools` 端到端探针自检（默认 30 秒超时，取决于上游响应）与 Codex 配置一键复制），双击 `today-gw.exe` 可直接启动网关并自动打开管理页。
- 多轮调用在同一个 Today 会话内复用 WebSocket。网关支持流中补帧、挂起断线重建、多账号调度、JWT 后台预刷新以及 SSE 15 秒低频注释心跳（仅用于传输保活，是否重置特定客户端空闲超时以实测为准）。

项目以 **GNU General Public License v3.0 only**（`GPL-3.0-only`）发布，完整条款见 [LICENSE](LICENSE)。

## 编译与发布

安装支持 Rust Edition 2024 的 Rust 工具链，在工程目录运行：

```powershell
cargo build --release
.\target\release\today-gw.exe --help
```

Windows 发布产物位于 `target\release\today-gw.exe`。将可执行文件所在目录加入 `PATH` 后可直接运行下文的 `today-gw` 命令。本地 Cargo 缓存完整时可使用 `cargo build --release --offline --locked`。

## 注册、查询与启动

先选择一种登录方式，网关会将 Today 会话凭据交换成 JWT，保存到本地账号池。使用不同的 `--label` 可添加多个账号，同名导入会更新该账号。默认标签为 `default`。

```powershell
# 交互输入手机号并收取短信验证码
today-gw login --label work
# 指定手机号后收取验证码，也可以用 --code 提交已收到的验证码
today-gw login --phone '<手机号>' --label work
today-gw login --phone '<手机号>' --code '<验证码>' --label work

# 在提示后粘贴完整 Cookie 或裸 session_token
today-gw cookie --label work
# 也支持通过 --cookie 传入，本地命令历史可能保存参数
today-gw cookie --cookie '<Cookie 或 session_token>' --label work

# Windows 上以当前用户只读导入 Today CN 桌面客户端凭据
today-gw import-desktop --label work
today-gw import-desktop --app-data-dir "$env:APPDATA\Today CN" --label work
```

Windows 下凭据通过当前用户 DPAPI 加密保存。默认目录为 `%LOCALAPPDATA%\today-codex-gateway`。要为多个命令指定同一个目录，可在 PowerShell 会话中设置 `$env:TODAY_GW_DATA_DIR`。

```powershell
# 查看缓存状态，或联网刷新额度和模型目录
today-gw status
today-gw status --refresh-quota --json

# 验证原生设备工具注册、WebSocket、回调和最终回复
today-gw probe-tools --account work --model glm-5.3 --timeout-sec 10 --json

# 通过环境变量向网关和同一 PowerShell 环境下启动的 Codex 提供本地 API Key
$env:TODAY_GW_API_KEY = '<自选的本地网关密钥>'
today-gw serve

# 或者直接双击 today-gw.exe（无参数启动）：自动监听 127.0.0.1:8787 并打开 http://127.0.0.1:8787/ui 管理页
# 命令行下也可显式打开管理页：
today-gw serve --open-ui

# 显式指定监听地址、端口和数据目录的写法
today-gw serve --host 127.0.0.1 --port 8787 --data-dir '<数据目录>'
```

`serve` 也接受 `--api-key`。启用鉴权后，`/v1/*` 接受 `Authorization: Bearer <key>` 或 `x-api-key: <key>`。**安全约束**：当绑定非回环地址（非 `127.0.0.1` / `localhost` / `::1`）时必须配置 `API_KEY`，否则拒绝启动；`/v1/*` 与 `/ui/*` 均启用 Host 白名单守卫防 DNS rebinding。`/health`、`/health/live`、`/health/ready` 可直接查询。按 `Ctrl+C` 停机时，网关关闭活跃会话、停止 JWT 预刷新并释放设备槽位。

账号池持久化（`accounts.json`）已支持跨进程文件锁合并与约 2 秒周期的自动热加载，通过 CLI 或管理页增删账号无需重启 `serve` 即可生效。

## OpenAI / Codex API 能力支持矩阵

| 能力 / 字段 | 支持状态 | 说明与边界 |
| :--- | :--- | :--- |
| `POST /v1/responses`（流式 SSE / 非流式） | 已支持 | 完整序列号状态机、`reasoning` 摘要、原生多轮工具循环、并行工具合批、`custom`（`apply_patch`）、断线重建 |
| `POST /v1/chat/completions`（流式 / 非流式） | 已支持 | 归一化到同一 `TodaySessionActor` 引擎，支持工具调用与 `reasoning_content` |
| `GET /v1/models` | 已支持 | 汇总内置别名与账号池已探测模型 |
| `GET /health` / `/health/live` / `/health/ready` | 已支持 | `/health/live` 恒返回 200；`/health/ready` 仅在存在 Active 账号且有可用/可抢占槽位时返回 200（否则 503） |
| SSE 15s 注释心跳（`: keepalive`） | 已支持 | 仅用于传输保活，是否重置特定客户端空闲超时以实测为准 |
| `ENABLE_DSML_FALLBACK` / `ENABLE_AUTO_PUMP` | 默认关闭 | 可按需开启；开启 DSML fallback 时，模型回复中的示例代码块可能被误解析为工具调用 |
| `parallel_tool_calls=false` | 忽略（上游不可控） | 上游协议由云端自主决定是否并行下发工具，网关无法强制关闭并行 |
| `max_output_tokens` / `stream_options.include_usage` | 忽略（上游不支持） | 上游消息协议未暴露对应透传参数 |
| 多模态输入（图片 / 音频等） | 不支持 | 当前仅支持文本内容与工具调用/结果 |
| `POST /v1/responses/compact` | 未实现 | Codex 自定义 provider 默认走本地上下文压缩，当前按需观察暂未实现 |

## 接入 Codex

在 `~/.codex/config.toml` 中添加供应商配置。设置 `env_key` 时，在启动 Codex 的终端中将 `TODAY_GW_API_KEY` 设为网关使用的同一密钥。网关未启用鉴权时，省略 `env_key`。

```toml
[model_providers.today]
name = "Today AI Local Gateway"
base_url = "http://127.0.0.1:8787/v1"
wire_api = "responses"
requires_openai_auth = false
env_key = "TODAY_GW_API_KEY"
```

启动网关后，在另一个终端运行：

```powershell
codex -c model_provider=today -c model=deepseek-v4.1-flash
```

内置别名还包括 `minimax-m31-flash` 和 `glm-5.3`。Chat Completions 客户端可使用同一个 `/v1` 基地址。

## 环境变量速查

下表以 `TODAY_GW_` 为前缀。也接受相同后缀的 `TODAY_` 变量。两者同时设置时优先读取 `TODAY_GW_`。`serve` 的显式参数覆盖对应环境值。

| 后缀 | 默认值 | 用途 |
| --- | --- | --- |
| `HOST` / `PORT` | `127.0.0.1` / `8787` | HTTP 监听地址和端口 |
| `API_KEY` | 空 | `/v1/*` 本地鉴权密钥 |
| `DATA_DIR` | 系统本地数据目录下的 `today-codex-gateway` | 账号和设备数据目录 |
| `AUTH_BASE_URL` / `API_BASE_URL` / `WS_BASE_URL` | `https://auth.todayai.cn` / `https://api.todayai.cn` / `wss://api.todayai.cn` | Today 上游端点 |
| `APP_VERSION` | `2.0.0` | 上游客户端版本头 |
| `MSG_API_VERSION` / `RESULT_DATA_MODE` | `v1` / `string` | 上游消息接口 (`v1`、`v3`) 和工具结果格式 (`string`、`object`) |
| `COALESCE_WINDOW_MS` / `COALESCE_MAX_MS` | `120` / `350` | 并行调用合批窗口和上限 |
| `HEARTBEAT_INTERVAL_MS` / `PROGRESS_INTERVAL_MS` | `30000` / `20000` | WebSocket 心跳和挂起工具进度间隔 |
| `SESSION_IDLE_TTL_MS` / `TURN_TIMEOUT_MS` / `WS_CONNECT_TIMEOUT_MS` | `1800000` / `300000` / `15000` | 会话空闲、单轮和建连超时 |
| `ATTACHMENT_THRESHOLD_BYTES` / `TOOL_RESULT_MAX_BYTES` | `65536` / `122880` | 上游上下文附件阈值和单条工具结果裁剪上限 |
| `MAX_DEVICES_PER_ACCOUNT` | `3` | 每个账号的设备槽位上限 |
| `ALLOW_CLOUD_WEB_SEARCH` | `false` | 允许上游云端搜索 |
| `ENABLE_AUTO_PUMP` / `ENABLE_DSML_FALLBACK` | `false` / `false` | 半截回复自动续推和 DSML 工具调用兜底 |
| `LOG_LEVEL` | `info` | 网关日志级别 |

`status` 读取持久化的账号和注册设备记录。运行中的会话和设备占用可通过 `/health` 查看。两个推理端点的单个 JSON 请求体上限为 16 MiB。

## 恢复与故障排查

| 现象 | 含义和检查方法 |
| --- | --- |
| `x-today-recovery: rebuilt` | 工具调用挂起期间连接丢失。网关重建了上游会话，并用已有上下文和本轮工具结果继续任务。 |
| `x-today-recovery: l1_backfill` | 流中断线后，网关重新连接并通过消息历史补齐漏帧。非流式响应可在结束时写入恢复头。SSE 响应头发出后发生的恢复会继续投递 SSE 事件，响应头已固定。 |
| `401 invalid_api_key` | 核对 Codex 配置的 `env_key`、客户端进程的环境变量和网关密钥。 |
| `auth_expired` 或账号不可用 | 用原标签重新登录或导入 Cookie，然后查看 `status --refresh-quota`。`accounts.json` 支持跨进程文件锁合并，网关运行时重新导入的账号会自动热加载生效。 |
| 配额不足或冷却 | 用 `status --refresh-quota --json` 检查额度进度、重置时间与账号状态。 |
| 工具无回调或超时 | 运行 `probe-tools --account <标签> --model <模型> --timeout-sec 10 --json`，按报告中的失败阶段检查 JWT、设备注册、WebSocket 或工具结果回传。 |
| 流式请求失败 | 检查 Responses 的 `response.failed` 或 Chat SSE 中的 `error`。`/health` 可确认网关及账号池状态。 |

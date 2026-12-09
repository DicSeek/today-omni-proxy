# Today Omni Proxy (`today-codex-gateway`)

`today-omni-proxy` 是一个基于 Rust 2024 的 **Today AI 本地协议网关**，通过 Today AI 国服原生设备工具通道（Device Tool RPC），为 **Codex CLI** 和各类 OpenAI 兼容客户端提供多轮、并行工具调用能力。

> **使用范围与合规说明：**本项目仅用于个人学习、本地协议互操作研究与个人开发者自用。请仅使用本人合法持有的 Today AI 账号，并遵守 Today AI 用户协议与服务条款。禁止将本工具用于对外中转站、公益站、商业转售或规避平台限流、风控。本项目不提供账号，也不内置绕过人机验证或伪造浏览器指纹的逻辑。

- `/v1/responses` 支持 SSE、非流式 JSON、思考摘要、并行函数调用和 `apply_patch` 等自由格式工具。多行工具输入按原文传递。
- `/v1/chat/completions` 支持流式和非流式工具调用，并通过 `reasoning_content` 返回思考内容。
- `/v1/models` 汇总内置模型别名、完整 `model.*` ID 和账号池已记录的可用模型。`/health`、`/health/live`、`/health/ready` 分别提供综合状态、进程存活探针与就绪状态（含活跃账号与设备槽位检查）。
- `/ui` 提供零外部依赖的中文管理页，支持账号管理、手动 `probe-tools` 自检、请求与预算观测、只读配置来源查看和脱敏诊断 JSON 导出；`today-gw init-codex` 可在终端预览、备份并确认更新 Codex 配置。
- 多轮调用在同一个 Today 会话内复用 WebSocket。网关支持流中补帧、挂起断线重建、按标签管理本地个人/工作账号、JWT 后台预刷新，以及本地 RPM/QPS/TPM 速率预算与熔断以保护上游稳定性。上游返回 429/403 等限制后不会自动切换账号重发。SSE 15 秒低频注释心跳仅用于传输保活，是否重置特定客户端空闲超时以实测为准。

项目以 **GNU General Public License v3.0 only**（`GPL-3.0-only`）发布，完整条款见 [LICENSE](LICENSE)。

## 编译与发布

安装仓库锁定的 Rust 1.100.0 工具链，在工程目录运行：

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

Linux 版凭据以 `0600` 权限明文 JSON 落盘，未使用 DPAPI 加密；请保护数据目录及备份。Windows 下凭据通过当前用户 DPAPI 加密保存。默认目录为 `%LOCALAPPDATA%\today-codex-gateway`。要为多个命令指定同一个目录，可在 PowerShell 会话中设置 `$env:TODAY_GW_DATA_DIR`。

```powershell
# 查看缓存状态，或联网刷新额度和模型目录
today-gw status
today-gw status --refresh-quota --json

# 交互式预览、备份并确认写入 Codex 的 Today provider 配置
today-gw init-codex

# 验证原生设备工具注册、WebSocket、回调和最终回复（默认超时 35 秒）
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

`serve` 也接受 `--api-key`。启用鉴权后，`/v1/*` 接受 `Authorization: Bearer <key>` 或 `x-api-key: <key>`。**安全约束**：当绑定非回环地址（非 `127.0.0.1` / `localhost` / `::1`）时必须配置 `API_KEY`，否则拒绝启动；`/v1/*`、`/ui/*` 与 `/health` 均启用 Host 白名单守卫防 DNS rebinding，缺少 Host 或非授权 Host 返回 403。配置 API Key 后，未鉴权的 `/health` 仅返回基础状态字段，有效 Key 才返回账号明细。`/health/live`、`/health/ready` 可直接查询。按 `Ctrl+C` 停机时，网关关闭活跃会话、停止 JWT 预刷新并释放设备槽位。

账号池持久化（`accounts.json`）已支持跨进程文件锁合并与约 2 秒周期的自动热加载，通过 CLI 或管理页增删账号无需重启 `serve` 即可生效。

## OpenAI / Codex API 能力支持矩阵

| 能力 / 字段 | 支持状态 | 说明与边界 |
| :--- | :--- | :--- |
| `POST /v1/responses`（流式 SSE / 非流式） | 已支持 | 连续 `sequence_number`、`reasoning` 摘要、多轮与并行工具调用、`custom`（`apply_patch`）、断线重建；支持 `function_call_output` 文本与图片内容块 |
| `tool_choice`（含 `allowed_tools`） | 已支持 | `auto` / `none` / `required` / 指定工具 / `allowed_tools` 按工具类型、命名空间和名称筛选；Codex `namespace` 容器会展开并保留在工具调用项中 |
| MCP 工具 | 不支持 | 请求包含 `type: "mcp"` 时在上游执行前返回 HTTP 400；Today 网关没有 MCP 客户端执行器 |
| Responses 历史项（`reasoning` / `refusal` / `compaction` / `tool_search_*` / `web_search_call` / `agent_message` / `local_shell_*`） | 已兼容 | assistant `refusal` 与 `agent_message`（含 `author`/`recipient` 与图片）保留在历史中；`local_shell_call` / `local_shell_call_output` 纳入历史工具轨迹；`reasoning`、`tool_search_call`、`tool_search_output`、`web_search_call` 安全忽略以支持 `/compact` 及跨模型续聊；`compaction` 仅在仍连接且未重建的活跃会话中接受，冷启动或重建后返回 HTTP 400 并要求发送普通完整历史 |
| `store` / `reasoning.effort` / `reasoning.summary` / `text.format` / `truncation` / `include` / `service_tier` | 接收但不映射 | Today 上游没有对应控制项；推理内容与格式由 Today 返回 |
| `x-today-ignored` 响应头 | 按需返回 | 列出已接收但未映射的字段名；不会包含字段值 |
| `POST /v1/chat/completions`（流式 / 非流式） | 已支持 | 归一化到同一 `TodaySessionActor` 引擎，支持工具调用与 `reasoning_content` |
| `GET /v1/models` | 已支持 | 汇总内置别名与账号池已探测模型 |
| `GET /health` / `/health/live` / `/health/ready` | 已支持 | `/health/live` 恒返回 200；`/health/ready` 仅在存在 Active 账号且有可用/可抢占槽位时返回 200（否则 503） |
| SSE 15s 注释心跳（`: keepalive`） | 已支持 | 仅用于传输保活，是否重置特定客户端空闲超时以实测为准 |
| `ENABLE_DSML_FALLBACK` / `ENABLE_AUTO_PUMP` | 默认关闭 | 可按需开启；开启 DSML fallback 时，模型回复中的示例代码块可能被误解析为工具调用 |
| `parallel_tool_calls=false` | 忽略（上游不可控） | 上游协议由云端自主决定是否并行下发工具，网关无法强制关闭并行 |
| `max_output_tokens` / `stream_options.include_usage` | 忽略（上游不支持） | 上游消息协议未暴露对应透传参数 |
| 原生图片输入 | 已支持 | 两个推理端点均支持用户消息中的单图、多图和纯图输入，需使用 Today 消息协议 `v1` |
| 音频、视频等内容块 | 不支持 | 返回 HTTP 400 |
| `POST /v1/responses/compact` | 未实现 | Codex 自定义 provider 默认走本地上下文压缩，当前按需观察暂未实现 |

### 图片输入

- Chat Completions 支持在用户消息的 `content[]` 中传 `image_url` 块。块的 `image_url` 字段可用 `{"url":"…"}` 或字符串，也可使用 `input_image` 块。Responses 接受用户消息 `content[]` 内或顶层 `input[]` 的 `input_image`，兼容 `image_url` 块。
- 图片来源可为 `data:image/...;base64,...` 或公开的 `http(s)://` URL。网关按文件签名识别 PNG、JPEG、WebP、GIF。远程下载校验所有解析出的地址并使用这些地址连接，拒绝私网、回环、本地域名和带凭据的 URL，禁用代理和重定向。
- 单张图片最多 20 MiB，单条用户消息和单轮新增图片各最多 10 张，单轮新增图片解码后合计最多 24 MiB，超限或图片无效时在 SSE 开启前返回 HTTP 400。冷启动时，以最后一条 assistant 消息、工具调用或工具结果之后的用户输入作为当前轮。JSON 请求体上限为 32 MiB，内联 Base64 和 JSON 字段均占用此额度。
- 使用 `TODAY_GW_MSG_API_VERSION=v1`（默认）。`v3` 带图、`system` 或 `developer` 消息带图、仅传 `file_id` 的图片块均返回 HTTP 400。
- 同会话续聊仅加载和发送本轮新增图片，原生工具回传仅发送工具结果。冷启动或会话重建优先保留当前轮图片，再从新到旧回放历史图片，合计最多 10 张、24 MiB。省略的图片以 `[Earlier image omitted]` 标记原位置。同账号可在 30 分钟内复用已上传的图片，切换账号后重新上传。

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

使用兼容客户端接入时，上游须原生透传 **OpenAI Responses（`/v1/responses`）**，以保留 `previous_response_id` 会话路由、原生 `apply_patch` 与历史项兼容能力。

## 环境变量速查

下表以 `TODAY_GW_` 为前缀。也接受相同后缀的 `TODAY_` 变量。两者同时设置时优先读取 `TODAY_GW_`。`serve` 的显式参数覆盖对应环境值。

| 后缀 | 默认值 | 用途 |
| --- | --- | --- |
| `HOST` / `PORT` | `127.0.0.1` / `8787` | HTTP 监听地址和端口 |
| `API_KEY` | 空 | `/v1/*` 本地鉴权密钥 |
| `DATA_DIR` | 系统本地数据目录下的 `today-codex-gateway` | 账号和设备数据目录 |
| `AUTH_BASE_URL` / `API_BASE_URL` / `WS_BASE_URL` | `https://auth.todayai.cn` / `https://api.todayai.cn` / `wss://api.todayai.cn` | Today 上游端点 |
| `APP_VERSION` | `2.0.0` | 上游客户端版本头 |
| `USER_AGENT` | `today-codex-gateway/<APP_VERSION> (<运行平台>)` | 可选的透明客户端标识；设备注册与请求头使用同一 `APP_VERSION` 和运行平台 |
| `MSG_API_VERSION` / `RESULT_DATA_MODE` | `v1` / `string` | 上游消息接口 (`v1`、`v3`) 和工具结果格式 (`string`、`object`) |
| `COALESCE_WINDOW_MS` / `COALESCE_MAX_MS` | `120` / `350` | 并行调用合批窗口和上限 |
| `HEARTBEAT_INTERVAL_MS` / `PROGRESS_INTERVAL_MS` | `30000` / `20000` | WebSocket 心跳和挂起工具进度间隔 |
| `SESSION_IDLE_TTL_MS` / `TURN_TIMEOUT_MS` / `WS_CONNECT_TIMEOUT_MS` | `1800000` / `300000` / `15000` | 会话空闲、单轮和建连超时 |
| `ATTACHMENT_THRESHOLD_BYTES` / `TOOL_RESULT_MAX_BYTES` | `65536` / `122880` | 上游上下文附件阈值和单条工具结果裁剪上限 |
| `MAX_DEVICES_PER_ACCOUNT` | `3` | 每个账号的设备槽位上限 |
| `DEVICE_ACQUIRE_WAIT_MS` | `30000` | 等待可用设备槽位的最长毫秒数 |
| `REBUILD_HOT_TAIL_BYTES` | `24576` | 重建上下文的热尾部字节预算，必须大于 0 |
| `REBUILD_MAX_IMAGES` | `2` | 重建时保留的历史图片窗口，范围 1–10 |
| `UPSTREAM_RPM` / `UPSTREAM_QPS` | `60` / `2` | 网关进程共享的上游请求速率预算，取两者更严格限制 |
| `UPSTREAM_TPM` / `UPSTREAM_OUTPUT_TOKEN_RESERVE` | `2000000` / `4096` | 进程共享的一分钟滑窗预算。文本、上下文附件和 WebSocket 工具结果按 ASCII 字节数除以 4、非 ASCII 字节数除以 2，分别向上取整后相加。发送消息时，上下文文件引用按每个 4096、图片按每张 2048 计入预算。发送消息或工具结果时再加输出预留。单个请求的预估 token 数超过上限时返回 HTTP 400。滑窗预算暂时不足时返回 HTTP 429，并附带 `Retry-After` |
| `UPSTREAM_MAX_CONCURRENT` / `UPSTREAM_JITTER_MS` | `4` / `250` | 上游请求全局并发上限与请求抖动范围 |
| `UPSTREAM_PROXY` | 空 | 所有账号共用的 HTTP CONNECT 代理 URL |
| `ACCOUNT_PROXIES` | 空 JSON 对象 | 账号标签到 HTTP CONNECT 代理 URL 的 JSON 映射，例如 `{"work":"http://127.0.0.1:8080"}`；匹配的账号 HTTP、WebSocket 与 JWT 刷新共用其出口 |
| `AUTO_PUMP_MAX` | `2` | 开启自动续推后的单轮最大追问次数；设为 `0` 可关闭自动续推轮次 |
| `ALLOW_CLOUD_WEB_SEARCH` | `false` | 允许上游云端搜索 |
| `ENABLE_AUTO_PUMP` / `ENABLE_DSML_FALLBACK` | `false` / `false` | 半截回复自动续推和 DSML 工具调用兜底 |
| `LOG_LEVEL` | `info` | 网关日志级别 |

详细的 TOML 配置与优先级见 [配置说明](docs/configuration.md)，错误码与排查建议见
[错误码参考](docs/error-codes.md)。长会话实测条件和可选脱敏协议形状录制说明见
[长会话验收清单](docs/long-session-validation.md) 与 [录制说明](docs/fixture-recording.md)。

网关对 OTP 按规范化手机号执行服务端 60 秒冷却，同一网关实例还执行 5 秒全局短信发送间隔。上游 429、403、451、challenge/CAPTCHA、连续 5 次服务器或传输错误会触发全局出站熔断；429 冷却遵循 `Retry-After`，请求不会自动切换到另一个账号重发。账号收到 403/451 或封禁、人机验证提示时会隔离，429 会冷却；WebSocket 原生工具结果续传前会再次检查账号状态。

代理采用显式配置且失败关闭。HTTP 与 WebSocket 共用同一账号路由，账号 Cookie Jar 按标签隔离。网关保持正常 TLS 校验，不模拟浏览器 TLS 指纹。

工具请求的提示会明确绑定当前会话租用的 `device_id`（并约束模型不在面向用户的回复中暴露内部 `device_id`、`codex__*` 工具前缀或 `DeviceInvoke` 路由细节），新设备及旧槽位升级注册时使用带唯一机器 ID 后缀的设备名。设备注册默认使用本机平台（例如 Windows 上的 `windows-connector` / `windows`）。用 `probe-tools --json` 验证完整工具往返后再判断是否需要平台兼容配置。

空工具请求（包括 `tools: []`、`tool_choice: "none"`）不会向设备写入空目录，因此不会清掉该槽位先前注册的工作区工具；本轮是否允许执行工具由本轮工具映射和提示约束。持久化的 `synced_hash` 仅用于选择槽位；每次新租约或 WebSocket 重连后，非空目录都会在 hello 成功后重新上传，仅在同一连接内复用已确认的同步结果。

`status` 读取持久化的账号和注册设备记录。运行中的会话和设备占用可通过 `/health` 查看。

## 恢复与故障排查

| 现象 | 含义和检查方法 |
| --- | --- |
| `x-today-recovery: rebuilt` | 网关重建了上游会话，并带上保留的上下文、图片及适用的工具结果继续任务。 |
| `x-today-recovery: l1_backfill` | 流中断线后，网关重新连接并通过消息历史补齐漏帧。非流式响应可在结束时写入恢复头。SSE 响应头发出后发生的恢复会继续投递 SSE 事件，响应头已固定。 |
| `401 invalid_api_key` | 核对 Codex 配置的 `env_key`、客户端进程的环境变量和网关密钥。 |
| `auth_expired` 或账号不可用 | 用原标签重新登录或导入 Cookie，然后查看 `status --refresh-quota`。`accounts.json` 支持跨进程文件锁合并，网关运行时重新导入的账号会自动热加载生效。 |
| `400 local_tpm_limit_exceeded` | 单个请求的预估 token 数超过本地 `UPSTREAM_TPM` 上限（默认 `2000000`），网关返回不可重试的 HTTP 400 以避免客户端无限重连。在 Codex 中执行 `/compact` 精简上下文，或调大 `TODAY_GW_UPSTREAM_TPM` / `TODAY_UPSTREAM_TPM` 后重启网关。 |
| 配额不足或冷却 | 用 `status --refresh-quota --json` 检查额度进度、重置时间与账号状态；若是本地 1 分钟滑窗 TPM 暂满导致的 `429 rate_limit_exceeded`，按 `Retry-After` 等待或调大 `UPSTREAM_TPM`。 |
| 工具无回调或超时 | 运行 `probe-tools --account <标签> --model <模型> --timeout-sec 10 --json`，按报告中的失败阶段检查 JWT、设备注册、WebSocket 或工具结果回传。 |
| 流式请求失败 | 检查 Responses 的 `response.failed` 或 Chat SSE 中的 `error`。`/health` 可确认网关及账号池状态。 |

`/health` 的 Host 白名单允许 `localhost`、`127.0.0.1`、`[::1]` 和配置的绑定 IP。
未配置 API Key 且绑定回环时保持完整输出；配置 Key 后，匿名或错误 Key 请求仅返回
`status`、`live`、`ready`、`active_sessions`，使用有效的 `Authorization: Bearer <key>`
或 `x-api-key: <key>` 才返回 `accounts` 等明细。

凭据文件损坏时，错误会给出脱敏路径和恢复步骤。先停止网关并将原文件备份到安全位置，
再移走损坏文件；重新登录或导入 Cookie 重建账号，设备记录在后续连接时重建。
`TOOL_RESULT_MAX_BYTES` 必须大于 0。

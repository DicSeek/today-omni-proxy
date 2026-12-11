# 更新日志

## v1.2.1 — 2026-12-11

### 修复 Codex 新会话首轮拒答

- 在 `src/bridge/prompt_builder.rs` 中新增 `sanitize_upstream_harness_text`，对 `instructions` 以及 `developer` / `system` 角色消息中的独立英文词 `bullet`（按词边界 `(?i)\bbullet\b` 保留大小写风格）替换为语义等价的 `list item` / `List item` / `LIST ITEM`，规避 Today AI 等上游内容过滤对 Codex 内置格式化说明词的误判拦截。
- `build_prompt`、`build_rebuild_prompt`（含内联与 `context.md` 归档分支）及 `render_messages` 均接入该处理；改写发生在按原始 `image.text_offset` 切片之后，确保多模态图文锚点字节偏移不被破坏。
- `user`、`assistant` 与工具结果消息保持原样透传，同时完整保留 `bullets`、`bulletproof`、`bullet_point` 等词，避免误伤用户代码标识符与测试用例。
- 在 `tests/prompt_builder_test.rs` 补充系统提示词脱敏、多字节图文偏移与重建归档路径集成测试；详见 [docs/codex-first-turn-refusal-fix-plan.md](docs/codex-first-turn-refusal-fix-plan.md)。

### 构建与发布流程

- 将 `Cargo.toml` 版本及 `[workspace.package]` 元数据规范化为 `1.2.1`（补全 `keywords` 与工作区版本继承），并在 `.github/workflows/release.yml` 补充 `pull_request` 验证触发条件（Tag 推送触发构建与发布）。

## v1.2.0 — 2026-12-10

### 设备身份与传输指纹（Stealth Layer）

- 新增 `src/today/stealth/`：设备身份按 `(account, slot)` 确定性派生（机器 ID、设备名、UA 家族、请求头形状与顺序），同一账户不同槽位、不同账户之间不再共享一套指纹。
- 注册 payload、REST 请求头与 WebSocket 握手头改为同源生成，`platform` / `version` / `clientType` 三处恒等；不再出现 `today-codex-gateway/…` 的默认 UA。
- 请求节律改为分布抽样（打字、思考、停顿），只作用于消息发送与附件上传两类请求，控制面请求不受影响；WebSocket 心跳不再固定为标称间隔。
- 新增身份姿态跟踪：429 / 403 / 人机验证 / 401 / 5xx 分别映射为速率、挑战、封禁、凭据过期与传输信号，被降级的身份在 sticky 窗口内保留而不轮换。
- 传输面新增可选的 TLS 指纹配置（TLS 1.3 套件与密钥交换组顺序、ALPN、版本集），失败可单独回退。
- 传输剖面按账号派生，并同时覆盖 REST 与 WebSocket：同一账号的两条连接复用同一套 TLS 套件顺序，不同账号不再共享一张 JA3，长驻的 WebSocket 也不再回到默认 rustls 剖面。
- 会话进度上报间隔随设备身份抖动，同一账号的多个槽位不会齐步上报。
- 全部行为由 `STEALTH_*` 环境变量控制，不进入 `config.toml`；回退开关互相独立，`STEALTH_ENABLED=0` 完整恢复回退前的请求头、设备命名与连接面（`t8` 逐项对比验证）。见 [docs/configuration.md](docs/configuration.md) 与 [docs/stealth-layer-design.md](docs/stealth-layer-design.md) §15。

### 已知限制

- 传输面熵有限：`wire_roll` 只决定套件顺序的两种排列，身份之间不是一人一张 JA3；JA4 扩展顺序、GREASE、ECH 与 h2 SETTINGS 在 rustls/reqwest 层内拿不到，本构建也不宣称 h2。
- 源 IP/ASN 与 `STEALTH_TZ` / `STEALTH_LOCALE` 的一致性仍在层外，需要按出口 IP 反查后注入。
- `STEALTH_ENABLED=0` 的回退对已注册且处于 sticky 窗口内的槽位不生效，`DeviceRegistration::legacy()` 只在空槽位上走到；另有注册 version 来源、`CipherProfile` / `KxProfile` 生产不可达、哨兵两处口径不同三项，均记录在 [docs/stealth-layer-design.md](docs/stealth-layer-design.md) §15.6.1，尚未修改代码。

## v1.1.3 — 2026-12-09

为 DSH 做了专门适配，修复同一 `session_id` / `prompt_cache_key` 的并发请求触发 `409 session_busy`，以及大量工具声明被上游拒绝后笼统返回 502 的问题。

### DSH 并发会话适配

- DSH 携带相同会话键发送不同的完整历史并发请求时，分流到独立的 Today 上游会话，避免互相占用 Actor 导致 `409 session_busy`。
- 保留相同进行中请求的去重、等待工具结果时的新轮次保护，以及 `previous_response_id` 的原有会话路由。
- 最近分支路由在选择时原子更新，旧分支晚完成不会抢回路由；完成或失败的分支会释放活跃路由，避免后续请求持续创建会话。
- 新增 DSH 并发完整历史、工具等待保护、晚完成分支路由和 Responses HTTP 端到端回归测试。

### DSH 工具目录适配

- 适配上游单请求最多 256 项工具的限制；超出时优先保留 `apply_patch`、`exec_command`、`write_stdin` 等核心工作区工具，并记录脱敏的截断数量。
- 工具目录被上游拒绝时返回明确的 `400 tool_catalog_rejected`，提示减少客户端启用的工具，不再笼统报告 502。
- 补充脱敏的会话路由与失败日志，不记录请求正文、工具参数或密钥。

### 发布平台

- Windows x86_64：`today-gw-windows-x86_64.exe`
- Linux x86_64：`today-gw-linux-x86_64`
- 完整性校验：`SHA256SUMS.txt`

## v1.1.2 — 2026-12-09

完成批次 B 的传输、健康检查与运维加固。

### WebSocket 稳定性

- 经真实 Today 上游连续验证 Pong 与应用层 heartbeat ack 后，写出循环在每次心跳同时发送 RFC 6455 Ping，读循环在收到任意帧（含 Pong）时重置空闲截止时间。
- 读空闲上限取 `max(3 × 心跳间隔 + 建连超时, 90 秒)`，超限关闭连接并交由既有重连逻辑处理；新增真实 90 秒半开连接回归测试。

### 健康检查与 Host 安全

- `/health` 挂载与 `/v1` 相同的 Host 白名单守卫，`/health`、`/v1/*`、`/ui/*` 在缺少 Host 或 Host 不可信时返回 403。
- 配置 API Key 后，未鉴权的 `/health` 仅返回 `status`、`live`、`ready`、`active_sessions`；携带有效 Bearer 或 `x-api-key` 时返回完整账号明细。本地回环且未配置 Key 时保持完整输出；`/health/live`、`/health/ready` 行为不变。

### 依赖与供应链

- 新增 `deny.toml` 与 CI 依赖审计任务，使用锁定版本 `cargo-deny 0.22.3`；漏洞默认阻断，重复依赖与 yanked 版本维持告警。
- 新增每周 Dependabot 配置监控 Cargo 与 GitHub Actions，并开启仓库 Dependabot alerts。

### 运维与配置

- Linux 版凭据以 `0600` 权限明文 JSON 落盘的提示输出到 stderr，`status --json` 仍保持可解析。
- 凭据文件损坏时返回脱敏路径与备份、移走、重新登录的恢复步骤，不覆盖原文件。
- 新增 `TOOL_RESULT_MAX_BYTES == 0` 配置校验，补齐 `DEVICE_ACQUIRE_WAIT_MS`、`REBUILD_HOT_TAIL_BYTES`、`REBUILD_MAX_IMAGES` 文档。
- 录制目录环境变量改为进程内首次读取后缓存，消除每个 WS 帧的重复读取。

### 验证

- 本地 227 项测试通过，包含真实 90 秒半开连接回归、健康 Pong 保活、匿名/鉴权 health、缺 Host 与 CLI 凭据错误测试。
- `cargo fmt`、`cargo clippy -D warnings`、`cargo deny check` 与严格 `tracejit-gate release` 均通过；Windows、Linux 与依赖审计 CI 全绿。

## v1.1.1 — 2026-12-09

完成批次 A 的安全、稳定性和发布流程加固。

### 安全与稳定性

- 将 `serde_json` 升级至 `1.0.157`。
- HTTP 与 WebSocket 握手共用 `Retry-After` 秒数和日期解析，全局熔断最多 10 分钟、单账号冷却最多 30 分钟，避免异常大值造成长期不可用。
- 修复两条 JWT 刷新路径在后台任务 panic 或取消后无法恢复的问题，并为后台任务 panic 补充日志。
- WebSocket 直连和代理连接均在协议层限制单帧及消息大小为 4 MiB，保留应用层检查。
- 工具目录同步遇到 429、403 或 451 时直接结束请求，避免继续尝试其他账号。

### 错误提示与性能

- API 请求体过大和 Content-Type 错误分别返回 `payload_too_large`（413）与 `unsupported_media_type`（415），同步管理接口提示及错误码文档。
- 清理账号旧 JWT 映射，token 估算直接遍历请求字段，减少深拷贝。
- 配置解析错误保留脱敏后的行列信息；补齐电话号码脱敏、非法日志等级告警及被丢弃工具调用/补帧快照的日志。
- 发布构建采用 fat LTO、单 codegen unit，并保留符号与 panic unwind。本机 Windows 测量中 fat 比 thin 小约 4.6%。

### 工具链与发布

- Rust 工具链及 MSRV 统一至 `1.100.0`。
- 放宽两项断连恢复测试的清理预算，并同步增加 mock 延迟。
- CI 排除标签 push、取消同 ref 的过期运行；Release 仅 publish job 拥有写权限。
- 本地全量测试 220 项通过，两项断连恢复测试各连续 20 次通过。

### 发布平台

- Windows x86_64：`today-gw-windows-x86_64.exe`
- Linux x86_64：`today-gw-linux-x86_64`
- 完整性校验：`SHA256SUMS.txt`

## v1.1.0 — 2026-12-09

聚焦长会话稳定性修复、会话引擎模块化重构、可观测性与开发体验提升，以及 Windows / Linux 跨平台 CI 与发布流水线。

### 长会话稳定性与退化修复

- 修复长会话与多轮工具调用退化问题：补齐工具调用轮次非零 `usage` 估算及 Chat 流式 `stream_options.include_usage` 回报。
- L2 重建按预算保活最新工具调用/结果与活跃轮图片 Base64、限制近 2 图上限，并在带附件请求触发 HTTP 413 时自动降级瘦身重试。
- 支持检测 `/compact` 或大幅替换历史后自动轮换全新 Today 上游会话。

### 会话架构重构与可观测性

- 将会话管理、单会话 actor 与恢复重试逻辑拆入 `src/today/session/`，保留原有模块导出路径。
- 新增结构化 TGW API 错误、忽略参数提示、内存请求观测与被动上游异常提示。
- 新增只读管理面板与脱敏诊断导出，并在 `/ui` 管理面板补充展示活跃会话上下文压力、轮换次数、413 瘦身重试与重建状态观测指标。

### 配置与开发体验

- 新增配置文件与来源追踪、模型别名及可选未知模型回退。
- 新增 Windows 按数据目录加锁的单实例启动（并兼容非 Windows 平台编译）及交互式 `init-codex` 配置命令。
- 新增仅在显式本地 opt-in 时录制的脱敏协议形状 fixture 工作流与长会话发布前人工验收清单。

### 合规与跨平台 CI/发布

- 收紧 README 的个人自用与合规边界，忽略 `promo/` 素材，并将包版本号与 GitHub Release 统一为 `1.1.0`。
- 新增 Windows / Linux CI（`fmt`、`clippy`、`test`）与跨平台 Release 构建及 `SHA256SUMS.txt` 发布工作流。

### 发布平台

- Windows x86_64：`today-gw-windows-x86_64.exe`
- Linux x86_64：`today-gw-linux-x86_64`
- 完整性校验：`SHA256SUMS.txt`

## v1.0.1 — 2026-12-08

针对真实 Codex CLI 长会话、`/compact` 压缩与多轮工具调用场景的兼容性与体验修复版本。

### Codex Responses 历史项兼容扩展

- `/v1/responses` 的 `input[]` 历史解析新增兼容真实 Codex 会话中的 `tool_search_call`、`tool_search_output`、`web_search_call`、`agent_message`（保留 `author`/`recipient` 标签与图片偏移校正）以及 `local_shell_call` / `local_shell_call_output`，解决跨模型续聊或执行 `/compact` 时因历史项触发 `HTTP 400: Only text and image message content is supported` 的问题。
- 音视频及其他不支持的媒体内容块（包括嵌套在 `agent_message` 与 `local_shell_call_output` 中的不支持块）仍严格返回 HTTP 400。

### 本地 TPM 预算与超限错误处理优化

- 将默认 `UPSTREAM_TPM` 从 `600000` 提升至 `2000000`，更贴合 Codex 长上下文、看图重建与 `/compact` 场景的保守字节估算需求。
- 区分「单次请求预估超限」与「1 分钟滑窗暂时用满」：单次请求预估 token 数直接超过 `UPSTREAM_TPM` 上限时，不再扣减滑窗并返回不可重试的 `HTTP 400`（`invalid_request_error` / `local_tpm_limit_exceeded`，不附带 `Retry-After`，提示执行 `/compact` 或调大 `TODAY_GW_UPSTREAM_TPM` / `TODAY_UPSTREAM_TPM`），避免 Codex 陷入反复重连死循环；滑窗余量暂时不足时保持返回 `HTTP 429` 与 `Retry-After`。

### 设备绑定提示词与文档完善

- 在设备绑定提示词中增加约束，要求模型不在面向用户的最终回复中暴露内部 `device_id`、`codex__*` 工具前缀及 `DeviceInvoke` 路由细节。
- 更新 `README.md` 能力支持矩阵、Codex 接入说明（强调中转场景保持原生 `/v1/responses` 透传而非 `Responses → Chat`）、默认 TPM 文档与 `local_tpm_limit_exceeded` 排障说明。
- 新增历史项兼容、TPM 400/429 区分与提示词隐藏约束的单元及集成回归测试，包版本号与 GitHub Release 统一为 `1.0.1`。

### 发布平台

- Windows x86_64：独立 EXE、包含说明和许可证的 ZIP、SHA256SUMS.txt。

## v1.0.0 — 2026-12-08

首个经全面测试并验证可用的正式版本。

### 多模态图片与工具多模态输出

- `/v1/responses` 与 `/v1/chat/completions` 支持用户消息中的单图、多图及纯图输入（`image_url` / `input_image`，支持 `data:` Base64 与公开 `http(s)://` URL，按文件签名识别 PNG/JPEG/WebP/GIF）。
- 远程图片拉取校验所有解析地址并直接连接，拒绝私网、回环、本地域名和带凭据 URL，禁用代理和重定向。
- `function_call_output` 数组内容块支持文本（直传不二次 JSON 编码）与图片附件；并行混合工具输出保留图片顺序与调用关联，并将图片内容纳入工具幂等键。
- 每轮新增图片校验在 SSE 开启前失败返回 HTTP 400（单图上限 20 MiB，单条/单轮上限 10 张、24 MiB）；冷启动与重建按历史窗口优先保留当前轮与最新历史图片（最多 10 张、24 MiB），省略项标记 `[Earlier image omitted]`；同账号 30 分钟内复用上传缓存，导入同名新账号自动失效缓存。

### Codex 与 Responses 协议兼容加固

- 完整支持 `tool_choice`（含 `auto` / `none` / `required` / 指定工具 / `allowed_tools` 按类型、命名空间和名称筛选，以及 `required` 重试），支持 Codex `namespace` 容器展开并在工具调用、续传、SSE 与 L2 重建中保留 `namespace` 字段。
- 保留 assistant `refusal` 历史文本；显式拒绝不支持的 MCP 工具（`type: "mcp"` 返回 HTTP 400）；`compaction` 项仅在未重建的活跃会话中放行，冷启动或重建后返回 HTTP 400 并避免将密文作为普通文本发送。
- 强化流式失败终端帧与已输出内容的一致性、`is_done` 收敛条件以及有界历史指纹窗口；驱逐后全量回放仅提交新消息。
- 新增 Codex CLI 端到端测试、Responses 线缆一致性测试与并行多模态工具输出测试，自动化测试套件增至 180 项。

### WebSocket、限流与连接恢复

- 解耦 WebSocket 限流并增加原子化批量 TPM 预留：并行工具结果精确扣减 TPM，超限时零发送且可安全重试；每个图片块按 2048 估算预留，区分本地 TPM 限流与上游 429。
- 加固设备工具同步、绑定提示词与 `probe-tools` 默认参数；客户端在 L1 补帧或周期轮询期间断开时及时释放会话；WebSocket 写入器优先发送 pong 心跳与出站消息。

### 安全与工程规范

- 扩展凭据脱敏逻辑，在 HTTP 鉴权、消息错误和 WebSocket 错误事件中覆盖未标注标签及 URL 百分号编码形式的已知短凭据。
- 加固 `SecretStore` 跨进程文件锁释放校验，避免过期锁句柄误删新持有者的锁。
- 明确声明最低 Rust 工具链版本 `rust-version = "1.89"`（Edition 2024），更新 README 能力支持矩阵。
- 包版本号与 GitHub Release 统一为 1.0.0。

### 发布平台

- Windows x86_64：独立 EXE、包含说明和许可证的 ZIP、SHA256SUMS.txt。

## v0.3.0 — 2026-12-07

### 出站流量控制与止损

- 新增 HTTP、鉴权和 WebSocket 共享的 RPM/QPS、并发上限、请求抖动与全局熔断。
- 增加 TPM 保守估算预算：输入 UTF-8 字节数、附件内容与可配置的输出预留量。该预算不是模型 tokenizer 的精确计量，也不能保证上游实际输出 token 上限。
- 后台到期账号改为串行刷新；消息发送遇到 429 时结束当前请求，不自动切换账号重发。
- 429 遵循 Retry-After；403、451、验证码和账号限制信号触发止损，连续上游服务器或传输错误触发短时熔断。

### WebSocket 与账号隔离

- 保留 WebSocket 握手 HTTP 状态和重试信息，解析通用 error 事件的状态码及错误码。
- 识别人机验证和封禁提示；在原生工具结果续传前复查账号冷却/隔离状态。
- 支持全局 HTTP 代理与按账号标签绑定代理，覆盖 JWT 刷新、HTTP 和 WebSocket CONNECT；代理失败不会回退直连。
- Cookie Jar 按账号隔离，并与对应账号的 WebSocket 握手共享。
- 请求头与设备注册统一使用实际平台和配置版本，支持 USER_AGENT；保留标准 TLS 证书验证。

### 管理接口与配置

- OTP 服务端对规范化手机号执行 60 秒冷却，并增加 5 秒全局发送间隔；限流响应包含 Retry-After。
- 新增 AUTO_PUMP_MAX，默认仍关闭自动续推；开启后默认最多追问两次。
- README 补充所有新增环境变量、代理配置和预算适用范围。
- 包版本号与 GitHub Release 统一为 0.3.0。

### 发布平台

- Windows x86_64：独立 EXE、包含说明和许可证的 ZIP、SHA256SUMS.txt。
- 出站预算、熔断和 OTP 冷却为进程内状态；多进程或多机器部署需要额外的共享出口预算。

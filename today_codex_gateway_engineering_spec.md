# Today AI → Codex 独立本地反代网关项目工程书

> **项目代号**：`today-codex-gateway`  
> **目标定位**：将 Today AI 国内版（`todayai.cn`）私有云端 Agent 协议封装为**面向 Codex 深度优化的高可靠独立本地网关**，原生暴露 OpenAI **Responses API（`/v1/responses`）** 与 **Chat Completions API（`/v1/chat/completions`）**，通过 Today 原生「设备侧连接器工具通道（Device Tool RPC）」实现真·多轮、真·并行工具调用。  
> **开源协议**：GNU GPLv3（`GPL-3.0-only`）  
> **仓库名称**：`today-omni-proxy`  
> **开发语言与形态**：纯 **Rust**（Edition 2024，单二进制 `today-gw.exe`）

---

## 1. 背景诊断与设计总纲

### 1.1 为什么必须重构而不直接套用现有开源项目？

对 GitHub 上约 20 个 Today AI 反代/插件仓库做全量源码审计后，我们定位了所有现有方案接进 Codex 时会遇到的硬伤：

| 现有路线 | 代表仓库 | 接入 Codex 时的致命短板 |
| :--- | :--- | :--- |
| 纯文本反代 | `today-proxy` / `today2api-panel` / `todayai-proxy` 等 | 完全忽略或丢弃 `tools`，无法驱动 Codex 任何读写/终端工具。 |
| 文本模拟（Prompt 注入） | `wzs39/today-dsh-connector` / `kongzhi1212/dsh-today-llm` | 极易与 Today 云端内置工具/系统提示词冲突；大 Schema 易撞 HTTP 413；`apply_patch` 等复杂多行补丁参数在文本解析下失真率高。 |
| 早期原生设备工具（Magpie） | `Cheyenne-xu/magpie-plugin-today-auth` | ① `chat.mjs` 在 `for await` 中 `break` 隐式触发 `iterator.return()`，**在非首事件工具调用或多轮续跑时直接杀掉 WS**；② 仅单工具挂起，不支持 Codex 常见的并行工具调用；③ 丢弃思考链、忽略 `tool_choice`、无非流式与断线恢复；④ 绑定 Magpie，无法直接控制 `/v1/responses` 语义。 |
| 早期原生设备工具（DSH） | `xuemei-wintersweet/dsh-today` | 仅面向 DSH 宿主而非 Codex；回传 `invocation.result.data` 使用对象结构，与 2026-12 实测的服务端字符串校验契约存在不兼容风险。 |

### 1.2 最佳方案核心原则

本方案综合各路实证协议情报，确立六大架构铁律：

1. **原生双协议入口**：原生实现 Codex 所需的 `wire_api = "responses"`（`POST /v1/responses` 完整 SSE 状态机），同时兼容 `POST /v1/chat/completions` 与 `GET /v1/models`，**零依赖 Magpie**。
2. **原生 Device Tool 为主、文本模拟为辅**：以 Today 服务端面向 `linux-connector` 开放的 `POST /registry/devices` + `PUT /registry/devices/{id}/tools` + WS `invocation.request / ack / progress / result` 为主链路，保留可开关的 DSML/XML 兜底恢复器。
3. **WS 生命周期与 HTTP 请求彻底解耦**：引入常驻的 `TodaySessionActor` 管理单条对话的 WebSocket 连接与挂起态，彻底消灭「HTTP 流结束 / `for await` break 误杀 WS」的结构性缺陷。
4. **Codex 场景专项对齐**：完整支持 **120ms 并行工具合批**、`invocation.progress` 长命令保活、**`custom` 自由格式工具（如 `apply_patch`）双向映射**、流式 `reasoning` 思考摘要、以及 `prompt_cache_key` 会话隔离。
5. **抗限流与抗大包**：同会话工具循环走 WS 原地 `invocation.result` 零重放；首轮或断线重建上下文超过阈值时自动通过 `POST /v1/files` 附件旁路规避 HTTP 413/400；多账号池按 `accountId` 串行化模型切换互斥锁，防止并发切模型互踩。
6. **内置真机协议探针**：提供 `probe-tools` 命令，实测验证上游私有接口与设备工具回调是否可用（默认 30 秒超时，通常约 30–35 秒内完成，取决于上游响应与超时配置），第一时间感知上游协议变更。

---

## 2. 技术栈选型（纯 Rust，对齐本机运行环境）

经核查本机环境已具备 **Rust `1.100.0`**、**Cargo `1.100.0` (`stable-x86_64-pc-windows-msvc`)**、**Git `2.54.0`**，完全支持编译原生单二进制 `today-gw.exe`。

| 维度 | 选型 | 选型理由 |
| :--- | :--- | :--- |
| 语言与运行时 | **Rust（Edition 2024）+ `tokio`** | 单二进制原生编译，低运行时开销；代数类型 `enum` + `tokio::select!` + `tokio::sync::Mutex` 将 WS 挂起态、120ms 合批与并发锁状态显式建模，消除悬空定时器与隐式断流问题。 |
| 本地 HTTP 网关 | **`axum 0.8` + `tokio-stream`** | 原生支持 SSE 流式输出（`/v1/responses`、`/v1/chat/completions`）、JSON 与 multipart，同时可直接承载测试期本地 Mock Today HTTPS/WSS 服务端。 |
| 上游 HTTP / WSS | **`reqwest 0.12` + `tokio-tungstenite 0.26`（纯 `rustls` + `ring`）** | 全链路纯 Rust TLS（零 OpenSSL / CMake 编译依赖），完整掌控自定义请求头、multipart 文件上传、ping/pong 与 WS 帧双向收发。 |
| 序列化与 CLI | **`serde` / `serde_json` + `clap 4`** | 强类型校验协议帧与 Responses 事件联合体，动态 JSON Schema 借 `serde_json::Value` 灵活清洗；`clap` 提供零样板子命令体验。 |
| 本地安全持久化 | **原生 Win32 DPAPI（`windows-sys`）+ `aes-gcm`** | Windows 下直接调用 `CryptProtectData` / `CryptUnprotectData` 零子进程加密落盘凭据；内置 `aes-gcm` 支持只读导入 Today CN 桌面端 `v10` 凭据。 |
| 测试框架 | **Cargo 原生测试（`cargo test`）+ `axum` Mock Today 服务端** | 零额外重框架，直接用真实本地 HTTP + WS 服务端模拟 Today 全协议（含多轮/并行/断线/413/竞态锁检测）。 |

---

## 3. Today 国内版（`todayai.cn`）实证协议契约

以下端点与字段均来自对现有开源实现的源码交叉核实，作为本项目的上游协议基线（实现阶段先通过 M0 探针做线上实测确认）：

### 3.1 认证与会话续期（`https://auth.todayai.cn`）

| 能力 | 方法与端点 | 关键载荷 / 行为 |
| :--- | :--- | :--- |
| 发送短信验证码 | `POST /api/auth/phone-number/send-otp` | `{ "phoneNumber": "+86..." }` |
| 验证码登录 | `POST /api/auth/phone-number/verify` | `{ "phoneNumber": "+86...", "code": "123456" }`；需用 `redirect: "manual"` 读取响应 `Set-Cookie` 中的 `[__Secure-]better-auth.session_token` 与 `token`。 |
| Cookie 登录 | 直接导入 `better-auth.session_token` | 兼容用户从浏览器复制的整串 Cookie 或裸 session token，自动提取字段。 |
| 换取 / 静默续期 JWT | `POST /api/token` | 携带 Cookie，请求体 `{ "audience": "https://api.todayai.cn", "expiresIn": 3600 }`；网关在过期前 10 分钟后台静默续期。 |
| 可选桌面端导入 | 读取 `%APPDATA%\Today CN\` | 若本机后续安装桌面端，支持只读解析 `Local State`（DPAPI）+ `account-credentials.{head,slot-a/b}`（AES-256-GCM `v10`）导入（不改写原文件）。 |

### 3.2 模型目录、套餐与切换（`https://api.todayai.cn`）

| 能力 | 方法与端点 | 关键字段与注意事项 |
| :--- | :--- | :--- |
| 已知国服模型 ID | — | `model.deepseek-v4.1-flash`、`model.minimax-m31-flash`、`model.glm-5.3`（网关对外同时暴露简短别名如 `deepseek-v4.1-flash`、`minimax-m31-flash`、`glm-5.3` 及探测到的动态模型）。 |
| 额度与套餐探测 | `GET /v1/pricing/status`、`GET /v1/pricing/resets` | 解析 `plan`、`usage.progress`、`resetAt` 及可用模型列表，用于多账号池权重调度与 CLI 状态展示。 |
| 切换账号当前模型 | `PUT /v1/pricing/model-option` | 请求体 `{ "optionId": "model.deepseek-v4.1-flash" }`。**注意：这是账号级状态**，必须加账号级互斥锁与「发消息建 Run」绑定串行化。 |

### 3.3 原生设备注册与工具目录（核心突破点）

> [!IMPORTANT]
> **实测硬约束**：Today 服务端只向 `clientType ∈ { linux-connector, macos-connector, windows-connector }` 派发 `invocation.request`。使用普通 `web-dashboard` 设备虽可 `PUT` 返回 200，但 WS 上不会下发任何工具调用帧。

* **公共请求头**：
  `authorization: Bearer <jwt>`、`x-app-version: 2.0.0`、`x-client-platform: web`、`x-device-id: <deviceId>`、`x-timezone: Asia/Shanghai`、`accept-language: zh-CN,zh;q=0.9`
* **注册虚拟 Connector 设备**：`POST /registry/devices`
  * 请求体：`{ name, clientPlatform: "linux", clientType: "linux-connector", platform: "linux", version: "2.0.0", notificationEnabled: false, clientMachineId }`
  * 返回 `device.id`，按 `accountHash` 落盘复用，避免无限创建僵尸设备。
* **上报工具目录**：`PUT /registry/devices/{deviceId}/tools`（需在 WS `device.hello` 握手成功后，按 `toolsHash` 去重上报）
  * 请求体：
    ```json
    {
      "tools": [
        {
          "capabilityId": "codex__exec_command",
          "description": "[Codex Local Tool] ...",
          "enabled": true,
          "executorType": "device_node",
          "inputSchema": { "type": "object", "properties": {}, "required": [] },
          "riskLevel": "low",
          "version": "1.0.0"
        }
      ],
      "connectorSnapshot": {
        "connectors": [{ "connectorId": "codex__exec_command", "granted": true }],
        "timestamp": "2026-12-07T02:00:00.000Z"
      }
    }
    ```

### 3.4 消息发送、附件上传与轮询兜底

* **发消息（主路径 v1，可配置切换 v3）**：`POST /v1/messages`
  * 首轮新建独立任务会话：`{ clientMessageId, body: { parts: [...] }, target: { type: "new_task" } }`（避免污染用户主聊天流，隔离并发任务）。
  * 同会话追加用户消息：`{ clientMessageId, conversationId, body: { parts: [...] } }`。
* **附件上传（大上下文旁路）**：`POST /v1/files`（`multipart/form-data`）→ 返回 `uploadedFile.fileRef`，挂载进 `body.parts`，绕开约 1 MiB / HTTP 413 文本请求体上限。
* **历史轮询兜底**：`GET /v1/conversations/messages?conversationId=...`（WS 断线时用于补齐遗漏输出）。

### 3.5 WebSocket 双向通道全帧契约

* **建连流程**：`POST /ws-ticket` → 获取一次性 `ticket`（及可选 `x-websocket-url`）→ 连接 `wss://api.todayai.cn/ws?ticket=<ticket>`。
* **握手与心跳**：
  * 上行 `device.hello` → 等待下行 `cloud.hello_ack`。
  * 每 **30s** 上行 `device.heartbeat`（防止 90s 空闲超时断开）。
* **核心下行帧**：
  * `event.push`：携带 `chat.message_ready.v2`、`chat.message_updated.v2`（正文与思考增量）、`chat.presentation.updated.v1`、`chat.run_completed.v2`、`chat.run_failed.v2`。
  * `invocation.request`：`{ id, seq, invocationId, capabilityId, args }` —— 云端要求本地执行工具。
  * `invocation.cancel`：云端主动取消挂起的工具调用。
* **核心上行帧**：
  * 立即确认：`invocation.ack` + `client.received`（携带 `originId`）。
  * 长命令保活：`invocation.progress`（等待 Codex 执行命令期间每 20s 发送，避免云端超时中断 Run）。
  * 回传结果：`invocation.result`
    * 成功：`{ type: "invocation.result", invocationId, success: true, data: "<JSON或纯文本字符串>" }`（**默认强制序列化为字符串**，并提供环境变量 `TODAY_RESULT_DATA_MODE=string|object` 以防上游改契约）。
    * 失败：`{ type: "invocation.result", invocationId, success: false, error: { code: "TOOL_EXECUTION_ERROR", message: "..." } }`。

---

## 4. 系统整体架构设计

### 4.1 分层架构图

```mermaid
flowchart TD
    Codex["Codex CLI / Desktop (wire_api=responses)"] -->|"POST /v1/responses (SSE)"| HttpGateway
    OtherClient["其他 OpenAI 客户端 (Cursor / SDK)"] -->|"POST /v1/chat/completions"| HttpGateway
    AdminCLI["CLI / 本地管理命令 (login / doctor / probe-tools)"] --> ControlPlane

    subgraph Gateway["today-codex-gateway (127.0.0.1:8787)"]
        HttpGateway["HTTP 路由与本地鉴权层"]
        ResponsesAdapter["Responses API 适配器 (/v1/responses SSE 状态机 + custom tool 映射)"]
        ChatAdapter["Chat Completions 适配器 (/v1/chat/completions)"]
        ToolBridge["工具桥接器 (codex__ 命名空间 / Schema 清洗 / apply_patch 双向映射)"]
        SessionMgr["Session & Run 管理器 (TodaySessionActor 池 + 120ms 合批 + 三级自愈)"]
        DevicePool["Connector 设备池 (account + catalogHash 复用与目录同步)"]
        AccountPool["多账号池 & 凭据库 (OTP/Cookie/DPAPI + 模型切换互斥锁 + 额度调度)"]
        ControlPlane["运维与探针模块 (probe-tools / usage / health)"]
    end

    HttpGateway --> ResponsesAdapter
    HttpGateway --> ChatAdapter
    ResponsesAdapter --> ToolBridge
    ChatAdapter --> ToolBridge
    ToolBridge --> SessionMgr
    SessionMgr --> DevicePool
    SessionMgr --> AccountPool
    ControlPlane --> AccountPool
    ControlPlane --> SessionMgr

    AccountPool -->|"HTTPS"| TodayAuth["auth.todayai.cn"]
    DevicePool -->|"POST /registry/devices & PUT /tools"| TodayAPI["api.todayai.cn"]
    SessionMgr -->|"POST /v1/messages & /v1/files"| TodayAPI
    SessionMgr <-->|"WSS /ws?ticket=... (双向长连接)"| TodayWS["wss://api.todayai.cn/ws"]
```

### 4.2 核心组件：解耦式 `TodaySessionActor` 状态机

这是彻底修复 `Cheyenne-xu` 断链 Bug 并支撑 Codex 连续 30+ 轮工具循环的核心设计：**WebSocket 归 Actor 管，不归单次 HTTP 响应管**。

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> CONNECTING: 收到首轮请求 / 绑定账号与设备
    CONNECTING --> STREAMING: WS hello_ack + 工具同步 + POST /v1/messages
    STREAMING --> COALESCING_TOOLS: 收到首个 invocation.request (立即 ack)
    COALESCING_TOOLS --> COALESCING_TOOLS: 120ms 窗口内追加并行 invocation.request
    COALESCING_TOOLS --> SUSPENDED_WAITING_TOOLS: 窗口结束 -> 推送 function_call 项 -> 结束本次 HTTP 响应(WS 保持存活)
    SUSPENDED_WAITING_TOOLS --> SUSPENDED_WAITING_TOOLS: 30s device.heartbeat & 20s invocation.progress
    SUSPENDED_WAITING_TOOLS --> STREAMING: Codex 带 call_id 返回结果 -> 发全部 invocation.result -> 绑定新 HTTP 订阅者
    STREAMING --> COMPLETED_IDLE: 收到 chat.run_completed.v2 (无挂起工具)
    COMPLETED_IDLE --> STREAMING: 同一会话收到新一轮 user 消息 (同 conversationId 增量发消息)
    SUSPENDED_WAITING_TOOLS --> REBUILDING: 等待期间 WS 意外断开 / 云端超时
    REBUILDING --> STREAMING: 自动新开 new_task + 压缩上下文/附件重放
    STREAMING --> FAILED: 不可恢复上游错误或鉴权失效
    COMPLETED_IDLE --> CLOSED: 空闲 TTL 到期回收
    FAILED --> CLOSED: 清理资源并释放设备租约
```

### 4.3 多轮并行工具调用时序图（Codex `/v1/responses` 全链路）

```mermaid
sequenceDiagram
    participant C as Codex (/v1/responses)
    participant A as ResponsesAdapter
    participant S as TodaySessionActor
    participant T as Today Cloud (HTTPS + WSS)

    C->>A: Turn 1: POST /v1/responses (instructions, input, tools, prompt_cache_key)
    A->>S: dispatchTurn(sessionKey, normalizedReq)
    S->>T: PUT /registry/devices/{id}/tools (若 toolsHash 变更)
    S->>T: POST /v1/messages (new_task, 含反劫持引导前缀)
    T-->>S: event.push (thinking delta)
    S-->>A: reasoning delta
    A-->>C: SSE: response.reasoning_summary_text.delta
    T-->>S: invocation.request (#1 exec_command)
    S->>T: invocation.ack (#1) + client.received
    Note over S: 开启 120ms 滑动合批窗口 (上限 350ms)
    T-->>S: invocation.request (#2 apply_patch)
    S->>T: invocation.ack (#2) + client.received
    Note over S: 合批窗口截止，WS 切入 SUSPENDED 态（绝不关闭！）
    S-->>A: emitToolCalls([#1, #2])
    A-->>C: SSE: output_item.added/done (function_call #1 + custom_tool_call #2)
    A-->>C: SSE: response.completed (HTTP 响应 1 正常结束)

    Note over C: Codex 本地并行执行命令与打补丁（可能耗时 60s）
    loop 每 20s / 30s 后台保活
        S->>T: invocation.progress (#1, #2) / device.heartbeat
    end

    C->>A: Turn 2: POST /v1/responses (携带 call_id=#1/#2 的输出)
    A->>S: resumeWithToolOutputs([#1 output, #2 output])
    S->>T: invocation.result (#1, data=string)
    S->>T: invocation.result (#2, data=string)
    Note over T: 同一云端 Run 原地唤醒继续推理（零历史重发）
    T-->>S: event.push (text delta) -> chat.run_completed.v2
    S-->>A: text delta -> turn done
    A-->>C: SSE: response.output_text.delta -> response.completed
```

---

## 5. Codex 专项深度适配设计

### 5.1 `/v1/responses` 协议全量映射规范

1. **会话归属定位（`sessionKey` 解析优先级）**：
   1. 优先匹配本次 `input` 中 `function_call_output` / `custom_tool_call_output` 的 `call_id` → 直接精确命中正在挂起的 `TodaySessionActor`（不受 Codex 是否传 `previous_response_id` 影响）；
   2. 其次匹配 `previous_response_id` 对应的 Actor；
   3. 再次匹配请求体 `prompt_cache_key` 或请求头 `session_id`；
   4. 若均无命中，新建独立 `TodaySessionActor` 并在上游创建 `new_task`。
2. **工具类型全兼容映射（含 Codex `apply_patch` 自定义工具）**：
   * `type: "function"`：清洗 JSON Schema（去除 `$schema`、规范化 `type: "object"` 与 `properties`、过深节点安全保护）→ 注册为 `codex__<safeName>`。
   * **`type: "custom"`（如 Codex 的自由格式 `apply_patch`）**：合成标准 JSON Schema `{ type: "object", properties: { input: { type: "string", description: "<保留 format 语法说明>" } }, required: ["input"] }` 注册为 `codex__<safeName>`；收到 `invocation.request` 后从 `args.input` 还原，并在 `/v1/responses` 中按 Codex 规范发射 `type: "custom_tool_call"` + `response.custom_tool_call_input.delta/done`！
   * `type: "local_shell"`：映射为单参数 `{ command: string[] }` 工具或按 Codex 发送的实际 schema 透传。
   * `type: "web_search"` 等非客户端回调内置声明：默认忽略不注册为设备工具（防止模型盲调无本地执行器的工具），可配置是否允许 Today 云端搜索。
3. **`tool_choice` 语义映射**：
   * `none`：本轮不挂载设备工具目录或使用空工具集设备；
   * `{ type: "function", name }`：仅向该设备上报被指定的单个工具 + 在指令中强提示调用；
   * `required`：在指令中追加强制工具调用约束，若云端未调工具直接结束则触发可控重试（最多 1 次）。
4. **流式与非流式双支持**：
   * `stream: true`：严格输出带递增 `sequence_number` 的标准 Responses SSE 事件序列（`response.created` → `response.in_progress` → `reasoning` 项 → `message` 项 / `function_call` / `custom_tool_call` 项 → `response.completed`），同时兼容 Codex 对 `usage` 字段的消费。
   * `stream: false`：复用同一内部事件流聚合为完整 Response JSON 返回。
5. **同时暴露 `/v1/chat/completions`**：
   * 将 OpenAI `messages[]` + `tools[]` 归一化为与 `/v1/responses` 完全相同的内部 `NormalizedTurnRequest`，复用同一套 `TodaySessionActor` 引擎，顺带支持 `reasoning_content` 流式输出。

### 5.2 反云端工具抢跑与抗 413/400 策略

* **防云端工具抢跑（Anti-Hijack）**：
  * 所有调用方工具统一隔离在 `codex__*` 命名空间下，并在 `description` 头部标注 `[Local Codex Workspace Tool]`；
  * 首轮注入精简系统前缀（≤ 300 字符），要求模型对代码读写、命令、补丁操作一律调用 `codex__*` 设备工具，禁用云端默认助手工具；
  * 下行事件流严格过滤 Today 服务端自带工具卡片/中间状态，仅透传合法的思考增量、正文增量与 `codex__*` 设备工具调用。
* **抗请求体超限（413 / 400）**：
  * **增量优先**：同会话内 95% 的轮次走 WS `invocation.result` 或同会话增量用户消息，HTTP Body 极小；
  * **附件旁路**：当首轮 `instructions + input` 或断线重建上下文超过阈值（默认 64 KB）时，自动调用 `POST /v1/files` 上传 `context.md`，在 `body.parts` 中引用 `fileRef`，正文只留短指令与最后一条任务要求；
  * **大结果裁剪**：单条 `invocation.result` 超过阈值（默认 120 KB，可配）时执行 **Head + Tail 保留裁剪**（保留前 60% + 后 35% + 省略行数提示），避免把云端上下文或 WS 帧撑爆。

### 5.3 三级容错与自愈机制

| 级别 | 触发条件 | 自愈动作 |
| :--- | :--- | :--- |
| **L1：推流断线补帧** | `STREAMING` 阶段 WS 意外断开 | 自动重新拿 `/ws-ticket` 建连，并并发拉取 `GET /v1/conversations/messages` 按 `clientMessageId` 游标去重补发漏掉的文本。 |
| **L2：挂起态断链重建** | 等待 Codex 返回工具结果期间 WS 断开或服务端超时 | 收到 Codex 工具结果时检测到原 WS 已死，自动开启新 `new_task` 会话，将裁剪后的指令 + 最近历史 + 工具调用与本次结果打包（超长走 `/v1/files`）无缝续跑，并打 `x-today-recovery: rebuilt` 响应头。 |
| **L3：可选兜底策略** | 工具调用模型偶发“只说不做”或文本吐出 DSML/XML | 默认关闭、按配置开启：① 保守型 Auto-Pump（仅检测到明确半截停工信号时续推 ≤ 2 次）；② DSML/XML 文本工具调用恢复器。 |

---

## 6. 多账号池、设备池与安全合规设计

### 6.1 账号池与并发控制
* **凭证管理**：支持多账号 JSON/DPAPI 加密池，后台定时任务在 JWT 过期前 10 分钟静默刷新，失败自动降级标记 `auth_expired` 并在健康接口提示重新登录。
* **模型切换互斥锁**：每个账号维护 `modelSwitchLock` + `activeModelId` 缓存。发消息前若目标模型与 `activeModelId` 不同，加锁执行 `PUT /v1/pricing/model-option` → 发起 `POST /v1/messages` → 解锁；多账号场景下路由调度器优先命中「已切好目标模型 + 配额充足 + 非冷却」的账号。
* **Connector 设备池**：每个账号维护最多 `N`（默认 3）台持久化 `linux-connector` 设备，按 `toolsHash` 亲和复用；当两个并发 Codex 会话拥有不同工具集时自动分配不同设备槽位，彻底杜绝并发 `PUT /tools` 相互覆盖。

### 6.2 安全红线与开源合规
* **最小暴露面**：默认仅绑定 `127.0.0.1:8787`，内置本地网关 API Key 校验（可配）。
* **凭据加密与日志脱敏**：在 Windows 上采用当前用户级 DPAPI 加密持久化 `session_token` / JWT；日志层通过统一 redactor 彻底屏蔽 `Bearer`、`Cookie`、`session_token`、`ticket`、`phoneNumber`。
* **开源协议**：项目根目录包含完整 **GNU GPLv3** `LICENSE` 正文，`Cargo.toml` 声明 `license = "GPL-3.0-only"`，确保全新独立实现无第三方不兼容代码拷贝。

---

## 7. 推荐项目目录结构（纯 Rust Cargo 工程）

```text
today-omni-proxy/
├── LICENSE                                  # GNU GPLv3 完整正文
├── Cargo.toml                               # license = "GPL-3.0-only", bin: today-gw
├── Cargo.lock                               # 锁定离线可复现依赖
├── README.md                                # 快速上手、登录、探针、Codex 配置文档
├── today_codex_gateway_engineering_spec.md  # 本项目工程书（Rust 版）
├── src/
│   ├── main.rs                              # 二进制入口（初始化 rustls ring provider 与 tracing，调度 CLI）
│   ├── lib.rs                               # 库导出入口，供集成测试与 E2E 直接复用
│   ├── cli.rs                               # CLI 子命令: serve / login / cookie / import-desktop / status / probe-tools
│   ├── config.rs                            # 环境变量与本地配置加载
│   ├── security/
│   │   ├── mod.rs
│   │   ├── secret_store.rs                  # 原生 Win32 DPAPI (windows-sys) / 跨平台 0600 安全凭据存取
│   │   └── redact.rs                        # 日志敏感字段脱敏器
│   ├── today/
│   │   ├── mod.rs
│   │   ├── constants.rs                     # todayai.cn 端点、版本头、默认超时与国服模型别名表
│   │   ├── auth.rs                          # 手机号 OTP / Cookie / JWT 自动续期 / 桌面端 DPAPI+AES-GCM 只读导入
│   │   ├── account_pool.rs                  # 多账号轮换、额度探测、冷却与账号级模型切换互斥锁
│   │   ├── device_pool.rs                   # linux-connector 注册、设备槽位池、工具目录哈希去重同步
│   │   ├── http_client.rs                   # /v1/messages、/v1/files、/v1/conversations/messages、/ws-ticket
│   │   ├── ws_client.rs                     # tokio-tungstenite 长连接封装、hello 握手、30s 心跳、帧解析
│   │   └── session_actor.rs                 # TodaySessionActor 状态机（120ms 合批、挂起保活、L1/L2/L3 自愈）
│   ├── bridge/
│   │   ├── mod.rs
│   │   ├── types.rs                         # 内部归一化 Request / Event / RecoveryMeta 类型
│   │   ├── tool_mapper.rs                   # codex__ 命名空间、Schema 清洗、custom(apply_patch) 双向转换
│   │   ├── prompt_builder.rs                # 反劫持引导前缀、上下文裁剪、大包转 /v1/files 附件
│   │   └── fallback_parser.rs               # 可选 DSML/XML 文本工具调用兜底恢复
│   ├── server/
│   │   ├── mod.rs
│   │   ├── http_server.rs                   # axum HTTP 服务、本地鉴权、/health、/v1/models
│   │   ├── ui.rs                            # 本地 Web 管理页路由、CSRF/Host 安全守卫与 /ui/api/*
│   │   ├── ui.html                          # 零依赖离线单页中文管理台
│   │   ├── responses_adapter.rs             # 原生 /v1/responses（SSE + 非流式）完整状态机
│   │   └── chat_adapter.rs                  # 兼容 /v1/chat/completions（SSE + 非流式）
│   └── diagnostics/
│       ├── mod.rs
│       └── probe_tools.rs                   # 真实账号端到端原生设备工具自检探针（默认 30s 超时）
└── tests/
    ├── common/
    │   └── mock_today_server.rs             # 完整本地 Mock Today HTTP + WS 服务端（可编程故障注入）
    ├── tool_mapper_test.rs                  # Schema 清洗、custom tool 映射、命名空间往返
    ├── prompt_builder_test.rs               # 413 附件分流、大工具结果头尾裁剪
    ├── account_pool_test.rs                 # 并发切模型互斥锁、JWT 刷新、冷却调度与设备槽位隔离
    ├── ws_recovery_test.rs                  # 非首事件工具不断 WS + 并行合批 + L1 补帧 + L2 会话重建
    ├── responses_tool_loop_test.rs          # /v1/responses 5 轮工具循环 + 并行合批 + custom apply_patch + 非流式
    └── chat_compat_test.rs                  # /v1/chat/completions 流式与非流式工具闭环
```

---

## 8. Codex 接入配置示例（目标成品体验）

网关启动后（默认 `http://127.0.0.1:8787`），只需在 `~/.codex/config.toml` 中**追加**独立供应商配置（不破坏你现有的其他 provider 配置），运行 `codex -c model_provider=today -c model=deepseek-v4.1-flash` 即可一键切换使用：

```toml
[model_providers.today]
name = "Today AI Local Gateway"
base_url = "http://127.0.0.1:8787/v1"
wire_api = "responses"
requires_openai_auth = false
env_key = "TODAY_GW_API_KEY"
```

CLI 与图形化管理工作流：
1. **双击 `today-gw.exe`（无参数启动）**：自动监听 `127.0.0.1:8787` 并在浏览器打开 `http://127.0.0.1:8787/ui` 管理页（启动失败时提示按回车退出，避免闪退），可在页面完成 OTP/Cookie/桌面端导入、额度刷新、探针自检与 Codex 配置复制。
2. `today-gw login`（手机号收验证码登录，或 `today-gw cookie` 粘贴浏览器 Cookie）
3. `today-gw probe-tools`（用真实账号端到端验证线上设备注册、工具上报、WS `invocation.request` 与字符串 `invocation.result` 闭环，默认 30s 超时）
4. `today-gw serve`（启动本地网关并暴露 `/v1/responses` + `/v1/chat/completions` + `/v1/models` + `/health` + `/ui`，可选 `--open-ui` 自动打开管理页）

---

## 9. 分阶段施工里程碑与验收门禁

为降低上游私有协议变动带来的返工风险，建议严格按以下 6 个里程碑推进：

| 阶段 | 交付内容 | 硬性验收门禁 |
| :--- | :--- | :--- |
| **M0：脚手架与线上探针先行** | 初始化纯 Rust GPLv3 工程、原生 Win32 DPAPI 凭据存储、登录 CLI（OTP + Cookie）及 `probe-tools` 探针。 | `cargo check --locked` 通过；若你提供测试账号，实测确认线上 `POST /registry/devices` → `PUT /tools` → `invocation.request` → `invocation.result` 100% 畅通，锁死当前线上精确字段。 |
| **M1：账号池与设备池** | 实现多账号 JWT 自动续期、额度探测、模型切换互斥锁、Connector 设备槽位池与工具哈希去重。 | `cargo test` 覆盖并发多模型切换零竞态、JWT 过期前静默续期、并发不同工具集互不覆盖。 |
| **M2：解耦 Actor 与原生工具核心** | 实现 `ws_client`、`http_client`、`TodaySessionActor`（120ms 并行合批、30s 心跳、20s `invocation.progress`、L1/L2 自愈）。 | Mock E2E 跑通「思考 → 正文 → 2 个并行工具 → 挂起期间不关 WS → 回传结果 → 连续 5 轮工具调用 → 正常收敛」，验证彻底无隐式断链问题。 |
| **M3：Codex 双协议适配器** | 实现 `/v1/responses` 完整 SSE 状态机（含 `function_call`、`custom_tool_call`、`reasoning` 摘要、非流式）与 `/v1/chat/completions`。 | Mock E2E 验证全部 SSE 事件名、`sequence_number` 单调递增、`apply_patch` 自由格式工具闭环、流式/非流式双通。 |
| **M4：抗 413 与鲁棒性加固** | 实现超长上下文 `POST /v1/files` 附件旁路、大工具结果头尾裁剪、可选 DSML 兜底、日志脱敏与完整 README。 | 全部单测 + E2E（`cargo test --locked`）全绿，经异构代码交叉审查无 Blocker 缺陷。 |
| **M5：真机接入 Codex 联调** | 使用你的 Today 账号启动 `today-gw serve`，在真实 Codex 中跑通「读文件 → 跑终端命令 → 改代码补丁」端到端任务。 | Codex 连续多轮工具调用成功完成任务，无 WS 断链、无协议解析报错。 |

---

## 10. 已知上游风险与预案

> [!WARNING]
> **私有协议漂移风险**：Today AI 为闭源商业产品，其 `/registry/devices`、`invocation.result.data` 校验、`x-app-version` 门禁或套餐限额策略随时可能升级。
> * **工程对策**：① 所有协议常量与帧编解码集中在 `src/today/` 隔离，并内置 `TODAY_RESULT_DATA_MODE`、`TODAY_MSG_API_VERSION=v1|v3` 等热切换开关；② M0 先跑 `probe-tools` 拿线上实测包再锁死 M2/M3 细节；③ 保留可选 DSML 文本模式作为紧急降级通道。

> [!NOTE]
> **已拍板落地决策**：
> 1. **开发语言与形态**：采用纯 **Rust**（Edition 2024，`today-gw.exe` 单二进制），纯 CLI 优先（`login` / `cookie` / `import-desktop` / `status` / `probe-tools` / `serve`），保持极简常驻体积；如需本地 Web 管理页可在 M5 后按需增量扩展。
> 2. **施工节奏**：一次性交付 **M0–M4 完整可测纯 Rust 工程**并跑通全部 `cargo test --locked`（含 Mock E2E）与异构代码审查，随后在本机填入 Today 账号执行 `today-gw probe-tools` 与真机 Codex 跑 M5 联调。

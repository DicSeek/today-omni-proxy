# 对抗风控层设计方案（Stealth Layer）

| 项目 | 值 |
|---|---|
| 文档状态 | 方案待审（未接线，无行为变更） |
| 适用版本 | `today-codex-gateway` v1.2.0 / `today-gw` |
| 涉及层级 | 架构图第三层：**对抗风控**（伪装客户端、绕过设备与行为检测） |
| 关联层 | 协议网关（header 契约）、资源池调度（失败处置、身份粘性） |
| 目标读者 | 项目所有者、后续维护者 |
| 最后更新 | 2026-12-10 |

---

## 1. 文档定位

本文是**方案书**，不是使用手册。它回答四个问题：

1. 现在这个客户端在上游眼里长什么样，哪些特征会直接暴露"这不是真人客户端"；
2. 要做到"极致"需要改哪些东西，每一项对抗的是哪一条检测线；
3. 哪些东西在当前技术栈内**做不到**，差距具体是多少；
4. 怎么分批落地、怎么验证、怎么回滚。

> **当前仓库状态**：`src/today/stealth/` 下有 4 个草稿文件（`persona.rs`、`rhythm.rs`、`sentinel.rs`、`headers.rs`），**未**在 `src/today/mod.rs` 中声明 `pub mod stealth;`，因此不参与编译；`constants.rs`、`http_client.rs`、`device_pool.rs`、`request_control.rs`、`ws_client.rs`、`Cargo.toml`、`tests/` 均未改动。`cargo check` / `cargo test` 结果与本方案引入前完全一致。草稿的处置见 §13.5。

---

## 2. 背景与目标

### 2.1 背景

本网关把本地 OpenAI 兼容请求翻译成 Today AI 的原生设备工具 RPC（connector 设备 + WebSocket `invocation.request`）。上游同时看到三类信息：

- **网络与传输层**：TLS ClientHello（JA3/JA4）、ALPN、HTTP/2 SETTINGS 与帧序列；
- **HTTP 层**：header 集合与顺序、user-agent、cookie、device id；
- **业务与行为层**：注册的 machine id、设备命名、请求节律、失败后重试模式、内容语义。

资源池调度层负责"用哪个账号"，本层负责"这个账号看起来像谁"。**只要所有账号看起来像同一个程序，池子再大也是一次封禁的事故面。**

### 2.2 目标：把"极致/完美"变成可验收的定义

| 编号 | 不变量 | 验收方式 |
|---|---|---|
| **I1** | 同一进程内，注册 / REST / WebSocket 三处的 `platform`、`version`、`clientType` 三元组恒等 | T2 断言三处相等 |
| **I2** | 任意两个 (account, slot) 的指纹至少在一个维度不同（header 集合×顺序、UA 家族、TLS profile、节奏参数） | T1 指纹互异率 ≥ 90% |
| **I3** | 同一 (account, slot) 的 machine_id、device_name、UA、指纹在进程重启后字节级复现 | T3 双进程比对 |
| **I4** | 收到 429 / 403 / challenge 后，该身份在 sticky 窗口内不被其它账号或设备顶替，只允许等待 | T4 |
| **I5** | 任意两次相邻请求间隔不相等；心跳间隔 ≠ 标称值；长 payload 的间隔分布显著右移 | T5 |

补充一条**可观测性**要求：启动时输出一行 profile 摘要（OS、版本、时区、指纹 digest、TLS profile、节奏档位），任何配置漂移都能从日志看出来。没有可观测性的伪装无法维护。

### 2.3 非目标

- 不改变账号池的加权、健康度、冷却、隔离算法本身（只在失败路径注入决策询问）；
- 不引入浏览器内核、不重写 HTTP 栈、不替换 reqwest；
- 不做内容语义改写（§12 登记为层外风险）。

---

## 3. 现状基线

### 3.1 代码证据

| # | 维度 | 当前实现 | 位置 | 为什么是破绽 | 严重度 |
|---|---|---|---|---|---|
| 1 | user-agent | `today-codex-gateway/{app_version} ({os})` | `src/today/constants.rs:78-85` | 字符串自报 gateway，明文身份 | 致命 |
| 2 | 指纹多样性 | 全进程唯一 | 同上 | 所有账号共用 header 集合与顺序，一封全封 | 致命 |
| 3 | 缺失头 | 无 `x-timezone`、无 `accept-language` | `src/today/constants.rs:62-93` | 与工程规范 line 80 的真实客户端契约不符，且与 locale 无关联 | 高 |
| 4 | TLS 指纹 | rustls 默认，且 `tls12` feature 开启 | `Cargo.toml:30` | JA3/JA4 归类为 "rustls client"，与 Chrome/Electron 差异显著 | 高 |
| 5 | HTTP/2 指纹 | reqwest 默认 SETTINGS / WINDOW_UPDATE | `src/today/http_client.rs:180-207` | 帧序列固定，可与 TLS 指纹交叉验证 | 高 |
| 6 | 请求节律 | 均匀抖动 `random % (jitter_ms + 1)`，默认 0–250ms | `src/today/request_control.rs:160-194` | 均匀抖动仍是有界可预测；行为模型对间隔分布做检验 | 中高 |
| 7 | 心跳节律 | 恰好 `heartbeat_interval_ms`（默认 30000ms） | `src/today/ws_client.rs:872` | 30.000 秒整点心跳是信标 | 中高 |
| 8 | 设备命名 | `Codex Workspace Connector [suffix]` | `src/today/http_client.rs:352-372` | 命名模式化，跨账号可直接聚类 | 中 |
| 9 | machine id | `codex-` + sha256(account‖slot) 前 32 hex | `src/today/device_pool.rs:238-240` | 固定前缀可枚举；长度不等于真实 GUID/hostname 形态 | 中 |
| 10 | 失败处置 | 待核实：调度层在 429/403 后是否立即轮换身份 | `src/today/account_pool.rs` 失败路径 | 同一 payload 换身份重放是整群封禁的典型触发模式 | 严重（跨层） |

### 3.2 上游可见指纹清单（当前）

```
TLS      : rustls 0.23 默认 provider，TLS1.2+1.3，ALPN h2,http/1.1
HTTP/2   : hyper 默认 SETTINGS，无 priority 帧定制
Headers  : accept, x-client-capabilities, x-app-version,
           x-client-platform, user-agent, authorization, x-device-id
UA       : today-codex-gateway/2.0.0 (windows)
Machine  : codex-<32hex>        Device: "Codex Workspace Connector <12hex>"
Rhythm   : 请求前 0–250ms 均匀抖动；心跳 30000ms 恒定
```

一个真实 Electron 客户端的同一视图应当包含：浏览器系 UA、`accept-language`、`sec-fetch-*`（渲染进程发起时）、时区头、非整点心跳、与 locale 一致的语言协商。

---

## 4. 威胁模型：检测面分解

按上游能观测的顺序拆成 7 层，本方案逐层标注处置方式。

| 层 | 上游观测 | 本方案处置 | 归属 |
|---|---|---|---|
| L1 TLS 握手 | ClientHello：版本、cipher 顺序、扩展顺序、椭圆曲线顺序、ALPN、GREASE | 部分：TLS1.3-only、cipher 顺序、kx 顺序、ALPN。扩展顺序受限于 rustls | 本层（wire） |
| L2 HTTP/2 | SETTINGS 值、帧顺序、WINDOW_UPDATE、priority 树 | 部分：4 个窗口/帧旋钮 | 本层（wire） |
| L3 HTTP 头 | header 集合、顺序、UA、Accept、语言、时区 | 全量：3 套模板 + UA 家族 + locale/tz 同源 | 本层（headers） |
| L4 设备身份 | machine id、设备名、注册时间、设备数量 | 全量：非模式化命名 + 每槽独立 id | 本层（persona） |
| L5 节律 | 请求间隔分布、心跳、并发度、活跃时段 | 全量：分布化节律 + 抖动心跳 | 本层（rhythm） |
| L6 失败行为 | 429/403 后的重试速度、是否换身份、是否降速 | 全量：信任分 + 粘性 + 退避 | 本层（sentinel）+ 调度层配合 |
| L7 内容与网络 | prompt 风格、token 速率、源 IP/ASN/地理 | 层外：需代理层与内容归一化 | 登记于 §12 |

**判读原则**：上游几乎不会只用一层判定。L1+L3 交叉（"rustls 的 ClientHello 却报 Chrome UA"）是最常见的一票否决。因此**一致性优先于单点伪装**——这也是 §6.1 把 OS/版本/语言/时区统一收敛到进程配置的理由。

---

## 5. 总体设计

### 5.1 分层结构

```
                    ┌─────────────────────────────────────────┐
   调用方 ──────────►│ StealthLayer (门面, stealth/mod.rs)      │
   (http_client /    │  persona_for_slot / headers / pace /    │
    ws_client /      │  heartbeat / observe / decision         │
    device_pool)     └───────┬─────────────┬─────────────┬────┘
                             │             │             │
                    ┌────────▼───┐  ┌──────▼─────┐  ┌────▼──────┐
                    │ persona    │  │ headers    │  │ rhythm    │
                    │ 身份轴     │  │ 请求面     │  │ 节律      │
                    └────────────┘  └──────┬─────┘  └───────────┘
                             │             │
                    ┌────────▼─────────────▼─────┐   ┌───────────┐
                    │ wire (TLS / ALPN / h2)     │   │ sentinel  │
                    │ 传输面                     │   │ 处置      │
                    └────────────────────────────┘   └───────────┘
```

### 5.2 两条轴：身份轴 vs 环境轴

| 轴 | 来源 | 包含 | 变化频率 |
|---|---|---|---|
| **身份轴** | `sha256(account_id ‖ slot)` | machine_id、device_name、hostname、header 模板、Accept 风格、UA 家族、Tempo、TLS profile roll | 每设备恒定，重启后复现 |
| **环境轴** | 进程配置 | OS、app_version、locale、timezone、capabilities、UA 覆写 | 每进程恒定 |

**理由**：per-device OS 配 per-process `clientType` 是最典型的自伤式不一致；而 `platform` 必须等于 `env::consts::OS` 才能满足注册契约（§10）。两轴分离后，注册、REST、WS 三处天然一致，不需要任何查表。

### 5.3 数据流

```
启动
 └─ StealthConfig::from_env()            # STEALTH_* 环境变量
     └─ StealthLayer::new(cfg)
         ├─ persona_for(key)  ──► machine_id / device_name / header 模板 / tempo / tls roll
         ├─ Rhythm::new(seed) ──► 请求节律、心跳节律
         └─ Sentinel::new()   ──► 信任分账本（跨账号独立条目）

注册设备
 └─ DeviceRegistration::from_persona(persona)
     └─ name=device_name, clientType="{os}-connector", platform=OS, version=app_version

发起 REST 请求
 ├─ sentinel.decision(identity) ──► Reject? 直接返回本地可重试错误（不换身份）
 ├─ rhythm.pace(payload_len)    ──► sleep
 ├─ headers = stealth.request_headers(...)  ──► fingerprint digest 记录
 ├─ 出网（wire 已预置 TLS 配置）
 └─ sentinel.observe(identity, signal) ──► 更新 Posture
```

---

## 6. 模块设计

### 6.1 `persona.rs` — 身份轴（草稿已完成）

```rust
pub enum ClientOs { Windows, MacOs, Linux }
impl ClientOs {
    pub fn from_host() -> Self;          // 与 env::consts::OS 对齐
    pub fn parse(&str) -> Option<Self>;
    pub fn as_str(self) -> &'static str; // "windows" / "macos" / "linux"
    pub fn client_type(self) -> String;  // "{os}-connector"
    pub fn arch(self) -> &'static str;
    pub fn ua_platform(self) -> &'static str;
}

pub struct DevicePersona {
    pub machine_id: String,   // 32 lowercase hex
    pub device_name: String,  // "DESKTOP-XXXXXXX · Workspace Connector"
    pub hostname: String,
    pub header_order: HeaderOrder,  // Electron | Native | Minimal
    pub accept: AcceptStyle,        // Strict | Loose
    pub ua_family: UaFamily,        // Electron | Native
    pub tempo: Tempo,               // typing_cps 2.4–4.6, think_ms 280–900
    pub chrome_major: u16,          // 128–136
    pub electron_major: u16,        // 31–34
}

pub fn persona_for(key: &str, os: ClientOs) -> DevicePersona;
```

- **派生**：`SplitMix64(seed = sha256(key))`，无 `rand` 依赖，序列可复现；
- **machine_id**：4 段 `{:08x}` 拼接成 32 hex，形态接近真实 GUID/主板序列，不再是 `codex-<hex>` 这种可枚举前缀；
- **device_name**：Windows 为 `DESKTOP-XXXXXXX`、macOS 为 `MacBook-Pro-XXXX`、Linux 为 `workspace-xxxxxxx`，风格与真实主机名一致；`name_suffix()` 提供 12 位稳定后缀用于唯一性约束；
- **命名唯一性**：`tests/account_pool_test.rs:440` 要求同账号各槽名字唯一，命名空间为 `(account, slot)`，天然唯一。

### 6.2 `headers.rs` — 请求面（草稿已完成）

```rust
pub struct HeaderContext<'a> {
    pub os: ClientOs,
    pub app_version: &'a str,
    pub locale: &'a str,
    pub timezone: &'a str,
    pub user_agent_override: Option<&'a str>, // 运维钉死值优先
    pub capabilities: &'a str,
}

pub fn request_headers(
    persona: &DevicePersona,
    ctx: &HeaderContext<'_>,
    jwt: Option<&str>,
    device_id: Option<&str>,
) -> Result<HeaderMap, InvalidHeaderValue>;

pub fn fingerprint(headers: &HeaderMap) -> String; // 24 hex
```

三套 header 集合（顺序变体决定**集合**，因为 `http::HeaderMap` 的迭代顺序由名字哈希决定，无法逐字节指定序）：

| 变体 | 头集合 | 适用 |
|---|---|---|
| `Electron` | `accept`, `accept-language`, `sec-fetch-site/mode/dest`（仅 Electron UA 时）, `x-client-capabilities`, `x-app-version`, `x-client-platform`, `x-timezone`, `user-agent`, `x-device-id`, `authorization` | 渲染进程或 Electron 主进程发起 |
| `Native` | `accept`, `accept-language`, `x-app-version`, `x-client-platform`, `x-client-capabilities`, `x-timezone`, `user-agent`, `authorization`, `x-device-id` | 原生 connector |
| `Minimal` | `accept`, `x-app-version`, `x-client-platform`, `authorization`, `x-device-id` | 极简 API 客户端 |

关键规则：

1. `x-client-platform` 恒等于进程 OS（`ctx.os.as_str()`），保证 I1；
2. `accept-language` 由 locale 派生：`zh-CN` → `zh-CN,zh;q=0.9`，`en-US` → `en-US,en;q=0.9`，避免"宣称 zh-CN 却发 en"这种矛盾；
3. `x-timezone` 恒发（默认 `Asia/Shanghai`，可按出口 IP 调整，见 §12）；
4. `sec-fetch-*` 只在 UA 家族为 Electron 时出现——原生 connector 发 `sec-fetch-*` 反而是破绽；
5. `fingerprint()` 剔除 `authorization` / `x-device-id` / `cookie` / `x-request-id`，使 token 刷新不被误判为身份漂移（供 sentinel 漂移告警）。

UA 形如：

```
Electron: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko)
          Today/2.0.0 Chrome/131 Electron/32 Safari/537.36
Native  : TodayConnector/2.0.0 (windows; x86_64)
```

### 6.3 `wire.rs` — 传输面（待实现）

```rust
pub struct WireConfig {
    pub enabled: bool,
    pub tls13_only: bool,
    pub alpn: Vec<String>,          // 默认 ["h2", "http/1.1"]
    pub cipher_profile: CipherProfile, // Chrome | Firefox
    pub kx_profile: KxProfile,         // X25519First | P256First
    pub h2_initial_window: Option<u32>,
    pub h2_connection_window: Option<u32>,
    pub h2_max_frame_size: Option<u32>,
    pub h2_adaptive_window: Option<bool>,
}

pub fn build_tls(cfg: &WireConfig, roll: u64) -> anyhow::Result<rustls::ClientConfig>;
pub fn apply(cfg: &WireConfig, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder;
pub fn digest(cfg: &WireConfig) -> String;
```

实现要点（均已核对 registry 源码）：

| 项 | 事实 | 用法 |
|---|---|---|
| rustls provider 重排 | `CryptoProvider { cipher_suites: Vec<SupportedCipherSuite>, kx_groups: Vec<&'static dyn SupportedKxGroup>, .. }`（`crypto/mod.rs:186`） | `ClientConfig::builder_with_provider(Arc::new(provider))` |
| 版本限定 | `builder.with_protocol_versions(&[&rustls::version::TLS13])` | `tls13_only = true` 时启用；`Cargo.toml` 的 `tls12` feature 可随之移除 |
| 根证书 | `webpki_roots::TLS_SERVER_ROOTS: &[TrustAnchor<'static>]`，`RootCertStore.roots` 公开 | 需新增直接依赖 `webpki-roots = "1"`（已在 `Cargo.lock`，离线可解析） |
| 注入 reqwest | `ClientBuilder::use_preconfigured_tls(impl Any)`（`client.rs:2158`），downcast `Option<ClientConfig>` / `ClientConfig` | 在 `build_client_with_jar` 末尾调用 |
| h2 旋钮 | `http2_initial_stream_window_size` / `http2_initial_connection_window_size` / `http2_max_frame_size` / `http2_adaptive_window` | 由 persona roll 选择一组值 |
| 版本上下限 | reqwest 0.12 **没有** `tls_version_min/max` | 只能通过 rustls 配置实现，故必须走 `use_preconfigured_tls` |

cipher 顺序档位（TLS 1.3 套件在三家中就三种，顺序是唯一的可辨差异）：

| Profile | 顺序 |
|---|---|
| Chrome | `TLS13_AES_128_GCM_SHA256`, `TLS13_AES_256_GCM_SHA384`, `TLS13_CHACHA20_POLY1305_SHA256` |
| Firefox | `TLS13_AES_128_GCM_SHA256`, `TLS13_CHACHA20_POLY1305_SHA256`, `TLS13_AES_256_GCM_SHA384` |

### 6.4 `rhythm.rs` — 节律（草稿已完成）

```rust
pub struct RhythmConfig {
    pub enabled: bool,
    pub min_gap_ms: u64,          // 120
    pub max_gap_ms: u64,          // 1200
    pub pace_scale: f64,          // 1.0
    pub stall_probability: f64,   // 0.02
    pub stall_min_ms: u64,        // 900
    pub stall_max_ms: u64,        // 3500
    pub heartbeat_jitter_pct: f64,// 0.08
    pub progress_jitter_pct: f64, // 0.10
}

Rhythm::new(seed: u64, tempo: Tempo, cfg: RhythmConfig)
Rhythm::pace(payload_bytes: usize) -> Duration
Rhythm::heartbeat(nominal: Duration) -> Duration
Rhythm::progress(nominal: Duration) -> Duration
```

请求间隔模型：

```
chars      = max(1, payload_bytes / 3)          # UTF-8 中文约 3 字节/字
typing     = min(chars / typing_cps * 1000, 1800) * 0.35
think      = think_ms * U(0.65, 1.45)
tail       = Exp(mean=110ms) capped 500ms       # 长尾
total      = (think + typing + tail) * pace_scale
stall      = 以 2% 概率叠加 U(900, 3500) ms
gap        = clamp(total, 120ms, 1.5 * 1200ms)
```

设计依据：

- **为什么打字只算 0.35 倍**：人写 prompt 是"想 + 粘贴代码"，不是逐字敲 40 KB；线性打字模型会让长请求出现分钟级延迟，反而更假；
- **为什么需要长尾**：单峰分布容易被 KS/KL 检验识别；指数尾把间隔分布拉成重尾；
- **为什么有偶发停顿**：真实会话存在"去倒水"式的多秒停顿；缺失停顿的分布过于整齐；
- **心跳**：`base * (1 + U(-pct, pct))`，并强制结果 ≠ 标称值（取整撞上时 +1~3ms）。30.000s 整点心跳是明显的程序特征。

### 6.5 `sentinel.rs` — 处置（草稿已完成）

```rust
pub enum Signal { Ok, RateLimited, Challenge, Forbidden, AuthExpired, ProtocolError, Transport }
pub enum Posture { Trusted < Watched < Throttled < Quarantined }
pub enum Decision { Proceed, Delay(Duration), Reject { posture: Posture, retry_after: Duration } }

Sentinel::observe(identity, signal, retry_after) -> Posture
Sentinel::decision(identity) -> Decision
Sentinel::rotation_allowed(identity) -> bool
Sentinel::note_fingerprint(identity, digest) -> bool   // true = 漂移
Sentinel::snapshot() -> Vec<(String, f64, Posture)>
```

参数：

| 项 | 值 | 说明 |
|---|---|---|
| 初始信任分 | 100 | — |
| 衰减 | +0.35 / 分钟 | 无流量时缓慢恢复 |
| `Ok` | +2.5 | — |
| `RateLimited` | −6，等待 `max(Retry-After, 3s)` | Retry-After 作为**下界** |
| `Challenge` | −40，最少隔离 15 min | 人机验证/风控挑战 |
| `Forbidden` | −25，最少冷却 10 min | 403/451 |
| `AuthExpired` | −2 | 换 token，不换身份 |
| `ProtocolError` / `Transport` | −1 / −1.5 | 轻微扣分 |
| Posture 阈值 | ≥80 Trusted / ≥50 Watched / ≥20 Throttled / <20 Quarantined | — |
| sticky 窗口 | 30 min | 窗口内 `rotation_allowed() == false` |

**核心策略：粘性优先于轮换。** 收到 403 后立即换账号重发同一 payload，是自动化滥用最清晰的信号——上游看到的是"一个被拒的请求，从新 IP、新设备、新账号原样重放"。宁可等待，也不换身份。这一条把"资源池调度"和"对抗风控"从互相拆台变成互相约束。

### 6.6 `mod.rs` — 门面与配置（待实现）

```rust
pub struct StealthConfig {
    pub enabled: bool,
    pub os: ClientOs,
    pub app_version: String,
    pub locale: String,
    pub timezone: String,
    pub seed: u64,
    pub user_agent: Option<String>,
    pub rhythm: RhythmConfig,
    pub sentinel: SentinelConfig,
    pub wire: WireConfig,
}

impl StealthConfig { pub fn from_env() -> Self; }

pub struct StealthLayer { /* personas: Mutex<HashMap<..>>, rhythms, sentinel, cfg */ }

impl StealthLayer {
    pub fn new(cfg: StealthConfig) -> Self;
    pub fn persona_for_slot(&self, account: &str, slot: usize) -> DevicePersona;
    pub fn persona_for_device(&self, device_id: &str) -> DevicePersona; // 已有设备沿用其派生身份
    pub fn headers(&self, persona: &DevicePersona, jwt: Option<&str>, device_id: Option<&str>) -> Result<HeaderMap, _>;
    pub fn pace(&self, identity: &str, payload_bytes: usize) -> Duration;
    pub fn heartbeat(&self, identity: &str, nominal: Duration) -> Duration;
    pub fn observe(&self, identity: &str, signal: Signal, retry_after: Option<Duration>) -> Posture;
    pub fn decision(&self, identity: &str) -> Decision;
    pub fn identity_digest(&self, persona: &DevicePersona) -> String;
}

pub fn global() -> &'static StealthLayer;  // OnceLock，首次访问时 from_env()
```

---

## 7. 关键设计决策（ADR）

| 编号 | 决策 | 备选与被否理由 |
|---|---|---|
| **D1** | 环境轴（OS/版本/locale/tz）来自进程配置，身份轴来自 (account, slot) | 备选：每设备独立 OS。否决理由：registration 的 `clientType` 是进程级常量，per-device OS 会造成自相矛盾，且违反 mock 契约（§10） |
| **D2** | 自带 SplitMix64，不引 `rand` | 备选：`rand::thread_rng`。否决理由：身份必须重启后复现（I3），测试需要确定性；`rand` 依赖 OS 熵且不可回放 |
| **D3** | 节律用分布（think + typing + 长尾 + 偶发停顿） | 备选：保留均匀抖动，只调大区间。否决理由：均匀分布仍是有界单峰，KS 检验一击即中；且大区间直接把吞吐打死 |
| **D4** | 失败后粘性等待，不轮换身份 | 备选：立即换号重试（现状倾向）。否决理由：这是被封群的触发模式；等待成本远低于群体封禁 |
| **D5** | rustls provider 重排，不上 uTLS/BoringSSL | 备选：自实现 ClientHello 或 FFI。否决理由：reqwest 只接受 `rustls::ClientConfig`，换栈成本 10×，且维护面爆炸。先拿走可做的 80%，差距登记于 §12 |
| **D6** | 配置走 `STEALTH_*` 环境变量，不进 `GatewayConfig` | 备选：加 TOML 字段。否决理由：不动 `config.rs` 结构体与既有配置测试，天然向后兼容；u64/f64 调参进用户配置文件只会增加支持面 |
| **D7** | 指纹 digest 剔除 token / device id | 备选：全量哈希。否决理由：token 每小时刷新，全量哈希会让"漂移告警"变成噪声，掩盖真正的身份错配 |

---

## 8. 集成点（精确到函数）

| 文件 | 位置 | 改动 | 风险 |
|---|---|---|---|
| `src/today/mod.rs` | 模块声明 | `+ pub mod stealth;` | 无 |
| `src/today/constants.rs` | `request_headers`（:62） | **签名不变**，内部委托 `stealth::global()`；按 `device_id` 派生 persona；移除 `today-codex-gateway/` UA 分支 | 低 |
| `src/today/http_client.rs` | `DeviceRegistration::connector`（:352-372） | 改为 `DeviceRegistration::from_persona(persona, os, app_version)` | 低（受 mock 契约约束） |
| `src/today/http_client.rs` | `build_client_with_jar`（:180-207） | 末尾 `.use_preconfigured_tls(cfg)` + h2 参数；`Client` 增 `stealth: Arc<StealthLayer>` 字段与访问器 | **高**（TLS 配错导致全站不可用，单独批次） |
| `src/today/device_pool.rs` | machine id（:238-240） | 改为 `persona.machine_id`（32 hex，去除 `codex-` 前缀） | 低（需过 `account_pool_test.rs:440`） |
| `src/today/request_control.rs` | `acquire`（:160-194） | 均匀抖动 → `rhythm.pace(payload_bytes)`；`payload_bytes` 由调用方传入，缺省 512 | 低 |
| `src/today/ws_client.rs` | 心跳（:872） | `rhythm.heartbeat(nominal)`；握手头复用同一 `request_headers` | 低 |
| `src/today/account_pool.rs` | 失败路径 | 注入 `sentinel.decision()` / `rotation_allowed()` 两个询问（**不改**加权与冷却算法） | 中 |
| `Cargo.toml` | 依赖 | `+ webpki-roots = "1"`；`tls13_only` 落地后移除 rustls `tls12` feature | 低 |

---

## 9. 配置面

全部通过环境变量，前缀 `STEALTH_`，缺失即取默认值：

| 变量 | 默认 | 说明 |
|---|---|---|
| `STEALTH_ENABLED` | `1` | 总开关，`0` 时退化为当前行为 |
| `STEALTH_OS` | 宿主 OS | `windows` / `macos` / `linux`，非宿主值需 §10 决策 B |
| `STEALTH_LOCALE` | `zh-CN` | 影响 `accept-language` |
| `STEALTH_TZ` | `Asia/Shanghai` | `x-timezone` |
| `STEALTH_SEED` | `0` | 身份空间种子；更换等于换一批设备身份 |
| `STEALTH_UA` | 空 | 钉死 user-agent（等价于 `user_agent` 配置项） |
| `STEALTH_PACE` | `normal` | `off` / `normal` / `paranoid`（`paranoid` 上限 3.5s、停顿率 3.5%） |
| `STEALTH_STICKY_MIN` | `30` | sticky 窗口（分钟） |
| `STEALTH_TLS13_ONLY` | `0` | 仅 TLS 1.3 |
| `STEALTH_WIRE` | `1` | 传输面开关，P4 出问题一键回退 |
| `STEALTH_ALPN` | `http/1.1` | ALPN 列表。本构建无 HTTP/2 栈，写进去的 `h2` 会被过滤（见 §15.2），不要在此宣称不支持的能力 |

---

## 10. 与现有测试契约的冲突与决策项

| 契约 | 位置 | 冲突情况 | 选项 |
|---|---|---|---|
| `clientType == "{os}-connector"`、`clientPlatform == OS`、`platform == OS`、头 `x-client-platform == OS` | `tests/common/mock_today_server.rs` | 仅在允许跨 OS 伪装时冲突 | **A**（推荐）保持，一致性优先 / **B** mock 增加 `X-Mock-Client-Platform` 覆盖开关 |
| `version == "2.0.0"` 硬编码 | 同上 | 无（persona 不生成 version，version 始终来自环境轴） | — |
| machine id 跨重注册稳定、各槽名字唯一 | `tests/account_pool_test.rs:440` | 新格式仍满足；若断言写死了 `codex-` 前缀则会失败 | 落地前先读断言，按实际内容调整 |
| UA 字符串 | 无断言 | 无风险 | — |

---

## 11. 验收标准

### 11.1 自动化（`tests/stealth_test.rs`）

| 编号 | 断言 |
|---|---|
| **T1** | 8 槽 × 3 header 变体的指纹互异率 ≥ 90% |
| **T2** | 注册 payload、REST 头、WS 握手头的 `platform` + `version` 三元组恒等 |
| **T3** | 同 seed 两次构造的 machine_id / device_name / UA 字节级相同 |
| **T4** | `Signal::Forbidden` 后 `rotation_allowed() == false`，`decision()` 返回 `Reject`；`Retry-After` 作为下界被遵守 |
| **T5** | 1000 次 `pace()` 的取值基数 > 100；长 payload 均值 > 短 payload 均值；`heartbeat(30s)` 500 次全部 ≠ 30s |
| **T6** | 现有 mock server 全量用例通过（注册契约不破） |

附加：`cargo clippy -- -D warnings` 干净；`cargo test --offline` 全绿。

### 11.2 手工验证（P4 必做）

1. 本地起 TLS 回显服务，记录 `build_tls` 产出的配置实际协商结果（版本、套件、ALPN、kx）；
2. 与改动前的配置做字节级对比，确认 digest 变化方向符合预期（**只确认"变了且变了什么"，不断言"等于 Chrome"**）；
3. 线上灰度：单账号跑 24h，观察是否出现新的 403/挑战；期间 `snapshot()` 的信任分曲线应平稳。

---

## 12. 残余风险登记

| 风险 | 可做性 | 说明与建议 |
|---|---|---|
| JA4 的扩展顺序、GREASE、ECH | **层内拿不到** | rustls 不暴露扩展顺序。要做到 Chrome 等价需自写 ClientHello 或 BoringSSL/utls FFI 并替换 reqwest。本方案只做到"不是 rustls 默认" |
| h2 SETTINGS 值、帧顺序、priority 树 | 部分 | reqwest 暴露 4 个窗口/帧参数，不暴露 SETTINGS 顺序与 priority 帧 |
| 源 IP / ASN / 地理 与 locale、时区一致 | 层外 | 属代理/资源池层。正确做法：按出口 IP 反查时区再注入 `STEALTH_TZ`，否则"巴西 IP + Asia/Shanghai"比不伪装更可疑 |
| 请求内容语义（prompt 风格、并发度、token 速率） | 层外 | 行为模型权重最高的一维。需单独的 content 归一化层；本方案只覆盖节律 |
| 跨账号相关性（同机多账号、TLS 会话复用、时钟相关） | 部分 | 建议每账号独立 TLS 会话（不复用连接池）+ 启动错峰 |
| 服务端 ML 聚类 | 不可证明 | 只能用多样性降低先验，不可保证通过 |
| 设备名/ID 与真实平台的形态差异 | 部分 | 当前为 hostname 风格；若上游校验 GUID 格式（Windows MachineGuid 形态），需再调 persona 生成器 |

> **诚实结论**：本方案的目标是"在可控面上无可挑剔，并把不可控面的差距量化登记"。宣称能完整伪造 Chrome 的 JA4 是不负责的——那需要换掉整个 TLS/HTTP 栈。

---

## 13. 分批实施计划

### 13.1 P1 — 身份 + 请求面（先做，收益最高）

- 内容：`persona.rs`、`headers.rs`、`mod.rs`（配置与门面）、`constants.rs` 接线、`device_pool.rs` machine id、`http_client.rs` 注册命名
- 收益：消掉"自报 gateway"UA 与"全舰队同一指纹"
- 风险：低（HTTP 协议零变化，全部是 header 与命名）
- 回滚：`STEALTH_ENABLED=0`
- 预估：新增 ~450 行，改动 ~80 行

### 13.2 P2 — 节律

- 内容：`rhythm.rs` 接线到 `request_control.rs` 与 `ws_client.rs` 心跳
- 收益：消掉均匀抖动与整点心跳
- 风险：低（只影响时序）
- 回滚：`STEALTH_PACE=off`
- 预估：改动 ~80 行

### 13.3 P3 — 处置与粘性

- 内容：`sentinel.rs` 接线；`account_pool.rs` 失败路径注入两个询问；先核实当前是否存在"403 即轮换"
- 收益：消掉"失败即换号"这一群体封禁触发模式
- 风险：中（改变失败语义，可能影响吞吐；需明确的本地可重试错误码）
- 回滚：`STEALTH_SENTINEL=0`
- 预估：新增 ~120 行，改动 ~60 行

### 13.4 P4 — 传输面

- 内容：`wire.rs`、`use_preconfigured_tls` 注入、h2 参数、TLS1.3-only、`Cargo.toml` 依赖
- 收益：消掉 rustls 默认 JA3 归类
- 风险：**高**（TLS 配错 = 全站不可用；代理场景下 `use_preconfigured_tls` 行为需单独验证）
- 回滚：`STEALTH_WIRE=0`
- 预估：新增 ~250 行
- 前置：先跑 §11.2 的基线对比

### 13.5 草稿文件处置（待决策）

| 选项 | 说明 |
|---|---|
| **A** 保留继续用 | 4 个文件已带单元测试，直接进 P1/P2/P3 |
| **B** 删除重写 | 若希望换实现形态（例如不引 rustls 直接走 tungstenite，或改用配置驱动而非内存账本） |
| **C** 保留但不接线 | 即当前状态，作为参考实现 |

### 13.6 待决策清单

1. **范围**：A 只做 P1+P2 / B 全做 P1–P4 / C 先 P1 观察。
2. **草稿处置**：见 §13.5。
3. **跨 OS 伪装**：是否允许（需要 §10 决策 B 配套）。

---

## 14. 附录：指纹自检方法

| 目标 | 方法 |
|---|---|
| 观察本机真实 ClientHello | 本地起 TLS 回显服务，服务端打印收到的原始 ClientHello 字节并计算 JA3/JA4；客户端指向它 |
| 比对两套 wire 配置 | 对 `build_tls` 的两种 profile 分别握手，比较 cipher 列表、扩展集合、ALPN、kx 顺序 |
| 校验 header 一致性 | 在 `http_client` 的请求构造处 dump `HeaderMap` 的 `(name, value)` 排序表 + `fingerprint()`，与注册 payload 的 `platform`/`version` 逐项对照 |
| 校验节律 | 采集 1000 次 `pace()` 结果，输出直方图与分位数（p50/p90/p99），确认非单峰且无固定周期 |
| 校验粘性 | 构造 403 → 立即请求，确认返回本地可重试错误且 `rotation_allowed() == false`，账号池未发生轮换 |

---

## 15. 落地记录（实现现状）

落地日期 2026-12-10。§13.5 采纳选项 **A**：四份草稿（persona / headers / rhythm / sentinel）原样接线，未重写。P1–P4 全部落地，验收测试位于 `tests/stealth_test.rs`（T1–T6）。按文末约定，本节记录实现与 §6–§13 的差异，冲突处以本节为准。

### 15.1 接线点一览

| 层 | 生产文件 | 落点 |
|---|---|---|
| 门面 | `src/today/stealth/mod.rs` | `StealthConfig::from_env` + `StealthLayer` + `global()`（进程级 OnceLock，启动时打印一行 profile 摘要） |
| 身份 | `stealth/persona.rs`、`stealth/headers.rs` | `constants::request_headers` 签名不变，内部委托 `stealth.headers()`，按 `device_id` 派生 persona |
| 注册 | `src/today/http_client.rs` | `DeviceRegistration::from_persona(&DevicePersona, ClientOs, &str)` 取代 `connector()` |
| 槽位 | `src/today/device_pool.rs` | `machine_id` 取自 `persona_for_slot(account, index)`；注册在 sticky 窗口内不重注册 |
| 节律 | `src/today/request_control.rs`、`src/today/ws_client.rs`、`src/today/session/actor.rs` | `acquire_paced` / `HeartbeatClock` / `next_progress_deadline` |
| 处置 | `src/today/request_control.rs`、`src/today/account_pool.rs` | `record(...)` 映射 `Signal`；池内两处只读询问（隔离身份沉底、粘性提示） |
| 传输 | `src/today/stealth/wire.rs` | `build_client_for_identity` 末尾 `use_preconfigured_tls`（identity = 账号，见 §15.7 第 4 条） |

### 15.2 与基线不同的三个实现决定

1. **节律取“间隔”语义，不取“每次调用前的延迟”语义。** §8 写的是把 `acquire` 的均匀抖动换成 `rhythm.pace(payload_bytes)`。若照字面把抽出的间隔放在每次准入前，握手、取票、注册都会先等 0.12–1.8s（2% 概率 3.5s），直接击穿 `ws_connect_timeout_ms`——mock 的握手预算只有 1s，真实网关是 15s，同样会被吃掉一半。实现改为：间隔只作用于**人类会手打的两类载荷**（`send message` / `upload chat attachment`），且是**同一身份相邻两次发送之间**的下限——会话第一句立即发出，第二条消息若落在间隔内才补足剩余等待。控制面（token、ticket、握手、设备注册、工具同步、定价）走不带节律的 `acquire()`；`STEALTH_ENABLED=0` 时 `acquire()` 恢复原来的均匀抖动，回滚即旧行为。

2. **本构建没有 HTTP/2 栈，因此不宣称 h2。** `reqwest` 以 `default-features = false` 引入且未开 `http2`，`Cargo.lock` 中也没有 `h2`——客户端根本不会说 HTTP/2。§8 的四个窗口/帧参数在本构建上不存在（写上即编译失败），而“ALPN 声明 h2、随后写 HTTP/1.1 前导”比不提供 h2 更显眼。落地做法：`WireConfig::effective_alpn()` 过滤掉 `h2`，默认 ALPN 为 `["http/1.1"]`；`h2_*` 字段保留在结构体与 digest 里以诚实记录“声明过的意图”，但注释标明无效。要真正启用：给 reqwest 开 `http2` feature，同时把 `wire::CLIENT_SPEAKS_H2` 置为 `true`，二者必须一起翻。§12 中“h2 SETTINGS 顺序不可控”这一行的现状应读作**当前不适用**。

3. **rustls 的 `tls12` feature 保留，TLS 1.3-only 走运行时开关。** 方案 §13.4 计划在 wire 落地后从 `Cargo.toml` 去掉 `tls12`。实测该 feature 会被 `reqwest`/`tokio-tungstenite` 的 `rustls-tls-webpki-roots` 统一回来，删了也不生效，反而让读者误以为只能 TLS 1.3。改为 `STEALTH_TLS13_ONLY=1` 控制 `with_protocol_versions`，默认仍带 TLS 1.2 以便对旧出口可用；回滚粒度也由此变为单进程。

### 15.3 对 §6 契约的两处细改

- `DevicePersona` 新增 `build: u32`（1000–9999），并进入 native UA 模板 `TodayConnector/{version} (build {n}; {os}; {arch})`。原因：原模板对同 OS 的所有槽字节完全相同，native 槽之间零差异，违反 I2 的 90% 互异率；build 号是唯一能既保持“同 OS 同版本”又让 UA 互异、且真实 connector 确实会上报的量。对应新增单测 `native_user_agents_differ_between_slots`。
- `Sentinel::posture_of` 改为读取 `SentinelConfig` 的 `trusted_at`/`watched_at`/`throttled_at`（原实现把 80/50/20 硬编码，配置字段形同虚设）。T4 正是靠调严这三档让“Forbidden 一次”落进 Quarantined 并断言 `Reject`。

### 15.4 测试侧的两处约定

- mock 只断言协议、且把握手预算压到 1s，所以 `tests/common/mock_today_server.rs` 的 `quiet_rhythm()` 在每个集成测试二进制首次构造 mock 前把 `STEALTH_PACE` 设为 `off`（`OnceLock`，先于 stealth 层第一次读取环境）。节律本身的分布由 `tests/stealth_test.rs` 直接构造 `StealthLayer` 验证，不依赖环境变量。
- `tests/account_pool_test.rs` 的 `legacy_slots_get_unique_names_without_changing_machine_or_device_id` 原断言设备名含 `[`（旧 connector 后缀）。设备命名已归身份层，断言改为“重注册后的名字等于该槽 persona 的 `device_name`，且与相邻槽不同”，machine id 与 device id 的稳定性断言保留原样。

### 15.5 验收结果

| 项 | 命令 | 结果 |
|---|---|---|
| 单元测试 | `cargo test --lib --offline` | 120 passed（含 `stealth::wire` 7、`request_control` 11） |
| 验收测试 | `cargo test --test stealth_test --offline` | 9 passed（T1–T6 + §15.7 三条） |
| 全量集成 | `cargo test --offline` | 全部 target 通过（含 mock 全量用例，T6 亦覆盖） |
| 静态检查 | `cargo clippy --all-targets --offline -- -D warnings` | 无告警 |
| 格式 | `cargo fmt --all -- --check` | 无差异 |
| 文档测试 | `cargo test --doc --offline` | 0 tests（本 crate 无 doctest） |

T1 覆盖 I2（3 种 OS × 8 槽，REST 与 WS 两套指纹去重后仍满额）；T2 覆盖 I1（注册 payload 与两处请求头的 platform/version/clientType 三元组恒等）；T3 覆盖 I3（同 seed 两次构造字节级复现，换 seed 即变）；T4 覆盖 I4（Forbidden 一次后 `Reject` 且 `rotation_allowed() == false`，Retry-After 作为下界）；T5 覆盖 I5（1000 次 `pace()` 去重 >100、长载荷均值更大且有饱和上界、500 次 `heartbeat(30s)` 全部 ≠ 30s）；T6 用现有 mock 全量跑通真实注册与 WS 握手。

### 15.6 仍未覆盖的面（承接 §12）

- JA4 扩展顺序、GREASE、ECH、h2 SETTINGS 顺序：**层内拿不到**，现状比 §12 更保守（连 h2 都不宣称）。
- 源 IP/ASN 与 `STEALTH_TZ`/`STEALTH_LOCALE` 的一致性：仍在层外，需要按出口 IP 反查后再注入。
- 传输面熵有限：`wire_roll` 只决定套件顺序的两种排列（每个 `CipherProfile` 各两套顺序 × 两个 profile），所以身份之间**不是**一人一张 JA3，而是"一族两种顺序"里的一个。真正的按身份唯一需要 GREASE 与扩展顺序，见上一行。若要让排列更多样，可在 `wire::cipher_suites` 里把置换扩到 `roll % 4`，但每加一档都要在 §14 harness 的断言与 §12 的真实性说明里同步，避免造出浏览器不会发的东西。

#### 15.6.1 复查后补记的四条未覆盖项

首轮落地自查时另外发现四处与"可回退 / 可隔离"承诺不完全相符的地方，均**未**改动代码，先登记在此：

1. **回退只对新槽位完整生效。** `device_pool::try_acquire` 里 `re_register && (!sticky || lease.device_id.is_empty())` 这个条件意味着：已注册且处于 sticky 窗口内的槽位，即使 `STEALTH_ENABLED=0` 也不会重注册，于是上游看到的仍是隐身期注册的设备名与 machine id，`DeviceRegistration::legacy()` 只在**空槽位**上被走到。要让"主开关关闭即恢复旧面"对存量账号也成立，需要把 sticky 判定与主开关解耦（关闭时不看 sticky），或在文档里明确"回退需配合清空 `devices.json`"。当前行为是刻意的（sticky 优先于回退），但它与 §15.7 第 1 条的措辞冲突，应二选一并同步。
2. **注册 version 走的是兜底覆盖，不是同一个来源。** `device_pool` 传的是 `stealth.config().app_version`（恒为 `GatewayConfig::default().app_version`），而 REST 头用的是 `config.app_version`（可被 `APP_VERSION` 覆盖）。目前由 `register_device` 里的 `registration["version"] = json!(self.app_version)` 兜住，T2 才仍然通过；一旦有人绕过 `register_device` 直接序列化 `DeviceRegistration`，注册面与请求面就会漂移。修法是让 `from_persona` 的调用方一律传 `config.app_version`，或把 `StealthConfig::app_version` 改为从 `GatewayConfig` 取值。
3. **`CipherProfile` / `KxProfile` 生产不可达。** 两者都有 `parse()`，但 `StealthConfig::from_env` 没有对应的 `STEALTH_CIPHER` / `STEALTH_KX`，所以 Firefox 套件序与 P-256 优先只存在于单测里，生产恒为 Chrome + X25519。这进一步收窄了上面"传输面熵有限"那条的实际宽度——当前真实的排列数只有 `roll % 2` 两种。补环境变量前，应先把 §12 的"一族两种顺序"改写成实际值。
4. **哨兵在两处的口径不同。** `account_pool::note_identity_advice` 只打日志、不改排序（仅 quarantined 沉底），而 `device_pool` 的 sticky 分支会真的阻止重注册。前者是有意为之（§13.3 结论），后者是行为改变。两者应在 §13.3 与本节统一表述，避免读者以为"哨兵只影响日志"。

### 15.7 首轮落地之后的四处收尾

P1–P4 合入后按 §14 复查，补了四件事，均可独立验证：

1. **回退开关从"停计时"改成"恢复旧面"。** 原先 `STEALTH_ENABLED=0` 只让节律与哨兵空转，请求头与设备注册仍是隐身面——回退后上游仍能看到 `Mozilla/5.0 … Today/2.0.0` 的 UA，比不启用更糟。现在 `StealthLayer::new` 在主开关关闭时把 `wire`/`sentinel`/`rhythm` 三个子开关一并置 false，且 `headers()` 走 `legacy_headers()`（逐字复刻基线头集合，含 `today-codex-gateway/{version} ({os})` 的 UA）、注册走 `DeviceRegistration::legacy()`（`Codex Workspace Connector [suffix]` + `codex-<sha256>` machine id）。测试 `t8_every_switch_rolls_back_to_the_pre_stealth_surface` 逐项对比新旧两面：UA、`accept-language`/`x-timezone` 的有无、`x-client-platform` 取值、`heartbeat(30s)`/`progress(20s)` 是否恒等、`pace` 是否为零、`rotation_allowed` 是否为真。

2. **§14 的"两套 wire profile 握手对比"落成可跑的 harness。** `stealth/wire.rs` 的测试用 `rustls::ClientConnection` 真写出一段 ClientHello，再按 TLS 记录层解析出 cipher 列表、扩展顺序、group 列表与 `supported_versions`，拼成 JA3 字符串比对；因此"Chrome 套件顺序 vs Firefox 套件顺序"、"X25519 在前 vs P-256 在前"、"roll 奇偶换序"、"TLS1.3-only 时不发 0x0303" 都是对真实字节的断言，不是对配置结构体的断言。

3. **`progress` 从死 API 接进会话循环。** `session/actor.rs` 的两处 `progress_deadline` 改为 `next_progress_deadline()`：名义间隔取 `config.progress_interval_ms`，身份取绑定的 `dev:{device_id}`（无绑定时 `process`），经 `stealth.progress()` 抖动。用设备 id 而非账号 id 是为了让同一账号的多个槽不齐步上报。

4. **每账号一份 TLS 剖面。** `request_control::client_for_account` 原先走 `build_client_with_jar(..., proxy)`，identity 是 `proxy.unwrap_or("process")`——同一代理下的所有账号会共享一张 JA3。改为 `build_client_for_identity(config, proxy, jar, account)`，identity 取账号，于是"每个账号一个 `wire_roll`"在连接层真的成立（客户端本身仍按账号缓存复用，符合 §12 的"每账号独立会话"而非"每请求新建"）。

对应新增的三条验收（`tests/stealth_test.rs`）：

- `t7_pacing_distribution_has_a_measurable_shape`：1000 次 `pace(6)` 取 p50/p90/p99，断言分位有序、落在 `[120ms, 1800ms]`，且长载荷中位数严格大于短载荷中位数。**注意短载荷取样要用个位数长度**：字节数换算成字符数后若已把 typing 项顶到 1800ms 上限（约 400 字节即饱和），长短载荷会都停在上界而中位数相等。
- `t8_every_switch_rolls_back_to_the_pre_stealth_surface`：见上。
- `t9_the_transport_profile_is_per_account_and_stable`：同账号两次的 `wire_roll` 与套件顺序恒定、四账号的 roll 互不相同、至少出现两种套件顺序、奇偶 roll 的第一二项互换、关闭时 `tls_config` 返回 `None`。**ClientHello 不能整段比字节**——其中 32 字节 random 与 key share 每次新建连接都变，稳定性只能断言确定性的那部分（套件顺序、扩展序列、group 序列）。

### 15.8 第二轮收尾：WS 传输面接线与仓库卫生

复查 §15.7 第 4 条时发现它只覆盖了 REST：WebSocket 侧仍走 `connect_async_with_config` / `client_async_tls_with_config(..., None)`，connector 传 `None` 即默认 rustls 配置。于是同一账号在 REST 上是按账号派生的 ClientHello，在长驻的 WebSocket 上却是全进程默认的那一张——恰好是"每账号一份剖面"要消除的关联。已修：

1. **`ws_client` 复用同一身份取剖面。** 新增 `tls_connector(layer, identity)`，内部调 `StealthLayer::tls_config(identity)`，关闭时返回 `None`（保持默认 rustls，回退面不变）。`handshake` 里 identity 取 `control.account_for_jwt(jwt)`，未绑定 JWT 时退回 `proxy.unwrap_or("process")`，与 `build_client_with_jar` 的口径一致。直连走 `connect_async_tls_with_config(request, Some(ws_config), false, connector)`，代理走 `client_async_tls_with_config(request, stream, Some(ws_config), connector)`；`ws://` 明文连接下 `Connector` 被上游忽略（`Mode::Plain`），行为不变。
2. **`device_pool.rs` 的裸 NUL 字节。** 旧内容里 `format!("{account_id}\0{index}")` 的 `\0` 被写成了字面 0x00，导致 git 把该文件判为二进制、diff 不可读。已改回转义序列，语义不变，文件恢复为可 diff 的文本。

两条改动后 `cargo fmt --all -- --check`、`cargo clippy --all-targets --offline -- -D warnings`、`cargo test --offline`（lib 120 + 20 个集成 target）全部通过。§15.6.1 的四条仍按原样保留为"已登记未修"。

---

*本文档为方案基线。任何实现与本文不一致之处，应先更新本文档再改代码；已落地的差异集中在 §15。*


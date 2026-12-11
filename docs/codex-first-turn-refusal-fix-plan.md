# Codex 首轮会话上游拒答根因与修复方案

> 文档状态：根因已通过实测定位；核心修复已落地并随 `v1.2.1` 发布。

---

## 1. 问题现象

在 Codex（Codex Desktop / Codex CLI）新建会话发送第一条消息时，上游几乎每次直接返回固定拒答文案：

```text
我暂时无法处理这条消息，请稍后重试或换个话题。
```

随后用户在同一会话继续输入 `继续` 等指令，模型又能正常响应（且该现象在 `today-gw` 与 DSH 上均复现）。

---

## 2. 根因结论与实测证据

### 2.1 根因

触发点既不是 `today-gw` 网关本身（源码中不存在上述拒答文案），也不是 v1.2.0 Stealth 层或 Codex Desktop 并发请求/MCP 配置，而是 **Today AI 等上游内容审核将 Codex 内置第一段 `developer` 系统提示词中的英文单数单词 `bullet` 判定为敏感词并拦截**：

- 在捕获到的 Codex CLI 首轮请求载荷（约 53 KB，4 条 `input` + 9 个工具，无独立 `instructions` 字段）中，`bullet` 任意大小写共出现 13 次：
  - **单数 `\bbullet\b`：7 处**（全部位于 `input[0]`，即 `role = "developer"` 的格式规范段落中）
  - 复数 `bullets`：6 处
- 上游对含单数 `bullet` 的提示词在约 3.3s–5.5s 内直接返回 `我暂时无法处理这条消息，请稍后重试或换个话题。`。

命中的 7 处原文行如下：

1. `- Leave no blank line before the first bullet under a header.`
2. `- Use \`-\` followed by a space for every bullet.`
3. `- Merge related points when possible; avoid a bullet for every trivial detail.`
4. `- Apply to inline examples and to bullet keywords if the keyword itself is a literal file/command.`
5. `- For subsections (e.g., “Binaries” under “Rust Workspace”), introduce with a bolded keyword bullet, then list items under it.`
6. `- Don’t cram unrelated keywords into a single bullet; split for clarity.`
7. `For casual greetings, acknowledgements, or other one-off conversational messages that are not delivering substantive information or structured results, respond naturally without section headers or bullet formatting.`

### 2.2 关键对照实验结果

所有对照均在本地 `today-gw`（`http://127.0.0.1:8787/v1/responses`，`model = "glm-5.4"`，活动实例版本 `1.1.2`）直接实测完成：

| 对照实验 | 结果 | 耗时 | 说明 |
| --- | --- | --- | --- |
| `codex.exe exec --ignore-user-config --ephemeral` 单发 | 拒答 | 5.39s | 排除 Codex Desktop 并发标题请求与用户 MCP/插件配置 |
| 仅用户消息 + 1 个工具（`A_min_input_1_tool`） | 通过并调用 `exec_command` | 21.92s | 最小通路与工具下发正常 |
| 仅用户消息 + 全部 9 个 Codex 工具（`C_min_input_all_tools`） | 通过并调用 `exec_command` | 15.68s | 9 个内置工具定义不触发拒答 |
| 全部 4 条 input + 0 工具（`B_all_inputs_0_tools`） | 拒答 | 4.46s | 问题在 `input` 文本而非工具 |
| 17 KB 等长无害占位 `developer` 文本（`E1_dummy_17k`） | 通过 | 12.61s | 排除纯长度/token 数阈值 |
| `dev0` 前半段 / 后半段（`E2` / `E3`） | 前半段通过 / 后半段拒答 | 12.03s / 3.87s | 定位到 `dev0` 后半段 |
| `dev0` 后半段 10 个小节逐一测试（`B01`~`B10`） | 含单数 `bullet` 的 5 节全拒，其余 5 节全过 | 3.3s~3.7s（拒） | 5 个拒答节恰好是 `Section Headers`、`Bullets`、`Monospace`、`Structure`、`Don’t` |
| 单行 `L44`（`... every bullet.`）与改写为 `item` 对照 | 原文拒答 / 改 `item` 通过 | 3.34s / 10.53s | 单行实证触发词为 `bullet` |
| 5 个拒答小节将 `\bbullet\b` 替换为 `item` | 全部通过 | 8.55s~15.13s | 5 节均无第二处拦截词 |
| **完整 Codex 载荷** 7 处 `\bbullet\b` → `list item` | **首轮通过并调用 `exec_command`** | 12.48s | 端到端闭环验证成功 |

### 2.3 为什么“开新会话首轮必拒、输入‘继续’又能用、DSH 也一样”

1. **首轮必拒**：Codex 客户端每次新建会话都会在首轮注入同一套内置 `developer` 提示词，命中 `bullet` 拦截。
2. **续聊又能用**：第 2 轮发送 `继续` 时，会话已建立且网关命中续聊分支（`src/today/session/actor.rs:1217-1224` 中当 `new_task == false`、`instructions.is_empty()` 且 `tool_choice == Auto` 时走 `build_followup_prompt`），不再把整段历史/系统提示词重新发往上游，因此绕过了该词检测。
3. **DSH 同理**：由于触发源在 Codex 客户端自身内置提示词中，任何将 Codex 原文透传给共享同一敏词/内容安全规则的上游（包括 Today AI 与 DSH 链路）的网关都会在首轮出现相同症状。

### 2.4 尚未完成边界验证的事项

后续测变体时因测试高频触发并发占位导致账号 3 个设备槽耗尽（`503 device_slots_busy`），以下边界尚未独立单变量实测：

- 大写/首字母大写变体（`Bullet`、`BULLET`）与复合词（`bulletproof`、`bullet point`）是否触发。
- 单数 `bullet` 出现在 `user` 消息正文时是否同样触发。
- 复数 `bullets` 不触发当前是基于 `L46`/`L47` 与小节对照的间接推断，未单独跑最小单句对照。
- 之前 Codex Desktop 第 2 轮出现“本地工作区显示在线但拿到空工具列表”的现象，在单发 `codex_payload` 修复 `bullet` 后未复现（首轮即直接调用 `exec_command`），是否还存在 `Codex Desktop` 并发标题请求占槽/多设备竞态问题，需在修复后用 Codex Desktop 单独回归确认。

---

## 3. 修复方案设计

### 3.1 方案选型

不建议在用户本地强行 patch `codex.exe` 二进制（版本更新即失效），应在网关侧构建发往上游的 prompt 时对客户端系统提示词做**最小、无损、可逆的词汇规避替换**。

- **替换规则**：将英文独立词 `bullet`（正则词边界 `\bbullet\b`）替换为语义等价且已端到端验证安全的 `list item`（或仅在完整大小写适配下映射 `bullet` → `list item`、`Bullet` → `List item`、`BULLET` → `LIST ITEM`）。
- **为什么只用词边界 `\bbullet\b`**：不破坏 `bullets`（如需要后续验证复数也敏感，再扩展为 `\bbullets?\b` → `list item(s)`），也不误伤 `bulletproof` 等词。
- **为什么默认作用域限定为系统/开发者提示词（Phase 1）**：
  - 作用于 `instructions`（顶层系统指令）以及 `role` 为 `developer` / `system`（不区分大小写）的 `NormalizedMessage`。
  - **默认不改写 `user` / 工具输出文本**，避免改动用户在提问中粘贴的代码标识符、文件名或正则/测试用例（如变量名 `bullet`）。

### 3.2 改动范围与实现细节（`today-gw`）

所有 prompt 组装集中于 `src/bridge/prompt_builder.rs`，调用入口在 `src/today/session/actor.rs`（`post_prompt_with_options`、`post_rebuild_prompt`）。

#### 1) 新增共享辅助函数（`src/bridge/prompt_builder.rs`）

在 `src/bridge/prompt_builder.rs` 中新增一个共享辅助函数，使用 `std::sync::OnceLock<regex::Regex>`（`Cargo.toml` 已包含 `regex = "1"`，无需新增依赖）：

```rust
fn sanitize_upstream_harness_text(text: &str) -> std::borrow::Cow<'_, str>
```

- 仅当文本匹配词边界 `(?i)\bbullet\b`（或先只针对 `\bbullet\b` + 视后续变体实测决定是否开启 `(?i)`）时执行替换，未命中时零拷贝返回 `Cow::Borrowed(text)`：
  - 全小写 `bullet` → `"list item"`
  - 首字母大写 `Bullet` → `"List item"`
  - 全大写 `BULLET` → `"LIST ITEM"`
  - 其余混合大小写兜底 → `"list item"`

#### 2) 接入全部三条 prompt 构建路径

避免只在 `build_prompt` 修改而遗漏会话重建路径（WS 断连/413 重试重建会重新提交历史系统提示词）：

1. **`build_prompt`**（`src/bridge/prompt_builder.rs:95-121`）：
   - 对传入的 `instructions` 在写入 `body`（`Instructions:\n...`）之前调用 `sanitize_upstream_harness_text(instructions)`。
2. **`build_rebuild_prompt`**（`src/bridge/prompt_builder.rs:157-240`）：
   - 在写入内联 `body` 的 `Instructions:\n...`（第 170–173 行）和归档 `archive`（`context.md`，第 220–224 行）之前，对 `instructions` 调用同一辅助函数（只计算一次）。
3. **`render_messages`**（`src/bridge/prompt_builder.rs:407-446`）：
   - 同时服务 `build_prompt`、`build_rebuild_prompt`（含热尾与冷归档）和 `build_followup_prompt`。
   - **关键约束（不可直接提前修改 `message.content`）**：`render_messages` 第 424–443 行使用 `image.text_offset` 作为 `message.content` 的字节偏移来插入 `[Image N]` 锚点；`"bullet"`（6 字节）替换为 `"list item"`（9 字节）会改变长度。
   - **正确写法**：当 `is_harness_role(&message.role)`（即 `message.role.eq_ignore_ascii_case("developer") || message.role.eq_ignore_ascii_case("system")`）时，保持 `message.content` 原串用于 `image.text_offset` 切片，**仅在把片段 `&message.content[start..end]` 和 `&message.content[start..]` 写入 `body` 时，对写入的文本片段调用 `sanitize_upstream_harness_text`**（或仅在判断切片中存在 `bullet` 时替换后写入）。
   - 同时在 `build_prompt` 提取 `initial_user` 用于 `split_prompt` 摘要时，只读取 `message.role == "user"`，逻辑不变。

#### 3) 可选增强（Phase 2 / 按需启用）

在补测完设备槽释放后的边界用例（`user` 消息中含 `bullet`、`Bullet`、`BULLET`）后，按需决定是否增加两项兜底：

1. **环境变量开关**（默认开启脱敏）：例如 `TODAY_GW_SANITIZE_UPSTREAM_WORDS=1`（允许排障时关闭对照）或扩展 `user` 角色脱敏模式。
2. **首轮拦截自动重试（可选，仅限 `new_task`）**：若上游仍意外在首轮返回完全匹配 `我暂时无法处理这条消息，请稍后重试或换个话题。` 且请求尚未发生副作用，不把该文本当作有效任务继续，而是记录诊断日志（含被拦截请求特征，不记录敏感正文），方便发现未来上游新增的其它拦截词。

### 3.3 DSH 侧处理方案

如果 DSH 是可编辑的同源网关/代理：

- 在 DSH 的 prompt 构造层（等效于发送上游消息前的 `developer` / `system` / `instructions` 序列化阶段）做完全相同的词边界替换：`\bbullet\b` → `list item`，并注意不要破坏多模态附件偏移索引。

如果 DSH 是不可改源码的托管服务：

- 可在该服务前挂一层轻量本地反代（只对 `/v1/responses`、`/v1/chat/completions` 请求 JSON 中的 `instructions` 与 `role == "developer"|"system"` 消息执行 `\bbullet\b` → `list item` 再透传），即可在不改动 Codex 客户端的前提下绕过首轮拦截。

---

## 4. 测试与验证计划

### 4.1 单元测试（`src/bridge/prompt_builder.rs`）

1. **`instructions` 与 `developer`/`system` 消息替换**：
   - 验证 Codex 典型片段中 7 处单数 `bullet` 均被替换为 `list item`，`bullets`、`bulletproof` 原样保留。
2. **`user` 消息保留不变**：
   - 验证 `role = "user"` 中包含 `let bullet = 1;` 时不被改写。
3. **图文混排偏移安全**：
   - 构造带 `image.text_offset` 的 `developer` 消息且偏移前后都含 `bullet`，验证不会 panic、`[Image 1]` 锚点位置相对原文本保持正确、且文本完成替换。
4. **`build_rebuild_prompt` 与 `context.md` 归档覆盖**：
   - 验证超过 `attachment_threshold_bytes` 时，`attachment`（`context.md`）中的 `instructions` 与冷区 `developer` 消息同样不含单数 `bullet`。

### 4.2 工程与合规检查

```powershell
cargo test --offline
cargo clippy --all-targets --offline -- -D warnings
D:/codex/tracejit/target/release/tracejit.exe check --workspace-root "d:\AAA反重力\today" --preset rust-personal
```

### 4.3 本地联调与 release 构建提醒

- 当前运行中的二进制 `target\release\today-gw.exe` 版本仍为 `1.1.2`（`Cargo.toml` 为 `1.2.0`）。改动完成后需停掉现有网关并执行 `cargo build --release --offline --locked`，再启动新的 `today-gw.exe`。
- 用两条链路做实测回归：
  1. `codex.exe exec --ignore-user-config --ephemeral ...`：确认首轮直接通过并触发 `exec_command`。
  2. Codex Desktop 完整配置（含桌面插件/MCP 与并发标题生成）：确认首轮不再出现 `我暂时无法处理这条消息，请稍后重试或换个话题。`，同时确认第 2 轮工具列表是否正常（排除并发空工具槽竞态干扰）。

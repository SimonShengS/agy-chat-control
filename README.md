<p align="center">
  <img src="assets/logo.png" width="128" height="128" alt="agy-chat-control logo" />
</p>

<h1 align="center">agy-chat-control</h1>

> **Turn one Google Antigravity App conversation into a master controller that can drive other existing conversations and automatically collect their replies.**
>
> **让一个 Google Antigravity App 会话成为「主控会话」，向其他已有会话发送指令并自动回传执行结果。**

[English](#english) | [简体中文](#简体中文)

---

<a id="english"></a>

## English

### Background & Motivation

In Google Antigravity App today, an agent conversation can:
- start a brand-new conversation (`ConversationService/CreateConversation`), and
- inspect other conversations' metadata and transcripts (`GetConversation` + `transcript.jsonl`),

yet it has **no built-in tool to send follow-up messages into another independent, already-running or idle top-level conversation** (the built-in `send_message` tool is scoped to parent/child subagents and `/swarm` boards).

When you maintain multiple specialized long-lived conversations in a project (e.g., a backend session, a frontend session, a test/QA session, or a research session) and want **one conversation to act as a master controller / orchestrator**—dispatching instructions to existing conversations while preserving their accumulated context & prompt cache, then automatically receiving their results back—there was no turnkey solution.

`agy-chat-control` bridges this gap cleanly using **100% official Antigravity App mechanisms** (MCP stdio Server + SQLite WAL queue + Plugin Sidecar invoking native `agentapi send-message`), with **zero third-party Python dependencies** (pure Python 3.13 standard library).

### Core Features

- **Dual Delivery Modes (`--as-user` toggle)**:
  - `as_user=true` *(default)*: Delivered via Sidecar `agentapi send-message --as-user` (`<USER_REQUEST>` in the target conversation), optionally overriding `--model`. **Recommended by default—especially when the master conversation acts on behalf of the user to manage, instruct, or drive other conversations** (highest instruction compliance, with full audit trail via `[agy-chat-control req=<id>]`).
  - `as_user=false`: Delivered as an agent `SYSTEM_MESSAGE` with optional `--title`. Both modes work for simple information passing; use `as_user=false` when you want pure status/FYI notifications without polluting the target's human chat bubbles, or when you intentionally want a lower-authority notice that won't override the user's original instructions in the target conversation.
- **Automatic Reply Capture & Reactive Callback (`auto_reply=true` by default)**:
  - Non-blocking enqueue: the master conversation finishes its turn immediately and wakes up reactively when the target finishes—no polling loops or shell `sleep`.
  - **Full reply restoration**: Automatically restores host-truncated `PLANNER_RESPONSE` entries from `transcript_full.jsonl` and archives the full reply to `~/.gemini/antigravity/agy-chat-control/replies/<message_id>.md`.
  - **Prompt-injection boundary**: Callbacks are always delivered back to the master conversation as a `SYSTEM_MESSAGE` (never `--as-user`), wrapping target title and reply excerpt inside explicit `<<<BEGIN_UNTRUSTED_RELAY_REPLY>>>` ... `<<<END_UNTRUSTED_RELAY_REPLY>>>` markers.
- **Production-Grade Reliability & Guardrails**:
  - **Default same-project isolation**: Blocks cross-project sends (and empty `project_id`) unless `allow_cross_project=true` is explicitly passed; re-verifies project scope fail-closed before outbound delivery and callback.
  - **Competing-input attribution (`ambiguous` protection)**: Injects a leading `[agy-chat-control req=<id>]` correlation marker and refuses to misattribute a reply if a human interrupts the target conversation concurrently.
  - **Symmetric per-recipient serialization & non-blocking Sidecar**: Serializes both outbound requests and inbound callbacks per actual recipient conversation, drains occupancy safely after completion/cancellation/timeout, and runs CLI calls on a bounded worker pool so slow calls never block heartbeats or other conversations.
  - **Bidirectional crash recovery (zero auto-resend)**: Reconciles interrupted sends/callbacks against Sidecar `events/*.json` and recipient transcripts; unconfirmed deliveries transition to `delivery_unknown` / `callback_status=unknown` rather than blindly re-executing tasks.
  - **Anti-loop & idempotency**: Server-managed `parent_message_id` hop limit (`max_hops=2`), sliding-window pair rate limit, and `(from_id, request_id)` semantic conflict detection.
  - **Windows native execution**: Resolves and invokes `language_server.exe agentapi` directly with `shell=False` (avoiding `agentapi.bat` / `cmd.exe` 8,191-char limit and quoting hazards).

### Architecture

```text
Master Conversation A (Agent)
   │  1) MCP: send_to_conversation(from_id, to_id, message, as_user=true, auto_reply=true)
   ▼
MCP Stdio Server (src/mcp_server.py, UTF-8 NDJSON)
   │  2) Validate types / project scope / hop budget / Sidecar health → enqueue (SQLite WAL)
   ▼
SQLite WAL Store (~/.gemini/antigravity/agy-chat-control/relay.db)
   │  3) Non-blocking 0.5s Sidecar loop (bounded worker pool)
   ▼
Sidecar Daemon (src/relay_daemon.py)
   ├─ Deliver: wait recipient IDLE (0.75s) → snapshot baseline → native `agentapi send-message`
   ├─ Observe: locate attributed input marker → wait final PLANNER_RESPONSE + IDLE (1.0s)
   │           restore full content via transcript_full.jsonl → save replies/<id>.md
   └─ Callback: wait master A IDLE → push `[agy-chat-control cb=<id>]` as SYSTEM_MESSAGE
```

### Installation

#### Prerequisites
- **Google Antigravity App** (Desktop — Sidecars run in Antigravity App only, not in Antigravity CLI)
- **Python 3.10+** (tested on Python 3.13)

#### Install / Sync Locally

```bash
git clone https://github.com/SimonShengS/agy-chat-control.git
cd agy-chat-control
python scripts/sync_plugin.py
```

`scripts/sync_plugin.py` copies the plugin into `~/.gemini/config/plugins/agy-chat-control/` and automatically stamps your local absolute Python executable path into the deployed `mcp_config.json` and `sidecars/control/sidecar.json` (safe to re-run in place even while the Sidecar is running on Windows).

#### Verify Installation
1. In **Antigravity App**, open **Plugins > Installed** and confirm **AGY Chat Control** (`agy-chat-control`) is enabled (if it doesn't appear immediately, refresh or restart Antigravity App once).
2. In any conversation, ask the agent:
   > *"Check `agy-chat-control` status and list conversations in this project."*
3. You should see `sidecar.alive: true` and the list of same-project conversations.

### MCP Tools Reference

| Tool | Purpose | Key Parameters |
|---|---|---|
| `list_conversations` | Discover candidate target conversations | `from_conversation_id` *(req)*, `query`, `include_cross_project=false`, `include_subagents=false`, `include_archived=false`, `limit=20` |
| `send_to_conversation` | Queue a message to another conversation (non-blocking) | `from_conversation_id` *(req)*, `to_conversation_id` *(req)*, `message` *(req)*, `as_user=true`, `model=""`, `title=""`, `auto_reply=true`, `allow_cross_project=false`, `timeout_sec=600`, `reply_max_chars=4000`, `request_id=""`, `parent_message_id=""` |
| `get_relay_status` | Inspect relay status, callback status, reply & Sidecar health | `from_conversation_id` *(req)*, `message_id=""`, `include_full_reply=false`, `limit=10` |
| `cancel_relay` | Cancel a queued relay or stop waiting for reply callback | `from_conversation_id` *(req)*, `message_id` *(req)* |

### Usage Examples (Master Controller Prompts)

- **Drive another conversation and get results back**:
  > *"List conversations in this project, find the 'Backend API' conversation, ask it to run the unit tests and summarize any failures, and report back to me once it finishes."*
- **Switch to agent notification mode (`as_user=false`, fire-and-forget)**:
  > *"Send a non-blocking agent notification (`as_user=false`, `auto_reply=false`) to conversation `<id>` letting it know the schema migration is merged."*
- **Cross-project coordination**:
  > *"With `allow_cross_project=true`, ask the 'Docs' conversation `<id>` in our docs project to update the changelog for v0.2 and send the diff summary back here."*

### Configuration (Optional Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `AGY_CHAT_CONTROL_DATA_DIR` | `~/.gemini/antigravity/agy-chat-control` | Shared SQLite DB & reply archive directory |
| `AGY_CHAT_CONTROL_MAX_HOPS` | `2` | Maximum chained relay hops via `parent_message_id` |
| `AGY_CHAT_CONTROL_QUEUE_TIMEOUT_SEC` | `1800` | Max seconds a queued relay waits for a busy target |
| `AGY_CHAT_CONTROL_RATE_LIMIT_WINDOW_SEC` | `300` | Sliding rate-limit window per `(from_id, to_id)` |
| `AGY_CHAT_CONTROL_RATE_LIMIT_MAX_SENDS` | `10` | Max sends per pair within the rate-limit window |

### Known Limitations & Notes

- **Antigravity App only**: Sidecars only execute in Antigravity App and only for global plugins under `~/.gemini/config/plugins/`.
- **Initialized targets only**: Brand-new 0-turn empty conversations are rejected by default; initialize the target with at least one turn first.
- **Target permissions still apply**: Actions inside the target conversation obey its own project's permission policy (if set to `request-review`, it may pause for human approval).
- **Development & tests**: Run `python -m unittest discover -s tests -v`.

---

<a id="简体中文"></a>

## 简体中文

### 背景与动机

在当前的 Google Antigravity App 中，一个会话已经可以：
- 创建新会话（`ConversationService/CreateConversation`），并
- 查看其他会话的元数据与聊天记录（`GetConversation` + `transcript.jsonl`）；

但**缺少把消息发给另一个独立已有会话并驱动其继续工作的内置能力**（内置 `send_message` 工具仅限父子 subagent 或 `/swarm` 内部成员使用）。

当你习惯在项目里同时维护多个长期专职会话（比如：一个主控会话 + 一个后端会话 + 一个前端会话 + 一个测试/调研会话），希望**把其中一个会话当作「主控（Master Controller）」**来调度其他已有会话（复用它们已有的上下文与 Prompt Cache）、并在对方完成后**自动把结果回传给主控会话**时，原生接口并不能直接满足。

`agy-chat-control` 完全基于 **Antigravity App 官方机制**（MCP stdio 服务端 + SQLite WAL 队列 + 插件 Sidecar 调用原生 `agentapi send-message`）实现了这条闭环，且**纯 Python 3.13 标准库编写，零第三方依赖**。

### 核心功能

- **支持 `--as-user` 双模式切换**：
  - `as_user=true`（**默认推荐**）：由 Sidecar 调用 `agentapi send-message --as-user`，以真实用户发言形态（`<USER_REQUEST>`）驱动目标会话，支持按次指定 `--model`，同时保留 `[agy-chat-control req=<id>]` 与数据库完整追溯记录。**日常默认使用此模式，尤其适合主控会话代替用户管理、下发任务和驱动其他会话**（模型指令服从度最高）。
  - `as_user=false`：以 agent `SYSTEM_MESSAGE` 形态发送，支持自定义 `--title`。如果只是传递信息两种模式都可用；当你只想发纯进度通知/提醒、不想污染目标会话的人类用户发言记录，或刻意以低权重外部通知避免覆盖目标会话中原有人类指令时，可选用 `as_user=false`（插件的自动回传同样固定采用此模式）。
- **自动抓取结果并回传主控会话（默认 `auto_reply=true`）**：
  - 非阻塞入队：主控会话发完即可结束当前轮次，等待目标跑完后由 Sidecar 自动唤醒汇报，无需循环轮询或 `sleep`。
  - **完整回复还原**：自动通过同目录 `transcript_full.jsonl` 还原被宿主截断的长回复，并将完整正文落盘至 `~/.gemini/antigravity/agy-chat-control/replies/<message_id>.md`。
  - **抗提示注入边界**：自动回传固定以 `SYSTEM_MESSAGE` 发回主控会话（绝不使用 `--as-user` 伪造用户气泡），并将目标标题与回复摘要统一包裹在 `<<<BEGIN_UNTRUSTED_RELAY_REPLY>>>` ... `<<<END_UNTRUSTED_RELAY_REPLY>>>` 不可信数据边界内。
- **工程级可靠性与安全护栏**：
  - **默认同项目隔离**：默认只允许同 Project 内通信（两端 `project_id` 均为空时也会拒绝），跨项目需显式传 `allow_cross_project=true`；投递与回传前均执行 fail-closed 二次项目复核。
  - **竞争输入归属保护（防人类插话误归属）**：每条出站消息头部注入唯一 `[agy-chat-control req=<id>]` 标记；若投递前后存在未完成的人类插入输入或转录损坏，自动判定 `ambiguous` 绝不回传错误正文。
  - **按实际接收方统一串行 + 非阻塞 Sidecar**：出站请求与自动回传按实际接收会话统一排队占用，并在完成后/取消/超时后走安全 drain 释放；CLI 调用运行在有界线程池中，单个慢调用不会阻塞心跳或其他会话。
  - **双向崩溃恢复（未知绝不重发）**：重启时结合 Sidecar `events/*.json` 与双方转录对账，无法证明是否受理时落入 `delivery_unknown` / `callback_status=unknown`，防止重复执行真实操作。
  - **防死循环与幂等去重**：服务端沿 `parent_message_id` 强制跳数上限（默认 `max_hops=2`）、滑动窗口频控，以及 `(from_id, request_id)` 语义冲突检测。
  - **Windows 原生调用**：直接解析并 `shell=False` 调用 `language_server.exe agentapi`，彻底绕开 `agentapi.bat` / `cmd.exe` 的 8191 字符限制与转义坑。

### 安装与部署

#### 环境要求
- **Google Antigravity App**（桌面端；Sidecar 仅在 App 中运行，纯 CLI 不运行 Sidecar）
- **Python 3.10+**（已在 Python 3.13 验证）

#### 一键同步安装到本机全局插件目录

```bash
git clone https://github.com/SimonShengS/agy-chat-control.git
cd agy-chat-control
python scripts/sync_plugin.py
```

`scripts/sync_plugin.py` 会把插件同步到 `~/.gemini/config/plugins/agy-chat-control/`，并自动将当前 Python 绝对路径写入部署后的 `mcp_config.json` 与 `sidecars/control/sidecar.json`（支持 Windows 下在 Sidecar 运行期间直接原地热同步更新）。

> **更新 Sidecar 代码后**：如 Sidecar 已在后台运行，在 Antigravity App 的 **Plugins > Installed** 中关闭再开启一次 **AGY Chat Control** 即可重启加载新代码。

#### 验证是否安装成功
1. 打开 Antigravity App 左侧 **Plugins > Installed**，确认 **AGY Chat Control** (`agy-chat-control`) 处于启用状态（首次安装若未立刻出现，刷新或重启一次 App）。
2. 在任意会话中直接对 Agent 说：
   > 「用 `agy-chat-control` 查一下 Sidecar 状态，并列出当前项目下的会话」
3. 返回 `sidecar.alive: true` 及同项目会话列表即说明全部就绪。

### MCP 工具一览（4 个精简工具）

| 工具名 | 作用 | 核心参数 |
|---|---|---|
| `list_conversations` | 发现可发送的目标会话 | `from_conversation_id`（必填）, `query`, `include_cross_project=false`, `include_subagents=false`, `include_archived=false`, `limit=20` |
| `send_to_conversation` | 向目标会话入队发消息（非阻塞） | `from_conversation_id`（必填）, `to_conversation_id`（必填）, `message`（必填）, `as_user=true`, `model=""`, `title=""`, `auto_reply=true`, `allow_cross_project=false`, `timeout_sec=600`, `reply_max_chars=4000`, `request_id=""`, `parent_message_id=""` |
| `get_relay_status` | 查询投递/回传状态、完整回复与 Sidecar 健康度 | `from_conversation_id`（必填）, `message_id=""`, `include_full_reply=false`, `limit=10` |
| `cancel_relay` | 撤回未投递的排队消息，或停止继续监听回传 | `from_conversation_id`（必填）, `message_id`（必填） |

### 典型使用方式（主控会话示例）

- **主控派活 + 自动回收结果（默认 `as_user=true`, `auto_reply=true`）**：
  > 「查一下这个项目里叫『后端开发』的会话，给它发消息让它跑一遍单测并汇总失败原因，等它跑完把结果汇报给我。」
- **切换为 agent 通知模式（`as_user=false`，单向不等待）**：
  > 「用 `as_user=false`、`auto_reply=false` 给会话 `<id>` 发一条通知，告诉它接口字段已经合并。」
- **跨项目协作（显式放行）**：
  > 「开启 `allow_cross_project=true`，给文档项目里的会话 `<id>` 发消息让它根据本次改动更新 CHANGELOG，并把结果回传回来。」

### 可选环境变量配置

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `AGY_CHAT_CONTROL_DATA_DIR` | `~/.gemini/antigravity/agy-chat-control` | SQLite 队列与回复存档共享目录 |
| `AGY_CHAT_CONTROL_MAX_HOPS` | `2` | 通过 `parent_message_id` 级联发送的最大跳数 |
| `AGY_CHAT_CONTROL_QUEUE_TIMEOUT_SEC` | `1800` | 目标持续忙碌时的最大排队等待秒数 |
| `AGY_CHAT_CONTROL_RATE_LIMIT_WINDOW_SEC` | `300` | 单对 `(from_id, to_id)` 频控滑动窗口（秒） |
| `AGY_CHAT_CONTROL_RATE_LIMIT_MAX_SENDS` | `10` | 窗口内允许的最大发送次数 |

### 边界与注意事项

- **仅支持 Antigravity App 全局插件**：Sidecar 不会在纯 CLI 或工作区 `.agents/plugins/` 下启动。
- **目标需为已初始化会话（≥1 轮）**：0 轮空会话默认拦截，请先发首条消息初始化后再中继。
- **目标会话权限策略照常生效**：若目标项目权限设为 `request-review`，遇到高危命令仍会等待你手动点确认。
- **本地运行测试**：`python -m unittest discover -s tests -v`。

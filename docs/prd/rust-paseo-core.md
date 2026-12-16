# rust-paseo 核心兼容版 PRD（纯 Rust 高并发 Paseo）

- **版本**：v1.0
- **日期**：2026-12-08
- **状态**：已获用户授权立项（核心兼容版，沿用 `rust-atool` 并行开发工作流）
- **协议对照基线**：跟随最新 `@getpaseo/{cli,client,protocol,relay,server}` 与官方 `https://app.paseo.sh`（当前 **v0.21.0**，独立只读对照副本位于 `/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/`；宿主机 `/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/` v0.18.2 仅作向后兼容只读参考，严禁覆盖生产安装）

---

## 1. 背景与目标

### 1.1 问题根因（2026-12-07/08 实测）
- 原版 Node.js `@getpaseo/server` 在 4 核主机高并发并行开发负载下出现严重事件循环阻塞：
  - 单小时处理 4,881 次短连接 WS 握手（约 1.35 次/秒），产生 **379 次 `ws_slow_request`**，最慢单次请求卡顿 **877 秒（14.6 分钟）**；
  - 50+ 个 worktree 导致 `WorkspaceGitWatcherSubscriptionTimeoutError` 降级轮询；
  - `~/.paseo/creations/` 持续积压 9,172+ 文件无自动清理；
  - 客户端（`https://app.paseo.sh` 经 `yalerx.culab.top` 中继）频繁转圈超时。

### 1.2 产品目标
构建纯 Rust、原生多线程 Tokio 异步驱动的 `rust-paseo`（`paseo-daemon` + `paseo` CLI），作为最新 `@getpaseo`（当前 **v0.21.0**，向下兼容 v0.18.2）的**核心兼容高性能平替**：
1. **官方客户端零改造兼容**：完整兼容 `https://app.paseo.sh` Web/App 客户端握手、协议消息与 `yalerx.culab.top` / `pd-*.culab.top` 中继 Noise E2EE 加密通道。
2. **高并发不卡死**：多线程 Tokio + 分片并发状态表 + 有界异步 Git 池 + 流式广播，50 并发短/长连接压测下 P99 延迟 **< 50ms**（原版 >10s–877s），常驻空闲 RSS **< 35 MiB**，CLI 冷启动 **< 15ms**。
3. **存储平滑兼容与自我清理**：兼容 `~/.paseo/` 核心 JSON 结构（`config.json`、`daemon-keypair.json`、`server-id`、`local-credential`、`agents/`、`projects/{projects,workspaces}.json`），并内置 `creations/` TTL 自动回收与索引缓存。
4. **核心开发工具链覆盖**：完整支持 `pi`（第一优先级）、`claude`、`codex`、`antigravity`（`agy`）四大 Agent Provider、Workspace/Project/Worktree/Git Diff、原生 Rust PTY 终端，以及全套常用 `paseo` CLI 子命令。

---

## 2. 范围界定

### 2.1 In-Scope（核心兼容版）
| 模块 Crate | 核心职责 | 对照来源 |
| :--- | :--- | :--- |
| `paseo-protocol` | WS Hello/Auth 握手、全量核心请求/响应/事件 JSON Schema（`agent.*`、`workspace.*`、`project.*`、`terminal.*`、`git.*`、`host.*`、timeline、streaming delta、receipts）与兼容性 golden tests | `@getpaseo/protocol` |
| `paseo-relay` | Noise 握手、对称/加密状态机、`EncryptedChannel`、`protected-records`、Base64 线缆帧与中继自动重连心跳 | `@getpaseo/relay` |
| `paseo-storage` | 兼容 `~/.paseo/` 的配置加载、原子持久化、内存索引缓存、agent timeline 分片存储、`creations/` 幂等锁与自动 TTL 清理 | `@getpaseo/server/dist/server/server/agent/agent-storage.js` 等 |
| `paseo-git` | 有界异步 Git 仓库/Worktree/Branch/Status/Diff 服务与防风暴去抖缓存（彻底替代易超时的 chokidar/watcher 降级风暴） | `@getpaseo/server/.../diff`, `worktree`, `workspace-git-service` |
| `paseo-pty` | 纯 Rust 原生 PTY 终端会话管理（创建、输入、resize、流式输出、优雅清理，替代 Node `terminal-worker.mjs`） | `@getpaseo/server/dist/server/terminal` |
| `paseo-providers` | `pi`（JSON/RPC 流式、thinking/model/provider、rollover 兼容）、`claude`（stream-json、权限模式）、`codex`、`antigravity`（`agy --print stream-json` 原生流式协议、启动前权限策略、会话恢复/effort/mode/models 目录探测；`agy acp` 交互式权限留作后续演进）四大 Provider 适配器与进程组级安全清理 | `@getpaseo/server/.../agent/providers/{pi,claude,codex}` + 本机 `agy` CLI（只读 `--help`/`models` 契约） |
| `paseo-daemon` | 多线程 Tokio WS 服务（直连 + Unix Socket + Relay E2EE）、AgentManager 状态机、事件广播扇出、Provider 目录刷新防并发风暴、优雅停机与孤儿清理 | `@getpaseo/server/.../agent/agent-manager.js`, `websocket` |
| `paseo-cli` | 纯 Rust `paseo` 单二进制 CLI：`run`、`ls`、`logs`、`inspect`、`send`、`stop`、`archive`、`workspace`、`project`、`daemon`、`status`、`host`、`import`（`--json`/`--format`/`--host`/`--home`），并支持低开销直连/Unix Socket 复用 | `@getpaseo/cli` + `@getpaseo/client` |

### 2.2 Out-of-Scope（本阶段明确不做）
- `speech` / `dictation`（语音合成与听写）
- `browser-tools`（内置浏览器自动化）
- `plugins`（JS 插件市场运行时）
- `web-ui`（内置静态网页，统一使用官方 `https://app.paseo.sh`）
- `omp` / `opencode` 冷门 Provider

---

## 3. 架构与关键性能要求

1. **零全局大锁**：Agent 状态、Timeline 环形缓冲、Workspace 缓存按 ID 分片（`DashMap` / per-agent `RwLock`），单 Agent 慢盘或慢 Git 绝不阻塞 `project.list`、`fetch_agents` 或其他客户端心跳。
2. **中继与远端客户端高优先级通道**：Relay 控制帧与 `app.paseo.sh` 活跃会话独立任务调度，不被本地高并发 CLI 轮询饿死。
3. **单次并发去重（Singleflight）**：对 `provider catalogue refresh`、`git status`、`project.list` 实施时间窗缓存与 Singleflight 合并，彻底消灭数百次重复 `spawn pi` 与 Git 扫描风暴。
4. **安全隔离**：
   - 所有开发/单元测试/压测一律使用隔离临时 `--home` 与临时端口，严禁触碰宿主机生产 `~/.paseo/` 或 `127.0.0.1:6767`。
   - 与原版 Node `paseo` 对拍（Differential Oracle）：同一份测试向量分别跑原版 `@getpaseo` 与 `rust-paseo` 校验协议字段、Noise 密文互通、CLI `--json` 输出等价性。

---

## 4. 验收标准

1. **协议与加密互通验收**：`paseo-relay` 与 `@getpaseo/relay`（Node 真实模块）双向 Noise 握手与加解密互测 100% 通过；`@getpaseo/client` 连接 `rust-paseo` Daemon 能完成 `hello`、列项目、建 Agent、发消息、读 Timeline、停/归档完整闭环。
2. **CLI 兼容验收**：`rust-atool` 监督器调用的全部 `paseo` 子命令（`run`、`ls`、`logs --json --tail`、`inspect --json`、`send`、`stop`、`archive`、`workspace ls/archive`、`project ls/delete`、`status --json`）经自动化契约测试全绿。
3. **官方客户端真机/网页验收**：在独立隔离端口/临时配置下，通过 `app.paseo.sh` + 自建 Relay 完成连接、对话、流式输出与终端操作，无转圈卡死。
4. **高并发压测验收**：模拟 50 并发客户端 + 每秒 20 次短连接轮询 + 10 活跃流式 Agent 持续压测 5 分钟：0 崩溃、0 孤儿泄漏、WS 请求 P99 < 50ms、RSS 稳定无持续增长。

---

## 5. 需求变更决议与未决事项

### 5.1 W2.3 Antigravity (`agy`) Provider 范围决议（2026-12-09 用户已确认）
- **上游协议事实**：官方 [Headless mode](https://antigravity.google/docs/cli/headless/#unsupported-messages) 明确 `agy --print --input-format stream-json --output-format stream-json` 不支持 `control_request` / `control_response`（发送即报错并退出 2），且 schema 不保证思考正文输出。
- **已确认范围**：本阶段 W2.3 按 `agy --print stream-json` 原生协议能力收口：
  1. 权限通过启动前策略（`--mode` / `--dangerously-skip-permissions`）决定，公开能力边界、明确拒绝不支持的轮中权限回复，并对 `result.denied_actions` 映射策略拒绝事件；
  2. 取消通过关闭会话 + 进程组优雅终止实现，并支持通过保存的 `ResumeHandle` 在新进程恢复会话；
  3. 仅当上游返回可选扩展字段 `thinking_delta` 时透传思考文本，不从 token 计数伪造思考正文；
  4. `agy acp`（stdio JSON-RPC）transport 及其轮中交互式权限审批与同进程协作取消，列为后续独立演进项，不阻塞本阶段 W2.3 验收与合入。

### 5.2 协议基线升级至跟随最新版本（v0.21.0，2026-12-11 用户已确认）
- **变更背景**：`rp-4c-cutover-readiness-pack` 验收官方在线站点 `https://app.paseo.sh` 时，线上页面与 npm `@getpaseo/*` `latest` 已升级至 **v0.21.0**；继续钉死 v0.18.2 导致 `app.paseo.sh` 因缺少 `paseo.bearer` WebSocket 子协议回选、`projectAdd` 与 `stableProjectIdentity` 能力宣告而阻塞项目添加与页面全生命周期验收。用户已明确指示「直接 follow 最新版本」。
- **隔离只读基线**：在不触碰宿主机生产 Node Paseo（v0.18.2）与 `~/.paseo/` 的前提下，于 `/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/paseo-0.21.0`（软链 `target/upstream-ref/latest`）维护独立只读 `@getpaseo/cli@0.21.0` 对照副本（含 `protocol`/`relay`/`client`/`server`/`cli`）。后续若上游发布更高版本，按相同方式更新独立对照副本并同步差异。
- **v0.18.2 → v0.21.0 协议与传输增量（0 项移除，`WS_PROTOCOL_VERSION = 1`，全量向后兼容）**：
  1. **托管 Web UI 与浏览器握手（`rp-3g-hosted-client-compat` 已实现）**：WebSocket Upgrade 按规范回选 `paseo.bearer.*` 子协议；实现并宣告 `projectAdd` 与 `stableProjectIdentity`（稳定 `prj` ID、精确子目录项目身份与 workspace/Agent 引用）。
  2. **Relay 加密通道传输（`@getpaseo/relay@0.21.0` `secure-channel.js`）**：当协商启用 `binaryCiphertext` 时，所有受保护密文帧（无论明文为 UTF-8 文本还是二进制）均以二进制 WebSocket 帧发送，而非仅对二进制明文发送二进制帧；同时保持对 v0.18.2 客户端的兼容互通。
  3. **核心协议 Schema、Daemon RPC 与能力标志增量（由 `rp-3h-latest-v021-compat` 对齐，严格按实际实现宣告，不伪造未实现能力）**：
     - `fetch_workspace_request` / `fetch_workspace_response`
     - `workspace.archive.list.request` / `workspace.archive.list.response`（`workspaceArchiveList`、`archivedAgentsFilter`）
     - `agent.queue.promote.request/response`、`agent.queue.withdraw.request/response`（`agentMessageQueue`、`AgentQueueCollection`）
     - `agent.provider.switch.request/response`、`provider_switch`（`providerSwitching`）
     - `agent.timeline.rewind`（`timelineRewindOperations`）
     - `daemon.auth.password.set.request/response`（`daemonPasswordManagement`）
     - `connectedClients`、`discoveryQuery`、`daemonToolsConfig`、`toolPolicyEvaluation`、可选 `frameCodecs` 与 `workspace.script.tunnel.open/close`（按核心范围实现后再宣告）
     - 保持 §2.2 Out-of-Scope 红线：`plugin.set_required.request`、`pluginRequired`、`pluginRegistryScorecards` 与 `speech`/`browser-tools` 仍不实现、不宣告。
- **2026-12-13 核心兼容版收口与 Wave 11 剥离决议（方案 A，用户授权）**：
  - `rp-3h-latest-v021-compat`（固定提交 `8308467`，详见其专属 PRD §67）按已实测并真实开放的核心 v0.21.0 能力收口合入：Relay v0.21.0 `binaryCiphertext`、v0.21.0 Protocol Schema + v0.18.2 向下兼容、`fetch_workspace`、`workspaceArchiveList`、`archivedAgentsFilter`、`ownedSubscriptions`、`connectedClients`、`agentMessageQueue`、`nonAgentMessageQueue`、`daemonPasswordManagement`、`providerSwitching`（含 `expectedProvider` 防陈旧写与崩溃安全 redo）。
  - `rp-4c-cutover-readiness-pack`（固定提交 `dc0a147`）合入 `rp-3i` 与 `rp-3h` 后，同步修复官方 `app.paseo.sh`（v0.21.2）实测发现的终端 `defaultColors` / `palette` 兼容与 `workspaceTerminals`/`terminal-restore-modes`/`terminal-size-ownership` 能力宣告，在 direct 与 protected Noise E2EE Relay 双模式下 100% 通过官方页面 6 步全生命周期（项目添加、Agent 创建、流式对话、终端命令执行与 `59 136 → 40 90` 窗口缩放、运行中中断与归档、重载重连），全量合入 `pi-dev/merge-integration-main`（`ff0aa60`）。
  - 未开放的长尾特性（公开 `timelineRewindOperations`、完整 Claude 子 Agent 卡片/跨 turn 后台生命周期、`discoveryQuery`、`daemonToolsConfig`、`toolPolicyEvaluation`、可选 `routedNetworkTunnel`）严格保持 `feature=false` 不虚报。
- **2026-12-14 Wave 11 增强与全量收口（24/24 代码子任务合入 `main`）**：
  - `rp-3j-directory-subscriptions-and-prompt-limit`（`67e8e6b`）：补齐目录快照/订阅/释放（解决 `app.paseo.sh` 新连入客户端侧边栏空白）并将初始 Prompt 有界上限从 16 KiB 放宽至 1 MiB（`directorySync` 仍保持关闭）。
  - `rp-3k-frame-codecs-negotiation`（`bcddc26`）：实现 v0.21 `frameCodecs`（`deflate-raw` / opcode `0x31`）与 `binaryChunkingV1` 在直连与受保护 Relay 上的协商、分片与旧版回退，通过 Node 对拍与全量回归。
  - `rp-3l-workspace-script-tunnels`（`1b72070`）：实现 v0.21 `workspace.script.tunnel.open/close` 与授权策略边界（`workspaceScriptTunnels` 仅对已授权配置会话宣告），通过离线 v0.21 SDK 回归。
  - `rp-1f-pty-pid-handoff`（`4c3cc1b`）：修复 `paseo-pty` 取消创建测试偶发读取空 PID 竞态，不改生产实现。

### 5.3 割接前未决事项
- 正式将宿主机 `127.0.0.1:6767` 从 Node Paseo 切换至 `rust-paseo` 前，需由用户单独确认灰度切换窗口与回滚预案（本阶段仅构建、对拍验证与隔离实测，不触碰生产 Daemon）。

### 5.4 日志 tail 与 projected 时间线条数契约（bug-20261216-a3a006）

- **现场与根因**：`logs <agent-id> --tail 18` 在 `HistoryReader::accept_page` 将 `entries.len()` 与请求 `limit` 作硬比较。v0.21.0 `TimelineProjection.selectTail`（本机只读基线 `server/.../agent/timeline-projection.js`）及 Rust `Projection::select_content` 会把末尾 N 个 projected entry 的起点扩展到完整的源事件覆盖 span；交错工具生命周期更新可使合法响应超过 N。已有 daemon 用例 `incremental_identity_projection_preserves_interleaving_and_never_skips_sources` 证明 `limit=2` 合法返回 4 个 entry。服务端行为符合上游，差异在 CLI 校验。
- **计数单位**：`--tail N` 表示过滤后的最新 N 个 projected 日志 item，不是文本行数、源事件数或 turn 数；协议 projected `limit` 以 projected entry 作为初始选择窗口，`tail` 为保持覆盖完整可向左扩展。CLI 不请求 `wholeTurns`，因此后续 `before` 页仍不得超出请求 limit。源事件序号仅用于覆盖与游标，不能充当日志条数。
- **实现约束**：读取 `seqEnd`，根据按 `seqStart` 排序的 entry 覆盖 span 验证 tail 扩展，仅接受确实跨越名义起点且没有多带独立前缀的合法窗口；不能简单删除超量校验。缺少覆盖证明或 `before` 超量时保留 `TIMELINE_INVALID_PAGE`，错误只报告方向、请求上限及实际条数。校验 anchor 严格递增并位于 `before` 游标之前，防止重复/乱序/无限分页；保留 epoch/reset/gap 检查及最终过滤后 tail 裁剪。
- **回归与验收**：以交错工具更新的脱敏最小数据复现修复前错误，覆盖小于/等于/大于 18、合法扩展与真实非法超量、跨 200-entry 分页边界、并发追加、重试缩页、稳定排序和无重复遗漏。通过临时 home + 随机端口/Unix Socket 的真实 CLI 子进程执行原始形态 `--home <isolated> logs <id> --tail 18`，验证退出 0 及最新日志；不访问现场 home 或真实模型。相关路径：`crates/paseo-cli/src/timeline.rs`、`crates/paseo-cli/src/timeline_tests.rs`、`crates/paseo-cli/tests/logs_timeline_limit.rs`、`scripts/test_logs_timeline_limit.mjs`、`scripts/test_logs_timeline_invalid.mjs`、`docs/validation/bug-20261216-a3a006.md`。另以随机回环 WebSocket 的对抗响应执行真实 release CLI，覆盖缺少覆盖证明、无关多余前缀及 before 超量；断言失败退出、无部分日志输出，诊断包含方向、请求上限和实际条数且不泄露日志内容或 agent 元数据。最终运行隔离 Cargo workspace lib 测试、严格 all-targets clippy、CLI release 编译和相关集成回归。

### 第 47 轮真实模型浏览器验收与 Antigravity 修复合入

- 监督器在 08:00:00 独立验收通过 `rp-4d-live-browser-e2e`，固定来源 `f3de598853592ea02d8df0e12c4a256e95674df5`。其基线 `1fa5f2d` 包含集成起点 `1b72070` 与全部 24 个既有来源。两端基线的 Rust 代码、Cargo 清单和锁文件相同。直接快进会覆盖本分支规则、历史日志和门户配置，故双父合并只取该任务的交付、对应的并行 PRD §17 与任务条目，按现有台账格式登记。
- 按 `docs/prd/rp-4d-live-browser-e2e.md` 验证隔离目录探测使用的 PATH、`--print=` 参数和每轮首次有效步骤或无步骤成功结果的启动确认。由本轮临时 home 内的离线测试复核，不启动真实模型。来源累计 agy 已用 3/3 次（含一次参数拒绝）。保留原报告及 9 张 WebP，运行 `scripts/verify_rp_4d_evidence.py` 并对最终暂存树执行全量门禁。计划、来源核对、门禁和提交树证据见 `target/integration/round-047/`。
- 首次门禁在 `cargo fmt --all -- --check` 发现 `crates/paseo-daemon/tests/provider_catalog.rs` 的子进程参数列表需要换行。只调整该列表的排版，保留原断言和隔离方式，再完整复测。

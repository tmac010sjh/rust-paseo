# rust-paseo 核心兼容版 PRD（纯 Rust 高并发 Paseo）

- **版本**：v1.0
- **日期**：2026-12-08
- **状态**：已获用户授权立项（核心兼容版，沿用 `rust-atool` 并行开发工作流）
- **协议对照基线**：本机只读 `@getpaseo/{cli,client,protocol,relay,server}` v0.18.2（`/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/`）

---

## 1. 背景与目标

### 1.1 问题根因（2026-12-07/08 实测）
- 原版 Node.js `@getpaseo/server` 在 4 核主机高并发并行开发负载下出现严重事件循环阻塞：
  - 单小时处理 4,881 次短连接 WS 握手（约 1.35 次/秒），产生 **379 次 `ws_slow_request`**，最慢单次请求卡顿 **877 秒（14.6 分钟）**；
  - 50+ 个 worktree 导致 `WorkspaceGitWatcherSubscriptionTimeoutError` 降级轮询；
  - `~/.paseo/creations/` 持续积压 9,172+ 文件无自动清理；
  - 客户端（`https://app.paseo.sh` 经 `yalerx.culab.top` 中继）频繁转圈超时。

### 1.2 产品目标
构建纯 Rust、原生多线程 Tokio 异步驱动的 `rust-paseo`（`paseo-daemon` + `paseo` CLI），作为 `@getpaseo` v0.18.2 的**核心兼容高性能平替**：
1. **官方客户端零改造兼容**：完整兼容 `https://app.paseo.sh` Web/App 客户端握手、协议消息与 `yalerx.culab.top` / `pd-*.culab.top` 中继 Noise E2EE 加密通道。
2. **高并发不卡死**：多线程 Tokio + 分片并发状态表 + 有界异步 Git 池 + 流式广播，50 并发短/长连接压测下 P99 延迟 **< 50ms**（原版 >10s–877s），常驻空闲 RSS **< 35 MiB**，CLI 冷启动 **< 15ms**。
3. **存储平滑兼容与自我清理**：兼容 `~/.paseo/` 核心 JSON 结构（`config.json`、`daemon-keypair.json`、`server-id`、`local-credential`、`agents/`、`projects/{projects,workspaces}.json`），并内置 `creations/` TTL 自动回收与索引缓存。
4. **核心开发工具链覆盖**：完整支持 `pi`（第一优先级）、`claude`、`codex` 三大 Agent Provider、Workspace/Project/Worktree/Git Diff、原生 Rust PTY 终端，以及全套常用 `paseo` CLI 子命令。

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
| `paseo-providers` | `pi`（JSON/RPC 流式、thinking/model/provider、rollover 兼容）、`claude`（stream-json、权限模式）、`codex` 三大 Provider 适配器与进程组级安全清理 | `@getpaseo/server/.../agent/providers/{pi,claude,codex}` |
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

## 5. W2.2 Claude / Codex Provider 交付范围（第 5 轮补充）

- 现状差异：此前分支仅有共享契约和 Tokio 运行时，注册表仍为占位实现，`w22_claude`、`w22_codex`、`w22_runtime` 测试入口不存在；旧蜂群结果不作为已验收依据。
- Claude：实现双向 JSONL `stream-json`，初始化控制请求、用户输入、default / acceptEdits / plan / bypassPermissions 参数、权限允许/拒绝、文本/思考/工具事件、原生 session ID 持久化与 resume。流式事件与最终 assistant 快照不得重复输出；中断与异常退出须完成当前轮次并清空挂起控制请求。
- Codex：以原版 `app-server` stdio JSON-RPC 为基线，实现 initialize / initialized、thread/start 或 thread/resume、turn/start / turn/interrupt、文本/思考/工具事件、审批响应与错误关联。保留 JSON-RPC 数字/字符串 ID 类型，忽略其他 thread/turn 的通知与可选扩展通知，不回放 resume 历史为新输出。对齐原版 ItemTextDelta / TurnError 等 schema 中可省略上下文的通知：有显式 threadId / turnId 时严格匹配，无上下文 ID 时仅绑定该 transport 的当前根线程及已确认的活动 turn；在 turn/start 回复前按相同字节/数量预算缓冲受支持的本线程事件，可选未知通知不占用缓冲，空闲期不回放。
- 共享运行时：默认注册两种真实 codec；有界命令、帧与事件队列，输入帧大小限制（Claude 默认 4 MiB，Codex 对齐原版为 128 MiB，并验证大于 4 MiB 的线程恢复）；握手超时、中断截止时间、非 JSON/截断帧、stderr 洪泛、慢消费者、stdin 背压、关闭和 Drop 均须可终止；清理仅限当前会话进程组及后代。长会话不保留无限增长的完成轮次集合，近期去重窗口为 256。
- 第 7 轮退出语义核查：未主动关闭时，stdout EOF 或子进程退出后的输出排空超时必须报告 SessionFailed 并设置 ExitReport.error，包括空闲时退出及退出码为 0 的情形；不能把缺少终止帧的活动 turn 当作正常完成。已收到终止帧的 turn 保持原结局且不重复结束，尾部有效帧在 EOF 前按序处理；主动 Close / Drop 保持正常清理语义。新增 mock 覆盖空闲、活动、完成后三个阶段的 EOF / 零码退出 / 非零退出。stdin 背压验收由对端读取大帧前缀后明确置位的隔离文件驱动，再开始计算关闭耗时，不以固定 sleep 推断写入已阻塞。
- 验证：创建三个上述真实集成测试入口，全部用临时 HOME / cwd 内的独立 mock 可执行文件，不调用外部 API、不访问生产数据和端口。补充只读加载本机 Claude SDK 与原版 Codex RPC transport 的离线 Oracle（逐 turn 语义投影，不等同完整 Node AgentSession/Daemon 对拍）与 release 生命周期/背压验证；保留可复现脚本及三轮串行耗时/RSS 数据，P99 使用 nearest-rank 并保留原始耗时，明确比较对象、主机调度影响及不覆盖真实模型推理的限制。
- 相关路径：`crates/paseo-providers/src/{contract,claude,codex,registry,runtime}.rs`、`crates/paseo-providers/tests/`、`crates/paseo-providers/examples/`、`crates/paseo-providers/validation/`。本节是核心 PRD 台账中 Providers 范围的细化，不改变其他子项目责任。

---

## 6. 未决事项（割接前确认）
- 正式将宿主机 `127.0.0.1:6767` 从 Node Paseo 切换至 `rust-paseo` 前，需由用户单独确认灰度切换窗口与回滚预案（本阶段仅构建、对拍验证与隔离实测，不触碰生产 Daemon）。

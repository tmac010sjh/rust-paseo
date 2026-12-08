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

## 5. W1.4：有界异步 Git / Worktree / Diff 服务

- 实现范围：`crates/paseo-git/`。提供工作树仓库探测（含 linked worktree 的公共 Git 目录）、本地/远端分支、worktree 枚举/创建/归档、porcelain v2 status、numstat diff 摘要。Git CLI 是本地仓库执行后端，服务、调度、缓存和解析均为 Rust / Tokio；不使用 Node、文件 watcher 或网络 fetch。
- 同一规范化工作树与同一读取类型共享一份进行中任务及短 TTL 结果（包括短期错误缓存）；路径解析也使用单独的有界 TTL/Singleflight 表，避免每个别名请求都排队执行文件系统探测。默认最多 4 个 Git 子进程，排队不消耗命令执行超时。结果及路径缓存各自按键分片且有容量上限，不持有全局异步大锁。首个请求取消不取消共享读取；命令设置执行期限和输出大小上限，错误不得伪装为干净仓库或空列表。
- 支持含空格、中文、制表符和换行的文件名，status / worktree / diff 使用 NUL 分隔格式。工作树路径按真实路径归一化，子目录和符号链接归入同一工作树；不同 worktree 的 status 不混用。裸仓库不在工作树服务范围，显式返回错误。
- 创建支持新分支、已有分支和 detached HEAD；归档仅移除已注册的 linked worktree，保留分支，默认拒绝脏文件、锁定、主工作区和未注册路径。仓库内写操作串行，写操作前后使该仓库已登记工作树的读取缓存失效，外部编辑由显式失效或 TTL 更新。读取是短期快照，不承诺与正在进行的写入事务隔离。
- 验收使用独立临时 Git 仓库：50 个同时请求同一工作树的 status 只执行 1 次底层 Git，冷批次与热缓存 P99 目标均 < 20ms。持续轮询（首批冷读 50 次 + 热读 5,000 次）的整体 P99 作为补充指标，不能替代冷批次门槛。验证 50+ worktree 并发查询、实际子进程并发上限、TTL/失效、首请求取消、错误合并/恢复、损坏仓库 fail-closed、脏工作区归档保护、中文及特殊路径、未提交仓库、冲突、重命名和二进制 diff。
- **性能验收（第 3 轮重复严格验证通过）**：5 次独立测试进程均启用 `PASEO_GIT_REQUIRE_COLD_P99=1`，全部通过冷/热/整体 P99 < 20ms 门槛。每次 50 冷请求仅执行 1 次 Git，冷批次 P99 为 3.976–14.286ms，5,000 热请求 P99 为 0.031–0.296ms，5,050 次整体 P99 为 0.648–2.239ms；52 个独立脏 worktree 每次均 0 错误，配置 2 并发时峰值为 2。Rust 测试进程 RSS 为 5,956–6,784 KiB（不含 Git 子进程）。完整原始报告、复测命令和环境口径见 `crates/paseo-git/tests/evidence/w1-4-round3.json`；整包 22 项测试及 clippy 均通过，本子项目功能与性能验收完成。
- **性能边界与历史差异**：上述通过范围为 4 worker、tmpfs 临时小仓库的 5 次独立进程测量，并非任意主机负载、仓库大小或磁盘条件下的硬实时保证；复测未停止其他项目进程，记录的后 4 次主机 1 分钟负载约 12.54–12.85，不能称为已取得专属低争用 CPU 窗口。前两轮通过样本仍见 `crates/paseo-git/tests/evidence/w1-4.json`；此前共享主机争用下冷批次曾达 20–120ms，整体 P99 曾达 44.398ms，失败样本 `w1-4-latest.json` 继续保留，不以本轮通过覆盖历史。全部绝对延迟门槛仍需显式启用严格模式，普通测试仅检查功能、合并和并发边界；整体 P99 不能替代冷批次门槛。首次大型仓库扫描、慢盘或建 worktree 的延迟单独报告。
- 验证命令：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-1d-git-worktree-service cargo test -p paseo-git`。

## 6. 未决事项（割接前确认）
- 正式将宿主机 `127.0.0.1:6767` 从 Node Paseo 切换至 `rust-paseo` 前，需由用户单独确认灰度切换窗口与回滚预案（本阶段仅构建、对拍验证与隔离实测，不触碰生产 Daemon）。

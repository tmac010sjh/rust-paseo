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

## 3.1 W1.3 存储实施与验收约定（2026-12-08）

- 对照位置校正：本机 v0.18.2 server 实际位于只读 `@getpaseo/cli/node_modules/@getpaseo/server/dist/server/server/`，以 `agent/agent-storage.js`、`workspace-registry.js`、`creation/index.js`、`persisted-config.js`、identity 文件模块为依据；生产目录只核对目录布局与文件数量，不读取或输出凭据。
- 存储 API 显式接收 home，不隐式使用生产 `~/.paseo`。兼容配置 JSON 对象、换行结尾的 server-id / local-credential、`v: 2` Base64 keypair、项目/工作区 JSON 数组、按 cwd 编码分目录的 Agent JSON（兼容根目录旧文件）；拒绝会让目录名变成 `.` / `..` 的 cwd（Node 的 path.join 会在这种情况下越过 agents 子目录，Rust 明确收紧）。保留未识别 JSON 字段。所有替换均在同目录写私有临时文件、同步后 rename；失败不得发布新缓存或留下临时文件。
- 初始化扫描一次；之后 project.list / fetch_agents / get 均从 32 分片内存索引返回。每个 Agent 独立串行写入；项目和工作区各自按文件串行提交，慢盘期间不持有索引锁。外部文件改动在重新打开 store 后生效，不做每请求全盘扫描。
- 差异记录：Node v0.18.2 的 `InMemoryAgentTimelineStore` 不落盘，历史由 Provider 恢复。因此 Rust 新增 `timelines/<agent-id>.jsonl` 作为追加日志扩展，行结构沿用 `seq / timestamp / item / turnId / providerMessageId`。反向分块读尾页，内存与读取量随尾页大小增长；忽略崩溃留下的未完整末行，下次追加前截断，序号从最后完整行恢复。
- creations 收据沿用 SHA-256 identity JSON 与资源 `.claim` 文本格式；原子排他声明、同 owner 重入、异 owner 冲突。收据 fingerprint 不匹配时拒绝覆盖。执行期通过 lease 固定请求，防止同请求重复执行与 TTL 删除；持久化的非空 `inFlight` 或 `snapshot.outcomeUnknown: true` 不自动过期，必须先由调用者调和为明确结果。
- TTL 默认：终态/明确失败收据 24 小时、未执行/损坏的遗留收据与孤立声明 7 天。年龄以文件 mtime 计算；每轮限制扫描数量，保留目录游标，避免每轮从头扫描和一次加载全部文件；跳过活动请求、符号链接、未知文件与繁忙锁。定时 Tokio 引擎显式启动并支持停止，磁盘工作在线程池执行。
- 验收：只在 tempfile 目录中测试 Node 格式往返、原子失败/并发提交、索引不重复扫盘、追加/崩溃恢复/大文件尾读、并发幂等冲突、TTL 与 claim 关联及活动请求保护、定时清理与批量回收。Node 对拍脚本只生成隔离测试数据。未实测的 P99/RSS 不作达标声明。

## 4. 验收标准

1. **协议与加密互通验收**：`paseo-relay` 与 `@getpaseo/relay`（Node 真实模块）双向 Noise 握手与加解密互测 100% 通过；`@getpaseo/client` 连接 `rust-paseo` Daemon 能完成 `hello`、列项目、建 Agent、发消息、读 Timeline、停/归档完整闭环。
2. **CLI 兼容验收**：`rust-atool` 监督器调用的全部 `paseo` 子命令（`run`、`ls`、`logs --json --tail`、`inspect --json`、`send`、`stop`、`archive`、`workspace ls/archive`、`project ls/delete`、`status --json`）经自动化契约测试全绿。
3. **官方客户端真机/网页验收**：在独立隔离端口/临时配置下，通过 `app.paseo.sh` + 自建 Relay 完成连接、对话、流式输出与终端操作，无转圈卡死。
4. **高并发压测验收**：模拟 50 并发客户端 + 每秒 20 次短连接轮询 + 10 活跃流式 Agent 持续压测 5 分钟：0 崩溃、0 孤儿泄漏、WS 请求 P99 < 50ms、RSS 稳定无持续增长。

---

## 5. 未决事项（割接前确认）
- 正式将宿主机 `127.0.0.1:6767` 从 Node Paseo 切换至 `rust-paseo` 前，需由用户单独确认灰度切换窗口与回滚预案（本阶段仅构建、对拍验证与隔离实测，不触碰生产 Daemon）。

## 6. 常驻集成主干与 Cargo 门禁（W5）

- 集成仅在隔离分支 `pi-dev/merge-integration-main` 进行。外层监督器在子项目完成后唤醒集成任务；本地脚本每次读取一次状态快照，不自行无限轮询或派生 Agent。
- `scripts/integration_gate.py plan --state <status.json>` 结合受版本管理的子项目依赖图，列出完成且外层独立验收通过的本地分支及固定提交 SHA，按拓扑顺序排列。未完成、验收未通过、被阻塞或前置未就绪的分支不能进入计划；已是当前 HEAD 祖先的提交不重复合并。依赖缺失、循环或状态与配置不一致时明确报错，不能猜测放行。
- 计划仅用于审阅，不执行合并。集成者核对源 worktree 干净及验收对应的提交，按固定 SHA 合并；保留原分支提交和两个父提交的 merge commit。Cargo.lock 冲突应保留各方 manifest 依赖并重新解析，PRD 冲突应保留各自约定；不回滚他人成果。
- `scripts/integration_gate.py gate` 仅在上述隔离分支运行，要求新文件和所有修改均已暂存，确保待提交内容与实测内容一致；强制 `CARGO_INCREMENTAL=0` 和专用 target，依次执行脚本测试、`cargo fmt --all -- --check`、`cargo test --locked --workspace`、`cargo clippy --locked --workspace --all-targets -- -D warnings` 及 diff 空白检查。任一失败即停止，输出命令、返回码及门禁前后受版本管理文件状态的 JSON 证据；未解决的冲突不得运行或提交。
- 脚本及测试路径为 `scripts/integration_gate.py`、`scripts/tests/test_integration_gate.py`，本轮原始日志和门禁报告存入本 worktree 忽略的 `target/integration/`。交接记录本轮合入 SHA、实际测试结果及尚未完成的上游；部分基础 crate 全绿不能宣称整体产品已完成。

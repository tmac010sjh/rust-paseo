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
| `paseo-pty` | 纯 Rust 原生 PTY 终端会话管理（创建、输入、resize、流式输出、优雅清理，替代 Node `terminal-worker.mjs`）；终端快照恢复须保留 ANSI 样式、BCE 填充的空白格、软换行与恢复后的实时续写 | `@getpaseo/server/dist/server/terminal` |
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
5. **终端快照链式验收**：在隔离 Daemon 上与 v0.18.2 Node screen oracle 对拍终端快照和恢复后的实时续写；滚动历史、DEC 保存光标、彩色 BCE 空白格及多轮连续快照必须在各自支持的恢复窗口内保持一致，不得将单次恢复正确当作链式兼容通过。若 Node serializer 的重放状态与同一输入前缀的源终端状态相异，必须单独记录两者差异并保留兼容失败，不能用源状态对拍替代 SDK 重放对拍。

### 4.1 终端链式差异待决（2026-12-09）
`colored-scroll-save` 的 `visible-one-chunked` 链在 47 字节前缀、保留 1 行历史时，v0.18.2 Node replay 在最后一行第 5 列空白格产生蓝色背景，而该向量经 `ESC 8` 恢复默认 rendition 后源 screen 的同一空白格背景为默认色。隔离对拍中 Rust replay 与源 screen 对齐；Node replay 与源 screen 不一致。进一步用不含保存光标的 19 字节输入复现：addon-serialize 0.14 在首次滚屏的 CR/LF 之后仍按默认背景参照，漏掉下一行默认空白格的擦除；只在诊断回放中插入该 ECH 即可与源 cell 状态完全对齐。可复现入口为 `scripts/rp-3a-terminal-region-boundary.mjs`。SDK replay compatibility 仍判失败，待确认兼容策略，不得以单侧语义通过覆盖失败。

---

### 4.2 W3.1 Git diff 持续订阅（第 37 轮，接续异常退出草稿）

- 按 Node v0.18.2 checkout-session 行为实现连接所有的 `subscribe_checkout_diff_request` / `unsubscribe_checkout_diff_request`：先发送关联 requestId 的全量初始响应，再发送不带 requestId 的 `checkout_diff_update`；subscriptionId 只作用于当前连接，同 ID 重订阅替换旧任务。
- 当前采用 500ms 有界轮询与已有 250ms Singleflight 缓存合并读取，每连接最多 32 个槽位；只推送内容变化，释放、断连与输出背压停止该连接的任务，Git 子进程继续由共享有界执行器回收。diff 控制请求使用独立有界顺序队列，避免订阅读取阻塞 terminal/RPC；每次推送在短锁内核对槽位 owner，替换/取消完成后不得再推送旧任务结果。此阶段不声称文件 watcher 或全量 Git 写操作已完成。
- TCP/Unix 隔离测试覆盖跨连接同 ID、内容更新、取消、替换、重连和错误恢复；轮询发现时间不属于 P99 RPC 延迟验收口径。
- 第 37 轮阶段验收：daemon 全量 **132 项测试通过**；持续 diff 的 strict v0.18.2 SDK/Node controller Oracle 完成 **29 个 schema JSON 帧、17 个更新、6 次 patch 对拍**，既有 **24 路一次性 SDK 读取**回归通过。Node 控制器使用内存 diff manager，Rust 端使用真实 Git/TCP/Unix；尚无 watcher runtime、modern ownedSubscriptions、Git 写操作、官方 UI/Relay 或性能/RSS 验收。详细证据及复现入口见 [W3.1 子项目 PRD](rp-3a-daemon-ws-core.md) 第 37 轮阶段验收。

## 5. 未决事项（割接前确认）
- 正式将宿主机 `127.0.0.1:6767` 从 Node Paseo 切换至 `rust-paseo` 前，需由用户单独确认灰度切换窗口与回滚预案（本阶段仅构建、对拍验证与隔离实测，不触碰生产 Daemon）。

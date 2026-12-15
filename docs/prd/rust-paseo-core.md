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
- Timeline 热存储约束（W4.2 FrozenRow + typed tail shadow）：`State::retain` 必须复用本次生成的 JSON 编码缓冲作为权威 `FrozenRow`，严格按最多 512 行和累计编码字节不超过 1 MiB 淘汰；容量核算须包含冻结字节、`VecDeque` capacity、seq/长度等边界元数据以及影子行对象的实际占用，不能用编码字节数冒充 RSS。同步保留与当前冻结尾部一致且最多 21 行的 `Arc<TimelineRow>` typed shadow。只有同一 epoch/head、连续 seq、且 assistant-message + 非空且互异 messageId 的 tail 边界证明成立时，才可用 shadow 运行现有 `Projection`；该证明最多服务 tail limit 20（含一个边界 witness）。其他 projected/canonical 分页必须从冻结字节按需解码或走既有有界磁盘扫描，不得把完整热窗重新驻留为 typed DOM。保留原 schema 校验、投影 working-set 预算、40 KiB 响应预算、坏持久行错误和游标回退语义；测试/基准记录 retained capacity 与 FrozenRow 解码计数，并用 Node Oracle 做逐字段差分。验收覆盖 512 行/1 MiB 淘汰、冷启动、坏 schema、预算错误、游标回退和 30 秒 release 负载；未实测的 CPU、尾延迟、RSS/VmHWM 不得宣称达标。
- creations 收据沿用 SHA-256 identity JSON 与资源 `.claim` 文本格式；原子排他声明、同 owner 重入、异 owner 冲突。收据 fingerprint 不匹配时拒绝覆盖。执行期通过 lease 固定请求，防止同请求重复执行与 TTL 删除；持久化的非空 `inFlight` 或 `snapshot.outcomeUnknown: true` 不自动过期，必须先由调用者调和为明确结果。
- TTL 默认：终态/明确失败收据 24 小时、未执行/损坏的遗留收据与孤立声明 7 天。年龄以文件 mtime 计算；每轮限制扫描数量，保留目录游标，避免每轮从头扫描和一次加载全部文件；跳过活动请求、符号链接、未知文件与繁忙锁。定时 Tokio 引擎显式启动并支持停止，磁盘工作在线程池执行。
- 验收：只在 tempfile 目录中测试 Node 格式往返、原子失败/并发提交、索引不重复扫盘、追加/崩溃恢复/大文件尾读、并发幂等冲突、TTL 与 claim 关联及活动请求保护、定时清理与批量回收。Node 对拍脚本只生成隔离测试数据。未实测的 P99/RSS 不作达标声明。

## 3.2 W1.5 原生 PTY 会话引擎（本轮实现约定）

- `crates/paseo-pty` 提供 Linux（含 arm64）原生 PTY，会话可配置 executable/args、cwd、继承或清空环境、env 覆盖、rows/cols；支持有界异步输入和 resize，不依赖 Node 或外部 PTY worker。
- PTY master 采用非阻塞 fd + Tokio readiness。输出按原始字节广播；每会话有独立锁保护的定长字节环形缓冲，使用单调 byte offset；attach 原子取得回放快照与直播订阅，避免接缝丢失或重复。慢订阅者收到明确的 lag 通知，可按 offset 重新回放，不阻塞其他订阅者或 PTY 读循环。
- 管理器按 ID 分片；同 ID 并发创建只允许一个成功。支持获取、枚举、移除、整体关闭；关闭拒绝新建，已创建/创建中的会话均须回收。退出状态在输出排空与进程树回收后发布，重复关闭与多方等待应幂等。
- Linux 每会话使用独立的 Rust fork supervisor/subreaper（仅在子进程设置，不改变 daemon 的进程级信号/收养行为）。关闭先发 TERM，超时后 KILL，按进程组处理并回收被收养的后代；shell 自然退出、句柄丢弃、管理器关闭与创建失败均须清理。fork 后 exec 前仅使用异步信号安全的系统调用；不在 Tokio 工作线程上等待进程退出。
- 回放容量、直播队列、输入单次大小和输入队列均有界。接口保留二进制字节和退出 code/signal；终端协议与 ANSI 屏幕重建由上层适配，本模块不冒充已完成官方客户端端到端接入。
- 验收：独立临时 cwd/HOME 下运行 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-1e-pty-terminal cargo test -p paseo-pty`，覆盖 echo/cwd/env、初始尺寸与 SIGWINCH resize、多订阅 attach/detach、回放接缝与截断、自然退出、TERM/KILL 升级、后台/脱离进程组后代回收、输入/输出背压、并发会话和失败路径。测试无需 daemon 或网络端口，不访问生产数据。
- 交付验证（W1.5）：已实现 `SessionOptions` / `Session` / `Subscription` / `TerminalManager`，接口与清理边界见 `crates/paseo-pty/README.md`。Linux arm64 上 3 个单元测试与 19 个集成测试入口全部通过，严格 Clippy 无警告；包括 1 MiB 二进制输入往返、4 MiB 输出快/慢订阅者背压、32 会话并发创建/关闭、取消创建与 Tokio 运行时销毁。
- 资源实测：两个独立测试进程分别使用普通信号状态，以及继承 SIGCHLD/SIGTERM 忽略、SIGINT 屏蔽状态；各执行 32 次成功与 32 次失败启动后 fd 均为 `8 → 8`，全部线程子进程清单残留为 `0`。未做 Node 性能对拍或 daemon 全局 P99/RSS 验收；官方客户端与 wire 协议接线属于上层集成范围。

---

## 4. 验收标准

### W1.2 Noise E2EE 字节兼容细则

- 以本机只读 `@getpaseo/cli/node_modules/@getpaseo/relay/dist/` 为对照，实现 `Noise_NK_25519_ChaChaPoly_SHA256` 的 CipherState、SymmetricState、NK 握手与双向 transport key；使用 RustCrypto / dalek 原语，不自行实现密码学算法。
- 密钥 JSON 兼容 `{ "v": 2, "publicKeyB64": "…", "secretKeyB64": "…" }`，公钥使用规范 Base64，拒绝低阶 DH 公钥；密钥内存释放时清零，调试输出隐藏私钥。
- protected 握手固定 prologue `paseo-relay-e2ee/1`，以 `e2ee_hello` / `e2ee_ready` 的 `protected: {v:1,message:Base64}` 传递；参数为 `[1, binaryCiphertext ? 1 : 0]`。存在但无效的 protected 字段必须拒绝，禁止降级。
- protected-record 头为 kind(1) / flags(1) / totalLength(u32 BE)，每块使用空 AD 加密并添加密文长度(u16 BE)，Noise 消息上限 65535 字节、单块数据上限 65513 字节、应用帧上限 u32::MAX；解码须先核对精确线缆长度再分配，任何鉴权/分片/UTF-8 错误关闭通道。
- 保留 legacy `nonce(24) || tag(16) || XSalsa20 ciphertext` 及二进制能力协商，最低模式可要求 protected；重试不得更换握手 transcript 或重置计数器。
- Rust 提供独立于 WebSocket 的逐连接状态机与 Tokio 异步 transport 接口。Rust async open 等待握手完成后交回通道；握手中的排队、物理 WebSocket 路由、重连与心跳由调用方适配层管理，客户端 hello 每秒重试原文。
- `cargo test -p paseo-relay` 覆盖状态转换、计数器耗尽、篡改/重放、分片与长度边界、降级策略；Node 跨语言脚本直接调用真实模块，验证 Rust/Node 双方作为发起端和响应端的握手与文本/二进制消息互通，并固定向量逐字节对拍。全部测试只用临时数据、管道或临时端口，不接触生产配置。
- 实现与接入说明：`crates/paseo-relay/README.md`；跨语言验收入口：`crates/paseo-relay/tests/node_interop.mjs`（由 Cargo 集成测试自动运行）；脱敏验证结果：`crates/paseo-relay/tests/evidence/interop.json`。50 条独立 Tokio 连接用于功能并发验证，不计作完整 Daemon 的延迟或 RSS 达标证据。

1. **协议与加密互通验收**：`paseo-relay` 与 `@getpaseo/relay`（Node 真实模块）双向 Noise 握手与加解密互测 100% 通过；`@getpaseo/client` 连接 `rust-paseo` Daemon 能完成 `hello`、列项目、建 Agent、发消息、读 Timeline、停/归档完整闭环。
2. **CLI 兼容验收**：`rust-atool` 监督器调用的全部 `paseo` 子命令（`run`、`ls`、`logs --json --tail`、`inspect --json`、`send`、`stop`、`archive`、`workspace ls/archive`、`project ls/delete`、`status --json`）经自动化契约测试全绿。
3. **官方客户端真机/网页验收**：在独立隔离端口/临时配置下，通过 `app.paseo.sh` + 自建 Relay 完成连接、对话、流式输出与终端操作，无转圈卡死。
4. **高并发压测验收**：模拟 50 并发客户端 + 每秒 20 次短连接轮询 + 10 活跃流式 Agent 持续压测 5 分钟：0 崩溃、0 孤儿泄漏、WS 请求 P99 < 50ms、RSS 稳定无持续增长。

---

## 5. W1.1 核心协议 Schema 与消息编解码交付约定

- **实现位置**：`crates/paseo-protocol/`；维护可重复运行的只读 Node 导出脚本、生成的 Rust serde 类型和已签入 golden fixtures。Rust 构建及常规测试不依赖 Node 或本机原版安装路径。
- **线缆模型**：外层 `ClientMessage` / `DaemonMessage` 对应原版 `WSInboundMessageSchema` / `WSOutboundMessageSchema`；内层 `ClientSessionMessage` / `DaemonSessionMessage` 对应核心 Session 子集。同时支持 legacy 下划线命名与新版点分命名，绝不自行更改 requestId / payload 层级。
- **覆盖范围**：Hello/Auth/拒绝原因、Agent 生命周期与权限/Timeline/流事件/请求回执、Project、Workspace/Worktree、Terminal、Checkout/Git/Diff、Host、Status、核心 Provider 查询与会话订阅；语音、浏览器自动化、插件运行时、Chat/Schedule/Loop 不纳入本任务。共享数据上的不透明插件元数据仍作为 JSON 保留。
- **兼容语义**：区分字段缺省与显式 null，遵守原版默认值、字面量、枚举、数字/字符串边界及 passthrough；已知消息的未知普通字段按原版剥离，开放扩展容器保留字段；未知消息 type 返回可定位错误，不伪装成已支持消息。provider 标识按原版开放字符串处理，运行时可支持的 provider 由其他 crate 决定。
- **验证**：每个纳入的核心消息变体至少有原版 `safeParse` 导出的 golden 正例，并补齐坏类型、缺字段、错误标签、null、范围约束、默认值和扩展字段负例/兼容例；覆盖原版结果与 Rust serde JSON 再编码等价性。再生成时逐一覆盖枚举取值、字段 null 与数字/字符串边界，测试须核对消息标签清单，并让每个核心变体经过完整信封的字节编解码。保留可重复导出命令与基线版本/内容摘要。
- **协议差异记录**：当前仓库原实现只有版本常量，没有既存协议行为需要迁移。原版实测发现其 Zod 依赖按 Unicode 码点计算字符串长度（例如 256 个 emoji 可通过 256 字符上限），不能假设使用 JavaScript UTF-16 单元；导出时须探测并记录 Zod 版本、校验源码摘要和长度单位，Rust 按提取的规则执行，并保留 emoji/组合字符边界对拍。进一步核对发现，Zod 的对象 passthrough 和 record 会丢弃 `__proto__` 属性，而初稿 Rust 会保留或校验它；Rust 须同步丢弃该属性，但 `z.unknown()` 对应的不透明 JSON 内容仍须原样保留，并补充原版对拍。实现中若遇到 Zod 变换不能直接映射 serde 的情况，须在本节或 crate 文档说明映射及覆盖测试，不用宽松 JSON 占位掩盖核心结构。

## 5.1 W2.2 Claude / Codex Provider 交付范围（第 5 轮补充）

- 现状差异：此前分支仅有共享契约和 Tokio 运行时，注册表仍为占位实现，`w22_claude`、`w22_codex`、`w22_runtime` 测试入口不存在；旧蜂群结果不作为已验收依据。
- Claude：实现双向 JSONL `stream-json`，初始化控制请求、用户输入、default / acceptEdits / plan / bypassPermissions 参数、权限允许/拒绝、文本/思考/工具事件、原生 session ID 持久化与 resume。流式事件与最终 assistant 快照不得重复输出；中断与异常退出须完成当前轮次并清空挂起控制请求。
- Codex：以原版 `app-server` stdio JSON-RPC 为基线，实现 initialize / initialized、thread/start 或 thread/resume、turn/start / turn/interrupt、文本/思考/工具事件、审批响应与错误关联。保留 JSON-RPC 数字/字符串 ID 类型，忽略其他 thread/turn 的通知与可选扩展通知，不回放 resume 历史为新输出。对齐原版 ItemTextDelta / TurnError 等 schema 中可省略上下文的通知：有显式 threadId / turnId 时严格匹配，无上下文 ID 时仅绑定该 transport 的当前根线程及已确认的活动 turn；在 turn/start 回复前按相同字节/数量预算缓冲受支持的本线程事件，可选未知通知不占用缓冲，空闲期不回放。
- 共享运行时：默认注册两种真实 codec；有界命令、帧与事件队列，输入帧大小限制（Claude 默认 4 MiB，Codex 对齐原版为 128 MiB，并验证大于 4 MiB 的线程恢复）；握手超时、中断截止时间、非 JSON/截断帧、stderr 洪泛、慢消费者、stdin 背压、关闭和 Drop 均须可终止；清理仅限当前会话进程组及后代。长会话不保留无限增长的完成轮次集合，近期去重窗口为 256。
- 第 7 轮退出语义核查：未主动关闭时，stdout EOF 或子进程退出后的输出排空超时必须报告 SessionFailed 并设置 ExitReport.error，包括空闲时退出及退出码为 0 的情形；不能把缺少终止帧的活动 turn 当作正常完成。已收到终止帧的 turn 保持原结局且不重复结束，尾部有效帧在 EOF 前按序处理；主动 Close / Drop 保持正常清理语义。新增 mock 覆盖空闲、活动、完成后三个阶段的 EOF / 零码退出 / 非零退出。stdin 背压验收由对端读取大帧前缀后明确置位的隔离文件驱动，再开始计算关闭耗时，不以固定 sleep 推断写入已阻塞。
- 验证：创建三个上述真实集成测试入口，全部用临时 HOME / cwd 内的独立 mock 可执行文件，不调用外部 API、不访问生产数据和端口。补充只读加载本机 Claude SDK 与原版 Codex RPC transport 的离线 Oracle（逐 turn 语义投影，不等同完整 Node AgentSession/Daemon 对拍）与 release 生命周期/背压验证；保留可复现脚本及三轮串行耗时/RSS 数据，P99 使用 nearest-rank 并保留原始耗时，明确比较对象、主机调度影响及不覆盖真实模型推理的限制。
- 相关路径：`crates/paseo-providers/src/{contract,claude,codex,registry,runtime}.rs`、`crates/paseo-providers/tests/`、`crates/paseo-providers/examples/`、`crates/paseo-providers/validation/`。本节是核心 PRD 台账中 Providers 范围的细化，不改变其他子项目责任。

## 5.2 W2.3 Antigravity (`agy`) Provider（第 5 轮协议纠正）

- 范围限定为 `crates/paseo-providers/` 及本节 PRD；不改 daemon 接线、生产 Paseo 数据或其他 Provider 的行为。新增 `ProviderKind::Antigravity`（JSON 为 `antigravity`，解析接受 `agy` 别名）、默认 registry codec、独立目录缓存与 mock 验证。
- 命令行基线为本机 `agy --help` / `agy acp --help` 的只读输出：使用 `--print --input-format stream-json --output-format stream-json`；模型通过 `--model`，effort 支持 `low|medium|high|xhigh|max`（CLI 另支持 `none`，本适配器暂不开放），附加工作目录通过重复 `--add-dir`。默认权限映射 `auto`，AcceptEdits 映射 `accept-edits`，Plan 映射 `plan`，Bypass 映射 `auto` 加 `--dangerously-skip-permissions`。恢复统一输出 `--conversation <native_id>`（CLI 的 `--resume` 为等价别名）。禁止额外参数覆盖受管理的 framing、权限、恢复和模型选项。
- **需求冲突及已确认决议（2026-12-09 用户确认）**：官方 [Headless mode](https://antigravity.google/docs/cli/headless/#unsupported-messages) 明确 print stream 的 `control_request` / `control_response` 导致 ERROR 并退出 2；权限只能在启动前按策略决定，无法在轮中请求宿主批准，且官方 schema 不保证思考正文输出。**用户已明确决议本阶段 W2.3 按 `agy --print stream-json` 原生协议能力收口**：当前 codec 公开能力限制、通过启动前 `--mode` / `--dangerously-skip-permissions` 控制权限、显式拒绝不支持的轮中权限回复并映射 `result.denied_actions`；取消通过关闭会话和进程组终止实现，凭 `ResumeHandle` 在新进程恢复；仅当存在可选扩展字段 `thinking_delta` 时透传思考文本，不从 usage 伪造。`agy acp`（stdio JSON-RPC）transport 及其轮中交互式权限审批与同进程协作取消列为后续独立演进项，**不再阻塞 W2.3**；完成原生协议整包回归、Clippy、fmt、三轮串行离线 Oracle/RSS 证据并提交后即可报 `done: true` 交付合入。
- 第 4 轮假设了 Claude `type` 帧，mock 通过不能视为原生协议验证；第 5 轮按官方文档完全替换。真实输入为 `{"event":"user","message":{"content":"..."}}`，输出为 `event: init / step_update / result`；从各层 conversation_id 提取句柄并严格核对恢复 ID。无初始化 RPC；Ready 仅表示本地 transport 可接收输入，不保证远端认证。错误 result 可先于 init 且 ID 为空，不持久化空 ID。
- `agent_response.text_delta` 是增量，含 DONE 上的最后一段。按 step_index 追踪工具 ACTIVE / DONE / ERROR，tool_info.name / parameters 映射调用，output / error 映射结果；只有 DONE 的工具也须发出调用和结果。result.response 为当前轮最终答案，仅补最后回复 step 尚未流出的尾部，工具之前的中间文本不作为最终快照前缀。result.denied_actions 映射单独的权限已拒绝事件，不伪装成可批准请求。只有实际存在 thinking_delta 扩展字段才映射思考文本，不从 usage 伪造。
- result.status 支持 SUCCESS / ERROR / CANCELED / INTERRUPTED / INVALID / WAITING / RUNNING，非终结状态不得当完成。num_turns 为会话累计计数，只用于原生结果去重及顺序校验，不当作本地 turn_id；恢复可从任意计数起步。未知可选 event 忽略，已知坏结构报错。状态、帧、队列及进程运行期限有界，异常退出、Close/Drop 均清理当前轮次。
- `agy models` 目录和 `agy --help` 可用性探测分别使用已有 `Singleflight`，成功/错误 TTL 均缓存，首请求取消不取消共享工作；每个实例绑定固定二进制、cwd 和显式环境，无全局异步锁。子进程输出、运行时间及进程组生命周期有界，目录最多 4096 项；支持 JSON 数组/对象及无表头的 slug + 显示名文本表（官方 models 示例），坏数据报错。本机只读核对确认成功 `--help` 输出至 stderr，需有界捕获合并后解析，不得因只看 stdout 误报不可用。
- 测试全用临时 HOME / cwd 与 fake_agy，不调用真实 agy models、网络 API 或生产端口；本机安装版本目录的确切输出仍待离线样本核对。提供官方文档 JSON golden、并发目录去重、错误 TTL、超时、会话隔离、四 Provider 共存、独立 Node Oracle 及三轮串行耗时/RSS 数据。Oracle 对象为文档协议驱动器，不是原版 Node Antigravity Provider，不推断真实模型性能或完整 daemon P99。来源：[官方 headless](https://antigravity.google/docs/cli/headless/)、[官方 CLI reference](https://antigravity.google/docs/cli/reference/)、[Untether 实录说明](https://littlebearapps.com/help/untether/antigravity-stream-json-cheatsheet/)。
- 路径台账细化：`crates/paseo-providers/src/{antigravity,antigravity_catalog,contract,registry,lib}.rs`、`crates/paseo-providers/tests/w23_antigravity.rs`、`crates/paseo-providers/tests/fixtures/fake_agy.py`、`crates/paseo-providers/tests/fixtures/agy_headless_golden.jsonl`、`crates/paseo-providers/tests/fixtures/agy_models_golden.txt`、`crates/paseo-providers/validation/w23_*`、`crates/paseo-providers/examples/w23_probe.rs`。沿用本文件核心 Providers 台账，无新增独立 PRD。

---

## 5.3 Daemon CLI 公开 RPC 补齐（2026-12-10，解阻 `rp-3c-rust-cli`）

- **背景**：`rp-3a-daemon-ws-core` 合入 `6830aa2` 后，`rp-3c-rust-cli` 在 88% 阻塞于 Daemon 侧 6 项缺失公开接口（`hosts.*`、`daemon.get_status.request`、`import_agent_request`、`workspace.create.request` worktree 创建、`agent.create.request` 原子 `initialPrompt` 及 per-agent `env`/`modeId`/`images`）。
- **已交付接口与路径**：
  1. `crates/paseo-daemon/src/hosts.rs` 与 `dispatch.rs`：实现 `hosts.list/add/update/remove.request`、原子 `0600` 持久化 `<home>/hosts.json` 与对齐 `@getpaseo/protocol` `parseHostTarget` 的脱敏 `targetDescription` 及错误码（`host_unknown` / `invalid_connection` / `source_conflict` / `resource_limit`），`observe: true` 明确返回 `UNSUPPORTED_REQUEST`。
  2. `crates/paseo-daemon/src/dispatch.rs` 与 `provider_runs.rs`：实现 `daemon.get_status.request`（返回 `serverId`/`version`/`pid`/`nodePath`/`startedAt`/`listen`/`relay`/非阻塞可执行探测 `providers`/`terminalCleanupUnconfirmed`），并在 `server_info.features` 声明 `daemonStatusRpc: true`、`backgroundWorkspaces: true`、`backgroundAgents: true`。
  3. `crates/paseo-daemon/src/dispatch.rs`：实现 `import_agent_request`（兼容 `{provider, sessionId}` 与 `{providerId, providerHandleId}`、自动复用/建 workspace、活跃会话防重复、已归档会话校验 cwd 后恢复，返回标准 `status: agent_resumed` / `agent_create_failed`）。
  4. `crates/paseo-daemon/src/persistent_directory.rs`：实现 `workspace.create.request` 的 `source.kind == "worktree"`（支持官方协议字面量 `"branch-off"` 与 `"checkout"`，调用 `paseo-git::GitService::create_worktree` 落盘于 `<home>/worktrees/<projectId>/<slug>`；PR checkout 明确报 `UNSUPPORTED_REQUEST`）。
  5. `crates/paseo-daemon/src/dispatch.rs`、`manager.rs` 与 `provider_runs.rs`：实现 `agent.create.request` 原子 `initialPrompt`（含失败回滚防孤儿）、`worktree` 目标、`env`、`config.modeId`（含 `set_agent_mode_request`、`currentModeId`、`availableModes` 与 `PermissionMode` 映射）及 `images` 校验与 `0600` 落盘（`<home>/attachments/<agentId>/`，写入 `user_message.images` `UploadedImage` 并将本地附件路径附于 Provider 输入），同步放通 `send_agent_message_request` 的 `images` 与 `sourceAgentId`。
- **验证**：新增 `crates/paseo-daemon/tests/cli_rpcs.rs`（5 项端到端隔离测试），并在 `pi-dev/merge-integration-main` 通过全量 `cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo test --locked --workspace` 与 14 项 Python 集成门禁测试（使用 `CARGO_INCREMENTAL=0` 与磁盘目录 `target/wt-merge-integration-main`，零触碰生产 `~/.paseo/` 或端口 6767）。

---

## 6. 常驻集成主干与 Cargo 门禁（W5）

### 第 27 轮帧协商集成

- 从 `bf1be38` 接续。首份监督器计划确认 21 个已合入来源，新增 `rp-3k` 在 11:29:17 独立验收通过，固定提交 `b2f93c45896fab5c0863d3c6366b55daae51b4f1`。来源版本化配置要求的 Daemon 和 Relay 桥接均已验收且在当前历史内。`rp-3l` 尚未通过监督器验收，须重新核对后才能接收。
- 按 `docs/prd/rp-3k-frame-codecs-negotiation.md` 在直连和受保护 Relay 上验证帧协商、压缩分片和旧版回退。保留 `rp-3j` 的目录订阅和 1 MiB 初始输入。`paseo-protocol` 引入 `miniz_oxide`，锁文件仅新增该包与 `adler2` 及对应依赖边。
- 两个来源都改了取消与大时间线回归。取消和中断统一等首条助手回复落盘，再断言历史和进程回收。大历史在建连前生成，控制连接先完成就绪确认再加载数据，保留字节预算和原时限。台账合并双方条目。以 `target/integration/round-027/` 保存计划、门禁与提交树校验。

### 第 28 轮帧协商集成接续

- 从 `bf1be38` 接续。第 27 轮监督器快照只放行 `rp-3k-frame-codecs-negotiation` 固定提交 `b2f93c45896fab5c0863d3c6366b55daae51b4f1`，其独立验收于 11:29:17 通过；源 worktree 干净，当前 merge 暂存树保留该来源与集成主干两个父提交。快照证据位于 `target/integration/round-027/plan-initial.json`（配置 SHA-256 `19cacffc136b3c27c63f041412a4fc0b87695b0dab1b698ed5b6ceebcb8e9f19`，状态 SHA-256 `12acb09f2d0f1feff382e1e7e3701d7f2b16c8a49fde5a2904b180bad003c9c7`）。
- `rp-3l-workspace-script-tunnels` 仍是 `running`，独立验收尚未通过；即使其 worktree 已有进一步代码，也不能在本轮接收。等 `rp-3k` 集成门禁通过后提交本 merge；后续来源须等外层状态更新后重新读取独立验收与固定 SHA。
- `rp-3k` 的 `paseo-protocol` manifest 新增 `miniz_oxide`，锁文件只增加 `miniz_oxide 0.8.9`、`adler2 2.0.1` 及依赖边。首轮集成门禁在 `paseo-providers` 取消回归遇到一次 `ETXTBSY`（当时 `rp-3l` 的隔离工作区测试也在执行）；保留失败报告，并单独重跑该用例通过。等待该任务的工作区测试和严格 Clippy 结束后，全量复跑通过：79 项 Python、124 份 Cargo 测试/Doctest 汇总共 897 项，无失败、忽略或过滤；fmt、严格 all-targets Clippy 和空白检查均退出 0。Clippy 仍提示既有 `paseo-providers` manifest 未使用依赖 warning。门禁原始报告与提交树校验保存于 `target/integration/round-028/`，最终树以末次门禁报告为准；此本地集成结果不替代 `rp-3l` 的外层独立验收。

### 第 26 轮新增来源

- 监督器已有 23 个开发来源。`ff0aa60` 包含此前 20 项。按显式监督器配置和状态执行 `integration_gate.py plan`，以每项的 done、独立验收、依赖和固定提交为准。首份计划仅放行 `rp-3j` 的 `4b04c663daa7688b626438c7ea6ddf1272345915`（10:28:28），`rp-3k`、`rp-3l` 待验收。
- `rp-3j` 从 `1140c80` 分出，该基线已包含 `ff0aa60`，两者的 Rust 代码、测试和 Cargo 清单、锁文件一致。基线另含门户、规则和文档整合，直接快进会改动 `AGENTS.md` 并覆盖本节历史。双父合并只取来源相对 `1140c80` 的交付，在本分支表格中补记 `docs/LEDGER.md`，保留本分支原有规则、门户、PRD 和历史证据。按 `docs/prd/rp-3j-directory-subscriptions-and-prompt-limit.md` 验收目录订阅、释放、完整快照回退和 1 MiB 初始输入，`directorySync` 仍关闭。
- 在本轮 `target/integration/round-026/` 保留计划、来源审阅、完整门禁及 Git 树校验。各来源通过工作区门禁后再提交，后续新增来源须重新规划并复测。当前任务不发布或切换生产。
- 合入 `rp-3j` 后，`67e8e6b` 的脚本列表在无宿主配置时返回无错误空数组，`project.update` 和 `script_status_update` 可同时订阅。待验收的脚本路由也处理同一个列表请求，存在替换空视图的风险。在 `crates/paseo-daemon/tests/checkout_subscriptions.rs` 增加隔离 WebSocket 回归，验证已认证连接在无配置时读取已有工作区、组合订阅收到带正确 ID 的项目更新，释放后另一订阅继续工作。此合同不赋予脚本执行权限。

### 第 31 轮依赖验收回归

- 在 `scripts/integration_gate.py plan` 中复现了三层依赖误放行。上游独立验收失败时，已在 HEAD 且自身验收通过的中间分支跳过前置检查，导致下游仍进入 `ready`。按本节拓扑规则，所有来源先检查前置。前置不齐的中间分支列入 `waiting` 并列出 `unmet`，下游也须等待，保留已有 Git 历史。
- 在 `scripts/tests/test_integration_gate.py` 覆盖前置失败、缺失、阻塞和恢复。恢复后只按拓扑顺序列出待合入提交，跳过已在 HEAD 的中间分支。使用当前监督器快照核对结果，并对最终暂存树执行完整门禁。

### 第 44 轮合并父提交校验

- 在临时 Git 仓库模拟门禁时，`git merge --quit` 保留了 HEAD、暂存树和工作区内容，却移除了 `MERGE_HEAD`。现有指纹前后一致，门禁仍报告通过，随后的普通提交会丢失来源父提交。复现见 `target/integration/round-044/before-merge-parent-drift.json`。
- `scripts/integration_gate.py gate` 在检查前后核对集成分支、HEAD、`git write-tree` 的暂存树及当前 worktree 的 `MERGE_HEAD`，把待提交树和父提交写入报告。普通提交允许没有 `MERGE_HEAD`，双父合并只允许一个有效来源提交。合并状态出现、消失或来源改变时门禁失败。`scripts/tests/test_integration_gate.py` 覆盖上述情况，来源验收和固定 SHA 仍由集成者按计划复核。

### 第 46 轮工作区服务脚本合入

- 监督器在 11:47:25 独立验收通过 `rp-3l-workspace-script-tunnels`，构建与测试均退出 0。以 `2ad3b039edd46cf328b5e4d51ee3f41468bb287d` 为第一父提交，只合入已核对的干净来源 `280cae0ce131dffb2ae98c4278da4b6e577473fd`。监督器配置未列该来源的依赖，已按来源版本化配置额外核对 `rp-3a`、`rp-4c` 均通过独立验收且为两端祖先。范围、授权策略与 Linux 回环限制见 `docs/prd/rp-3l-workspace-script-tunnels.md`，路径见 `docs/LEDGER.md`。Cargo 清单与锁文件无来源变更。
- 来源会在无策略时给脚本列表返回错误，且测试要求 `frameCodecs` 缺席。按主干既有合同保留无配置时的无错误空列表和 `deflate-raw`，启用策略后由服务路由处理列表。继续按会话授权限制服务操作与事件，组合订阅保留项目、Provider 和脚本各自的订阅 ID 与释放行为。两端队列回归现已采用相同的暂停与显式提升方式，保留主干版本。
- 在 `target/integration/round-046/` 保存计划、来源复核、完整工作区门禁、官方 v0.21.0 SDK 两种策略的离线复测及提交树校验。默认忽略的 SDK 测试单独执行。只使用隔离 home 和临时回环端口，不发布或切换生产。

### 第 47 轮真实模型浏览器验收与 Antigravity 修复合入

- 监督器在 08:00:00 独立验收通过 `rp-4d-live-browser-e2e`，固定来源 `f3de598853592ea02d8df0e12c4a256e95674df5`。其基线 `1fa5f2d` 包含集成起点 `1b72070` 与全部 24 个既有来源。两端基线的 Rust 代码、Cargo 清单和锁文件相同。直接快进会覆盖本分支规则、历史日志和门户配置，故双父合并只取该任务的交付、对应的并行 PRD §17 与任务条目，按现有台账格式登记。
- 按 `docs/prd/rp-4d-live-browser-e2e.md` 验证隔离目录探测使用的 PATH、`--print=` 参数和每轮首次有效步骤或无步骤成功结果的启动确认。由本轮临时 home 内的离线测试复核，不启动真实模型。来源累计 agy 已用 3/3 次（含一次参数拒绝）。保留原报告及 9 张 WebP，运行 `scripts/verify_rp_4d_evidence.py` 并对最终暂存树执行全量门禁。计划、来源核对、门禁和提交树证据见 `target/integration/round-047/`。
- 首次门禁在 `cargo fmt --all -- --check` 发现 `crates/paseo-daemon/tests/provider_catalog.rs` 的子进程参数列表需要换行。只调整该列表的排版，保留原断言和隔离方式，再完整复测。

### 集成规则与历轮记录

- 集成仅在隔离分支 `pi-dev/merge-integration-main` 进行。外层监督器在子项目完成后唤醒集成任务；本地脚本每次读取一次状态快照，不自行无限轮询或派生 Agent。
- `scripts/integration_gate.py plan --state <status.json>` 结合受版本管理的子项目依赖图，列出完成且外层独立验收通过的本地分支及固定提交 SHA，按拓扑顺序排列。未完成、验收未通过、被阻塞或前置未就绪的分支不能进入计划；已是当前 HEAD 祖先的提交不重复合并。依赖缺失、循环或状态与配置不一致时明确报错，不能猜测放行。
- 第 2 轮差异记录与处理：外层新增 `worktree: false`、无代码分支的 `ops-dispatch-guardian`，隔离 worktree 内的旧配置未同步，原脚本因此拒绝整个计划。新增显式 `--config <config.json>`，允许集成者审阅并指定监督器配置的只读快照，默认仍使用版本管理中的配置；报告记录配置与状态快照 SHA-256。仅显式配置为 `worktree: false` 的任务列入 `non_sources`，不得解析或合入它的分支，也不得作为代码任务的依赖。未配置的状态项仍拒绝，不能自动忽略未知代码任务。
- 计划仅用于审阅，不执行合并。集成者核对源 worktree 干净及验收对应的提交，按固定 SHA 合并；保留原分支提交和两个父提交的 merge commit。Cargo.lock 冲突应保留各方 manifest 依赖并重新解析，PRD 冲突应保留各自约定；不回滚他人成果。
- 第 10 轮集成与目录纠正：按监督器配置快照新增 W2.3 Antigravity 来源，固定合入已完成且独立验收通过的 `dbd16c3c75eff83d7a9a5a7eb5ed6d5ffbb6e88c`，保留 §5.2 原生 print 协议范围及四 Provider 共存回归，不扩大为 daemon 接线验收。发现门禁脚本仍使用历史 `/dev/shm` 构建目录，与当前流水线磁盘 target 约束冲突；门禁强制改用 `/home/ubuntu/ws/project/rust-paseo/target/wt-merge-integration-main`，保持 `CARGO_INCREMENTAL=0`，不清理或重写历史验证证据。
- 第 11 轮起点差异与处理：进入 worktree 时 HEAD 已由外部 fast-forward 从 `6faeb56555fd843d5810437c631f2baf3835db85` 移到 Daemon `6830aa296a44304aedc8f1194f1fc572a480186d`；监督器虽报该来源 done，但独立验收仍为“未运行”，不满足本节合入条件。保留现有历史，不将这次外部快进记为已验收双父合并。计划新增 `unverified_in_head`，列出未完成、被阻塞或独立验收未通过但固定分支 tip 已是 HEAD 祖先的来源及原因；它们仍留在 waiting，不满足下游依赖。对当前树执行的本地 Cargo 门禁只证明当前树的集成检查结果，不能代替外层独立验收或补造合并父提交。本轮首轮 fmt 门禁发现 Daemon checkout 订阅测试及随 path dependency 自动纳入 workspace 的 `vendor/vt100` 未遵循当前默认 rustfmt；统一格式后继续原有严格门禁，不排除 vendor 或放宽格式规则，失败日志保留。
- 第 13 轮工具链差异与处理：当前 Rust/Clippy 工具链将 `clippy::cargo-common-metadata` 作为 `-D warnings` 门禁错误，旧 workspace manifest 缺少包描述、仓库、关键词和分类；补齐统一公共元数据及各 package 的 workspace 继承，vendor `vt100` 保留自己的描述并补齐其余字段。同步修正新工具链要求的嵌套 or-pattern；不降低严格 clippy 等级，不改变依赖或 Cargo.lock。
- 第 15 轮中断恢复与门禁收尾：接续第 11–14 轮未提交修复，保留外部快进历史和 `unverified_in_head` 报警；当前监督器仍未独立验收 Daemon，不新增已验收来源。Git refresh 回归曾把等待旧任务后的第三次读取仍命中 250ms TTL 当作所有权条件，主机调度可导致合法重新加载；改用仅测试可见的 flight 快照，直接验证失效后通道被替换、旧任务完成不覆盖新通道及其 `Arc` 结果，并保留精确两次加载断言。存储 registry 仅将辅助函数移到测试模块前并统一 rustfmt，修复 `items_after_test_module`，不放宽 lint 或改变持久化行为。完成上述收尾后对最终暂存树重跑完整门禁，记录暂存树与提交树一致性；本地测试通过仍不能替代来源外层验收。
- 第 16 轮来源验收与鉴权模块合流：监督器已独立验收 Daemon `6830aa296a44304aedc8f1194f1fc572a480186d`，该提交在当前 HEAD 历史内，按祖先接受，不补造双父合并；本轮起点包含外部已提交的 CLI RPC 补齐 `4b845bcdeba588b59ee194c75fbcd7616a7a285a`（§5.3），保留并纳入当前树全量门禁。新增来源 `rp-3e-auth-admission-compat` 已 done 且独立验收通过，核对源 worktree 干净后按固定 SHA `58bdf4576a37a0276911b6e1d9cf3a2644908e16` 保留双父合并。该来源的独立 PRD 为 `docs/prd/rp-3e-auth-admission-compat.md`，实现与文件台账见其 §3–§4；仅新增显式构造的公共准入 API、bcrypt 依赖与脱敏 Node 差分证据，不自动接到 listener 或 relay，不作为官方无凭据配对/UI 已完成的证明。接线与复测仍由 rp-3b 完成；本轮原始门禁、固定 SHA 与提交树证明保存在 `target/integration/round-016/`。
- 第 17 轮 Relay 桥接合流：监督器已将 `rp-3b-daemon-relay-bridge` 标记 done 并独立验收通过，核对源 worktree 干净、固定 SHA `498327b71dfa8e11c5953e13fc6a44c7b3e842ce` 包含当前集成主干 `8818b7b` 后，按双父合并纳入 W3.2。来源范围及文件台账见 `docs/prd/rp-3b-daemon-relay-bridge.md` §6、§17–19：TLS 出站桥接、每远端独立 Noise 状态、有界远端优先队列、重连心跳和公共准入接线；既有 bind API 与缺省配置继续严格 localCredential，正式入口须显式 `daemon.auth.mode: nodeCompatible` 才启用 Node 无密码/密码准入。Cargo.lock 新增 TLS / URL / 测试证书依赖，未移除或升级既有包版本。合入后对最终暂存树执行全 workspace 门禁并核对提交树，原始计划、来源审阅和验证证据保存于 `target/integration/round-017/`。来源的三轮 loopback project.list 数据只证明其窄口径；官方 UI、生产中继、五分钟 Provider/PTY 混合负载及其他未完成来源仍待验收，不因本次合入放行。
- 第 18 轮 PR worktree 后端合流：监督器已将 `rp-3f-pr-worktree-checkout` 标记 done 并独立验收通过，源 worktree 干净，固定交付 SHA 为 `6de73a2c08a616b99e3afc82ead002bb23373ff3`，包含当前集成主干 `2bc7c147`；按双父合并纳入，版本化配置仅新增该来源，Git / Daemon 前置均已接受，不改变其他任务配置。范围与文件台账见 `docs/prd/rp-3f-pr-worktree-checkout.md`、`docs/LEDGER.md`：仅显式 workspace 创建请求可执行有界 origin PR/MR 合成引用 fetch，支持已核对的五种 forge、legacy 字段与 action 语义，并包含取消后持久化、失败回收、输入校验和脱敏错误；普通只读 Git 查询仍不访问网络。该独立范围按其 PRD 覆盖 §5.3 的旧 PR checkout 不支持边界及 §6.1 的旧不 fetch 边界，未扩展为 forge metadata API、跨项目路由或官方 UI 验收。Cargo manifest 与 lock 均未改变；源码验证提交 `075b413` 到交付提交仅追加专属 PRD 和脱敏门禁证据。合入后对最终暂存树执行全 workspace 门禁并核对提交树，计划、固定来源审阅、门禁和离线 Node Oracle 复测证据保存在 `target/integration/round-018/`。本后端合入仅解除 CLI 的后端前置，CLI 命令 E2E、lifecycle、Node 客户端全闭环、五分钟混合负载和割接演练仍需各来源完成并独立验收。
- 第 19 轮 CLI 合流：监督器已将 `rp-3c-rust-cli` 标记 done 并于 17:50:45 独立验收通过，源 worktree 干净，固定交付 SHA 为 `86e735a0cd716bf72c5392f4f9d8d315882fd797`，包含当前集成主干 `65d9d18`；按双父合并纳入 W3.3。独立范围与文件台账见 `docs/prd/rp-3c-rust-cli.md`，PR 检出后端边界继续遵守 `docs/prd/rp-3f-pr-worktree-checkout.md`：Unix/WS 鉴权与请求关联、常用监督器命令、JSON/table/YAML、分页与 follow、有界结构化输出，以及带进程身份校验的单二进制本地启动/停止适配；不把该适配器等同于尚未交付的 W3.4 生命周期来源。CLI manifest 新增所需解析/结构化校验等依赖并移除不再直接使用的 relay 依赖；Cargo.lock 新增 53 个包，既有锁定包版本无移除或升级，共享 hashbrown/getrandom 仅增加依赖边。源码验证提交 `fca5e62` 到固定交付只更新本来源 PRD 与脱敏证据；来源 49 项 CLI 测试及独立 Oracle/窄口径串行性能结果已审阅，来源证据保持不变。合入后须对最终暂存树运行全 workspace 测试、严格 Clippy、格式/空白门禁与 CLI Node 合同复测，并保存提交树证明；本轮计划、审阅与门禁证据位于 `target/integration/round-019/`。官方 UI、生产中继、五分钟 Provider/PTY 混合负载、W3.4 和 W4 割接演练仍待各来源完成并独立验收。
- 第 20 轮 Node 双向互通合流：监督器已将 `rp-4a-node-client-compat-e2e` 标记 done 并于 19:36:32 独立验收通过，源 worktree 干净，固定交付 SHA 为 `f0e71640403ddf14383cdc3101bf99e21f6096ca`，包含当前集成主干 `aafe6ff`；按固定 SHA 双父合并纳入 W4.1。独立范围、文件台账与等待边界说明见 `docs/prd/rp-4a-node-client-compat-e2e.md` §1、§19–24：原版 SDK/CLI ↔ Rust Daemon/CLI 的隔离双向生命周期、protected Noise loopback relay，以及真实 SDK 揭示的创建 feature/receipt、legacy 路由、compound workspace 子目录和 CLI 输出修正；不改写原版 20 条 golden 或来源历史验证证据。Cargo manifest 与 lock 均未改变。集成审阅发现 `tests/node_compat/integration.mjs` 的二进制定位写死为来源任务 target，直接执行不能证明测到当前集成树；先记录差异，再让定位尊重显式 `CARGO_TARGET_DIR`，本轮只用集成专属磁盘 target 重建和复测，并保存二进制摘要及提交树证明。合入后的最终暂存树须通过全 workspace 测试、严格 Clippy、格式/空白检查、Node 离线反例和默认四方向 97 项完整入口；计划、固定来源审阅、原始门禁与复测证据存于 `target/integration/round-020/`。来源 release 窄口径性能证据仅审阅保留，不计作本轮新实测；W3.4、五分钟混合负载、割接包、官方 UI 和生产中继仍待各来源交付及独立验收。
- 第 21 轮生命周期合流合同与差异记录（合入前）：监督器已将 `rp-3d-daemon-lifecycle-supervisor` 标记 done 并于 19:53:16 独立验收通过，源 worktree 干净，固定交付 SHA 为 `fd3f6dee2f358cb1ea2dfeaf0a206382ac0d33ec`；本轮从 `eb5a9f91a8d4b8f64e7954cb3b1b41e4f4e11d8a` 按双父合并接收 W3.4。两侧共同祖先为 `aafe6ff`，必须同时保留上一轮 Node 创建/receipt/compound workspace/CLI 输出修正和本来源的 managed dispatcher、execution 持久化、共享 CLI 生命周期、受限 Provider 监督、日志、鉴权 health、TTL 与总停机 deadline。独立范围与台账见 `docs/prd/rp-3d-daemon-lifecycle-supervisor.md` §1、§12–14。审阅发现来源相对共同祖先删除了版本化配置中已接受的 `rp-3f-pr-worktree-checkout` 条目，属于旧配置回退；集成时保留当前配置及已有 PR 后端，不采纳该删除。来源 helper Oracle 默认构建仍强制写入来源专属 target；本轮显式传入从集成 target 重建的探针和二进制，不调用该默认构建路径，不改写来源历史报告。另发现 Node 互通适配器 `publishDiscovery` 无条件重写 `paseo.pid`，会覆盖正式生命周期发布的 start ticks / boot / server 身份，使正常释放跳过并损害重启恢复验证；隔离反例已证明字节被覆盖。集成修正要求：存在的 PID 记录须匹配当前子进程与端点并逐字节保留，只有文件缺失时才独占创建测试 fallback；不匹配或损坏记录报固定脱敏错误，补保留身份与拒绝覆盖回归。Cargo.lock 增加 chrono clock 所需时区/平台依赖，须核对既有包版本及跨 crate 公共接口。合入后在最终暂存树执行全 workspace 测试、严格 Clippy、格式/空白门禁，复跑生命周期 helper/真实 SDK 恢复/CLI 对拍及 Node 四方向互通，保留来源证据、二进制摘要和提交树证明；计划、固定来源审阅与原始结果存入 `target/integration/round-021/`。来源三轮 ping/RSS 是其窄口径验收，不作为本轮新性能实测；五分钟混合负载、割接包、官方 UI 与生产中继仍待独立验收。
- 第 22 轮高并发来源合流合同（合入前）：监督器已将 `rp-4b-high-concurrency-bench` 标记 done 并于 04:07:34 独立验收通过，源 worktree 干净，固定交付 SHA 为 `45b897a48892450d511f484158ec9f9d9c9cca66`，包含本轮起点 `92dbf6d3e026f6c02cf4987f685126b37b8b3721`；只接收此固定来源，按双父合并保留全部已接受历史。范围和路径台账见 `docs/prd/rp-4b-high-concurrency-bench.md` §7、§12–14：真实 Node/Rust WS 与 CLI、10 个离线 Pi RPC 子进程、50 长连接与 20 CLI/s 的开放式负载；Pi responseId 有序传递、共享且有界的流式编码、冻结热历史与最多 21 行 typed tail shadow，以及证据充分时的 projected tail 快捷路径。保持 lifecycle owner、持久确认、流 FIFO、慢客户端隔离、schema/页预算/游标回退和 Node 双向互通合同；Cargo manifest 与 lock 均无来源改动，公共 ProviderEvent / SessionFrame / Relay API 扩展须由全 workspace 门禁核对。来源三对串行 300 秒结果仅作为固定来源证据审阅保留：Rust 每轮 15000 长连接与 6000 CLI 均成功，长连接总体 P99 7.87/8.16/18.79ms，最慢命令 P99 27.90ms，空闲 RSS 20.62–20.82MiB、负载 VmHWM 31.70–32.18MiB，CLI 冷启动 P99 3.02–4.55ms；第 3 轮网络 CLI 总体 P99 54.90ms、logs 83.68ms 必须单列，不能宣称所有请求均小于 50ms。Node 三轮均有失败，compare 退出 1，提速和内存收益倍率保持 null。合入后的当前集成树须通过完整 Python/Cargo 测试、严格 Clippy、格式/空白门禁，重建集成专属 target 的 daemon/CLI/探针，复核 Provider 消息身份、Node 投影/协议差分、真实负载冒烟及四方向互通，保存二进制指纹、门禁与提交树证明；新冒烟不能冒充重跑三轮正式测量。证据位于本 worktree 的 `target/integration/round-022/`，不改写来源历史报告。首次 Cargo 门禁在慢 socket 回归的客户端排空阶段超时，健康端已连续收齐 420 条事件；原因和修正合同先记入来源专属 PRD §15，改用现有服务端连接/会话指标确认不读慢端已被驱逐，再对保持打开的健康端做 ping/pong 并断言关闭后计数归零，不改变运行时、负载、写超时或通过阈值。整包 571 项 Cargo 测试通过后，严格 Clippy 发现两处 head 冗余绑定与新增 Pi 身份字段导致的内部大枚举变体；按专属 PRD §15 删除冗余绑定、对 RunningProvider 的 Pi 会话增加 Box 间接层，不使用 lint 豁免，并重新验证最终树。来源正式测量不覆盖这项内部表示差异。Clippy 另发现 capsule 测试入口重复嵌入两个已独立执行的集成测试文件并重复加载 capture 模块；删除该入口的重复嵌入，11 个用例继续由原 Cargo 测试目标执行，不删独立覆盖、不豁免 lint，最终计数去重。`rp-4c-cutover-readiness-pack` 尚未 done 且未独立验收，不得合入；割接包、官方 UI 与生产中继不因本轮通过而放行。
- 第 23 轮接续验证：固定集成提交 `6ed399c3559ff099f2627d6b140d78c27a8babb8` 的第 22 轮后台 runner 已完整退出 0，15 步检查全部通过。当前集成专属 target 重建的 debug/release 二进制均保存 SHA-256；47 项 Node 离线、44 项生命周期/CLI、97 项四方向互通、22 条协议差分、16 组/272 页完整投影、112 次页预算拒绝和 14 次坏 schema 拒绝通过，真实 Node/Rust quick 各 100 次长连接与 40 次 CLI 全成功且各 200 帧 wire Schema 通过，测试目录及进程残留均为 0。本轮重跑 Pi live 两轮消息身份及协议 Oracle，并在相同 release 指纹下做 30 秒隔离诊断：50 长连接、20 CLI/s、10 个真实离线 Pi 子进程，1500 次长连接和 600 次 CLI 均成功，30000 条业务流记录零缺口/重复/乱序；长连接总体 P99 10.30ms、网络 CLI P99 20.63ms、空闲 RSS 20.86MiB、负载 VmHWM 30.71MiB，20 次 CLI 冷启动 P99 3.05ms，正常回收自有进程和临时目录。30 秒及 quick 均不具正式验收资格；不将 quick 输出的观察倍率升级为正式收益，不把来源三对 300 秒数据移植到含内部 Box 差异的新集成二进制。Node 正式失败基线及收益 null 保留。版本化脱敏摘要为 `docs/validation/merge-integration-round23.json`，原始报告、可复现 runner、指纹与门禁保存于 `target/integration/round-022/` 和 `round-023/`。本轮没有新增已完成来源；16 个已接受来源均为主干祖先，`rp-4c-cutover-readiness-pack` 正在正式开发但仍未 done、未独立验收，继续等待，不合入其未完成分支。
- 第 24 轮官方页面核心门槛合流合同（合入前）：监督器已将 `rp-3g-hosted-client-compat` 标记 done 并于 06:30:48 独立验收通过，源 worktree 干净，固定交付 SHA 为 `af9744a88d0dcd14b1e7f753c380ad876c400953`，基于本轮起点 `0e80a45277992d10220fcef96153de220622b5b4`；按固定 SHA 双父合并接收。范围与文件台账见 `docs/prd/rp-3g-hosted-client-compat.md`、`docs/LEDGER.md`：严格 WebSocket 子协议列表校验与 Node 选择顺序、保持 hello 独立鉴权、真实 project.add 稳定 ID/并发去重/持久化重开、精确子目录项目和 workspace FK/Agent placement；只在合同完成后声明 projectAdd/stableProjectIdentity，不整体升级为 v0.21.0。Cargo manifest/lock 无来源改动。首轮全 workspace 门禁发现既有 CLI PR 检出回归：空子目录拼接给持久化 cwd 加上末尾 `/`，与 Agent/CLI 规范化路径不再相等；先在来源专属 PRD 的集成差异节记录，再让空子目录直接复用 worktree 根路径，仅非空时拼接，保留原 CLI 断言与新子目录测试。失败证据为 `target/integration/round-024/pre-fix-gate.{log,json}`，修正后的当前树须重新完整验收，不能把来源原验收转授给修正后的二进制。来源 Node/Playwright Oracle 把构建目录固定为来源 target 且写入来源历史证据；集成复测须支持显式集成专属 target 与独立输出目录，保留来源报告逐字节不变，并从集成 target 重建实际使用的 daemon/CLI。最终暂存树须通过完整 Python/Cargo、严格 workspace/all-targets Clippy、fmt/空白门禁，以及来源 Node/官方页面 Playwright 和既有四方向互通；原始计划、审阅、门禁、二进制指纹及提交树证明存入 `target/integration/round-024/`，版本化摘要为 `docs/validation/merge-integration-round24.json`。监督器配置新增的 `rp-3h-latest-v021-compat` 仍未 done，`rp-4c` 完整页面生命周期及割接包仍被阻塞；均不能合入或以本轮核心能力复测代替其独立验收。新建 rp-3h 分支最初指向本轮起点，被计划列入 unverified_in_head 仅说明基线祖先关系，不接受其未提交或未验收工作。
- 第 24 轮复测结果：固定来源双父合并提交为 `70d43b31c36af83b5fd56e07801326bae911bf6d`，已验证提交树与门禁暂存树完全一致；修正后的运行时树通过 76 项 Python、89 组/564 项 Cargo（0 失败、0 忽略）和严格 workspace/all-targets Clippy 命令、fmt/空白检查。该次完整测试使用 `RUST_TEST_THREADS=1`，先前默认并行门禁先后出现 Diff 中间快照及 Provider 探针计数失败，日志、单项重跑及后续结果均保留，根因未证实，未改 Provider/缓存/断言/阈值；不能将串行通过表述为并行失败已消除。Clippy 命令退出 0，但当前 Cargo 仍输出既有 manifest 未使用依赖 warning，不声称所有工具输出零 warning。集成 debug daemon/CLI 重建并记录 SHA-256 后，47 项 Node 离线、两种密码策略各 15 个握手 case 的真实 Node 差分/稳定项目 SDK 与旧 CLI、Chromium 159 驱动未修改官方 v0.21.0 页面的 8 项 direct/鉴权/添加项目/重开检查、97 项四方向互通均通过；浏览器只放行本次随机 loopback WS 并阻断其他 WS，证据只有脱敏 JSON/WebP，自有目录/进程残留为 0。Oracle 路径检查的 ROOT 末尾分隔符误拒绝已规范化修正，失败样本保留，来源历史报告不覆盖。运行时已改变，本轮没有新 release/性能/RSS测量，不转授第 23 轮或来源旧成绩。最终版本化摘要为 `docs/validation/merge-integration-round24.json`；最终暂存树继续运行完整门禁和提交树证明。最新一次计划中 17 个已接受来源均在 HEAD 历史内，无新可合入项；外部 `rp-3h` 与 `rp-4c` 仍须完成且监督器独立验收通过后才能恢复本集成任务，不因核心添加项目页面通过而放行完整 lifecycle/割接。
- 第 25 轮 Provider 目录合流合同（合入前）：监督器已将 `rp-3i-provider-catalog-compat` 标记 done 并于 09:44:55 独立验收通过，源 worktree 干净，固定交付 SHA 为 `5f7c9e180e0a9aaf96d58836662669724491b36d`（实现提交 `9861608c28b411533fad8832d8b541582d41e5c1`），基于本轮集成起点 `c7ab28347d7c8a44390ddd394dc3c96100b6e84a`；仅按该固定 SHA 双父合并。范围与台账见 `docs/prd/rp-3i-provider-catalog-compat.md`、`docs/LEDGER.md`：四 Provider 无 prompt 目录发现，已鉴权 direct/Relay 公共 models/modes/available/features/controls RPC，完整 snapshot 拉取、选择性刷新及连接内推送，分片 Singleflight、共享 Agent 进程预算、断连等待者独立释放、停机进程组回收与快照发布乱序保护。只公布执行器可兑现的模式子集和 `providersSnapshot`/`providersSnapshotCwd`，不接收未完成的 rp-3h，不声明 compact/hash/reference、安装诊断、原生 effort 或完整官方页面生命周期。Cargo manifest/lock 无来源改动；Pi 缺失 models 不再伪装空成功、进程组 reap 与 Singleflight 刷新扩展须由全 workspace 回归核对。当前监督器配置共 22 项，新增 rp-3i、rp-3h 并更新 rp-4c 的依赖；版本化旧图仍缺动态任务，继续使用只读显式配置与状态快照，保留全部输入 SHA-256。监督器 rp-3i 无显式依赖，来源版本化条目列出 Pi/Claude-Codex/Daemon/rp-3g 四项依赖，均额外确认已 done、独立验收通过且在本轮起点历史内，不绕过任何前置。合入后最终暂存树须通过完整 Python/Cargo、严格 workspace/all-targets Clippy、fmt/空白门禁；从集成专属磁盘 target 重建 daemon/CLI 并保存指纹，以来源支持的显式证据目录复跑两版 SDK × direct/protected Noise 四组合目录差分，以及既有 Node 四方向互通和官方页面添加项目回归。源历史证据逐字节保留，原始计划、审阅、门禁、复现 runner 与提交树证明存入 `target/integration/round-025/`，版本化摘要为 `docs/validation/merge-integration-round25.json`。本轮不测 release 性能/RSS，不转授旧成绩；rp-4c 须基于本次合入固定候选恢复完整页面生命周期与割接包，rp-3h 仍须完成并独立验收后才能合入。
- 第 25 轮复测结果与新版本差异：双父合并 `a4cff01f9485b7ec007127804e32d2581e56d37f` 的提交树与首轮门禁实测暂存树一致，完整通过 76 项 Python、91 组/588 项 Cargo（0 失败、0 忽略），以及严格 workspace/all-targets Clippy、fmt/空白检查；相对上轮增加 24 项目录相关测试。仍显式使用 `RUST_TEST_THREADS=1`，不宣称上一轮并行时序失败已解决；Cargo 仍输出既有 paseo-storage manifest 未使用依赖提示。集成专属 target 重建的 debug daemon/CLI 指纹在全部回放前后不变；47 项 Node 离线、v0.18.2/v0.21.0 SDK × direct/protected Noise 四组合目录合同、两种密码策略各 15 个握手 case 的 Node 差分及项目/旧 CLI/重开、真实 Chromium 官方页面 8 项鉴权/项目添加/重开检查、97 项四方向互通均通过。目录四组合明确验证 12 个并发刷新只启动 1 个探针、选择 Provider/cwd、失败恢复、监听释放和断连后 leader/child 回收；131 份来源历史验证文件逐字节不变，自有临时目录/测试进程残留为 0。实际官方页面已变为 `v0.21.1`，bundle SHA-256 为 `96b324f8c41a32af9bd4ccfaf7678848192130be018cbeb97c491267a2e1cc4d`，与来源 PRD 和上轮页面的 v0.21.0/hash 不同；本轮仅上述页面范围实测，SDK 仍为两版只读基线，不假定新页面与 v0.21.0 全量合同相同。v0.21.1 的其余协议差异与完整页面生命周期留待 rp-3h/rp-4c 核实，本轮不改只读安装、不把来源 v0.21.0 结论转授为 v0.21.1 全量通过。脱敏摘要见 `docs/validation/merge-integration-round25.json`，原始证据见 `target/integration/round-025/`；最终文档暂存树继续执行完整门禁与提交树证明。
- `scripts/integration_gate.py gate` 仅在上述隔离分支运行，要求新文件和所有修改均已暂存，确保待提交内容与实测内容一致；强制 `CARGO_INCREMENTAL=0` 和上述专用磁盘 target，依次执行脚本测试、`cargo fmt --all -- --check`、`cargo test --locked --workspace`、`cargo clippy --locked --workspace --all-targets -- -D warnings` 及 diff 空白检查。任一失败即停止，输出命令、返回码及门禁前后受版本管理文件状态的 JSON 证据；未解决的冲突不得运行或提交。
- 脚本及测试路径为 `scripts/integration_gate.py`、`scripts/tests/test_integration_gate.py`，本轮原始日志和门禁报告存入本 worktree 忽略的 `target/integration/`。交接记录本轮合入 SHA、实际测试结果及尚未完成的上游；部分基础 crate 全绿不能宣称整体产品已完成。
- 第 2 轮日志差异：W2.1 已提交的 Cargo 验收原始 `.log` 含命令自然输出的末尾空行。为保留源证据逐字节不变，`.gitattributes` 仅对 `crates/paseo-providers/tools/results/**/*.log`（含该目录直接文件）关闭 `blank-at-eof` 空白规则，其他空白错误与所有源码检查保持启用；不修写上游历史日志。
- 第 3 轮 Provider 合流差异：W2.1 的 `ProviderEvent` / `ProviderError` 与 W2.2 同名类型具有不同事件、错误与生命周期语义，不能合并两个 glob re-export。保留根路径 W2.1 API 和 W2.2 `contract` 模块 API；根路径显式导出 W2.2 独有类型及 `CodecEvent` / `CodecError` / `CodecResult` 别名。W2.2 测试及示例改用 `contract` 中的类型，逻辑及原始验证数据保持不变。`AgentProvider` 当前只由 Pi 实现，`ProviderRegistry` 当前注册 Claude/Codex，统一 daemon 路由仍是 W3.1 的接线范围，不宣称三者已共用单个运行时。新增 `tests/provider_coexistence.rs` 在同一个 Tokio 进程中运行三种 fake Provider，验证并行对话、关闭一个后另两个仍可继续，以及进程组清理隔离。

## 6.1 W1.4：有界异步 Git / Worktree / Diff 服务

- 实现范围：`crates/paseo-git/`。提供工作树仓库探测（含 linked worktree 的公共 Git 目录）、本地/远端分支、worktree 枚举/创建/归档、porcelain v2 status、numstat diff 摘要。Git CLI 是本地仓库执行后端，服务、调度、缓存和解析均为 Rust / Tokio；不使用 Node、文件 watcher 或网络 fetch。
- 同一规范化工作树与同一读取类型共享一份进行中任务及短 TTL 结果（包括短期错误缓存）；路径解析也使用单独的有界 TTL/Singleflight 表，避免每个别名请求都排队执行文件系统探测。默认最多 4 个 Git 子进程，排队不消耗命令执行超时。结果及路径缓存各自按键分片且有容量上限，不持有全局异步大锁。首个请求取消不取消共享读取；命令设置执行期限和输出大小上限，错误不得伪装为干净仓库或空列表。
- 支持含空格、中文、制表符和换行的文件名，status / worktree / diff 使用 NUL 分隔格式。工作树路径按真实路径归一化，子目录和符号链接归入同一工作树；不同 worktree 的 status 不混用。裸仓库不在工作树服务范围，显式返回错误。
- 创建支持新分支、已有分支和 detached HEAD；归档仅移除已注册的 linked worktree，保留分支，默认拒绝脏文件、锁定、主工作区和未注册路径。仓库内写操作串行，写操作前后使该仓库已登记工作树的读取缓存失效，外部编辑由显式失效或 TTL 更新。读取是短期快照，不承诺与正在进行的写入事务隔离。
- 验收使用独立临时 Git 仓库：50 个同时请求同一工作树的 status 只执行 1 次底层 Git，冷批次与热缓存 P99 目标均 < 20ms。持续轮询（首批冷读 50 次 + 热读 5,000 次）的整体 P99 作为补充指标，不能替代冷批次门槛。验证 50+ worktree 并发查询、实际子进程并发上限、TTL/失效、首请求取消、错误合并/恢复、损坏仓库 fail-closed、脏工作区归档保护、中文及特殊路径、未提交仓库、冲突、重命名和二进制 diff。
- **性能验收（第 3 轮重复严格验证通过）**：5 次独立测试进程均启用 `PASEO_GIT_REQUIRE_COLD_P99=1`，全部通过冷/热/整体 P99 < 20ms 门槛。每次 50 冷请求仅执行 1 次 Git，冷批次 P99 为 3.976–14.286ms，5,000 热请求 P99 为 0.031–0.296ms，5,050 次整体 P99 为 0.648–2.239ms；52 个独立脏 worktree 每次均 0 错误，配置 2 并发时峰值为 2。Rust 测试进程 RSS 为 5,956–6,784 KiB（不含 Git 子进程）。完整原始报告、复测命令和环境口径见 `crates/paseo-git/tests/evidence/w1-4-round3.json`；整包 22 项测试及 clippy 均通过，本子项目功能与性能验收完成。
- **性能边界与历史差异**：上述通过范围为 4 worker、tmpfs 临时小仓库的 5 次独立进程测量，并非任意主机负载、仓库大小或磁盘条件下的硬实时保证；复测未停止其他项目进程，记录的后 4 次主机 1 分钟负载约 12.54–12.85，不能称为已取得专属低争用 CPU 窗口。前两轮通过样本仍见 `crates/paseo-git/tests/evidence/w1-4.json`；此前共享主机争用下冷批次曾达 20–120ms，整体 P99 曾达 44.398ms，失败样本 `w1-4-latest.json` 继续保留，不以本轮通过覆盖历史。全部绝对延迟门槛仍需显式启用严格模式，普通测试仅检查功能、合并和并发边界；整体 P99 不能替代冷批次门槛。首次大型仓库扫描、慢盘或建 worktree 的延迟单独报告。
- 验证命令：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-1d-git-worktree-service cargo test -p paseo-git`。

## 7. 未决事项（割接前确认）

- 正式将宿主机 `127.0.0.1:6767` 从 Node Paseo 切换至 `rust-paseo` 前，需由用户单独确认灰度切换窗口与回滚预案（本阶段仅构建、对拍验证与隔离实测，不触碰生产 Daemon）。

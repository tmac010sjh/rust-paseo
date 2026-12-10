# W3.1 多线程 Tokio Daemon 与分片 AgentManager

- 子项目：`rp-3a-daemon-ws-core`
- 对应总 PRD：[rust-paseo-core.md](rust-paseo-core.md)，范围为 daemon 的本地传输、状态及请求分发。
- 阶段：第 55 轮修复默认官方 SDK 的事件能力协商降级；第 54 轮已补齐 One-Pump C 的事实所有权、失效围栏和 checkout status 订阅生命周期。六项前置已完成；完整终端能力、剩余请求、官方客户端及性能/RSS 仍单独验收，阶段结果不代表最终兼容验收。
- 只读 Oracle：`/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/{protocol,server,client}`，实查版本 `0.18.2`。总 PRD 的顶层模块路径在本机不存在，实际模块嵌套于 CLI；此处记录差异，不改上游安装。

## 目标与边界

最终提供多线程 Tokio 本地 TCP WebSocket 和 Unix Domain Socket WebSocket；本地默认监听 `127.0.0.1`，端口可配。读取显式 `--home` 下的 `local-credential`，在 hello 完成鉴权后才接纳业务消息。连接和写入均有超时、容量上限，慢订阅者不得拖慢发布者、其他客户端或心跳。

第 3 轮开始接入正式公共接口：优先交付经过 protocol schema 验证的 SessionDispatcher、hello 初始状态、持久化 Project/Workspace 与 Agent 请求；随后接入 Provider、canonical/projected timeline、PTY 与 Git。保留已有分片内存、回放和背压边界测试。凡尚未接入的请求必须显式返回错误，不用夹具应答冒充完整支持；验证和交付记录逐项标明范围。所有磁盘操作交给 storage 异步 API 或 `spawn_blocking`，不在 Tokio worker 执行同步 I/O。

## 冻结的内部数据结构

1. `AgentManager` 使用随机种子的固定分片 HashMap；分片锁只用于查找/插入 `Arc<AgentCell>`，随后立即释放。每个 Agent 独立 Tokio Mutex，将状态更新、序号分配、回放缓冲和广播发布串行化；持锁期间只做有界内存操作，不执行 I/O 或其他 await。
2. `AgentSnapshot`：`id/provider/cwd/workspace_id/title/phase/archived/revision`。`RunToken` 是每次运行独立的递增代号；取消/归档令旧 token 失效。旧 Provider 的完成/输出不得复活已取消或归档的运行。`revision` 是内部变更计数，不冒充 wire 时间戳。
3. `TimelineCursor { epoch, seq }`、`TimelineEntry { seq, payload }`、`TimelinePage { entries, cursor, gap, reset }`。每个 Agent 的 epoch 独立，序号从 1 开始且不超过 JS 安全整数；内部原型 payload 为有界 JSON，最终映射到前置协议的 canonical/projected timeline 类型。
4. 回放同时限制条数、累计 JSON 字节数和单条 JSON 字节数；广播环容量独立限制。事件通过 `Arc` 共享。创建订阅时在同一 Agent 锁内先创建 receiver 再取回放快照，确保快照与实时流之间没有空窗或重复。
5. 无 cursor 返回保留的完整窗口；同 epoch 的 after cursor 返回更晚条目。窗口前的 cursor 设置 `gap=true`；不同 epoch 或超出当前 head 的 cursor 设置 `reset=true` 并返回窗口。广播 lag 是显式错误，订阅终止，客户端必须重新补读；绝不静默丢消息后继续伪装连续流。
6. `Directory` 按 project ID 分片；Project 与其 Workspace 在同一个分片事务中修改，因此删除 Project 与创建 Workspace 不产生孤儿。Workspace CRUD 以 `(project_id, workspace_id)` 定位；存在未归档 Workspace 时拒绝删除 Project。全量 list 是各分片快照，不承诺跨分片线性一致。
7. `RefreshCache<K,V>`：每 key 一个可取消安全的 Tokio OnceCell；初始化期间合并请求，成功值按 TTL 缓存，失败不缓存。取消初始化者后允许其他调用者接任。分片锁不跨初始化 await，独立 key 不互相串行。

## 已核实的 wire 与 CLI 合同

- WS hello 位于顶层：`{type:"hello", clientId, clientType, protocolVersion, auth?:{kind:"localCredential",token}}`。clientType 枚举 `mobile/browser/cli/mcp/hub`。协议也允许 password，但本地原型只接受 localCredential，不将 HTTP Bearer 当成本地凭据。
- `local-credential` 是 32 随机字节的 base64url 无 padding 编码（43 字符），文件可有末尾换行；比较使用恒定时间字节比较，不输出凭据。存储前置负责原子生成/轮换，本轮只显式读取隔离 home。
- `ping`/`pong` 是 WS 顶层消息。业务消息必须包装为 `{type:"session",message:{...}}`。hello 成功的完整初始 status/目录推送由正式协议路由负责，不编造 `hello.ok`。
- `project.list.request` / `project.remove.request` 是实际消息名。Agent list/get/send/cancel 并非统一 `agent.*`：分别为 `fetch_agents_request` / `fetch_agent_request` / `send_agent_message_request` / `cancel_agent_request`。创建为 `agent.create.request`；归档兼容 `archive_agent_request` 和批量 `close_items_request`。补读 Oracle 后纠正初稿仅记录批量关闭的遗漏；两种入口均已冻结在 fixtures 中，正式路由不可遗漏 legacy 入口。
- Workspace list/archive 为 `fetch_workspaces_request` / `archive_workspace_request`；创建为 `workspace.create.request`。Timeline 为 `fetch_agent_timeline_request` 与 `agent.timeline.set_subscription.request`，cursor 为 `{epoch,seq}`。
- 最终 daemon 启动参数冻结为 `--home <explicit-path> --listen <ip:port> [--unix-socket <path>] [--worker-threads <positive>]`。TCP 测试用 `127.0.0.1:0`，socket 放临时 home。`--home` 解析与生命周期集成由 W3.4 协作提供；本轮保持 main 入口，不额外占用正式 CLI。
- 本地传输原型配置默认 `127.0.0.1:0`，避免无意占用生产默认端口；正式固定端口由生命周期/CLI 集成时显式传入。`shutdown()` 会排空连接任务并仅删除自己绑定的 socket inode，拒绝覆盖现有 socket/文件。
- 本地传输原型只负责已验证 hello、顶层心跳及 session 通道，将 session payload 交给上层有界通道；不提前复制前置项目的完整消息 schema。handshake 差分仅比较已实现的 hello 字段，session 语料仅验证 Node schema，不将其报告为完整 Rust wire 兼容。
- 第 2 轮补齐传输验证合同：不读取输出的 Unix 客户端触发写超时后释放连接名额与 session 通道，其他连接持续响应；关闭服务须能立即回收正在阻塞写入的任务。TCP 为多帧交互启用 `TCP_NODELAY`，避免小型状态帧后的 timeline 帧被 Nagle 延迟；用只含夹具请求的 50 客户端本地网络基准记录优化前后原始数据。
- 50 客户端订阅测试须逐条验证实时序号、全部断线后的回放和重连后的实时序号。网络基准独立使用临时 home/凭据、回环端口 0、合成请求与短期负载；它不替代真实 Provider/持久化/官方客户端的 5 分钟验收，也不把同进程客户端+服务端 RSS 当成 daemon RSS。

## 正式集成请求矩阵

| 请求族 | 下游 | 完成标准 |
| --- | --- | --- |
| hello / project list/remove / workspace list/create/archive | protocol + storage + git | 初始握手、requestId/error envelope、原子持久化与恢复匹配 Node |
| agent create/list/get/send/cancel/archive | protocol + storage + providers | token 隔离、messageId 去重、权限/状态、取消进程组正确 |
| timeline fetch / subscribe / reconnect | protocol + storage | epoch/seq、canonical/projected 分页、补读或显式 reset/gap、慢连接退出 |
| terminal create/input/resize/subscribe/kill | protocol + pty | 二进制终端帧与订阅清理、独立输出背压 |
| git/status/diff/worktree | protocol + git | 有界任务池、Singleflight、取消和一致错误响应 |

## 文件路径台账（仅本子项目，不修改 AGENTS/ROADMAP）

| 路径 | 职责 |
| --- | --- |
| `docs/prd/rp-3a-daemon-ws-core.md` | 本 PRD、冻结合同、差异与验证入口 |
| `crates/paseo-daemon/src/{auth,sharded,manager,timeline,directory,singleflight,transport}.rs` | 无前置实现依赖的核心原型 |
| `crates/paseo-daemon/src/{dispatch,persistent_directory,resource_locks,server}.rs` | 正式 schema 分发、持久化目录、资源级队列与有界会话所有权 |
| `crates/paseo-daemon/src/{durable_timeline,durable_runs,provider_runs,session_context}.rs` | 每 Agent 有界单写者、运行代号围栏、Provider 进程所有权、提交后广播、受限磁盘分页与连接拥有的订阅任务 |
| `crates/paseo-daemon/tests/{provider_dispatch.rs,fixtures/provider_peer.py}` | 三类 Provider 的真实离线子进程、WS 输出、去重、取消和进程组回收 |
| `crates/paseo-daemon/src/{terminal_service,terminal_streams,terminal_screen,terminal_model,terminal_wrap}.rs` | 共享 PTY 的有界生命周期、单写者 ANSI 屏幕、incoming-wrap 与安全 cut、capture/replay、会话拥有的二进制 slot、输入/resize、背压和订阅清理 |
| `vendor/vt100/src/{grid,screen,perform,row,lib}.rs`、`scripts/rp-3a-terminal-region-boundary.mjs` | 屏幕内核滚动区/origin、独立保存槽与 tab stop 解析/只读查询/恢复；独立 Node 源状态、SDK replay 差异和 BCE 边界对拍 |
| `crates/paseo-daemon/src/{terminal_screen_tests,terminal_stream_tests}.rs`、`tests/terminal_dispatch.rs`、`scripts/rp-3a-terminal{,-screen}-oracle.mjs` | 屏幕/背压单测、隔离 PTY + TCP/Unix 集成、只读 Node SDK/codec/xterm 的 live 和 replay/capture 验证 |
| `crates/paseo-daemon/src/timeline_projection.rs` | 对照 Node 增量投影、identity/assistant/reasoning 合并、source coverage 分页与整轮边界；有界 blocking reader |
| `crates/paseo-daemon/src/{terminal_collections,terminal_collection_tests}.rs`、`scripts/rp-3a-terminal-collection-oracle.mjs`、`crates/paseo-daemon/fixtures/terminal-collection-oracle-result.json` | per-connection legacy directory slots、完整过滤快照/失效扇出/活跃 PTY 退出与归档移除、strict SDK 与 Node controller lifecycle Oracle |
| `crates/paseo-daemon/src/{diff_subscriptions,git_execution,git_routes}.rs`、`tests/diff_subscriptions.rs`、`scripts/rp-3a-diff-subscription-oracle.mjs`、`fixtures/{diff-subscription,git-diff-round37}-oracle-result.json` | 连接所属 legacy diff 槽位、独立有界顺序控制队列、共享 Git Singleflight、变化轮询/替换围栏/背压退出、TCP/Unix 与只读 Node checkout/SDK Oracle，以及本轮持续/一次性读取回归证据 |
| `crates/paseo-daemon/src/{git_mutations,git_mutation_tests}.rs`、`tests/git_mutations.rs`、`scripts/rp-3a-git-mutation-oracle.mjs`、`fixtures/git-mutation-oracle-result.json` | 第 48–50 轮当前分支重命名/本地刷新、仓库级写入队列、断线后完成与读缓存失效、隔离 TCP/Unix 和只读 Node/SDK 验证 |
| `crates/paseo-daemon/src/{checkout_pipeline,checkout_pipeline_tests,checkout_events,checkout_event_tests}.rs`、`crates/paseo-daemon/tests/{checkout_pipeline,checkout_subscriptions,auth}.rs`、`crates/paseo-storage/src/registry.rs`、`crates/paseo-storage/tests/branch_batch.rs`、`scripts/rp-3a-checkout-status-oracle.mjs` | 第 53–55 轮共享事实需求/退休、checkout status 首帧与连接所有权、文件队列内事实围栏、条件批量分支补写及隔离网络/Node 验证；第 55 轮 `dispatch.rs` / `server.rs` 按服务端声明协商 legacy 事件模式 |
| `crates/paseo-daemon/tests/terminal_dispatch.rs` | 正式 Timeline 持久化/分页、真实 WebSocket 订阅切换与断线恢复 |
| `crates/paseo-daemon/tests/timeline_projection.rs`、`scripts/rp-3a-projection-oracle.mjs`、`fixtures/projection-cases.json` | 合并/整轮/游标向量、只读 Node TimelineProjection 与 canonical 扩展差分；strict SDK 默认分页由 timeline-oracle 验证 |
| `crates/paseo-daemon/tests/session_dispatch.rs` | 正式目录/Agent CRUD、重启恢复、创建去重和 50 客户端并发重连 |
| `crates/paseo-daemon/tests/` | 多线程状态/背压/取消/并发补读与隔离传输测试 |
| `crates/paseo-daemon/examples/` | 离线 hello 差分输入适配、可重复的内存基准 |
| `crates/paseo-daemon/fixtures/` | 无凭据的协议/并发基准语料 |
| `scripts/rp-3a-daemon-oracle.mjs` | 只读加载 Node schema 的离线 Oracle；不连接生产 daemon |
| `scripts/rp-3a-timeline-oracle.mjs` | 使用真实 v0.18.2 strict DaemonClient 对隔离二进制进行 canonical/订阅闭环验证 |
| `scripts/rp-3a-provider-oracle.mjs` | 使用真实 v0.18.2 strict DaemonClient 对隔离二进制与三种离线子进程执行 send/去重/cancel/回收验证 |

## 验证与退出条件

- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon`。历史章节中的 shm 命令仅为当时记录，当前一律使用此专属磁盘 target。
- 并发单测使用 Tokio 多线程 runtime、屏障和明确超时，覆盖唯一插入、不同 Agent 并发、同 Agent 序号连续、快慢订阅隔离、快照/实时衔接、取消后陈旧输出、归档不可复活、Project 删除竞争、Singleflight 取消恢复。
- 传输测试仅使用临时 home、TCP 端口 0 与临时 Unix socket，覆盖无凭据/错误凭据、hello 超时、多个客户端、断线重连与有界关闭，不启动真实 Provider。
- Oracle 脚本导入本机真实 v0.18.2 schema；对预研 fixture 逐条比较成功/失败。若依赖缺失要清楚报错，禁止把跳过算作通过。
- 基准只报告本原型实测吞吐/耗时，不把它等同于总 PRD 的 50 客户端 5 分钟生产负载，不臆造 P99/RSS 改善。
- 预研全部提交后 `pre_research_done=true, progress_pct=60, done=false`，等待已知前置；正式阶段完成全部请求与端到端兼容才可 done。

## 第 1 轮预研验证结果

- `cargo test -p paseo-daemon`：26 项测试通过，包含真实临时 TCP/Unix WebSocket 的 8 客户端并发订阅和重连补读、连接/待接纳会话/收发消息容量上限、凭据校验、半开握手、队列溢出、任务回收与 socket 路径所有权。订阅的业务 dispatcher 是测试夹具，不启动 Provider，不冒充正式请求路由。
- `cargo clippy -p paseo-daemon --all-targets -- -D warnings` 与 `cargo fmt -p paseo-daemon -- --check` 通过。Cargo 仍报告原有 `paseo-{git,providers,pty,relay}` 四项尚未接入的依赖警告，正式适配阶段处理；Clippy 无 Rust 代码警告。
- `scripts/rp-3a-daemon-oracle.mjs`：20 条 hello 核心字段向量完成 Rust/Node 接受结果差分；29 条 session 请求向量由真实 Node schema 验证。结果保存在 `crates/paseo-daemon/fixtures/oracle-result.json`。后者不是 Rust 请求兼容验收；hello 的 capability/permission 扩展字段仍待最终协议 crate 校验。
- 内存并发基准使用 `fixtures/concurrency-workload.json`：4 个 Tokio worker，16 个 Agent，32 个订阅者，16,384 个事件，32,768 次交付，逐条断言序号，零丢失。本次 debug 构建耗时 **274.61 ms**，约 **59,663 事件/秒**，append P50 **12.72 µs**、P99 **6,371.691 µs（6.37 ms）**；原始结果保存在 `fixtures/benchmark-result.json`。
- 上述基准仅测内存 append/fanout，未计 Provider、持久化或网络往返，未测 RSS，也没有 Node 基线。不能据此声称总 PRD 的生产 P99、RSS 或提速目标已达标。
- 已提交的两个实现阶段为 `1dbe42f`（分片状态、回放、目录、Singleflight）和 `6b6ae94`（鉴权本地 TCP/Unix 传输）；本轮末尾另提交 Oracle、基准和补充边界测试。

复现入口（全部在本 worktree 执行，不需要生产 home）：

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3a-daemon-ws-core cargo clippy -p paseo-daemon --all-targets -- -D warnings
cargo fmt -p paseo-daemon -- --check
node scripts/rp-3a-daemon-oracle.mjs
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3a-daemon-ws-core cargo run --quiet -p paseo-daemon --example fanout_bench
```

Oracle 缺失时会非零退出，不将跳过算通过；可通过 `PASEO_ORACLE_ROOT` 指定另一份只读 `@getpaseo` 包根目录，版本必须为 0.18.2。fixture 内的凭据全部为固定合成测试值，不读取生产凭据。

## 第 2 轮预研验证结果

本轮完成预研收尾，`progress_pct=60, pre_research_done=true, done=false`。未完成前置仍为 `rp-1d-git-worktree-service`、`rp-2a-provider-pi`、`rp-2b-provider-claude-codex`；本 worktree 的 protocol/storage/PTY 尚未同步公共实现，不能启动正式集成或宣布完整 daemon 可用。

- `cargo test -p paseo-daemon`：**28 项测试通过**。原 8 客户端测试扩展为 50 个真实 TCP WebSocket 客户端：每个客户端验证序号 1–64 的实时输出，全部断线后补读 65–80，再验证重连后的实时序号 81，合计验证 **4,050 条 timeline 交付**，无缺口、重复或乱序。请求处理仍是夹具 dispatcher，不是正式 wire 路由。
- 新增真实 Unix WebSocket 慢读测试：客户端停止读后，150 ms 写超时使连接关闭、session 通道释放、连接名额可复用；同时健康 TCP 客户端持续完成心跳。另将写超时设为 30 秒，确认阻塞写入期间 shutdown 可在测试的 5 秒限时内回收任务、关闭通道并移除自有 socket。两个测试均限制发送次数与总等待时间。
- TCP accept 后启用 `TCP_NODELAY`，修正状态小帧与后续输出帧遭遇 Nagle/delayed ACK 的延迟。新增 `examples/local_transport_bench.rs` 与两份 workload，分别测单连接和 50 客户端；每请求返回独立 ack/echo 两帧，逐帧校验内容、顺序和数量。
- `cargo clippy -p paseo-daemon --all-targets -- -D warnings`、`cargo fmt -p paseo-daemon -- --check`、`git diff --check` 通过。Cargo 仍有第 1 轮记录的四项未接入依赖 manifest 警告；没有 Rust 代码 Clippy 警告。
- Oracle 复核继续通过：20 条 hello 核心字段差分、29 条 Node-only session 合同，未扩大兼容声明。

TCP 小帧对照实测（debug、4 个 Tokio worker、128 字节 payload，同进程运行客户端与服务端）：

| 负载 | TCP_NODELAY 前 | TCP_NODELAY 后 | 说明 |
| --- | --- | --- | --- |
| 1 客户端，64 请求，P50 | 45.451 ms | 0.318 ms | 本次短测降低 99.3%，仅是夹具小帧延迟 |
| 1 客户端，64 请求，P99 | 178.102 ms | 14.622 ms | 64 个样本的 P99 为最大值，不作为稳态 SLO |
| 50 客户端，3,200 请求，吞吐 | 1,141.21 请求/秒 | 1,494.22 请求/秒 | 6,400 响应帧，前后均无丢帧、乱序 |
| 50 客户端，3,200 请求，P50 | 41.255 ms | 28.062 ms | 共享宿主机短测 |
| 50 客户端，3,200 请求，P99 | 74.020 ms | 137.143 ms | 尾延迟没有改善，不宣称网络 P99 达标 |

完整原始结果为 `fixtures/{small-frames,transport-benchmark}-{before,after}.json`。before 使用 `7e6d127` 中 `transport.rs` 的 TCP 配置，after 只增加 accept 后设置 TCP_NODELAY 的五行代码；同一示例与 workload 逐次运行。50 客户端复测后主机 load average 为 14.44 / 7.33 / 8.04，调度抖动与并发争用尚未排除，因此不将单次对照外推为生产提速。以上没有 Node 性能基线、真实 Provider、磁盘持久化、5 分钟持续负载或独立 daemon RSS 测量。

新增复现入口（默认 50 客户端；第二条选择单连接语料；不访问生产 home/端口）：

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3a-daemon-ws-core cargo run --quiet -p paseo-daemon --example local_transport_bench
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3a-daemon-ws-core cargo run --quiet -p paseo-daemon --example local_transport_bench -- crates/paseo-daemon/fixtures/small-frames-workload.json
```

## 第 3 轮正式接口核对

- 同步源为集成提交 `02782bf` 的五项公共 crate（包含 storage/PTY），不覆盖本分支 daemon，也不导入其他子项目文档或 AGENTS/ROADMAP。
- 只读 Node `session.js:3106` 显示正式 `project.remove` 级联归档活动 Workspace/Agent 后删除 Project，与预研 `Directory` 的非空拒绝策略不同。正式持久化目录按 Node 语义执行；预研原型保留为独立边界测试，不再作为正式行为承诺。项目级互斥协调创建/归档/删除，锁不影响其他项目。
- Node `session.js:1056` 的 `sendInitialState()` 不主动推送 Agent 列表；WebSocket admission 发送 `status` / `server_info`。正式 dispatcher 遵循这个初始化顺序，不伪造目录 hydration。
- 本轮先接入正式 schema 边界、隔离服务启动 API、持久化目录 CRUD 和 Agent 创建/查询/归档。暂未适配的 Provider、terminal、Git/diff 请求返回明确的 `rpc_error`，不把未执行的副作用报告为成功。只有真实端到端、官方客户端、独立 Oracle 与三轮性能比较全部完成才可报 done。

## 第 3 轮目录阶段修正

- 正式 WorkspaceDescriptor 的状态枚举没有 `idle`；只读 Node `session.js:4783` 对无运行任务的 Workspace 使用 `done`。本实现按该投影返回，title 优先于 derived displayName。
- Agent 创建请求的可选 `agentId` 必须是 UUID。集成测试使用稳定 UUID，保持正式 schema 校验，不将非法夹具数据视为实现合同。
- 正式 SessionServer 默认接纳队列预算与连接预算相同（128），避免 50 个合法 hello 同时完成时因 supervisor 尚未获调度而被 16 槽队列拒绝。底层 LocalServer 继续支持较小的显式队列和 fail-closed 背压测试。

- 本阶段 `cargo test -p paseo-daemon` 全部 **35 项通过**，其中新增 `session_dispatch` 7 项通过；覆盖持久化恢复、24 路幂等创建、同 ID 互斥、legacy archive、分页/可见性、Project 删除竞争及 50 个真实 WebSocket 客户端创建/重连。隔离 target 为 `/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core`，测试仅使用临时目录和端口 0。本结果不包含 Provider 或性能终验。

## 第 3 轮下一阶段实现合同

- 在 daemon 内接入共享 GitService 的 checkout status、worktree list 和 branch suggestions；保留其有界子进程、缓存与 Singleflight，不在 handler 同步执行 Git。缺失 remote/base 信息保持 null，不编造已探测的值。完整 patch/binary diff 与写操作仍须单独适配。
- 正式 `paseo-daemon` 二进制接受显式绝对 `--home`、回环 `--listen`、可选 Unix socket 和正数 worker threads；在构建 Tokio 多线程 runtime 前解析参数。credential 只从显式 home 读取；缺失时由 storage 安全生成，不写入输出。SIGINT/SIGTERM 有界退出，测试通过子进程使用临时 home、端口 0 验证真实 TCP/Unix 请求、鉴权拒绝与 socket 清理。
- Timeline 正式适配将以持久化 canonical rows 为事实来源，建立每 Agent 的有界热窗口；序号从磁盘恢复，restart 更换 epoch，cursor 必须明确 reset/gap。分页方向与 projected 合并须保留 sourceSeqRanges，不以空数组伪装历史完整。正式订阅由会话拥有，断线/改订阅/lag 释放任务。

## 第 5 轮 Timeline 正式实现合同

- 每个被访问的 Agent 使用独立有界命令队列和单写者任务，串行完成 schema 验证后的 append、落盘、head 更新与广播。请求方断线或取消等待不取消已经接纳的写入；写入失败不推进 head、不发送成功事件。不同 Agent 不共享 I/O 锁，分片索引锁不跨 await。
- canonical 历史以 storage 的 JSONL 为事实来源，热窗口同时限制条数/字节，cold 分页逐行扫描并只保留单页预算，禁止整段历史载入内存。restart 更换 epoch；默认有 cursor 时 direction 为 after。所有返回事件、分页和订阅确认通过正式 protocol schema。
- 订阅先在单写者中创建 receiver、再检查 head；只有 epoch 和 seq 均等于当前 head 才回答 current。会话先排入订阅确认、随后发送该 subscriptionId 的实时事件；替换集合取消旧任务。lag/输出队列满只关闭所属会话，断线和服务退出回收任务。无会话的直接 dispatcher 调用不得假装建立持续订阅。
- 只读 Oracle 确认 v0.18.2 Node client 在 `ownedSubscriptions` 未启用时使用 selective timeline 的聚合集合协议。初始化状态须实际声明 `selectiveAgentTimeline=true` 与 `timelineFreshnessCheck=true`，否则 Node client 不会发订阅请求。保持 `ownedSubscriptions`/`creationLifecycle` 未启用，现代多 owner 与创建恢复未实现时不得提前宣称支持。
- 50 客户端连续交付验收使用显式 128 槽连接队列，覆盖每轮 64 条事件与控制帧的有界突发预算；默认 32 槽队列保持不变。第 5 轮全量复核曾在默认预算下触发部分连接主动关闭（测试误把 Close 帧解析为 JSON），因此该测试不再假设调度器必定在第 33 条入队前消费输出。慢会话满队列退出与健康会话隔离另由确定性的小队列测试验收，不依赖宿主机调度速度。
- 先验收 canonical 和插件 append 的真实网络闭环。projected/wholeTurns、Provider send/cancel 和 terminal/diff 仍须各自真实实现后才算完成，不能将本阶段结果标作完整客户端兼容。

## 第 6 轮 Provider 接入合同

- Provider 启动、用户消息入库、运行/取消/结束状态与输出事件都以每 Agent 的单写者命令排序。只有当前 RunToken 的输出可以落盘或广播；取消确认之后旧运行的 terminal/output 不得覆盖新运行。每 Agent 的请求锁协调 send/cancel/archive，不持分片索引锁执行 I/O。
- 先持久化用户消息再启动进程。messageId 的指纹保存在 canonical row 的额外字段中，跨连接/重启重复提交不再启动第二个进程；相同 messageId 不同输入返回冲突。崩溃后已入库而未确定执行结果的消息保持已接纳/结果未知，禁止自动重发。重放响应明确提示从 Timeline 检查执行结果，不能把该次重放解释为新执行成功；启动失败同样保留原接纳记录。磁盘查重逐行扫描且限制单行长度，不整体加载历史。
- Pi 使用共享 PiProvider 的正式进程/协议适配器；Claude/Codex 使用共享 Registry/Codec。所有进程只使用显式 daemon home 下的隔离 Provider home；配置通过 Rust 参数结构传入，不允许 wire 请求选择可执行文件或注入环境变量。Provider 数量以共享信号量限制；输出必须经过同一 durable sink。
- 默认 activeTurnBehavior 按 Node 采用 interrupt，先围栏旧输出并完成进程清理再启动新运行。queue/steer、图片、附件、跨 Agent 消息与 sessionMode 尚未实现时必须在副作用前明确拒绝。Claude/Codex 权限请求暂按不支持终止本轮运行，不能自动授予权限或伪造已处理。
- 二进制新增可信主机侧 `--pi-binary` / `--claude-binary` / `--codex-binary` 参数，以便部署时选择已安装的适配器、Oracle 时选择临时协议夹具。它们不会出现在 wire Agent config；不开放客户端选择程序或环境变量。
- 显式 server shutdown 必须停止并等待自己的 Provider 任务与进程组；单个 WebSocket 断线不取消已接纳运行。测试使用临时可执行协议夹具执行真实子进程并检查入库、去重、取消、重发、归档与回收，不把协议夹具表述为在线模型服务验证。
- Claude/Codex 必须实际收到 Ready 后再发送首条命令；共享 Codec 不会缓存未就绪的 Send。三种适配器同进程使用 Linux subreaper；Pi 运行结束后由 daemon 仅对该 PGID 执行非阻塞 waitpid，补齐共享 Pi 适配器只杀后代但未回收被收养后代的集成缺口。禁止使用 waitpid(-1) 回收其他服务的子进程。
- projected/wholeTurns、完整 PTY/diff、官方 UI 与三轮独立性能/RSS 对照继续独立验收，本阶段不宣称已完成。

## 第 6 轮验证结果与后续缺口

- 提交 `fc6d96c` 收好上轮异常留下的 Timeline 草稿；随后完成 Provider 阶段。最终 `cargo test -p paseo-daemon` 共 **58 项通过、0 失败、0 跳过**，其中 Provider 集成测试 **7 项**、正式 Timeline 集成测试 **4 项**、单元测试 **10 项**。实际构建使用 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core`；共享 `/dev/shm` 当时余量不足 1 GiB，停止本轮自己的 shm 编译后切换到已获准的磁盘 target，没有清理他人产物。
- 50 个正式 WebSocket 订阅者再次完成 1–64 实时、65–80 断线补读及 81 重连实时，共 **4,050 条有序交付**；530 条持久化历史覆盖冷分页、restart epoch reset 和追加续号。该测试是持久化+网络测试，仍未包含在线 Provider 的持续负载。
- Provider 测试使用可复现的 `tests/fixtures/provider_peer.py` 离线进程：三类适配器的真实握手/收发、24 路同 messageId 只执行一次、跨重启去重、默认中断替换、取消/归档/服务停机、配额、启动失败的结果未知接纳，以及整个进程组回收均通过。单写者另验证热窗口淘汰后的冷查重、重启查重及取消后陈旧输出/结束/恢复句柄全部拒绝。
- `scripts/rp-3a-provider-oracle.mjs` 使用只读 v0.18.2 strict DaemonClient，真实隔离 Rust 二进制与离线 Provider 进程完成 **48 个 schema 验证帧、3 次完成、3 次取消、12 条持久化行**；**6 个 Provider 进程与 3 个后代进程全部从 /proc 消失**。结果保存在 `fixtures/provider-oracle-result.json`。这不是在线模型调用或官方 UI 验证。
- 最新二进制的 `scripts/rp-3a-timeline-oracle.mjs` 再次通过：8 条 SDK 实时行、9 条磁盘行与 1 条重连补读，结果口径同 `fixtures/timeline-oracle-result.json`。两个 Oracle 都只用临时 home、回环端口 0，SDK 异常只输出预设阶段，绝不打印 hello/环境/原始异常。
- `cargo clippy -p paseo-daemon --all-targets -- -D warnings`、`cargo fmt -p paseo-daemon -- --check` 与 `git diff --check` 通过。仍有 `paseo-pty` / `paseo-relay` 两条 manifest 未接入依赖警告，没有 Rust 代码 Clippy 告警；没有通过移除未来依赖或屏蔽 lint 隐藏缺口。
- 本阶段 **done=false**：默认 projected/wholeTurns、PTY 二进制终端协议、完整 diff/写操作、initialPrompt/worktree 创建、副作用恢复/正式 resume、queue/steer、权限与附件，以及目录增量推送仍待完成。Provider native resume 信息已内部持久化，但 wire 的 `supportsSessionPersistence` 保持 false，尚未实现正式 resume 路由，不能据此宣称完整会话恢复兼容。重启也不会自动重发未确定结果的旧消息。
- 未进行本轮在线模型/官方 UI/完整 CLI 验收，也未进行三轮串行 Node 对照、50 客户端 5 分钟真实 Provider 负载或独立 release daemon RSS。**不报告新的提速、内存改善或 P99/RSS 达标**；既有夹具小帧数据仍只适用于原范围。

复现新增 SDK 闭环（先按上面的隔离 target 构建二进制）：

```sh
node scripts/rp-3a-provider-oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon
node scripts/rp-3a-timeline-oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon
```

下一轮先对照 Node timeline projection 实现 projected/wholeTurns 与 sourceSeqRanges，再接 PTY、diff 和剩余客户端路由；保持未支持的请求明确失败。

## 第 9 轮 projected / wholeTurns 实现合同

- 只读 Node `timeline-projection.js` 的 **TimelineProjection 增量路径**为投影基线，不用批处理 `projectTimelineRows` 替代。工具 callId 且相同 turnId 的生命周期合并、插件 pluginId/id 更新、相邻 reasoning、assistant messageId 跨插入用户消息的续接均保留原锚点及不连续 sourceSeqRanges。工具 detail 的 unknown 不覆盖已知 detail；metadata 合并，completed/canceled 清除 error。
- 默认 projection 为 projected，投影响应的 provider 按 Node session 取 Agent 快照的 provider，而不是原始事件的 provider；插件/混合历史不把来源标记冒充 Agent provider。显式 canonical 保留既有原始行（含来源 provider）分页合同；Node v0.18.2 session 实际忽略 projection 并总返回 projected，本实现将 canonical 作为明确的兼容扩展保留。canonical + wholeTurns 不假装生效，明确拒绝该组合；wholeTurns 作用于默认/projected 的 tail/before，与 Node 一致，after 仍按连续 source coverage 推进。完成后 hello 的 server_info 须声明 `wholeTurnTimeline=true`，否则真实 SDK 会删去 wholeTurns 参数，造成测试假通过。
- projected limit 按显示行计数，tail 扩大到覆盖交错工具更新的最早锚点；before 以 seqStart 选窗，wholeTurns 同时补齐左右轮边界；after 以最早未读 sourceSeq 选择显示行，endCursor 只能越过连续已覆盖的 source ranges，不能因某行较大的 seqEnd 跳过其他行。整轮优先于 limit。缺 turnId 时 user_message 与 heartbeat/agent_* 已交付提示工具开始新轮；有双侧 turnId 时以 ID 为准。
- projected 默认 200 显示行，`limit=0` 按协议表示当前窗口全部匹配行，正数不静默截断为 500，仍受投影/响应预算约束；canonical 保留既有 1..500 上限扩展合同。空历史的 tail/before/after 标志和缺省 cursor 按 Node 对拍（无 cursor 的 after 不存在 older）；空 turnId 按 Node canonicalization 视为缺失。既有 Rust 的 future cursor 明确 reset/gap 策略保留，与 Node 的空 after 响应存在已知扩展差异；差分正常 cursor 覆盖 0 至 head，future/reset 另外测试，不混为完全一致。
- 快照先在单写者取得已提交 head；冷历史严格只读到该 head，热窗口覆盖完整历史时可复用。磁盘扫描和投影均在 spawn_blocking 内；每个 dispatcher 最多两个并发投影扫描，超额请求明确 busy，不占住 Tokio worker 或阻塞其他 Agent 的发布/心跳。
- 本轮仍无磁盘投影索引。扫描逐行消费，不保存原始历史；投影序列化工作集上限 4 MiB、8192 显示行、32768 source ranges，单条存储行上限仍为 4 MiB，响应上限仍为 40 KiB。超预算（包括单个整轮超响应预算）明确失败，不静默截断 source coverage 或拆开整轮，不宣称任意大历史已通过。后续磁盘索引/内容截断须另行实现并对拍。
- 验证须覆盖跨热窗口的冷合并、重启换 epoch、交错生命周期与 after 小页无缺口、steer/messageId、同 callId 跨 turn 不合并、wholeTurns 的缺 ID/提示工具/同 ID steer，以及超预算不影响后续 canonical/其他请求。独立 Oracle 从同一批持久化输入构造 Node TimelineProjection，比较完整 entries、cursors、hasOlder/hasNewer；另使用真实 strict DaemonClient 完成默认 fetch、wholeTurns 和断线补读。所有数据/端口均隔离。

## 第 11 轮投影收尾与验证合同

- checkpoint 和未提交草稿不是验收结果。本轮先补上 projected limit 的实现差异：0 选择全部匹配显示行，默认 200，正数不截为 500；仍严格执行工作集与响应预算，超限明确失败。
- 差分须含 limit=0、未显式传 limit、大于 500 的正数，以及现有交错/缺失 ID/冷历史向量。Node TimelineProjection 自身无请求默认值；Oracle 比较缺省 limit 时须按 AgentManager/TimelineStore 的默认 200 传入，不能以 projection 的内部 0 默认冒充会话行为。单元测试用可容纳全部数据的预算核实 >500 的窗口大小；wire 测试另验证超过 40 KiB 明确失败而不静默缩页。
- 当前无磁盘投影索引与内容截断，继续明确记录预算边界，不能把通过受限历史向量解释为任意长历史可用。增补投影 reader 容量与取消安全验证；投影失败不得占住其他 Agent 的写入、canonical 补读或服务退出。
- 本轮编译使用已授权磁盘 target `/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core`，共享 `/dev/shm` 剩余不足 1 GiB，不删除他人构建产物。

## 第 11 轮阶段验证

- 本轮保留并核验 checkpoint 的投影实现，修正缺省空历史 after 标志、`limit=0` 被改成 1、正数 limit 被截为 500 的差异。`cargo test -p paseo-daemon --test timeline_projection --lib` 的 **25 项（12 单元 + 13 投影集成）全部通过**；覆盖冷合并、重启、source coverage 小页、双侧整轮、0/大 limit、预算拒绝与恢复。
- 新增确定性的取消/容量测试：占住独立测试 runtime 的 blocking worker，把两个投影扫描排队后取消请求，配额仍保持占用；第三次投影明确 busy，canonical 热读不阻塞，后台扫描释放后可继续落盘和投影。该测试验证资源生命周期，不把它称作负载性能测试。
- 真实 v0.18.2 strict SDK 已通过 **40 个 schema 验证帧（6 seed + 34 SDK）**：默认与 0 limit 都得到 5 个投影行，两次 wholeTurns 参数实际发送；9 条实时交付、10 条该 Agent 持久化行、旧锚点 identity 更新的重连补读及重连后实时输出通过。脱敏结果为 `fixtures/timeline-oracle-result.json`。
- 更大规模独立 Node 差分、全量 daemon 测试及 Clippy 正在本轮单独运行，结果待核验；目前只报告以上已完成范围。PTY/diff/正式恢复与控制、官方 UI/在线 Provider/完整 CLI、5 分钟负载与三轮独立 Node/RSS 对照仍未完成。

## 第 13 轮核验与终端实时接入合同

- 已核验第 11 轮后台全量结果：`cargo test -p paseo-daemon` **73 项通过、0 失败**；Clippy `--all-targets -- -D warnings` 退出 0，仍有 PTY/Relay 未接入的 manifest 警告。独立冷历史差分 **531 条源行、272 页投影、68 页 canonical 扩展、343 个 schema 帧**通过，证据为 `fixtures/projection-cold-oracle-result.json`。完整矩阵另有运行任务，其完成前不宣称通过；旧 `projection-oracle.log` 是修正前的失败记录。
- 二进制输出与 JSON 业务回复共用同一有界 FIFO，保持订阅确认先于数据、旧 slot 尾帧先于新订阅确认。只在 hello 鉴权成功后接纳二进制；输入帧同样有消息大小和排队上限，不能阻塞其他连接或顶层心跳。沿用 Node v0.18.2 两字节头：`opcode:u8, slot:u8, payload`，Output=1/Input=2/Resize=3。
- 第一阶段仅支持显式 `restore.mode=live`；缺省/full-snapshot/visible-snapshot 和 capture 必须明确失败，不把原始 PTY replay 冒充带 ANSI 解析、网格和 scrollback 的屏幕快照。`terminalCollection`、snapshot/restore ownership 等完整功能尚未完成时不提前宣称 capability。
- PTY 通过共享 TerminalManager 创建，注册表与输入锁按 terminal 分离；进程总数有硬上限，结束记录在 kill 前保留且继续占配额，避免无限保留。PTY 只继承明确白名单环境，HOME 指向显式 daemon home 内的隔离目录，不读取生产 home。命令/args 是正式终端协议能力，验证不使用在线模型或宿主机凭据。
- 会话拥有至多 256 个实时 slot；替换/取消/断线释放订阅，不杀仍由 daemon 拥有的终端。广播 lag 发显式 stream exit，输出队列满关闭所属会话。binary Input/Resize 只能访问该连接订阅的 slot；resize ioctl 交给 blocking pool。终端 kill、工作区/项目归档与 daemon shutdown 必须等待自己的进程树回收，不能影响生产 Node 或其他进程。
- 真实 PTY 集成须覆盖 TCP/Unix、两个客户端 fanout、二进制非 UTF-8 字节、确认顺序、JSON/binary 输入与 resize、重订阅/断线后继续运行、非法/未知 slot、明确拒绝快照、背压隔离、退出与停机回收。Node Oracle 用只读 v0.18.2 codec 及真实 SDK 检查 live 订阅的帧，不将此阶段称为官方 UI、完整屏幕恢复或性能验收。

## 第 13 轮阶段验证与已知缺口

- 本轮实现真实 PTY 的 create/list/rename、JSON Input/Resize、二进制 Input/Resize/Output、live slot 订阅、替换/取消/断线清理、自然结束/kill/batch close、工作区/项目归档和 daemon shutdown 回收。二进制与 JSON 共用有界 FIFO，binary Input/Resize 独立顺序消费，慢输入不堵 JSON RPC 或传输心跳；未知/旧/其他连接的 slot 不访问终端。
- `cargo test -p paseo-daemon` **80 项全部通过、0 失败、0 跳过**（原 73 项 + 3 单元 + 4 真实 PTY 集成）。测试覆盖 TCP 与 Unix 双客户端逐字节扇出、非 UTF-8 输出、Input/Resize 顺序、timeline 重订阅不取消终端、断线后继续运行/重新 live attach、原始历史不冒充快照、明确拒绝屏幕恢复和 capture、尺寸/配置校验、rename/list、最终输出先于 stream exit、归档/关闭/停机回收。
- 新增单元测试确定性占住输出队列：未消费的订阅确认导致慢 owner 退出，健康 owner 仍收到 PTY 输出，终端不被关闭；260 次替换验证 slot 环绕、旧 owner 围栏、unsubscribe 与 shutdown；另用两槽配额验证自然结束记录仍占容量、kill 释放容量、shutdown 拒绝新建。容量上限针对进程和记录；JSON 与二进制各有有界 ingress，所有 egress 共用一个 FIFO。
- 只读 v0.18.2 **strict DaemonClient + Node binary codec** Oracle 通过：3 个客户端、**14 个 schema JSON 帧、9 个 Node 解码 Output 帧、4 个 Node 编码 Input/Resize 帧、100 字节交付、2 个进程树成员回收**。真实 PTY 夹具的后代 `setsid` 后忽略 TERM/HUP；测试与 Oracle 均检查 `/proc` 消失。脱敏结果为 `fixtures/terminal-oracle-result.json`，脚本为 `scripts/rp-3a-terminal-oracle.mjs`，协议进程为 `tests/fixtures/terminal_peer.py`。这是低层 SDK 的显式 live 验证，不是默认/full restore、高层 workspace terminal API 或官方 UI 验收。
- 第 11 轮完整独立投影矩阵已核验退出 0：**18 组、1531 条源行、3896 页投影、70 次预期预算拒绝、1949 页 canonical 扩展、5952 个 schema 帧**；证据为 `fixtures/projection-oracle-result.json`。冷语料主矩阵用 0/1/2，另有 `projection-cold-oracle-result.json` 覆盖冷语料的全部 limit；随机交错矩阵用 1/2/4，不宣称每个 fixture 都做了所有 limit 的笛卡尔积。
- `cargo clippy -p paseo-daemon --all-targets -- -D warnings`、`cargo fmt -p paseo-daemon -- --check`、`git diff --check` 通过。只剩未接入 Relay 的 manifest 依赖警告；未屏蔽 lint。构建和测试继续使用获准磁盘 target `/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core`，`CARGO_INCREMENTAL=0`，所有 home/端口隔离。
- **done=false**：终端默认/full/visible 屏幕恢复、ANSI grid/scrollback 与 capture、collection 增量/权限与 palette/mouse/ownership、跨 restart 终端存活尚未实现；不声明 terminalCollection/workspaceTerminals/restore 等能力。未支持功能明确拒绝。PTY env 仅传 PATH/TERM/LANG，HOME 隔离，实际工作流需要的可控环境/持久化策略仍须单独设计验证。
- Timeline 磁盘投影索引与 Node 内容截断、完整 Git diff/patch/binary/写操作、initialPrompt/worktree 创建、正式 resume、queue/steer、权限/附件、目录/状态增量推送仍待完成。在线 Provider、官方 app + Relay、常用 CLI 闭环、50 客户端 5 分钟持续负载、3 轮串行 Node 耗时/RSS 对照和独立 release daemon RSS 也未验收。**本轮没有新的性能/RSS 对照数据，不宣称 P99/RSS 达标。**

复现本轮 Oracle（先构建二进制；不访问生产 home/端口）：

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon
node scripts/rp-3a-terminal-oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon
```

下一轮优先接入 ANSI 屏幕状态与默认恢复/capture，并与 Node replay metadata/二进制 restore 进行差分；随后完整 diff 与剩余请求。现有 live 路径和不支持能力的明确错误作为回归边界。

## 第 14 轮有界终端屏幕与恢复合同

- 在 daemon 内引入纯 Rust `vt100 0.18.1`（关闭 default features，使 vte OSC 缓冲使用固定容量），每终端单个有界命令 actor 从共享 PTY 的原子 attach 取得初始 replay 和后续输出。只解析一次，屏幕提交后再扇出原始 Output 字节；capture、resize 与 snapshot/订阅在同一 actor 排序，订阅以模型 cut 为准，不重复或跳过 cut 之后的输出。
- 初始 replay 已淘汰、后台 reader lag 或解析任务失败时必须明确失败/stream exit，不能把不完整状态当成完整恢复。actor 及生成快照不等待客户端网络；队列、广播、屏幕、历史与响应均有限额。解析/序列化和 ioctl 均在 blocking pool 内，每个终端最多一项在执行；命令取消不提前释放正在执行的工作。
- 第一阶段屏幕尺寸上限 128 行、256 列、32768 visible cells；scrollback 256 行，限制巨大 resize 在副作用前返回错误。现有超范围终端请求不静默缩小。capture 返回 active buffer 的 scrollback + visible 行，保留空行，start/end 包含两端、负索引从末尾、越界夹紧、start>end 返回空；与 Node `captureTerminalLines` 对拍。stripAnsi=false 也按 Node 返回已渲染文本，不回放原始转义。
- 默认/full-snapshot 返回保留的全部屏幕和历史；visible-snapshot 按请求 scrollbackLines，默认 200，旧协议上限 500；live 不发恢复。恢复重建 normal/alternate 状态、光标、受支持样式和输入模式；snapshot 与随后的 live 字节共用模型 cut。客户端 hello 的 `terminal_chunked_replay` 为 true 时发送 ReplayBegin(6)/ReplayData(7)/ReplayEnd(8)，metadata 为 rows/cols/retainedHistoryLines；否则使用单 Restore(5)，超单帧预算明确失败。
- 输出确认先入同一 FIFO，之后恢复任务按有界配额等待输出队列空间（有超时）；新订阅替换后旧 owner 不得继续输出；活跃 tail 在独立有界广播中，超限明确失败，不占住 PTY、其他连接或心跳。快照最大 512 KiB，单 data frame 16 KiB，capture 最大 40 KiB，超限明确拒绝。
- 已知与 Node xterm + grapheme addon 的差异先记录：vt100 的横向 resize 按截断/扩展处理，不做 xterm reflow；复杂 emoji ZWJ/旗帜/超长组合簇、全部 VT 扩展/调色板/鼠标 ownership 尚未验收。vt100 把 16 色与 256 色中的相同索引合并，恢复索引 0–15 时使用基础/亮色 SGR，无法保持显式 256 色低索引与基础色的区别；blink/strike/hyperlink、滚动区域、origin/insert mode、独立 DECSC 保存槽和自定义 tab stop 的恢复也未验收。scrollback 上限为本实现明确预算（Node 默认 10000）。本轮不提前声明完整 grapheme、reflow 或终端持久化兼容。
- 新增 `src/terminal_screen.rs` 和对应单元/集成/Node Oracle，验证 ANSI overwrite/clear/SGR、软换行、scrollback、active alternate、capture 范围、restore 重放后屏幕和光标、恢复与 live 交接、legacy/chunked 协商与输出预算。测试仍使用临时 home 与随机端口，不改共享 PTY 或 Node 安装。

## 第 15 轮草稿核验与交付合同

- 第 14 轮异常留下的屏幕 actor/恢复草稿未经提交或验收。本轮先核验该草稿；初次屏幕单测发现序列化将未使用的空 cell 写成空格，导致后续 live 的内容状态变化，必须修正并扩展重放后继续输入的测试。
- 快照恢复保持空 cell、宽字符、soft wrap、normal/alternate buffer 和 pending-wrap 光标；capture 与只读 Node `captureTerminalLines` 对拍，恢复 ANSI 用真实 Node headless xterm 消费，比较屏幕、光标、模式与随后 live 的结果。覆盖缺省/full/visible、legacy Restore 和协商后的 ReplayBegin/Data/End；不只验证同一 Rust 解析器的自洽。
- 对齐 Node 的 legacy full-snapshot 忽略 scrollbackLines、chunked full/visible 按请求选择保留窗口；本实现屏幕历史仍限 256 行。ReplayBegin 的 retainedHistoryLines 按 Node 指 normal buffer 当前保留历史总数，不表示本次发送的行数。
- 背压测试必须验证恢复等待可被替换/断线取消，旧 owner 不跨新确认继续写，恢复排队期间健康连接/PTY 不受阻；测试输出和 Oracle 证据不包含凭据。最终记录本轮实际通过的测试和仍未支持的兼容范围，不提升到完整终端或官方 UI 验收。

- 新 Node SDK 恢复对拍发现 legacy unsubscribe → subscribe 的请求并发竞态：新恢复帧已收到，控制连接也确认 PTY 继续输出，但新订阅没有 live（一次记录为控制连接 59/59 字节、新观察者 0/7 字节）。会话层须按入站顺序将 subscribe/unsubscribe/JSON terminal_input 放入独立有界串行 lane；队列满仅关闭该连接，不能阻塞其他 RPC、二进制输入与传输心跳。断线时回收该 lane；已接纳的底层 PTY 命令仍由 daemon 拥有。

## 第 15 轮屏幕阶段验证（控制请求排序修正前）

- `cargo test -p paseo-daemon` **89 项通过、0 失败、0 跳过**；包含新增 6 项屏幕单测、1 项恢复背压单测及 2 项网络集成。Clippy `--all-targets -- -D warnings`、格式与 diff 检查通过。使用获准磁盘 target 和 `CARGO_INCREMENTAL=0`，测试数据全部隔离。
- 既有 strict SDK live Oracle 再次通过，仍为 14 JSON、9 Output、4 Input/Resize 帧和 2 个进程树成员回收。屏幕 Oracle 尚未通过：其 ANSI/capture 初始向量已执行，但发现上述取消/重订阅顺序问题。本阶段不把初始向量或同解析器测试标作 Node 恢复兼容验收，下一阶段修正排序后重跑。

## 第 16 轮终端控制顺序与独立恢复验收合同

- 沿用已记录的独立有界控制队列：subscribe/unsubscribe/JSON input 按同一连接入站顺序执行；generic RPC 与 binary lane 保持各自并发边界。队列满或执行超时关闭所属会话，断线回收控制任务，不中断 daemon 拥有的 PTY。不承诺 JSON 与 binary 两条 lane 之间的全局排序。
- 草稿的多帧恢复集成测试曾失败：24×80 的序列化输出不足 16 KiB，未实际覆盖多帧边界。本轮将夹具扩大为 48×128，分块输入并逐段等待 actor 提交，断言确有多帧恢复及 cut 后 live 的连续性；不删除或削弱多帧断言。
- 在本轮二进制上执行真实 v0.18.2 SDK/codec 与 headless xterm/serializer/capture 的独立对拍；修正 Oracle 自身的大输入分块和失败清理，证据只记录脱敏统计及明确排除范围。全量 daemon 测试与 Clippy 通过后提交阶段成果，不能以旧测试结果代替本轮验证。
- 控制排序阶段定向测试：`cargo test -p paseo-daemon --test terminal_dispatch` **9 项全部通过**，包含 64 次流水重订阅、多帧恢复 cut 与后续 live、输入饱和连接隔离。独立 Node 对拍已越过原重订阅失败点，在 `wide-wrap` 发现 vt100 的已知 tmux 风格边界：宽字符在行尾只剩一格时不设置前行 wrap，xterm 设置为软换行；该差异不算通过。

### 第 16 轮宽字符边界修正合同

- daemon 内增加有界 VTE 事件适配层；仅屏幕模型在宽字符即将跨越末尾空 cell 时填充当前属性的空格并回退，再让 vt100 执行宽字符，从而保存软换行。实时 Output 继续传输未经修改的原始字节。字符宽度取同版本 unicode-width；不据此宣称复杂字素簇兼容。
- 适配层完整保留当前已支持的 print/control/ESC/CSI 语义，OSC/DCS 不影响现有屏幕状态且不向客户端回写。使用固定容量 VTE（关闭 default features），参数数量受解析器内置上限约束。分裂 UTF-8、ANSI 与 PTY chunk 不得改变结果；硬换行不得误标为软换行。扩展单测及独立 Node 向量后再报告恢复通过。
- 修正后 `cargo test -p paseo-daemon --lib` **24 项全部通过**；新增宽字符软/硬换行边界，以及 1/2/3/7 字节分块下 CSI 子参数、嵌入控制符、取消序列、OSC/DCS 的既有模型语义对照。Node 完整矩阵与全量网络测试待下面独立记录，不能用本项单测代替。
- 独立 Node 已通过原 `wide-wrap` 失败点，新增带颜色向量在后续滚屏时暴露另一个差异：xterm 的滚屏新行及擦除 cell 仅保留背景色，不继承前景和字形属性；vt100 的滚屏新行丢弃背景，擦除又继承所有属性。本轮适配完整滚动区域下 LF/VT/FF、自动换行的新行背景，以及 ED/EL/ECH 的擦除属性；临时 SGR/定位不得改变原光标、绘制属性或 DECSC 保存槽。部分滚动区域、origin 模式、pending-wrap 状态直接 LF 等边界仍单独验收，不宣称这些范围一致。
- 彩色滚屏/擦除修正后 `cargo test -p paseo-daemon --lib` **25 项全部通过**；新测试检查新行 cell 只留背景、当前绘制样式保持、独立 ESC7/ESC8 保存槽不被背景修正覆盖，以及恢复后继续输入。最终 Node 与全量结果仍以下面的独立记录为准。
- 检查中另记录尚待修正的恢复边界：snapshot cut 可能正处于尚未结束的 UTF-8/ANSI 序列，单纯序列化 grid 不能还原解析器的待处理前缀。下一阶段须通过有界 parser-tail 或安全 cut 方案测试该断点；当前整序列向量通过不代表该边界通过。

## 第 16 轮独立 Oracle 结果与剩余差异

- 控制顺序修正已提交 `2dca8ee`；宽字符末列 wrap 修正已提交 `06805b8`；xterm 风格擦除属性及完整区域下彩色滚屏新行背景修正已提交 `22262c7`。所有解析/修正仍位于 blocking pool 中，每终端串行执行；原始 live 二进制不改写。
- 最终 `cargo test -p paseo-daemon` **95 项通过、0 失败、0 跳过**（含 25 项单元测试、9 项真实 PTY 网络集成）。与上轮已核验的 89 项相比，新增 3 项控制顺序/多帧 cut/输入饱和隔离集成及 3 项 ANSI 模型边界单测。Clippy `--all-targets -- -D warnings` 退出 0；仍仅有未接入 Relay 的原有 manifest unused dependency 警告，无 Rust 代码 lint 警告。格式、`node --check` 和 diff 检查通过。构建使用 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core`，测试均为临时 home 与端口 0。
- 最新二进制的低层 strict SDK live Oracle **通过**：3 个客户端、14 个 schema JSON 帧、9 个 Output 帧、4 个 Input/Resize 帧、100 字节交付与 2 个进程树成员回收。`fixtures/terminal-oracle-result.json` 的既有统计和范围继续成立；这仍不是屏幕恢复或官方 UI 终验。
- 独立屏幕 Oracle **未通过，退出码 1**。完整完成前 8 组（覆盖宽字符末列、颜色、覆盖旧 cell、滚入历史与硬换行），验证 **45 次 capture、48 次恢复后 live 往返、124 个 strict schema JSON 帧、220 个 Node 解码二进制帧和 16 个已核实回收的进程树成员**。JSON/codec 校验没有失败；在第 9 组 `wrap-clear-modes:default-chunked:compare`，`EL` 从非零列擦到行尾后，vt100 清除了该行的 outgoing-wrap，而 xterm 保留下一行的 incoming `isWrapped`。真实 Node 屏幕行标记因此不一致，不能宣布默认/full/visible 恢复全部兼容。
- 脱敏证据为 `fixtures/terminal-screen-oracle-result.json`，明确 `passed=false`；脚本在失败时也输出固定统计和阶段，绝不输出原始 SDK 异常或凭据。完整矩阵仍包含后面的 alternate、styles、RGB erase、256 行历史和多帧预算向量，失败后的向量本次未执行，不能把它们算成 Node 对拍通过。Rust 中相应单元/网络测试另行核验，不混淆两种口径。
- 背景修正遇到任意 scroll-region/origin 控制后保守停用，直到 RIS 重置；`IL/DL/SU/SD`、pending-wrap 后不带 CR 的 LF、横向 reflow、复杂字素簇、保存 VT 状态和 palette/mouse/ownership 仍无完整差分验收。snapshot 落在半个 UTF-8/ANSI 序列中的 parser-tail 也待修正。完整 terminal capability 保持关闭。
- **done=false，blocked=false**：已定位的 wrap metadata 和 parser-tail 都是本分支可继续修正的实现问题，不是外部环境阻塞。完整 Git diff/写操作、Timeline 索引/内容截断、初始 prompt/worktree/resume/queue/权限附件与增量目录，在线 Provider/官方 Relay+UI/CLI 和性能终验仍未完成；本轮不报告新的提速、内存降低或 P99/RSS 达标。

复现独立屏幕差异（只启动临时 home、端口 0；当前预期会暴露未修复差异并非零退出）：

```sh
node scripts/rp-3a-terminal-screen-oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon
```

下一轮先为 EL/ED/ECH 的 incoming/outgoing wrap 语义建立独立元数据方案并对拍，再补 parser-tail 的有界恢复；之后接 terminal collection 增量与完整 Git diff。

## 第 17 轮 wrap 元数据与安全 cut 合同

- 网格继续由 vt100 管理，daemon 单独维护 xterm 的 incoming `isWrapped` 元数据；normal/alternate 各自限于可见行数 + 保留历史（normal 最多 256 行历史，alternate 无历史）。元数据随自动换行、LF/RI、滚动、IL/DL、ED3、buffer 切换和有界 resize 移动，不能以擦除后的空白内容猜测原来的软/硬换行。
- ED/EL/ECH 按只读 xterm InputHandler 的规则修改当前行的 incoming 标志；局部 EL/ECH 不清除下一行标志。序列化用下一行的 incoming 标志决定当前行是否连写；正常/备用屏幕与 metadata 行数不一致时明确失败，不能发送看似完整的快照。
- 独立 Oracle 增补局部/整行 EL、ED 各模式、ECH、清行后的滚入历史、备用屏幕和恢复后 live；保留上轮失败向量及 strict schema、budget 和背压边界。复杂 reflow、字素簇和全部 VT 状态继续单独验收，不因一个向量通过扩大兼容声明。
- 半序列恢复采用有界安全 cut：快照若处于未完成 UTF-8/ANSI 控制序列，先明确返回可重试错误，原 PTY 和 live 观察者继续工作；后续字节完成后可立即恢复。不得无限等待 PTY 输出或把丢失前缀的 grid 快照当作连续恢复；测试覆盖分裂 UTF-8、CSI、OSC/DCS、控制字符及超长未终止序列。该行为是显式的受限兼容边界，非持久化 parser-tail 重放。

## 第 20 轮验证结果与剩余差异

- incoming-wrap 元数据已接入 normal/alternate buffer、滚动、行擦除与 snapshot 序列化；安全 cut 会拒绝落在半个 UTF-8/ANSI 序列中的屏幕恢复请求。新增 wrap 清除矩阵和 split UTF-8/CSI/OSC/DCS/ESC 测试。
- 修正了 alternate buffer snapshot 的 active rendition 恢复顺序，之后的 live 字符会继承正确的颜色属性。
- 全量 `cargo test -p paseo-daemon` 使用本任务专属磁盘 target 目录通过：98 项测试、0 失败。首次尝试使用 `/dev/shm` 因该 tmpfs 余量不足而在链接阶段失败；后续磁盘 target 构建和测试均通过。
- 独立屏幕 Oracle 原先 `wrap-clear-modes` 失败点已通过；完整运行完成 11 个场景、60 次 capture、68 次恢复后 live 往返、168 个 schema JSON 帧、311 个二进制帧与 22 个进程树成员回收。随后在 `colored-scroll-save:visible-one-chunked:compare` 因最后一行空白格背景与 Node xterm 不同而失败。场景筛选开关 `PASEO_SCREEN_ORACLE_VECTOR=colored-scroll-save` 可独立复现；这是本轮尚未修复的问题，不能扩大完整恢复兼容声明。
- 屏幕 Oracle 的完整运行摘要保存在 `crates/paseo-daemon/fixtures/terminal-screen-oracle-result.json`。当前变更已完成 Rust 格式检查；不报告性能或 RSS 改善数据。
- **done=false，blocked=false**：下一步先检查连续 snapshot/live 后滚动入新行的背景属性来源，修复并重跑筛选场景，再跑完整屏幕 Oracle。之后继续 terminal collection 增量、完整 Git diff/写操作、Provider resume/queue/附件与剩余性能和官方客户端验收。

## 第 22 轮 Git 客户端兼容性差异与修复结果

- 复现确认官方 v0.18.2 `DaemonClient.getCheckoutDiff()` 在 hello 未声明 `ownedSubscriptions` 时，会把一次性 diff 请求降级为 `subscribe_checkout_diff_request`；此前 daemon 未接入该 legacy 首帧路由，因此空 diff 在分发层返回 `UNSUPPORTED_REQUEST`。
- 已在 `SessionDispatcher` 接入 legacy diff subscribe 请求的首帧兼容：复用有界 `GitExecution` diff 读取，返回 `subscribe_checkout_diff_response`，并对客户端随后发送的 unsubscribe 做无副作用释放。新的一次性 `checkout.diff.get.request` 和提交文件 diff 路径保持不变。
- 使用官方 v0.18.2 strict `DaemonClient` 的真实隔离 WS Oracle 已通过：空 diff、暂存、工作区、指定基线、提交文件、binary、非 UTF-8、未跟踪、quoted path、非法路径/引用、24 路并发 Singleflight、健康 peer 以及结构化响应预算全部通过；35 个 JSON 帧通过 schema 校验，Node patch 对拍 4 项，健康 peer 测得 5.33 ms（单次短测）。Oracle 使用临时 home、临时 Git 仓库和端口 0，未触碰生产 daemon。
- 本轮不声明完整 Git 写操作或持续 diff subscription 已完成；`subscribe_checkout_diff_request` 目前只提供 legacy 一次性首帧兼容，后续更新订阅仍未接入。

## 第 22 轮终端与回归验证补充

- `colored-scroll-save` 独立 screen Oracle 已修复并通过：6 种恢复路径、30 次 capture、6 次恢复后 live 往返，兼容性轨道无差异；完整屏幕 Oracle 16 个向量全部完成，96 次恢复中 94 次成功、2 次按 legacy frame budget 预期拒绝，378 个阶段通过、0 个失败，192 个 PTY 进程成员完成回收。JSON/二进制 schema 与 replay/live 对拍均通过。
- Terminal state Oracle 仍明确报告 `savedX` 的 source-semantic 差异：Rust replay 与 Node replay 全部一致，但二者都不能恢复 Node 内部保存光标隐藏状态；该差异没有被改写成通过，保存 VT 状态仍是未完成兼容边界。
- 本轮回归使用磁盘隔离 target `/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core`、`CARGO_INCREMENTAL=0`；完整 `cargo test -p paseo-daemon` 为 **101 项通过、0 失败**，Git dispatch 定向回归为 4 项通过，格式、Node 语法和 `git diff --check` 均通过。未测得新的性能/RSS 对照，不报告提速或内存降低。

## 第 24 轮终端 collection 增量推送

- 本轮接入协议已有的 `subscribe_terminals_request` / `unsubscribe_terminals_request` 和 `terminals_changed`。hello 的 `terminalCollection` 能力只在真实订阅路由和临时 PTY 集成测试通过后开启。
- 订阅按连接采用 legacy last-query-wins 语义：创建新订阅会替换同一连接的旧 collection 任务；过滤条件支持 `cwd` 与 `workspaceId`，首帧和每次终端创建/重命名/销毁后的推送都返回完整有界列表，不发送增量差分假数据。列表快照共享现有 40 KiB 响应预算，慢连接只关闭自身。
- 终端服务使用有界 invalidation 广播；广播只表示“重新读取列表”，不会在 Tokio worker 中做同步 I/O 或跨 await 持有全局锁。workspace archive/批量关闭也触发 collection 更新。自然 PTY 退出的完整生命周期通知仍待后续补齐。


- 已在屏幕模型侧车记录 normal/alternate 各自最后一次 DEC save cursor 的位置和 rendition，并在生成 snapshot 时恢复该 saved slot；reset 后会清空侧车状态。新增回归验证恢复快照后执行 DECRC，光标、写入内容及 cell 属性与源模型一致。
## 第 25 轮连续终端恢复差异复核

- Rust 连续恢复回归新增 6 次可见历史快照/实时续写循环，源屏幕的 cell 内容与样式在每次恢复前后均一致；`cargo test -p paseo-daemon --lib terminal_screen::tests::visible_history_replay_preserves_scrolled_background_cells` 通过。
- 修正 replay 序列化两处顺序边界：对硬换行行尾的空 cell 不再多发光标右移，且先以当前 rendition 执行 CR/LF，再为下一行恢复默认样式，避免改变 BCE 新行背景。相关终端单测 13 项通过，全量 `cargo test -p paseo-daemon` 为 **102 项通过、0 失败**；两个 daemon 源文件单独 rustfmt 检查和 `git diff --check` 通过。
- 本轮重跑完整 16 向量 Node screen chain：**15 个场景完成、90 次恢复/live 对拍通过、2 次 legacy 预算拒绝符合预期、1 次失败**，仍在 `colored-scroll-save:visible-one-chunked` 的历史行末尾空白 cell 背景差异（row 2, col 4）。差异方向为 Rust 重放空白默认背景、Node serializer 期望蓝色背景；不将这条链报告为通过。
- 只读 Node state Oracle 对 `colored-scroll-save,saved-rendition` 的 24 个 Rust-vs-source 语义探针全部通过；Node serializer 自身对源状态 24/24 有差异。DEC saved-cursor boundary 脚本仍通过：12 个恢复用例、24 个语义探针，Rust-vs-source 24/24，Rust 源语义损失分类为 0。Node serializer 的隐藏 saved cursor 丢失仍是另一个明确兼容边界。
- `cargo fmt --check` 仍会因 workspace 内 `vendor/vt100` 的既有格式差异失败；本轮修改的两个 daemon 源文件使用 rustfmt 单独检查通过。没有新性能、RSS 或 P99 对照数据；整体 `done=false`，连续 colored-scroll-save Oracle 的差异仍须后续裁决/修复，不以 Rust 自洽测试或独立模式替代链式验收。
- `colored-scroll-save` 独立 screen Oracle 在新代码下通过（6 种恢复、6 次 live 往返、12 个 PTY 子进程成员回收）。连续 `--mode chain` 仍于恢复索引 3 / 输入 47 字节因最后行空白格背景不同失败；源语义对拍确认该场景的 Node serializer 回放自身也与原始 xterm source 有一格 BCE 背景偏差。此问题继续保留为未通过，不能用独立模式结果替代连续模式。
- 使用隔离磁盘 target 和 `CARGO_INCREMENTAL=0` 的全量 `cargo test -p paseo-daemon` 为 **102 项通过、0 失败**；rustfmt 和 `git diff --check` 通过。未测新的性能/RSS 对照，不报告提速或内存降低。


## 第 28 轮局部滚动区与 origin 恢复合同

- 快照在默认滚动区/origin 关闭时重画内容，完成后恢复源模型的 DECSTBM 上下边界与 DECOM；最后定位光标须使用 origin 对应的相对行坐标，并保留正常/宽字符的 pending wrap。恢复后的 LF/RI/CUP 不得越过局部滚动区破坏页眉页脚，也不得把局部滚动当作全屏历史追加。
- 内核持有滚动区与 origin 状态，daemon 只读查询，不增加滚动区侧车解析器；现有 DEC 保存光标侧车补记 saved origin，在全屏坐标系中重建 saved slot 后再设置活动边界与 origin，以免改变 saved 的绝对行位置。活动 origin 光标若经 DECRC 落到当前边界外，或处于已擦空的 pending-wrap cell，本阶段明确返回可恢复的 CONFLICT，不以 CUP 静默夹紧；PTY 后续输出回到支持的 cut 后仍可恢复。
- 在各恢复窗口、legacy/chunked 下用独立 Node source screen 比较快照及相同后续 LF/RI/CUP/DECRC 字节的语义；Node serializer 若丢失 margin 或产生 BCE 差异继续独立报告失败，不能将源状态通过称作 SDK replay 兼容通过。新的 source-boundary 脚本逐个恢复计划取样，原 screen/state oracle 默认矩阵与失败策略不变。
- `colored-scroll-save` 的 BCE 差异可由不含 ESC 7/8 的更短输入复现：两行终端先硬换行、以蓝底擦除整行、再硬换行并以默认样式擦除整行。addon-serialize 0.14 在滚动发生的行分隔符之后仍以默认色作为背景参照，最后默认空白行省略 ECH，回放留下上一个蓝底 LF 生成的颜色。保留该源状态/回放状态冲突，不为通过对拍而改变 Rust 的源网格。

## 第 28 轮局部滚动区与 origin 阶段验证

- 实现提交 `9692f0c`：屏幕内核公开只读 margin/origin，快照重画后恢复上下边界、origin、saved origin 与相对光标；保留窄/宽字符 pending wrap。新增 4 项屏幕单测及 1 项 TCP/Unix 真实 PTY 集成，后者完成 6 次 legacy/chunked、默认/full/visible 断线重连与 LF/RI 实时续写，页眉页脚、空白格样式及无历史追加均逐格断言。
- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon`：**107 项通过、0 失败**。Clippy `--all-targets` 退出 0，但仍有既有 `subscribe_changes` dead code、未使用 `paseo-relay` 和 workspace package metadata 警告，不声称 `-D warnings` 通过。修改的 daemon 文件 rustfmt、Node 语法检查与 `git diff --check` 通过。
- 新的 `scripts/rp-3a-terminal-region-boundary.mjs` 独立取样 5 个向量 × 6 种恢复窗口：**30 个恢复用例、60 个 Rust-vs-source 探针全部通过**；Node serializer 对源状态 **60/60 有差异**，SDK replay 兼容仍为 false。共 156 页 capture、300 个 schema JSON 帧、136 个 Node 解码二进制帧、60 个 PTY 进程成员回收；边界通过仅表示 Rust 保留源状态，不表示 Node replay 完全等价。
- 原 16 向量 screen chain 未降低判断标准：**15 个完成、90 次恢复/live 对拍通过、2 次 legacy 预算拒绝符合预期、1 次失败**，仍为 `colored-scroll-save:visible-one-chunked` 的 `rows.2.cells.4.4` 背景差异。DEC saved-cursor boundary 另复核 **12 个恢复用例、24 个 Rust-vs-source 探针通过**。
- 新 BCE 诊断用 19 字节输入不含 saved cursor，证实 Node 在首次滚屏后漏掉默认背景 ECH；仅在隔离诊断回放中插入一个 ECH，即可恢复全部源 cell 状态。未改 Node 安装或 Rust 网格来复制该偏差。脱敏摘要与复现命令保存于 `fixtures/terminal-region-boundary-result.json`。
- **done=false，blocked=false**。origin 光标在边界外或已擦空的 pending-wrap 上仍明确拒绝；备用屏幕 origin 转换、自定义 tab、reflow/复杂字素簇与其他模式继续验收。Git 持续订阅/写操作、Provider 完整控制、官方 app/Relay/CLI、5 分钟负载与三轮耗时/RSS 对照仍未完成。本轮未测性能或 RSS，不报告提速或内存降低。

## 第 29 轮备用屏幕保存槽与 tab stop 合同（异常退出草稿，第 30 轮接续验收）

- normal/alternate 的 DEC 保存位置、rendition 与 saved origin 由屏幕内核分别拥有；`ESC 7/8`、`CSI s/u` 与 `?1048/1049` 复用同一内核保存槽，快照读取该状态，不继续用只拦截 ESC 7 的 daemon 侧车。备用屏幕的进入/退出按 xterm 复制当前光标、共享活动 origin；退出清除备用网格内容/边界/tab，但保留独立保存槽。重复进入活动备用屏幕不清空已有内容。
- 重放不借 `?1049h/l` 提取或切换状态，避免自动保存/恢复覆盖 normal 的独立保存槽；使用只读 buffer 视图与 `?47` 重建。活动 normal 时也须保留曾使用过的 alternate 保存槽，后续 `?47h` + DECRC 不可丢失其位置/样式。
- 每个 buffer 有随屏宽受限的 tab stop 状态，支持 HT、HTS（ESC H）、TBC（CSI 0/3 g）和 CHT/CBT（CSI I/Z）。RIS 恢复每 8 列默认 tab；重放在定位最终光标前恢复自定义 tab，不能通过绘制空格冒充 HT。横向 resize 按 Node 保留较窄 viewport 之外的旧 stop，并从最后 stop 补齐扩展区域，状态大小受历史最大宽度（daemon 至多 256 列）限制；暂无法在当前屏宽内编码的隐藏 stop 明确拒绝快照，扩大屏宽或清除 stop 后可恢复。reflow 仍未实现。
- 新增独立 Node 源状态探针对比备用屏幕 origin、双保存槽、退出后重入与 tab 控制；原 SDK replay 兼容失败继续保留，不能将源语义边界通过解释为完整兼容。真实 PTY/WS 集成验证分裂控制序列、断线重连及恢复后的 HT/DECRC。

## 第 30 轮草稿核验与补充边界

- 接续异常退出留下的第 29 轮草稿，不把未提交实现或旧统计当作验收。本轮初测 37 项单元通过，真实 PTY 测试发现 2 项快照恢复被隐藏 tab stop 拒绝：24×80 初始终端缩为较窄屏幕后，xterm 仍保留旧 stop；当前宽度的 ANSI 无法定位任意屏外列。不得静默丢弃隐藏 stop 或删掉此拒绝来让测试通过。保留明确 CONFLICT，并新增真实 WS 验证拒绝后旧 live 订阅、其他 RPC、清除 stop 后的重试均可用；现有屏幕重连测试应以与独立参考模型相同的初始尺寸创建 PTY，resize 的隐藏状态另行验收。此边界也影响普通默认宽度缩小后的恢复，不能宣称任意 resize 已兼容。
- 补充 saved pending-wrap 边界：xterm 的 DECSC 可保存 `col == cols`，即使后来该行已经擦空；DECRC 将活动光标夹到最后一列，但保存槽仍必须保留原值。序列化不能用 CUP 静默夹紧保存槽。重建时允许在最终网格上暂画最后一列后保存，再还原该 cell，且不能改变其内容、BCE、宽字符或 incoming-wrap 元数据。备用屏幕已经退出时也须保留这个保存槽。
- 新探针发现宽字符被窄字符覆盖时产生的空 cell 可以保留完整前景/字形属性（不同于 BCE 擦除）。内核清理须采用当前绘制属性，宽字符尾半被替换后留下 null cell，不写成空格。快照先绘制普通内容，再借同一行的临时宽字符恢复这些 null cell 的完整属性，最后还原邻格；逐字比较空 cell 和空格。整行均是无法通过邻格重建的完整属性 null cell 须明确拒绝，不能把 ECH 丢属性报告为成功。若最后一列为宽字符提前换行的完整属性 null gap，则在该列再触发一次宽字符换行重建 gap 与下一行 incoming-wrap，再重画下一行的临时字符。
- 只读核对本机 headless xterm 后确认：DECRC 在恢复 saved origin 后按当前 margin 夹紧活动光标；第 28 轮把活动光标留在边界外是内核差异。此次改为当前 margin 内夹紧，保存槽的原始行保持不变；补充 margin 改变后的 DECRC/CUP/LF 源状态探针。已擦空的活动 pending-wrap cut 仍明确拒绝。
- 扩展 Node 独立源状态探针与真实 PTY 续写，验证保存的 pending wrap、重复切换、隐含保存路径和 tab 控制；与 Node serializer 的差异继续独立列为失败。性能、RSS 与完整官方客户端仍另外验收。
- 独立保存槽修正后，原始 16 向量 screen chain 新显出 `alternate:default-chunked:compare-live` 的 Node replay 差异：normal 保存的 rendition 原为默认，Node serializer 的 `?1049h` 把活动备用屏幕的绿色写进 normal 保存槽；返回 normal 后 Node replay 续写为绿色，Rust/source 则为默认色。独立 state Oracle 对原始 alternate 向量的 snapshot、DECRC、滚屏及 return+live 共 4 个 Rust-vs-source 探针全通过，Node-vs-source 4 个全失败。原链仍判失败，不为复制 Node 的保存槽丢失而破坏源语义；新增 source-boundary 的六种恢复窗口继续取样此原始向量。

## 第 32 轮 terminal collection 生命周期合同与实现差异

- 实查当前代码：第 24 轮所述 collection 接入未留在实现中；`subscribe_changes` 无调用者，dispatcher 不处理 subscribe/unsubscribe，hello 仍为 `terminalCollection=false`，且无 collection 测试。该段旧记录仅表示先前意图，不作为已完成证据。本轮重新接入并独立验证。
- 只读 Node v0.18.2 的实际控制器位于 `server/dist/server/terminal/terminal-session-controller.js`。legacy collection 以原始 `(cwd?, workspaceId?)` 为独立槽；相同查询替换、不同查询共存，unsubscribe 只释放相同槽。旧 PRD 的“整个连接 last-query-wins”有误，本轮按实际控制器更正；不声明 ownedSubscriptions。
- 每连接最多 32 个 collection 槽，使用独立有序请求通道，保持 pipelined subscribe/unsubscribe 的 socket 顺序，且与 Timeline、terminal output 各自独立。先建立 invalidation receiver 再读取首帧，首帧携带可选 requestId，后续全量快照不重复 requestId；相同查询的新首帧入队后，旧任务不得发布。验证失败保留旧订阅。慢连接输出队列满只关闭自身；invalidation lag 可以重新读取完整列表，不能被解释为逐事件无损交付。
- collection/list 只列活跃 PTY。自然退出、kill、批量 close、workspace/project archive 都使后续完整列表移除该终端，并在进程树回收后触发 invalidation。Rust 已有的最终屏幕 capture/恢复为明确扩展：已退出记录仍有界保留、占 32 条全局记录配额，按 ID 可恢复，显式 kill/close/archive 释放。与 Node 自然退出立即丢弃记录的差异保持明示，不因此继续在活跃列表展示已退出 PTY。
- collection 的 workspaceId 与 cwd 同时给出时取交集；cwd 按最深活动 workspace root 隔离子目录与嵌套 workspace。cwd 查询的终端项按 Node 省略逐项 cwd，顶层回显原始查询；无 cwd 则逐项返回实际 cwd。快照沿用 40 KiB 和正式 schema 预算，失效广播可合并相同列表，不在 Tokio worker 同步 I/O，不持全局锁跨 await。
- 验证包含隔离 TCP/Unix 多客户端的首帧/创建/rename/自然退出/kill/批量 close/归档/断线重连、同查询替换与独立查询取消、无 requestId、过滤/嵌套 root、Timeline/output 订阅互不取消、慢 owner 与 invalidation lag。另用只读 strict Node SDK 验证 observeTerminals 的生命周期；未完成前不把 capability 或该合同视为验收结果。

- 本轮只读 Node controller + SessionDelivery 真实代码 Oracle 通过：Node legacy source 有 5 个彼此独立的 terminal-directory 查询槽；相同 `(cwd, workspaceId)` 会替换、精确取消不影响另外 3 个槽，cwd/嵌套 root 返回内容与 Rust 对照一致，metadata 变化后完整快照刷新不重复首帧 requestId。
- `cargo test -p paseo-daemon`（`CARGO_INCREMENTAL=0`，任务专属磁盘 target）**123 项通过、0 失败、0 跳过**。新 collection 单测 4 项验证慢会话隔离、lag 全量补读、自然退出的活跃列表消失但最终屏幕记录可恢复、同槽围栏/失败保留、32 查询硬上限和精确取消释放；真实 TCP/Unix PTY 集成 3 项通过，覆盖多客户端首帧/创建/重命名/自然退出/kill/close/archive/项目级归档、断线重连、cwd/workspace 交集、嵌套 root 和 Timeline/二进制终端流互不取消。
- strict v0.18.2 `DaemonClient.observeTerminals` Oracle 通过：4 客户端（2 TCP、2 Unix）、54 schema 检查 JSON 帧、33 个 collection 全量快照/刷新、1 个 binary output 帧；5 个 PTY、10 个进程树成员全部回收。覆盖 global/cwd/workspace、自然退出后的空 active list 和 final capture、kill、batch close、嵌套 workspace 创建/归档后 metadata refresh、observe 取消、Unix 重连、project removal。Node controller Oracle 另取 5 次快照和 3 次变更刷新。结果保存在 `crates/paseo-daemon/fixtures/terminal-collection-oracle-result.json`；复现脚本 `scripts/rp-3a-terminal-collection-oracle.mjs` 只读官方 server/controller 和 strict client，使用临时 home 与回环端口 0。
- `cargo clippy -p paseo-daemon --all-targets` 退出 0，无本轮 Rust 代码告警；仍有已有 `vt100` pattern、workspace crate metadata、daemon 未接入 Relay manifest 告警。`node --check scripts/rp-3a-terminal-collection-oracle.mjs` 与 `git diff --check` 通过。PRD 路径台账已补入本轮测试文件，且能力仅在真实 collection 路由接入后设为启用。
- 实现提交 `879a112` (`daemon: wire scoped terminal collections and exit invalidation`)；Oracle 与最终验证记录另行提交。无在线 Provider、官方 UI、持续长负载、串行性能/RSS 对照，也未测得新的性能、RSS 或 P99 指标；不填提速/内存改善结论。
- 已知语义边界：Node 会在 PTY 自然退出时立即丢弃终端对象；Rust 保留有界最终屏幕/恢复记录但从活跃 list/collection 排除，记录仍占固定 32 条终端记录容量，显式 kill/close/archive 释放。Node SDK 与此边界分开报告，不把相同 active list 误称完整对象生命周期等价。
- done=false：完整 Git 写/持续订阅、Provider 正式 resume/queue/steer/权限/附件/目录增量、两条 Node serializer 屏幕 replay 差异、隐藏终端模式限制、官方 app/Relay/常用 CLI 闭环、50 客户端长负载及独立 release daemon RSS 与三轮串行 Node 性能比较仍未验收。本轮建议下一步针对剩余 Git 订阅/写操作形成窄范围真实请求闭环，避免重跑已确认的两条 screen serializer 失败假装进展。

## 第 37 轮 Git diff 持续订阅合同

- 接续异常退出留下的未提交 diff 草稿；与总 PRD §4.2 同步，以 Node v0.18.2 `CheckoutSession.handleSubscribeDiffRequest` / `SessionDelivery` 为连接所有权基线。legacy 首帧保留 requestId，更新仅携带 subscriptionId/cwd/files/error；相同连接同 ID 替换，其他连接同 ID 独立。
- diff 订阅/取消经每连接独立有界顺序队列，不能依赖通用并发 RPC 的调度顺序；该队列与 terminal 控制及普通 RPC 分离。槽位替换先围栏旧 owner，再读初始快照；每次更新在短状态锁内检查 owner 并非阻塞入队，取消或替换完成后无旧结果越过新确认。初始读取/后台 Git 均不持同步锁跨 await。
- 500ms 有界轮询复用已有 250ms Git Singleflight 缓存，每连接至多 32 槽，只发变化；初始错误也是可恢复的完整快照，超结构化预算保留 diffTooLarge 错误。断线/取消/停机回收轮询任务，共享 executor 独立负责在途子进程的超时和回收，不因为订阅者取消提前释放执行配额。轮询发现时间不计入 RPC P99。
- 兼容性回归发现首版 16 槽/16 控制帧预算会关闭既有官方 SDK 24 路一次性 diff：legacy SDK 将每次 read 转为 subscribe，收到首帧后再异步 unsubscribe，这些释放排在已发送的订阅后面。因此 diff 槽位改为 32，控制队列为 `requests_per_session * 4`（默认 64），容纳这一有界突发与后续释放；仍有独立配额/队列满拒绝，不扩大普通 RPC 或 terminal 队列。新增真实网络突发回归，并重跑既有 24 路 SDK Oracle。
- 验证包括真实隔离 TCP/Unix 的跨客户端 fanout、同 ID 替换/取消、连续控制帧顺序、重连与错误恢复/预算；单元测试确定性验证输出饱和仅关闭所属连接、owner 围栏和断连后不再发起新 Git 读取。只读 Node checkout 控制器/ownership 探针核对语义，strict DaemonClient 通过真实 TCP/Unix 检查 observe/release/reconnect。
- 本阶段不声明 Git watcher/写操作、modern ownedSubscriptions、官方 UI/Relay/CLI 或长负载验收完成。两条 terminal serializer replay 差异继续保留，当前未测三轮性能与独立 release RSS。

## 第 37 轮阶段验收与后续范围

- 实现提交为 `17d976c`；预算修正、Clippy 冗余 unwrap 修复、SDK 突发回归和新 Oracle 脚本由监督器 checkpoint `ab0164a` 收录。本轮核对实际历史后补交最终验证结果及剩余修改，不把 checkpoint 本身当作测试证据。
- legacy ID 行为已对照 Node：原始可选 subscriptionId 决定替换槽，返回 ID 会 trim，空白或省略时生成 UUID；省略 ID 共享一个替换槽，unsubscribe 按返回 ID 查找。owner 围栏与顺序控制确保初始响应先于更新，替换/取消后旧任务不能继续入队；同 ID 在不同连接互不干扰。
- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon`：**132 项通过、0 失败、0 跳过**，其中单元 47 项。本轮新增 diff 单元 3 项、真实网络集成 6 项，覆盖输出饱和隔离、关闭后停止读取、替换/取消围栏及在途 Git 配额、TCP/Unix fanout/重连、ID 规则、错误恢复、32 槽容量和 24 路 legacy SDK 突发。全量日志为 `/tmp/rp-3a-round37-full-tests-final.log`。
- 新 `scripts/rp-3a-diff-subscription-oracle.mjs` 使用只读 v0.18.2 `CheckoutSession` / `SessionDelivery` 与 strict `DaemonClient`：**3 个客户端（1 TCP、2 Unix）、29 个 schema JSON 帧、17 个 diff 更新、6 次 Node patch 对拍、7 次 Node 控制器订阅、10 个控制器帧**通过。验证 observe/release、重连、无变化不重复、HEAD/index/worktree 更新、uncommitted/base/all、ignoreWhitespace、仓库错误与结构化预算恢复；结果为 `crates/paseo-daemon/fixtures/diff-subscription-oracle-result.json`。Node 控制器使用内存 diff manager，Rust 端为真实 Git 和 TCP/Unix；未验收 Node watcher runtime 或 modern ownedSubscriptions。
- 显式重建最新 `paseo-daemon` 后，既有 `scripts/rp-3a-git-diff-oracle.mjs` 再次通过：**35 个 schema 帧、4 次 Node patch 对拍、24 路一次性读取**及健康 peer，`head_index_worktree_preserved=true`。脚本新增 `PASEO_ORACLE_RESULT` 指定结果路径，避免复验改写历史 fixture；本轮证据另存 `crates/paseo-daemon/fixtures/git-diff-round37-oracle-result.json`。其中健康 peer 单样本和总耗时仅描述该次功能测试，不作为性能比较或 P99 证据。
- 最终补跑 `cargo clippy -p paseo-daemon --all-targets` **退出 0**（`/tmp/rp-3a-round37-clippy-resume.log`）；保留既有 vt100 pattern、workspace metadata 和未接入 `paseo-relay` manifest 告警，不声称 `-D warnings` 通过。修改的 daemon 文件逐个 rustfmt、两项 Git Oracle 的 `node --check` 和 `git diff --check` 均通过；未整包重排 vendor 文件。
- **done=false，blocked=false**。本轮未测性能或 RSS，不报告提速、内存降低或 P99/RSS 达标。两条 terminal serializer replay 失败（BCE 背景染色、alternate 返回覆盖 normal 保存颜色）、隐藏 tab/活动空 pending-wrap/reflow/复杂字素簇等限制继续保留；Git 剩余写路由与其他持续状态订阅、Provider 正式 resume/queue/steer/权限/附件、Agent/目录增量、官方 app + Relay Noise E2EE/常用 CLI、50 客户端长负载、三轮串行耗时及独立 release daemon RSS 仍未完成。
- 下一轮先只读核对 Node checkout 写操作协议/行为，选择一段缺失 Git 写路由，先更新合同，再实现隔离 TCP/Unix 与官方 SDK 闭环；不重复已确认的 terminal serializer 失败充当进展。

本轮复现入口（临时 home、端口 0；先构建最新二进制）：

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo build -p paseo-daemon --bin paseo-daemon
node scripts/rp-3a-diff-subscription-oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon
PASEO_ORACLE_RESULT=/tmp/rp-3a-round37-once-oracle-result.json node scripts/rp-3a-git-diff-oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon
```

## 第 48 轮 Git 当前分支重命名与本地刷新合同

- 本轮窄范围接入 `checkout.rename_branch.request` / `checkout.refresh.request`，按 v0.18.2 CheckoutSession/strict SDK 返回带 `cwd/requestId/success/error` 的正式响应；rename 额外返回 `currentBranch`，失败为 null。分支 slug 的预检规则及错误文案跟随 `@getpaseo/protocol/branch-slug`；Git 进一步检查 ref 格式、已存在分支、detached/unborn HEAD，禁止 force 覆盖已有分支。拒绝时不修改 HEAD、index 或文件。原始 Git stderr 不回传，执行错误保留结构化失败与脱敏通用文案。
- Git 写操作由 detached owner 在接纳后完成，最多 64 个待处理 owner，复用 4 并发执行配额与有界子进程超时/输出/回收。按 canonical `common_dir` 建立资源级异步队列，相关 worktree 的 rename/refresh 串行，不让无关仓库共用大锁；分片索引锁只负责取得队列，跨 await 仅持当前仓库队列。
- rename 无论成功或 Git 执行失败，均在回复前清除相关 worktree 的共享 GitService 状态/branches/worktrees 缓存和 daemon diff flight；refresh 对当前 repository 显式失效并重新读取本地 status。旧 flight 的完成不能回插已删除的缓存，断线也不能省略失效。验证须以长 TTL 及阻塞中的旧读取暴露陈旧结果，不能用等待 TTL 到期冒充失效正确。
- refresh 当前只保证本地 Git 事实与轮询 diff 后续读取，不调用远程 forge/network；与 Node 包含 forge 刷新的范围差异明示。Node 的 workspace branch 持久化、workspace_update/status 增量广播和 Paseo worktree change-request hint 重绑定尚未接入；本阶段不把 Git 写响应闭环称为完整 UI/元数据生命周期兼容。
- 验证包含真实临时 Git 仓库与隔离 TCP/Unix、dirty/subdir/linked worktree、无效 slug/存在分支/detached/unborn/non-Git、HEAD/index/文件保留、立即重新读取 status/branches/worktrees/diff、断线后完成及不同仓库不阻塞；只读 Node rename 工具/CheckoutSession 与 strict SDK 独立对照。两条终端 serializer replay 失败、其余 Git 写路由与最终性能/官方客户端范围继续保持未完成。

## 第 49 轮实现与验收补充合同

- 第 48 轮仅留下上述 PRD 草稿，没有 Git mutation 实现。本轮复用 daemon 的有界 Git 子进程执行器，在 `common_dir` 资源队列外等待执行配额，避免同仓库排队者占满四个执行槽并阻塞其他仓库。接纳上限 64；连接取消不撤销已接纳写入，daemon shutdown 停止新接纳并等待自己的写入 owner。
- 在仓库队列内先取得相关 worktree 集合，rename 在操作结束（包括执行失败）后、refresh 在重读 status 前，失效共享 GitService 与 daemon diff flight。源路径均使用 canonical worktree root；旧 flight 已有等待者可取得旧快照，但其完成不得重新进入缓存。长 TTL 和受控旧 flight 测试验证此边界。
- 请求响应对齐 Node v0.18.2 schema，slug 预检文案与 detached/unborn 拒绝对齐 Node；原始 Git stderr 保持不外泄。refresh 仅实现本地状态强制重读，不声明 forge 网络刷新、workspace 增量广播或 Paseo 元数据重绑已完成。

## 第 50 轮 Git mutation 收尾合同

- 写请求接纳后先显式失效调用路径的 Git 探测/路径解析缓存，再探测 canonical repository 和加入 common_dir 队列。若客户端在目录尚未 `git init` 时读过状态，随后初始化该目录，rename/refresh 必须能立即恢复，不能等负缓存 TTL。排队取得仓库锁后仍刷新 worktree membership，完成后再失效所有相关读缓存；保留既有 owner/配额/取消边界。
- Node v0.18.2 的 `validateBranchSlug` 长度以 JS UTF-16 code unit 计数；Rust 必须保持相同错误判定顺序，51 个 emoji 先报超过 100 字符。Git 允许当前分支从 `main` 改成 `main/child`，不把这一合法迁移当冲突；已有其他分支的前缀/子 ref 冲突仍拒绝且不修改仓库。
- 同仓库队列测试须同时包含主 worktree 与 linked worktree，排队者不能占满执行槽。另用受控 Git 包装器在实际完成 rename 后故意返回非零，验证失败响应仍触发所有相关 worktree 的缓存失效；不以“失败路径没有实际变化”的自洽测试替代此部分成功边界。
- 独立 Oracle 在隔离临时目录内执行只读安装包的真实 `renameCurrentBranch` 和 `CheckoutSession`，并用 strict DaemonClient 的 renameBranch/checkoutRefresh/TCP/Unix 复现相同输入；对比成功分支、slug 错误和错误 code，Git stderr 仍脱敏，不强求路径和原始错误字符串相等。Node refresh 的 forge/status/diff 调用用可记录适配器探针验证顺序，明确不冒充真实 forge/watcher runtime。检查 dirty HEAD/index/文件、linked worktree 缓存、持续 diff 更新及断线后写入；未支持的 UI/元数据/远程范围继续记录。

## 第 50 轮 Git mutation 验收结果

- 实现阶段提交 `5f7bf6b` 接续 `d4eac82`：收好 3 项真实 TCP/Unix mutation 测试，修正 JS UTF-16 slug 长度与合法 `main → main/child` 迁移的测试预期；rename/refresh 在探测前失效调用路径，修复“缓存非 Git 后 git init，手动刷新仍读旧错误”的问题。负缓存恢复单测显式使用 **600 秒 error TTL**，不靠等待过期。
- 最终 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon`：**141 项通过、0 失败、0 跳过**，其中单元 53 项、Git mutation 单元 6 项及网络集成 3 项。验证 dirty/subdir/linked worktree、slug/ref 冲突/detached/unborn/non-Git、缓存即时失效与旧 diff 不回插、接纳容量、断线后完成/停机等待、同仓库含 linked 排队且不占执行槽、不同仓库可继续，以及实际 rename 已成功但包装器返回失败的完整缓存围栏。全量日志 `/tmp/rp-3a-round50-full-final.log`。
- 新 `scripts/rp-3a-git-mutation-oracle.mjs` 真实执行只读 v0.18.2 `CheckoutSession` / `renameCurrentBranch`，并用 strict `DaemonClient.renameBranch/checkoutRefresh` 对拍隔离 Rust TCP/Unix：**4 客户端（3 TCP、1 Unix）、65 个 schema JSON 帧、31 个 Node controller 响应、27 次 rename 对照、4 次 refresh 对照、8 路并发刷新、1 个持续 diff 更新**通过。双侧临时仓库逐次断言 HEAD/index/dirty 文件保留，检查 linked cache、subdir、same-name/ref-prefix、UTF-16 错误优先级、冲突/游离/unborn/non-Git、负探测恢复、refresh/live diff、断连后写入、健康 peer 和正常停机。脱敏证据 `crates/paseo-daemon/fixtures/git-mutation-oracle-result.json`。
- Node rename 使用真实 Git helper，refresh 使用记录调用顺序的 forge/status/diff 适配器（status 执行真实本地 Git）；这不覆盖 Node forge 网络、watcher runtime、workspace branch 持久化/增量广播或 Paseo worktree hint。Rust refresh 同样仅承诺本地事实与后续 diff 读取；Git 执行错误消息脱敏，与 Node 原始 stderr 文案存在明确差异。
- 最终 `cargo clippy -p paseo-daemon --all-targets` **退出 0**，日志 `/tmp/rp-3a-round50-clippy-final.log`；保留既有 vt100 pattern、workspace metadata 和 daemon 未接入 Relay 的 manifest 告警，无本轮代码告警，不宣称 `-D warnings` 通过。修改的 Rust 文件 rustfmt、Oracle `node --check`、`git diff --check` 均通过，未改动上游 Node 安装、生产 home/端口或其他项目。
- **done=false，blocked=false**，阶段进度 **93%**。本轮没有性能/RSS 对比数据。两条终端 serializer replay 失败、隐藏终端状态限制、其余 Git 写/状态订阅、Provider resume/queue/steer/权限/附件、Agent/目录增量、官方 app+Relay/常用 CLI、50 客户端长负载、三轮串行耗时与独立 release daemon RSS 仍未验收。下一轮先核对 Node checkout status subscribe/unsubscribe 与 workspace branch snapshot 路径，形成窄范围 PRD 后补齐连接所有的状态更新；不要重跑已确认的终端 replay 差异充当进展。

复现入口（先构建最新二进制；全部自动创建临时 home/仓库并使用回环端口 0）：

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo build -p paseo-daemon --bin paseo-daemon
node scripts/rp-3a-git-mutation-oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon
```

## 第 30 轮阶段验证

- 实现阶段提交 `f3f7a3e` 接续异常留下的草稿：保存槽转入内核、normal/alternate 独立保存属性与 origin、备用屏幕切换和重复进入、自定义 HTS/TBC/CHT/CBT、saved pending-wrap、宽字符覆盖留下的完整属性 null cell 与 soft-wrap gap 均接入快照。按 Node 修正 DECRC 在当前 margin 内夹紧，但不改写 saved row；同尺寸 resize 不重新生成已清除的 tab。
- 完整 `cargo test -p paseo-daemon`：**116 项通过，0 失败、0 跳过**，其中单元 **40 项**、真实 PTY/TCP/Unix 集成 **12 项**。新增网络回归完成 4 次 legacy/chunked、备用屏幕保存槽和 tab 的断线重连续写；另独立验证隐藏 tab stop 的恢复拒绝、旧 live owner 不被替换、其他连接可查询、清除 stop 后 legacy/chunked 均可恢复。未弱化原恢复成功断言；原屏幕测试以与参考模型一致的初始尺寸创建，缩小屏宽的已知限制由专门测试覆盖。
- `rp-3a-terminal-region-boundary.mjs`：**35 向量 × 6 恢复窗口 = 210 个恢复用例，486/486 Rust-vs-source 探针通过**。Node-vs-source 36 通过、450 失败；SDK snapshot/live 114 通过、96 失败，SDK replay compatibility 仍为 false。累计 1056 capture 页、1920 个 schema JSON 帧、976 个二进制帧、420 个 PTY 进程成员回收，全部临时 daemon 正常 shutdown，无 wire failure。
- 原 16 向量 screen chain 保留原判断标准：**14 完成、84 次恢复/live 通过、2 次 legacy 预算预期拒绝、2 失败**；失败为上述备用屏幕 normal saved rendition 和已有 BCE 染蓝，失败后的 8 个恢复窗口未运行，不将其算通过。该链回收 32 个 PTY 进程成员。独立 alternate 源状态诊断 4/4 Rust 通过、0/4 Node 通过；19 字节 BCE 诊断继续复现。
- 本轮使用 `CARGO_INCREMENTAL=0` 和任务专属磁盘 target；共享 `/dev/shm` 初始仅余 32 MiB，不删除共享产物。Clippy all-targets 通过，保留既有元数据/unused/pattern 告警；本轮新引入的 tab iterator/fallback 与单元素 loop 告警已修正。改动的 daemon 文件 rustfmt、Node 语法和 diff 检查通过；全 workspace 格式仍受既有 vt100 格式差异影响，没有整包无关重排。
- 脱敏结果与复现命令见 `crates/paseo-daemon/fixtures/terminal-buffer-state-boundary-result.json`。本轮未测性能/RSS。**done=false，blocked=false**；隐藏 tab、活跃空 pending-wrap、reflow/复杂字素簇和其他模式仍有限制，Git 持续订阅/写操作、Provider 正式控制、目录增量、官方 app/Relay/CLI 与长负载/三轮耗时/RSS 终验尚未完成。

## Battle 7 C：One-Pump Checkout v3

- event owner、legacy 会话和 workspace 观察需求共同驱动 canonical worktree 唯一事实生产者；500ms 兜底、mutation 主动失效唤醒。status 从事实出口发布，不等待 workspace 文件提交。
- 同一 JsonRegistry 的原 writes 队列内批量 CAS：核对 expected_record Arc 身份、cwd、active 和 Git workspace 资格，仅 patch branch，同值不写；一批只作一次 snapshot/persist，冲突不阻健康项，整文件失败无成功增量并统一退避。
- CRUD 和 branch 批提交在 durable commit 后、释放 writes 队列前分配同一递增序号，发布有界有序 remove/upsert 日志；lag 关闭会话要求重连，禁止 latest-watch 吞目录事件。
- owner generation、fact epoch、record identity 分别围栏释放/重入、Git 失效/旧结果、archive/换根/同 ID 重建；Git 使用共享配额，发布及 enqueue 都验证 epoch。目标和会话限额有界，退出移除观察需求。
- 本轮验证入口：`crates/paseo-daemon/tests/checkout_pipeline.rs`、`crates/paseo-storage/tests/branch_batch.rs`。本候选未完成：owner 尚未参与 canonical producer 生命周期，epoch 失效与 sink 等待 CRUD 队列之间仍存在竞争，目录有序提交流尚未接入真实连接，Node/SDK Oracle 与 1/50 客户端三轮基准未执行。不得将此候选标为可合并或验收通过。
- Release 预热构建耗时 13m41s，仅证明编辑前快照可构建。指定 checkout_pipeline 测试等待该构建锁后开始编译，因原 900s 时间盒将尽而终止，没有测试运行成功记录。后续 storage 定向运行结果以 `worker_C_result.json` 和实际日志为准；不宣称性能收益。

## 第 54 轮 One-Pump 生命周期与围栏补齐合同

- 继续第 53 轮合同。当前基线实际不能编译（branch sink 缺少 `fence`，测试引用不存在的 `observe()`），先恢复可编译状态，不沿用第 50 轮的 141 项通过统计作为当前结果。
- 观察租约按连接需求计数；无需求时清空目标、撤销事实与排队 patch，归档/移除最后一个别名时退休 canonical root。发现及泵任务共用有界任务预算，旧任务退出前仍占预算；任何 await 前后均核对该轮需求和 root 身份。
- mutation 的同步 `fact_epoch` 与每份事实的可撤销 fence 同时覆盖读取、latest、状态入队及 storage 原写队列内接纳。相同 root 的多个 workspace cwd 共享读取，但按各自 cwd 回显；分支批写通过别名找到 canonical fact，只修改 branch。
- 状态事件用最新事实快照衔接首帧和实时流，按 owner/cwd 去重；modern 每个 owner 带各自 subscriptionId，legacy 隐式事件持续到断线且显式 events owner 只保留一个。ACK 与首帧共用连接短锁，控制帧按 socket 顺序排队，满队列只关闭对应连接。其他尚未支持的 session event 类型须明确拒绝，不能给出虚假成功。
- 本轮保留 `directorySync=false`，不宣称目录 wire 增量、完整 modern subscription 家族、官方 UI/Relay、长负载与三轮耗时/RSS 已验收。测试/Oracle 结果在完成后补记。
- 只读官方 `CLIENT_CAPS.ownedSubscriptions` 实际 wire key 为 `owned_subscriptions`；候选错误读取 camelCase 导致真实 SDK 被误判 legacy。本轮更正并新增握手/真实 SDK 回归，仍不宣告完整 `features.ownedSubscriptions`（diff/terminal 等家族未完成）。

## 第 54 轮阶段验收结果

- 阶段实现提交 `c728ae7`：修复不可编译候选，补齐观察租约、目标/事实退休、canonical root 共享、别名 cwd 映射、mutation 同步 epoch、读取版本与可撤销 branch patch fence。status 出口独立于文件队列；storage 取得原 CRUD writes 队列后重新验证事实与 record Arc 身份，同批健康项可继续提交，失败从最新快照统一退避重试。
- checkout 事件 controls 经独立有界顺序 lane；ACK/首帧/更新/释放共用连接短锁，modern 最多 32 owner、每项带独立 subscriptionId，legacy 单一显式 events 槽且隐式 status 需求保留到断线。仅支持 `checkout_status_update` 或空集合，其他 event 类型明确 UNSUPPORTED。状态更新是可补读的完整快照，lag 补读不代表目录逐事件交付；`directorySync` 仍为 false。
- 最终 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon`：**151 项通过，0 失败、0 跳过**；`cargo test -p paseo-storage`：**31 项通过，0 失败、0 跳过**。新增 daemon 单测 3 项、真实 TCP/Unix 订阅集成 3 项和能力键回归 1 项；收录候选的 checkout pipeline 测试 3 项，storage 新增 2 项排队围栏单测。测试覆盖空闲不读 Git、多个观察者、同根别名/归档/重入、mutation 在异步通知前使旧结果失效、文件故障不阻 status、排队 epoch/退休/同 ID 重建冲突、ACK 首帧顺序、32 owner、释放/断线重连和满输出只关闭自身。最终日志 `/tmp/rp-3a-r54-final-validation.log`。
- `scripts/rp-3a-checkout-status-oracle.mjs` 通过只读 Node v0.18.2 的真实 `Session.dispatchAgentTimelineMessage`、`SessionDelivery`、`CheckoutSession.emitStatusUpdate`：**5 客户端（3 TCP、2 Unix）、40 schema JSON 帧、21 status 更新、9 个 Node 控制器帧、9 次本地 status 字段对照**。双 modern owner、legacy owner 替换/隐式投递、错误来源 release、无变化去重、别名分支持久化、linked worktree 独立、无需求退休和 Unix 重连通过。Node 使用真实事件处理函数及临时 Git 生成的适配器快照，不覆盖 watcher/forge runtime；Rust 为真实 Git/WS/JSON 文件。脱敏结果 `crates/paseo-daemon/fixtures/checkout-status-round54-oracle-result.json`。
- **SDK 兼容范围限制**：完整 `features.ownedSubscriptions` 仍未宣告，因此官方 SDK 的公开 `observeEvents` 自动选择 legacy adapter；本轮该公开 API 只在显式 legacy hello 下验收。modern 控制以官方 schema 通过 SDK 认证后的 transport 验收，未冒充 modern API 自动协商通过。默认 SDK hello 自带 `owned_subscriptions=true`，若调用公开 `observeEvents` 则其 legacy adapter 不发送订阅请求，与本轮局部 modern 服务能力仍有协商缺口；下一轮必须补齐该协商/完整现代家族或选择明确且经对拍的能力降级策略，不得通过虚报全套 owned capability 掩盖。
- 既有 Git mutation Oracle 复验通过：**4 客户端、65 schema 帧、27 rename/4 refresh 对照、8 并发刷新、1 diff 更新**；独立结果保存在 `/tmp/rp-3a-round54-git-mutation-regression.json`，没有改写历史 fixture。全量 all-targets Clippy 退出 0，修复本轮 while-let 告警，保留既有 vt100、workspace metadata 与未接 Relay manifest 告警；改动 Rust 文件 rustfmt、Node 语法、`git diff --check` 通过。
- **done=false，blocked=false，进度 94%**。尚缺 SDK modern 自动协商与其他 subscription 家族、目录 wire 增量与 hint 重绑定、其余 Git 写路由、Provider 正式 resume/queue/steer/权限/附件，两条 Node terminal serializer replay 差异与隐藏终端状态边界，官方 app/Relay/CLI、50 客户端长负载及三轮串行耗时/独立 release RSS 验收。本轮只有功能实测，没有性能/RSS 对比，不报告提升。

复现入口（仅临时 home 与回环端口 0）：

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo test -p paseo-storage
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core cargo build -p paseo-daemon --bin paseo-daemon
node scripts/rp-3a-checkout-status-oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3a-daemon-ws-core/debug/paseo-daemon
```

## 第 55 轮默认 SDK 事件协商合同

- 只读 v0.18.2 `client/dist/connection/index.js`：`ConnectionSubscriptions.restore()` 同时检查 `server_info.features.ownedSubscriptions` 和客户端 `owned_subscriptions`；任一未启用即使用 `LegacySubscriptions`。当前未声明 `explicitEventSubscriptions`，其公开 `observeEvents(["checkout_status_update"])` 只建立本地 listener，不发送 events 请求。第 54 轮仅按客户端 hello 判断 modern，故默认 SDK 无法获得 checkout 事件；这是需要修复的兼容差异。
- 选择明确降级：服务端完整 owned 家族仍未实现，`features.ownedSubscriptions=false`，使用同一服务端能力值协商事件投递；无论客户端默认 modern hello、显式 false 或未提供能力，真实连接均使用 legacy 隐式 checkout 推送和单一显式 events 替换槽。不通过提前声明 owned/explicit 能力改变 SDK 协议。
- legacy 的公开 API handle 只代表本地 listener：可同时观察、独立释放与重连恢复，但不承诺服务器 owner ACK 或按 handle 回放；监听应在 connect 前安装，或通过后续真实状态变化验证。最后一个本地 listener 释放后，连接的隐式需求仍保留到断线；所有连接断开后才退休事实与分支补写。现代多 owner、32 项限额和 ACK 后首帧的内部实现继续由定向单测验证，不把其称作当前网络协商能力。
- 验证须覆盖默认无 capabilities 覆盖的官方 SDK TCP/Unix、hello wire key、实际无 events 控制帧、双 listener 独立释放、后续变化、同 handle 重连及冷重连、别名/linked worktree 分支收敛、最终断线退休，以及真实连接显式槽替换/ACK 顺序和错误请求不破坏隐式推送。已有第 54 轮 fixture 保持历史证据，新结果写入 `fixtures/checkout-status-round55-oracle-result.json`。
- 本轮不扩大目录增量、其他 owned 家族、Provider 控制、终端 replay、官方 UI/Relay/CLI 和性能/RSS 验收范围；最终测试和 Oracle 结果完成后另行记录。

## 第 53 轮 One-Pump 候选修复合同

- 基线差异：已合入候选的 JSON 明确 `success=false`；其自动扫描不依赖客户端需求、所有事件订阅无限积累、没有事实首帧回放，且只在文件队列外验证 epoch。不能沿用蜂群采纳摘要把这些能力记作已验收。
- 在 JsonRegistry 原 writes 队列内、获得队列并进入 blocking transaction 后，再验证每项 branch patch 的事实版本；队列等待期间发生失效、退休或同根重新建立生产者的项按 Conflict 跳过，不阻其他项。不持事实锁跨磁盘 I/O，验证是本次 branch-only commit 的接纳点；接纳之后发生的新 Git 变更由下一事实轮次收敛，不宣称文件与外部 Git 原子提交。
- 连接的 legacy 隐式需求与显式 `checkout_status_update` owner 共同持有共享观察租约；按 Node 行为，legacy events owner 在同连接替换，modern owner 独立存在（本实现限制 32 个）。modern 释放最后一个相关 owner 或连接断线撤销租约；legacy 直到断线仍有隐式需求。没有需求时退休目标与事实，停止发起新 Git 读取；已经接纳的有界读取完成后丢弃结果。归档/移除最后一个 workspace 时退休对应 canonical root，重新建立的同根不接受旧任务结果。
- 一条 canonical root 事实泵服务多个 cwd 描述与客户端；每个 cwd 的 status update 保留自己的 cwd/requestId，linked worktree 按各自 root 分离。建立 owner 时先排入正式 ACK，再回放已有事实；快照与实时流用同一内存围栏衔接，按连接去重并在释放后禁止旧帧入队。控制帧按 socket 顺序处理，不能等待 Git 或文件。
- 本轮仅接入 checkout status 事件与 branch 持久化，`directorySync` 继续为 false；有序 registry commit 日志不冒充已接入 workspace/project wire 增量。验证先完成 storage 排队失效/身份冲突/整文件失败，再完成事实生命周期、临时 TCP/Unix 订阅、释放重入/重连和只读 Node/strict SDK 对拍。性能与 RSS 终验另行完成。


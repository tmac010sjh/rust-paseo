# W3.1 多线程 Tokio Daemon 与分片 AgentManager

- 子项目：`rp-3a-daemon-ws-core`
- 对应总 PRD：[rust-paseo-core.md](rust-paseo-core.md)，范围为 daemon 的本地传输、状态及请求分发。
- 阶段：预研；前置协议、存储、Git、PTY、Provider 未完成，交付上限 35%，不宣称官方客户端完整兼容。
- 只读 Oracle：`/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/{protocol,server,client}`，实查版本 `0.18.2`。总 PRD 的顶层模块路径在本机不存在，实际模块嵌套于 CLI；此处记录差异，不改上游安装。

## 目标与边界

最终提供多线程 Tokio 本地 TCP WebSocket 和 Unix Domain Socket WebSocket；本地默认监听 `127.0.0.1`，端口可配。读取显式 `--home` 下的 `local-credential`，在 hello 完成鉴权后才接纳业务消息。连接和写入均有超时、容量上限，慢订阅者不得拖慢发布者、其他客户端或心跳。

本轮先交付可离线测试的分片内存状态、timeline 回放/广播、Singleflight 原型、hello 凭据边界和本地传输骨架。Project/Workspace 是内存模型，Agent 不启动真实 Provider；磁盘持久化、真实 terminal/Git、完整协议路由和生产启动入口在前置集成阶段完成。原型数据结构是 daemon 内部 API，不替代 `paseo-protocol` 的最终 wire 类型。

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
- `project.list.request` / `project.remove.request` 是实际消息名。Agent list/get/send/cancel 并非统一 `agent.*`：分别为 `fetch_agents_request` / `fetch_agent_request` / `send_agent_message_request` / `cancel_agent_request`。创建为 `agent.create.request`；归档经 `close_items_request`，最终字段以 Oracle fixtures 和前置协议为准。
- Workspace list/archive 为 `fetch_workspaces_request` / `archive_workspace_request`；创建为 `workspace.create.request`。Timeline 为 `fetch_agent_timeline_request` 与 `agent.timeline.set_subscription.request`，cursor 为 `{epoch,seq}`。
- 最终 daemon 启动参数冻结为 `--home <explicit-path> --listen <ip:port> [--unix-socket <path>] [--worker-threads <positive>]`。TCP 测试用 `127.0.0.1:0`，socket 放临时 home。`--home` 解析与生命周期集成由 W3.4 协作提供；本轮保持 main 入口，不额外占用正式 CLI。
- 本地传输原型只负责已验证 hello、顶层心跳及 session 通道，将 session payload 交给上层有界通道；不提前复制前置项目的完整消息 schema。handshake 差分仅比较已实现的 hello 字段，session 语料仅验证 Node schema，不将其报告为完整 Rust wire 兼容。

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
| `crates/paseo-daemon/tests/` | 多线程状态/背压/取消/并发补读与隔离传输测试 |
| `crates/paseo-daemon/examples/` | 离线 hello 差分输入适配、可重复的内存基准 |
| `crates/paseo-daemon/fixtures/` | 无凭据的协议/并发基准语料 |
| `scripts/rp-3a-daemon-oracle.mjs` | 只读加载 Node schema 的离线 Oracle；不连接生产 daemon |

## 验证与退出条件

- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3a-daemon-ws-core cargo test -p paseo-daemon`。
- 并发单测使用 Tokio 多线程 runtime、屏障和明确超时，覆盖唯一插入、不同 Agent 并发、同 Agent 序号连续、快慢订阅隔离、快照/实时衔接、取消后陈旧输出、归档不可复活、Project 删除竞争、Singleflight 取消恢复。
- 传输测试仅使用临时 home、TCP 端口 0 与临时 Unix socket，覆盖无凭据/错误凭据、hello 超时、多个客户端、断线重连与有界关闭，不启动真实 Provider。
- Oracle 脚本导入本机真实 v0.18.2 schema；对预研 fixture 逐条比较成功/失败。若依赖缺失要清楚报错，禁止把跳过算作通过。
- 基准只报告本原型实测吞吐/耗时，不把它等同于总 PRD 的 50 客户端 5 分钟生产负载，不臆造 P99/RSS 改善。
- 预研全部提交后 `pre_research_done=true, progress_pct=35, done=false`，等待已知前置；正式阶段完成全部请求与端到端兼容才可 done。

# rp-3h：v0.21.0 核心协议、Relay 与 RPC 兼容 PRD

- 状态：第 1 轮预研；仅文档、只读合同研究、Relay 实现与离线验证。Daemon / Protocol / CLI 集成等待 rp-3g 合入集成主干。
- 起点：`0e80a45277992d10220fcef96153de220622b5b4`，独立分支 `pi-dev/rp-3h-latest-v021-compat`。
- 新基线：`/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/{protocol,relay,client,server,cli}` v0.21.0，只读。
- 向下兼容基线：`/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/{protocol,relay,client,server}` 与外层 CLI v0.18.2，只读。

## 1. 授权与需求差异

本任务由用户明确授权将核心兼容基线提升到 v0.21.0，同时保留 v0.18.2 客户端互通。核心范围继承 [rust-paseo-core.md](rust-paseo-core.md) §2.1、§3、§4、§5；插件运行时、语音/听写、浏览器自动化继续按 §2.2 排除，不能宣告其 features。

当前工作树的总 PRD 仍以 v0.18.2 为基线，用户所引核心 §5.2 实际为 Antigravity Provider，parallel-web PRD 仅有 §1–3，没有所引 §12。本文件记录并承接用户本次明确的新要求，不修改历史验收文档、AGENTS.md 或 ROADMAP.md；后续集成时重新核对主干新版总 PRD。实现不能仅因上游提供 schema 就宣告相应功能。

前置 rp-3g 的交接文件已报告完成，固定 SHA `2364389f5e301ec9d38da1b7118b48530a30db29`，但本轮开始时尚未成为 `pi-dev/merge-integration-main` 的祖先。须待其合入后再 merge 最新集成主干并接线核心 RPC；预研不触碰相关实现。

## 2. 目标和阶段

1. 可重跑盘点两版公开 schema、feature、SDK 方法、Daemon 行为和 CLI 命令合同，保留来源版本、SHA-256、差异清单及核心/排除范围。
2. 独立修正 Relay protected 模式二进制密文发送与精确线缆预算；两版真实 Node 模块各作为 client/daemon，与 Rust 离线双向对拍。
3. 前置合入后更新 Protocol 类型/校验/fixtures、Daemon 有界异步实现与 CLI；仅对语义与测试完整的 feature 宣告 true。
4. 新旧官方 SDK/CLI + 离线 Provider 全链路差分；最终通过 workspace tests、严格 Clippy 和 fmt，提交固定 SHA 与脱敏证据。

## 3. Relay 冻结合同

对照 `relay/dist/secure-channel.js` 与完整 `relay/dist` 差分：v0.18.2 → v0.21.0 唯一源码变化是 protected channel 的 `send` 和 `outboundWireByteLength` 中移除“应用 kind 必须为 binary”的条件。

| 模式 | binaryCiphertext | 应用载荷 | v0.21.0 Rust 发出的 WS 帧与预算 |
| --- | --- | --- | --- |
| protected | true | text / binary | Binary 原始 protected record；预算为 `protected_record_byte_length(utf8_bytes)` |
| protected | false | text / binary | Text Base64 protected record；预算为 `4 * ceil(record_bytes / 3)` |
| legacy | true | text | Text Base64 NaCl 密文；保持旧合同 |
| legacy | true | binary | Binary NaCl 密文；保持旧合同 |
| legacy | false | text / binary | 原有 Base64 与 UTF-8 推断；保持旧合同 |

protected 应用 kind 从认证头恢复，与物理 WS opcode 无关；接收端继续接受历史 Base64 text 和新 binary 两种受保护密文，即使同一连接交错。握手信封保持 Text JSON、Noise NK/prologue/参数编码/计数器/close codes/重试 transcript 均不变。未协商二进制时不能自行开启；保守的握手前 `max_secured_plaintext_byte_length` helper 保持两版共同的 Base64 上界，不扩大未知模式预算。`encode`、`encode_text` 和 `outbound_wire_byte_length_for` 必须共用一个模式判定，避免预算和实际 opcode 不一致。

## 4. 待集成的核心数据与 RPC 合同

下表是待实现/核对合同，不是本轮已支持列表。精确字段、默认值、optional/null、联合错误与响应形态由只读 Oracle 清单及冻结 fixtures 记录，禁止用宽松 JSON 冒充已实现。

| 核心范围 | 请求/事件及约束 | feature 放行条件 |
| --- | --- | --- |
| 单 Workspace 获取 | `fetch_workspace_request` → `fetch_workspace_response`；ID 与 forceRefresh，不触发隐式创建 | 按 SDK 语义返回不存在/刷新/关联数据 |
| 归档查询 | `workspace.archive.list.request/response`；`fetch_agents_request` 的 archivedOnly/excludeSubagents 及发现分页过滤/排序 | `workspaceArchiveList`、`archivedAgentsFilter` 各自独立验收 |
| 消息队列 | `agent.queue.sync.*`、`agent.queue.promote.*`、`agent.queue.withdraw.*`，provider switch 可排队；队列项有稳定 ID，already_dispatching 不得撤回/重复投递 | `agentMessageQueue` 要求真实有界队列、同步更新与竞态测试 |
| Provider 切换 | `agent.provider.switch.request/response`、`provider_switch` timeline marker；expectedProvider 防陈旧写、队列语义与失败回滚 | `providerSwitching` 只在真实离线会话转换与历史正确时开放 |
| Timeline rewind | `agent.timeline.rewind` 为服务端增量事件；retirements、游标和 provider switch seq 不能当整页替换 | `timelineRewindOperations` 需真实 rewind/退休行语义与旧客户端兼容 |
| 密码管理 | `daemon.auth.password.set.request/response`；currentPassword、环境托管拒绝、密码清除/替换、认证热更新 | `daemonPasswordManagement`；bcrypt 与文件 I/O 离开 Tokio worker；明文/哈希/凭据均不进日志与证据 |
| 已连接客户端 | `daemon.clients.list.*`、`daemon.clients.changed`、hello clientInfo；准确的本连接身份与可见性 | `connectedClients` 需连接/断开/重连的真实状态 |
| 发现查询 | 现有 agent/workspace/project discovery 的 query/filter/order/分页增量 | `discoveryQuery` 需所有受门控查询按上游行为过滤 |
| 工具配置/策略 | mutable config tools.enabled/groups、provider paseoTools、tool policy identity/evaluation | `daemonToolsConfig`、`toolPolicyEvaluation` 仅核对并实现核心允许的部分；OOS 不执行不宣告 |
| Workspace script tunnel | `workspace.script.tunnel.open/close.request/response`、script status tunnel 信息 | 对照上游核心边界，未有完整 tunnel 生命周期则明确 unsupported，不虚报 |

CLI 合同：保留旧 `--home`、`--host`、JSON 输出与错误码；核对 v0.21.0 的 `workspace` 归档/获取、`agent` 队列/切换、`daemon` 密码/客户端命令和常用 `run/ls/logs/inspect/send/stop/archive`。仅做真实公开命令，不能自行发明旗标、命令名或成功结果。调用官方 CLI 的 help/schema 研究也必须在临时 home，禁用更新检查且不启动 daemon；实际端到端验证只用临时回环随机端口与离线 Provider。

## 5. 本轮实现、测试与路径

- 实现：`crates/paseo-relay/src/channel.rs`（仅模式/opcode/预算判定）；`src/lib.rs` 与 README 更新覆盖说明。
- 离线 Rust 回归：`crates/paseo-relay/tests/channels.rs`，验证两模式/两种 kind/协商关闭、旧新帧混合、空/UTF-8/分片边界和预估预算。
- 真实 Node Oracle：扩展 `crates/paseo-relay/tests/node_interop.{mjs,rs}`，保持历史测试，新增 v0.21.0 与 v0.18.2 独立运行；assert Node 自身 opcode、Rust 最新发送 opcode、两者接收结果与精确预算。
- 规划：`scripts/rp-3h-upstream-inventory.mjs`、`tests/fixtures/rp-3h-v021/`，独立只读公开合同盘点及 Zod 正/反例夹具，不改现有 Protocol 生成器或生产 feature 声明。
- 规划：`docs/validation/rp-3h-round1.json`，只记录版本/摘要/计数/命令/退出码，不记录握手密钥、应用明文或认证材料。
- 路径台账：[../LEDGER.md](../LEDGER.md)。

## 6. 验收、安全和进度门槛

所有 Cargo 命令使用 `CARGO_INCREMENTAL=0`，`CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat`，`-j 1`，不使用 /dev/shm，不 clean。Node Relay 仅用 stdio；其他测试均 tempfile home/cwd 与随机回环端口。不读生产凭据、不连接 6767、不调用真实模型、不写上游安装目录。

预研交付需要专属 PRD、台账、可编译 Relay 实现、离线回归与两版 Node 证据，并完成 git commit；在前置尚未合入时进度最多 45%、done=false。最终集成另需 `cargo test --locked --workspace -j 1`、`cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings`、`cargo fmt --all -- --check` 和真实 SDK/CLI 全链路差分。未测试性能与 RSS，不填写收益；有限用例 100% 通过只能描述该矩阵，不等同全部客户端功能完成。

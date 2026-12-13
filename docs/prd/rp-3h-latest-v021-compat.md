# rp-3h：v0.21.0 核心协议、Relay 与 RPC 兼容 PRD

- 状态：已完成核心基线收口（2026-12-13 用户方案 A 授权收口，交付固定 SHA）；已实测并开放 `relayProtectedSecurity`（v0.21.0 `binaryCiphertext`）、v0.21.0 Protocol Schema + v0.18.2 向下兼容、`fetch_workspace`、`workspaceArchiveList`、`archivedAgentsFilter`、`ownedSubscriptions`、`connectedClients`、`agentMessageQueue`、`nonAgentMessageQueue`、`daemonPasswordManagement`、`providerSwitching`（含 `expectedProvider` 防陈旧写与崩溃安全 redo）以及已合入的 `rp-3g`/`rp-3i` 全部能力。未完成的长尾能力（公开 `timelineRewindOperations`、完整 Claude 子 Agent 卡片/跨 turn 后台生命周期、`discoveryQuery`、`daemonToolsConfig`、`toolPolicyEvaluation`、`workspaceScriptTunnels`、`frameCodecs`、`routedNetworkTunnel`）均严格保持 `feature=false` 不虚报，剥离至后续 Wave 11 可选增强。
- 起点：`0e80a45277992d10220fcef96153de220622b5b4`，独立分支 `pi-dev/rp-3h-latest-v021-compat`。
- 新基线：`/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/{protocol,relay,client,server,cli}` v0.21.0，只读。
- 向下兼容基线：`/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/{protocol,relay,client,server}` 与外层 CLI v0.18.2，只读。

## 1. 授权与需求差异

本任务由用户明确授权将核心兼容基线提升到 v0.21.0，同时保留 v0.18.2 客户端互通。核心范围继承 [rust-paseo-core.md](rust-paseo-core.md) §2.1、§3、§4、§5；插件运行时、语音/听写、浏览器自动化继续按 §2.2 排除，不能宣告其 features。

当前工作树的总 PRD 仍以 v0.18.2 为基线，用户所引核心 §5.2 实际为 Antigravity Provider，parallel-web PRD 仅有 §1–3，没有所引 §12。本文件记录并承接用户本次明确的新要求，不修改历史验收文档、AGENTS.md 或 ROADMAP.md；后续集成时重新核对主干新版总 PRD。实现不能仅因上游提供 schema 就宣告相应功能。

前置 rp-3g 已成为集成主干祖先，第 2 轮以 merge `c707841` 接入。保留原预研的时间点记录：第 1 轮开始时尚未合入，故当时未接线 Daemon。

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
| 单 Workspace 获取 | `fetch_workspace_request` → `fetch_workspace_response`；只有 requestId/workspaceId（forceRefresh 属于 daemon status，不在此请求），不触发隐式创建 | 按 SDK 语义返回不存在/刷新/关联数据 |
| 归档查询 | `workspace.archive.list.request/response`；`fetch_agents_request` 的 archivedOnly/excludeSubagents 及发现分页过滤/排序 | `workspaceArchiveList`、`archivedAgentsFilter` 各自独立验收 |
| 消息队列 | `agent.queue.sync.*`、`agent.queue.promote.*`、`agent.queue.withdraw.*`，provider switch 可排队；队列项有稳定 ID，already_dispatching 不得撤回/重复投递 | `agentMessageQueue` 要求真实有界队列、同步更新与竞态测试 |
| Provider 切换 | `agent.provider.switch.request/response`、`provider_switch` timeline marker；切换请求含非空 messageId 与 text，设置 RPC 新增 expectedProvider 防陈旧写；队列语义与分阶段失败边界 | `providerSwitching` 只在真实离线会话转换与历史正确时开放 |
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
- `scripts/rp-3h-upstream-inventory.mjs`、`scripts/rp-3h-cli-help-oracle.mjs`、`tests/fixtures/rp-3h-v021/`：独立只读公开合同盘点、真实 CLI 帮助树与 Zod 正/反例夹具，不改现有 Protocol 生成器或生产 feature 声明。
- `scripts/rp-3h-behavior-oracle.mjs`：直接调用上游纯 helper，使用内存依赖核对归档查询/排序/结果裁剪、工具身份/拒绝继承和旧客户端 rewind epoch；只冻结语义向量，不声明 Rust 已实现这些 RPC。
- 规划：`docs/validation/rp-3h-round1.json`，只记录版本/摘要/计数/命令/退出码，不记录握手密钥、应用明文或认证材料。
- 路径台账：[../LEDGER.md](../LEDGER.md)。

## 6. 验收、安全和进度门槛

所有 Cargo 命令使用 `CARGO_INCREMENTAL=0`，`CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat`，`-j 1`，不使用 /dev/shm，不 clean。Node Relay 仅用 stdio；其他测试均 tempfile home/cwd 与随机回环端口。不读生产凭据、不连接 6767、不调用真实模型、不写上游安装目录。

预研交付需要专属 PRD、台账、可编译 Relay 实现、离线回归与两版 Node 证据，并完成 git commit；在前置尚未合入时进度最多 45%、done=false。最终集成另需 `cargo test --locked --workspace -j 1`、`cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings`、`cargo fmt --all -- --check` 和真实 SDK/CLI 全链路差分。未测试性能与 RSS，不填写收益；有限用例 100% 通过只能描述该矩阵，不等同全部客户端功能完成。

## 7. 两版完整公开入口盘点（本轮已冻结）

可重跑入口为上述三个 `scripts/rp-3h-*.mjs`，各有 `--write` / `--check`；常规复测只用 `--check`，上游变化时失败而非自动更新预期。`inventory.json` 记录整个五包 dist 的 JS 文件增删改清单及两版 manifest SHA-256，全部公开 messages/hosts schema 指纹、全部 Session 消息、SDK 方法和 CLI 字符串；函数源码指纹只是变更提示，不作为语义等价证明。`contracts.json` 冻结 38 个核心根 schema 及其依赖 DAG，`cases.json` / `oracle-results.json` 冻结 46 组真实 Zod 正反例和两版解析输出。未运行模型和 Daemon。

| 上游包 | v0.18.2 / v0.21.0 JS 文件数 | 新增 / 删除 / 内容变更 | 后续重点 |
| --- | --- | --- | --- |
| protocol | 91 / 105 | 14 / 0 / 29 | frame transport/codecs、daemon-clients、sync collection、搜索与协议增量 |
| relay | 13 / 13 | 0 / 0 / 1 | 唯一变动 secure-channel.js 的两个发送/预算条件；本轮已实现 |
| client | 33 / 38 | 5 / 0 / 13 | Sync API、连接重试/codec 协商、归档/队列/密码/连接客户端新方法 |
| server | 675 / 750 | 90 / 15 / 261 | 会话分发、密码存储/踢出、归档查询、持久 timeline/切换/队列、工具策略；清单包括上游 OOS 文件但不实现 |
| cli | 85 / 93 | 77 / 69 / 2 | bundle chunk 哈希改名不能当功能新增；真实帮助树对拍见下文 |

公开 messages/hosts schema 从 656 增至 699；Session 消息从 510 增至 535：新增 25、内容变更 128、删除 0。新增的 23 个核心待核对消息全部对应 §4 的 workspace 获取（2）、归档列表（2）、消息队列（7）、provider 切换（2）、rewind 事件（1）、密码管理（2）、客户端列表/事件（3）、script tunnel（4）；其余 `plugin.set_required.request/response` 两种明确 OOS。全部新增和 128 项变更（包括 OOS）逐项列在 `inventory.json`，每项含方向、scope、两版 schema 指纹和字段指纹。

既有核心消息的增量分组如下；这是实现检查单，不是已支持声明：

| 分组 | 发现的合同变化 |
| --- | --- |
| 握手/传输 | hello 增 hostLink/clientInfo 和新 capability；hello.rejected 的 reason/accepts 改为非空开放字符串、accepts 可缺省、可带 message，旧客户端仍需降级到旧封闭拒绝合同。frameCodecs 为字符串数组，不是 bool；`deflate-raw` 和 opcode `0x31` 的应用分片压缩位于加密上层，不能因 Relay 支持 Binary 就宣告 |
| Agent 生命周期/发现 | snapshot/list 增 waitingOn、nextTurnPending；background work 增 heartbeatCount；目录 query/workspaceId/cwd/archivedOnly/excludeSubagents、attention order、archived_at sort、history search；workspace filter 增 query/cwd，idPrefix 接受但官方不再过滤；workspace status `waiting` 对旧客户端必须映射 `running` |
| 创建/恢复/发送 | import newWorkspace；创建 receipts/descriptor 受共享 schema 增量影响；mode/model/thinking/feature/config.apply 增 expectedProvider；send 响应增 activeTurnBehavior/guidance。CLI Agent 来源默认 steer 与 wire schema 的旧 queue 注释不一致，须以客户端调用行为和 capability gate 对拍，不能只照注释实现 |
| Timeline | provider_switch marker 与上下文预算；stream 增 nextTurnPending/turnMetrics；分页增 retirements/activeSegmentStartSeq；新 rewind 事件必须按 capability 分发，不支持客户端用 `.rN` 派生 epoch 失效，且 marker 对无 `timeline_provider_switches` 客户端隐藏 |
| 工具/配置 | native `{kind:tool,name}` 与 MCP `{kind:mcp,server,tool}` 身份严格区分；policy 增 unmatched ask/deny、denyMessage；权限请求和 tool call 增 mcp 身份；mutable config tools.enabled/groups 与旧 mcp/browser 配置并存；mode 增 isUnattended |
| Git/Workspace/PTY | archive/discard 增 force，archive 响应增 removedDirectory/directoryLeftBehind；checkout PR/status、baseRefBranch/defaultBaseRef 和 workspace branch/baseBranch 等描述符变化；script status 增 tunnel；共享 agent schema 变化传递到 terminal、workspace creation 与 project 返回，需整包 codec 对拍 |
| Host 路由/状态 | host 关联与 route frame 等公开 schema/SDK 变化；daemon status forceRefresh、passwordConfigured/passwordManagedByEnv/localCredentialAuth 等字段须脱敏；routed network tunnel 先保持未宣告，不能把宿主路由字节转发等同隧道功能 |
| 排除范围 | 插件 required/scorecards、通知开放 target、usage manual/retryAt、speech/browser/chat/schedule/loop 等变更仅盘点，继续排除；既有核心 profile 的额外排除项由 inventory scope 明示 |

server_info.features 新增 15 个名字：`agentMessageQueue`、`archivedAgentsFilter`、`connectedClients`、`daemonPasswordManagement`、`daemonToolsConfig`、`discoveryQuery`、`frameCodecs`、`pluginRegistryScorecards`、`pluginRequired`、`providerSwitching`、`routedNetworkTunnel`、`timelineRewindOperations`、`toolPolicyEvaluation`、`workspaceArchiveList`、`workspaceScriptTunnels`。本轮一个也未新增宣告；两个 plugin feature 永不纳入本核心任务，frame codec/route tunnel/script tunnel 只有真实完整实现后才能开放。其余各按 §4 独立放行。

客户端新 capability 的实际 wire 名为 `evolvable_hello_rejection`、`frame_codecs`、`timeline_provider_switches`、`timeline_rewind_operations`、`workspace_waiting_status`，与 server_info 的 camelCase feature 名不同，不能混用。两版完整 CLIENT_CAPS 映射已冻结。

## 8. 核心 RPC 语义与 CLI 合同核查

`behavior-results.json` 是真实 v0.21.0 helper 的 26 组离线结果（9 归档、9 工具策略、8 旧 epoch/cursor）；依赖全部内存模拟，不访问 FS、网络和模型，不代表 Rust RPC 已完成。

- 归档：只返回项目仍存在的 archived workspace，默认隐藏 background；archivedAt 降序、workspaceId 升序打破平局；query 搜 workspace/project/branch/agent title，过滤后再判断 hasMore；按 workspaceId 可找很老的归档。Agent 排序依据 lastUserMessageAt 或 createdAt，不能用归档改写的 updatedAt；不含 internal，非 background workspace 隐藏 background agent；最多“最新一个 + 另外四个命中项”。无 query 达 limit 后不得继续读取剩余 Agent，保留有界 I/O。
- 队列：sync 使用 `{args:{agentId},subscribe,sync,page}`，不是平铺 agentId；withdraw 成功必须返回 item，失败 reason 为 not_found/already_dispatching；promote 的 activeTurnBehavior 必填且不能再是 queue，成功可返回 dispatchedIds。snapshot/update 服从 epoch/seq/prevSeq 和版本化 upserts/removals 合同。
- 切换：请求的 text/messageId 必须存在，messageId 不可空；provider/model/mode/thinking 允许的 optional/null 按 frozen schema；只有 queue 可作 activeTurnBehavior。队列成功只是 accepted + deliveryStatus=queued，不能提前修改当前 provider 或伪造切换 marker。第 6 轮进一步核对 `agent-manager.js` 的 `switchAgentProviderUnlocked` 和 `provider-switch-turn.js`：提交 marker 前启动失败须放弃 intent/关闭未注册目标；marker 已提交后首 turn 失败仍停留目标 provider，不能一律回滚；queued switch 遇到已在目标 provider 时应用设置后发送普通 prompt，拒绝启动则保留并 hold 队列。后续实现须据此分阶段恢复并做故障注入。
- 密码：wire 的 password=null 表示删除，缺省不是删除；server helper 验证非空且 UTF-8 不超过 72 字节，官方 UI 的最短 8 字符是 UI 限制，不能冒充 server 限制。环境托管先拒绝；非 localCredential 且已有密码时必须验证 currentPassword；串行 mutation、版本变化检查、先持久化成功后发布、失败不替换状态。设置/修改后保留请求会话和 localCredential 等受信会话，撤销其他远程会话/待准入连接，响应是被断开的会话数；删除时不踢会话。Rust 需用有界异步/阻塞池执行昂贵 bcrypt 与磁盘操作，凭据不可进入日志。
- 工具：本地工具名绝不匹配同名 MCP；MCP 必须 server/tool 均相等，允许项先于 unmatched deny；空白拒绝文案用非空默认值；子 Agent 继承父的无人批准拒绝策略但不继承父允许项。OOS tools 不因此被启动。

`cli-help.json` 由真实两版 CLI 在临时显式 `--home` 下递归执行 **各 65 项核心命令的 --help**，无操作 action。核心命令层级无新增/删除，9 项帮助内容变更：`agent run`、`agent send`、`daemon`、`daemon set-password`、`run`、`send`、`workspace`、`workspace archive`、`workspace create`。

| 命令 | v0.21.0 变化及接线要求 |
| --- | --- |
| daemon set-password | 新 `--remove`；旧版仅本地保存 hash，新版优先有 feature 的在线 setDaemonPassword；远程旧 daemon 明确要求更新，不能写本机配置假装远程成功 |
| workspace archive | 新 `--force`；默认保留有未提交修改的 worktree，响应的 retained path/reason 与 removedDirectory 必须真实 |
| send / agent send | Agent 来源默认 steer（Provider 不支持则等 turn 结束），人的默认仍 interrupt；queue/steer/interrupt 需与旧客户端 capability 语义共存 |
| run / agent run / workspace create | bare branch base 优先 remote；显式 refs/heads/name 才选 local commits，不能只改变帮助文案 |

官方 CLI 并没有新 queue/promote/switch 专用子命令，本任务不能发明命令；这些能力通过 SDK/RPC 验收。全包静态 CLI 字符串新增 require/unrequire 属于插件 OOS，不改变核心 CLI 合同。新增参数 actor/delivery-key/offline 等也仅列入静态盘点，不据此扩张核心范围。

## 9. 预研整包回归发现的历史测试合同差异

只读检查发现 `crates/paseo-daemon/tests/relay_bridge_e2ee.rs` 的 tampered-record 场景硬编码 protected 文本一定是 `WireFrame::Text` 并先 Base64 解码。§3 的 v0.21.0 发送合同已改为 binary，因此该测试会在产生篡改帧前 panic；这不是 Daemon RPC 接线变更。本轮仅修正这一个 Relay 桥接回归夹具，断言新 Binary opcode 后直接翻转末字节，继续验证真实 loopback WebSocket 的鉴权失败隔离、其他会话 RPC 和控制心跳不受影响；Daemon 实现/feature 与 Protocol/CLI 实现均不改。其余历史证据保持原样。

## 10. 第 2 轮实现合同（先于实现）

协议生成器升级到 v0.21.0 的同一核心 profile，所有新增核心 Session 标签均生成严格类型与真实 Zod fixtures；保留独立 v0.18.2 golden 文件验证历史输入，输出中缺省/新增字段的兼容差异以真实两版 Zod 为准，不将支持解析等同于已实现 RPC。生成源码不手工改写。协议常量更新为新主基线，同时公开最低兼容版本。旧 golden 不覆盖或修改，新的独立兼容测试只要求历史有效核心输入仍可解析；少数上游收紧的输入需明确记录，不通过放宽 schema 掩盖。

第一可编译阶段实现目录 RPC：fetch_workspace 对缺失或已归档工作区返回 workspace=null；归档列表按 §8 的真实 helper 语义聚合、过滤、排序与裁剪，返回严格 v0.21.0 响应；Agent 列表落实 archivedOnly、excludeSubagents、workspaceId/cwd/query 与 archived_at 排序，过滤在分页之前执行。归档与恢复仍复用持久索引，不隐式启动 Provider 或读取生产目录。workspaceArchiveList / archivedAgentsFilter 在新增真实 SDK 测试通过后分别宣告；discoveryQuery 必须全部相关查询实现后单独放行。

后续阶段继续遵守 §4/§8：队列、切换、rewind、密码、客户端追踪与配置策略各需完整生命周期和反例验收，不因 schema 生成新增 true。script tunnel、frame codec、routed tunnel 尚未实现时保留显式 unsupported / feature=false。测试入口与证据使用本任务独立文件，避免改动无关历史结果。

## 12. 第 5 轮队列端到端与订阅所有权合同（实现前）

队列变更广播改为每 Agent 独立有界通道：一个 Agent 的大量入队不能使另一个 Agent 的观察者丢失连续序列。真实 SDK 的发送还独立检查 `nonAgentMessageQueue`，不能把它误当 `agentMessageQueue`；验证阶段用严格公开 wire 验收未开放的能力，已有 SDK 流程不绕过 feature gate，只有真实通过后分别开放。订阅建立先接收变更再取快照，跳过快照已包含的事件，保持 ACK/连续 seq/释放栅栏。

通用 `ownedSubscriptions` 必须逐个接通当前已实现的核心订阅族（timeline、creation、terminal/terminal collection、diff、checkout events、clients、queue）：现代连接按服务端 ID 支持同族多个独立订阅和单独释放，旧连接保留上游 family/slot 替换语义；跨连接释放不影响所有者，未知/重复释放幂等，释放 ACK 后不得再发送该 ID 的更新，断开取消全部任务。现代连接拒绝客户端指定订阅 ID。连接握手记录协商结果；不以某两个订阅可用代替全部已实现订阅的语义。完成严格单测及真实官方 SDK 多订阅/释放/重连后才开放 `ownedSubscriptions`，再补跑 queue/connectedClients 官方 SDK 观察放行门禁。未实现的同步/配置/工具族继续明确 unsupported，不宣告其独立 feature。

## 13. 第 6 轮阶段验收与密码状态合同（密码实现前）

通用订阅阶段覆盖 §12 的全部已实现核心订阅族。`scripts/rp-3h-owned-e2e.mjs` 用未修改的 v0.21.0/v0.18.2 SDK 分别连接真实 Node/Rust，验证 timeline、diff、终端目录及 binary terminal 的多订阅、独立释放；v0.21.0 另验客户端观察、创建观察、队列 SDK collection 及断线后新订阅 ID 恢复。两端结果相等。checkout events 的多订阅、跨连接释放隔离、缺省/显式 legacy 回退由真实 WebSocket 集成测试覆盖。依据这些独立门禁开放 `ownedSubscriptions`、`connectedClients`、`agentMessageQueue` 和 SDK 实际发送队列所需的 `nonAgentMessageQueue`。证据见 `docs/validation/rp-3h-owned-e2e.json`。这些门禁不涵盖尚未完成的 provider switch、rewind 或密码管理，不开放相应 feature。

密码阶段先完成可复用的状态核心：对照 `auth/daemon-password-store.js` 实现串行有界修改、UTF-8 1..72 字节限制、currentPassword 检查、环境托管拒绝、清除空状态幂等及单调版本；verify 捕获版本，旧密码校验不得在换密后成功。bcrypt 与配置文件读改写均在 blocking pool 内，有界执行，任务取消仍持有修改/计算容量直至实际操作结束。配置更新在同一配置锁内读改写并原子私有落盘，保留未知字段；落盘失败不发布新状态，错误文本固定脱敏。可复用此状态于共享 local/relay admission，保留显式 localCredential-only 模式的既有安全边界。单独完成状态核心不代表 RPC/会话撤销已实现。

密码 RPC 放行还需将同一状态接入运行中的 admission、session authMethod 和有界撤销注册：保留请求 session 和 localCredential，撤销其他远程 session 与等待中的旧版本准入，清除时不撤销；准确返回被撤销的逻辑 session 数。还需新旧 SDK/官方 CLI 热更新、重启持久化和换密/握手竞态差分；全部通过前不宣告 `daemonPasswordManagement`。状态阶段的只读真实 helper 对拍入口为 `scripts/rp-3h-password-oracle.mjs`（`--write`/`--check`），23 组语义结果及 3 组换密/删密验证竞态存于 `tests/fixtures/rp-3h-v021/password-oracle.json`，不含密码或哈希。Rust 另测取消后的容量/提交、排队上限、版本失效和单 worker 心跳；`crates/paseo-storage/tests/config_transactions.rs` 验证同一配置锁下的并发读改写与失败保留原文。

## 14. 第 7 轮密码状态门禁与集成（接线前）

上轮未提交的密码核心已通过完整 workspace tests（92 个测试/文档测试汇总全部通过）、workspace all-targets 严格 Clippy（退出成功，Cargo 另报告既有 providers manifest unused dependency 提示）及 fmt；第 7 轮再次执行真实 Node 状态 helper 的 23 项语义与 3 项版本竞态 `--check`，结果一致。状态、存储事务及共享 admission 先单独提交；这些结果仍不代表已具备会话撤销。随后合入最新集成主干的 Provider catalog RPC 与快照生命周期，保留本任务有界密码预算和订阅语义。

密码接线必须在准入验证前捕获版本，并在注册为活跃会话时再次验证，确保换密与延迟移交不会放进旧会话。撤销以 connectedClients 的逻辑 session 为计数单位，同时关闭该 session 所有 local/relay sockets，删除重连宽限记录；请求 session 的全部 sockets 和 localCredential session 保留。会话撤销与状态发布之间不得留下可以执行 RPC 的旧准入窗口；密码请求一经受理，即使请求者断线仍要完成撤销。显式 localCredential-only 模式保持原安全边界，未接通热更新时不宣告密码 feature。环境托管状态只发布布尔值，禁止传播原值或哈希。密码配置改变后，保留会话通过 `status.server_info` 事件获得新布尔状态；该事件复用现有连接级订阅所有权与释放栅栏，不为只订阅状态的客户端启动 Git 观察。显式 nodeCompatible 模式启动时按 Node `resolveAuthConfig` 的优先级读取非空 `PASEO_PASSWORD`（ECMAScript trim），在 blocking pool 生成内存 hash 并标记 managedByEnv；不得把环境密码或其 hash 落盘。严格 localCredential 模式不受此环境变量改变，避免隐式扩大访问边界。

真实 v0.21 `session-admission-auth.js` 还新增 `allowLocalCredential`：NodeCompatible 模式的 Relay hello 即使尚无密码也须拒绝 localCredential（仅直接 loopback/IPC 可用）。既有 v0.18 对照夹具将三种传输的此分支视为完全一致，本阶段修正为最新规则，同时保留两版客户端通过 Relay 的 password / 无密码准入兼容。独立显式 localCredential-only 模式仍维持其原有安全边界，且不开放密码管理；不能把 Relay 的 Noise 信任误当本地凭据来源。

## 15. 第 8 轮密码能力放行与后续范围（实现前）

已核对第 7 轮遗留结果：密码接线的 112 项 Daemon 单测、2 项 Relay 集成、3 项密码 RPC 集成全部通过；独立 Node/Rust wire 对拍结果相等，覆盖逻辑 session 计数 `[2,1,0]`、请求者全部 sockets / localCredential 保留、待 hello socket 撤销、错误 currentPassword、配置热状态订阅及释放、重启持久化与清除不踢会话。密码能力仅在 dispatcher 绑定了持久状态、且该状态与准入/撤销注册共享时开放；显式 localCredential-only 或仅内存状态不开放。真实 SDK/CLI 最后门禁必须直接读取 feature 并调用正常 SDK，禁止绕过 gate。放行前补验 v0.21 SDK set/remove、v0.18 SDK 密码连接和状态、官方 v0.21 CLI 在线 `set-password --remove`，并保留不含凭据的阶段证据与完整 workspace/Clippy/fmt 结果。

后续只读实跑发现一个上游公开入口差异：v0.21 CLI `daemon set-password` 内部虽有远程 endpoint 分支，命令注册仍带 local-operation gate，直接 `--host` 实际返回 `LOCAL_OPERATION`。因此本阶段按发布版真实合同用临时 `--home` 与活跃 discovery 验证在线 remove；不修改上游或绕过它的入口限制，不宣称官方 CLI 已支持远程此命令。SDK 的远程 set/remove 另行验收。

后续 Provider 切换及 rewind 继续遵循 §8 的两阶段提交合同；每阶段单独提交和测试，不因密码放行提前宣告其他 features。尚未实现的脚本隧道和 OOS 工具保持 unsupported。性能/RSS 必须经三个串行隔离样本实测后报告，不能使用测试耗时代替业务请求延迟。

## 16. Rust CLI 密码命令合同（实现前）

补齐发布版核心入口 `daemon set-password [--remove]`，按实测的 local-only 注册语义拒绝显式 `--host`，只选择用户给出的隔离 `--home`。设置/修改从 TTY 无回显读取并二次确认（UTF-8 1..72 字节）；不增加明文 argv、文件或 JSON 输入旗标，非 TTY 固定错误，取消和任何返回均恢复终端状态。`--remove` 无需交互。在线时优先当前 home 的 localCredential，feature 为 true 则调用正常密码 RPC，带上必要的当前连接密码，仅输出布尔状态、断开数和配置路径。在线 RPC 拒绝不得静默转为本地保存；旧 daemon 不支持该 feature 或无运行实例时仅修改本地配置，走共享私有原子事务和异步 bcrypt，不宣称已在线生效。保留显式准入 mode、不隐式开启 nodeCompatible；离线结果在 strict 模式下明确说明该模式不使用密码。TTY 验证需覆盖正常确认、取消、过长/UTF-8、恢复 echo 及输出不含输入；集成验证覆盖 live remove、offline set/remove、配置保留和拒绝后不写盘。

## 17. Provider 设置防陈旧写（实现前）

现有 mode/model/thinking setter 必须在持有同一 Agent 生命周期锁并读取最新持久记录后，检查 v0.21 的 `expectedProvider`。不匹配时按官方 `AgentConfigSession` 返回该 setter 的 `accepted=false` 响应，不写配置、不更改 updatedAt；匹配或省略时保留旧客户端合同。检查先于 mode/model/thinking 值的 provider 语义校验，防止陈旧页面的值用于新 provider。`agent.config.apply` 和 options 尚未完整支持时继续 unsupported，不因本小阶段开放 `providerSwitching`。测试覆盖三个 setter 的陈旧拒绝、匹配成功、旧版省略行为与重启后的配置不变。

## 18. 三轮串行实测合同（实现前）

`scripts/rp-3h-perf.mjs` 在每一轮依次启动真实 Node v0.21 / Rust Daemon（共 6 个隔离 home 与随机回环端口），全程使用离线 provider。两版官方 SDK 各执行 100 个串行 `getDaemonStatus(includeProviders=false)` 请求，另跑相同的 workspace / Agent 创建、离线单 turn 完成、官方 CLI status。记录启动、资源/turn/CLI 路径总耗时、两版 SDK 的本地状态 RPC P50/P95/P99 和采样 daemon 进程 RSS 峰值。RSS 不含 provider 与测试驱动进程，两端口径一致；不将离线 stub turn 的耗时声称为真实模型速度，不将小样本状态 RPC P99 外推到全部业务。每个样本带 SDK、基线版本、源码 revision、采样数与限制；只从三轮中位数计算本矩阵提速/内存比例，后续 provider 生命周期变更后应重跑最终样本。

## 19. 第 9 轮回归收尾与切换队列边界（实现前）

第 8 轮遗留 workspace 日志中业务与集成测试全部通过，最终 CLI 文档检查失败于旧 Cargo 依赖快照缺少直接 `paseo-storage`；当前已提交的 CLI manifest 包含该依赖，须按当前树重新跑完整门禁后再报告通过。严格 Clippy 的嵌套 if 已修正，另补离线 `--remove` 对空/陈旧 password 键的真实删除（运行中 store 的无密码 no-op 不适用于离线配置清理）；保留 mode 和其他字段并验证私有原子写。

Provider 切换先落实持久队列的调度边界：`providerSwitch` 必须以严格 `QueuedProviderSwitch` 保存和同步，省略与 nullable 设置保留，不可丢失后当普通 prompt 发出。一次 batch 只取第一个兼容分组；切换单独投递，前缀仍发给源 Provider，后缀留给目标 Provider；显式 sessionMode 变化切断分组，后续省略 mode 沿用分组，不同来源的 slash command 依官方 `travelsAlone` 区分（人类命令单独，Agent 文本可合并）。通过真实上游 delivery + memory store 驱动冻结包含切换、模式、slash path、多次切换和 held/promote/retry 的向量，Rust 同一操作序列逐项对拍，并测重启/旧队列兼容和落盘失败。

切换生命周期尚未接通时不得接受公开 switch RPC 或开放 `providerSwitching`；若内部队列已有切换记录，必须保留并 hold，禁止发送到当前 Provider 作为普通文字。现有 `sessionMode` 发送仍保持 unsupported，直至真实 Provider 设置执行完成。队列基础阶段不能冒充完整切换功能；后续仍需目标 session 预启动、切换 intent/marker 原子恢复、首 turn 失败边界和旧客户端 marker 过滤等独立验收。

## 20. 第 9 轮切换 Timeline 分段合同（实现前）

只读核对 v0.21 `TimelineProjection.appendProjected/resetProviderSegment`：`provider_switch` marker 开启新分段并清除 tool_call 的旧 identity 映射，避免新 Provider 复用 callId 时覆盖历史；plugin stable identity 按上游保留（仅历史投影合同，不新增插件能力）。同一个 Provider 内继续遵守既有同 turn 生命周期合并。历史每行已有 provider 时保留来源，不可全部改标为 Agent 当前 provider；缺省行沿用既有 fallback。marker 作为普通可分页行，前后 assistant/reasoning 不跨 marker 合并。先用真实 v0.21 投影 helper 冻结多次切换、相同 callId/turnId、工具生命周期、混合来源与全部 tail/before/after 页结果，再接入 Rust 投影。此阶段仍不开放 `providerSwitching` 或 `timelineRewindOperations`，不宣称已有 marker 生命周期或 retirement；旧客户端 marker 可见性在公开切换 RPC 接通前另验。第 10 轮完整 workspace 暴露旧集成用例 `projected_provider_comes_from_agent_while_canonical_retains_source_provenance` 仍要求丢弃历史 provider；该断言与本节已对拍的新合同冲突，须改为 projected/canonical 均保留来源、仅缺省行使用当前 Agent fallback，不修改无关历史验证文档。

## 21. 第 10 轮 Provider 切换生命周期与预启动（实现前）

`scripts/rp-3h-switch-lifecycle-oracle.mjs` 使用未修改的 v0.21 SDK、真实隔离 Node daemon 和内存 fake providers，冻结 6 项结果于 `tests/fixtures/rp-3h-v021/switch-lifecycle-oracle.json`：idle 切换保留历史来源；已有 prompt 的同 Provider 切换拒绝；目标 create 失败时源 Provider/历史完全保留；marker 提交后首 turn 失败返回目标 Agent 并保持目标 Provider/error 状态；运行中 queue 不立即切换且可撤回；interrupt promote 只投递切换分组。断点为 fake provider 的 beforeCreateSession/onStartTurn，不启动真实模型。

真实切换前必须将原生 codec 的握手/会话创建从发送 prompt 拆开：准备阶段只启动目标进程、收集 Ready 前已有的 persistence handle 并等待 Ready（Claude 的 native identity 可能在 Ready/首 prompt 后才出现，允许为空，不虚构或提前覆盖源 handle），不持有当前 Agent 的 run token、不覆盖源 persistence、不写 prompt/marker；失败与取消必须回收进程。普通 send 仍先提交持久 user receipt 再准备/发送，保持现有防重投合同，预启动 refactor 不能提前开放 providerSwitching。第一阶段覆盖 Claude/Codex 的只准备不发 prompt、握手失败/关闭回收、取消回收，以及普通运行已有 12 项集成回归。Pi 目前单 turn 启动不具备同样的准备边界，公开切换仍保持关闭，后续须接通持久 Pi RPC 与独立目标 session 文件。

完整切换还须以 timeline 单 writer 所拥有的持久 intent 划分 preparing/committed；preparing 重启放弃，committed 重启按 target config/persistence 修复 registry，保持同一个 Agent 与历史、不重复 marker/首 prompt。持久 intent、切换 handoff、旧客户端 marker 可见性及首 turn 失败等未接通前不开放 feature。独立 `scripts/rp-3h-switch-intent-oracle.mjs` 直接驱动真实 `AgentTimeline` 与内存 backend，冻结 preparing/commit/complete/abandon、错误 intent ID、事件发布失败、模拟 backend 提交失败与切换/rewind 互斥的操作序列；结果保存为 `tests/fixtures/rp-3h-v021/switch-intent-oracle.json`。这些是上游状态语义向量，不是 Node 磁盘恢复或 Rust 切换完成的证明。本阶段的只准备测试和 Node 生命周期结果只证明各自边界，不宣称 Rust 已通过全部公开 switch RPC。

## 22. 第 10 轮预启动阶段验收

按 §20/§21 修正历史来源集成断言后，`cargo test --locked --workspace -j 1`（`CARGO_INCREMENTAL=0`、任务专用 target、`RUST_TEST_THREADS=1`）全部通过：97 个测试/文档测试汇总、641 项、0 ignored。新增 4 项原生目标准备测试验证只握手不投递/不写 receipt、不改源记录、Claude 迟到 identity、握手失败及取消后回收进程组、运行中源会话与 persistence 不受目标准备影响。12 项既有 Provider 集成与 14 项 Timeline 集成也通过。严格 `cargo clippy --locked --workspace --all-targets -j 1 -- -D warnings` 和 fmt 退出 0；Cargo 单独保留上游集成已有 `paseo-providers` manifest 的 unused `paseo-storage` 提示，不把这条提示说成已清理。

已重建当前 Daemon/CLI 并重新执行两版真实 SDK 对 Node/Rust 的目录（含官方 v0.21 CLI）、队列、通用订阅（含重连/独立释放）、连接客户端、密码 wire 以及密码 `--sdk`（含两版 SDK 和官方 v0.21 CLI 在线 remove）差分，均通过。独立 Oracle 包含协议盘点、两版各 65 项 CLI help、目录/search、queue、switch grouping、switch Timeline、设置 guard、密码状态/竞态、准入、真实 SDK switch 生命周期与 17 项 intent 语义。脱敏汇总和各次日志摘要见 `docs/validation/rp-3h-round10.json`；结果只证明本节阶段，不宣称 Rust 的公开 provider switch/rewind 已实现。没有在本轮重新采样性能；`rp-3h-perf-stage.json` 对应旧 revision `70df8ba`，不能用于证明当前 revision 的性能。

## 23. 第 11 轮切换持久事务与启动修复（实现前）

沿用 §21 的单 writer 所有权，新增每 Agent 私有、有界的 Timeline control 文件，保存 preparing / marker_committed intent、activeSegmentStartSeq 和未完成的 marker redo。begin 不消耗 seq；commit 先以同目录原子替换写入包含完整 marker 行及文件偏移的 redo，再确保 JSONL 行持久化，之后才更新 writer head、投影分段及广播。持久 redo 是提交点；提交点之前失败保留 preparing 且不发布，提交点之后 I/O 失败属于已提交待恢复，后续命令/重启必须先重放，不能作为未提交回滚。redo 校验已有行的 seq、偏移与完整内容，重放幂等、修复未换行尾部，拒绝覆盖不相符的完整历史。成功后保留 redo 直至 intent complete，避免两个文件之间的崩溃窗口；complete 只清 intent/redo，保留分段边界。该 Rust 文件事务方案不冒称与 Node 的数据库文件格式相同。

control 读改写与普通 append/tail 共用 Agent keyed lock 与稳定 sidecar 文件锁（保护独立 store 实例），阻塞工作全部在 blocking pool；接受后的 writer 命令不随调用者断线取消。切换 preparing/committed 期间禁止通过 writer 启动另一个普通 run；旧 run token 输出仍服从 generation fence。rewind 仅补持久预约与互斥/segment-boundary 基础，不实现或宣告 retirement 功能。对现有 17 项真实 Node intent 序列逐项对拍，另测提交点前后磁盘故障、部分 marker、重复恢复、取消响应与文件权限。

Daemon 开放服务及创建内存 Agent snapshot 之前逐 Agent 修复：preparing 只 abandon，源配置/历史不变；marker_committed 按 intent 的目标 provider/config/persistence 修复记录，去重保存来源 persistence，清除过时 controls/runtimeInfo/sessionMetrics，状态 closed，然后 complete。配置写失败必须保留 intent 并使启动失败，不能对外暴露源 provider 配目标 marker 的混合状态；修复不启动 Provider、不补发首 prompt、不消费模型额度。对照发现 Rust 原生运行时 resume 格式为 `{provider,native_id,cwd}`，而 Node intent 使用 provider/id 等 persistence handle；启动修复必须归一化为原生运行时格式并校验 cwd，不能原样保存后让下一次启动失败，旧 importedHandleId 也须清除，避免目标缺省 handle 时误用源身份。Pi 的独立 session 文件仍随其后续预启动阶段接通，本阶段验收的目标恢复为 Claude/Codex。公开 provider switch、Pi 预启动、handoff、首 turn、旧客户端 marker 和完整 rewind 仍待后续门禁，本阶段不新增 feature 宣告。

## 24. 第 12 轮 Pi 目标准备与会话文件隔离（实现前）

第 11 轮提交 `8f95540` 的完整 workspace 日志已收尾：98 个测试汇总全部通过，严格 Clippy/fmt 通过，当前二进制目录、队列、通用订阅、连接客户端及密码新旧 SDK/CLI 差分通过。本轮先将这些已完成的结果写入独立阶段证据，不重写历史验证文档。

Pi 目标必须使用已有的持久 RPC actor `PiSession::open` 完成 `get_state` 握手，只准备不投递；源 Agent 的配置、运行 token、history 与 session 文件保持原样。每次 fresh switch 分配本 home 下 `provider-sessions/<agent>-<uuid>.jsonl` 独立路径，不能复用旧 `<agent>.jsonl`，也不能在准备失败后回落到源路径。普通 Pi turn 沿用历史缺省文件；已有明确 Pi resume 时严格使用已持久化目标文件。准备得到真实 session identity 与显式文件路径后才能形成目标 persistence；未知 identity、错误 handle/provider/cwd/path 均按准备失败处理并回收进程。只持久化 provider/session ID/cwd/session 文件路径，不持久化 launch 环境或凭据。

普通 Pi turn 也改为先完成无 prompt 的 RPC 准备，在其已持久 user receipt 的 run token 下记录目标 resume，再发送 prompt、消费该 actor 的独立 turn stream，结束/取消时关闭并回收整个 process group；保持既有单 turn Daemon 的进程预算和队列行为。Pi switch 的 committed 启动修复必须规范化该 persistence，并使 snapshot 与下一次普通 send 都使用同一目标文件；缺失、错 cwd、非本 home/非直接 session 文件的 handle 必须保留 intent 并拒绝服务，不能静默换成源会话。文件隔离与路径检验不是开放 import 任意本机文件的接口。

验收覆盖 fresh 准备不投递/不改源文件、反复切入 Pi 的文件分离、准备失败/取消/丢弃后进程组回收、活跃源会话独立性、首 turn 失败后保留目标 resume、重启恢复与后续 turn 实际读取目标文件。公开 switch RPC、handoff 和 rewind 仍按各自完整生命周期门禁开放，不能由本阶段预启动通过就宣告 `providerSwitching`。

## 25. 第 12 轮切换 handoff 文本边界（实现前）

对照 v0.21 `provider-switch/handoff-context.js` 与 `activity-curator.js`，在公开切换接线前补齐独立、可差分的纯 Rust handoff 构造器。输入为已经完成投影的核心历史行，最多取尾部 80 行，默认总 UTF-16 预算 100000；只纳入 user/assistant/tool/provider_switch，排除 reasoning/error/todo 等类型，保留核心工具的显示摘要，外部工具未知 input 不得复制进上下文。标题/cwd trim 后各最多 1000 UTF-16 单元，最近消息优先保留；超出行窗或字符预算时分别写入 tail_window_limit / char_budget，空历史不制造附件，只有被截断的历史仍生成 omitted 附件。历史附件必须作为首个独立 chat_history block，与首条目标 prompt 分开；摘要计数用于 marker，不能把原始历史重复写入 timeline user receipt。

独立 Node Oracle 直接调用发布版 helper，冻结空/过滤后空/多次切换/不同工具摘要/MCP 隐藏输入/80行边界/多种预算/超长单消息/元数据和 UTF-16 计数；Rust 对同一矩阵逐项验证 attachment 和 summary。此步骤是公开切换的内部依赖，尚未接通首 turn 时仍不放行 providerSwitching。核心边界内不新增工具执行、插件、语音或浏览器能力。

## 26. 第 13 轮 handoff 验收与内部首 turn 接线（实现前）

在 §25 的 45 项矩阵上增加核心工具目录全部显示标签、通知兼容元数据、空白/缺省输入、多个命名空间和 UTF-16 摘要截断。与 Node 一致的 UTF-16 计数保持独立于 UTF-8 字节；Rust 文本始终保持合法 Unicode，若上游 metadata/message 的 `.slice()` 恰好产生孤立代理单元，则替换为 U+FFFD，明确该合法字符串边界差异，不以此宣称任意 JS 字符串字节级等价。工具摘要的上游 `dropTrailingHighSurrogate` 必须复现（不能额外制造替换字符）。历史排除范围只保留未知工具名称，不新增这些工具的执行或 feature。

首 turn 阶段先接通内部、受每 Agent 生命周期锁保护的切换操作，不开放公共 RPC/feature，直至队列和旧客户端合同完整通过。目标准备与 handoff 构造完成前不修改源 Agent；marker 提交后复用单 writer 的配置修复逻辑，更新内存 provider，再为首条真实用户文本写 receipt（不把合并 handoff 当用户文本保存）。目标准备得到的同一进程必须承接首 turn，不能重启另一个目标会话；prompt 为独立 chat_history block 加原始文本在原生 codec 的文本边界渲染。准备/提交前失败回收目标并保留源；提交后失败保留目标配置/marker，不能回滚源。marker redo 已提交但 JSONL 尚待修复也必须按已提交处理，不误作 preparing abandon。测试用私有 home 下的离线 process peer 注入准备失败、首 turn 失败并验证实际 prompt、持久记录、receipt、身份和进程回收。尚未接入的公开队列、同 provider 空分段重试和旧客户端 marker/游标继续明确列为剩余事项。

先前未运行过普通 turn 的 Agent 也可能直接切换，因此原生 codec 准备函数本身负责建立隔离 provider-home，不能依赖普通 send 路径的初始化副作用。

已通过首 turn 故障向量确认目标 turn_failed 应以 error 状态持久化；普通 turn 的同一 writer 终结路径同步修正为 error（使用固定脱敏 lastError），不能成功/失败均写 idle。后续新 receipt 清除旧错误，cancel 仍为 idle。

完整 workspace 首次实跑发现第12轮 Pi 持久化校验与三个旧离线 peer 不一致：CLI 生命周期内联 peer、CLI structured peer、Daemon cli_rpcs env probe 仅伪造 get_state sessionId、未建立 `--session` 文件。按 §24 的真实身份合同修正这些测试夹具：在显式 session 路径读取/写入与 get_state 相同的 session header，记录真实 cwd；不放松运行时路径/身份校验，不修改生产 Pi 或历史验证结果。随后按最新提交重跑完整门禁。

## 27. 第 14 轮队列切换与空分段恢复（实现前）

第13轮失败日志仅证明旧快照的 workspace/Clippy 尚未通过；先在 `15b88d2` 重跑 CLI 生命周期，再按本轮最终树跑 workspace、严格 Clippy/fmt。任何尚未收尾的日志不写作通过。

持久队列 claim 的 switch 分组必须且只能有一项，接通 §26 的内部首 turn 操作；前缀仍在源 Provider，切换 marker/首 receipt 后后缀在目标 Provider。拒绝准备/提交前失败时保留切换项并 hold 整个剩余队列；已有 receipt 的项按防重投合同移出，失败不能把 switch 原文送进源会话。恢复先修复 durable intent，再判断 provider。若队列目标已是当前 Provider，按发布版 `runQueuedProviderSwitch` 先尝试空分段恢复；若该分段已经有 user receipt，则只应用非空的 model/mode/thinking 设置后当普通 prompt 投递，不增加 marker、不再次附 handoff。providerOptions 非空仍明确 unsupported，不虚报配置能力。

同 Provider 的直接重试仅允许 committed marker 之后从未接纳过 user receipt 的空分段。由 Timeline 单 writer 检查当前分段与真实持久历史，不能仅因内存尾窗未见 user 就放行；非空分段直接切换仍拒绝。恢复复用已提交目标 persistence，重新准备相同原生会话，不新增 marker/previousSessions/目标 Pi 文件；handoff 只取 marker 以前的历史，使用原 marker 的 fromProvider。配置修复后的重试参数不能覆盖已经提交的目标配置。真实离线 process peer 覆盖重启后的空分段首 turn、已接受 prompt 后拒绝、队列重复目标 fallback、多个切换分组/前后缀、失败 hold 与撤回；独立 Node Oracle 对空分段和重复目标 fallback 的相同边界逐项冻结。本阶段继续关闭公开 switch RPC/feature，待旧客户端 marker/游标和公开 SDK 差分通过后统一放行。

本轮阶段结果：当前 CLI lifecycle 3 项通过；新增及既有内部 switch 测试共 12 项全部通过，Daemon lib/tests 严格 Clippy 通过。包括真实三个进程适配器的队列分段、拒绝 hold/withdraw、same-target 配置 fallback、Codex/Pi 重启空分段复用，以及 marker/receipt 被 520 行历史淘汰后的拒绝。独立 Node retry Oracle 已通过两项发布版 Daemon/SDK 实跑：空分段不改已提交配置、不重写 marker，重复目标队列应用设置并使用普通 prompt。队列自然完成后检查最终状态；未将 promote 返回时的异步 `dispatchedIds` 当作已投递证据。该结果不替代完整 workspace 或公开 SDK 门禁。可复现本轮串行门禁入口为 `scripts/rp-3h-round14-verify.py`，脱敏状态写 `/tmp/rp-3h-round14-status.json`，完成后归档到本轮独立证据。

为下一阶段公开接线冻结发布版 `Session.handleFetchAgentTimelineRequest/forwardAgentStream` 的无网络向量：分页完成后才按 `timeline_provider_switches` 隐藏 marker，保留未过滤页的 start/end cursor、window、hasOlder/hasNewer 和 activeSegmentStartSeq；无 marker 能力的 marker-only 页可以是空 entries 但必须有推进游标。rewind capability 独立决定 retirements 字段与 `.rN` epoch，不得把两种 capability 合并。live marker 隐藏不重编号下一事件。该 Oracle 只证明上游 handler，当前 Rust 尚未接通此能力门控，不据此开放 feature。

## 28. 第 15 轮公开切换与旧客户端门控（实现前）

上轮 workspace 在 43 组/359 项通过后失败于 `provider_dispatch::failed_startup_is_idle_and_its_uncertain_durable_admission_never_reexecutes`：该用例仍等 idle，与 §26 已实现的失败持久化 error 冲突。本轮改为等待并断言 error 与固定脱敏 lastError，保留防重复投递和后续新消息可运行的原验证。没有把该失败日志宣称为完整通过。

公开 `agent.provider.switch.request` 在每 Agent 生命周期锁下复用 §26–27 的事务与队列。idle 直接准备、提交、接纳首 turn；running 或已有排队消息时进入相同持久队列，显式 queue 始终返回 queued，不提前更换 provider。messageId 的 timeline/queue receipt 在任何副作用前检查，同 ID 不同输入拒绝，同输入重试不重复 marker/turn；首次准备失败保留源且响应不含伪造目标，提交后首 turn 失败响应包含真实目标 Agent。mode/model/thinking 与 providerOptions 沿核心运行时边界校验，不支持的非空 options/attachments 明确拒绝；inline images 复用隔离附件与首 turn 投递。公开 SDK 的直接/排队/撤回/promote/失败边界、真实离线三种进程和新旧客户端分页/订阅全部通过后才开放 providerSwitching。

原生首 turn 还必须区分“写进命令队列”和“目标实际接受”。Codec 增加仅运行时可见的 TurnStarted action：Codex 以成功 turn/start 响应、Claude 以实际 message_start/assistant 为准，单值 watch 回报给 SessionHandle，不增加公开 provider events、不缓存输出、不改普通流顺序。switch 的 send_prepared 在有界 startup_timeout 内等待该确认；失败/超时回收目标进程并持久化 error，保留已提交目标与 user receipt。PiTurn 另暴露既有 prompt RPC 的独立 ack receiver（普通持久 API 仍可提前拿到 PiTurn），Daemon 的事务路径显式等待该 receiver。Codec 单值 watch 同时保留最新真实 persistence，以保存 Claude 在 Ready 后、首 turn 被拒绝前返回的迟到身份；不吞掉流事件。确认等待期间的 events 通道仍有界；关闭/进程失败必须唤醒等待者，不能永久持有 Agent 锁。路径补充 `crates/paseo-providers/src/{contract,runtime,session,claude,codex}.rs` 与对应离线进程测试。

连接握手单独记录 `timeline_provider_switches`，与 subscription ownership、rewind capability 相互独立。无此能力的连接在 page 选择之后隐藏 provider_switch，只过滤 entries，保留 start/end cursor、window、hasOlder/hasNewer、activeSegmentStartSeq；marker-only 页允许 entries 为空但游标必须前进。stream 过滤在共享 capsule 上用编码时记录的类型判定，不反序列化每条普通事件、不更改下条 seq；现代连接保留共享编码与独立释放栅栏。独立发布版 handler Oracle 的 8 项向量先冻结并复跑，然后用真实 WebSocket 新旧 hello 验证分页与实时 marker。退休日志/rewind 另有完整门禁，本阶段不开放 timelineRewindOperations。

第一阶段实测：启动失败旧断言修正后通过；Node retry 2 项与 legacy handler 8 项 --check 通过。Rust 新增真实 WebSocket 门禁已通过，覆盖 marker capability × ownedSubscriptions 四种组合、真实内部切换的 live 流、canonical/projected marker-only 分页及下一页继续推进；Daemon lib/tests 严格 Clippy 通过。本阶段公开切换尚未接线，feature 仍未开放。

## 29. 第 16 轮公开切换验收与能力放行（实现前）

接续上一轮未提交的 §28 实现：公开 RPC 的直接/排队入口与 timeline/queue fingerprint 去重；首 turn 等待原生确认，迟到 Claude 身份仍可落盘；提交前失败不返回伪造 Agent，提交后失败返回真实目标/error Agent。26 项 Rust 切换阶段测试复跑通过，含新公开 dispatcher 测试的三 Provider 循环、并发重试、准备与首 turn 故障、忙碌时隐式/显式排队、撤回与 promote；此结果不替代真实发布 SDK 差分。`scripts/rp-3h-switch-e2e.mjs` 直接运行未经改动的两版 SDK/CLI，对真实隔离 v0.21 Node Daemon fake clients 与 Rust 离线进程比较公开切换、history provider 来源、旧客户端 marker-only 页游标/live 流、去重、故障、排队撤回/promote 与 CLI 历史；仅完整差分通过后才能提交 providerSwitching=true。测试只占用临时 home、随机回环端口和任务 target，不消费真实模型。

本阶段真实差分已通过：9 组场景 × Node/Rust 两端结果完全相等，三 Provider 循环切换和重试不重复 marker/receipt，三 Provider 的首 turn 拒绝均保留目标/error 状态；新旧 SDK 分页/live 和两版官方 CLI logs 通过。依据这些门禁开放 providerSwitching，timelineRewindOperations/discoveryQuery/未实现工具与隧道能力仍关闭。Pi oracle 显式使用发布版 createTestAgentClient('pi')（默认工厂只提供 Claude/Codex/OpenCode），避免测试目标落到真实可执行程序；注入首 turn 拒绝时按最终文本尾部匹配，以兼容包含 handoff 的 prompt。阶段脱敏证据为 `docs/validation/rp-3h-round16-switch.json`；当前完整 workspace/Clippy/fmt 与旧功能回归由 `scripts/rp-3h-round16-verify.py` 串行执行，最终结果另记，不将阶段结果替代整包验收。

## 30. 第 16 轮发现查询增量合同（实现前）

只读核对发布版 `workspace-directory.js`、`agent/directory.js` 与 `protocol/search/text-match.js`：workspace query 不是名称 substring，而是跨名称/title/branch/project 显示名/projectId/cwd/workspaceId/labels/metadata 的逐 token 匹配；metadata 最多 64 个原始值、深度 2，issues 优先，key 不参与。projectId/cwd 过滤先 trim，空值不限制，cwd 词法归一化并按目录边界匹配；idPrefix 字段保留解析但不再过滤。背景 workspace 仅在 includeBackground 或 query 精确等于完整 ID 时可见。匹配分 word/inside-word/scattered 三级，取所有 token 中最松级，不能用累加 fuzzy score 排序；默认发现顺序为匹配级、最大最近时间、ID，显式 sort 仍按发布版 SortablePager。Agent query 还查 runtimeInfo.model 优先的 provider/model 组合；无 query 的 attention 顺序按 requiresAttention/status/最大活动时间/ID，query 优先于显式排序。

先以独立 `scripts/rp-3h-discovery-oracle.mjs` 调用真实上游 helper 冻结文本分级、metadata、workspace 过滤与 Agent query/attention/游标向量，再修改 Rust；不以通过部分纯 helper 向量就宣告 discoveryQuery。完整分页、排序、公开 SDK 对拍与旧客户端回归完成前该 feature 仍关闭。路径加入 `docs/LEDGER.md`，本轮独立证据保留旧报告不改写。

## 31. 第 17 轮发现分页与门禁修复（实现前）

前置集成主干仍为 `0806364`，已是本分支祖先，无需重复 merge。继承上轮 discovery 草稿并补齐公开请求的默认排序、attention 顺序和显式多列 sort。Agent 默认 updated_at 降序；query 存在时默认改为 matchClass / 最大活动时间降序 / ICU localeCompare ID；显式 sort 优先于 query 的排序，但仍先按 query 过滤。Workspace 默认同样按 matchClass（有 query 时）/ 最大 recency / ID，显式 sort 使用 status_priority/activity_at/name/project_id。所有过滤先于分页，总数不随 cursor 改变。

游标按发布版 JSON/base64url 记录排序值而非数组位置；即使上一页末项被删仍能继续，查询或 sort 不匹配必须返回 invalid_cursor。分页游标无需与 Node 的 JSON 属性排列相同，必须能交叉解码、遵守相同校验与继续位置；先冻结官方 helper 的完整分页/反例，再对同一数据逐项比较。对外保留 request pageInfo、prevCursor 与 200 的默认页长。discoveryQuery 在公开新旧 SDK 验证全部受门控入口之前继续关闭。

补齐快照中已有持久 runtimeInfo / attention 状态的投影，使过滤和排序使用实际持久值；不凭空新增运行时状态。按 Node 的有效 thinkingOptionId 规则优先 runtimeInfo 的显式值（含 null），再使用配置并 trim。internal Agent 不得因 discovery filter 进入公开目录；背景 Agent 与背景 Workspace 沿已有 capability 的可见边界处理。

快照投影与 placement 还须保留持久 projectKey、项目 customName 和 Workspace title，使 projectKeys 过滤以及 Agent query 中的项目/工作区字段与实际显示一致。没有真实关联 Workspace/Project 的孤立记录不得捏造 placement 加入公开发现。Workspace 活动排序使用持久创建/更新和可见 Agent 的最后人工消息时间，不将归档/内部 Agent 的排序修改误算为新 prompt。

上轮 providerOptions guard 草稿在 queue admission 之前拒绝非空未实现选项，防止把无法执行的切换先接纳进持久队列；单独测试 idle/busy × direct/queue，验证零目标启动/marker/队列副作用。checkout 的 40 次 legacy replacement 测试将请求分批排空（总计仍 40 次、没有释放当前 owner），区分 32 帧传输背压与 32 个 owned subscription 限额；不改生产传输容量或 fail-closed 规则。

## 32. 第 18 轮发现公开入口验收（实现前）

继承 §30–31 草稿，先验证持久目录公开响应，再用两版发布 SDK 分别连接独立 Node/Rust Daemon，运行相同的分页、过滤、排序和错误游标请求。不修改上游，也不向 SDK 注入虚假 feature。差分比较只保留隔离资源的逻辑名称、页长/总数/hasMore、游标结构和固定错误码；真实 timestamps/UUID 不作跨进程相等断言。若失败必须保留脱敏两端结果以定位具体项，不能只记录最后一次 phase。对时间相近的记录，先核对是实际排序语义差异还是夹具时间平局，再修复；不为取得一致而放松真实顺序断言。补验完整 Workspace recency/状态排序、Agent active scope 与 projectKeys/thinking/labels 组合，所有受门控核心入口通过后才开放 discoveryQuery。

实际发布 Daemon 的公开差分发现 §31 将 placement.projectKey 等同于持久 projectKey 的假设不符上游：`Session.buildProjectPlacementForWorkspace` / `listWorkspaceProjectKeys` 明确使用 projectId；Workspace descriptor 另可带可选 projectKey。Agent placement 和 projectKeys 过滤应使用 projectId，不可拿根路径或 Workspace descriptor.projectKey 替代。覆盖两者不相同的持久夹具和真实 SDK 正反例，同时保留项目 customName / Workspace title 的动态显示。

Workspace 显式 status_priority 排序还依赖真实活动聚合；原 descriptor 固定 done 不能满足该合同。先冻结发布版 WorkspaceDirectory 的 Agent root/descendant、同 cwd 不同 workspace、父链循环、background/archived 隐藏、waitingOn/permission/error/attention 优先级和状态进入时间向量。Rust 应基于当前 snapshot 按 workspaceId 聚合一次，分页前计算排序值；不能按路径扩散状态。lastUserMessageAt 取非 internal/background Agent 的最大持久人工消息时间（归档 Agent 仍参与），descriptor 与 direct fetch 返回一致。历史桶按 workspace 分片保存，短锁不跨 await；相同桶保留 enteredAt、桶改变取当前时间，初次从贡献者/创建时间推断。未实现的 terminal 活动探测与 Provider 原生 subagent 活动来源不伪造。旧连接不支持 workspace_waiting_status 时仅在线缆输出把 waiting 映射为 running，排序仍按真实 waiting 优先级，保持分页游标稳定。

阶段实测：discovery 纯 Oracle 105 组文本分级、6 组 metadata、42 组 Workspace 过滤、24 组 Agent query / 24 组显式排序、80 页 Workspace 及 3 个错误游标冻结通过；Rust 4 项纯匹配/分页回归与 4 项公开目录集成通过。Workspace 活动 Oracle 22 组/27 步及 Rust 对拍、真实 dispatcher 的现代/legacy waiting 降级均通过。真实 Node/Rust 新旧 SDK 各 40 用例/75 页结果一致，包含运行中离线 turn、项目 ID vs 路径、active scope、labels/status/thinking 组合、目录及查询分页；构建和 fmt 通过。未完成全树门禁前不据此开放 discoveryQuery；这些结果不代表终端活动探测、attention 完整生命周期或原生 subagent 活动已实现。

## 33. 第 19 轮全树门禁与 attention 生命周期（实现前）

`9997779` 完整 workspace 测试在 48 组/414 项通过后停于 `session_dispatch::paging_and_visibility_filter_without_unbounded_listing`：其假定 Agent 默认按创建顺序分页，并要求 includeInternal 暴露内部 Agent，与 §31–32 真实 Node Oracle 的 updated_at 倒序和 internal 恒隐藏冲突。本轮让该分页测试显式指定 title 升序并设置唯一标题，继续断言两页完整、无重复、总数/游标；内部 Agent 即使 includeInternal 也不可见。新的默认顺序已有 discovery Node 值游标与公开 SDK 差分覆盖，不修改运行时代码来适配旧断言，也不把该失败日志报告为全树通过。

下一阶段先对照发布版 AgentManager 的 attention 状态转换与 Session workspace clear/mark_unread：finished/error 为边沿触发的未读状态，清除后不能被普通快照/重复状态更新重新置位；新运行清除旧 attention；pending permission、内部/背景/归档 Agent 的规则独立验证。持久字段、运行时状态、发现 requiresAttention 过滤与 Workspace 聚合必须一致，修改走每 Agent 生命周期/单 writer 所有权且阻塞 I/O 离开 worker。先以独立只读 Node Oracle 冻结状态转换、冷记录和 Workspace 身份边界，再接线 Rust 并验公开 SDK/重启；完成前不开放 discoveryQuery，不将通知推送/OOS 功能混入本阶段。

`7f79263` 阶段重新通过完整 workspace（98 组、687 项、0 ignored）、严格 all-targets Clippy、fmt、Daemon/CLI build、7 个 Oracle 与目录/发现/切换/队列/订阅/客户端/密码新旧 SDK/CLI 门禁；固定 revision 与日志摘要见 `docs/validation/rp-3h-round19-baseline.json`。此二进制在 attention 模块接线前完成构建；该报告只证明目录修复后的基线，不能替代本轮 attention 改动的验收。

attention 阶段已接入真实持久生命周期：前台 prompt 接纳时清除旧提示；running→idle 生成 finished，进入 error 生成/升级 error，已有其他未读原因不被覆盖，背景/内部 Agent 不触发人工未读。`scripts/rp-3h-attention-oracle.mjs` 冻结并复跑 112 项边沿、12 项重复错误、120 项冷记录 clear/mark 和 60 项归档向量。Rust `agent_attention.rs` 对同一矩阵验证，普通状态持久化与单 writer 的 clear/mark 共用 storage keyed transaction。时间只在实际更改时更新，重复 clear 幂等；标未读拒绝 running/initializing、已有未读、internal/archived。已接通 `clear_agent_attention`（单 ID/批量、缺省 requestId 不产生成功响应）、`workspace.clear_attention.request` 与 `workspace.mark_unread.request`：Workspace clear 按身份清除、保留 pending permission/permission 原因、归档/internal 和同 cwd 的其他 workspace；mark 选择最近的已读 settled root，排除子 Agent、背景/内部/归档和父链循环。批量 workspace 操作独立返回每项结果，Agent batch 先验证全部 ID。

真实 Node/Rust SDK 首次完整对拍仅在归档 Agent 的未读字段上发现差异：发布版 `agent/agent-archive.js::buildArchivedAgentRecord` 在归档时清空 requiresAttention/reason/timestamp，并保持 updatedAt 不倒退、仅把 running/initializing 的持久 lastStatus 归一为 idle；归档后的 snapshot 仍为 closed。本轮按该真实 helper 补归档原子事务，并增加独立向量；保留既有 cancel fence，归档提交使用取消前的 lastStatus 归一化，不把取消的临时 idle 状态写成原始状态。清除接口对历史已归档记录继续 no-op，不以清除动作修复旧归档数据。复测通过前不宣称 SDK 差分通过。

上述阶段暂不宣告 discoveryQuery 或 workspaceMarkUnread；仍需公开 SDK/重启对拍及整包门禁。permission 通知投递、终端活动、原生 subagent 活动来源仍未验收，不将返回的纯 attention edge 冒称完整通知系统。用户清除与 turn 终结按同一个有界 writer 串行执行，已受理的修改不随 RPC 响应取消；新增 Rust 竞态测试验证读后迟到的旧 token completion 不重新置位、后台与内部 turn 无人工未读。`scripts/rp-3h-attention-e2e.mjs` 用未经改动的新旧 SDK/隔离真实 Node/Rust 和离线 Provider 跑正常完成、旧 SDK 清除、Workspace 清除、root 标未读、拒绝重标、批量、运行中清除/拒绝、cancel、重复刷新及重启持久化；最终回归入口为 `scripts/rp-3h-round19-verify.py`，未通过前不宣称本轮全树通过。

## 34. 第 20 轮 attention 门禁归档与 rewind 恢复合同（实现前）

`e6b26f7d1c98744e612aa4867807167c267b3426` 固定提交的完整 workspace 99 组/693 项、严格 all-targets Clippy、fmt、Daemon/CLI build、8 个 Oracle 与 8 组真实 SDK/CLI 回归全部通过；验证期间源码未变，脱敏结果见 `docs/validation/rp-3h-round19-attention.json`。attention SDK 覆盖新旧客户端、隔离 Node/Rust、归档清理及重启。`0806364` 集成主干仍为本分支祖先，无新增待合入提交。未完成通知/终端/原生 subagent 与其他受门控语义，继续关闭 discoveryQuery / timelineRewindOperations / workspaceMarkUnread，不以阶段回归代替最终验收。

rewind 先对照发布版 `AgentTimeline` / `MemoryTimelineBackend` 冻结真实操作序列、恢复判断与分页向量，再实现。`beginRewind` 只接受活动投影 prompt 的 `item.messageId`，不是单凭 clientMessageId 或 providerMessageId 查找；源分段 prompt 不得越过最近 marker。持久 cut 为 `{kind:at_target}` 或 `{kind:after,retainedMessageId:string|null}`；记录 cut 不提前删除历史、不消费 seq，错误 intent ID 幂等 no-op。恢复判断只比较当前 provider 分段中 provider 已确认的 prompt：省略 clientMessageId 的导入历史视为已确认，submitted prompt 必须有 providerMessageId；空历史为 unknown，完整前缀为 unchanged，结束于目标前的真前缀为 applied，其余不擅自提交或回滚。cut 的退休起点可早于 target（provider 粗粒度回退、夹带未确认 prompt），但不能晚于 target、落在 marker 或找不到保留锚点。

本阶段先完成可复用的存储预约、cut 持久化、边界解析与恢复判断，对同一真实 Node 向量逐项比较；独立临时 home 验证重启、失败不改原文、旧 control 兼容、取消后已受理修改继续完成、分片/跨 store 串行所有权。完整 retirement 提交、分页覆盖、迟到输出抑制、子 Agent 退休、Provider 实际 rewind 及新旧客户端事件/epoch 验收仍独立推进；这些基础 API 不开放 RPC 或 feature，不能把记录 cut 当作已完成 rewind。新增证据、脚本与实现均记入 `docs/LEDGER.md`。

阶段实测：`scripts/rp-3h-rewind-oracle.mjs --check` 复跑真实 Node，冻结 42 组/150 步预约、159 项恢复判断、198 项 cut 边界，Rust 三项矩阵测试逐项相等；另有三项持久/私有/预算/坏 control、单 worker 取消、独立 store 竞争回归，以及原 17 步切换事务等 5 项测试全部通过。存储 all-targets 严格 Clippy 通过。Oracle 另外冻结 3 项 Node 真实退休及 27 页供后续实现对照；Rust 当前没有通过这部分提交/分页，不将它们计入互通成功数。新增 cut 的 at_target 使用空 struct variant，严格拒绝持久控制文件的未知字段，避免 serde unit variant 静默丢弃字段。此阶段没有修改或开放公开 rewind 路由。

## 35. 第 20 轮退休投影参考与 cut 严格解码（实现前）

`47d1a33296c44b71c4d7762c7dedc6bebe469c7d` 已通过 100 组/699 项完整 workspace、严格 Clippy/fmt、build、10 个 Oracle 和 8 组 SDK/CLI，期间源码未变；补跑 9 个原有盘点/CLI/help/配置等 Oracle 全部通过。脱敏证据为 `docs/validation/rp-3h-round20-recovery.json`，仅证明 §34 的预约/cut/恢复阶段。

只读补验发现 after cut 若省略 retainedMessageId，上游不能解析有效 retirement 起点、返回 TimelineRewindBoundaryError；Rust 的 Option 缺省回退不能把它等同显式 null。为私有持久 cut 使用必填 nullable 解码，缺省/错类型/未知字段拒绝，显式 null 仍合法；坏 control 回归覆盖两者差异。追加真实原子临时文件创建失败（只读隔离目录）验证失败保留原 control/history 且恢复后可重试；8193 prompt 索引及超长未换行行验证有界拒绝、不写 intent。13 项存储 rewind/switch 回归与存储严格 Clippy 全部通过。此加固先于任何退休消费，避免损坏数据被误解释为清空当前分段。

下一阶段以独立 `scripts/rp-3h-retirement-oracle.mjs` 冻结真实 Node `AgentTimeline`/`MemoryTimelineBackend` 的 10 个退休/投影场景、39 状态/2874 页（去除重复 cursor 采样）：全退休空页、后缀与尾页覆盖、退休 turn/工具迟到更新丢弃、共用 active turn、prefix tool 被目标之后更新仍保持旧锚点、多次 retirement 合并、active anchor 隔开的 retirement、marker 清空 retired turn/tool keys，以及最近同名工具退休时 prefix 旧 identity 不重新成为 live。每个退休后的 stale/重复 completion 均 absent，不重复消耗 seq。保留 rows/退休锚点、tail/before/after、limit 0/1/2、wholeTurns 结果；冻结文件压为单行 JSON 以控制体积。该 Oracle 当前只验证 Node，不计入 Rust 实现通过数。它不覆盖 Provider 调用或 child 退休，后续须另加相应合同与端到端门禁，timelineRewindOperations 继续关闭。

## 36. 第 21 轮统一退休归约与持久读版本（实现前）

第 20 轮蜂群候选均未完成有效构建验收，不能依据其设计或锁等待结果判定通过。本轮以只读固定候选 `6c50efe` 为施工起点，在当前隔离分支融合并修复；不整支叠加三套状态机。集成主干 `0806364` 已为祖先。发现上轮遗留 Cargo 命令仍在已删除的 swarm worktree 上运行并同 slot 争锁，停止这些本任务遗留进程，后续统一使用 §6 指定 target 和单 Cargo 串行执行。

storage 提供唯一的纯投影归约器，Daemon 单 writer 常驻同一归约状态；tool identity 指向稳定投影锚点，退休后保留最新 owner 的墓碑，不重绑更旧的同名工具。退休是独立占号事件 `{seq,retireFromSeq,appliedAfterSeq,intentId}`，原始 JSONL 保留，control 原子替换一次持久提交退休事实和清除 intent。普通行与退休共用逻辑 head；恢复严格合流校验连续序列、源前沿、marker redo，不接受无退休证据的 gap。begin/judge/cut 解析只读取活动投影 prompt，不能重新命中已退休历史。

每次 fetch 固定不可变投影视图 Arc、control 清单、源文件句柄和完整字节边界；热 projected 页复用该视图，不逐页重放 JSONL。所有可失败的投影与预算检查先作用于候选，持久成功后才安装和广播；普通 append 在稳定 sidecar 锁内再次比较候选的逻辑 head，独立 store 已推进时先拒绝、不落盘，writer 重载后重做准入，不能先写错行再仅修内存；提交后报错必须强制重载，以防继续使用旧版本。迟到的 retired turn/tool 输出在分配 seq 和落盘之前丢弃，marker 按上游规则清除分段身份。兼容连接独立协商 provider-switch 与 rewind capabilities；旧连接的 epoch 派生包含真实退休计数，不发送不支持的 rewind 事件。

先验证 §35 的 10 场景/39 状态/2874 页真实 Node 向量，再补连续退休、重启接 append/marker、固定快照与并发 writer、预算和原子提交前后失败、真实 WS 新旧能力矩阵及旧回归。上轮候选中的同值自比和参考路径耗时不能计作正确性或性能证据。性能对比须用实际旧提交与当前提交、相同 release 读写负载和三轮串行耗时/RSS；未测不报告收益。此阶段只交付退休核心与投影，公开 Provider rewind、子 Agent 退休与完整 SDK 生命周期仍须独立门禁，`timelineRewindOperations` 不开放。

### 第 21 轮已核实基线

`2edc896c58760c9bec5e9e9f31bdc3a90bf92136` 的最终固定 SHA 门禁已收尾：100 组/701 项 workspace、严格 Clippy/fmt、build、10 个 Oracle 和 8 组 SDK/CLI 全部通过，源码未变；脱敏结果归档为 `docs/validation/rp-3h-round20-final.json`。该结果只证明 cut 严格解码与既有功能，不将未实现的退休计入上一阶段。

## 37. 第 22 轮长历史容量回归（实现前）

`bc9fa0f` 固定门禁失败于 `battle_c_stream_capsule::stopped_socket_is_isolated_and_healthy_delivery_stays_contiguous`：第 185 条独立大载荷使常驻投影跨过 4 MiB，公开 append 返回 INTERNAL_ERROR，健康消费者也停止接收。此前仅完成 15 组/227 项测试且有 1 项失败，不能归档为全树通过。此回归源于把投影的驻留预算当成了全部历史载荷的上限，与已有慢连接隔离和长历史持续写入合同冲突。

在保留唯一归约器和固定读版本的前提下，为投影 item 增加不可变磁盘溢出：热载荷和必要身份元数据保留有界驻留，较老大载荷写入私有、匿名临时文件，以共享文件句柄与不可变范围供旧快照读取。归约、合并和选页仍使用同一 Entry 语义；只在归约需要旧正文或返回选中页面时读取正文，不能靠丢弃 prefix、重绑旧工具 identity、修改测试负载或增大常驻预算使测试通过。候选准备和可能发生文件 I/O 的归约均在 blocking pool 内，提交点和锁内 head 比较保持原合同；文件写入失败不得提交 source 或替换已安装视图。投影的行数、coverage、墓碑和 rewind prompt 索引上限继续独立检查，不将其中任一上限静默截断。

验收须覆盖超过原 4 MiB 的真实持续写入/重启、冷载荷工具更新与 assistant 合并、跨 spill/retirement 的固定旧快照、页预算拒绝、临时文件故障不改 durable history，并复跑 39 状态/2874 页真实 Node 退休矩阵与既有慢连接隔离用例。通过定向门禁后先提交，再运行固定 SHA 的完整 workspace、严格 Clippy/fmt、Node Oracle 和 SDK/CLI；此容量加固不提前开放 `timelineRewindOperations`。

独立大正文 Oracle 暴露此前小向量未覆盖的差异：发布版 `fetchTimelinePage` 对超长合并 assistant/reasoning 再执行 `limitAgentTimelineItemContent`，而 Rust 内核保留完整正文并按既有 40 KiB 响应预算拒绝过大的页。原始归约结果不能直接与裁剪后正文摘要混比。本阶段同时冻结真实 Node 原始 `TimelineProjection.selectPage` 摘要和官方 fetch 的 served 摘要，Rust 对拍前者；后者明确列为公开返回语义待补齐，不将原始投影通过宣称为超长消息 fetch 完全兼容。对应 2 场景/4 状态/24 页及私有溢出故障回归登记在台账。

阶段实测：原有 storage 23 项（含 39 状态/2874 页）、新增长历史 2 项及私有文件故障/权限 2 项、Daemon lib 162 项、`battle_c_stream_capsule` 4 项和独立子进程 `timeline_overflow` 1 项均通过。大正文 Node 原始选择摘要对拍及最终严格 Clippy/固定 SHA 全树门禁仍在执行。bc9fa0f 失败摘要保留于 `docs/validation/rp-3h-round21-failed.json`；这些阶段结果不代替固定 SHA 完整验收。


## 38. 第 23 轮容量修复固定门禁与公开正文裁剪合同（实现前）

已检查第 22 轮留下的实际日志：大正文 Rust Oracle 1 项通过，耗时 55.14 秒；第 23 轮独立复跑 Node `--check` 通过。未来游标大于当前 head 时，发布版 fetch 重置到 tail；原始 `selectPage` 摘要和 Rust 测试必须按同一 reset 分支比较，不能拿原请求方向对比已重置的公开页。此修正只调整 Oracle 口径，不放宽真实 Node 预期。

先提交已验证的 Oracle 修正，并用 `scripts/rp-3h-round22-verify.py` 在干净固定 SHA 上串行执行全 workspace、严格 all-targets Clippy/fmt、build、12 项 Oracle 和 8 项真实 SDK/CLI 差分；把命令、退出码、测试数、日志摘要与源码未变检查归档到独立 `docs/validation/rp-3h-round23-*.json`，不修改历史失败证据。完成后再推进公开正文语义：只读核对上游 `limitAgentTimelineItemContent` 的各 item 分支、UTF-16 限制及裁剪标识，冻结真实 helper 向量；保留原始不可变正文与旧快照，只在投影公开返回层裁剪。对比 raw/served 两组摘要并测试公开 fetch，不能用提高 40 KiB 响应预算掩盖差异。Search-C 的 300000 字符实测确认官方 served item 仍为 245737 字节：公共选页须先用独立 helper 裁剪，再按实际 JSON 字节执行独立 2 MiB 页预算；canonical 仍保留 40 KiB。默认应用帧/Relay 线缆分别预留 4/8 MiB，验证已有拒绝和真实 WS 返回；原始归约、溢出和旧快照均不裁剪。任何新改动均需独立编译与门禁，不将固定基线结果冒用为后续实现结果；此阶段仍不开放 rewind/discovery/config 等未完成 feature。

## 39. 第 23 轮全树发现的预算分类与 canonical 读隔离（实现前）

固定提交 `f6f95a9055aa47e385c045264393af99d544a570` 的 workspace 门禁执行 899.011 秒，完成 52 组/452 项通过、1 项失败，源码未变；失败于 `timeline_projection::projection_working_set_limits_fail_explicitly_and_keep_canonical_history_readable`。本次没有执行后续 Clippy/SDK 门禁，摘要独立归档于 `docs/validation/rp-3h-round23-baseline-failed.json`。慢连接隔离及私有溢出创建失败事务在该全树顺序中已通过。

失败包含两个需要分开处理的合同：8193 个独立投影行仍应按 §37 的元数据上限明确拒绝，错误属于服务端投影容量，不能走通用 persisted-resource 路径变成客户端 INVALID_REQUEST；270 条各 16000 字节的消息应通过溢出完成投影，其 whole-turn fetch 若超过 40 KiB，必须报告页响应预算而非驻留预算。测试保持原有负载，分别验收两者。canonical 是原始持久历史读，应使用单 writer 固定的 manifest/源前缀，不依赖成功构建完整投影；投影超限不能封死原始末页。为 canonical 增加独立 writer 读版本命令，已加载时复用安装版本及热行，未加载时只固定 manifest，再在 blocking pool 有界选页。retirementCount 来自该 manifest；canonical 页返回范围内原始退休事实，保留全部持久事件，不以 projected 的合并退休结果替代原始记录。坏原始选中行仍严格拒绝，不忽略损坏、不扩大任何行数/字节预算。

该修复与 §38 的裁剪草稿分别验收；优先完成全树阻断修复、提交与固定 SHA 复测，裁剪 helper/独立选页尚未正式纳入时只记录预研结果，不能宣称公开 fetch 已对齐。

阶段实测：`48bef11720af7701f87431a2f70fad4010a1146f` 干净源码下，公开投影分页 15 项、Daemon lib 163 项（含 canonical 固定前缀/原始退休事实与 39 状态/2874 页）、timeline_dispatch/overflow 5 项，共 183 项全部通过；workspace all-targets 严格 Clippy 和 fmt 退出 0。脱敏命令、计数、日志摘要和源码未变检查见 `docs/validation/rp-3h-round23-stage.json`。完整 workspace 与 Node/SDK 门禁必须在此修复之后再跑，不能将 `f6f95a9` 的 52 组部分通过当成最终通过。28 组两版真实 Node 裁剪向量及 Rust 草稿保留在忽略目录 `target/rp-3h-round23-draft/`，尚未作为生产实现提交。

## 40. 第 24 轮公开正文裁剪与真实传输验收（实现前）

已核对第 23 轮固定 `0f849c8af078598a663518a552b9a33b61d80d22` 门禁：104 组/723 项 workspace、严格 Clippy/fmt/build、12 项 Node Oracle、8 组新旧 SDK/CLI 全部通过，源码未变。结果独立归档为 `docs/validation/rp-3h-round23-final.json`，不把它作为蜂群方案 C 或本轮修改的通过证据。当前集成主干 `0806364` 已为祖先，无需重复合并。

在已采纳方案 C 的 helper/独立页预算上补齐两版发布 helper 的完整差分矩阵，正式纳入第 23 轮忽略目录中的 28 项向量及扩展边界：UTF-16/孤立代理正规化、精确半数向上取整的截断标记、ECMAScript 数字键遍历顺序、结构/短字符串导致的负可用预算、typed array 丢弃及重复裁剪。不得改变 raw/served fixture 的口径来绕过失败；原始投影与公开正文分别对照已有原始/served 摘要，保留全部不可变正文和旧快照。helper 不执行插件，仅复现核心历史 item 的纯 JSON 裁剪语义。页预算按裁剪后的精确 JSON UTF-8 字节独立计费；wholeTurns/coverage 不为适应预算而静默缩页。

公开 fetch 需覆盖 ASCII、多字节/JSON escaping、工具输入/输出、超长合并后的真实响应、分页游标及重启，canonical 仍按既有 40 KiB 上限严格拒绝超页。新增真实随机 loopback WS/Noise 测试，在默认本地应用帧 4 MiB、Relay 密文 8 MiB 下返回超过旧 64 KiB 边界的公开页；protected binary 与 legacy Base64 两种路径都应完整返回，预算拒绝后会话/控制心跳仍可用。使用显式较小传输预算另验超过传输上限仅关闭该连接，不能取消健康连接或 durable history。测试证据只记录计数/摘要，不保存凭据或原始超长正文。通过定向测试与严格门禁后提交固定 SHA，再执行完整 workspace/Node/SDK 门禁。Provider 实际 rewind/子 Agent 退休、完整 discovery/config/tool policy 与最终性能仍未完成，不提前宣告相关 feature。

目前已将全部 28 项及 4 项边界向量纳入：两版只读 Node helper 的 32 项输出/重复裁剪摘要完全相同，Rust 逐项通过；另 3 项精确字节准入回归通过。240 条源数据合并成 8 条公开消息的真实 loopback 测试通过本地、protected binary、legacy Base64，响应超过 1 MiB；页拒绝/小应用帧/小密文预算保持健康连接与 durable history。原始/served 大正文 24 页分别对拍通过，冷正文/退休/冻结快照存储共 12 项通过。两版真实 SDK 对 Node/Rust 各 13 页（4 对、52 页）全文摘要、锚点/游标/标志一致，不运行模型。首次 SDK fixture 缺少上游 createAgent options 导致启动失败，已修正夹具并实际重跑通过；不修改上游、不放宽返回预期。这些属于定向阶段结果，最终固定 SHA 完整门禁待跑。

## 41. 第 25 轮 Codex 原生 rewind 内部能力（实现前）

固定 `6c963a5c894cb8db76505a06c01e8e6d453a6dcd` 的 §40 验证已结束：106 组/729 项 workspace、严格 Clippy/fmt/build、13 个 Oracle 和 9 组 SDK/CLI 全通过，源码未变；独立归档为 `docs/validation/rp-3h-round24-final.json`。这些结果不代替本阶段的验收。

本轮已完成内部 Codex 原生 chat rewind：对 0.21.0 发布 helper 冻结 39 组调用向量，Rust 对应 36 组（其余 3 组属于 manager rebind/非 helper 读历史边界）；Provider all-targets 93 项、6 个离线 JSONL 生命周期场景、严格 Clippy/fmt 全通过。覆盖 legacy fork+rollback、modern/paginated fork-before-turn、shared native turn cut、坏响应/有界历史、源 handle 保留、fork 后续 turn、超时/取消/慢事件消费者回收。结果归档于 `docs/validation/rp-3h-round25-stage.json`。本轮只交付 provider 内部能力，未接 Daemon 公开 RPC，未开放 `timelineRewindOperations`；Provider 管理器持久化/退休、Pi/Claude 仍待后续阶段。

只读核对 v0.21 `providers/codex/{rewind,thread-history,app-server-transport}.js`：chat rewind 先读取实际原生 prompt 索引，fork 原线程，在 modern/paginated 分支使用 beforeTurnId，旧版本 legacy 分支 fork 后 rollback；只在所有必要 RPC 成功后切换当前 handle，源线程永不 rollback。steered 消息共用原生 turn，cut 可能早于目标，须返回 after/retainedMessageId；不能假装总为 at_target。Codex 不支持 files/both，本阶段也不扩张这些能力。Pi 树导航扩展、Claude fork、Daemon 预约/持久化/子 Agent 退休及公开 SDK 路由继续作为后续工作。

先补真实可调用的内部 Codex codec/runtime rewind：从 thread/read metadata 选择 legacy 全量读或 thread/items/list 有界分页，仅提取非空 userMessage id/native turn，按首次出现顺序去重；拒绝错形态、重复游标、超出页数/累计条目/索引字节预算和 active-turn 请求，失败前不 fork。按 initialize userAgent 的 0.156.0 边界决定 rollback 是否存在；未知版本沿用官方旧版本分支。fork 参数保留 cwd/model 与核心权限 config，防止目标落回默认配置。所有有副作用 RPC 串行，成功后只发布实际新 handle；fork/rollback 错误保留源 handle，不重复请求。原生控制响应使用独立 oneshot，与有界用户事件 FIFO 分开，具备截止时间、取消/关闭后进程组回收及不确定结果分类；不能让结果被慢事件消费者卡住。

使用独立 Node Oracle 直接驱动发布 helper，冻结 legacy/modern/paginated、共用 turn、缺失 target/turn、typed response 和各 RPC 失败时的调用序列、cut 与 rebind；Rust 对同一矩阵核对。实际 runtime 另用隔离离线 JSONL 进程测试 fork/rollback、成功后下一 turn 的 threadId、失败保留源、超时/取消/关闭及无真实模型调用。该内部阶段不开放 rewind 或 timelineRewindOperations，不将通过声明为三种 Provider/公开 SDK 的完整 rewind。

## 42. 第 26 轮 Codex 原生恢复证据（实现前）

公开 rewind 的未知结果恢复需要独立读取实际原生 prompt 历史；只有 fork/rollback 接口不足以判断，禁止重复执行一次未知的回退来代替恢复。先从 §41 的有界状态机抽出可复用只读操作，直接读取当前已准备/恢复的 Codex thread，使用与 rewind 相同的 metadata → legacy read / paginated items 顺序、typed RPC ID、去重与预算。返回两种独立序列：Codex fork 计划按首次出现全局去重的非空 userMessage ID/最近可用 turn ID，和 AgentManager.readProviderPromptIds 仅折叠相邻重复的原生 replay IDs；恢复判断必须使用后者，不能因全局去重掩盖分歧。两者绝不包含正文、工具输入、凭据；读取不 fork、不 rollback、不修改 persistence。成功只返回完整索引，坏响应、重复游标、超限、超时、取消均不能发布部分结果供 retirement 判断。

metadata 与历史缺省值按发布版 `thread-history.js` 的真实 Zod 语义处理：未声明 historyMode 为 legacy，legacy thread/turns/items 缺省为空，显式 null/错类型拒绝；unknown item 按真实 userMessage mapper 的安全形态检查而非直接索引。分页空字符串 cursor 是有效不透明值，仍必须检查重复与长度；所有 legacy turn（即使 items 为空）、分页数、累计行数、prompt/索引字节都有独立上限，不给空容器无限扫描机会。与 §41 共享同一纯收集器，修正只影响本任务原生内部 API，不增加公开 feature。

控制请求与 rewind 共用单会话有界串行通道，结果走独立 oneshot；正在运行 turn 时拒绝，不允许读取与 fork/发送交错。即使用户事件 FIFO 饱和仍能完成只读控制；超时/取消/关闭回收整个进程组。独立 Node Oracle 直接调用发布 `readCodexThreadHistory` 与原生 prompt index helper，冻结 legacy/paginated/defaults、未知行、重复消息/turn 更新、空/重复 cursor 与错误调用序列；离线进程验证源/fork 两种 handle、互斥、无部分结果和可继续发送。Pi 扩展桥、Claude fork、Daemon 持久恢复/子 Agent 退休与公开 SDK 仍为后续范围；本阶段不开放 `timelineRewindOperations`。

阶段已通过：初版 47 项真实发布 reader/mapper/index 向量、7 项独立进程历史生命周期与原 6 项 rewind 生命周期；Provider all-targets 共 103 项、严格 Clippy/fmt 通过。后续只读核对发现 manager 的恢复序列仅折叠相邻重复，和 fork 的全局索引不同，已在固定门禁执行期间主动停止（SIGTERM/无测试失败），补独立 replay 字段、第 48 项非相邻重复与 3 项 legacy 顶层坏形态向量后，51 项 Node 对拍和全部 103 项 Provider 测试重新通过。补验有界空 turn、独立行/prompt/索引预算，重复 prompt 更新 turn 的累计字节与分页到限不额外发第 257 次请求。初次全 Provider 运行因工具 60 秒上限在编译后被中断，已完整重跑成功；Oracle 的首次 --check 暴露 JS undefined cursor 与 JSON 文件比较口径，现记录真实 JSON 线缆序列化后的调用参数，冻结预期未改变。脱敏阶段结果见 `docs/validation/rp-3h-round26-stage.json`，固定 SHA 全树门禁另行归档。

## 43. 第 27 轮 Codex 恢复入场边界与固定门禁（实现前）

已采纳恢复补丁 `f914f7e`，按 §34/§36/§42 在新 turn 的 `begin_run` 前恢复原生会话并结算未完成 rewind：完整 replay 一致则 abandon，目标之前的真前缀则记录 cut 后退休，空/分歧/无法完整读取保持 pending；使用同一个已恢复进程承接后续 turn，绝不重复 fork/rollback。单 writer 必须同步 control 与固定 manifest，保证恢复后的 admission 读取同一版本。删除已经进入非测试运行路径的 `Command::Rewind` 过时 dead_code 标注；保留尚未接通的内部变体标注，不开放公开 feature。集成主干 `0806364` 已为祖先，无额外合并。

本阶段补验 Daemon 实际接线的失败与恢复边界：分页失败/循环游标/坏页/空历史/非相邻重复不得发布部分证据、不得写新 receipt 或退休；错误只返回固定脱敏冲突。已记录 cut 直接完成，不能再次读取原生历史或重试 rewind；已完成的退休重启后不得重复。真实 providerMessageId 与可见 messageId 分离，退休边界按 provider ID 找保留锚点。失败保持原 control/history，修正原生历史后可在同一 home 重试。每个被拒绝的恢复都须关闭并 join 原生进程，归还共享 process 容量，未知证据不得阻塞其他 Agent。

Codex 的握手和恢复原生只读控制共用可信 `ProviderLaunchConfig.startup_timeout` 预算；不另增公开旗标，不能握手设置短超时而恢复仍静默等待默认 15 秒。用隔离 offline peer 卡住历史读取，验证配置截止、进程回收、原 history/control 保留及修复后重试。测试不消耗外部模型、不访问生产目录。定向门禁通过并提交后，串行运行固定 SHA 完整 workspace、严格 all-targets Clippy/fmt、只读 Oracle 与新旧 SDK/CLI，证据独立写 `docs/validation/rp-3h-round27-*.json`；不能把旧固定结果或仅 Node helper 的通过替代本次 Rust 接线门禁。Pi/Claude rewind、子 Agent 退休、公开 SDK rewind、完整 discovery/config/tool policy 与最终性能仍为剩余范围。

## 44. 第 28 轮固定门禁归档与 Claude transcript rewind（实现前）

独立复核第 27 轮 runner 的最终状态及全部 37 份日志 SHA-256：`64c0ec4a4b578f89380c5564c2697876b40ebe5b` 的 110 组/751 项 workspace（0 ignored）、严格 all-targets Clippy、fmt、build、五包 inventory、23 个 Oracle 和 9 组 SDK/CLI 全部通过；期间提交与源码未变。证据为 `docs/validation/rp-3h-round27-final.json`，不将该固定结果转授后续改动。集成主干 `0806364` 仍为祖先。

先把上一轮只读草稿中的真实 Claude `revertConversation` 目标规划与 SDK `forkSession` 隔离文件实验变为可重跑 Oracle。Rust 新增独立的 transcript 核心：显式可信目录、源 session UUID 与 cwd；按文件/行/条数/身份预算完整读取，禁止符号链接、管道与超预算部分成功；阻塞文件 I/O 在 blocking pool。目标选择与发布版一致：上一条有 assistant 锚点则 fork，跳过无回答的 prompt 返回较早 after cut；最早 prompt 生成独立空会话；steer 按 queued_command 附件 parent 寻址。源文件不改写，fork 生成私有新文件，以随机 UUID 重映射消息、parent/logicalParent、附件 source_uuid 与 forkedFrom/requestSessionId，progress 节点折叠；只在完整新文件持久化后返回新 handle/cut。失败不得改源、不得返回假成功，取消后不得遗留半文件。

该阶段只实现并验收独立 transcript 读/规划/写 fork 核心，不冒充运行中 Claude query 已 rebind 或 Daemon rewind 已完成。未覆盖的高级原生 compaction/数据流元数据必须明确有界拒绝，不能静默丢失后宣告通用 fork 支持；用实际发布 SDK 的线性、progress、sidechain、分支、steer、坏行/空历史向量对拍已接受的范围，另测权限、失败/取消、容量与源不可变。后续仍需补齐高级 transcript 语义、CLI 实际恢复 fork、新 turn 的原生历史读取与 prompt ID enrichment、Daemon 持久预约/子 Agent 退休及新旧 SDK 公开 rewind。全部验收前 `timelineRewindOperations` 继续关闭。

阶段实测：Provider all-targets 24 组/111 项、严格 all-targets Clippy/fmt 全通过；新增 transcript 8 项涵盖 22 个 SDK fork 向量（18 成功/4 拒绝）、22 个目标规划、18 组 Node SDK 真实回放 Rust 文件、源不可变、私有权限、预算/坏身份/符号链接/管道、目录 FD 固定与取消回收。Oracle 共冻结发布 session 的27个目标/失败场景与 SDK 的22个文件场景；query rebind 故障只作为 Node 参考，未冒称 Rust 已实现。初次复跑发现新增附件摘要残留随机 UUID，已规范化后连续两次重验，完整行预期和 Rust 语义不变。脱敏结果见 `docs/validation/rp-3h-round28-stage.json`。完整新提交全树门禁及 native query rebind 仍待后续。

## 45. 第 28 轮 Claude 原生恢复探针（实现前）

在 §44 独立核心之上增加可重跑探针：可信 CLI 参数只接受测试给出的隔离项目目录/source UUID/目标 ID，调用同一 Rust transcript 核心生成并提交 fork，输出仅 ID/cut/fresh 标志，不含正文或环境。测试将合成 transcript 放在临时 `CLAUDE_CONFIG_DIR/projects/<project>`；真实本机 Claude CLI 用与运行时相同的 stream-json initialize 恢复 Rust fork，fresh 空会话改用 `--session-id`。不发送 prompt，不连接外部模型；设置显式离线 key、清空继承凭据，模型 URL 指向临时随机回环拒绝 HTTP 服务，并限制所有子进程时间与清理。验证 handshake 的实际 session ID 与准备 handle 一致，记录本地拒绝服务的 generation 请求数为零；失败不能宣称真实恢复已通过。成功也只证明原生 resume 可读取该 transcript，不代表 Daemon 已完成 query rebind / cut 持久事务。

真实原生探针首次发现 fresh 若预建空 JSONL，Claude CLI 的 `--session-id` 会以 already in use 拒绝；先修订 §44 的空会话实现边界：fresh 只生成待提交身份，不创建 transcript 文件，后续由 CLI 首次启动创建；prepared Drop 也只删除自己确实创建的 fork 文件，不能误删 native runtime 新建的文件。此修正须补原生握手与无文件回归，不能绕过 CLI 身份校验。

## 46. 第 29 轮 Claude 实际下一 turn 恢复（实现前）

`ce72874` 已修复 §45 的 fresh 文件归属，8 项 transcript 测试、Provider all-targets 严格 Clippy/fmt、5 组真实 CLI initialize 均重验通过。initialize 返回没有 session_id，因此这些结果仅为握手成功，不能当成恢复历史/绑定身份完成；本轮新增独立的实际 turn 门禁，不改写第28轮探针结果。

为原生 `SessionSpec` 增加受管理的 Claude fresh UUID（与 resume 互斥，其他 Provider 不接受），由 `PreparedClaudeTranscript` 按 fresh/fork 选择 `--session-id` 或 `--resume`，额外 argv 仍不能覆盖身份。启动时身份只作为期望值，不提前发布成已观测 persistence；首次带 session_id 的原生 frame 必须匹配，匹配后才发布真实 handle，错误身份即终止且不承认 turn 已入场。resume 也只在实际观测后发布 handle，首次观测事件与 fresh 共用同一身份栅栏。该绑定不能自动 commit 准备文件；生命周期持久提交仍由调用方负责。

补可重跑实际运行时探针，直接经 Rust `ProviderRegistry/SessionHandle` 恢复准备文件并发送一条合成 prompt。本机真实 Claude CLI 的环境只含显式隔离 home/config、离线合成 key 与随机回环模拟 Anthropic API；本地 API 有界读取并返回合成 assistant SSE，不消耗任何外部模型额度。断言 API 收到准备 fork 的保留历史、未收到退休后缀、fresh 不带源历史，实际 system/init 与完成 turn 的身份一致，原源文件不变；重启同一目标身份再发一条检查持久续接。证据只保留用例/计数/布尔/源码与二进制摘要，不输出请求头、正文或环境。错误响应、错身份、超时与取消继续按 runtime 的进程组回收边界验收。高级 transcript / Daemon rewind 事务与子 Agent 退休 / Pi / 公开 SDK 流程仍为后续范围，`timelineRewindOperations` 保持关闭。

阶段已通过 Provider all-targets 25 组/115 项（0 ignored）、workspace all-targets 严格 Clippy 和 fmt；后者仍报告原有 providers manifest unused `paseo-storage` 提示。实际 Rust runtime + 本机 Claude CLI + 随机回环合成 SSE 覆盖线性/未回答/progress/steer/分支/sidechain/fresh 七组，每组两次启动、14 个合成 turn，逐项验证保留历史/排除后缀/持久续接/源不可变。首次实跑发现 resume 在原生身份首次出现时未发布 persistence，已修复并重跑；新增身份未观测/错误身份拒绝与进程回收回归。初次两次前台 Provider 构建因工具 60 秒上限中断，无失败测试，随后独立后台完整运行成功。该阶段不代表 Daemon rewind 和高级 transcript 已完成，最终固定提交门禁另行执行。

固定提交 `379c08496d0829fc9c98e341f759dbde72a0def1` 的 42 步门禁全部通过：111 组/763 项 workspace（0 ignored）、严格 all-targets Clippy/fmt/build、25 个 Oracle、9 组新旧 SDK/CLI，以及七组 Claude 实际恢复和五组 initialize。源码未变，42 份实际日志 SHA-256 独立核验通过；证据为 `docs/validation/rp-3h-round29-{final,query,stage}.json`。这次完整结果覆盖本轮实现，不冒充剩余公开 rewind 或最终性能完成。

第 29 轮只读补验发现当前实际 CLI 每次 turn 均写 `atis-latch`，当时有界 reader 拒绝该 metadata。“续接后再次 rewind”须独立验收；第 30 轮已采用 `eaa71e7fdf8f0bd4e1e271e0ffd2458f6e366075`：继承整个源文件最后一个属于源 sessionId 的合法 atis（允许空串，其余只接受 ASCII 0x21..0x7e），非法/异会话记录不能覆盖旧值；fork 重绑定 sessionId 并将 latch 放在 custom-title 前。此修正只涵盖 latch，不代表其余高级 metadata 已支持。忽略目录 `target/rp-3h-round29/draft/` 保存 14 个高级 metadata/compaction 新向量（合并旧矩阵共36个、32成功/4拒绝，连续两次SDK检查通过）、原生字段种类探针与 `notes.json`；除上述 latch 外只读草稿不计为 Rust 支持。published server replay 的原始主文件行序与实际 CLI 选中祖先链是不同合同，恢复证据需另验转换后的 prompt IDs，不能复用 fork planner anchors 冒充完整恢复。

## 47. 第 30 轮真实 turn 后连续 rewind 与 Claude 恢复索引（实现前）

按 §46 先补独立有界恢复索引：对已完整读取并验证的主 transcript 快照，按发布 `convertClaudeHistoryEntry` / `AgentManager.readProviderPromptIds` 的转换合同提取 user_message IDs，只折叠相邻重复，不全局去重，不按 CLI 当前分支裁剪。保留现有 `anchors()` 用于 fork 规划，二者不可互换。主文件按 isSidechain 真值过滤，synthetic/meta/noCommandRan/toolUseResult 与 tool_result 例外、compact summary、噪音占位/本地命令输出、command prompt、queued_command 的 prompt 模式和 task notification 均逐项对照发布转换器。恢复索引不返回正文，在 blocking pool 计算，独立限制条数与 ID 字节；任何不完整读取/超限/未支持 metadata 不能提供部分证据。

新增真实发布转换器与 manager 的离线 Oracle，冻结分支、非相邻重复、steer、混合工具结果和噪音边界；Rust 逐项对同一矩阵验证。latch 新增官方 SDK 文件向量覆盖有效/非法/空值、目标之后全文件选值、错会话与输出顺序。

扩展原生探针与随机回环合成 API 门禁：真实 CLI 已写出 latch 的会话再次读取并连续两次 rewind，每次以刚完成的原生 prompt UUID 为目标；断言新身份、cut、fork 后的官方 SDK/发布 manager 恢复 IDs、实际 API 的保留前缀/排除退休后缀、latch 重绑定、源文件逐字节不变、重启续接与临时文件清理。首 prompt 的 fresh 边界单独覆盖。只保留计数/布尔/摘要，不保存真实请求/响应/凭据或 latch 原值。该阶段不接 Daemon 公共 rewind，不开放 timelineRewindOperations；compaction、data-flow 等仍严格拒绝，后续需独立实现和验收。

阶段已验证：`7ee53c7` 交付独立索引，140 组发布转换器/真实 session/manager 向量、3 项索引回归通过；Provider all-targets 26 组/119 项（0 ignored）、严格 Clippy/fmt 通过，原 manifest unused `paseo-storage` 提示不变。官方 SDK 文件向量扩到 30 组（26 成功/4 拒绝），Rust 文件和 26 组 SDK 回放均相等。真实 CLI 链式探针覆盖七场景，每场景连续两次 rewind，fresh 另回退最早原生 prompt，再重启续接：36 次本地合成 generation 请求、其他 HTTP 请求为零，cut/恢复 IDs、源 latch 继承、源逐字节不变、上下文保留/退休后缀排除均通过。此为未固定探针源码的阶段结果，后续固定提交完整门禁另行记录，不冒用为全部任务完成。

## 48. 第 31 轮固定门禁归档与高级 transcript 元数据（实现前）

独立复核 `8a6a9bec3beb392a615b6b380c10a72d9543f2a3` 的最终状态与 44 份实际日志 SHA-256：112 组/767 项 workspace、严格 all-targets Clippy、fmt、build、26 个 Oracle、9 组新旧 SDK/CLI，以及 Claude initialize / 实际下一 turn / 连续 rewind 三组原生门禁全部通过，固定期间源码未变。证据为 `docs/validation/rp-3h-round30-final.json`；集成主干 `0806364` 仍为当前祖先。该结果不自动覆盖本轮后续代码。

先补独立的高级 metadata 读取/继承，严格对照已安装发布 SDK 的 transcript reader / fork，而非复制最后一条记录：history-suppression 在 fork 首行转为 fork_inherit；tools-used 使用整个源会话最后一个合法数组并过滤非空字符串（保留重复）；content-replacement 按源文件顺序累计对象，不擅自重映射内部 UUID；relocated 使用最后非空源会话 cwd；atis-latch 沿用 §47。元数据属于整个源会话，不受 fork 目标截断影响；其他 session 或原生 subagent 的 data-flow 不得混入。派生来源逐条校验/去重，有损来源累计而不覆盖既有合法来源，并显式标记 data-flow incomplete。

数据流记录按发布 SDK 的严格白名单清洗：call/event identity、inner_call_index、server/source/touched、response/listed 和 mark_sent_by；未知字段丢弃。snapshot 替换记录，增量按原生 identity 去重，非 carried 更新可替换 carried，no_message 只能补真；response 末尾集合按 listed 删除和 response_id 覆盖，保持官方顺序。坏版本/坏记录/显式 incomplete 只设置不完整标志，不能伪造完整来源。fork 输出固定为 data-flow snapshot、必要的 incomplete、去重后祖先与源会话 lineage，重新绑定新 sessionId；不执行工具，不新增 MCP、插件或其他 OOS 能力。

所有元数据和消息共同受文件/行/记录数预算约束；fork 输出仍受独立文件/行/记录数预算和私有原子文件生命周期约束。使用真实 SDK 扩展文件 Oracle，逐项对拍规范化后的完整文件、SDK replay 和恢复 prompt IDs，另补损坏/异会话/增量/清洗/容量及失败清理回归。真实 CLI + 本地合成 API 验证可恢复元数据场景的上下文和连续 rewind。compaction 拓扑与 fold 不在此阶段直接放开，继续明确拒绝，后续单独对照与实现；Daemon 持久 rewind、Pi 和公开 SDK 验收仍为剩余项，timelineRewindOperations 保持关闭。

首轮固定阶段 `0e99691` 的全 Provider 门禁在旧 `recovery_index_bounds_include_rows_without_native_uuids` 失败：该测试要求 8193 条无 UUID 的相同 steer 仍可提供完整恢复证据，并要求晚到的 data-flow-incomplete 为 unsupported。两者与本节新增的原始记录总量预算及已实现 metadata 合同冲突。按本节收紧为所有 typed 行最多 8192 条（即使相邻 IDs 可折叠），metadata 合法时可提供 IDs；晚到的 compaction/fold 仍使整份证据失败。同步更新相关回归，并保留该失败日志摘要后重新固定提交验收，不能将本次失败当作全 Provider 通过。

阶段固定提交 `1bc566d0b192cff44fd15f027809aa9910c2fa9b` 的 10 步门禁全部通过，且源码保持不变：Provider all-targets 26 组/121 项、整个 workspace all-targets 严格 Clippy、fmt、原生探针 build、140 组恢复 ID Oracle、93 组 SDK 文件 Oracle（89 成功/4 按官方拒绝）与目标规划 Oracle；89 份 Rust 文件的完整 metadata/replay/IDs 对拍一致。真实 CLI 三组高级 metadata 场景（工具/数据流来源、suppression/replacement/relocation/latch、不完整来源）各完成两次 rewind 和最终重启，共15次随机回环合成 generation 请求、其他 HTTP 请求为零；原七场景链式回归另36次合成请求与五组 initialize 通过。10 份日志 SHA-256 已独立复核，脱敏证据为 `docs/validation/rp-3h-round31-{stage,native}.json`。本轮尚未重跑全 workspace 测试，不将阶段结果等同最终完成。

只读下一阶段草稿 `target/rp-3h-round31/{compaction-draft.mjs,compaction-draft.json,compaction-notes.json}` 连续两次真实 SDK 对拍通过：30 个已有向量+42 个新增 compaction/fold 向量，共72组（67成功/5上游拒绝）。已确认普通 trailing boundary 与 durationMs=0 micro boundary 行为不同，preservedMessages/Segment 会重写分支拓扑，源文件 raw prefix 截断不足以保证实际上下文；stale boundary 需要从 fork 移除。该草稿不计为 Rust 实现，compaction/fold 仍拒绝；下一阶段先写独立合同再实现拓扑与原生恢复验证。

## 49. 第 33 轮 compact boundary 拓扑与关联回归（实现前）

蜂群采纳 `a87c52f` 已允许普通 compact boundary 与数值 `durationMs=0` 且自身 anchor 的 micro boundary，补齐定点 fork 尾部选择及保留 UUID 重映射；这改变了 §44/§48 之前的拒绝范围。当前 `claude_history` 仍把 compact boundary 当作 unsupported，先把该拒绝用例改为尚未支持的 fold，并显式验证普通 boundary 不破坏完整恢复 IDs。历史阶段结果不自动覆盖该补丁，须重跑关联 transcript/history 回归。

本阶段按真实 SDK `forkSession` 的定点流程扩展现有 Oracle：普通/micro、preservedMessages/Segment、before/at/after boundary、旧分支与 stale boundary、snapshot 覆盖顺序；比较完整规范化文件、真实 SDK replay、发布 manager 恢复 IDs 与源文件不变。定点前缀需按原生 relink 后的保留链选择目标，清除以目标为 anchor 的普通 boundary 的 preserved/postTokens，再剔除会抢占原生 replay 的过时 boundary 及其后代；不把原始文件行序当成实际祖先链。原生图遍历/重连/剔除必须有界、循环安全，文件与元数据预算沿用 §44/§48。仍未核对的 fold 继续拒绝，不能把草稿向量或 inspect 成功算作实现验收。

在本机真实 Claude CLI 与随机回环合成 API 上验证已实现 compaction 范围的恢复上下文和连续 rewind，保留脱敏计数与文件摘要。Daemon 持久 rewind / 子 Agent 退休、Pi、公开 SDK rewind、discovery 通知/终端活动/config/tool policy 和最终三轮性能仍独立待验收，`timelineRewindOperations` 继续关闭。集成主干 `0806364` 已为祖先。

阶段已实现定点前缀后的 preserved 状态清理及过时分支剔除；同一原生 assistant response 的其他片段与关联 tool_result 共同计入 live 集合，避免误删边界及实际上下文。图重连、遍历、剔除与片段合并共享 4194304 工作量上限，循环通过 visited 收敛；预算拒绝不创建目标文件。`claude_history` 3项与 `claude_transcript` 14项通过，包括154组官方 SDK 文件向量（150成功/4官方拒绝）、150份 Rust 文件的 SDK replay/恢复 IDs、源不可变和复杂图预算。Provider all-targets 严格 Clippy 通过，原 manifest unused `paseo-storage` 提示不变。fold 与原生目标别名的完整分支选择仍待后续，阶段不宣告任意 transcript 拓扑或公开 rewind 完成。

另已独立核验 `8c2b2f39574fc0c8610b36e9f9820b9a04e318a3` 固定45步门禁的全部日志 SHA-256：112组769项workspace、严格 Clippy/fmt、26个Oracle、9组SDK/CLI与四组原生门禁通过且源码不变，归档于 `docs/validation/rp-3h-round31-final.json`；此旧结果不覆盖本阶段改动。

初次真实 CLI 阶段已覆盖七场景（普通、segment、messages、micro、旧分支、普通/micro尾部边界），每组初次恢复、重启、连续两次 rewind 和最终重启均成功；共35次随机回环合成 generation 请求，其他 HTTP 请求为零。保留上下文/退休后缀、cut、SDK/manager恢复 IDs、元数据继承、实际身份与所有源文件不变均通过。新增 `--compaction` 原生门禁及 `scripts/rp-3h-round33-verify.py`，固定提交后运行 Provider all-targets、workspace严格 Clippy/fmt、三个 Oracle 和四组原生门禁；本阶段不把全 Provider/Clippy替代全 workspace 测试。

固定提交 `a5cc3b2382da10d2e6fc45a0e4bcf94b4a9d08d1` 的11步阶段门禁全部通过，期间源码保持不变，11份日志SHA-256独立核验一致：Provider all-targets 26组123项、整个workspace all-targets严格Clippy、fmt、探针build、154组SDK文件/140组历史IDs/目标规划Oracle、7组压缩CLI链式场景、3组metadata、7组既有链式及5组initialize。三组带turn的门禁分别产生35/15/36次随机回环合成请求，其他HTTP请求均为零；证据为 `docs/validation/rp-3h-round33-{stage,native}.json`。初次扩矩阵的Rust差分暴露过时边界与同一原生response片段保护差异，均已修复；负零输入序列化为JSON后丢失符号，Oracle输入按实际文件JSON规范化后复验通过，未改变SDK输出合同。

只读核对 bundled SDK 的 `vz/xz/Mp/Pz` 确认：`fold.command` 寻址仅针对 `system/voice_call_talk`；核心steer走 `attachment/queued_command`。本阶段继续有界拒绝未覆盖fold，不实现或宣告语音能力，不将该OOS类型误列为必须开放的核心feature。Daemon恢复事务/原生prompt身份、Pi、新旧公开rewind、其余核心能力与全树/最终性能仍需后续推进。

## 50. 第 34 轮 Claude 原生控制与恢复入场合同（实现前）

先接通公开 rewind 的必要前提：Claude 原生 prompt 身份、完整只读恢复索引，以及 Daemon 在新 receipt 前结算遗留 intent。发布版 `ClaudeAgentSession.toSdkUserMessage` 为每条实际发送的 prompt 分配独立 UUID（不是 assistant message.id、clientMessageId 或 sessionId）；Rust 同样发送 UUID，并在命令成功入原生写队列后报告内部提交身份，不能拿 assistant 响应 ID 冒充用户锚点。接入持久 receipt 时必须经单 writer、run token 和批次关联，保留 client receipt 的防重投身份；没有持久确认的旧 prompt 不得被猜测为已确认。该身份持久接线与私有 fork 的事务合同逐阶段落实并分别验收，不因本轮原生控制通过而开放能力。

`ReadPromptHistory` 复用已有有界 transcript reader / 发布转换器恢复 IDs，走单会话串行 native 控制通道和独立 oneshot，不能在同步 codec 或 Tokio worker 上读文件。仅从 SessionSpec 显式受信的 `CLAUDE_CONFIG_DIR`（或显式 HOME 下的 `.claude`）与 cwd 解析本项目直接文件；不回退宿主机配置、不遍历其他项目目录、不寻找任意同名 UUID。项目名按发布版 UTF-16 非 ASCII 字母数字替换规则；路径无法唯一定位、损坏、未覆盖 metadata、预算超限或 ID 非法均返回 unavailable，绝不提交部分索引。完整 replay IDs 与 fork anchors 仍是不同合同；无原生 turn ID 的 Claude 不伪造 Codex fork index。忙碌、超时、关闭、取消和事件 FIFO 满的控制行为与 Codex 共用现有边界，文件读取在 blocking pool 且独立有界。

Daemon 对带可信 Claude resume 的遗留 rewind，在持久新 user receipt 前准备同一个原生进程，再以完整恢复 IDs 判定 unchanged/applied/unknown；已记录 cut 直接走单 writer 完成，不重新 fork 或读历史。unchanged 放弃预约，applied 退休相同持久边界，unknown/不可读/不完整保留预约、源历史和新 receipt ID；恢复失败须回收进程并释放单进程预算，修复隔离 transcript 后允许同一请求重试。成功后继续发送到刚恢复的同一进程，重启不重复 retirement。测试包括前缀/分歧/空历史/sidechain/相邻与非相邻重复、损坏/预算/符号链接、已知 cut、重启和失败后重试，并用真实 Claude CLI + 随机回环合成 API 补验 runtime 索引与实际写盘 UUID；不消耗外部模型额度。

已完成的阶段验证：`8be8c71` 提交原生 typed history 控制与独立提交 UUID；5 项 runtime 测试覆盖 140 组发布恢复向量、显式目录/UTF-16长路径哈希、坏行/未支持fold/预算/缺失/符号链接/FIFO/隔离根、满事件队列、忙碌、超时和取消，另有 12 项既有 Claude/Codex 回归与 provider 严格 Clippy/fmt 通过。Daemon 4 项新增测试覆盖 18 组恢复边界（5 组 unchanged/applied、9 组 unknown/不可读后重试、3 组已知 cut、1 组缺可信 resume），验证新 receipt 前恢复、同进程续发、原始 timeline 不变、单进程预算回收和重启幂等。真实 CLI 基础链式 7 场景/36 次随机回环合成请求已通过新增 typed history 和实际写盘 UUID 断言；其他 HTTP 请求为零。首次 Daemon 编译受工具 60 秒上限截断后，独立后台重跑 4 项全部通过；不记作测试失败或整树通过。

固定源码后使用 `scripts/rp-3h-round34-verify.py` 串行复跑完整 workspace（`RUST_TEST_THREADS=1`、`-j 1`）、workspace all-targets 严格 Clippy/fmt、当前 Daemon/CLI/probe 构建、五组原生门禁、26 个 Oracle、版本盘点和9组 SDK/CLI门禁。每步记录日志 SHA-256、退出码和耗时，执行前后核对同一 revision 与工作树；实际完成后独立归档本轮证据。该轮完整门禁即使通过也只是本节实现验收，不替代尚未接通的公开 rewind 和最终性能对比。

本节是内部控制及恢复入场阶段，不代表私有 fork 已接入 Daemon 持久 rewind、子 Agent 退休、Pi rewind 或新旧 SDK 公开流程完成；上述门禁及最终全树/性能对比通过前 `timelineRewindOperations` 保持关闭。

## 51. 第 35 轮原生 prompt 身份的持久确认（实现前）

第 34 轮固定 `8a5fce8` 全树门禁未通过：104 组/779 项测试通过后，CLI doctest 编译报 E0463 找不到 `paseo_daemon`，其余 45 步没有执行。独立核验日志摘要后归档 `docs/validation/rp-3h-round34-failed.json`，不得写作完整 workspace 成功；本轮单独复验该构建故障，再于新固定提交重跑门禁。

按 §50 与发布 `AgentTimeline.attachProviderMessageId` / `TimelineProjection.enrichSubmittedUserMessage`，native UUID 补充只改变内部 prompt 身份，不增加公开行、seq、receipt 或广播。Rust 使用每 Agent 私有原子身份文件，在 timeline 同一 keyed lock / 稳定 sidecar 文件锁内验证并提交；文件独立限制记录数、ID 与总字节，用源行 SHA-256 与 turn/seq 绑定并拒绝重复原生 UUID，磁盘读写在 blocking pool。快照固定源文件前缀与身份表版本，旧快照不随补充改变；新快照重放将 UUID 加到对应 source seq 的内部 metadata，保留原始 JSONL、用户 messageId/clientMessageId、指纹、时间及来源范围。损坏、孤儿、错 turn、原生身份冲突与超预算一律拒绝，不发布部分身份或猜测旧 receipt 已获确认。

Daemon 在已持久 receipt 的 run token 下关联准确 turn，仅对同一 turn 中能唯一关联的一条 user receipt 确认 `submitted_prompt_id`，成功后才交给流消费任务；该确认表示 prompt 已进入原生写队列，不宣称已执行/落盘。缺少 UUID 的 Provider/旧 receipt 继续未确认。合并批次含多条 receipt 时一个 UUID 不能冒充多条独立原生 prompt，本阶段保持未确认，公开 rewind 仍关闭，后续须单独补齐批次分组与真实恢复证据。入场失败若已经产生 UUID，也须尝试持久保存实际提交身份；磁盘失败须关闭/join进程且保留原 receipt，不能当新请求重投。所有写命令由单 writer 完成并校验 generation fence，调用者取消不能取消已受理写入。

验收覆盖离线 native 进程的实际 wire UUID 与持久身份相等、客户端请求重试不重复 receipt/发送、重启恢复判定、旧快照固定、JSONL 逐字节不变、补充幂等与冲突、陈旧 token/错 turn、无 UUID 与合并批次保持未知、原子写失败与修复重试；独立 `scripts/rp-3h-prompt-identity-oracle.mjs` 直接驱动发布 AgentTimeline/MemoryBackend，并用真实 `AgentTimelineEntryPayloadSchema` 验证补充前后公开字段不变，Rust 对同一冻结输入逐步核对。测试不连接外部模型或生产路径。私有 fork 的持久切换、子 Agent 退休、Pi 与新旧 SDK 公开 rewind、最终全树与三轮性能仍为后续范围，本阶段不开放 `timelineRewindOperations`。

本阶段初次定向测试发现直接比较内部 projection（包含 providerMessageId）和缺省 feature 的 null/false 口径不当；修正为真实协议序列化后的公开字段比较、feature 不为 true，并重新验证。最终定向 15 项通过：Storage 6 项、原子写三故障注入 1 项、Daemon 身份 4 项及旧 Claude 恢复 4 项；单独 CLI doctest 重建复验通过，原 E0463 未再现。真实 Node enrichment 三步连续 `--write` / `--check` 相等。固定新提交后执行 `scripts/rp-3h-round35-verify.py` 的47步完整门禁（新增身份Oracle），日志摘要/实际结果独立归档后才能宣称整树通过。

第 36 轮执行前核对：`287f8e1` 旧门禁实际仍在 CLI doctest 报 E0463，105 组/790 项测试通过、后续 46 步未跑，不能以单独 doctest 通过替代全树验收。`9c552de` 已调整门禁为先 workspace doctest、再 all-targets、继承调用者 target、统一 `-j 2`，实际新增独立 doctest 后共有 48 步。发现 `scripts/rp-3h-claude-{native,query}-e2e.mjs` 仍硬编码旧 target，可能跨构建图消费探针；先修正两者按 Cargo 语义继承调用者 `CARGO_TARGET_DIR`（相对路径按启动目录解析，缺省保留任务专用磁盘 target），再执行任何原生复验。用带空格的绝对/相对临时 target 中的拒绝式探针验证真实脚本选择，测试不启动真实 CLI、不调用模型；真实 CLI 验证仍需临时 home / 随机回环 API，并记录实际 probe SHA-256。完整门禁显式使用任务指定 target、`CARGO_INCREMENTAL=0`、`RUST_TEST_THREADS=1`；固定 revision、日志摘要和实际结果单独归档于 `docs/validation/rp-3h-round36-*.json`，不能冒称旧 `287f8e1` 的门禁通过。本轮不因构建图修复开放 rewind feature。

第36轮首跑 `98d1b91` 的前置 workspace doctest（9组/2项）通过，但 workspace all-targets 在124组/792项通过后，最后的 vt100 单测二进制 `debug/build/vt100/c1cd0bcb1086eed7/out/vt100-c1cd0bcb1086eed7` 已不存在（exit101，未执行），后续46步未跑。只读核对宿主 `host-disk-guardian` 第545轮 `latest.json`，明确记录该 hash 目录被 `pressure history` 删除，当时本任务状态为 running、target占用24,460,394,496字节，超出20GiB缓存预算；这证明本次删除来源，不追溯断言前两轮 E0463 同因。该状态文件会轮转，归档保留当时提取的脱敏记录与轮次/时间、原门禁日志摘要；单独重建 vt100 1项通过不算整树通过。巡检进程引用检查读取 cmd/cwd/fd/maps，不读取 Cargo 环境变量；运行测试时构建锁会释放，仅设置 CARGO_TARGET_DIR 不足以让独立 target 在进程命令行中可见。修复限于本 worktree：对每个 cargo test/build/clippy 命令同时显式传 `--target-dir` 与同一 ENV target（fmt不使用构建图，保留原命令），新增回归锁定环境与参数一致；不改宿主巡检、预算或服务。固定新提交后从头重跑48步并保留首跑失败证据。

## 52. 第 37 轮门禁收尾与合并批次身份（实现前）

固定 `2d52a01` 的初始 doctest 9组/2项与 workspace all-targets 125组/793项通过，严格 Clippy 因 `timeline_prompts.rs` 的 `single_match` 退出101，其余45步未执行。三份日志 SHA-256 独立核验，保留 `docs/validation/rp-3h-round36-clippy-failed.json`；本轮修正 lint 后重跑，不能把测试通过当作48步门禁通过。门禁默认 target 修正为任务指定磁盘 target，Cargo 构建/测试固定 `-j 1`，继续显式 argv target 供宿主缓存巡检识别。

沿用 §51 的单 writer / run token，补齐一次原生 prompt 对应合并队列多条 receipt 的身份。只对同一 turn、同一 provider、源 seq 连续、仍活跃且有不同非空 client/message IDs 的完整批次原子确认；每行保存相同 native UUID 和显式批次首 seq，禁止跨批次、跨 turn 或部分绑定复用 UUID。旧单条 sidecar 无新增必填字段。所有原 receipt、源 JSONL、公开分页、seq/epoch 与防重投身份保持不变，旧快照固定旧身份；失败/取消遵守既有原子持久及 writer fence 合同。

发布 `provider-history.js` 明确允许 bundled rows 各持有独立 clientMessageId 并共享 provider ID；发布 manager 的恢复 ID 读取则折叠相邻相同 ID。因此 Rust 恢复判定须把带显式批次证明的完整 receipts 视为一个原生 prompt，恢复 cut 落在整个批次边界；不能把未知重复 ID 也全局去重、把批次中间一条当作独立 native prompt，或在 `after` 保留批次首条却错误退休其余已保留成员。独立 Node Oracle 同时核对逐 receipt enrichment、真实 manager 相邻 ID 读取、规范化后真实 timeline 的 judge/cut 和 provider-history 批次合同，明确不把发布 helper 直接接收未展开 raw IDs 的歧义当成已支持语义。

验收包含2/3条合并批次、重复确认、不同批次/turn的UUID冲突、部分/伪造组拒绝、原子写故障与取消、旧快照与原始字节不变、重启恢复 unchanged/earlier prefix、落在批次内目标的完整退休边界、真实离线 native 队列仅一次发送及客户端重试不重投。私有 fork 的 Daemon 持久事务、子 Agent 退休、Pi 与公开 SDK rewind 尚未接通，`timelineRewindOperations` 继续关闭；最终全树/SDK/CLI/Relay与三轮性能仍按独立门禁验收。

阶段实现通过存储13项单测（含单条/批次各三个原子写故障点）、6项独立批次回归、既有身份/退休/rewind的19项集成回归、Daemon 5项身份测试（含真实离线native三receipt一次发送、逐条防重投、unchanged/earlier prefix重启恢复）和整个workspace all-targets严格Clippy/fmt。新增Node Oracle三组批次133项judge/97项cut逐项匹配，明确按原生批次规范化的口径。初次编译的Rust 2024 peek引用模式错误已修正并重编译；不把它写作通过。门禁新增批次Oracle及末尾workspace doctest，共50步，固定提交后从头执行；完整结果和日志摘要实际收尾后单独归档。

固定 `e7322bb658761ac51ed7cb1260fd75ac00d2a068` 的50步完整门禁已在第38轮实际结束且独立复核：workspace all-targets 126组/800项（零失败/忽略）、前后两次workspace doctest各9组/2项、严格all-targets Clippy/fmt、构建、28个Oracle、9组SDK/CLI及5组Claude原生门禁全部通过。50份实际日志SHA-256、同一probe/CLI摘要、源码未变和两版Relay互通测试名均核验；原生29场景共100次随机回环合成generation，其他HTTP为零。证据独立归档于 `docs/validation/rp-3h-round37-{final,native}.json`，不覆盖此前失败证据，不替代尚未完成的公开rewind和最终性能。

## 11. 第 4 轮队列实现前合同

对照 `agent-messages/{delivery,internal/queue-state}.js`、`session/agent-queue-source.js` 与 `sync/{memory-collection,versioned-collection,handler}.js`：现有 Rust 的进程内 FIFO 缺少公开 ID/入队时间、磁盘记录、held/dispatching 状态及同步版本；且 Stop 会清空队列，与新版 Node 保留并暂停相冲突。本阶段先修正这些差异。每个 Agent 独立串行修改、分片索引；队列保存成功后才确认，先持久化 dispatching 再将提示词交给 Provider，持久 timeline receipt 成为防止重投的依据。重启对 dispatching 项按 receipt 核对；不确定或未提交的项保持可见而不静默丢弃。队列文件私有、原子替换、磁盘操作使用 blocking pool；沿用有界队列容量，满队列明确拒绝。

撤回返回真实原项；已 dispatching 拒绝。提升目标时放行 0..target 的 FIFO 前缀，保留后缀；interrupt 停止当前进程但不删除后缀，steer 在 Provider 无实时引导能力时按上游降为等待，不伪造 dispatch 成功。Stop 将待发送项标记 held；新提示或 promote 可恢复；archive 明确清理。既有“cancel 清空”的本任务相关回归需更新为保留/暂停并验收手动撤回。

同步集合区分入队 seq 与值版本 seq，epoch/afterSeq、snapshot/changes、future/expired cursor 和变更去重按 Node 合同；item 与 meta 共用版本计数，删除记录有界保留，订阅先 ACK 后连续 prevSeq 更新，连接关闭/释放后停止推送，慢观察者只关闭自身。通用 ownedSubscriptions 未完成时仅按 legacy family 处理，不宣告全局 ownedSubscriptions。`agentMessageQueue` 仍须真实官方 SDK 列表、观察、撤回、提升和离线 Provider 生命周期通过后放行；尚未完成的阶段不放行。


第 3 轮真实 SDK 反例发现：`observeConnectedClients()` 使用通用 OwnedSubscriptions，而当前 `ownedSubscriptions=false` 时 SDK 的 LegacySubscriptions 不路由 `daemon.clients.changed`、也不发送这类 release。该上游 SDK 行为是本树通用订阅集成尚未完成的实际前置，不可通过虚报 ownedSubscriptions 规避。因此本阶段 **不宣告 connectedClients**，真实 SDK 仅验收列表/元数据/聚合/重连，观察/释放以原始严格协议对 Node/Rust 差分；通用订阅完成后须补跑 SDK 原始观察流程才能放行。无外部阻塞，后续在本任务继续实现。`sanitizeClientDisplayText` 的 Node `.slice()` 可以截断代理对；Rust 继续保证合法 UTF-8，并按 UTF-16 code-unit 计数截断到最近完整字符，与第 2 轮记录的上游字符串边界约束一致。

第 3 轮开始核对上游 `websocket-server.js`，发现上一轮未完成的客户端草稿在最后一个 socket 断开时立即删行，与 Node 的 90 秒重连宽限不符，且 authMethod 不能仅根据输入凭据类型判断（无密码时错误凭据仍按 unprotected 准入）。实现前修订合同：使用准确的准入结果分类；同 principal/trustScope/clientId 保留稳定 sessionId/connectedAt，宽限期列出 socketCount=0，重连刷新元数据并取消过期，统一有界清理任务；默认排序为当前会话、活跃会话、connectedAt。HTTP User-Agent 仅用于上游规定的显示字段回退，不保留任何认证头；Relay 不伪造远端 IP。订阅 ACK、更新和释放在连接级短锁内排队，防止释放后再次推送；保留 Node legacy 单槽替换语义并隔离慢观察者。

第 2 轮目录阶段 `3d6deb5` 后，真实 v0.21 SDK + CLI 对 Node 与 Rust 各 8 项目录用例/1 项 CLI 通过，放行 workspaceArchiveList / archivedAgentsFilter；严格 Protocol/Daemon/CLI all-targets Clippy 通过。新的客户端阶段合同：按 principal/trustScope/clientId 聚合 socket，使用分片短锁与 RAII 注销，当前会话先排、CLI/MCP 仅默认隐藏其他内部会话，observe 返回可释放的服务端订阅 ID。连接身份仅保留脱敏元数据和 authMethod 分类，严禁保留认证材料；hello clientInfo/appVersion 需完整验证和控制字符/Bidi 清理；本地 TCP、IPC 和 Relay 传输来源必须真实。断开、重连、多 socket、不同 trustScope、订阅释放和慢观察者均需反例测试后再宣告 connectedClients。此阶段不扩展权限策略，沿用既有 owner admission。

## 53. 第38轮私有 fork 的可持久 prompt 身份映射（实现前）

§52固定门禁独立归档后，先落实Daemon持久fork所需的原生身份证据。现有fork会重映射UUID，源receipt/原JSONL不能改写；若仅保存新handle与cut，下一次rewind和unknown恢复仍引用旧UUID。PreparedClaudeTranscript应在同一个blocking准备任务内，从实际生成的完整目标行按§47发布转换合同计算目标replay IDs，再用本次实际UUID映射建立source→target prompt映射；保留源sessionId以供调用方校验，不按列表位置猜配、不透传任意祖先别名。queued_command的source_uuid按真实保留节点重映射，外部source_uuid未重映射时保持自身；只包含目标实际replay的prompt，synthetic/meta/sidechain/compact-summary/progress及被裁剪后缀不得冒充保留prompt。映射必须覆盖目标replay、单个source不能指向不同目标；不完整/歧义/预算超限在创建目标文件前拒绝。

fresh无文件/无保留prompt，仍记录来源session身份，映射为空；prepared Drop/commit的私有文件生命周期不变。连续fork每次只映射当前源，不追溯改写上游原始消息，也不把映射当公开协议字段。对真实发布SDK的线性、queued本地/外部、重复replay、分支/progress/compaction及连续fork建立独立Oracle，逐项比对Rust生成映射、完整target replay IDs、源逐字节不变与文件清理。沿用154组文件/150组真实SDK回放和原生CLI回归，定向Provider测试、workspace严格Clippy/fmt通过后固定提交。Daemon多文件redo、fresh持久启动状态、子Agent退休、Pi/公开rewind及最终性能仍独立待完成，本阶段不开放timelineRewindOperations。

阶段定向实现通过：PreparedClaudeTranscript增加来源session身份、完整实际目标replay IDs与只映射本次保留prompt的有界映射；先验证完整覆盖与单射，再创建目标文件。独立发布SDK/转换器/manager Oracle覆盖160场景各两次fork（320次），原154个文件向量与150份Rust文件SDK回放保持通过；fresh空映射、歧义在落文件前拒绝、4000条长身份独立字节预算及源不可变回归通过。Provider全目标初跑27组/132项通过，随后新增独立预算测试单项通过；固定提交后再跑当前全部Provider、workspace严格Clippy/fmt、探针构建与原生回归，证据独立归档。完整门禁增加rebind Oracle，后续共51步；不能把e7322bb的50步结果冒用于本轮新实现。

固定 `e387d7dfc7b0173980a9d69aa6a79f885b3cb6ce` 的14步阶段门禁已从头重跑完成，独立核验14份日志SHA-256与源码未变：Provider全目标27组/133项（0失败/忽略）、workspace all-targets严格Clippy/fmt、探针构建、5组原生门禁、rebind/history/fork/rewind四组Oracle、消费者3项回归全部通过。rebind矩阵160场景/320次SDK fork，原生29场景100次随机回环合成generation、其他HTTP为零。初跑所有功能步骤退出0，但末尾clean检查发现消费者Python回归产生未跟踪的 `scripts/tests/__pycache__/`，整体失败已单独保留；仅移除生成缓存，重跑环境增加 `PYTHONDONTWRITEBYTECODE=1` / `python3 -B` 后clean检查通过，未修改跟踪源码或降低断言。脱敏证据为 `docs/validation/rp-3h-round38-{first-failed,stage,native}.json`。本阶段没有重跑全部workspace测试或SDK/CLI/Relay总门禁，不能以阶段通过代替最终51步验收。Storage不可变身份generation/control redo、Daemon持久fresh与fork事务、子Agent退休/Pi/公开rewind、其余核心语义与最终三轮性能仍待完成。

## 54. Storage 不可变控制代次与 marker redo 恢复

控制文件中的每次持久状态变更必须递增一个单调 `generation`；读取/快照获得的 generation 标识该控制状态，不因 JSONL 普通追加改变。旧控制文件缺少字段时按 generation 0 读取，后续成功原子提交迁移至 generation 1。marker redo 必须绑定提交它的 generation；加载时拒绝 generation 不匹配或孤立 redo，恢复只允许对该 generation 对应的精确 marker 行幂等重放，冲突的完整历史不得覆盖。控制文件原子 rename 是提交点：rename 前故障保留旧 generation 与旧状态；rename 后故障返回错误但重开须识别新 generation、恢复 redo 并只产生一个 marker。redo 在提交完成前保留，清除 intent/redo 的提交再次递增 generation。验证覆盖旧格式读取、单调代次、rename 前后故障、部分 marker、重复重开/恢复、完整冲突行保护及原 control/history 字节保留；仅使用临时 home，不触及生产数据。实现限定于 `paseo-storage`，不开放 Daemon/SDK rewind 能力。

## 55. 第39轮 Claude fork 不可变身份代次与持久 redo（实现前）

沿用 §53 的实际 prepared 文件映射和 §54 的 control generation，先交付 Storage 内部事务，不开放公共 rewind。首次 fork 将旧 `prompts.json` 的已确认 receipt 身份冻结进私有不可变文件；control 只引用该文件的 generation 与 SHA-256，文件名由受限数字/摘要推导，不接受任意路径、不扫描目录。文件写入及目录 fsync 在 control 原子 rename 之前完成。后续 prompt 确认复制当前身份代次并提交新引用，不能退回旧 sidecar 丢弃已切换 UUID；尚未发生 fork 的旧 home 保持原 sidecar 读写兼容。每份文件沿用8192身份/4MiB独立预算，读取拒绝非普通文件、symlink、FIFO、错误摘要或代次；旧快照固定原身份 Arc。

原始 receipt 确认与当前原生 UUID overlay 分离：确认仍验证 raw row 指纹/turn，overlay 另验证 raw 指纹与原始已确认/导入身份。允许没有 turnId 的导入 prompt；不改 JSONL、messageId、clientMessageId、turnId，也不把目标 UUID伪造成原始 receipt 的确认身份。候选只映射最近 marker 后、cut 前仍活动的 prompt，批次必须完整且同 UUID；source→target 映射需完整覆盖这些 prompt，目标 replay 顺序逐项相等，未知/未确认/错序/额外映射拒绝；相同源ID在导入历史非相邻重现时保留真实replay顺序，只以完整映射证明同一目标身份，不据此伪造receipt批次。连续 fork 每次核对当前源身份，再把 overlay 压平回原始指纹，不能沿用祖先 UUID猜测。

新增内部 Claude rewind 提交：输入固定 source/target handle、fresh、cut、expected head/control generation 与 prepared 映射；先验证 source/target provider/cwd/不同session、fresh空映射、cut/投影/预算，再落不可变身份文件，最后 control 同次提交 cut、身份引用及 fork redo。redo保存源/目标handle、fresh、退休起点和请求摘要，绑定提交代次。提交前失败源状态不变；提交后错误必须重读 control 后前向恢复，不能 abandon 或替换 cut。同一intent/相同输入重试幂等，不消耗新代次；陈旧输入拒绝。后续 Daemon须先修复 AgentRecord 的目标resume/fresh，再调用退休完成；Storage退休提交同次清 intent/redo、保留身份引用，不能依据重映射后的UUID误解析旧cut。本阶段仅提供该基础，不宣称已接通多文件Daemon恢复。

验证覆盖旧home迁移、导入/receipt/合并批次、两次fork后再确认新prompt、旧快照/原始字节不变、跨store竞争、提交点前后故障/重开/幂等、损坏或缺失身份文件、预算与marker/退休边界。真实prepared文件映射直接接入Storage的独立测试，其fork原语另由160场景/320次SDK Oracle差分验收，不用映射自身生成预期。通过定向Storage/Provider/Daemon消费者及workspace严格Clippy/fmt后提交阶段成果；最终workspace/51步总门禁及三轮性能仍须另跑，`timelineRewindOperations`保持关闭。

固定 `5939a38`（完整 SHA 见阶段 JSON）的11步门禁已通过，独立复核11份日志SHA-256及源码未变：Storage 17组94项、Provider 28组134项、Daemon消费者1组177项，共46组405项，0失败/忽略，workspace all-targets严格Clippy/fmt与6个Oracle全部退出0。首轮 `7ead3d2` 在同样405项测试通过后因新增测试single_match写法严格Clippy失败，修复仅改为if let、不更改断言；首次失败与完整重验分别保存在 `docs/validation/rp-3h-round39-{first-failed,stage}.json`。该阶段仍不替代最终workspace/SDK/CLI/Relay和性能验收。

## 56. 第40轮 Daemon 单 writer 的 Claude fork 恢复与 fresh 持久启动（实现前）

沿用 §§53–55 的 prepared 文件/不可变身份/control redo，新增内部单 writer 命令接管 `PreparedClaudeTranscript` 的所有权；命令进入有界队列后，即使响应接收方取消，文件也必须保留到提交结论确定。对提交错误重读 control：确认为本目标 redo 时提交文件所有权，明确未提交才由 Drop 清理；无法读取 control 时保留文件并返回错误，不删除可能已提交的目标。每个成功/不确定 control 变更后失效 writer 快照，重新加载实际身份视图，再做 AgentRecord 修复与退休。进入命令前须验证 Agent idle、非归档、source provider/cwd/UUID 与 prepared 来源一致；禁止运行期间、跨 cwd 或旧 source 提交。

服务启动在 manager cell/Provider/外部入口建立前结算已提交 Claude redo；运行中重试使用同一 writer 流程。先完整 snapshot/replay 验证身份引用与源 head，再原子修复 AgentRecord 的 `providerResume` 为 target；当前记录只能是 redo 的精确 source 或精确 target，其他 provider/cwd/UUID/fresh 状态拒绝，保留 redo。修复保留标签/元数据/用户配置，清理旧 importedHandleId 与原生 controls/runtimeInfo/sessionMetrics。记录落盘后才完成一次退休和同次清 redo/intent；原 JSONL、源 native 文件、旧快照均不改。失败后继续向前恢复，不能 abandon、更换 cut、重复 fork 或补投 prompt。启动恢复不启动 Provider、不消耗模型额度；公共 rewind 仍关闭，子 Agent 退休另行验收。

fresh target 在同一 AgentRecord 写 `providerFreshSessionId`，严格绑定 Claude target UUID/provider/cwd；首次实际启动使用 `--session-id`，无源 resume、不预建空文件。若进程已建目标 transcript 但持久 fresh 标记尚未清理，重启仅在受信 home/cwd 的精确目标文件完整有界可读时改用 `--resume`，防止二次 `--session-id` 冲突；missing 使用 fresh，symlink/非普通文件/损坏/超预算拒绝，不扫描其他目录。原生 persistence 只允许与 fresh 目标一致，且仅在目标 transcript 已可恢复时清标记；仍无文件则保留标记，避免 initialize 先于落文件的崩溃窗口。普通 persistence 更新继续受 run token 栅栏。切换 Provider 必须清掉 fresh 字段，不可把 Claude 身份带到目标。

验收使用隔离真实 prepared 文件与离线 native peer，覆盖普通/fresh、两次 fork、writer/启动恢复、目标重复恢复、错 provider/cwd/UUID/fresh 拒绝、AgentRecord 写失败及修复重试、调用方取消、control 提交前后不确定结果、一次退休/旧快照固定/原字节不变；fresh 首 prompt/已落文件但未清标记重启/错身份回收/后续确认写入不可变代次均须验证。Storage 故障回归与真实 CLI 随机回环 API 门禁按独立阶段保留，不以本轮定向测试冒充最终全树/51步/三轮性能通过。`timelineRewindOperations` 保持关闭。

## 57. 第41轮 fresh可恢复证据与连续fork验收（实现前）

`7160140`已完成§56接线；其源码未变的Daemon全目标53组435项测试、workspace all-targets严格Clippy及fmt已通过。现有解析器为了匹配发布SDK，会忽略坏JSON和无类型记录，因此“文件存在且read成功”本身不是fresh可以安全改用resume的证据。本阶段收紧仅用于fresh恢复的探针：精确UUID文件必须在完整有界读取后至少含一条被验证的主链user/assistant消息（带对应role/content和精确sessionId）；空、全坏行、仅metadata/未知记录/sidechain、外来session及缺少消息体均拒绝。文件不存在仍允许保留fresh身份首次启动。普通历史读取保持发布SDK的忽略坏行合同，不改其Oracle预期。

Daemon补测已有目标文件但fresh标记尚存时真正重开dispatcher：必须只启动同UUID的resume，保留原始timeline和旧native源、完成后清标记；启动输出错身份必须回收进程并拒绝新receipt/新prompt。补测两次真实prepared fork在同一writer与中间dispatcher重启后的连续提交：每次用当前UUID映射、各一次退休，旧快照/JSONL/所有源文件逐字节不变，后续prompt确认进入最新身份代次。运行中或已归档Agent拒绝提交并清理未接管目标文件。固定阶段门禁在干净提交上串行执行Daemon/Storage/Provider消费者、workspace严格Clippy/fmt及6个Oracle，记录实际日志摘要和测试计数。上述为内部恢复阶段，不代替子Agent/Pi/公开SDK rewind或最终性能验收。

固定 `357c88b5d0f64184c0e7de66512ff779b1075433` 的14步阶段门禁已完成，独立核验全部14份日志SHA-256、revision及源码未变：Daemon 53组438项、Storage 17组94项、Provider 28组134项，共98组666项（零失败/忽略），workspace all-targets严格Clippy/fmt、probe构建、两组原生Claude及6个Oracle全部通过。原生两组共50次随机回环合成generation、其他HTTP为零。证据为 `docs/validation/rp-3h-round41-stage.json`；它不替代最终workspace与51步总门禁。

## 58. 第42轮 Pi 同文件原生树回退与客观验证（实现前）

蜂群#8的统一rustc探针把metadata输出到 `/dev/null`，rustc尝试在 `/dev` 创建临时rmeta而无权限，四候选因此未进入行为验收。本轮只将探针输出改为普通用户私有临时目录中的 `probe.rmeta`，不提权、不改变候选源码或槽位rlib。对候选A `75a17a6c6f468116acbe9a0110990129a8ffe5c7` 的同一库重新探针成功；另由本worktree独立运行Rust驱动真实Pi，八个基本场景的精确目标、首条、分支、连续回退、缺失及空白目标拒绝、追加式marker和同文件同身份重开均通过。该结果只是采纳基础，取消/错误导航与当前target重建仍须补验，不能以候选自报或Node-only Oracle替代Rust验收。

新增 `PiSessionControl::rewind_conversation` 内部控制，在persistent actor空闲且没有pending RPC时独占原生I/O；忙碌明确拒绝，不消费现有turn事件。私有0600临时extension随actor持有并在进程关闭后清理，不改变one-shot/catalog启动。目标必须是完整精确的原生user entry ID，不trim、不以assistant/custom entry代替。通过extension command调用 `ctx.navigateTree(targetId,{summarize:false})`，确认 `cancelled` 为false且实际leaf等于目标parent后，才在同一session文件追加 `paseo_rewind`。树导航被其他extension取消或改到错误leaf时不得写marker或报告成功。首条回退到root、旧分支定位、连续回退及同一目标再次回退均按实际Pi树语义验证；原始文件prefix逐字节不变，sessionId/nativeHandle不变。

RPC prompt ACK只表示命令接收；actor须等待带本次requestId的extension结果，忽略其他请求的确认。超时/坏确认/进程退出/close中断视为不确定并回收进程，不将ACK算作回退完成或复用未知进程。受理后的控制与后续send串行；调用者放弃结果不会使已受理操作重投。使用离线peer覆盖关联确认、busy/FIFO、超时与close回收；真实Pi仅加载隔离合成history，不发模型prompt。发布v0.21 adapter独立产生基本结果，Rust driver输出通过真实Pi get_messages及发布transcript reader复核，取消/错误leaf单独按本节更严格的不误报合同验证。

本阶段只交付Provider内部Pi能力及可复现门禁，须通过Provider all-targets、workspace严格Clippy/fmt与实际Pi差分后固定提交归档。Daemon持久intent/原生ID捕获/恢复/子Agent退休与新旧公开SDK rewind仍独立待完成，`timelineRewindOperations`保持关闭；不得由此宣称最终workspace/51步/三轮性能已通过。

初次定向验证：Pi会话13项、Provider全目标29组138项（零失败/忽略）通过；第一版真实Pi门禁12个发布adapter差分与3个Rust守卫场景通过，原始prefix/同文件身份/marker/直接Pi get_messages重启均核验。随后补强取消结果必须核对旧leaf未变，并新增取消钩子先写入状态的第4个守卫；所有最终源码仍须固定SHA的9步阶段门禁重新验收。未经持久导航确认的原始错误消息不返回上层，以静态错误避免泄露extension诊断。

固定 `c63b789dd3f152ff50b08e31e80406850d5a13e6` 的9步阶段门禁已完成且源码未变：Provider 29组138项、Daemon消费者1组186项，共30组324项，0失败/忽略；workspace all-targets严格Clippy/fmt、Pi rewind/preparation探针build、真实Pi回退/准备与既有rewind Oracle全部通过。真实回退包含12组与发布v0.21 adapter差分和4组额外守卫，两个未知leaf场景均无rewind marker且回收进程；16场景均用独立Pi get_messages重启复核上下文，未调用模型。9份日志SHA-256、实际probe SHA与完整原生结果已独立核验，归档 `docs/validation/rp-3h-round42-{stage,native}.json`。原manifest unused paseo-storage提示仍是Cargo提示，不属于严格Clippy诊断；本阶段不计为完整workspace/51步总验收。

只读下一阶段核对发现：`ProviderRuns::prepare_pi`尚无pending rewind结算，`send_prepared`的Pi分支仅等prompt ACK、未绑定真实user entry ID；需沿发布extension的原生message对象关联捕获精确ID，不能以发送文本/assistant ID/列表尾项猜测。Pi只读恢复应返回完整活动branch IDs（不是全树targets），沿用有界/不可读拒绝及旧空历史unknown合同，再接入新receipt前恢复和同进程续发。子Agent参考草稿10场景已重复Node验收，但Rust子描述符/历史/retirement仍未实现，结果仅在忽略目录保留。配置/工具策略及script tunnel仍按§4/§8明确未完成，不因纯helper Oracle通过而宣告features。

## 59. 第43轮 Pi原生prompt身份与完整恢复入场（实现前）

延续§58，Pi私有extension在原生user `message_end`保存该message对象，在assistant `message_start`/`turn_end`/`agent_end`后以引用相等查找SessionManager已落盘entry。只输出精确ID，不输出文本/路径/凭据；不从文本、assistant ID、最后一条或全树顺序推算。一个actor只允许一个主prompt活动，首个精确捕获通过该turn独立watch交付（控制与stream背压分离），其余steer user不改写主receipt身份；原生user落盘与捕获均先于terminal。没有捕获时保留未确认，不伪造身份。Daemon在接收stream时先经run token/turn关联的confirm_prompt持久绑定，再发布正文/终结；保留原始receipt/clientMessageId与JSONL。ACK仍只表示接收，不当作entry身份。

Pi完整恢复从精确session_file只读获取活动ancestry的user IDs，不能用全树targets或get_messages裁剪后的model context。异步接口在blocking任务中完整有界读取：普通文件、O_NOFOLLOW/O_NONBLOCK、精确sessionId/cwd/header版本、16MiB文件/1MiB行/8192节点、单ID1024字节；拒绝损坏JSON/重复ID/活动链缺祖先/环/不合法消息，不修改native文件。沿用发布v0.21 transcript reader对ID-less title后新root、model_change、branch/compaction/custom rewind marker的选链规则。legacy缺可靠树身份不能作为恢复证据；空完整history仍按Storage现有unknown合同处理，不能猜成root成功。解析器只为内部恢复，不替代公开history显示实现。

Pi有pending rewind且已有providerResume时，必须在admit_batch/新receipt之前准备同一文件/身份、核验完整history并经单writer Judge/Complete结算，再复用该进程续发。已知cut可直接Complete，不重新读取history、不重投原生rewind；unknown/不完整/错身份/不可读保持intent和全部原始行，回收进程并返回静态冲突，释放单进程预算后允许修复证据重试。不得把其他Agent或旧provider分段的ID当成证据。

验证包含真实Pi与发布reader/adapter的活动分支差分，以及随机回环合成模型API驱动的精确entry身份（重复文本、其他extension改写、steer及无真实外部流量）；离线peer独立覆盖ACK前后捕获、饱和stream、无捕获/错frame、损坏/超预算/特殊文件、known/unchanged/applied/unknown及dispatcher重启。固定提交后串行跑Provider/Daemon消费者、workspace严格Clippy/fmt和Pi原生/既有Oracle门禁，记录SHA与脱敏摘要。子Agent持久历史/退休、公开SDK rewind、其余配置/策略语义及最终workspace/SDK/CLI/Relay/三轮性能仍待独立验收，timelineRewindOperations继续关闭。

固定`909bb15bdd5ba49c08edb17de1652bee5592b772`的12步阶段门禁通过：Provider31组142项、Daemon消费者1组189项，共32组331项，workspace all-targets严格Clippy/fmt、3组真实Pi流程和2个Oracle通过；12份日志和2个probe摘要独立核验，证据`docs/validation/rp-3h-round43-{stage,native}.json`。真实身份3组/14次回环generation、其他HTTP为0；回退12差分/4守卫新增完整branch IDs验证。此结果仅绑定该SHA，不替代后续保护修复或最终全树验收。

收尾只读复核发现Pi的SessionManager会在加载v1/v2时自动迁移并重写源文件；若仅在启动之后严格读取，会在拒绝旧格式前已改变unknown证据。实现前补充收紧：未结算且cut未知的Pi恢复先在启动进程前完整只读验证精确文件，再由新actor再次读取并结算；恢复证据仅接受无需迁移的当前v3（v2与v1均静态冲突），不能允许native启动把不可靠旧格式变成“已验证”格式。known cut仍跳过history不重查。前置拒绝不得启动进程，原始文件/intent/receipt逐字节保持；修复为v3完整证据后，同一进程预算继续可用。补测legacy/malformed/缺祖先/重复ID等在启动前拒绝，空/分歧完整v3仍走原unknown Judge合同。公开feature保持关闭。

阶段修复`dc7b80a`已完成：未知cut在任何Pi进程启动前调用同一有界v3 reader，再在actor内重新读取；Daemon3项恢复回归覆盖9类证据，Provider2项全历史回归通过。该定向结果不冒充固定SHA全树门禁。

## 60. 第44轮 Provider子Agent持久基础与同提交退休（实现前）

对照v0.21.0发布`ProviderSubagentStore`与`AgentTimeline.childrenSpawnedBy`，先交付Storage内部基础：每个父Agent的描述符、各子历史与退休墓碑共享该父的keyed transaction及稳定sidecar锁，不设全局锁。描述符按观察顺序保存；省略字段保留旧值、显式null清除，createdAt不变、updatedAt取本次事件，status缺省沿用或running；历史先到可创建无描述符child。历史导入先固定已持有ID集合（含退休/无描述符），整批跳过这些ID，避免覆写已持有历史。remove删除非退休child的描述符和历史（不存在也返回remove），退休child remove/upsert/timeline/import均不落盘且不能复活。父ID/childID完全隔离，childID只作数据，不拼接路径。

持久形态为每父不可变child bundle（描述符、原始行、独立epoch、退休事实），由control中的generation/SHA-256引用唯一提交；不扫描未引用文件。bundle限16MiB、1024 child、总8192源行、单行沿用4MiB上限，完整验证及投影候选先于control原子提交，明确拒绝超限/损坏/特殊文件/错误摘要，不降低既有父timeline预算。读取持有不可变Arc；旧snapshot在新upsert/remove/retirement后保持原内容；每次读写均在blocking pool，取消已受理调用不释放事务锁。未引用prepare文件不构成提交事实。

父rewind从实际退休的投影工具锚点按callId+provider选root（原行省略provider时按发布语义匹配任意provider），再按观察顺序反复扩展parentSubagentId后代；prefix工具被晚更新不因更新seq越过cut而误退休，跨provider同call隔离，孤儿/无root环不受影响。先准备带墓碑且保留全部子历史的新bundle，再与父retirement/清intent一起control rename提交。写入前失败保留父/子状态；control提交后不确定错误只读恢复已提交事实，不能重复退休。后续Daemon消费/推送、Provider原生事件与新旧SDK公开rewind另行接线验收，本阶段不宣告feature。

独立Oracle从发布模块实际生成至少10场景描述符/导入/退休矩阵；Rust逐项对照，补timeline-before-descriptor、显式null/省略、provider-less工具、重开/固定旧快照、跨store竞争、取消、三处原子提交故障与坏引用/预算。阶段通过后提交固定SHA，串行Provider/Storage/Daemon消费者与workspace严格Clippy/fmt；最终全部workspace、SDK/CLI/Relay和三轮性能仍独立待验收。

初次阶段实测：发布Node17场景与Rust描述符/历史/退休ID顺序逐项一致，Storage全目标18组101项、workspace严格Clippy/fmt通过；随后新增两项取消父退休及迟到子事件竞态，5项child故障/预算/取消回归全通过。初次历史对拍误把Node `readRows`的投影结果与Rust原始行比较，失败保留在忽略目录；修正探针为同一公共投影层后17场景完整重跑通过，不改Oracle预期。本轮引入的snapshot固定child Arc，control提交同时更新父退休与子墓碑/退休ID顺序，原始父JSONL和子历史保持不变；Daemon接线尚未开始，不能冒充公开SDK通过。固定SHA14步阶段门禁脚本为`scripts/rp-3h-round44-verify.py`，完成后独立归档摘要。

固定 `822458765c4619362934a4fbbeaa1493e6ac7a79` 的14步门禁已独立核验：Storage18组103项、Provider31组142项、Daemon消费者1组189项，共50组434项，零失败/忽略；workspace all-targets严格Clippy/fmt、两组Pi原生流程和5个Oracle通过。14份日志及2个实际probe SHA-256逐一复核，身份流程3组14次本地generation/其他HTTP零，回退12差分/4守卫，child Oracle17场景。归档 `docs/validation/rp-3h-round44-{stage,native}.json`；不替代最终全树/SDK/CLI/Relay/性能验收。

## 61. 第45轮子Agent公开持久读取与客观复验（实现前）

蜂群#9四路均因截断的shell字符串而未执行验证，不能当作实现失败或成功。候选A `4911ac4e5c9b135908443957513397161bc5d423` 为53行列表路由/回归补丁；原候选工作树已清理，本轮在当前任务worktree采纳该提交并以任务指定target重建，用完整独立 `.mjs` 脚本直接执行Node Oracle/真实WebSocket对照，禁止再执行截断的 `python -c` / `minimal_repro`。归档结果必须绑定实际HEAD、daemon摘要、完整复现源码摘要与命令参数，保留原客观验收未运行的结论。

`agent.provider_subagents.list.request` 读取持久子描述符，按发布v0.21.0的typed envelope返回请求ID、父ID、列表与nullable error。已归档父仍可读；缺失父/internal父按发布文案拒绝，持久读取错误只返回静态脱敏信息。列表必须复用Storage的排序和退休过滤，不用空列表伪造成功；重开dispatcher仍返回同一结果。缺少原生事件/推送/历史回放接线时，`providerSubagents` 与 `timelineRewindOperations` 均继续关闭。

后续本轮若推进子历史公开分页，先对照发布 `handleProviderSubagentTimelineRequest` 的direction/limit默认值、投影字段、游标/epoch复位、descriptor可见性及旧连接升级提示，再使用同一有界投影内核读取。退休或无descriptor的子history只能内部保留，不能经公共RPC泄露。仅有列表/分页不宣告子Agent完整feature；Provider原生事件、writer fencing、session.events所有权推送和公开rewind继续单独验收。所有验证使用临时home、离线Provider和随机回环端口。

列表阶段 `d1d8cc7` 采纳A补丁、`86f93cc`补完整验证入口：3组真实WS响应与官方handler相等，14项Daemon目录/timeline回归通过。分页Oracle通过发布request/item schema后调用真实handler，冻结7类父/child状态×25查询×modern/legacy共350响应；无能力连接只显示升级提示，notification过滤发生在选页/游标计算之后。Rust对拍还从重开的归档父读取，并驱动随机回环SessionServer跑50页WS与两个未经修改的SDK列表/feature guard。`projectedSubagentTimeline`未开放，SDK公开分页应按发布实现拒绝；直接wire分页是待后续完整feature验收的底层入口，不能绕过SDK门控后宣称该feature通过。首次编译的私有字段模块归属、夹具notification缺level、绕过schema的retirementCount及缺失child的测试epoch映射错误均保留失败日志，修复测试/入口后须重跑固定门禁，不更改合法wire预期。

固定 `1a3841dc63e0593fab994f7cdb5a715f634f7d22` 的公开读取14步已独立核验：workspace all-targets 132组849项（0失败/忽略）、前后doctest、严格Clippy/fmt/build、350个Node响应、50页真实WS、两版未经修改的SDK列表/feature guard和6个只读Oracle全部通过。原门禁在Rust已通过后用`startswith`漏读同一测试名称行的JSON，原失败报告保留；第46轮按精确marker重新解析完整JSON，逐一核验原6份日志摘要及补跑8步的实际摘要，源码在整个核验期间仍为该固定SHA且干净。证据 `docs/validation/rp-3h-round45-stage.json`；后续门禁须容忍libtest输出前缀，不能因解析器问题重写原测试结果。

## 62. 第46轮 子事件写入、推送与原生生命周期（实现前）

沿用§60–61与发布`dispatchSessionEvent`/`forwardProviderSubagentUpdate`：Provider产生的子事件必须携带当前run token，经父Agent同一个有界writer命令队列验证代次和实际provider后持久提交；不能从Provider task直接调用Storage绕过cancel/archive/rewind栅栏。子事件不消耗父timeline seq，提交后刷新固定manifest/control；迟到事件、历史操作pending、错provider、超预算或写入失败不推送。子墓碑仍使迟到upsert/timeline无效，取消等待者不取消已受理命令。

子更新经独立有界共享广播提供给连接的现有`session.events`所有权管理。现代连接每个显式订阅独立tag/释放、ACK先于push；旧连接按`provider_subagents`能力单次广播，显式旧events订阅沿发布单槽替换合同；缺少`projected_subagent_timeline`不得收到原始子timeline，notification/provider_switch继续各自门控。内部父不外发，掉队/满输出只关自身，连接停止与release共享短锁栅栏。公开rewind退休成功后按Storage记录顺序发送remove，失败不伪造remove；恢复时依据已提交事实补发。

活动来源只包含本次进程已明确报告running且仍在当前runtime中的child，不以磁盘旧running描述符猜测活动；取消、完成、退休与重启清除相应runtime集合。Workspace沿发布helper的优先级、父根/循环/归档/background隔离及真实updatedAt聚合，不改变waitingOn计数。新增独立Oracle冻结原始session推送与activity语义后接线。

第47轮接续实施：先独立复跑冻结的12类37步任务生命周期与120推送/40活动向量，再新增ECMAScript BOM/U+0085文本边界，总14类41步。针对父writer增加pending rewind/provider-switch、内部父不可外发、超限不提交/不推送、取消及退休后不复活的回归；连接层须真实驱动control的ACK/释放共锁、广播掉队只关闭本连接，不能只用直接改owners内存的测试代替控制请求。原生任务解析本阶段仅限发布`ClaudeTaskProtocolSource`的声明、prompt、状态去重及Task/Workflow过滤；完整sidechain文本/工具、presentation、恢复映射和跨turn背景任务仍未验收，providerSubagents/projectedSubagentTimeline/timelineRewindOperations继续关闭。固定源码后由`scripts/rp-3h-round47-verify.py`跑19步workspace、严格Clippy/fmt及新旧SDK公开列表/feature guard和真实WS任务生命周期门禁，阶段通过不替代最终核心合同总验收。

本阶段先接通Claude原生`task_started`/`task_updated`/`task_notification`的声明、prompt、状态及重宣告，用发布`ClaudeTaskProtocolSource`+`foldSubagentObservations`逐项对拍；local_bash/skip_transcript和未知task不能生成描述符。状态表、ID与总字节必须有界。完整sidechain增量/工具映射、恢复历史、嵌套归属、model/effort/usage subtitle以及原生background存续仍单独列为后续，不能把任务生命周期子集宣告为完整Provider子Agent能力。此阶段`providerSubagents`/`projectedSubagentTimeline`/`providerSubagentNesting`/`timelineRewindOperations`继续关闭；真正未经修改SDK的完整对拍与最终workspace/CLI/Relay/三轮性能门禁在全部接线后重跑。

## 63. 第48轮进度subtitle与公共复现补全（实现前）

蜂群#10公共`fault_packet.json.minimal_repro`在`subprocess.run(cmd,check=`截断，四路均未执行断言，不能据此评分或宣称候选通过。本轮保留原故障包，只在当前worktree新增完整≤30行的独立复现脚本：先语法编译，再从指定Git SHA读取`claude_children.rs`，用任务指定磁盘target依赖编译，逐帧调用官方v0.21.0发布source/fold生成期望并断言实际相等。报告绑定worktree、target、源码SHA与probe摘要；基线`a0d456b`必须在第二帧缺失subtitle的断言处失败，候选A `a510c9abbff053682502a2da5cf1fcee49e58fbd`只有同一验证器客观通过后才采纳。无需重建已被清理的蜂群槽位，也不修改槽位或生产目录。

本阶段补齐`task_progress.usage.total_tokens`：仅已声明的任务可发subtitle，正值按发布helper的Math.round及k单位格式，并使用ECMAScript数字文本（含极大有限JSON数的科学计数法），零/负数退回已保存title；按最终渲染字符串去重，重宣告不得改原title。缺省/null/非数字usage忽略，无title仍可显示tokens，Workflow沿用Workflow标题；`task_notification`同样先归约usage，再输出去重后的status，无效/重复status不能吞掉有效usage更新。title与最后subtitle进入现有clone-validate-commit限额，超限不污染去重状态。保留原14类41步Oracle，候选A的15类67步经复验后扩展到16类87步（极大/极小JSON数、notification最终usage与status顺序/去重），同步新阶段验证器的计数，不篡改已归档历史14/41结果。真实WS离线peer先发1k及同显示值重复进度，释放一路订阅后再以notification发2k及重复终态，验证保留订阅/旧端各只收到两次subtitle、最终usage先于completed、已释放订阅不再收到、无能力连接零推送，新旧SDK列表和重启读取保留最终2k且父timeline无子文本。完整model/effort、sidechain、恢复与背景生命周期以及公开rewind继续独立待验收，相关feature仍关闭。

`a0d456b86fd92b7ba1cb17321efa90593e4d47ab`原19步门禁已在本轮逐一重算19份日志SHA-256并检查退出码、source_unchanged：workspace133组861项（零失败/忽略）、严格Clippy/fmt、350响应/50页WS、新旧SDK列表与feature guard、原生任务WS、14类41步及120推送/40活动向量全部通过。归档仅绑定原SHA，不冒充新实现验收。新的固定SHA门禁由`scripts/rp-3h-round48-verify.py`独立跑20步（继承§62的19步，更新本阶段Oracle计数并追加三帧源码探针，WS强制断言最终usage/订阅/SDK守卫），不得把旧14/41的脚本重跑冒充本阶段通过。极大数`1e24`导致A的十进制文本与发布`1e+21k tokens`不一致的红测日志保存在本轮忽略目录；复用锁文件中已有`ryu-js`格式修正后重跑全部87步。最终workspace/SDK/CLI/Relay与三轮性能仍待完整接线后重跑。

## 64. 第49轮固定门禁归档与sidechain正文/工具（实现前）

`358f53220785a6126316d0e571ffa104629cd2e7`的20步门禁已完成；本轮在源码干净且HEAD相同时独立重算全部20份日志SHA-256、退出码与测试摘要，workspace133组862项（零失败/忽略）、严格Clippy/fmt、350响应/50页WS、两版SDK列表与feature guard、最终usage先于status和16类87步Oracle全部通过，证据为`docs/validation/rp-3h-round48-stage.json`。此证据只绑定该SHA和§63阶段，不替代最终核心总验收。

本阶段按发布`ClaudeTaskProtocolSource`与`ClaudeSidechainTracker`的实际组合先冻结独立Node向量，再接入Rust codec。先落实child-only轨道：已声明task的原始/重宣告tool ID必须路由到首个canonical ID；任意task_started（含被过滤的local_bash/skip_transcript）出现后，未知parent一律丢弃。旧版无task声明的sidechain可派生默认描述符。assistant完整块的text/thinking按ECMAScript trim映射，stream text delta不追加第二份正文；SubagentHandback的报告保留原文并抑制调用/回执卡。tool_use/mcp_tool_use/server_tool_use、stream content_block_start与tool_progress遵循发布fallback identity、仅空input→完整input更新、完成后不复活和结果去重；常用Read/Shell及未知/MCP原样detail先独立对拍，其他专用detail分支另验，不能宣告完整工具映射。task新声明读取已观测Task input的显式name；子assistant中的原生tool_use记录直接owner，后续嵌套task继承parentSubagentId，不能把grandchild内容放入父或兄弟轨道。

Provider全目标首跑在旧`provider_coexistence`夹具处准确失败：旧helper把任何新增child描述符都当作unexpected，但发布legacy tracker会对只有stream delta的首个child帧发默认描述符（不会发正文）。更新该helper及共享conversation helper，严格断言Claude/turn/child-tool和精确描述符，继续断言父正文完全不变；不删除该sidechain输入，不吞任意子事件。保留首次失败日志供阶段证据引用。

本轮已扩展独立Node向量至31类105步，额外覆盖heartbeat不派生child、被过滤重宣告不增加alias、null结果仍完成及legacy摘要160个UTF-16单元截断；缓存仅按实际parent assistant输入更新，不能把sidechain工具输入当作Agent全局cache证据。JS截断恰好分裂代理对时Rust/JSON不能表示孤立surrogate，本阶段明确拒绝并保留原状态，不用替换字符冒充相等。Provider新增容量/别名/超大正文/Unicode拒绝后可重试回归。真实WS增强已通过当前阶段构建，固定新SHA仍须完整复验；本阶段常用Read/Shell映射未覆盖所有XML输出或特殊schema，只能称为已冻结向量范围。

全部新增别名、工具输入、owner、活动sidechain、running/completed调用、legacy描述符均纳入每会话1024项/标识1024字节及总字节限额，按clone→apply→validate→commit拒绝超限，错误不得毒化身份/去重。task终态清除对应sidechain工具状态，但保留会话canonical别名；turn清理和跨turn背景生命周期、磁盘恢复映射、model/effort完整presentation、Workflow文件结果及父Task合成/settled卡仍需独立验收。此阶段仅确认child事件，不能以过滤掉父卡后的Oracle称为完整AgentSession等价；最终真实WS验证须确认正文/工具持久读取与父正文隔离。providerSubagents/projectedSubagentTimeline/providerSubagentNesting/timelineRewindOperations继续关闭。

## 65. 第51轮生命周期回归收口与child Edit detail（实现前）

蜂群圆桌#11已采纳`584517a`的Write专用映射，冻结矩阵为32类108步。旧`200508e`的22步固定门禁实际在workspace第二步失败：`w22_runtime`的completed EOF/exit/crash夹具包含legacy child stream delta，发布tracker会产生一条默认描述符，旧断言却拒绝所有ProviderSubagent。与§64一致，修复只允许Claude/completed阶段、当前turn、精确child-tool默认upsert，并要求恰好一次；Codex和idle/running不得出现，父文本、尾帧、失败/完成次数、pending清空及进程回收继续严格断言。旧门禁失败记录和摘要保留，不能将200508e说成已通过。新的本轮固定门禁使用当前32/108而非旧31/105计数，源码变化须重新固定SHA验证。

继续补齐核心文件编辑工具的child-only detail：按发布`ToolEditInputSchema`/`ToolEditOutputSchema`/`toEditToolDetail`覆盖Edit、MultiEdit、multi_edit、edit、apply_patch、apply_diff、str_replace_editor七个名称，保持path/file_path/filePath的路径优先级、ECMAScript trim、old/new/diff别名优先级。输出可为path对象、非空files数组（逐项验证但只选第一项）或无path的文本字段对象；字符串output不属于发布Edit schema，必须回退unknown，不能自行解析成功文案。input/output可null；流式参数未齐时显示空edit，真正结果到达后严格按schema选择detail或保留原始unknown。输入优先于输出，即使空白路径会使转换失败，也不得偷偷改用输出路径。

独立Node Oracle先冻结所有七个别名的运行/完成/失败、stream参数补全、path/output/files/字段优先级和坏类型回退，再由Rust codec逐步对拍。已扩展到58类194步并完整通过，新增UTF-16拒绝/容量后同ID重试回归；Provider sidechain8项与runtime9项定向通过，初次复现日志保存在本轮忽略目录。`docs/validation/rp-3h-round49-first-failed.json`保留200508e原2份日志摘要的独立核验结果。diff按发布helper的12000个UTF-16单元上限截断并追加实际剩余单元数；正好切开surrogate的JSON无法无损表示，沿§64明确拒绝整帧且保留旧状态，补重试测试，不能用替换字符冒充等价。扩展后需真实WS验证编辑detail持久读取与父正文隔离，随后在干净固定提交上由`scripts/rp-3h-round51-verify.py`串行跑23步（新增Provider全目标、workspace/all-targets、严格Clippy/fmt及两版SDK/child门禁），独立核验日志摘要后归档。首次真实WS所有编辑/写入详情与释放栅栏通过，但重启测试错误地对原始child rows要求投影去重，得到3行而非1行；本轮保留失败日志，只修正断言为原始running/running/completed完整保留，另经公开分页明确要求单张completed卡。修正后两项Daemon定向测试完整通过（350个Node响应、50页真实WS、两版SDK列表/feature guard及编辑/写入重启读取），新的固定SHA门禁须重新运行，不复用被中止的7715dc6结果。此阶段不包含完整search/fetch/其他专用卡、presentation、恢复/跨turn背景与公开rewind，相关feature继续关闭；最终SDK/CLI/Relay总门禁及三轮性能仍待完成。

## 66. 第53轮子时间线 Search / Fetch detail（实现前）

第52轮已准备隔离草稿，第53轮先独立核验并归档`28c436e`的23步固定SHA门禁：runner完成状态、每步退出码、23份原始日志SHA-256和重新计算的测试汇总均通过，workspace为134组870项，Provider全目标33组153项，严格Clippy/fmt通过；两次文档测试实际均含9组（含vendored vt100的2项），审计草稿原8组断言已校正。集成主干已为当前分支祖先，无新增提交待合并。

本阶段严格对照发布`claude/tool-call-{mapper,detail-parser}.js`与`tool-call-detail-primitives.js`，补齐child-only工具卡的七个search别名（`WebSearch/web_search/search/Grep/grep/Glob/glob`）及五个fetch别名（`WebFetch/web_fetch/WebFetchTool/web_fetch_tool/webfetch`）。Search输入按首个合法字符串`query/q/pattern`取值，保留空白而非trim；Grep完整schema与`{output:string}`回退、Glob计数/截断/耗时、WebSearch命中/注释/耗时分别校验，`search`按发布版忽略结果。Fetch必须校验完整输出对象（bytes/code/codeText/result/durationMs/url），保持input URL/prompt优先级、空串和缺省/null区别；不发起网络抓取，不新增任何工具执行能力。未知或坏类型结果保留原始unknown detail，运行中参数不全且尚无output时才回退到对应loading卡；结果去重和完成后不复活保持原合同。

先新增独立`scripts/rp-3h-child-search-oracle.mjs`，用未修改的发布task source + sidechain tracker冻结别名、stream参数补全、成功/失败、联合校验/透传分类、字段优先级、空白/空串和坏类型的事件向量，Rust codec逐帧对拍。发布Oracle已扩展并验证169类872步（其中10步对应发布TypeError），保留原134类688步覆盖：WebSearch透传的`truncated`字段会优先触发Glob分类，缺少或null的`filenames`导致访问length抛错；Rust对此整帧拒绝并保留旧状态，修复后同ID可完成，不以unknown卡吞掉异常或消耗去重。保留透传字段驱动分类的上游顺序（Grep优先于WebSearch、Glob优先于二者），包括命中对象的未知字段、annotations空字符串、0值和空结果；透传`filenames`若为非数组，则按发布`.length > 0`的ECMAScript数值转换处理字符串、布尔、嵌套数组与普通对象，属性覆盖导致的TypeError同样事务拒绝并允许修复后重试，新增独立Oracle边界向量。补拒绝超限后同ID完成可重试与父正文隔离测试。真实随机回环WS需验证Search/Fetch完成详情、所有权释放栅栏、公开投影去重与重启读取；原始running/completed生命周期仍完整保存。测试仅用隔离home、离线peer与任务target。Provider首次134类定向对拍4项通过；扩展至169类后Search/Fetch4项、sidechain8项全部通过（零失败/忽略），覆盖整帧拒绝、同ID修复、预算与混合结果批次原子性；首次真实WS、双SDK及350响应/50页分页全部通过，但重启Rust断言把协议`f64`反序列化的1.0/2.0与手写JSON整数1/2做Value严格比较而失败。修正仅将新增Search/Fetch期望数值按实际typed协议表示为浮点；字段、原始生命周期、去重与父正文隔离断言不变，保留首次脱敏失败摘要后复验，修正后的两项Daemon回归全部通过，含169类映射对应的真实WS Search/Fetch生命周期、两版SDK列表/feature guard、原始持久详情与公开去重的重启读取；350个Node响应和50页真实WS保持相等。后续固定阶段结果另记。固定SHA阶段门禁包含workspace/all-targets/doc、严格Clippy/fmt和新增Oracle，保留脱敏摘要。完整presentation、父settled卡、恢复映射/跨turn背景任务与公开rewind仍未完成，`providerSubagents/projectedSubagentTimeline/timelineRewindOperations`继续关闭，不将本阶段称为最终SDK/CLI/Relay及性能验收。

## 67. 核心兼容版收口决议与范围切分（2026-12-13 用户方案 A 授权）

- **变更背景**：`rp-3h-latest-v021-compat` 历经 53 轮迭代已交付 v0.21.0 核心协议、Relay 二进制密文传输与关键 RPC 能力，但在深挖 Claude 子 Agent 工具卡细节时出现范围膨胀，且阻塞了下游 `rp-4c-cutover-readiness-pack` 的官方页面全生命周期与灰度割接验收。经用户明确授权采用方案 A：将 `rp-3h` 按“已验证通过的 v0.21.0 核心兼容能力”立即收口合入主干，未开放的长尾项剥离至后续 Wave 11 可选增强，立刻释放 `rp-4c` 完成可用版终验。
- **本任务最终交付并真实宣告为 `true` 的核心能力**：
  1. `paseo-relay` v0.21.0 `binaryCiphertext` 全量二进制密文帧（与 `@getpaseo/relay@0.21.0` 及 `@getpaseo/relay@0.18.2` 双向互通）；
  2. `paseo-protocol` v0.21.0 核心 Schema 升级与 v0.18.2 golden 向下兼容；
  3. `fetch_workspace_request/response`、`workspaceArchiveList`、`archivedAgentsFilter`；
  4. `ownedSubscriptions`、`connectedClients`、`agentMessageQueue`、`nonAgentMessageQueue`；
  5. `daemonPasswordManagement`（持久化密码状态启用时为 `true`，含会话撤销、有界 blocking bcrypt 与 Rust CLI `daemon set-password [--remove]`）；
  6. `providerSwitching`（含 `expectedProvider` 防陈旧写、崩溃安全 intent/marker redo、Pi/Claude/Codex 预启动与 handoff 上下文）；
  7. 已合入主干的 `projectAdd`、`stableProjectIdentity`、`providersSnapshot`、`providersSnapshotCwd`、`terminalCollection`、`creationLifecycle`、`workspaceMultiplicity`、`daemonStatusRpc`、`backgroundWorkspaces`、`backgroundAgents`、`selectiveAgentTimeline`、`timelineFreshnessCheck`、`wholeTurnTimeline`；
  8. 内部已实现的 Storage/Pi/Claude 子 Agent 持久基础与侧链解析回归（全部作为内部底座保留，不提前宣告公开 feature）。
- **明确剥离至 Wave 11 可选增强（本版本保持 `feature=false` / 未宣告，零虚报）**：
  - 公开 `timelineRewindOperations` 及剩余 Claude 子 Agent presentation / 跨 turn 后台生命周期（`providerSubagents`、`projectedSubagentTimeline`、`providerSubagentNesting`）；
  - 全量 `discoveryQuery` 过滤矩阵；
  - `daemonToolsConfig` 与 `toolPolicyEvaluation`；
  - 可选 `workspaceScriptTunnels`、`frameCodecs`、`routedNetworkTunnel`；
  - §2.2 永久 Out-of-Scope（`pluginRequired`、`pluginRegistryScorecards`、`speech`、`browser-tools`）保持不实现、不宣告。
- **收口验收门禁**：全 workspace `cargo test --offline --locked --workspace`（113 组 871 项 + 全工作区 `--doc`）、严格 `cargo clippy --offline --locked --workspace --all-targets -- -D warnings`、`cargo fmt --all -- --check`，以及核心 Relay/SDK/CLI 跨语言回归全部通过后固定 SHA 合入 `pi-dev/merge-integration-main`。

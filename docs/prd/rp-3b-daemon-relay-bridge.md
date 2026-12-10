# W3.2 Relay E2EE 出站桥接与远端高优通道 PRD

- 子项目：`rp-3b-daemon-relay-bridge`，第 1–3 轮预研。
- 上位需求：[rust-paseo-core.md](rust-paseo-core.md) §2–4。
- 状态：**W3.2 授权 loopback 交付范围已完成**。第 14 轮公共鉴权已接入，正式 release 的真实 Node/SDK、TLS/Noise mock、三轮性能及 daemon 全量门禁通过。官方 UI 浏览器流程、生产中继与五分钟混合负载未验收，不能据此宣称完整产品验收；历史证据见 §16，本轮合同和交付见 §17–19。
- 协议基线：只读 `@getpaseo/{server,protocol,relay}` v0.18.2；本机实际位于 `/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/`，并非上位文档所写的平铺目录。

## 1. 目标与本轮边界

正式目标：按隔离 home 中 `config.json` 的 `daemon.relay` 配置建立 TLS 出站 WebSocket；为每个远端建立独立 Noise/受保护记录状态与有界会话队列；接入公共 daemon 鉴权和请求路由；控制心跳与远端交互不受本地 CLI 轮询积压影响。重连采用指数退避；停机回收所有连接、计时器与任务。

本轮只交付可独立编译的配置、控制协议、生命周期、出站传输和优先队列原型，以及离线 Oracle、语料和 loopback mock。没有加密前置时绝不伪造 Noise 实现，也不把原始数据连接接入业务路由。生产中继、生产 server-id、生产 home 和 6767 端口不参与测试。

## 2. 已核实的线缆合同

来自 `protocol/dist/daemon-endpoints.js`、`server/dist/server/server/relay-transport.js` 和 `websocket/secure-relay-ingress.js`：

- `endpoint` 为 `host:port` 或 `[IPv6]:port`，不接受完整 URL、路径或凭据。出站 URL 为 `wss://<endpoint>/ws?serverId=<form encoded>&role=server&v=2`；数据连接追加 `connectionId`，默认端口的省略与 WHATWG URL 一致。TLS connector 显式选用 rustls ring provider 与 WebPKI 根证书，不依赖进程全局 provider 的隐式推断；TLS 错误不得回退明文。
- 控制消息：`ping`、`pong`、`sync {connectionIds: string[]}`、`connected {connectionId}`、`disconnected {connectionId}`。额外字段忽略；无效 JSON/未知 type 忽略。`connected`/`disconnected` 的 ID trim，`sync` 只过滤空白 ID、保留原字符串；sync 仅添加，不是权威删除快照。
- 每个 ID 独立数据连接，并给业务层元数据 `transport=relay`、`externalSessionKey=session:<id>`、`relayConnectionId=<id>`。控制连接不运送应用明文。
- WebSocket 建连超时 10s，数据建连超时 15s，E2EE 握手超时 15s；控制 ready 超时 8s，协议 Ping 10s，失活阈值 30s。WebSocket Pong 仅证明存活，不足以标记控制 ready；有效 JSON 控制消息才能 ready。JSON ping 回复 `{"type":"pong","ts":<unix ms>}`。
- 数据连接先执行 `paseo_relay::open_daemon_secure_channel`；`requireProtectedSecurity=true` 时最低模式为 Protected，否则允许 Legacy。之后仍须经公共 daemon 会话鉴权，E2EE 握手不代替鉴权。

## 3. 冻结的数据结构与接入合同

所有桥接代码位于 `paseo_daemon::relay_bridge`，独立于前置的 `transport` 模块。

| 结构/接口 | 合同 |
| --- | --- |
| `RelayConfig` | 从 config JSON 中提取 `daemon.relay`；支持 enabled、endpoint、publicEndpoint、useTls、publicUseTls、requireProtectedSecurity。其他 daemon 字段由前置处理。 |
| `ResolvedRelayConfig` | 校验后的 endpoint、public endpoint、TLS 开关和最低安全模式需求。publicEndpoint 只供连接信息展示，绝不作为实际出站目标。 |
| `RelayLimits` | 非零 max_sessions、max_wire_bytes，建连/ready/写入/心跳/失活与退避限制；在启动前校验。队列和 WebSocket 单帧均有限额。 |
| `ControlMessage` | 受长度和 ID 数量限制的控制帧解析结果。 |
| `SessionToken` | `{ connection_id, generation }`；每次创建递增 generation，旧连接完成/关闭不能删除新连接。 |
| `ControlState` | 单任务拥有路由表，无全局锁；重复 connected/sync 去重；断控制时清空该代全部数据连接。 |
| `ReconnectBackoff` | 上限 30s、初始窗口 1s，窗口按 2 倍增长，equal jitter 在窗口的 50%–100%，ready 后重置；随机性不用于安全。 |
| `ControlHealth` | 单调时钟的 ready deadline 与 last_seen；接收 Pong/控制流量刷新存活。 |
| `RelayDataHandler` | 可信加密适配器接缝；每个数据任务获得独立 WebSocket 与 SessionToken，必须先执行有时限的 E2EE 握手，再将解密后的帧交给公共鉴权/dispatcher。本轮不提供明文业务 handler。 |
| `RelayBridge` | 必须显式传入 handler 才能启动；disabled 时返回 None 且不创建任务。控制独立任务，数据连接独立任务，有界并发；stop 等待回收；Drop 终止 supervisor。 |
| `PrioritySender` / `PriorityReceiver` | remote/local 两个独立有界 mpsc；远端连续最多 8 项后若本地已有项则处理 1 项，保持远端优先与本地不饿死；队列取消接收不丢消息，发送背压仅影响自身队列。控制心跳不走此队列。 |

正式接入时，安全适配器实现 `paseo_relay::Transport`，把 WebSocket 文本/二进制 opcode 映射为 `WireFrame`，并处理协议 Ping/Pong；不能把密文误作 JSON 业务帧，不能丢掉二进制类型。每会话单任务拥有 SecureChannel 和计数器，禁止跨客户端共享 Noise 状态。明文与密文队列分别计入内存预算。前置 SessionDispatcher 用队列入口接收已鉴权远端请求，不复制其状态管理或存储模块。

## 4. CLI 与配置合同

不增加另一个 CLI 或后台生产入口；保留现有 `paseo-daemon` main，正式运行复用前置的 `--home`、`--listen` 和停机机制。桥接只接受调用方显式读取的配置及 server-id，不自行访问 `~/.paseo/`，不创建或持久化身份。

- 测试与示例全程离线；网络测试绑定 `127.0.0.1:0`，由 listener 分配端口。
- `relay_bridge_probe` 示例从本子项目语料读取，输出仅包含生成 URL 与控制解析结果；无 home/真实 ID/真实密钥输入。
- Oracle 脚本读取本机 Node 安装目录（可用 `PASEO_NODE_ROOT` 指定只读包根），调用真实 URL 构造器及真实 transport 的 fake WebSocket；禁止真实网络。通过 Cargo 运行同语料 Rust probe，比较语义 JSON，输出不含凭据的结果。

## 5. 有意差异与待接入事项

1. Node 原版重连为 `min(30s, 1s * attempt)` 线性退避；本任务明确要求指数退避，因此改为带 equal jitter 的指数退避，URL/控制消息差分不以线性退避为通过条件。
2. Node 对缺少 enabled 的旧配置可开启 relay；本原型默认 false，且不负责 CLI/env 优先级。正式配置解析器必须显式传入旧 home 的 enabled fallback；该兼容行为尚未接入。
3. Node 对非默认 endpoint 且缺失 useTls 默认 false；原型保持此规则，`yalerx.culab.top:443` / `pd-*.culab.top:443` 的生产配置须显式 `useTls: true`。不自动降级 TLS。
4. 原型添加资源上限、清理控制代的数据连接和失效 token 保护；超限控制帧忽略，超限连接不创建。已准入的新代连接若等待旧任务回收，进入最多 max_sessions 项的待连接队列；旧代完成后再拨号，不能静默漏掉快速重连。任务数（含取消待回收）与待连接数分别有界。不会关闭一个慢客户端以外的正常会话。
5. 待前置完成：真实 SecureChannel adapter、公共鉴权/dispatcher 与启动生命周期、完整 protected/legacy E2EE mock、断线重连后恢复鉴权与订阅。未进行官方客户端或生产中继验收。

## 6. 验收与路径台账

| 路径 | 作用 |
| --- | --- |
| `docs/prd/rp-3b-daemon-relay-bridge.md` | 本需求、差异、合同与验证记录 |
| `crates/paseo-daemon/src/relay_bridge/` | 独立桥接原型（配置、控制、重连、调度、出站监督任务） |
| `crates/paseo-daemon/tests/relay_bridge.rs` | 离线算法与 loopback mock 测试 |
| `crates/paseo-daemon/tests/relay_bridge_transport.rs` | 独立 WebSocket 控制 / 数据生命周期与 TLS 不降级测试 |
| `crates/paseo-daemon/src/relay_bridge/config/tests.rs` | 内存临时 CA 的正向 TLS mock 与证书校验 / 会话隔离测试 |
| `crates/paseo-daemon/examples/relay_bridge_probe.rs` | 离线协议语料探针 |
| `crates/paseo-daemon/fixtures/relay-bridge/` | URL/控制基准语料与脱敏 Oracle 结果 |
| `scripts/relay_bridge_oracle.mjs` | Node/Rust 独立差分脚本（不连接中继） |
| `crates/paseo-daemon/tests/relay_bridge_e2ee.rs` | protected/legacy、坏握手/坏帧隔离、订阅恢复与独立远端准入 |
| `crates/paseo-daemon/tests/relay_bridge_binary.rs` | 正式二进制的 relay 禁用、非法配置/身份拒绝与脱敏错误 |
| `scripts/relay_bridge_harness.mjs` | 私有临时 home、真实二进制与密文转发 mock relay 共用设施 |
| `scripts/relay_bridge_e2ee_oracle.mjs` | 只读 Node v0.18.2 relay 模块和严格 SDK 实际连 Rust daemon |
| `scripts/relay_bridge_admission_oracle.mjs` | 公共准入 Node schema/resolver 与正式二进制 wire / 严格 SDK 差分（第 14 轮） |
| `scripts/relay_bridge_bench.mjs` | 三轮串行 release 本地/relay 耗时、原始样本与独立 daemon RSS |

正式阶段验收：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge cargo test -p paseo-daemon`；有界队列、去重/失效代、指数退避极限、ready/心跳超时、TLS URL、mock 多连接/重连/回收均需覆盖。`cargo clippy -p paseo-daemon --all-targets -- -D warnings` 与 `cargo fmt --all -- --check`。具体实测结果见下文，不预填 P99/RSS 或性能提升。

## 7. 预研实测结果（第 2 轮）

- `cargo test -p paseo-daemon`：**24/24 通过**，其中离线合同/状态机/优先队列 15 项，真实 loopback WebSocket 网络测试 9 项。所有 listener 均使用 `127.0.0.1:0`；原型不读取任何 home，测试仅传入合成配置与 ID。
- 网络测试覆盖重复通知、增量 sync、多远端复用、代号隔离、控制断线后回收与重连、最大连接数为 1 时连续快速替换、ready 与半开连接超时、停机/Drop 取消、数据任务 panic 后槽位回收，以及真实 TLS ClientHello 失败后的 TLS 重试（不降级到 HTTP）。
- 优先队列并发语料：4 个 Tokio worker，两类各 4,096 条，共 **8,192 条**，有界容量 32；逐类 FIFO 与完整交付通过。该测试验证功能，不提供性能提升或完整 daemon 延迟口径。
- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3b-daemon-relay-bridge node scripts/relay_bridge_oracle.mjs`：与真实 Node v0.18.2 **8 组 URL、14 组控制帧、5 个路由事件、4 组会话元数据一致**，Node stop 后假计时器为 0。结果保存在 `crates/paseo-daemon/fixtures/relay-bridge/oracle-result.json`。脚本只使用假 WebSocket/计时器，不联网。
- `cargo clippy -p paseo-daemon --all-targets -- -D warnings`、格式检查与 diff 检查均通过；脱敏验收摘要与复现命令保存在 `crates/paseo-daemon/fixtures/relay-bridge/validation-result.json`。Oracle 的 Cargo 调用使用 `--offline --locked`，依赖缓存缺失时直接失败，不访问网络。Cargo 对原始 workspace 预留而尚未接入的 `paseo-git`、`paseo-providers`、`paseo-pty`、`paseo-relay` 依赖提示 unused dependency；保留这些前置接入依赖，没有通过空引用隐藏提示。
- 本轮仍**未验证完整 E2EE/公共鉴权/业务路由、受信证书的正向 TLS mock、官方客户端、生产中继或完整 daemon 的 P99/RSS**；`RelayDataHandler` 测试实现只记录任务生命周期，不输出应用消息。等待 `rp-3a` 接口和已完成的 `rp-1b` 实现合入后继续正式接入。

## 8. 第 3 轮预研补充合同：受信 TLS mock

`rp-3a` 仍未 done，本 worktree 的 `paseo-relay` 仍是占位模块；本轮不提前冻结前置尚未交付的正式接口。补齐可独立执行的 TLS 传输验收，然后按监督器合同以 55% / `pre_research_done=true` 等待前置。

- 测试在内存中生成临时 CA、服务端证书与私钥，不保存密钥或读取主机证书配置；使用 `127.0.0.1:0`，无 DNS / 外网请求，无 home 访问。
- 生产配置仍使用 WebPKI 根证书和标准 rustls 主机名、有效期与证书链校验。测试仅在私有单测模块注入临时 CA，复用生产 TLS builder；不增加禁用验证、公开自定义 verifier 或 TLS 降级入口。
- 正向用例必须经过真正的 TLS + WebSocket upgrade，覆盖 v2 控制 URL、两个独立数据连接、最低安全模式上下文、Ping/Pong、TLS 控制断线后的数据任务回收和 TLS 重连。
- 反向用例必须分别验证默认根不信任临时 CA、受信 CA 下主机名不匹配和过期证书均在 WebSocket upgrade / 数据 handler 之前失败；重试仍是 TLS，不准以手工 verifier 伪造通过。
- 本轮仅验证 TLS 传输与生命周期，不发送明文业务载荷，不把 TLS 当作 Noise E2EE 或 daemon 公共鉴权的替代品。完整 E2EE 和真实远端优先队列仍在正式接入范围。

`/dev/shm` 空间不足时使用本任务专属的磁盘 `CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge`，不清理其他任务构建产物。

## 9. 预研实测结果（第 3 轮）

- `CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge cargo test --offline --locked -p paseo-daemon`：**29/29 通过**（新增 TLS 单测 5 项，原合同 / 调度单测 15 项、网络测试 9 项全部回归通过）。
- 正向 TLS mock 经真实证书链校验、TLS 握手与 WebSocket upgrade，覆盖控制连接和两个数据连接、v2 URL、最低安全模式上下文、JSON Ping/Pong、控制断线回收、TLS 重连的新代号和停机回收。临时 CA / 服务端密钥每次在内存中生成，不保存密钥。
- 三类控制证书错误均验证两次 TLS 拨号，分别收到 rustls `UnknownCA`、`BadCertificate`（主机名不符）、`CertificateExpired` 告警；不会进入 WebSocket upgrade 或数据 handler。数据连接证书主机名错误单独验证了名额释放、健康数据会话保留、控制心跳正常及新合法数据连接补位。
- `cargo clippy --offline --locked -p paseo-daemon --all-targets -- -D warnings`、`cargo fmt --all -- --check`、`git diff --check` 均通过。Cargo 仍提示四项原始预留依赖未使用（Git / Providers / PTY / Relay），没有新增 unused dependency 提示。
- 离线 Node v0.18.2 / Rust Oracle 再次通过：**8 组 URL、14 组控制帧、5 个路由事件、4 组会话元数据**一致，Node stop 后假计时器为 0。Oracle 语料与历史结果无需修改。
- 脱敏结果与精确复现命令见 `crates/paseo-daemon/fixtures/relay-bridge/round3-validation.json`；不覆盖第 2 轮历史验收记录。完整 E2EE、公共鉴权、业务分发、加密应用队列、正式启停、官方客户端与完整 daemon P99 / RSS 仍未验收。
- 预研交付（PRD、原型、离线语料与 Oracle、loopback WS / TLS 测试）已齐备；`rp-3a` 仍未 done，且当前 worktree 尚未同步已完成 `rp-1b` 的实现，因此本轮交接 **55% / done=false / pre_research_done=true / blocked=true**。待监督器合入前置后优先连接 `Transport` / `SessionDispatcher`，不继续重复运行预研。

## 11. 第 6 轮接入细则

- `SessionServer::bind_with_relay` 统一拥有本地服务、relay supervisor、远端会话和调度器；原 `bind` 保持 relay 禁用的兼容入口。读取身份和配置发生在显式 home 的 CLI 层，非法身份拒绝启动，禁用 relay 时不读取或生成 E2EE 密钥。
- 两类实际应用请求均先为自己的会话队列取得有界槽位，再进入 remote/local 独立全局准入队列；调度器只交付已预留的槽位，不等待慢会话或执行 RPC。远端 burst=8，队列满仅关闭发送方会话；业务请求仍由公共分域队列和独立任务执行。
- 远端 hello 继续采用前置已实现的 localCredential 合同；仅有 pairing 公钥而未提供凭据的官方客户端会收到加密 `hello.rejected`。该前置鉴权能力与 Node 配对客户端的差异必须通过 Oracle 明确记录，不能将使用本地凭据的 SDK 探针宣称为完整官方配对兼容。
- 每条数据连接单独持有 SecureChannel；WebSocket 和应用载荷分别限长，密文开销需要额外空间。传输 send、协议 Ping/Pong 和 close 有写入期限，握手和 hello 各有期限。关闭原因使用固定脱敏字符串。
- 验证新增 `relay_bridge_e2ee` 集成测试与 TLS 单测；Oracle 和三轮性能测量只连接 loopback 临时端口、启动隔离 home 的 daemon，结果记录样本数、延迟分位数及 RSS 的具体口径。

前置 `rp-1b-relay-noise-e2ee` 与 `rp-3a-daemon-ws-core` 已完成并已进入本 worktree。本轮不再把桥接视为只记录生命周期的原型，而是按以下合同接入正式 daemon：

- daemon 启动从显式 `--home` 读取 `config.json`、`server-id`、`daemon-keypair.json` 与本地凭据；relay 未启用时不创建任何 relay 任务，启用时由同一停机信号统一回收本地服务、控制连接和数据连接。
- 每个 relay 数据 WebSocket 使用独立 `paseo_relay::SecureChannel`，先完成有时限的 Noise/Legacy E2EE 握手，再使用与本地 WebSocket 相同的 hello/session 消息合同；TLS、Noise、应用鉴权是三层独立边界，不以任一层替代另一层。
- 远端 hello 复用公共 `SessionDispatcher` 和本地凭据准入；成功后复用已有订阅恢复、请求分域有界队列和状态回放，失败只关闭当前远端，不影响控制心跳或其他远端会话。
- 中继远端请求进入独立的 bounded remote-interactive admission lane；远端连续最多 8 项后让出一次本地槽位，不能通过一个慢远端阻塞其他会话。E2EE 明文帧、密文帧和待处理请求均受上限约束。
- 新增 loopback mock relay 的 protected 与 legacy E2EE 闭环、错误握手、鉴权拒绝、重连后重新握手与订阅恢复测试；所有端口和 home 均为临时资源，不连接线上 server-id。
- 正式实现阶段的验收命令固定为：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge cargo test -p paseo-daemon`。未完成前不得把本 PRD 标为 done，也不得填报未经测量的 P99/RSS。

## 13. 第 9 轮验收补充与差异

- 对接线代码进行完整审查，先修复 `SessionServer` 未完成的 select 分支；本地、远端分别维护有界会话任务集合，远端不消耗本地连接限额，本地占满时仍可建立 relay 会话；关闭 remote receiver 后禁用该分支，防止始终 Ready 的 None 空转。
- 第 8 轮的 malformed hello 测试实际只创建并断开 TCP，并未验证握手，不能算作安全证据；本轮替换为真实数据 WebSocket 上的坏握手、拒绝 legacy 降级、错误/缺少凭据、密文篡改、消息限长与会话隔离测试。继续覆盖控制断线后重新 Noise、重新 hello 和订阅恢复。
- Node `session-admission-auth.js` 在没有 `passwordHash` 时允许无凭据 hello；当前前置公共鉴权仅支持 localCredential，且本 PRD §11 明确复用它。该差异意味着仅有配对公钥的官方客户端仍不能零改造连接。本轮离线 Oracle 必须显式比较该差异，不能直接放宽 relay 鉴权或宣称已完成官方配对兼容；密码/授权策略需作为公共鉴权能力的后续集成项。
- 新增 TLS+Noise+公共 dispatcher 的完整内存 CA 单测；仍只在私有测试模块注入 CA，生产根证书校验路径不变。补充 explicit-home 配置/身份与进程 SIGTERM 的正式入口验收。
- 独立 Oracle 使用本机只读 Node v0.18.2 relay 模块及官方 SDK，所有网络均绑定 loopback 临时端口、home 为临时目录。三轮串行比较必须标明基线（本地直连 / relay E2EE）、样本范围、RSS 是否包含 mock/client，不声称未经测量的 Node 或完整产品性能提升。
- 严格 Clippy 首次被已同步的 vendor vt100 / workspace 元数据 lint 阻断；不为此改动其他模块。桥接检查与上游阻断分别记录，格式只定向处理本任务源码。

## 14. 第 11 轮安全与独立验收合同

- 继承超时轮次中未提交的接线实现，保持公共 localCredential 鉴权策略；不把其他模块遗留的 vendor 格式改动或 checkout 测试改动纳入本子项目提交。
- 替换空洞的坏握手测试：真实 WebSocket 发送非法 protected hello、在强制 protected 时尝试 legacy、错误及缺失凭据、篡改已认证密文、超长应用帧，均验证只关闭该会话，健康会话业务与控制 Ping/Pong继续工作。覆盖握手期限释放名额、本地连接占满后远端独立准入、控制断线后的新 Noise/hello/订阅恢复。
- 正向 TLS 单测必须同时使用真正的临时 CA 证书链、真实 Noise endpoint 和公共 dispatcher，验证加密请求、响应与停机 EOF；生产没有自定义根或跳过验证入口。
- 独立 Node Oracle 使用真实 v0.18.2 E2EE 模块驱动 loopback mock，并通过正式 `paseo-daemon --home <temp> --listen 127.0.0.1:0` 验证配置/身份加载与 SIGTERM 回收。报告 protected/legacy、拒绝及重连的实际结果，并明确无凭据官方配对客户端尚未兼容。
- 三轮串行测量使用同一 release daemon 的本地直连与 relay protected E2EE 为比较对象，记录每轮样本数、nearest-rank P50/P99/最大耗时、墙钟时间及 daemon 独立 `/proc/<pid>/status` RSS（不含 Node mock/client）。此比较衡量加密中继开销，不能称为相对 Node 的提速，也不替代 5 分钟混合 Provider/PTY 完整产品验收。

## 15. 第 13 轮闭环验收范围

- 接续现有未提交的 TLS 闭环测试，实际运行临时 CA → TLS WebSocket → protected Noise → 公共 localCredential hello → project.list → 控制心跳 → 统一停机；所有读取须有期限，防止测试挂起。
- 新增可复现 Node 验收脚本，仅加载只读 v0.18.2 relay/client 模块、启动本 worktree 的正式二进制、隔离 home 和 loopback mock。以真实 Node 加密客户端分别验证 protected / legacy、凭据拒绝、控制断线后新握手、多个远端并行、SIGTERM 回收；SDK 路由与鉴权差异按实际结果记录。
- 正式入口同时检查 relay 禁用不创建 E2EE 密钥、旧配置默认启用、非法身份启动失败且错误输出脱敏。Oracle 必须失败即退出，不能把跳过的场景标成通过。公共 dispatcher 即使禁用 relay 也会创建业务 `server-id`，不能把它当作 relay 独有副作用。
- 三轮串行 release 基线为同一二进制的本地直连，实验为 protected relay；记录原始 RPC 耗时、nearest-rank P50/P99/最大值、独立 daemon RSS 与墙钟时间。此测量仅覆盖 loopback 的 relay 开销，不代表 Node 性能或全产品混合负载。
- 保留进入本轮时已有的 checkout 与 vendor 未提交改动，提交只包含本子项目文件。构建统一使用磁盘专属 target，不再使用 `/dev/shm`。

## 16. 第 13 轮已完成的闭环证据

- 新增临时 CA + TLS WebSocket + protected Noise + 公共 localCredential 鉴权 + project.list + 控制心跳 + 统一停机 EOF 的同一路径测试；定向执行通过。自定义 CA 注入仅在 `#[cfg(test)]` 编译，生产不存在信任跳过入口。
- `node scripts/relay_bridge_e2ee_oracle.mjs` 使用真实 v0.18.2 Node crypto/E2EE 模块、真实严格 `DaemonClient` 与本 worktree 的正式二进制；protected 和 legacy 各验证 5 个独立远端、缺失/错误凭据拒绝、控制重连、新握手鉴权、Timeline 离线补读及直播恢复、SIGTERM 回收；独立验证强制 protected 拒绝 legacy 和非法 protected hello。mock 仅转发密文且保留 WebSocket opcode，检查凭据及业务明文不会出现在中继数据中。脱敏结果：`crates/paseo-daemon/fixtures/relay-bridge/e2ee-oracle-result.json`。
- Node legacy 用例省略 enabled 字段，验证正式入口的旧配置默认开启；`publicEndpoint=advertised.invalid:443` 仅用于展示，实际只拨号 loopback endpoint。提供的 Node daemon 密钥经跨语言真实握手及停机后不变性断言验证被复用。
- 新增正式二进制 2 项 Cargo 测试通过：relay 禁用不读取/替换故意损坏的 E2EE key；启用时非法 endpoint、损坏 key、不匹配公私钥（含 enabled 缺失的旧配置）都在报告 ready 前拒绝，固定错误文案不泄露身份/配置内容，不静默重建坏身份。
- Oracle 实测确认 Node 没有 passwordHash 时允许无凭据 hello，Rust 公共 gate 返回 password_required；严格 SDK 携 localCredential 的 protected hello 和 project.list 通过，不把此结果说成无凭据官方 UI 配对兼容。
- 已完成三轮 release 初测：每轮本地与 relay 各 1,000 次串行 `project.list`、50 个客户端各 20 次并发，共 12,000 条计时 RPC；P50/P99 均为 nearest-rank，RSS 来自 daemon `/proc`，不含 Node/mock。结果文件为 `crates/paseo-daemon/fixtures/relay-bridge/release-measurements.json`。并发 relay P99 为 93.11 / 40.17 / 30.53ms，50 客户端 RSS 为 24,040 / 24,092 / 24,192 KiB（采样峰值 24,352 / 24,420 / 24,376 KiB）；内存低于 35 MiB，但三轮中首轮 P99 超过 50ms，不能宣称此目标通过。直连 P99 为 29.31 / 17.27 / 18.54ms。首轮与 Clippy 检查存在时间重叠，逐轮结果受宿主调度影响；保留全部初测原始数据，增加无本任务编译/静态检查并行的串行复测以确认尾延迟。只说明 loopback 加密中继开销，非性能提升承诺。墙钟含 daemon 启停每场景约 0.5–3.2 秒。
- `cargo test --offline --locked -p paseo-daemon` 全部 **192 项测试 / 24 个 suite 通过**。`cargo fmt --all -- --check` 通过。标准 `cargo clippy -p paseo-daemon --all-targets -- -D warnings` 受 workspace 其他 package 与已存在 vendor `vt100` lint 阻断（缺少 package metadata / unnested or-patterns）；缩窄到 `--no-deps` 后最初发现并修正了 `secure.rs` 一处 needless borrow，修正后 `cargo clippy --offline --locked -p paseo-daemon --all-targets --no-deps -- -D warnings` 通过。未改动 vendor 或 workspace metadata 来掩盖该阻断。

- 编译与检查结束后，使用相同 release 二进制、相同脚本、相同 3 轮串行负载复测（不并行本任务其他检查）；原始结果另存 `release-measurements-serial-recheck.json`，初测不覆盖。3 轮 relay 的 50 并发 P99 为 **23.371 / 16.818 / 13.886ms**（直连 **9.376 / 4.181 / 8.000ms**），RSS 采样峰值 **24,288 / 24,284 / 24,316 KiB**，全部低于本窄口径 50ms / 35MiB 门槛；串行 relay P99 **0.928 / 0.616 / 0.496ms**，含启停墙钟 **1,458 / 1,287 / 1,135ms**。不证明系统整体在宿主抢占下的延迟保证，也不证明 5 分钟 Provider/PTY 混合负载通过。
- 独立 Node/SDK 在 release 二进制上再次通过，结果文件已更新；离线 URL/控制差分再次通过（8 URL / 14 控制 / 5 路由 / 4 元数据），未改动历史结果。最终指定命令 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge cargo test -p paseo-daemon` **192/192 通过**。
- 当前子项目可自行完成的桥接实现、TLS/Noise mock、Node/SDK、正式入口和三轮证据已完成。剩余官方无凭据配对客户端被公共 `authenticate_hello` 仅支持 localCredential 的合同阻断。§11/13 明确不可单独放宽 relay 鉴权，本子项目不改变整个 daemon 的公共授权策略；须由公共鉴权范围对齐 Node 的 passwordHash/无密码 admission 后，才能完成官方无凭据配对验收。标准全依赖 Clippy 的 vendor/workspace lint 也超出本子项目修改范围。本轮因此不报完整任务 done，避免将窄口径 SDK 携凭据成功误作官方 UI 兼容。

## 17. 第 14 轮公共准入接线合同

- 起点为干净的隔离分支，集成提交 `8818b7b49a622cfffd7fb9c856d35ac2cecc4561` 及公共鉴权 `58bdf45` 已在历史中。§11/13/16 的仅 localCredential 限制属于历史行为；本节明确将已验收的 `auth_admission::AdmissionPolicy` 接入公共入口，禁止 relay 私有放宽。
- 增加公共 `SessionAdmission`。既有 `LocalServer::bind`、`SessionServer::bind` / `bind_with_relay` 仍显式构造严格 localCredential 策略；新接线入口接收共享 `Arc<SessionAdmission>`，本地与 relay 使用同一个对象、同一个 bcrypt 并发预算。每条路径均先通过完整协议 schema 和协议版本校验，再做应用准入。
- 正式二进制从显式 home 的 `config.json` 读取 `daemon.auth.mode`：缺省或 `localCredential` 保持严格默认；仅 `nodeCompatible` 显式启用 Node resolver 语义。密码 hash 复用 Node 原生字段 `daemon.auth.password`，不读取环境密码、真实 home 或生产凭据。未知模式、null/非对象 auth、null/非字符串密码及不匹配 Node bcrypt 格式的配置必须在 ready 前脱敏拒绝，不得当作无密码放行。
- Node persisted config 要求 `password` 匹配 `^\$2[aby]\$\d{2}\$[./A-Za-z0-9]{53}$`；空串和坏 hash 属于配置错误。公共模块直接调用时空 hash 等同缺省、坏 hash 比对失败的既有语义保持不变，由其 Oracle 单独验证，不能混淆 resolver 输入与实际配置 schema。格式正确而计算无效的 hash 仍由 resolver fail-closed。
- Node 模式无密码 hash 时，合法无 auth hello 可准入；有 hash 时无 auth 为 `password_required`，正确密码或 localCredential 准入，错误/空密码及错误/空 token 为 `incorrect_password`。无论 hash 是否存在，null/非法 auth kind、坏 schema、错误协议版本不能绕过校验。严格默认路径继续拒绝无 auth / password，正确 localCredential 通过。
- bcrypt 采用公共模块的有界阻塞池；本地与 relay 的完整 hello 准入（包括等待预算和密码计算）均有超时，单个失败或慢连接不能影响健康会话、其他远端、控制心跳和统一停机。密码模式拒绝帧声明 `accepts:["password"]`，严格默认仍保留原拒绝合同。
- 新增 Node/Rust wire 差分脚本，使用真实只读 v0.18.2 resolver、协议 schema、SDK、正式二进制、私有临时 home 和 loopback mock；覆盖严格默认、显式无密码/有密码、正确/错误 password 与 localCredential、空值/坏 hash、坏 hello、隔离、重连后重新鉴权和 SIGTERM。SDK 不注入 localCredential 的 protected/legacy 配对准入须实际验证，不能宣称官方 UI 已验收。
- 通过定向/全量测试、fmt、标准全依赖严格 Clippy 后，再用本轮 release 二进制串行运行独立 Oracle 与三轮性能脚本，保留新文件，不覆盖第 13 轮历史证据。既有性能口径仍限 loopback `project.list`，不替代五分钟 Provider/PTY 混合负载或生产中继验收。

## 18. 第 14 轮实现与阶段证据

- 公共 `SessionAdmission` 已接入本地/relay 的同一 `authenticate_hello`，正式入口从显式 home 读取准入配置；既有 bind API 与缺省 mode 仍严格校验 localCredential。`nodeCompatible` 模式共享同一个 `AdmissionPolicy` 与最大 2 个 bcrypt 计算预算，完整 hello 受期限约束。
- 新增 4 项 Rust 回归（两个 E2EE、两个正式二进制测试）定向通过：本地/protected/legacy 相同准入矩阵、schema 与版本优先、密码计算和预算等待超时、坏配置 ready 前拒绝、明确 opt-in 才允许无凭据 hello。连同原桥接测试共 11 项定向通过。测试使用合成 hash 与临时端口/home。
- 独立 `relay_bridge_admission_oracle.mjs` 初次在 debug 二进制验证 **121 个 wire 场景、16 个严格 SDK 场景、4 个配置场景全部通过**。显式无密码模式下，真实 browser SDK 不提供 password/localCredential，实际完成 protected Noise、hello、project.list 及控制断线后的新连接；真实 Node legacy channel 的无凭据 hello 也通过。此结果验证 SDK 配对准入合同，不代表官方 UI 浏览器流程。
- Node `bcryptjs` 对格式正确但 cost=99 的 hash 会抛异常，真实 `websocket-server.admitPendingHello` 将其统一为 `incorrect_password`；Oracle 按实际入口捕获合同比较，Rust 公共策略同样 fail-closed。无密码时 malformed/null auth 仍在 schema 层关闭；空/坏格式 hash 在 Node 配置 schema 和 Rust 启动入口均拒绝，不能当无密码放行。
- `cargo check --offline --locked -p paseo-daemon --all-targets`、定向测试与标准 `cargo clippy --offline --locked -p paseo-daemon --all-targets -- -D warnings` 均通过；无需 `--no-deps` 或修改 vendor。指定 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge cargo test -p paseo-daemon` 全量 **205/205 通过**（26 个结果行，含 2 个零测试目标）；`cargo fmt --all -- --check`、`git diff --check` 通过。离线 URL / 控制 Oracle 再次通过 8 URL / 14 控制 / 5 路由 / 4 元数据，Node stop 后计时器为 0。
- 为新准入路径扩展 `relay_bridge_bench.mjs --node-compatible`：本地与 protected relay 使用相同显式无密码模式、hello 均不携凭据，三轮仍保留 12,000 条原始 RPC、nearest-rank、墙钟与独立 daemon RSS。新结果另存，不覆盖旧测量；release 构建结束后串行执行，禁止本任务的编译/静态检查与测量并行。

## 19. 第 14 轮最终验收与交付

- 正式 release 构建通过，验证源码提交为 `a42e443`（实现 `ca1be7e`，测试 `012b8da`）；二进制 SHA-256 为 `5200f909366700e791dd7c557d1bdd763f6446341392e086fce847d71dd8921a`。最终证据总表为 `crates/paseo-daemon/fixtures/relay-bridge/round14-validation.json`。
- release 准入 Oracle **121 个 wire / 29 个真实严格 SDK / 4 个配置场景全部通过**，结果为 `round14-admission-oracle.json`。SDK 的空密码和空 localCredential 会被客户端规范化为无 auth；有密码 hash 时因此应得到 `password_required`，与 wire 显式空密码的 `incorrect_password` 区别已实测覆盖。三类 Node 配置均覆盖控制断线后的新 hello；有密码时先验证无凭据拒绝，再通过正确密码或 localCredential 恢复健康连接。
- 原有真实 Node E2EE / SDK Oracle 在 release 上再次通过，另存 `round14-e2ee-oracle.json`，包含 protected / legacy 各五远端、密文中不泄漏凭据和 RPC、拒绝隔离、心跳、重连后 Timeline 补读与直播恢复、禁用 relay 和 SIGTERM。第 13 轮文件未覆盖。
- 构建与其他本任务检查结束后，执行 `PASEO_RELAY_DAEMON=<task-target>/release/paseo-daemon node scripts/relay_bridge_bench.mjs --node-compatible --output round14-release-measurements.json`。三轮本地 / relay 各 1,000 条串行及 50 客户端各 20 条 RPC，共 **12,000 条原始计时样本**。本地与 relay 均显式 Node 无密码模式、无 hello 凭据；P50/P99 为 nearest-rank；RSS 仅 daemon，不含 Node/mock。表内 RSS 为本轮采样峰值。

| 轮次 | 本地 50 并发 P99 (ms) | relay 50 并发 P99 (ms) | relay 串行 P99 (ms) | relay RSS 峰值 (KiB) |
| --- | --- | --- | --- | --- |
| 1 | 6.534 | 17.706 | 0.805 | 25,176 |
| 2 | 7.401 | 18.760 | 0.630 | 25,084 |
| 3 | 6.380 | 16.577 | 0.546 | 25,152 |

- 三轮窄口径 P99 均低于 50ms，最高 RSS **24.59MiB**，低于 35MiB；完整墙钟、原始 RPC 和 VmHWM 保存在结果文件。不同轮次/准入模式/宿主负载不能拿来冒充优化收益，未测 Node daemon 基线，因此不报告提速或内存降低百分比。
- W3.2 的出站 TLS、独立 Noise 多会话、远端高优队列、指数退避重连、心跳停机、loopback mock、独立 Node/SDK 和三轮延迟/RSS 交付已完成，公共鉴权接线阻塞已解除。保持严格默认；要显式选择 Node 无密码准入，将 `{"daemon":{"auth":{"mode":"nodeCompatible"}}}` 片段合并到已有配置；设置密码时同一 auth 对象添加有效 bcrypt hash 的 `password` 字段，不接受明文或空值。
- 当前没有 W3.2 主机实现阻塞。**尚未验收**官方 UI 浏览器流程、生产中继和五分钟 Provider/PTY 混合负载；它们属于后续产品整体验收，不包含在本次 loopback 子项目的 done 范围。没有读取生产凭据、连接 6767 / 线上中继或修改主 worktree / Node 安装目录。

## 12. 第 8 轮正式实现记录

- 已同步 `paseo-relay` 的实际 `Transport` / `SecureChannel` 接口；daemon 每个 relay 数据 WebSocket 独立建立 protected 或 legacy channel，TLS、Noise 和 hello 凭据三层分别校验，应用帧经同一公共 `SessionDispatcher` 进入远端高优队列。
- 已把正式 bridge 生命周期接入 `SessionServer` 和 `paseo-daemon` main：显式 home 读取 relay 配置、server-id、daemon keypair；relay 未启用时不创建 bridge 或 keypair，停机统一回收控制、数据和本地会话任务。
- loopback E2EE 测试覆盖 protected / legacy 正向会话、公共 localCredential 鉴权、项目列表业务分发以及 malformed handshake 不进入 dispatcher；测试端口全部由 `127.0.0.1:0` 分配。
- 与官方 v0.18.2 的已知兼容边界保持明确：仅有 pairing 公钥而没有 localCredential 的客户端会被公共 hello 鉴权拒绝；不能把 TLS 或 Noise 握手当作 daemon 业务授权。官方客户端使用 daemon localCredential 时，受保护 relay 通道的帧合同一致。
- 本轮新增/修正测试时发现并修复 mock relay 角色错误：daemon 是出站 WebSocket client，loopback mock 必须以 WebSocket server 接受数据 socket，再作为 E2EE client 发起握手；此前错误使用 client upgrade 会得到 HTTP 版本错误，未代表产品实现缺陷。
- 尚未填报官方 UI、线上中继、完整负载 P99/RSS；这些属于后续独立验收，不以当前 loopback 功能测试冒充。

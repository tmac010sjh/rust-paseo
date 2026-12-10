# W4.1 原版 Node client / CLI 双向互通验收 PRD

- 子项目：`rp-4a-node-client-compat-e2e`，第 10 轮自动验收超时修复
- 上位需求：[rust-paseo-core.md](rust-paseo-core.md) §3.4、§4.1–2
- 基线：本机只读 `@getpaseo/{cli,client,protocol}` **0.18.2**
- 前置依赖：`rp-3a-daemon-ws-core`、`rp-3b-daemon-relay-bridge`、`rp-3c-rust-cli`
- 当前状态（第 10 轮）：**自动验收超时修复已完成并重测通过**。真实 SDK 的 project/workspace 初次创建与可见性读取改为每请求 10 秒有限等待，并给超时报告补齐操作标签；未增加重试或放宽协议/业务断言。指定 Cargo + 默认 Node 连续命令本轮退出 0（480 / 97 项通过），两次串行默认重放均 97/97，离线回归 46/46。原始间歇超时、确定性旧边界复现和诊断限制见 §23–24，三轮 release 对比沿用 §21。

## 1. 交付与路径台账

| 文件 | 职责 |
| --- | --- |
| `docs/prd/rp-4a-node-client-compat-e2e.md` | 本需求、合同、前置差异与验证口径 |
| `tests/e2e_node_compat.mjs` | 验收入口、真实包 Oracle、未来 Rust 差分入口、JSON 报告 |
| `tests/node_compat/harness.mjs` | 原版包定位、隔离环境、端口约束、受控进程、差分与脱敏 |
| `tests/node_compat/oracle.mjs` | 仅内存的 WS 协议夹具；不启动任何 Provider / 子 Agent |
| `tests/node_compat/daemon.mjs` | 真实 Rust Daemon 的隔离启动、就绪读取、凭据与退出清理，以及有限 SDK/CLI 冒烟 |
| `tests/node_compat/daemon.test.mjs` | 启动失败、就绪分块、超时、输出上限、异常退出与清理反例 |
| `tests/node_compat/integration.mjs` | 真实 SDK/CLI 三方向、完整 PID 发现适配、离线 Provider 注入、状态/副作用/持久化断言 |
| `tests/node_compat/node-daemon-worker.mjs`、`tests/node_compat/controlled-provider.py` | 原版 Node Daemon 隔离子进程与 Pi/Claude 离线协议进程，禁止真实模型调用 |
| `tests/node_compat/relay.mjs` | 原版严格 SDK 经随机回环 protected Noise 的真实生命周期、重连与回收 |
| `tests/node_compat/benchmark.mjs` | 三轮串行同 SDK release 耗时、status 延迟与 Daemon/进程树 RSS 对比 |
| `crates/paseo-daemon/src/session_context.rs`、`crates/paseo-daemon/tests/node_sdk_creation.rs` | 真实 SDK 所选现代/旧版创建、receipt 订阅、独立连接幂等及嵌套 compound 回归 |
| `crates/paseo-cli/src/args.rs`、`crates/paseo-cli/src/execute.rs` | Oracle 揭示的 project create 命令及缺失 Agent 错误投影补齐 |
| `tests/fixtures/node_compat/*round9*.json` | 正式双向集成、独立 golden 差分、三轮串行基准与门禁脱敏证据；无效首轮基准另行标注 |
| `tests/fixtures/node_compat/{integration-round10-report,validation-round10,outer-gate-round10-failure}.json` | 本轮指定原命令、两次串行默认重放、延迟/丢响应回归、旧 deadline 复现和外层失败摘要；保留诊断限制 |
| `tests/node_compat/wire.mjs`、`tests/node_compat/wire.test.mjs` | 只读原版 schema WS workspace 探针及负例，不走 SDK legacy 合成路径，不冒称原版 SDK |
| `tests/fixtures/node_compat/daemon-smoke-round5-report.json` | 第 5 轮真实 Daemon 有限冒烟证据，保留 fullInterop=false；仅证明 SDK/CLI fallback 观察，不作为直接 workspace 列表证据 |
| `tests/fixtures/node_compat/daemon-smoke-round6-report.json` | 第 6 轮重启前后真实 workspace 查询及归档副作用证据，保留全互通 pending |
| `tests/fixtures/node_compat/daemon-smoke-round7-report.json` | 第 7 轮真实 SDK / CLI status RPC 与同 home 重启的有限冒烟证据，保留全互通 pending |
| `tests/fixtures/node_compat/daemon-smoke-round3-report.json` | 第 3 轮真实 Daemon 有限冒烟证据；不代表全闭环互通 |
| `tests/fixtures/node_compat/validation-round3.json` | 第 3 轮离线/Cargo/Oracle/真实有限冒烟验证汇总 |
| `tests/fixtures/node_compat/daemon-smoke-round3-before-fix.json` | 修复前真实 SDK 读取不存在 Agent 的失败证据 |
| `crates/paseo-daemon/src/dispatch.rs`、`crates/paseo-daemon/tests/session_dispatch.rs` | 由真实 SDK 发现的不存在 Agent 返回合同修复与回归 |
| `tests/fixtures/node_compat/v0.18.2.json` | 正反例协议语料与稳定实体数据 |
| `tests/node_compat/contract.test.mjs` | 离线协议、安全边界、乱序关联、失败路径与慢 workspace 响应 / deadline 回归 |
| `tests/node_compat/README.md` | 重放命令、报告解释、后续接入步骤 |
| `tests/fixtures/node_compat/cli-golden.json` | 真实 Node CLI 对固定语料的归一化 JSON 输出基线（含错误输出通道） |
| `tests/fixtures/node_compat/oracle-report.json` | 第 1 轮脱敏实测证据（模式明确为 Oracle） |
| `tests/fixtures/node_compat/oracle-round2-report.json` | 第 2 轮含现代创建分支的 Oracle 实测证据 |
| `target/node-compat/` | 被 git 忽略的临时 home 与运行报告 |

本 PRD 自带路径台账；本任务不修改 `AGENTS.md` / `docs/ROADMAP.md`。

## 2. 预研交付

1. 从原版导出入口加载真实 client 和协议 schema，不重新实现一个 Node client 冒充原版。
2. 构建随机回环端口的内存 WS 夹具，用真实 client 验证 hello、status、project/workspace、create、inspect、timeline、send、cancel、archive。
3. 用原版 Node CLI 对夹具执行 status / project / workspace / ls / inspect / logs / send / stop / archive，并断言 JSON 合同与状态副作用。创建实体只调用 client 对内存夹具的 API；不执行 `paseo run` / `paseo agent`，不派生模型会话。
4. 提供可复用的 Oracle 差分入口：同样的 CLI 向量可送给后续 Rust CLI，逐命令比较 JSON 及错误结构。夹具是受 schema 校验的合成服务，不声称等同于真实 Node Daemon。
5. 离线测试、Cargo 工作区测试通过后提交阶段成果；依赖未完成时交还监督器等待。

## 3. 固定线缆合同

对照 `@getpaseo/protocol/dist/messages.js` 与 `@getpaseo/client/dist/daemon-client-core.js`：

- WS 路径 `/ws`。客户端先发顶层 `{type:"hello", clientId, clientType:"cli", protocolVersion:1, capabilities}`。
- 成功消息为 `{type:"session", message:{type:"status", payload:{status:"server_info", serverId, version, protocolVersion:1, features}}}`。不存在额外假定的 `hello_ack`。
- 请求 envelope 为 `{type:"session", message:{type, requestId, ...args}}`。响应为 `{type:"session", message:{type, payload:{requestId, ...result}}}`；关联 ID 位于不同层，必须精确匹配，允许多请求乱序响应。
- 心跳含顶层 `ping` / `pong`，与 session 内带 ID 的 `ping` / `pong` 分别处理。
- 未知 / 失败 RPC 使用带相同 `requestId` 的 `rpc_error`，不可依赖 stderr 文本代替结构化失败。
- `server_info.features.daemonStatusRpc=true` 才允许 `daemon.get_status.request`。
- **真实 client 实测**：必须声明 `workspaceMultiplicity=true` 才直接发送 `fetch_workspaces_request`；不声明时严格 client 会改发 `fetch_agents_request` 并本地合成 workspace，Node CLI 的 lean client 则仍发 workspace 请求。夹具明确声明此能力，测试两种 client 都走预期合同。
- 创建协议按 feature 协商。旧分支夹具声明 `creationLifecycle=false`，验证 client 的 `create_agent_request` → `status.agent_created` 兼容分支。第 2 轮另起隔离夹具声明 `creationLifecycle=true`，验证 `agent.create.request` → `agent.create.update` / `agent.create.response`；正式阶段必须在真实 Daemon 重跑两类合同。

| 行为 | 原版请求 → 原版响应 |
| --- | --- |
| status | `daemon.get_status.request` → `daemon.get_status.response` |
| project ls / create / delete | `project.list.request` / `project.add.request` / `project.remove.request` → 各自 `.response` |
| workspace ls | `fetch_workspaces_request` → `fetch_workspaces_response`（`entries`, `pageInfo`） |
| create | `create_agent_request` → `status`（`status:"agent_created"`, `requestId`, `agent`） |
| inspect | `fetch_agent_request` → `fetch_agent_response`（`agent`, `project`, `error`） |
| logs | `fetch_agent_timeline_request` → `fetch_agent_timeline_response`（`epoch`, `window`, cursors, `entries`, `error`） |
| send | `send_agent_message_request` → `send_agent_message_response`（`accepted`, `error`） |
| stop | `cancel_agent_request` → `cancel_agent_response`（原版 CLI 已实测，状态由 running 变 idle） |
| archive | `archive_agent_request` → `agent_archived`（`archivedAt`） |

所有夹具收发消息必须经过原版 WS schema 验证；负例覆盖错误 envelope、缺失必填字段、错误 ID、RPC 失败和不存在的 agent。

## 4. CLI 与生命周期合同

- 所有 Node CLI 命令显式 `--host 127.0.0.1:<ephemeral> --json`；独立 `PASEO_HOME` / `HOME` / XDG 目录。`--host` 与 `--home` 是否可同时使用以原版解析器为准，不把二者误当独立选择器。
- CLI 成功 stdout 必须恰好一个 JSON 文档（允许首尾空白），退出码 0。**实测差异**：v0.18.2 失败时 stdout 为空、JSON 错误写 stderr 且退出码 1；测试按此冻结通道，禁止把非 JSON stderr 错当机器可读错误。
- `send` 明确使用 `--no-wait` 验证消息接收及 timeline 副作用；默认会等待 Provider 完成，预研不启动 Provider。
- 比较时对象键顺序无关，数组顺序、null / 缺失、数字 / 字符串等差异必须保留。只允许显式白名单归一化临时路径和本次 endpoint，以及 `ls` 的 `created` 人类相对时间字符串（先检查类型与语法，再转换为 `<relative-age>`）；固定夹具的时间、进程号和运行时路径本身稳定，无需丢弃这些字段。不能删除未知字段掩盖不兼容。
- status 必须可达，project create 后能列出且 delete 后消失；workspace 列表至少含已知隔离实体；inspect ID 与创建结果相同；logs 必须包含指定测试消息；send 必须实际增加 timeline；stop 必须观察到取消状态；archive 后 inspect 带归档时间且默认列表不包含该实体。
- 差分使用分别初始化的同构内存状态，避免 Node 测试改变 Rust CLI 随后看到的输入。
- 正式 `run` 验收只允许无真实模型调用的受控 Provider；待前置 Provider / Daemon 给出隔离注入合同后接入。当前禁止通过 CLI 派生 Agent 的执行纪律优先；本轮不调用 `paseo run`。

## 5. 隔离、超时与清理

- 仅绑定 `127.0.0.1`，由 `listen(0)` 分配随机端口；拒绝生产端口 **6767**、远端主机、隐式默认 host、含凭据或 query 的 endpoint。不得扫端口。
- 临时文件仅落于当前 worktree `target/node-compat/`；仅删除本次创建的临时目录。读取原版安装只定位包及协议，绝不写入安装目录。
- 子进程用参数数组、`shell:false`；只继承 PATH / locale 等运行必需项，不继承生产 Token、Paseo 密码或代理。每命令设超时与输出上限，超时后终止本次创建的进程；服务/WS 在 finally 中释放。
- 报告不记录 auth、Cookie、Token、原始 stdout/stderr 或随机临时 home；只保存命令标签、结构化断言、脱敏差异和耗时。

## 6. 报告合同

```json
{
  "schemaVersion": 1,
  "baselineVersion": "0.18.2",
  "mode": "oracle",
  "status": "passed",
  "fullInterop": false,
  "checks": [{"id":"node-cli.status", "status":"passed", "durationMs":0}],
  "pending": ["node-client-to-rust-daemon", "node-cli-to-rust-daemon", "rust-cli-to-node-daemon"],
  "summary": {"passed":1, "failed":0},
  "metrics": {"performanceComparison":null, "memoryComparison":null}
}
```

- `mode`: `oracle` / `differential` / `integration`。只有真实 Rust/Node Daemon 双向全闭环完成的 `integration` 才能令 `fullInterop=true`。
- 正式默认命令 `node tests/e2e_node_compat.mjs` 在依赖未接入时输出 `status:"blocked"` 并非零退出，不能静默降级到 Oracle 或 skip 后返回成功。
- Oracle：`node tests/e2e_node_compat.mjs --oracle`；离线单测：`node --test tests/node_compat/contract.test.mjs`。
- 差分：`node tests/e2e_node_compat.mjs --oracle --rust-cli <absolute-binary>`。真实 Node CLI 与指定 Rust CLI 分别连接独立的同构夹具。未提供 Rust CLI 不声称已差分。
- 可指定 `--report <worktree-path>` 写脱敏 JSON，stdout 同时输出同一份 JSON。

## 7. 正式阶段待完成

1. W3.1 的 `paseo-daemon --home <absolute-temporary> --listen 127.0.0.1:0 --worker-threads 2` 合同及有限 SDK/CLI 探针已在第 3 轮实测；复用适配器，待其余 W3 合入后核对最终二进制、relay 和 CLI 启动合同。
2. 构建并启动 Rust Daemon，跑同一真实 client / CLI 全闭环；不允许只验证夹具。
3. 独立启动原版 Node Daemon（关闭 relay、自动 provider 发现和任何生产入口），由 Rust CLI 对拍；覆盖新旧 creation feature、鉴权错误、断连、归档持久化。
4. W3 relay 依赖就绪后按其接口接入隔离中继（本轮不访问生产中继）。
5. 完整验收：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo test --workspace && node tests/e2e_node_compat.mjs`。只有该命令通过并且三方向已完成方可 done。当前纪律禁止将构建产物写入 `/dev/shm`。

预研耗时只说明测试运行时间，不作为 Daemon P99 / RSS 或相对 Node 性能结论。

## 8. 第 1 轮实测交付

- `node --test tests/node_compat/contract.test.mjs`：**25/25 通过**，0 skip；包含正反例 schema、完整真实 SDK 生命周期、乱序 / 错 ID / 错误 / 畸形 / 超时 / 断连 / 鉴权响应、隔离环境、进程强制终止、UTF-8 分块与报告路径保护。
- `node tests/e2e_node_compat.mjs --oracle`：**33/33 检查通过**，其中包版本 1 项、SDK 生命周期 12 项、原版 CLI 向量 20 项；20 条输出均与已提交的真实 CLI 基线逐字段一致。
- 历史记录：上一轮 Cargo 工作区测试通过，当时工作区只有 bootstrap 协议版本单测，使用的是旧版内存盘构建目录。本轮及后续只使用 §7 指定的磁盘构建目录；本轮验证范围单独记录，不沿用旧结果。
- 默认正式入口：单测实测返回 `status:"blocked"`、退出码 **2**、`fullInterop:false`，列出三个 W3 前置依赖，符合预研阶段不得误报完成的约定。
- 脱敏证据：`tests/fixtures/node_compat/oracle-report.json`；重放说明：`tests/node_compat/README.md`。所有服务和子进程均已清理，临时 home 目录已删除。
- 限制：未测试真实 Rust Daemon / Rust CLI / 原版 Node Daemon 双向互通，未执行 CLI `run` 或任何模型子会话，未测 P99 / RSS / 性能提升。预研完成后等待 W3 合入再开始正式实现。

## 9. 第 2 轮补充合同（实现前冻结）

- `startOracle` 通过显式选项 `creationLifecycle:true` 启用现代创建；默认保持旧分支及已提交的 20 条 CLI 基线。两种夹具均只操作内存，不启动 Provider。
- `agent.create.request` 必须携带关联 `requestId`、幂等键、`subscribe:true` 和原始 UTF-8 prompt。成功更新依次为 `accepted` / `agent_ready` / `prompt_started` / `completed`；终态 response 含相同请求 ID、agent 和 creation snapshot。
- SDK `onEvent` 必须收到对应幂等键和严格递增 revision；显式负例夹具可插入旧 revision、重复 revision、无关幂等键的更新，测试这些消息不会推进当前观察者。
- 相同幂等键和同一意图的并发 SDK 调用只应发送一次现代创建请求，两个观察者均收到终态；同键不同 prompt 应失败而不产生第二条请求。此项只验证原版 **client 的去重**，不声称验证 Daemon 服务端持久化幂等。
- 失败更新 `phase:"failed"` 含 `error` / `errorCode` / `failedStage`；最终 response 的 `agent:null` 和错误必须令 SDK 拒绝，夹具内不得出现成功 agent。
- 创建调用使用有界 deadline，确保现代 SDK 的默认无限 RPC 等待不会挂住验收进程。报告新增独立 modern 检查；Oracle 仍保留 `fullInterop:false`。
- 默认正式入口继续以退出码 2 阻塞，原因改为“真实适配器尚未接入”，不能继续声称已合入的 Daemon 仅打印版本。报告的 `dependencies` 列出当前尚未完成的 W3.2 / W3.3；`pending` 仍列出三条尚未实测的真实互通方向。
- 已核对的 Daemon 启动合同：`paseo-daemon --home <absolute-temporary> --listen 127.0.0.1:0 --worker-threads 2`，stdout 一行 JSON `{event:"listening",address:"127.0.0.1:<port>"}`；凭据只能从本次临时 home 的 `local-credential` 私下读取并用于 hello，不得写进报告。当前仅静态核对 `crates/paseo-daemon/{src/main.rs,tests/daemon_binary.rs}`，不声称本套件已启动或联通它。

## 10. 第 3 轮有限真实 Daemon 探针合同（实现前冻结）

- W3.1 已合入；W3.2 relay bridge、W3.3 CLI 的交接仍为 `done=false`。本轮独立验证已经可用的前台 Daemon，不代替前置子项目实现新功能；仅修复本套件实测发现、且已核对原版行为的最小兼容差异。默认正式入口仍退出 2，预研进度保持 30%，`pre_research_done=true`。
- 可选 `--daemon-smoke <absolute-executable>` 与 `--oracle` / `--rust-cli` / `--record-golden` 互斥。报告使用 `mode:integration, scope:daemon-smoke, fullInterop:false`，保留三条正式方向为 pending；有限冒烟成功不能替代默认完整验收。`compatibilityGaps` 中的 feature 缺失表示正式场景覆盖/接入尚缺，不把所有可选 feature 的缺失都等同于线缆错误。
- 启动仅使用当前 sandbox 的 `PASEO_HOME`、`--listen 127.0.0.1:0` 和两个 worker。临时 project 内先 `git init`，避免继承本 worktree 的 Git 根目录。以首行严格 `{event:"listening",address}` 确认可达 endpoint，先经过生产端口/远端拒绝器再建立任何连接；异常行、提前退出、就绪超时和输出上限必须终止本次进程组。
- 只从该临时 home 私下读取凭据，为真实 SDK 提供 `localCredential` 回调；验证无凭据和错误凭据均拒绝。不在报告、命令行、错误消息或测试 stdout/stderr 中保存凭据。结束时关闭 SDK/WS，SIGTERM 并有界等待，必要时 SIGKILL；随后删除本次 sandbox。
- 真实 SDK 只做 hello、ping、project 增删查和不存在实体读取；真实 Node CLI 只做 project/workspace/agent 列表与不存在实体错误。整个探针不创建 Agent、不执行 run/agent、不启动 Provider，不声称完成生命周期。
- 静态核对发现当前 `server_info` 未声明 `daemonStatusRpc` / `workspaceMultiplicity`，`creationLifecycle=false`，且前台二进制不写 `paseo.pid`。这些是完整验收待解决的兼容差异，必须作为有限报告的 `compatibilityGaps` 列出；不通过修改 PRD 假定它们已经兼容。
- 原版 Node CLI 的本地凭据自动发现要求 `PASEO_HOME/paseo.pid.listen` 匹配显式 `--host`。探针可在自己的临时 home 写入仅含本次子进程 PID 与 endpoint 的发现夹具，报告明确列出此适配，不声称测试了 Daemon 原生 PID/就绪文件。测试成功后删除该夹具；绝不伪造生产进程信息。
- 真实冒烟覆盖未认证拒绝、原版严格 SDK 的 schema 校验、实际项目状态增删、副作用后的 CLI 读取、CLI 错误码与输出通道，以及退出后临时 home 清理。进程适配器另用无 Provider 的受控进程测试分块就绪、非法地址、提前退出、超时强杀、输出上限和就绪后崩溃。
- 首次真实运行 11 项通过、1 项失败：Rust `fetch_agent_response` 对不存在 Agent 带 `error:"Agent not found"`，令真实 SDK 抛错；原版 Node `server/session.js:handleFetchAgent` 明确返回 `agent:null, project:null, error:null`，与本套件原始 Oracle 一致。实现前记录该差异：仅修复该缺失分支，并以 Rust dispatcher 回归及原版 SDK 重跑验证；保留修复前脱敏报告，不修改 Oracle 基线来掩盖差异。该修复不包含完整标识符/前缀/标题解析。

## 11. 第 3 轮验证与交付

- 已将上一轮留存的现代创建协议变更验证后提交为 `1de25f4`；本轮真实 Daemon 适配器、有限探针和不存在 Agent 的兼容修复提交为 `a6c7732`。证据汇总见 `tests/fixtures/node_compat/validation-round3.json`。
- `node --test tests/node_compat/contract.test.mjs tests/node_compat/daemon.test.mjs`：**41/41 通过**、0 skip，其中 30 项协议/SDK 合同、11 项真实进程适配器测试。公开权限凭据反例最初受宿主机 umask 影响，现已显式 chmod 并补充意外成功时的 finally 清理；该失败尝试留下的本次测试进程均已终止并确认消失，最终 tmp 目录为空。
- `node tests/e2e_node_compat.mjs --oracle`：**37/37 通过**，20 条原版 CLI 输出仍与已提交基线完全一致，未改写 baseline。
- `node tests/e2e_node_compat.mjs --daemon-smoke <task-target>/debug/paseo-daemon`：**19/19 通过**，原版 SDK 与 CLI 实际连接随机端口 Rust Daemon，无凭据/错误凭据拒绝、项目副作用、缺失实体读取、正常停机与临时目录删除均通过。保留三条完整方向 pending，`fullInterop=false`；报告明确标记本地发现夹具及缺失 feature。
- `cargo test -j 2 -p paseo-daemon --test session_dispatch`：**8/8 通过**，包含新增缺失 Agent 的 null 回归、已有持久化和 50 WS 客户端测试；`cargo build -j 2 -p paseo-daemon` 通过。全部 Cargo 使用 §7 指定的磁盘 target 与 `CARGO_INCREMENTAL=0`。
- 本轮改动的两个 Rust 文件 `rustfmt --check`、新增/修改 JS 的语法检查和 `git diff --check` 通过。`cargo fmt --all -- --check` 发现已有 `crates/paseo-daemon/tests/checkout_subscriptions.rs` / `vendor/vt100/` 格式差异；本任务不批量修改这些无关文件，不声称全工作区格式检查通过。
- 默认正式入口重放仍为 `status:blocked`、退出 **2**，`fullInterop:false`。交接核对时 relay / Rust CLI 均为 **55%、done=false**；当前仍是预研阶段，本轮交付不触发 done。未执行 CLI run/agent 或真实模型调用，未接触生产 home/6767/生产中继，未测 P99/RSS/性能提升。

## 12. 第 4 轮本地持久化重启探针

- 在已有 `--daemon-smoke` 隔离项目创建完成后，先关闭原版 SDK 的 WS 会话并有界停掉 Rust Daemon；复用同一绝对临时 home 和本轮已经建立的 sandbox，重启同一 Daemon 二进制并重新用原版 SDK 建立认证连接。
- 必须验证重启后 `serverId` 不变，原版 SDK 的项目列表仍含创建得到的相同 `projectId` / 路径；CLI 的 `paseo.pid` 测试发现记录应在重启之后才生成，内容只含新子进程 PID 和本轮 endpoint。
- 报告用独立 check 明确证明的是同一临时 home 上的本机 Daemon 进程重启持久化与 SDK 重连；不推导 relay 重连、跨 home 迁移、凭据轮换、Agent/Provider 状态恢复或完整互通。
- 仍不得创建/运行 Agent，不启动 Provider，不访问生产 home、6767 或生产中继。`rp-3b` relay 与 `rp-3c` Rust CLI 前置未 done 时，默认正式入口保持 blocked、`fullInterop=false`，进度不超过预研上限。

## 13. 第 4 轮验证与交付

- `tests/node_compat/daemon.mjs` 在项目创建后关闭原版 SDK 与 Daemon，复用同一 sandbox 重启真实 Daemon，再以原版 0.18.2 SDK 验证 `serverId` 和项目记录跨进程重启保持一致。随后 CLI 发现夹具使用的是新 Daemon PID。实现没有触发 Agent 或 Provider。
- `node tests/e2e_node_compat.mjs --daemon-smoke <task-target>/debug/paseo-daemon`：**20/20 通过**；脱敏结构化证据为 `tests/fixtures/node_compat/daemon-smoke-round4-report.json`。报告明确保持 `fullInterop:false`，并记录 3 个缺失 feature 和本地 CLI discovery 适配，未冒称完整兼容。
- `node --test tests/node_compat/contract.test.mjs tests/node_compat/daemon.test.mjs tests/node_compat/wire.test.mjs`：**43/43 通过**、0 skip，其中原有 30 项协议/SDK 合同、11 项真实进程适配器和 3 项只读 wire 探针；wire 探针覆盖真实 schema 解析、认证拒绝、RPC 错误、乱序 ID、超时、断线、畸形响应和 endpoint 保护。
- `node tests/e2e_node_compat.mjs --oracle`：**37/37 通过**，20 条 Node CLI golden 向量未变。重启和 wire 场景只加入真实 Daemon smoke，不改 Oracle 基线。
- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e RUST_TEST_THREADS=1 cargo test --workspace -j 1`：全工作区所有测试与 doctest 通过；本轮仅见既有 manifest unused-dependency 警告。
- `node tests/e2e_node_compat.mjs` 仍如合同返回 `status:"blocked"` / 退出码 **2**；此处不是验收成功。最新 W3.2 relay 与 W3.3 Rust CLI handoff 仍 `done:false`，需要等待合入后才可完成 Node↔Rust 全闭环、relay 及反向 Rust CLI 对拍。

## 14. 第 4 轮收尾检查

- [ ] Node client/CLI → Rust Daemon 全生命周期，包括 modern creation、受控 run、流式日志、stop/archive。
- [ ] 原版 Node Daemon 隔离启动，由真正 Rust CLI 完成反向差分。
- [ ] relay/E2EE 的临时隔离端到端接入。
- [ ] 依赖完成后默认 `node tests/e2e_node_compat.mjs` 返回 0，且三条方向无 pending，方可 done。

## 15. 第 5 轮隔离 Workspace 生命周期探针（实现前冻结）

- 本轮继续只扩展 `--daemon-smoke`，不解除默认正式入口阻塞，也不宣称完成 Agent/Provider/Relay 或 Rust CLI 互通。
- 使用真实 Node SDK 在此前已注册的临时 project 下创建一个全新的子目录 workspace（不传 `agent`、prompt、worktree 或 provider 配置）；新目录只存在于本次 sandbox。验证响应的 workspace ID、路径、project ID 和无 Agent 状态。
- 保持 workspace 于同一临时 home 上重启 Rust Daemon；重连后通过原版 Node CLI 检查 `workspace ls`。若未声明 `workspaceMultiplicity` 导致原版 CLI 的 agent-backed fallback 看不到无 Agent workspace，则把实际缺失明确记入 `compatibilityGaps`，不误报列表兼容；随后仍以原版 Node CLI 执行 `workspace archive <id>`，验证归档响应及后续状态。若 Daemon 声明该 feature，则要求列表必须返回已创建记录。该场景验证 Node SDK 写入、Daemon 持久化重启、Node CLI 查询/变更边界，不等价于完整互通。
- 若实际验证暴露 wire / schema 差异，仅在核对官方 v0.18.2 行为和 workspace 实现后作最小修复；不得放宽断言、伪造响应或改写原 Oracle golden。Agent 创建/执行、Provider 启动、relay 和 Rust CLI 仍禁止/待前置。
- 报告采用独立 check ID；保留现有所有 `compatibilityGaps`，并在观察到 feature fallback 时追加 `WORKSPACE_MULTIPLICITY_HIDES_EMPTY_WORKSPACE`；三条方向 `pending` 不变、`fullInterop` 继续为 false。证据写入 `tests/fixtures/node_compat/daemon-smoke-round5-report.json`，不得含临时路径或凭据。
- 该 Workspace 探针只覆盖不启动 Agent/Provider 的 workspace 记录创建、重启持久化、CLI 列出与归档；不能抵销第 14 节列出的未完成项。

## 16. 第 6 轮补足 Workspace 持久化证据（实现前冻结）

- 接收第 5 轮超时留下的未提交 workspace 探针与 22/22 报告。检查发现：未声明 `workspaceMultiplicity` 时 SDK/CLI 走 Agent 合成路径，重启后的空列表不能独立证明 workspace descriptor 已恢复，归档后的空列表也不能独立证明直接列表的副作用；第 5 轮报告仅证明这些 SDK/CLI 调用成功及已披露的 fallback 行为，不能用空结果推导直接列表兼容。
- 新增明确命名的只读 WS 探针，使用安装的真实协议 schema 校验 hello、请求和响应，直接发送 `fetch_workspaces_request`。它是验收辅助工具，不是原版 SDK，不修改 SDK feature、原版安装、Daemon 或 Oracle golden，不填补正式互通 pending。
- 只连接经过现有 endpoint guard 的本次临时 Daemon，私下复用该临时 home 的 `localCredential`；每次请求有独立 request ID、有界连接/RPC deadline、最大帧限制，所有成功/失败路径均关闭 socket，错误只输出固定代码。覆盖无 feature 时不走 Agent 合成、乱 ID、RPC 错误、schema 错误、超时、断连、认证拒绝和不安全 endpoint。
- SDK 创建后直接查询必须出现同 ID、project、目录和 descriptor；关闭 Daemon 并用同一临时 home 重启后再直接查询，要求 descriptor 完全一致。Node CLI 归档后直接查询必须删除该 workspace，且原 project 成为空项目；保留真实 SDK/CLI 的 fallback 观察及 gap。
- 每个直接查询用独立 `wire-to-rust.*` check，报告 adapters 明确披露绕过 SDK legacy 合成。新证据写入 `daemon-smoke-round6-report.json`，第 5 轮历史报告保持原样；所有报告继续 `fullInterop=false`，三条正式方向 pending。
- 复跑离线协议/进程/只读 WS 测试、37 项 Oracle、有限 Daemon smoke；本轮不修改 Rust 实现，复用本任务指定 target 构建当前 Daemon 并运行所需 Rust 回归。默认入口仍须以 blocked / exit 2 拒绝误报。预研交付提交后写 handoff（75%、`pre_research_done=true`、外部依赖 blocked），交还监督器等待前置完成，不再增加无关预研轮次。

## 17. 第 7 轮已合入 Status RPC 的真实验收（实现前冻结）

- 新合入的 `4b845bc` 已声明 `daemonStatusRpc=true` 并实现 `daemon.get_status.request`；历史 smoke 仅记录 feature 缺失，没有实际验证该新增 RPC。本轮只补本目标范围内的 status 验收，不实现外部 CLI/relay，也不扩展 Agent / Provider / run 场景。
- 原版严格 SDK 在 CLI discovery 适配前调用 `getDaemonStatus`，显式请求 ID、`includeProviders:false` 和有界 timeout；校验返回 ID、server ID、Daemon 版本、实际本次子进程 PID、可解析启动时间、非空绝对 runtime 路径、空 providers、禁用 relay 和空 terminal cleanup 列表。若原生 PID 记录缺失导致 `listen:null`，报告追加 `NATIVE_STATUS_LISTEN_UNAVAILABLE`，不能把测试发现记录补齐后的地址误当原生就绪证据。
- 同 home 重启之后、CLI discovery 适配之后，再通过严格 SDK 校验 status 的 server ID 不变、PID 更新且 `listen` 等于本轮随机 endpoint。允许只查询 Provider 可执行文件可用性（当前实现是文件检查），不得启动任何 Provider 进程或模型会话。
- 原版 Node CLI 执行 `status --host <本轮 endpoint> --json`，必须退出 0、输出到 stdout，且完整 JSON 等于本次 SDK status 所导出的 CLI 合同（host、serverId、daemonVersion、workerPid、daemonNode、providers、relay、connectedDaemon）；不得移除未知字段掩盖差异，不改 20 条 Oracle golden。
- 默认入口的阻塞原因改为“依赖实现尚未全部合入此 worktree”，不继续声称 relay 子项目未完成；报告保留两项依赖 ID 与三条正式方向 pending。第 7 轮脱敏证据写入独立报告，不改历史报告。复跑 Node 离线/Oracle、真实 smoke 和本任务磁盘 target 的 Cargo 工作区测试后提交。
- 当前可独立完成的预研交付已经齐备。收尾 handoff 使用本轮明确的 `85%, pre_research_done:true, done:false`，同时如实说明外部依赖/合入阻塞，交还监督器等待，不反复扩展预研。

## 18. 第 7 轮验证与交付

- 新增 3 项有限真实互通检查：严格原版 SDK 的重启前 status、同 home 重启后的 status，以及原版 Node CLI status 完整 JSON 与 SDK metadata 的对照。当前 Daemon 原生返回 `listen:null`，测试专属 discovery 适配后才有地址；报告明确记录此 gap。未修改 Daemon、外部依赖或 20 条 Oracle golden。
- `node --test tests/node_compat/contract.test.mjs tests/node_compat/daemon.test.mjs tests/node_compat/wire.test.mjs`：**44/44 通过，0 skip**（30 项协议/SDK 合同、11 项进程适配、3 项 wire）。这是本轮实际 runner 总数；第 6 轮交接的 43/43 为旧记录，本轮不沿用该计数。
- `node tests/e2e_node_compat.mjs --oracle --report target/node-compat/oracle-round7-report.json`：**37/37 通过**，20 条真实 Node CLI 基线保持不变。
- 指定磁盘 target 构建 `paseo-daemon` 后，`--daemon-smoke`：**28/28 通过**；证据为 `tests/fixtures/node_compat/daemon-smoke-round7-report.json`。`fullInterop:false`，三条正式方向均 pending；所有本轮临时 home 已清理。
- 默认 `node tests/e2e_node_compat.mjs --report target/node-compat/integration-round7-blocked.json`：按合同返回 **blocked / exit 2**。依赖字段列出尚未全部合入本 worktree 的 relay / CLI，不再把 relay 项目的 handoff 错写为 `done=false`。
- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e RUST_TEST_THREADS=1 cargo test --workspace -j 1`：退出 **0**，61 个测试/文档测试结果组，合计 **370 passed、0 failed、0 ignored**。新增 SDK/CLI status 验收提交为 `cb5080c`；预研交付验证完成，按本轮监督器合同交接 85% 并等待依赖合入。
- 性能、P99、RSS 和相对 Node 提升均未测；本轮没有访问生产 home、6767 或生产 relay，没有运行 CLI run/agent 或启动 Provider/模型会话。

## 19. 第 8 轮正式验收合同（实现前冻结）

- 默认入口现在必须构建/定位本 worktree 的 `paseo-daemon` 与 `rust-paseo`（仅指定磁盘 target），运行真实三方向、独立 Oracle 差分及隔离 relay/E2EE；缺少可执行产物或任一方向失败仍非零退出，不可降级成冒烟。
- 新增 `tests/node_compat/{integration,node-daemon,node-daemon-worker,controlled-provider,benchmark}.mjs`（具体实现可合并模块）作为专属隔离适配器。真实 Node Daemon 用只读上游 `createTestPaseoDaemon` + 原版 deterministic providers，关闭 relay、MCP、插件、生产 discovery；独立子进程启动，临时 HOME / TMPDIR 在导入之前设置。
- 本轮 `run` 仅指原版 CLI / Rust CLI 的产品命令兼容验收，全部连接本次随机端口，Rust Daemon 三类真实 Provider 路径显式替换成本套件离线协议进程，Node Daemon 使用原版内存 Provider。绝不调用流水线 `paseo agent`、创建执行 Agent 子会话或使用真实模型；原有通用 CLI guard 仍拒绝 run，新入口只在验证受控 Daemon 能力后允许专属固定 run 向量。
- 按真实 SDK/CLI 观察验证项目、workspace、创建、初始 prompt、stream delta、timeline、send、正在运行时 stop、archive 和同 home 重启持久化；反向使用真正 Rust CLI 连原版 Node Daemon，并用原版 Node CLI 对同一稳定状态逐字段对拍。动态相对时间仅按既有显式规则归一化，不删除未知字段。
- 原版 SDK modern creation 必须使用 Daemon 原生 feature 协商，不能修改 SDK 私有字段或伪造 server_info。修复若涉及服务端 feature 或 legacy 路由，须补直接协议回归，并验证 idempotency 和失败不误报成功。保留历史 smoke 的已披露限制，不回写旧报告。
- 默认集成测试至少使用真实 SDK 经过临时 loopback relay 的 protected Noise 通道执行 RPC/生命周期，证明不是仅握手；不访问生产 relay 或官方 UI。只在三方向均完成、无 pending 且所有检查通过时 fullInterop=true。
- 独立性能入口做 3 轮串行同构负载：Rust/Node Daemon 分别由同一个原版 SDK 执行 status/project/workspace/受控 Provider 生命周期，记录 wall time、/proc 的 RSS/HWM 和 RPC 样本；Rust 使用 release 构建。报告明确排除真实模型、生产 relay、全产品混合负载，3 个样本不能推导系统 P99 SLO。
- 证据写入本任务 fixtures 的 round8 专属 JSON；保留可复现脚本，退出前确认临时进程和 home 已回收。交付引用本 PRD，并刷新监督器指定 handoff。

### 第 8 轮首次真实复现与最小修复范围

- `integration-round8-before-fix.json` 记录真实 SDK 在 agent-less workspace 列表失败；另一次隔离真实 SDK 创建返回 `UNSUPPORTED_REQUEST`，确认 feature 与路由矛盾。
- 修复声明 `workspaceMultiplicity=true`，支持现有现代创建/终态 receipt 的 SDK 路由，并补 `creation.subscribe.request` 的连接范围终态观察和 legacy `create_agent_request` 路由；compound workspace agent 走同一受控创建路径。现代回调允许只收到已提交终态（不假设必须有夹具中的四段中间态）；重连观察不得漏掉最终 receipt。
- 反向实测还发现 Rust CLI 缺少原版 `project create <path>`，原版 20 条 golden 早已包含该命令；本轮补这个小型解析/RPC/JSON 投影缺口，并用独立原版 Node Daemon 与原 golden 验证，不改其他 CLI 子项目历史文档。

- 首次默认独立差分在第 56 项发现 Rust CLI 缺失 Agent 的错误 JSON 与原 golden 不同（缺少 identifier 与 `details`）；修复公开错误投影，保持 exit 1 / stderr 合同并直接对拍原版错误，不能只比较 error code。

## 20. 第 9 轮续接与验收合同

- 接收第 8 轮超时前留下的 compound workspace 创建修复、SDK 鉴权/独立连接幂等断言及三轮基准脚本，先核对和回归再提交；不覆盖前轮证据，也不改原版 20 条 golden。
- 已发现的 compound 创建差异：原版 CLI 会将 Git 根目录作为 workspace source，同时把实际运行子目录作为 agent cwd。Rust 不应把嵌套 cwd 改到根目录；directory/worktree 创建须保留源内相对位置，拒绝源外 cwd，并在分配资源前校验。无幂等键时 response 也须携带 agent，幂等重放返回相同 receipt/agent。原版 Node CLI → Rust 与 Rust CLI → 原版 Node Daemon 的真实闭环共同验证该边界，Rust 回归覆盖嵌套目录、无键返回与越界失败。
- 本轮先独立重放反向真实生命周期与 20 条固定语料差分，然后用重建的当前 worktree 二进制执行默认全方向入口。仅在所有方向及 protected relay 检查通过时保持 `fullInterop=true`；有限单方向报告仍为 false。
- 三轮串行基准使用 release Rust Daemon 和相同原版 SDK 业务步骤，交替先后顺序；保留 6 个原始样本、90 条/实现 status 延迟、Daemon RSS/HWM 与 Provider 进程树 RSS。明确 Node 内存 Provider 与 Rust 离线子进程的区别，不将窄口径结果推导为混合负载 SLO。
- 最终验证覆盖 Cargo 全 workspace、Node 离线反例、默认完整入口；结果与重放方式记录在本 PRD 和本套件 README，脱敏证据只新增 round9 文件。默认入口须在仅执行 `cargo test --workspace` 后也能定位/构建所需二进制，不依赖上轮手工 build 的残留。
- 第 9 轮首次三轮对比的发现：`publishDiscovery` 的 `{pid,listen}` 简化记录可供 CLI 读凭据，但原版 `pid-lock.js` 的 `parsePidLockInfo` 还要求 `startedAt`、`hostname`、`uid`；原版 status 读取无效记录会进行 10 × 50ms 重试。初次测得的约 61× 总耗时比值因此无效，不能作为性能结论。保留 `benchmark-round9-before-discovery-fix.json` 并明确标记 invalid comparison；先补齐仅本次临时 home 的完整原版 PID 记录，再重做三轮。该记录仍是测试适配，不声称 Daemon 原生 discovery 已完成，也不修改历史 smoke 证据。

## 21. 第 9 轮阶段验证与性能证据

- `ce96ad0` 已提交嵌套 compound cwd、无键 agent response 与 SDK 鉴权/独立连接幂等断言；创建回归 **2/2**、离线 Node 协议/进程/wire **44/44** 通过。
- 独立原版 golden 差分 **57/57** 通过（SDK 16、包版本 1、Node/Rust CLI 各 20），证据 `tests/fixtures/node_compat/differential-round9-report.json`；反向原版 Node Daemon 生命周期 **9/9** 单独通过。默认全套首次 **97/97**、4 个方向 passed、无 pending，尚须补全 discovery 后最终门禁再次确认。
- 修复完整 PID 记录后，三轮串行 release 实测证据为 `tests/fixtures/node_compat/benchmark-round9-report.json`。同 SDK 受控负载中位耗时 **391.956 ms（Rust）/ 633.726 ms（Node）**，比值 **1.617×**、耗时下降 **38.151%**；Daemon 采样峰值 RSS 的三轮中位数 **20.148 / 261.535 MiB**，下降 **92.296%**；含离线 Provider 的进程树为 **30.742 / 261.535 MiB**，下降 **88.246%**。原版内存 Provider 与 Rust 协议子进程存在实现差别，不能推导真实模型性能。
- 每方向 90 个 status 串行样本的 nearest-rank P99 为 **13.431 / 22.764 ms**；startup 中位数 **64.244 / 2702.571 ms**，包括适配器/SDK 握手。小样本、串行控制负载、三次 RSS 快照均不能证明五分钟混合负载 SLO；保留原始延迟、各轮采样、主机 load 与二进制摘要。每个定时 status 都断言非退化的合法 `startedAt`，防止无效 PID 重试再次污染基准。
- 首次完整 Cargo 命令在链接阶段因磁盘 `No space left on device` 退出 101，未运行 Node 后半段；仅从本任务 target 中超过十分钟的 ELF 可执行文件移除调试符号，回收约 **8.14 GiB**，不执行 cargo clean、不改 release 产物。保留失败日志 `target/node-compat/cargo-workspace-round9.log`，使用完全相同验收命令重试；只有重试完整通过才可 done。

## 22. 第 9 轮最终验收与交付

- 已按用户原命令完成：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo test --workspace && node tests/e2e_node_compat.mjs`，退出 **0**。Cargo **76 个结果组 / 480 passed / 0 failed / 0 ignored**（含 doctest）；默认 Node **97 passed / 0 failed**，`fullInterop:true`、`pending:[]`，SDK→Rust、原版 CLI→Rust、Rust CLI→原版 Node、protected relay 四项方向均 passed。
- 默认 97 项包含独立包/二进制检查 2、Oracle SDK 16、Node / Rust 固定 CLI 各 20、真实 SDK→Rust 15、Node CLI→Rust 9、Rust CLI→Node 9、protected relay 6。原版 `@getpaseo/{cli,client,protocol,server}` 全部核对为 **0.18.2**，20 条原版 golden 内容未改。
- 修正完整 PID 记录后的 Node 离线负例再次 **44/44**、0 skip；改动 Rust 的 rustfmt、JS 语法及 `git diff --check` 通过。用户自动门禁所需两套调试二进制由 Cargo 集成测试正常产出，不依赖更改 SDK 安装或生产环境。
- 正式结构化报告：`tests/fixtures/node_compat/integration-round9-report.json`；门禁统计、命令、日志摘要、已披露失败尝试及回收证据：`tests/fixtures/node_compat/validation-round9.json`；可重放步骤：`tests/node_compat/README.md`。最终检查本套件 **0 个残留子进程 / 0 个临时 home**。
- 一次补全 PID 后的独立反向 status 差分曾失败（仅记录结构差异代码）；即时隔离重放一致，随后反向 **9/9** 及最终完整 **97/97** 通过，未放宽断言、未改 golden。该尝试在 validation 中如实保留；不将先前失败算入最终通过数。
- 本子项目 W4.1 的受控跨语言验收完成，交接 `done:true`、进度 **100%**。不代表官方 UI、真实模型、生产 relay 或五分钟混合负载 SLO 已完成；生产 home / 6767 / 外部入口全程未触碰。历史预研 pending 和 feature gap 报告保留原样，正式结果以本节为准。

## 23. 第 10 轮自动验收超时修复合同（实现前记录）

- 外层原命令在 `node-sdk-to-rust.workspace` 运行 **2004 ms** 后以 `OPERATION_TIMEOUT` 退出：此前项目检查耗时 **1141 ms**（第 9 轮同项 16 ms），不能再把第 9 轮成功当成本轮验收。该 check 内含创建和列表读取两次独立请求，原报告无法区分是哪一段超时。
- 原版 0.18.2 现代 creation 使用 `timeout:0`；Rust directory workspace 会执行 Git probe/status 和持久化。套件默认 `withinDeadline` 的 **2000 ms** 是等待/回收上限，与本产品 P99 性能指标没有绑定，不能将共享主机的单次资源操作耗时解释成协议失败。三轮当前隔离创建探针均返回正确 workspace（创建 28–59 ms、读取 2–7 ms）；未改实现的默认完整套件重放也通过 97/97，原失败具有间歇性，尚无证据表明存在丢响应的 Rust 协议缺陷。
- 将真实 SDK 的 project/workspace 创建和对应读取显式设为 **10000 ms/请求** 的有限 deadline（与现有基准资源操作口径一致），不全局放大 Oracle / 负例 / 所有 SDK 的超时，不增加自动重试，不重发有副作用的创建。保留列表可见性、严格 schema、幂等、错误、流式、双向 CLI 和 relay 等原断言，不改 golden 或原版安装。
- 超时 check 记录固定操作标签和毫秒预算，至少区分 `project.create` / `project.list` / `workspace.create` / `workspace.list`；只记录标签和数字，不含帧、输入值、路径或凭据。超时仍失败、保留 pending，不得强行 fullInterop。
- 在 schema 校验的内存 Oracle 中增加无 Provider 的 workspace 创建响应，使用真实原版 SDK 做 **超过旧 2 秒** 的延迟响应回归，验证同一请求成功且没有第二次创建；另加丢失 workspace 响应的短 deadline 负例，验证错误标签、非成功报告与 finally 清理。这个 fixture 只用于等待/失败回归，不声称等同于真实 Daemon。
- 本轮保留外层提供的失败摘要、未修改重放与修复后新证据，旧 round9 报告不改。完成离线回归、指定 `cargo test --workspace && node tests/e2e_node_compat.mjs` 原命令，以及必要的重复默认入口以检查间歇失败；只有本轮完整命令退出 0、四方向通过且无残留时才重新交接 done。三轮 release 性能口径沿用 §21，不用延长 deadline 推导任何新性能结论。

## 24. 第 10 轮验证与交付

- 实现提交 **`e61d987`**：真实 SDK 初次 project/workspace 创建与读取显式使用每请求 **10000 ms**；`withinDeadline` 的默认值仍为 **2000 ms**，失败 check 可记录安全的 `deadline.timeoutMs` / `deadline.operation`。保留单次有副作用请求、严格原版 schema、列表可见性与四方向完成条件；没有改 Rust 产品实现、原版安装或 20 条 golden。
- 确定性旧边界诊断：同一原版 0.18.2 SDK 连接内存 Oracle，workspace 响应延迟 **2200 ms**，旧默认 deadline 在 **2021 ms** 抛出预期 `OPERATION_TIMEOUT`，只发送 **1** 次创建。新回归中创建和列表响应分别延迟 2200 ms，整段 **4427.44 ms** 成功，创建/读取各 1 次；另外两个 80 ms 丢响应场景仍失败并保留 pending 与具体操作标签。这些是等待边界测试，不能替代真实 Daemon 验收，也不能定位原宿主机的具体争用来源。
- `node --test tests/node_compat/contract.test.mjs tests/node_compat/daemon.test.mjs tests/node_compat/wire.test.mjs`：**46/46 passed、0 failed、0 skipped**。首次新 workspace fixture 缺少原版必填字段 `setupTerminalId` / `creation.agentId` 被 schema 拒绝，修正 fixture 后定向 **2/2** 及完整 46/46 通过；未放宽原版校验。
- 用户指定原命令 **`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo test --workspace && node tests/e2e_node_compat.mjs`** 本轮完整退出 **0**，用时 **90.937 秒**。Cargo **76 个结果组 / 480 passed / 0 failed / 0 ignored**（含 doctest），默认 Node **97 passed / 0 failed**，`fullInterop:true`、四个方向 passed、`pending:[]`。这是门禁耗时，不是新性能基准。
- 随后两次串行默认入口重放均退出 **0**、各 **97/97**，完整保留四方向 passed、无 pending。原版 SDK/CLI/Protocol/Server 都核对为 **0.18.2**；修改 JS 的语法检查、`git diff --check`、golden 未变检查通过。最终临时 home **0**、本套件残留进程 **0**。
- 本轮证据：`integration-round10-report.json` 为指定命令实际生成的完整报告；`validation-round10.json` 保存门禁计数、退出码、日志摘要、串行重放、离线回归、旧边界诊断、原失败/未修改成功重放及诊断限制；`outer-gate-round10-failure.json` 只摘录用户提供的外层失败，明确未提供数值退出码或 Cargo 总数。第 9 轮证据与三轮 release 原始样本保留，未用延长等待上限生成新的性能结论。
- 本轮重新交接 **done:true / 100% / blocked:false**。生产 home / 6767 / 生产 relay 未访问，未派生执行子 Agent 或调用真实模型。剩余动作仅为外层监督器独立重跑验收与合入。

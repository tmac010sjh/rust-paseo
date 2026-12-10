# W4.1 原版 Node client / CLI 双向互通验收 PRD

- 子项目：`rp-4a-node-client-compat-e2e`，第 3 轮预研
- 上位需求：[rust-paseo-core.md](rust-paseo-core.md) §3.4、§4.1–2
- 基线：本机只读 `@getpaseo/{cli,client,protocol}` **0.18.2**
- 前置依赖：`rp-3a-daemon-ws-core`、`rp-3b-daemon-relay-bridge`、`rp-3c-rust-cli`
- 当前差异（第 3 轮核对）：W3.1 Daemon 已合入前台启动、随机回环监听、临时 home 和本地凭据鉴权实现，本轮接入有限真实 SDK/CLI 冒烟；当前 worktree 的 Rust CLI 仍为版本占位程序。监督器交接中 W3.2 relay bridge / W3.3 CLI 均 `done=false`，真实双向全闭环适配器尚未接入。有限冒烟与预研夹具通过不代表完整互通通过；前置未完成时进度上限 30%，`done=false`。

## 1. 交付与路径台账

| 文件 | 职责 |
| --- | --- |
| `docs/prd/rp-4a-node-client-compat-e2e.md` | 本需求、合同、前置差异与验证口径 |
| `tests/e2e_node_compat.mjs` | 验收入口、真实包 Oracle、未来 Rust 差分入口、JSON 报告 |
| `tests/node_compat/harness.mjs` | 原版包定位、隔离环境、端口约束、受控进程、差分与脱敏 |
| `tests/node_compat/oracle.mjs` | 仅内存的 WS 协议夹具；不启动任何 Provider / 子 Agent |
| `tests/node_compat/daemon.mjs` | 真实 Rust Daemon 的隔离启动、就绪读取、凭据与退出清理，以及有限 SDK/CLI 冒烟 |
| `tests/node_compat/daemon.test.mjs` | 启动失败、就绪分块、超时、输出上限、异常退出与清理反例 |
| `tests/fixtures/node_compat/daemon-smoke-round3-report.json` | 第 3 轮真实 Daemon 有限冒烟证据；不代表全闭环互通 |
| `tests/fixtures/node_compat/validation-round3.json` | 第 3 轮离线/Cargo/Oracle/真实有限冒烟验证汇总 |
| `tests/fixtures/node_compat/daemon-smoke-round3-before-fix.json` | 修复前真实 SDK 读取不存在 Agent 的失败证据 |
| `crates/paseo-daemon/src/dispatch.rs`、`crates/paseo-daemon/tests/session_dispatch.rs` | 由真实 SDK 发现的不存在 Agent 返回合同修复与回归 |
| `tests/fixtures/node_compat/v0.18.2.json` | 正反例协议语料与稳定实体数据 |
| `tests/node_compat/contract.test.mjs` | 离线协议、安全边界、乱序关联、失败路径测试 |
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

1. 待 W3 合入后确认 Daemon 前台启动 / 就绪合同与 Rust 二进制名称；建议 `--home <temporary> --listen 127.0.0.1:<random>`，此处为接入提案而非已实现事实。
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

- W3.1 已合入；W3.2 relay bridge、W3.3 CLI 的交接仍为 `done=false`。本轮独立验证已经可用的前台 Daemon，不实现或修改其他子项目的协议路由。默认正式入口仍退出 2，预研进度保持 30%，`pre_research_done=true`。
- 可选 `--daemon-smoke <absolute-executable>` 与 `--oracle` / `--rust-cli` / `--record-golden` 互斥。报告使用 `mode:integration, scope:daemon-smoke, fullInterop:false`，保留三条正式方向为 pending；有限冒烟成功不能替代默认完整验收。`compatibilityGaps` 中的 feature 缺失表示正式场景覆盖/接入尚缺，不把所有可选 feature 的缺失都等同于线缆错误。
- 启动仅使用当前 sandbox 的 `PASEO_HOME`、`--listen 127.0.0.1:0` 和两个 worker。临时 project 内先 `git init`，避免继承本 worktree 的 Git 根目录。以首行严格 `{event:"listening",address}` 确认可达 endpoint，先经过生产端口/远端拒绝器再建立任何连接；异常行、提前退出、就绪超时和输出上限必须终止本次进程组。
- 只从该临时 home 私下读取凭据，为真实 SDK 提供 `localCredential` 回调；验证无凭据和错误凭据均拒绝。不在报告、命令行、错误消息或测试 stdout/stderr 中保存凭据。结束时关闭 SDK/WS，SIGTERM 并有界等待，必要时 SIGKILL；随后删除本次 sandbox。
- 真实 SDK 只做 hello、ping、project 增删查和不存在实体读取；真实 Node CLI 只做 project/workspace/agent 列表与不存在实体错误。整个探针不创建 Agent、不执行 run/agent、不启动 Provider，不声称完成生命周期。
- 静态核对发现当前 `server_info` 未声明 `daemonStatusRpc` / `workspaceMultiplicity`，`creationLifecycle=false`，且前台二进制不写 `paseo.pid`。这些是完整验收待解决的兼容差异，必须作为有限报告的 `compatibilityGaps` 列出；不通过修改 PRD 假定它们已经兼容。
- 原版 Node CLI 的本地凭据自动发现要求 `PASEO_HOME/paseo.pid.listen` 匹配显式 `--host`。探针可在自己的临时 home 写入仅含本次子进程 PID 与 endpoint 的发现夹具，报告明确列出此适配，不声称测试了 Daemon 原生 PID/就绪文件。测试成功后删除该夹具；绝不伪造生产进程信息。
- 真实冒烟覆盖未认证拒绝、原版严格 SDK 的 schema 校验、实际项目状态增删、副作用后的 CLI 读取、CLI 错误码与输出通道，以及退出后临时 home 清理。进程适配器另用无 Provider 的受控进程测试分块就绪、非法地址、提前退出、超时强杀、输出上限和就绪后崩溃。
- 首次真实运行 11 项通过、1 项失败：Rust `fetch_agent_response` 对不存在 Agent 带 `error:"Agent not found"`，令真实 SDK 抛错；原版 Node `server/session.js:handleFetchAgent` 明确返回 `agent:null, project:null, error:null`，与本套件原始 Oracle 一致。实现前记录该差异：仅修复该缺失分支，并以 Rust dispatcher 回归及原版 SDK 重跑验证；保留修复前脱敏报告，不修改 Oracle 基线来掩盖差异。该修复不包含完整标识符/前缀/标题解析。

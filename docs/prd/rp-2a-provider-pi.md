# W2.1 Pi Agent Provider 实施与验收合同

- 子项目：`rp-2a-provider-pi`，第 1–9 轮；父 PRD：[`rust-paseo-core.md`](rust-paseo-core.md) §2–4。
- 前置：`rp-1a-protocol-schema` 已合入，`rp-1c-storage-index` 已交付；进入正式迭代，不再受预研 40% 上限限制。
- 对照：只读 `@getpaseo/cli/node_modules/@getpaseo/server/dist/server/server/agent/providers/pi/{runtime,agent,history-mapper,tool-call-mapper}.js`，v0.18.2。

## 1. 目标与交付边界

实现统一 `AgentProvider` / `PiProvider`、JSON/RPC 启动合同、流式归一化与正式 `paseo-protocol` 输出、常驻多轮会话/inspect/持久化句柄、进程组取消与清理、目录 Singleflight 缓存及离线 fake pi 集成测试。使用原版 v0.18.2 独立 Oracle，以及真实 Pi CLI 对本地 mock SSE 的隔离端到端验证；不调用外部模型，不接触生产 Paseo/Pi 配置和服务。

内部 `text/thinking/tool_call/tool_result/error/turn_end` **不是** Paseo 线缆标签：原版线缆为 `assistant_message/reasoning/tool_call`（工具结果更新同一 callId）、`turn_completed/turn_failed/turn_canceled`。协议前置已合入，Provider 已输出正式类型，daemon 提供最终路由与存储接线；下游官方客户端/Noise 全链路验收不由此 crate 冒充。

## 2. 冻结数据结构与接口

- `AgentProvider`：`start_session(SessionConfig) -> ProviderSession`、`catalog() -> Arc<ProviderCatalog>`；可作为 `dyn AgentProvider + Send + Sync` 使用。
- `SessionConfig`：工作目录、显式独立 home、环境覆盖、上游 provider（可选）、模型、thinking、JSON/RPC 模式、prompt、会话文件（可选）。
- `RuntimeInfo`：`provider = "pi"`、`sessionId`、`model = "<upstream>/<id>" | null`、`thinkingOptionId`。RPC `get_state` 的实际结果为准，不能仅回显请求。`pi / xc/gpt-6.1-sol / max` 必须与原版 `getRuntimeInfo()` 一致。
- `ProviderEvent`：带内容索引的 `Text/Thinking` 增量；带 `call_id/name/arguments` 的 `ToolCall`；带 `call_id/name/result/is_error` 的 `ToolResult`；`Error`；唯一 `TurnEnd { completed|failed|canceled }`。保留结构化工具结果，协议映射阶段再生成 shell/read/edit 等 detail。
- `ProviderSession`：有界事件接收器、幂等取消、实际运行信息、完成状态。每会话独立 Tokio task、独立进程组；慢消费者不阻止取消。释放句柄触发清理。
- `ProviderCatalog`：Pi 原始模型列表（保留上游 provider 与模型 id）、配置中的默认模型、thinking；不依赖尚未合入的协议类型。

## 3. 冻结 CLI / RPC 合同

- 程序路径可注入（测试用 fake pi），使用 `Command` 参数数组，不经过 shell。
- 默认 `--mode rpc`，支持 `--mode json`；`--model xc/gpt-6.1-sol --thinking max` 与原版 `buildPiLaunch` 对齐；显式上游 provider 时兼容 `--provider xc --model gpt-6.1-sol`。
- 新临时会话使用 `--no-session`，已有文件使用 `--session <path>`；JSON 模式通过 `--print -- <prompt>` 输入，RPC 通过 stdin JSONL 的 `prompt` 输入（含 `streamingBehavior: "followUp"`）。
- 继承父环境后应用覆盖，再强制 `PI_OFFLINE=1`；显式 home 同时注入 `HOME` 与 `PI_CODING_AGENT_DIR=<home>/.pi/agent`，保证测试隔离。不得打印环境或 stderr 中可能存在的凭据。
- RPC 首先发 `get_state`，收到匹配 request id 的响应后再发 prompt。目录探测发 `get_available_models` 与 `get_state`，结束后回收整个进程组。请求超时可配置。
- cancel：先发 RPC `abort`，给予短暂退出窗口，再向独立进程组发 SIGTERM，超时 SIGKILL 并 reap；JSON 直接进入终止流程。父进程先退出时仍清理留存后代。

## 4. 流式状态机与资源边界

- 只翻译 assistant `message_update` 的 `text_delta/thinking_delta`，忽略未知前向兼容事件。
- `message_end` 完整内容仅补未收到的尾部，防止增量/全文重复；工具启动和完成按 callId 关联并去重，完成事件无启动也能表示。
- `turn_end` 是 Pi 内部工具轮边界，不代表整个 prompt 结束。旧版无 `willRetry` 的 `agent_end` 结束；新版存在 `willRetry` 的 `agent_end` 等 `agent_settled`，重试不能提前成功。
- 异常退出、无终止事件的 EOF、无效 JSON/过长帧、握手失败各生成明确错误；取消优先，终止事件至多一次。
- 帧大小上限默认 1 MiB，有界队列默认 128；stderr 持续排空但不落日志、不累积；每会话无全局锁。
- 目录缓存每个 PiProvider 实例一份，配置/环境固定；成功缓存 5 分钟、失败缓存 30 秒（均可配置）。单次刷新由独立 task 持有 per-provider mutex；同批读者共享同一个 Arc 结果；取消首个调用者不能取消共享刷新；失败也必须缓存，防止重复 spawn 风暴。刷新设置总超时，不无限占用缓存。

## 5. 文件路径台账（本任务不改 AGENTS / ROADMAP）

| 路径 | 职责 |
| --- | --- |
| `docs/prd/rp-2a-provider-pi.md` | 本任务合同、差异与验收记录 |
| `crates/paseo-providers/src/{lib,types,launch,translate,process,catalog,pi,protocol,images,session}.rs` | 公共接口、参数、归一化、进程与缓存、正式协议适配、私有图片附件、常驻 RPC actor |
| `crates/paseo-providers/tests/` | fake pi、流式语料、离线并发/取消/失败测试 |
| `crates/paseo-providers/tools/`、`examples/pi_tool_bench.rs` | 原版 Node Oracle 差分脚本、隔离实跑 Oracle、三轮串行工具映射耗时/RSS 报告（仅 fake 数据） |

## 6. 验收与剩余风险

- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi cargo test -p paseo-providers`。
- 离线验证 JSON/RPC、参数及环境、text/thinking、工具往返、错误退出、取消、进程组后代回收、并发多会话隔离、成功与失败的目录 Singleflight、首个读者取消。
- Node Oracle 对照同一组 CLI 参数、运行时 inspect 三元组与文本/思考/工具语义投影；记录使用的包版本，不启动真实 Pi、不读取凭据。
- 本轮不对 P99 <50ms / RSS <35MiB 作无依据宣称；fake 目录 spawn 次数只用于去重正确性，不代表生产性能。
- Provider 已采用正式 timeline/schema 类型，并提供常驻 send/steer/interrupt/resume 与 inspect；daemon 路由、官方客户端与 Noise 链路作为下游集成验收。

## 8. 第 3 轮正式协议适配阶段（前置 rp-1a 已交付）

- 前置协议提交：`pi-dev/rp-1a-protocol-schema`（`f6142bb`，包含 `167ca1c`），正式 Rust 协议类型位于 `paseo-protocol`。
- 本阶段调整范围：将 `paseo-providers` 接入协议 crate，增加显式适配层，把内部事件映射为官方时间线 `assistant_message` / `reasoning` / `tool_call` 与回合结束事件；工具执行结果更新已创建的同一 `callId`，不得输出非官方内部事件名。增加映射与 schema 校验测试。
- 本阶段不改 daemon：daemon 常驻会话路由、inspect API 和 send/steer/resume 需结合 daemon 会话 API 独立接线；不得为声称“端到端”而绕过其所有者模块或伪造接口。
- 本阶段核对实际协议 enum/schema，尤其 tool detail 与 tool result 的真实字段形态；若 schema 无法表达 Pi 事件，在 PRD 记录差异并采用可验证兼容映射，不能仅凭猜测修改生成类型。
- 验收：providers crate 指定离线测试全通过；新增映射对协议序列化/校验断言通过；协议与 provider 的 Oracle 数据不含真实凭据/模型调用。性能和 RSS 对比仅在有可重复基线及同口径测试时报告。

## 9. 第 6 轮实施合同

- 接续中断现场的未提交协议适配代码，逐字段对照 v0.18.2 修正缺省字段（缺失与 null 不等价）、标准工具参数校验、legacy edit、多 edit、find/grep/ls、结构化未知工具、失败 error 与图片脱离工具正文。
- 依赖协议 `AgentStreamEvent`、`AgentTimelineItem`、`AgentSnapshotRuntimeInfo`，只在 Provider 边界构造校验后的类型，不修改生成 schema。提供 daemon 可直接消费的事件及 inspect API；当前分支 daemon 仍是占位 crate，不越权实现其 WebSocket 路由。
- 增加常驻 RPC 会话句柄：同一进程连续 send、活动 turn steer、可恢复 interrupt、close/Drop 整组清理；临时 JSON 模式仍为单轮。多轮事件带 turnId，当前回合流与控制请求隔离；不使用全局锁。通过显式 session_file 启动/恢复与导出持久化句柄，Paseo 存储由调用方持有。
- 图片输出使用显式隔离 home 下的私有 attachments 目录，内容哈希、原子发布，正文仅保留 `[image]` 与 file URI Markdown。不得把原始 base64、环境或 stderr 写到证据中。
- 复刻原版 Pi 错误的 stopReason/model/responseModel/responseId/partial 诊断；保留严格有界帧和队列以及可取消等待。
- 验证增加完整工具 detail 的只读原版 Oracle、常驻多轮 fake RPC 集成、inspect 协议校验及 3 轮串行时间/RSS 同口径对比。回放与 fake 进程性能不等同生产模型、Daemon、Noise 链路性能；不得据此宣称整个系统的 P99/RSS 已验收。
- 已核对的原版/schema 差异：原版 `isError=true` 且 result=null 时会构造 `failed/error:null`，正式 wire schema 禁止失败错误为 null；本适配器用非空 `"Tool failed"` 表达此异常组合，其他结构化错误保留原值。常驻 inspect 必须带 `modeId:null`（原版构造器默认值），不能沿用仅用 prototype Oracle 时省略 modeId 的内部序列化。
- 持久化使用正式 `ResumeAgentRequestHandle`，只保存 provider/sessionId/nativeHandle/cwd/model/thinkingOptionId，不保存环境；恢复时由调用方重新提供明确 home 和环境。interrupt 先发 clear_queue，再发 abort，兼容旧 Pi 精确拒绝 `Unknown command: clear_queue`；被中断回合等 abort 确认及 settled 后再允许复用。

## 10. 第 7 轮隔离真实 Pi 验证补充

- 在临时目录创建 models.json，将 xc/gpt-6.1-sol 的唯一模型 API 指向本机回环随机端口的 mock SSE 服务，thinkingLevelMap.max 显式启用；只使用虚拟鉴权值，不调用外部模型。
- 分别由 Rust PiProvider 和原版 v0.18.2 PiCliRuntime/PiRpcAgentSession 拉起本机只读安装的真实 Pi CLI，完成同进程连续两轮、关闭后使用原生 session_file 恢复一轮，核对 inspect 三元组与最终文本。
- 临时 home/cwd/session/config 全部由测试生成并在结束后回收。结果只记录版本、模型、thinking、回合文本、请求数量和脱敏结论，不落原始请求头、环境或日志。复现入口位于 tools/real_pi_smoke.py 与 examples/pi_local_probe.rs。

## 11. 第 8 轮验收补全合同

- 完成已声明但尚未落地的 `real_pi_smoke.py` / `pi_local_probe.rs`，以真实 Pi CLI 对接仅监听 `127.0.0.1:0` 的临时 mock SSE，分别运行 Rust Provider 与原版 v0.18.2 会话，验证同进程两轮、原生文件恢复第三轮、inspect 三元组及恢复后的历史。
- 基准宿主机没有 `/usr/bin/time`，不安装系统软件；改用单调时钟测墙钟，并在确认子进程 exec 后每 1ms 读取 Linux `/proc/<pid>/status` 的 VmHWM。保留三轮每实现的原始样本及采样次数，明确这是采样到的进程峰值，不把 Python 父进程 RSS 或累计 `getrusage` 当作 Rust RSS。
- 初始实测发现 `serde_json::from_value::<AgentStreamEvent>` 会在 timeline 外壳、untagged timeline union、具体工具 payload 上重复校验同一内容。Provider 只生成固定 `pi` 外壳，调整为直接构造该外壳、按已知 item.type 选择正式 payload 类型；具体 payload（含 tool detail、error）仍走原 schema 反序列化，Oracle 与完整 schema 回读验证保持一致。
- 并发满负载测试发现 500ms 的 fake 目录超时可能在 Python 写入 spawn 证据前杀死子进程，造成“spawn=0”的测试假阴性；该用例使用统一的 3s 启动/请求预算，继续严格断言 48 读者只启动 1 个进程且失败 TTL 内不重启。
- 最终运行指定 providers 验收、格式检查、全部 targets 的 Clippy 与三个独立 Node Oracle，结果纳入本 PRD 及 `tools/results/`。交付边界为 Provider crate；daemon / 官方客户端 / Noise 链路由下游项目接线验收，不以本地 helper 基准代替。

## 12. 第 8 轮最终交付与实测

- 实现提交 `b4d0596`：补齐真实 Pi CLI 的回环 mock SSE 对拍入口，按已知 timeline item 类型减少外层重复 schema 校验，保留具体 payload 的原 schema 校验，并修复目录超时测试的启动时序假阴性。
- 指定 `cargo test -p paseo-providers` **36 项通过**；`cargo fmt -p paseo-providers --check`、所有 targets 的 Clippy（`-D warnings`）、两个 example 构建和三个 v0.18.2 Node Oracle 均退出 0。所有 Cargo 操作使用 `CARGO_INCREMENTAL=0` 及本任务独立 target；[checks.json](../../crates/paseo-providers/tools/results/checks.json) 保存完整命令与退出码。
- 真实 Pi CLI 1.7.0 经 Rust 和原版 runtime/session 各完成同进程两轮、关闭后原生 session 文件恢复第三轮；mock 严格核对恢复后的全部用户历史。六次请求均使用临时 home/config、最小环境、虚拟 key 和随机回环端口；inspect 三元组均为 `pi / xc/gpt-6.1-sol / max`，恢复前后原生 sessionId 相同。脱敏结果见 [real_pi_smoke.json](../../crates/paseo-providers/tools/results/real_pi_smoke.json)。
- 三轮串行 release 工具 helper 对比，每进程 5,000 × 21 个工具生命周期、210,000 事件。最终墙钟中位数 Rust **52,220.79ms** / Node **8,968.68ms**；Rust 相较优化前 **108,305.74ms** 观测提速 **2.07×**，但相对 Node 墙钟仍慢 **5.82×**（循环耗时慢 **7.07×**）。RSS 采样中位数 Rust **5.67MiB** / Node **150.12MiB**，降低 **96.22%**。未隐藏退化或主机负载波动。
- 最终每进程整轮（21 工具）P99 中位数为 Rust **96.99ms** / Node **33.19ms**。此 helper 的工作范围和系统 WS 请求不同，不能作为系统级 P99 <50ms 的验收。VmHWM 每 1ms 在 exec 后采样，可能遗漏最后间隔峰值；墙钟含 benchmark 进程启动，循环排除 Pi/模型/daemon/relay。原始六样本、优化前六样本、版本与内容摘要及口径详见[验收报告](../../crates/paseo-providers/tools/results/README.md)。
- Provider 范围验收完成；daemon 路由、官方客户端/Noise 全链路和 W2.2 合流继续由下游集成验证，本任务不修改占位 daemon 或生产服务。

## 13. 第 9 轮自动验收超时修复合同

- 外层验收在 `concurrent_persistent_sessions_never_share_turn_state` 的 `open_session` 首次 `get_state` 阶段返回 `Timeout`，其他 8 个 session 用例通过。该用例沿用了普通小规模 fake 测试的 2s 请求预算，其中包含 24 个 Python 解释器的并发启动/调度时间；生产默认请求预算为 15s。
- 只调整测试合同：允许 Harness 显式指定请求预算，24 常驻会话用例采用 `ProviderLimits::default().request_timeout`；其他用例（尤其无响应 RPC 和 abort 超时回收）继续保留原来的短预算。Provider 的超时和清理实现不因此放宽。
- 为并发用例增加有界就绪屏障，要求全部 24 个会话已握手且保持存活才开始三轮消息；继续逐轮严格断言内容隔离、inspect 三元组、24 个不同进程与最终清理。流接收与屏障使用独立、有限的测试等待预算，失败诊断注明阶段与会话编号。
- 验证定向用例连续重复、完整指定命令退出码和全部 targets 的 Clippy；脱敏证据保存到 `crates/paseo-providers/tools/results/round9/`，不覆盖第 8 轮原始样本。本轮若仅改测试，不重测/重算之前的 release 性能数据。
- 已完成修复并提交 `063f27c`。定向并发用例连续 **5 次通过**（各 24 会话 × 3 轮，最慢单会话启动分别 1108/1005/689/1433/688ms）；指定完整命令连续 **2 次退出 0**，每次 **36 项通过、0 失败**；格式检查与所有 targets 的 Clippy 均退出 0。完整命令耗时分别 11.541s / 11.619s，见[第 9 轮验收证据](../../crates/paseo-providers/tools/results/round9/README.md)。

## 7. 第 1 轮预研交付记录

- 已实现独立原型，未接入尚未交付的协议类型。第一次阶段提交：`46dfa43`。
- 离线测试：22 项通过（6 个事件状态机测试、12 个 fake pi 进程集成测试、2 个缓存生命周期测试、2 个 Oracle 合同测试）。全部使用临时 home，不开端口、不运行真实模型。
- 并发正确性：24 个并发会话内容互不串线；成功、失败、超时三种目录场景各 48 个读者共享 1 次 spawn，后续 TTL 内查询仍不增加 spawn。该计数用于正确性验证，不是生产提速数据。
- 取消/清理：RPC abort、拒绝退出后的 SIGKILL、JSON 取消、满队列取消、wait future 超时后再关闭、句柄释放、父进程先退但后代持管道等场景均验证。
- `cargo clippy -p paseo-providers --all-targets -- -D warnings` 通过（使用本任务指定的独立 target 与 `CARGO_INCREMENTAL=0`）。
- Node Oracle `--check` 与只读 `@getpaseo/server@0.18.2` 匹配：4 组启动参数、4 组 runtime inspect、5 条语义 timeline 记录、5 个 retry/settled 边界；包含 `pi / xc/gpt-6.1-sol / max`。
- 回放烟测（debug build、共享主机当前负载）：1,000 轮 / 16,000 帧 / 7,000 事件，254.37 ms，约 3,931 轮/秒。无 Node 基线，无生产 P99/RSS 结论；重现入口见 crate README。
- 已知差异/待接线：单 prompt 生命周期（未提供常驻多轮 steer/send/resume 管理）；内部工具结果保留原始 JSON，尚未转换完整 Paseo tool detail 或图片资源；错误提示尚未复刻原版附带的模型/响应/partial 诊断字符串；JSON 模式不伪造运行时 inspect 值。上述内容必须在正式开发阶段完成和验收。
- 预研完成后停在 40%，等待 `rp-1a-protocol-schema`；不得标记 `done=true`。

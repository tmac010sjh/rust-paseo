# W4.2：50 并发高负载基准与性能调优

- 子项目：`rp-4b-high-concurrency-bench`
- 状态：第 15 轮完成真实负载、独立 Oracle、三对串行 300 秒 release 对照与本子项目验收。Rust 三轮目标均通过；Node 三轮基线均有失败，compare 如实退出 1，`perf_gain` / `mem_reduction` 保持 null。最终证据见 `docs/validation/rp-4b-high-concurrency-round15.json`；历史各阶段记录保留其原有边界。
- 上位需求：[核心 PRD](rust-paseo-core.md) §3、§4。
- 约束：仅本 worktree；不修改生产 `~/.paseo`、6767 端口、Node 安装目录、`AGENTS.md`、`docs/ROADMAP.md`；不派生 Agent。

## 1. 当前事实与交付边界

第 4 轮核对时，CLI 入口仍为打印版本的骨架；第 7 轮已同步 `22f5145` 及其前序真实 CLI 提交，旧结论不再适用。两个剩余前置的最新接力文件均仍为 `done=false`，生命周期监督器尚未完成接入。不能把 daemon/CLI 局部可用当成正式压测前置齐备。预研交付固定速率负载引擎、可控故障夹具、统计与 Linux 进程资源采样、真实 Node/Rust 协议差分和离线测试。夹具是独立 Python TCP JSONL 服务，**不是 Paseo WS daemon、不是 Rust 性能结果**。报告必须标明 `measurement_kind=fixture_self_test`、`acceptance.eligible=false`，不得据此填写性能提升。

正式阶段补齐真实 WS/CLI 适配器与 10 个 mock Provider Agent（不调用付费模型），再做 release 优化。预研仅新增调用已合入公开协议 API 的候选校验 example，不改变 crate 运行时实现，也不凭猜测给前置模块新增 CLI 参数。

## 2. 冻结的负载合同 v1

| 项目 | 完整运行 | `--quick` |
| --- | --- | --- |
| 测量窗口 | 300 秒 | 2 秒（仅冒烟，不证明持续稳定性） |
| 预热 / 空闲采样 | 5 秒 / 2 秒 | 0.2 秒 / 0.2 秒 |
| 长连接 | 50 条，握手完成后才开始计时，整个窗口保持 | 同左 |
| 长连接请求 | 每条每秒 1 次，按连接号均匀错峰 | 同左 |
| 短连接 CLI | 每秒 20 次，新进程、新连接，四命令等权轮转 | 同左 |
| 活跃流 | 10 个 mock Agent，每 Agent 每秒 20 个带序号 delta，128 字节负载 | 同左 |
| 扇出 | 50 个连接按连接号模 10 订阅，保证所有 Agent 有读者 | 同左 |
| 冷启动 | 顺序启动 20 次 CLI，记录独立 P50/P99 | 5 次 |
| 请求 deadline | 自计划发送时间起 2 秒，包含负载生成器排队 | 同左 |
| 最大在途 | 256，超过则记录 overload，禁止无声降频 | 同左 |

短连接语义：`logs <agent> --json --tail 20`、`inspect <agent> --json`、`project ls --json`、`workspace ls --json`。真实适配器必须对同一 Node v0.18.2 CLI 语义显式映射，并逐次校验返回内容；冷启动用 `--version`，单独报告进程创建到正常退出耗时，与网络 CLI 耗时分开。操作系统页缓存默认保持热态，不能声称是磁盘冷缓存启动。

每个 worker 的第 n 次请求时间为 `start + n / rate + phase`，请求独立排程，避免 closed-loop 在服务变慢时自动减少到达率。延迟同时保存 `scheduled -> completed` 与 `sent -> completed`，P99 使用前者；超时/错误/overload 不进入成功延迟分布，但必须计数并使 gate 失败。测量窗口结束后只排空已计划请求，吞吐除以实际窗口加排空时间；另报 offered rate，不能把完成率称为请求到达率。

## 3. 数据与适配接口 v1

`BenchConfig`：duration/warmup/idle_seconds、connections、short_rate、request_rate、agents、stream_hz、payload_bytes、timeout、max_inflight、cold_runs。默认负载在两个目标上必须完全相同。

`Target` 异步接口：`start(config)`、`connect(agent)` -> `Session`、`cli(operation, agent)`、`cold_start()`、`stop()`；`pid` 为受测 daemon PID。Session 提供 `request(operation, agent)`、`next_event()`、`close()`；事件含 `agent/seq/payload`。真实实现负责 WS hello/auth、请求关联、流订阅，不能把当前 fixture TCP 帧当作 Paseo 协议。调度层负责 deadline、统计和资源采样。

结果 JSON `schema_version=1`：

- `backend`、`measurement_kind`、`config`、`environment`、`elapsed_seconds`；
- `requests` 按 `persistent`、`cli`、`cold_start` 及命令分类，包含 offered/succeeded/errors/timeouts/overload、成功 latency/service P50/P99/max、原始有界样本；
- `streams` 包含每 Agent/连接事件数、序号空洞/重复/乱序、payload 错误；
- `resources`：空闲与负载 daemon RSS MiB、CPU%（一个核为 100%，多线程可超过 100%），独立记录驱动器，CLI 子进程不混入 daemon；
- `acceptance`：eligible/passed/checks/reasons；fixture 永远不 eligible，正式 300 秒且负载完整才可宣称达标；
- `perf_gain`、`mem_reduction`、`metrics_note`：fixture/无 Node 对照时前两者为 null，不生成伪倍率。

分位数用 nearest-rank（ceil(p*n)-1），空集合为 null。日志、结果、错误仅使用固定错误码，不保存环境变量、密码、Token、Cookie 或真实 home 内容。

## 4. 入口合同

- `python3 -B scripts/bench_high_concurrency.py --quick`：默认离线 fixture 冒烟，0 表示负载引擎及夹具检查通过，输出显式非性能验收报告。
- `--backend fixture --duration N --output PATH`：可复现引擎自测；默认 JSON 输出到 stdout，可选另存文件。
- `--backend rust|node|compare`：正式入口运行真实 daemon、真实 CLI 与离线 mock Provider 子进程；compare 按 Node / Rust 顺序运行，默认至少三轮 300 秒，支持短窗口冒烟但不具备正式验收资格。失败必须明确输出固定错误码，**禁止自动回退 fixture**。第 10 轮实现前的旧入口返回 `dependencies_not_ready`，当前前置已完成，移除该旧阻塞。
- `python3 -B -m unittest discover -s scripts/tests -p 'test_bench*.py'`：纯标准库离线单测/故障注入。
- `python3 -B scripts/bench_high_concurrency_oracle.py`：通过只读 Node v0.18.2 `SessionInboundMessageSchema` 检查 corpus；无 candidate 时仅 `reference_only`。
- Oracle `--candidate COMMAND ...`：候选校验器从 stdin 接收 JSONL `{id,message}`，每行返回 `{id,accepted,normalized?}`；对 Node 结果按 id 对比接受性和标准化数据。仅传 benchmark 固定语料，绝不连接生产 daemon。候选命令采用 argv，无 shell。
- Rust 候选端：`cargo build --release -p paseo-protocol --example bench_schema_candidate`（必须设置本任务的 `CARGO_INCREMENTAL=0` 与专用 `CARGO_TARGET_DIR`）；将产出的 `release/examples/bench_schema_candidate` 交给上述 `--candidate`。它直接调用 `ClientSessionMessage` 的公开 serde 解码/编码，不能复制语料期望值或自行复刻校验逻辑。包装层坏 JSON、缺少 id/message 或 IO 错误退出非零且仅输出固定错误码；合法包装层中的非法 session 消息返回 `accepted=false`。此项只证明固定语料的协议接受性与标准化一致，不等于 WS/auth/CLI 或性能验收。

## 5. 隔离与清理

所有子进程使用新建临时目录，显式 `--home`，并将 HOME/PASEO_HOME/XDG_CONFIG_HOME 等重定向到临时目录。服务仅绑定 `127.0.0.1:0`，实际端口不得为 6767。不探测端口、不连接已存在服务。父进程仅清理自己启动的进程组；timeout、异常、SIGINT 都须 close/terminate/kill/wait，不留运行中的 fixture/CLI。

第 9 轮补充进程树清理合同：组长提前退出或在 SIGTERM 后退出，不表示该组的 mock Provider/CLI 后代已经停止。`stop_child` 必须向自有进程组发送 SIGTERM，在最多 1 秒宽限内观察该组是否消失，仍存在则 SIGKILL，再等待自有直接子进程回收；不能仅依据组长 `returncode` 跳过清理。适用范围为 `spawn_owned` 创建、仍处于原进程组内的后代，不承诺回收自行脱离 session/进程组的外部进程。新增回归在独立测试子进程内开启 Linux subreaper、回收其自有后代；不改变基准主进程或宿主机的 reaper 行为。

资源采样读取 `/proc/<owned-pid>/stat` 和 `statm`，使用实际 `SC_CLK_TCK`/page size 和 monotonic 时间差。CPU 使用采样点差值，退出后的进程不能用 0 RSS 冒充低内存。采样缺失使正式 gate 无效。

## 6. 正式验收与待解依赖

正式阶段顺序运行 Node 与 Rust release，同一机器、语料、配置、超时与采样方式；记录机器核数/平台/版本/构建信息并至少重复三轮。P99 <50ms 指长连接成功请求延迟，CLI 网络轮询独立报告；两者均须 0 timeout/error/overload，0 崩溃/流序号错误。Rust 空闲 RSS <35MiB；CLI `--version` P99 <15ms。吞吐与资源必须来自相同窗口。P99 分组报告，不能用大量快请求淹没慢命令。

必须补齐：

1. 真实 WS/auth/流式请求关联及生命周期端口发现合同（W3.1/W3.4）。
2. Rust CLI 全命令、隔离 home、JSON 输出与版本入口（W3.3）。
3. 两端一致的 mock Provider 注入和 10 Agent 的隔离存储夹具，不能通过 `paseo run` 派生 Agent。
4. Node/Rust 双侧真实压测、失败归因与基于测量的优化，再填写 perf_gain/mem_reduction。

## 7. 本范围文件路径台账

按本轮用户指令不修改根规则文件；本范围追溯路径登记于此。

| 路径 | 用途 |
| --- | --- |
| `docs/prd/rp-4b-high-concurrency-bench.md` | 本 PRD、合同和预研/正式边界 |
| `scripts/bench_high_concurrency.py` | 基准命令入口 |
| `scripts/benchlib/` | 配置、统计、开放式调度、资源采样、隔离夹具 |
| `scripts/bench_high_concurrency_oracle.py` | 独立 Node / candidate 差分工具 |
| `scripts/bench_high_concurrency_probe.py` | 小规模真实 WS/CLI 连接合同探针，始终不具备性能验收资格 |
| `scripts/bench_node_target.mjs` | 在受控临时目录启动只读 upstream v0.18.2 测试 daemon |
| `scripts/tests/test_bench_real.py` | WS 帧、鉴权、关联、流和半途失败清理回归测试 |
| `scripts/tests/test_bench_process.py` | 组长提前退出、取消 CLI 和拒绝 SIGTERM 后代的隔离进程树清理回归 |
| `scripts/bench_oracle_node.mjs` | 只读调用真实 v0.18.2 协议校验器 |
| `crates/paseo-protocol/examples/bench_schema_candidate.rs` | 调用 Rust 公开协议 API 的离线 JSONL 候选校验器 |
| `scripts/fixtures/high_concurrency_requests.json` | 固定正反例协议语料 |
| `scripts/tests/test_bench*.py` | 统计、过载、超时、流与清理回归测试 |
| `docs/validation/rp-4b-high-concurrency-bench.json` | 前轮预研验证的脱敏摘要，明确不等于性能达标 |
| `docs/validation/rp-4b-high-concurrency-round4.json` | 第 4 轮 release 构建、30 项测试、真实协议差分及依赖阻塞证据 |
| `docs/validation/rp-4b-high-concurrency-round8.json` | 第 8 轮 release 构建、48 项 Python 回归、fixture quick 与 Node/Rust 合同探针复核 |
| `docs/validation/rp-4b-high-concurrency-round9.json` | 第 9 轮进程树清理故障复现/修复、50 项回归、release 构建与预研收尾验证 |

## 8. 本轮预研验证边界

第 1 轮 release 构建 + `--quick` 与 27 项标准库测试通过；真实 Node 协议 Schema 对固定 22 条语料的参考检查通过（12 条接受、10 条拒绝）。第 3 轮提交了基于公开协议 API 的 Rust 候选校验器（`519e521`），但运行超时前未提交验证摘要及更新交接。第 4 轮补齐其 release 构建和 3 项 Rust 单测、22 条 Node/Rust 差分（接受性与标准化均一致），27 项 Python 测试和指定 release 构建 + `--quick` 均通过；夹具 100 次长连接请求、40 次独立 CLI 请求全部成功，50 条连接合计收到 2,000 次流投递且无序号错误。可复现命令与结果见 §7 的第 4 轮验证摘要，旧验证文档保持原样。CLI 与生命周期前置在第 4 轮的交接为 `done=false`，当时保持预研 30%；第 7 轮按新的预研收尾规则更新为 70%，交由监督器置为 `waiting_deps`。所有本轮构建使用 `CARGO_INCREMENTAL=0` 和 `/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4b-high-concurrency-bench`，不使用 `/dev/shm`。

完整负载冒烟通过实际命令入口运行，避免 unittest 的 asyncio debug 栈采集拖慢负载发生器；故障、deadline 和取消测试仍使用 debug event loop。该区别不会关闭 deadline 或放宽达标阈值。完整负载报告持续明确 `acceptance.eligible=false`、`acceptance.passed=false`；尚未测得真实 Rust/Node 延迟、吞吐或资源对比。

## 9. 第 7 轮：真实连接合同探针（预研）

前次超时留下的未提交 `real.py` / Node worker 草稿存在边界差异：通过 `agent.timeline.append.request` 写入 plugin 行只验证时间线存储与 WS 扇出，不能代表 10 个活跃 mock Provider 的模型流；草稿未校验响应类型/内容、握手及队列失败清理也不完整。本轮先记录此差异，再将其收敛为独立探针，不接入正式 `--backend rust|node|compare` 入口。

探针合同：`python3 -B scripts/bench_high_concurrency_probe.py --backend rust|node|compare [--output PATH]`。顺序启动两个真实 daemon（compare 模式），每个仅创建 1 个 directory Workspace 和 1 个无 prompt 的 idle Agent、2 条订阅连接、3 条带连续序号的 128 字节 plugin 时间线行；验证 hello/auth、请求 ID 关联、四类 RPC、流扇出及四类真实 CLI JSON 结果和 `--version`。Node 使用 upstream 自带确定性测试 Provider。Node v0.18.2 仅允许内部 plugin session 追加 plugin 时间线，外部 WS 拒绝保留的 `plugin:` clientId；因此 Node worker 通过自有 stdin/stdout 受限通道调用 upstream 测试实例的 `agentManager.appendTimelineItem`，只接收同一 Agent 的连续三条固定行，绝不绕过外部 WS 授权。Rust 使用已合入的 `agent.timeline.append.request`。报告必须披露两端注入路径差异；此探针不证明 append 授权一致性或可比性能。Rust 仅创建 idle Agent，不启动 Provider 子进程、不派生编码会话、不调用模型。CLI 进程和 daemon 均在隔离环境运行。Rust 二进制来自指定 release target；记录版本/协议成功计数但不报告耗时倍率。

探针结果固定 `measurement_kind=paseo_adapter_probe`、`acceptance.eligible=false`、`acceptance.passed=false`、`perf_gain=null`、`mem_reduction=null`。探针无持续高负载、无正式生命周期监督器验收、无 mock Provider 流；失败退出非零，不回退 fixture。它只用于提前确认已合入公开接口，前置完成后仍需实现真实 Provider 流适配及完整负载。

WS 实现只允许 `ws://127.0.0.1:<临时端口>/ws`，拒绝生产 6767 与非回环地址；限制帧/消息大小、鉴权/握手时间和 pending/event 队列。验证握手 Upgrade/Connection/Accept、服务器帧掩码/保留位/控制帧规则，支持文本分片和 ping/pong；超时、拒绝、EOF、事件队列满均唤醒等待者并清理连接。daemon 的 ready home 必须解析至本探针创建的临时根内，凭据不进入输出，发现记录以 0600 写入。所有异常路径终止并等待自有进程组，移除临时目录。

## 10. 第 8 轮：预研回归复核（非正式性能验收）

按指定独立 target 完成 release build，48 项 `test_bench*.py` 全部通过；`--quick` fixture 100/100 长连接请求、40/40 CLI 请求成功，并收到 2,000 次扇出投递，未发现流 gap/duplicate/order/payload/error。Node 与 Rust 的真实小探针均通过鉴权、双订阅、三条时间线事件、8 次 RPC、4 个 CLI JSON 命令和版本检查；两端自有 daemon 均已回收，临时目录均已删除。逐项命令和脱敏摘要见 `docs/validation/rp-4b-high-concurrency-round8.json`。

以上 quick 仍是 fixture 自测，真实探针仍是 idle Agent + plugin 时间线注入；均没有 Provider 驱动的 10 路持续流，也没有正式窗口，因此 `acceptance.eligible=false`、`perf_gain=null`、`mem_reduction=null`。复核时 `rp-3c-rust-cli` 仍 `done=false` 且报告接口阻塞，`rp-3d-daemon-lifecycle-supervisor` 仍 `done=false`；预研交付保持上限 80%，不得接入正式 rust/node/compare 或宣称性能达标。

## 11. 第 9 轮：进程树异常清理与预研收尾

本轮检查发现 `stop_child` 只依据直接子进程的退出状态清理进程组：组长先退出时完全跳过 TERM/KILL，或组长响应 TERM 而后代忽略 TERM 时提前返回。两条独立 helper 回归均在旧实现上复现失败；按 §5 补充的合同修复后，50 项 `test_bench*.py` 全部通过，helper 验证后代已回收、自有进程组已消失及继承管道已关闭。实现、测试和合同变更提交为 `b145043`。

指定 release 构建最终通过；首次单次工具调用到达 60 秒时限后中断编译，改为后台重试并取得退出码 0（214 秒），没有将中断当作通过。构建后 quick fixture 100/100 长连接请求、40/40 CLI 请求成功，2,000 次流投递无序号/内容错误。Node/Rust 真实小探针分别通过 3 个认证会话、2 个订阅、3 条 plugin 时间线行、8 次 RPC、4 个 CLI JSON 命令和版本检查，自有 daemon 均回收、临时目录均删除。脱敏命令和摘要见 `docs/validation/rp-4b-high-concurrency-round9.json`。

第 9 轮核对的前置交接仍为 `done=false`：CLI 95%、生命周期监督器 85%。本轮用户规则明确已提交 PRD、原型和离线测试后应设置 `pre_research_done=true`、`progress_pct=85`，由监督器释放槽位置为 `waiting_deps`；该规则替代前轮 70%/80% 的阶段进度写法。等待属于外部依赖阻塞，`blocked=true` 并写明原因，不能设置 `done=true`。本轮没有正式 Provider 高负载或性能调优数据，`perf_gain`、`mem_reduction` 仍为待测；前置完成并同步后，先核对公共生命周期/CLI 合同，再接入两端一致的活跃 mock Provider 流与三轮 300 秒正式对比。


## 12. 第 10 轮：正式 Provider 流与真实入口

用户已解除前置阻塞，本分支合入 `92dbf6d`（本地 merge `8e99e19`）。CLI 冲突采用已验收的集成版本；保留本分支 StreamCapsule 候选实现，未经本范围独立验证不声称该候选有净收益。此前各轮预研记录保持历史原意。

正式负载通过同一份 `scripts/fixtures/bench_pi_peer.py` 离线 Pi RPC 子进程产生。Rust 使用 `--pi-binary`，Node 使用 upstream 的真实 `PiRpcAgentClient` + `PiCliRuntime`，不使用内存 FakeAgentClient，不直接追加时间线。每个 Agent 真实接收一条 `bench-stream:<index>` prompt，子进程等待所有 50 个订阅安装后的共用 monotonic epoch，再按绝对 deadline 每秒发 20 个 `message_update/text_delta`。text 是含 agent/seq/128 字节 x 负载的 JSON；128 字节指业务负载，JSON 元数据和 wire envelope 另计。节点/序号/负载由驱动器逐事件校验，Provider 启动与 prompt 日志还须证明 10 个不同进程各有一个活跃 Agent。Node 会把相邻 text delta 合并成一个 timeline 项，因此按 JSON 记录边界解码全部业务 delta，不能把 WS 帧数当作流吞吐；`all_providers` 能力声明避免 Node 为旧客户端隐藏 Pi。生命周期、usage、user_message 事件不计作业务 delta，其他 Agent 的非 timeline 通知可忽略，但外来 timeline 必须失败；本 Agent 提前完成/失败/取消使流检查失败。RPC/CLI 的 logs 逐记录验证 Agent、payload 和返回页内连续序号，目录列表与种子快照 ID 集合严格匹配。资源作用域为 daemon PID，Provider 和 CLI 子进程不混入 daemon RSS/CPU；两端均披露该口径。

`--backend rust|node|compare` 接入真实 `ReleaseTarget`。compare 默认按 Node、Rust 串行重复三轮，配置保持 §2，支持 `--rounds` 和 `--duration` 的短窗口排错但必须标记非正式验收。`--output` 每完成一个目标后原子保存检查点，异常只保存固定错误码及自定义 stage，不保存第三方诊断。记录 Rust release 两个二进制的 SHA256 并在测量末尾复核，变化使完整性 gate 失败；资源增加 `/proc/PID/status` VmHWM，生命周期单列 startup/shutdown/total wall 与自有 PID/临时目录清理。生命周期发现记录接受同一监听地址的 `host:port` 或旧 WS URL，并核对记录 PID 必须等于本次子进程 PID。完整正式配置若阈值不达标退出非零（compare 以 Rust 阈值为目标，Node 阈值只作参考），不能仅凭请求完整性返回通过。`--wire-output PATH` 仅用于独立 Oracle：每目标最多捕获 200 个认证后真实 WS 文本帧，按目标和轮次存储，由只读 Node `WSOutboundMessageSchema` 解析；不捕获 hello/token。正式运行默认关闭捕获以免干扰结果。

新增路径：`scripts/benchlib/release.py` 为真实 Provider 负载适配器；`scripts/fixtures/bench_pi_peer.py` 为两端共用的无模型子进程；本轮脱敏证据写入 `docs/validation/rp-4b-high-concurrency-round10.json`。`scripts/benchlib/real.py` 的旧探针继续用于历史合同复核，正式入口不调用其时间线 append 方法。


### 12.1 持续流诊断发现的消息身份缺失

30 秒增长诊断复现：最初 peer 在单个 assistant_message 内无限累积文本，Node CLI 高到达率出现超时；Rust 在消息累积超过单页 40 KiB 时拒绝 logs 请求。这个诊断不具备验收资格，结果保留失败计数，不填写正式收益。冻结正式 peer 为每个业务 delta 一个带确定 responseId 的 assistant 消息；同一个 Provider 进程和 turn 持续活跃、速率和128字节负载不变，使 logs --tail 20 的业务大小恒定。此是两端共同的消息边界合同，不修改 timeout/到达率。

独立对照发现 Rust Pi translator 丢弃上游 message_start.message.responseId，导致显式分开的消息仍被投影合并。W4.2 修复范围增加 `crates/paseo-providers/src/{types,translate,protocol}.rs` 及相关协议回归：有显式 responseId 的 assistant message_start 作为有序内部身份元数据穿过队列，由 protocol adapter 写入 assistant_message.messageId，匿名下一条消息清除旧身份；元数据本身不发布 timeline 行。既有无responseId的输入及内容序列保持兼容。`crates/paseo-providers/tests/oracle.rs` 在内部事件摘要中忽略身份元数据，`tests/protocol.rs` 回归验证实际输出消息边界及清除行为。此修复先验证独立 Node 输出再执行正式性能测量，不通过提升页预算隐藏增长。

## 13. 第 11 轮：正式测量与失败可见性

本轮先复核指定 target 的 release 构建、Provider 消息身份回归、真实双端冒烟及认证后帧 Oracle，再串行测量完整 300 秒负载。诊断窗口仍不具备正式验收资格。Node 的基线超时必须如实保留，不能放宽 deadline、减少 CLI 到达率或把失败从完整性判定中移除；若基线不完整，不输出可比性能倍率。

比较摘要补齐 P50、各命令 P50/P99 和负载 VmHWM，避免仅展示合并请求的 P99。任何目标没有成功样本或缺少资源样本时，相应汇总指标为 null，不以零替代，也不让分位数汇总异常覆盖原始失败报告。三对正式报告与复现命令、构建指纹和阶段结果登记到 `docs/validation/rp-4b-high-concurrency-round11.json`；原始逐请求样本留在本 worktree 的 `target/bench-round11/`，不改写历史证据。

### 13.1 有确定消息边界的投影尾页

300 秒诊断发现持续增长的 CPU/RSS；当前 `fetch` 对每次投影请求都从首行重建，热缓存淘汰后扫描全文件。本范围增加 `crates/paseo-daemon/src/{durable_timeline,timeline_projection}.rs` 的保守尾页快捷路径：仅 `tail`、无有效 cursor、`wholeTurns=false`、正 limit 且热缓存至少包含 limit+1 行时考虑；最后 limit+1 行必须全是带非空显式 messageId 的 assistant_message，相邻 messageId 必须不同、序号必须连续并到达快照 head。额外第一行是边界哨兵，即使它与未知前缀的 assistant 合并，最后 limit 行仍与完整投影等价。工具/plugin/reasoning/user、匿名消息、重复 ID、整 turn、前后向游标或证据不足，一律回退现有完整投影，不截断或猜测历史。继续使用同一个 Projection::append/select 校验 schema、页预算、游标与覆盖元数据，不增常驻缓存、不放宽持久确认。工作集预算约束实际构建的投影，不因未读前缀的总长度而拒绝一个可证明安全的小尾页；原有超预算回归在独立 assistant 历史上因此不再适用于普通 tail，改为通过 wholeTurns 验证完整扫描仍严格拒绝，并另外断言该历史的小 tail 成功且内容完整。

回归须覆盖与完整投影的差分、哨兵与前缀合并、工具/plugin 交错前缀、热缓存淘汰、所有拒绝条件及页预算；另外以只读 Node v0.18.2 TimelineProjection 对真实隔离 Rust WS 独立验证。尾页优化必须在基线诊断完成后构建，再做新二进制冒烟与完整窗口测量。新增本范围 Oracle：`scripts/bench_timeline_tail_oracle.mjs`。首次 lib test 构建发现继承的 `durable_timeline_tests.rs` 仍调用无参 `State::new()`，与已合入生命周期 owner 参数冲突；本轮同步将该测试调用改为 `State::new(None)`，不改变运行时 owner 语义。

### 13.3 长窗口测量的进度心跳

正式 compare 的六个 300 秒窗口不得连续数分钟无进度输出。入口每 30 秒向 stderr 输出一行脱敏 JSON 心跳（固定 event、backend、round、当前 adapter stage 和该目标已耗秒数），目标完成时立即输出完成事件。心跳只读进度，不增加请求、不影响指标计算；stdout 继续只输出最终报告，`--output` 保留逐目标原子检查点。成功、失败和取消都必须取消并等待心跳 task，不能留下后台任务。不得输出 endpoint、home、token 或第三方异常正文。

### 13.2 FrozenRow 保留容量与尾页解码回归

W4.2 的热历史预算不仅核对逻辑行数与编码字节数，也要显式采集 `VecDeque` 实际 capacity、typed shadow 的实际长度/capacity，以及 FrozenRow 解码计数。`durable_timeline_tests.rs` 应证明：600 个连续且互异 assistant message ID 在 512 行上限内保留；超过 1 MiB 的写入按字节上限淘汰；21 行 shadow 与当前冻结尾部一致；可证明安全的 projected tail 返回正确页且不解码冻结行；canonical/fallback 热页仍按需解码并返回正确结果。容量上限需按容器实际 capacity 检查，不能把 `len()` 或 JSON 序列化长度假称为 RSS。 typed adapter 只执行原 `canonical` 所执行的 schema normalization 与安全整数校验，不额外拒绝原实现可接受的 seq=0；序号从 1 开始及连续性由存储写入/历史扫描边界验证。该测试是内存表示与快捷路径的回归，不替代 RSS/VmHWM 实测。

## 14. 第 15 轮：消息身份 Oracle 与正式结果收尾

三对 300 秒正式结果已在 `target/bench-round13/formal.json` 完整保存；不能因交接停留在 pending 状态而重复耗时测量，也不能把 Node 失败基线包装成可比收益。交付前须核对默认 release 构建的两份二进制 SHA256、共用 peer 和负载脚本 SHA256 与正式测量记录一致；任一运行时代码或构建指纹不同，就先解释差异并对实际候选重新验证，不能直接沿用数据。

§12.1 引入了 `ProviderEvent::MessageStart`，但旧 `pi_integration.rs` 仍期待 8 个事件，live Oracle 的 canonical 函数又主动删掉上游 `messageId`。这两处验证与现有消息身份合同冲突。本轮范围补充 `crates/paseo-providers/tests/{pi_integration,session}.rs`、`tools/pi_live_oracle.mjs` 与 `tests/fixtures/live_snapshot.json`：集成测试断言两个有序 MessageStart 及原内容事件；独立 Node live Oracle 保留官方真实 messageId，assistant 合并必须同时匹配消息身份，Rust 比较器遵循相同条件。快照只能由只读 Node v0.18.2 与隔离 fake Pi 实际运行生成，再运行不带 `--write` 的复核和完整 Provider release 测试，不手填期望或忽略身份差异。

最终脱敏证据登记 `docs/validation/rp-4b-high-concurrency-round15.json`：保留逐轮、分命令 P50/P99、吞吐、CPU、RSS、VmHWM、失败计数、流完整性、生命周期清理、构建/脚本指纹与原始报告 SHA256。Rust 三轮目标验收与 compare 完整性分别披露：Node 有失败时 compare 继续退出非零且 `perf_gain`/`mem_reduction` 为 null，不放宽 gate、不减少负载。主机是共享环境，绝对耗时只代表该主机该窗口；正式测量不得与本任务编译交叠。自动验收仍为指定 target 的 `cargo build --release && python3 -B scripts/bench_high_concurrency.py --quick`；fixture quick 只证明引擎自测。

### 14.1 实测交付结果

默认 release 构建后，daemon SHA256 `c8e653d9e057ffccd65006f6264f0aef729d25b79067da392531decd32629724`、CLI SHA256 `1e69413ce784948ed4b07613d73c73a89c20afb216843535ff0f7a27ec4f9887` 与三轮正式结果完全一致；六份负载脚本和 peer 也逐文件核对一致。测试构建曾覆盖 daemon 为不同构建产物，默认 `cargo build --release` 已恢复上述正式指纹；本轮仅更改测试与 Oracle，不改运行时代码。

| Rust 正式结果 | 第 1 轮 | 第 2 轮 | 第 3 轮 |
| --- | --- | --- | --- |
| 长连接成功 / CLI 成功 | 15000 / 6000 | 15000 / 6000 | 15000 / 6000 |
| 请求错误 / 超时 / 过载 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| 长连接总体 P50 / P99（ms） | 1.81 / 7.87 | 1.83 / 8.16 | 2.13 / 18.79 |
| 长连接最慢命令 P99（ms） | 9.37 | 9.29 | 27.90 |
| CLI 网络轮询总体 P50 / P99（ms） | 10.67 / 16.47 | 10.94 / 16.62 | 12.16 / 54.90 |
| CLI `--version` 冷启动 P99（ms） | 3.02 | 3.02 | 4.55 |
| 空闲 RSS / 负载 VmHWM（MiB） | 20.62 / 32.18 | 20.82 / 31.70 | 20.77 / 31.70 |
| daemon CPU（单核=100%） | 17.54% | 18.11% | 17.98% |
| 完成吞吐（请求/秒） | 70.00 | 70.00 | 70.00 |

Rust 三轮所有连接持续收流，业务 payload / gap / duplicate / 顺序 / 错误检查通过；自有 daemon 已回收、临时目录已删除。第三轮 CLI `logs` P99 为 83.68ms，仍明确单列；§6 的 `<50ms` 是长连接每个命令的门槛，不能宣称所有网络 CLI 或所有请求均小于 50ms。

同口径 Node 第 1/2/3 轮 CLI 超时分别 463/434/2066，长连接超时 5/0/553；第三轮另有 3372 次长连接错误和 50 路流错误。Node 三轮中位长连接 P50/P99 为 4.91/803.35ms，CLI 为 161.98/1908.81ms，冷启动 P99 为 58.65ms；空闲 RSS 261.66MiB、负载 VmHWM 334.68MiB、daemon CPU 17.93%、成功吞吐 68.42 请求/秒。这些是失败基线的观测值，成功延迟分位数不含超时，不能据此计算无条件提速或内存收益。

本轮 85 项 Provider release、83 项 daemon 单测、14 项投影集成与 62 项 Python 回归通过；Node live Provider Oracle 保留真实身份并通过两轮会话；协议差分 22 条一致；全历史投影 Oracle 16 组 / 272 页 / 112 次预算拒绝 / 14 次坏 schema 拒绝通过，双端真实冒烟各 100 长连接 + 40 CLI 全成功且各 200 帧通过独立 Node wire Schema。指定 release build 和 fixture quick 均退出 0。固定工作量候选回放 3×200 次请求通过且响应 digest 一致，只证明候选正确性及实测墙钟/VmHWM，不作为相对旧实现的速度结论。

## 15. 第 22 轮集成：慢连接驱逐的可观测判据

全 workspace 首次集成门禁在 `battle_c_stream_capsule` 的慢 socket 回归失败：健康连接已连续收到 420 条事件且 ping 成功，测试却在恢复读取 `SO_RCVBUF=4096` 的慢连接后等待 20 秒 TCP EOF 超时。服务端即使已关闭 socket，内核仍可能缓慢排空先前接受的发送缓存，因此客户端排空时间不能证明服务端任务是否仍占用连接/会话。原始失败留在集成 `target/integration/round-022/initial-gate.log`，不改写来源既有性能和验证报告。

本集成修正只改 `crates/paseo-daemon/tests/support/capsule_slow_socket.rs` 的测试观察方式：向 `SessionServer::bind_with_metrics` 注入现有 `RuntimeMetrics`，先确认两条连接/会话均已建立；保持相同 4 KiB 慢接收窗口、100ms 写超时、420 条大事件和健康连接逐序号验证；在慢端完全不读的前提下，限时确认服务端只剩健康连接和会话，然后在该仍存活的健康 socket 再做 ping/pong，最后正常关闭并断言计数归零。不延长服务端 deadline、不减少负载、不忽略测试，不改变运行时实现。该断言直接证明慢端已释放服务端资源且未中断健康端，避免 TCP 缓存排空和延迟 ACK 对测试判据的干扰。

修正后的定向用例在集成专属磁盘 target 下通过：测试主体 5.41 秒，健康端连续接收全部事件，慢端连接/会话均已释放，关闭后两个计数均为零；整包复测 571 项 Cargo 测试通过。

严格 Clippy 最后还发现 `battle_c_stream_capsule` 将两个独立集成测试文件再次嵌入同一测试二进制，重复加载 `outbound_capture` 模块。删除该入口对 `timeline_dispatch.rs` / `relay_bridge_e2ee.rs` 的重复嵌入；这 11 个用例仍由原本独立的 Cargo 测试目标完整执行，专属 capsule 断言和慢 socket 用例保留。最终 workspace 统计会相应去掉重复计数，不删独立用例、不添加 lint 豁免。

严格 Clippy 另发现两处 `let head = head` 冗余绑定，以及 Pi 消息身份字段令 `RunningProvider::Pi` 增大到 256 字节、触发大枚举变体警告。集成修正删除冗余绑定，并仅在 Daemon 内部为 `ProviderSession` 加 `Box` 间接层；创建、关闭、取消和生命周期 Drop 所有权不变，不添加 lint 豁免。涉及 `crates/paseo-daemon/src/{durable_timeline,provider_runs}.rs`；这属于当前集成运行时与来源的显式差异，来源三轮正式测量仍仅代表原固定来源，不能把其二进制指纹或性能数字当成新集成二进制的实测。最终暂存树须重新运行全部门禁和真实 Provider/Node 互通验证。

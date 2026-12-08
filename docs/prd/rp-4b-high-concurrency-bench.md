# W4.2：50 并发高负载基准与性能调优

- 子项目：`rp-4b-high-concurrency-bench`
- 状态：预研；前置 `rp-3a-daemon-ws-core`、`rp-3c-rust-cli`、`rp-3d-daemon-lifecycle-supervisor` 未交付，本阶段上限 30%。
- 上位需求：[核心 PRD](rust-paseo-core.md) §3、§4。
- 约束：仅本 worktree；不修改生产 `~/.paseo`、6767 端口、Node 安装目录、`AGENTS.md`、`docs/ROADMAP.md`；不派生 Agent。

## 1. 当前事实与交付边界

本分支 daemon/CLI/protocol 仍是打印版本的骨架，不能把启动成功当成支持 WS/CLI。预研交付固定速率负载引擎、可控故障夹具、统计与 Linux 进程资源采样、真实 Node 协议 Oracle 和离线测试。夹具是独立 Python TCP JSONL 服务，**不是 Paseo WS daemon、不是 Rust 性能结果**。报告必须标明 `measurement_kind=fixture_self_test`、`acceptance.eligible=false`，不得据此填写性能提升。

正式阶段补齐真实 WS/CLI 适配器与 10 个 mock Provider Agent（不调用付费模型），再做 release 优化。当前不改变 crate 实现，也不凭猜测给前置模块新增 CLI 参数。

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
- `--backend rust|node|compare`：预留真实对照入口；前置和适配未完成时退出 2，输出结构化 `dependencies_not_ready`，**禁止自动回退 fixture**。
- `python3 -B -m unittest discover -s scripts/tests -p 'test_bench*.py'`：纯标准库离线单测/故障注入。
- `python3 -B scripts/bench_high_concurrency_oracle.py`：通过只读 Node v0.18.2 `SessionInboundMessageSchema` 检查 corpus；无 candidate 时仅 `reference_only`。
- Oracle `--candidate COMMAND ...`：候选校验器从 stdin 接收 JSONL `{id,message}`，每行返回 `{id,accepted,normalized?}`；对 Node 结果按 id 对比接受性和标准化数据。仅传 benchmark 固定语料，绝不连接生产 daemon。候选命令采用 argv，无 shell。

## 5. 隔离与清理

所有子进程使用新建临时目录，显式 `--home`，并将 HOME/PASEO_HOME/XDG_CONFIG_HOME 等重定向到临时目录。服务仅绑定 `127.0.0.1:0`，实际端口不得为 6767。不探测端口、不连接已存在服务。父进程仅清理自己启动的进程组；timeout、异常、SIGINT 都须 close/terminate/kill/wait，不留运行中的 fixture/CLI。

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
| `scripts/bench_oracle_node.mjs` | 只读调用真实 v0.18.2 协议校验器 |
| `scripts/fixtures/high_concurrency_requests.json` | 固定正反例协议语料 |
| `scripts/tests/test_bench*.py` | 统计、过载、超时、流与清理回归测试 |
| `docs/validation/rp-4b-high-concurrency-bench.json` | 本子项目预研验证的脱敏摘要，明确不等于性能达标 |

## 8. 本轮预研验证边界

release 构建 + `--quick` 与 27 项标准库测试通过；真实 Node 协议 Schema 对固定 22 条语料的参考检查通过（12 条接受、10 条拒绝）。差分候选端仍待 Rust 协议/daemon 接入，故记录为 reference_only。详细复现命令与夹具样本计数见 §7 验证摘要。

完整负载冒烟通过实际命令入口运行，避免 unittest 的 asyncio debug 栈采集拖慢负载发生器；故障、deadline 和取消测试仍使用 debug event loop。该区别不会关闭 deadline 或放宽达标阈值。完整负载报告持续明确 `acceptance.eligible=false`、`acceptance.passed=false`；尚未测得真实 Rust/Node 延迟、吞吐或资源对比。

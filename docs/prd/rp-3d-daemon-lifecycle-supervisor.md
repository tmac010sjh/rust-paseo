# W3.4 Daemon 生命周期、日志轮转与崩溃恢复

- 子项目：`rp-3d-daemon-lifecycle-supervisor`
- 状态：第 11 轮完成正式验收。W3.1 / W3.3 前置均已完成；真实 daemon/CLI 生命周期、会话恢复、Provider/PTY 崩溃回收与总停机 deadline 已接通，固定源码的完整测试、严格 Clippy、独立 Oracle 与 release 三轮串行实测均已通过。
- 上位需求：[rust-paseo-core.md](rust-paseo-core.md) §2–4。
- 本轮范围：完整指定测试、Provider 回归、严格 Clippy、独立 Node helper / SDK / CLI Oracle 和 release 三轮串行耗时/RSS 对比；只修复由本子项目引入的验收缺陷。所有验证均在临时 home、临时端口运行，历史验证报告保持不变。

## 1. 文件路径台账

用户要求不修改 AGENTS.md / ROADMAP.md，本子范围在此登记：

| 交付 | 路径 |
| --- | --- |
| 需求、冻结合同与阶段差异 | `docs/prd/rp-3d-daemon-lifecycle-supervisor.md` |
| PID 锁、JSON 日志、恢复判定、健康指标、GC 判定、停机协调 | `crates/paseo-daemon/src/lifecycle/` |
| 隔离文件/进程测试与数据语料 | `crates/paseo-daemon/tests/lifecycle*.rs`、`crates/paseo-daemon/tests/fixtures/lifecycle/` |
| Rust 差分探针 | `crates/paseo-daemon/examples/lifecycle_oracle.rs` |
| 有界日志队列与后台线程 | `crates/paseo-daemon/src/lifecycle/log_worker.rs` |
| 只读 Node 差分入口、脱敏验证结果 | `scripts/lifecycle_oracle.mjs`、`docs/validation/rp-3d-lifecycle.json`、`docs/validation/rp-3d-lifecycle-round2.json`、`docs/validation/rp-3d-lifecycle-round3.json` |
| daemon 前台运行时与进程级回归 | `crates/paseo-daemon/src/lifecycle/service.rs`、`crates/paseo-daemon/src/main.rs`、`crates/paseo-daemon/tests/lifecycle_binary.rs` |
| 第 8 轮预研收尾与复验脱敏证据 | `docs/validation/rp-3d-lifecycle-round8.json` |
| 第 9 轮正式恢复与 CLI 隔离验收 | `crates/paseo-daemon/src/lifecycle/execution.rs`、`crates/paseo-daemon/src/lifecycle/execution_tests.rs`、`crates/paseo-cli/tests/lifecycle.rs`、`scripts/lifecycle_runtime_oracle.mjs`、`docs/validation/rp-3d-lifecycle-round9*.json` |
| 第 11 轮最终验收与性能原始样本 | `docs/validation/rp-3d-lifecycle-round11*.json`、`scripts/lifecycle_bench.mjs`、`scripts/cli_live_oracle.mjs`；本地运行日志仅保留在 worktree 的 `target/lifecycle-round11/` |
| CLI 生命周期与就绪输出 | `crates/paseo-cli/src/` |

## 2. 已核对的基线与差异

只读基线实际安装位置为 `/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server/`，版本 0.18.2。参考 `dist/src/server/pid-lock.js`、`dist/scripts/supervisor-log-config.js`、`dist/server/server/logger.js`、`dist/server/server/agent/agent-storage.js` 与 CLI `dist/chunks/chunk-TUDEZBV4.js`。

- `paseo.pid` 是 JSON，不能简化成裸 PID。必需字段为 `pid`、`startedAt`、`hostname`、`uid`、可空 `listen`；可选 `serverId`、`desktopManaged`、`heartbeat: true`、`bootId`。
- 日志默认 `daemon.log`、10 MiB、3 个归档；JSON 兼容 Pino 的 `time`（Unix ms）、`level`（10/20/30/40/50/60）、`pid`、`hostname`、`msg`。扩展生命周期 `event`，不存认证信息、环境变量或用户输入。
- Node 存储使用 `lastStatus`，协议没有 `interrupted` 状态。Rust 的断电恢复目标是将残留 `running` 转成 `error`，`lastError = "Daemon interrupted before the session completed"`；不能发明新的线缆状态。恢复只处理旧 daemon execution 的记录，不影响其他 daemon 的 Agent。
- 第 1–3 轮仓库 daemon、CLI、storage 均为占位入口。第 5 轮已同步真实 daemon/storage/Provider/PTY，但 CLI 仍为占位入口；原型与实际入口的验证分别记账。
- Rust 额外保存 `processStartTicks`（Linux `/proc/<pid>/stat` 第 22 字段，JSON 字符串）防止 PID 重用；保留 Node 可读字段。缺少该字段的 Node 活锁采取保守拒绝策略。
- Rust 使用永久的 `paseo.pid.lock` 内核建议锁串行化同一 home 的 Rust 操作，`paseo.pid` 用已同步临时文件的 hard-link 独占发布，避免半截 JSON。Node 不遵守 sidecar 锁；保证拒绝已存活 Node，禁止混合实现同时抢占残留锁作为部署方式。
- 空/损坏锁采取 fail-closed，不猜测 owner 后删除。Node 会短暂重读空锁并可能回收；这是有意收紧的恢复策略，须在显式修复流程中解决，不能据此杀进程。缺少 bootId/start ticks 的旧 Node 锁若 PID 存活也保守拒绝，避免只凭 wall clock 猜测身份。

## 3. 冻结的数据与模块合同（v1）

### 3.1 PID

`PidLockInfo` 对应上述 camelCase JSON。`PidLock::acquire(home, listen)` 的 home 必须由调用方显式传入；返回 RAII guard。重复启动返回 `AlreadyExists`，未知/损坏状态返回 `InvalidData`。只删除自己发布且 inode/内容仍匹配的 PID 文件；sidecar 永不 unlink。文件模式 0600，新增 home 模式 0700，拒绝 symlink 文件。重启从 bootId/start ticks 判定过期；读锁只读，不顺带清理。

### 3.2 日志

`RotationPolicy { max_bytes: u64, archives: usize }`，默认 10 * 1024 * 1024、3。`JsonLogWriter` 单 writer、按完整 JSONL 记录边界在超过上限前轮转为 `daemon.log.1` … `.3`；拒绝单条超过上限的记录。重启时在 writer 锁内修复尾行并读取文件大小，shutdown 明确 `sync_all`。默认不接受自由字段，调用方只能记录非敏感的生命周期事件。

第 2 轮冻结以下独立库合同（不等于入口已经接通）：

- **尾行提交边界**：只保留最后一个 `\n` 及其之前的原始字节；其后即使是合法 JSON，只要没有换行也视为未提交尾行。无换行则截至 0；完整换行结尾不改动。用固定 8 KiB 缓冲从尾部查找，不整文件读入内存；截断后 `sync_all`，再允许追加。仅修复 active `daemon.log`，不改归档、不解析或重写已换行的历史记录。重新打开部分写入失败的文件时也执行此策略，累计暴露 `repaired_tail_bytes`，不把丢弃的原始字节写到日志或结果中。
- **后台 worker**：`LogWorker::start(home, hostname, config, metrics)` 在专用线程完成打开/修复后才返回；`LogHandle::try_log(time_ms, level, event)` 只投递固定大小事件，不在调用线程序列化、写盘或等待队列。hostname 为 worker 级常量，最多 255 字节；队列默认 1024，允许 1..=65536，内存占用有界。磁盘写入、轮转、尾行修复和 flush 均在该线程内执行。
- **背压与故障**：队列满返回 `Full`，停机或失败后返回 `Closed`，每条拒绝计入 `logDropped`。磁盘写入失败立即关闭入队，当前记录及已接收但未写出的剩余记录计入 `logDropped`，`shutdown` 返回首个写入错误；不静默宣称已落盘、不无限重试。
- **关闭**：独立控制通道优先触发接收端关闭，不与普通日志争抢队列槽位；排空已接收的记录后，对文件和父目录执行 `sync_all`（新日志的目录项也须持久化），再等待线程退出。`shutdown` 返回写入条数与累计尾行修复字节数。producer clone 不延长 worker 生命周期；丢弃 owner 或取消关闭 future 也会触发排空，但只有等待 `shutdown` 成功才能确认落盘；sync 失败原样报错，不猜测究竟哪些记录已经持久化。此轮不注册 OS signal，正式阶段由停机协调器调用此 API。

### 3.3 恢复

`SessionSnapshot { id, last_status, owner_execution }` + `plan_session_recovery(old_execution, sessions)` 只产生旧 owner 的 running → error 修复计划；重复执行不再产出计划。

`ProcessIdentity { pid, uid, boot_id, start_ticks, process_group }` + `may_reap(recorded, observed, daemon_uid)` 只有身份完全相符、同用户、独立进程组 leader、非 PID 0/1/自身且不属于当前 daemon 进程组时才许可后续清理。旧 boot / PID 复用 / 无身份记录一律拒绝。原型不发信号；正式阶段交由 Provider/PTY 的受限进程登记表执行 TERM → 宽限 → KILL，发信号前再次核验；不能按进程名、cwd 或全机扫描清理。

### 3.4 健康与停机

`RuntimeMetrics` 原子计数器 + `HealthSnapshot`。阶段 `starting → recovering → ready → draining → stopped`，单调转移；健康快照含 schemaVersion、phase、uptimeMs、activeSessions、activeConnections、recoveredSessions、gcRemoved、logDropped。计数不能因重复关闭下溢。快照内部各计数为最终一致；不能为此加全局大锁。

正式阶段在 W3.1 同一个 HTTP listener 接 `GET /health`（ready = 200，其他 = 503），复用本地 credential/上游已有认证边界，不新开公开端口、不返回 home/凭据/会话内容。CLI 状态将复用这些指标，不修改现有协议字段。

`ShutdownCoordinator` 接受第一次 Signal/Rpc/Internal 请求，广播给 worker；后续请求幂等，不重新延长 deadline。正式阶段启动监听前注册 SIGINT/SIGTERM；依次停止接收、取消后台 GC、关闭 Agent/PTY、持久化、flush 日志、移除 pid。默认 15 秒宽限，未经 `--force` 不做无身份的强杀。独立协调器可离线验证，真实 signal/监听器测试等待 W3.1。

### 3.5 creations TTL

默认 TTL 7 天，每 1 小时一次，每批最多考察 256 个条目；时间和上限可通过 daemon 内部配置注入。`GcEntry` + `plan_gc` 是本轮纯判定原型：只选 mtime 已过期、非活动、非 symlink 的普通文件；未知时间、未来时间、目录跳过；相对路径必须为 creations 的直接子文件名。用轮询 cursor 逐批遍历，避免前 256 个活动项阻塞后续条目。删除前必须重新核验文件类型、inode、mtime、活跃引用。本轮不实现存储目录枚举、递归删除或定时后台任务；正式阶段复用 paseo-storage 的 creations 锁/索引，避免第二套互斥与 TTL 实现。

## 4. CLI 冻结合同与集成边界

复用 W3.3 的命令树，主命令名由其维护，本轮不注册冲突 parser：

| 命令 | 必需行为与 JSON |
| --- | --- |
| `paseo daemon start --home <dir>` | 存活实例复用；只有 listen/恢复完成才报告 ready；失败可定位 daemon.log；`--foreground` 使用同一生命周期。 |
| `paseo daemon stop --home <dir>` | 核验实例身份后 TERM；默认等待 15000 ms；`--force` 才许可超时升级；返回 `{action: "stopped" | "not_running", pid: number | null, forced: boolean, usedLifecycleRpc: boolean}`。 |
| `paseo daemon restart --home <dir>` | stop 完成且身份未被替换后 start；不得把新进程当旧进程杀掉。 |
| `paseo daemon status --home <dir> --json` | 保留 `home, pid, startedAt, listen, hostname, configuredListen, localDaemon, desktopManaged, logPath`；localDaemon = `stopped` / `not_ready` / `running`。W3.3 继续负责现有结果封装与 connectedDaemon 字段。 |

停止空/损坏锁或身份不明实例应返回可诊断错误，不强杀。`--keep-terminals` 若 W3.3 已支持则必须走现有生命周期 RPC，不转换成 SIGTERM；`--force` 与其互斥。所有集成测试使用临时 --home、127.0.0.1:0；禁止生产 6767、~/.paseo 与已安装 Node 修改。

## 5. 验证与阶段完成条件

预研：

1. PID 独占/存活 Node/旧 boot/释放后重启/替换保护/权限与 symlink 拒绝单测。
2. JSONL 10 MiB 边界、重启追加、三份保留、超大行拒绝；尾行修复（含跨缓冲、无换行和截断 UTF-8）、后台队列背压/并发/错误计数、排空/重启与 owner 丢弃测试。
3. 恢复幂等、PID 重用/旧 boot/跨用户保护、GC 时间/类型/路径与公平 cursor 语料。
4. 原子计数与幂等停机离线测试；独立 Node 差分脚本读取双方锁，核对默认轮转策略、基本 JSON 字段。脚本只 import 纯 helper，不启动 Node daemon、不发信号。
5. `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3d-daemon-lifecycle-supervisor cargo test -p paseo-daemon -p paseo-cli` 通过并 commit。差分脚本自行构建探针时也固定这两个环境变量，覆盖调用方遗留的 target 配置；禁止写入 `/dev/shm`。预研收尾使用 `pre_research_done=true`、`progress_pct=85`、`done=false`，CLI 前置未完成则进入 waiting_deps。前置是否已经进入正式开发不改变这一条件；只有其 `done=true` 且实现同步到本 worktree 后，才能继续正式 CLI 集成。

第 3 轮发现脚本与本轮构建隔离要求冲突：旧脚本硬编码 `/dev/shm/rust-paseo-wt-rp-3d-daemon-lifecycle-supervisor`，即使调用方设置 `CARGO_TARGET_DIR` 也被覆盖。先在此记录差异，再把脚本默认构建位置修正为上面的专属磁盘 target。第 1、2 轮历史报告保留当时实际执行路径，不作为当前复现命令。

正式阶段仍需：接入真实 daemon/CLI，持久化修复、受限孤儿清理、SIGTERM/SIGINT 与 SIGKILL 重启恢复测试、带认证健康端点与 GC 定时任务、完整启停重启隔离测试。尾行修复与 worker 的独立测试不代表正式入口已接通；P99/RSS 需要真实服务压测，预研不能宣称达标。

## 6. 第 1 轮实测结果

- 指定验收命令已通过：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3d-daemon-lifecycle-supervisor cargo test -p paseo-daemon -p paseo-cli`，23 项非空测试全部通过（2 个模块内测试 + 21 个集成测试）；CLI 当前仍为占位入口，因此没有 CLI 行为测试。已有占位依赖的 unused dependency 警告保留，未为了消警告删除前置将使用的依赖。
- `node scripts/lifecycle_oracle.mjs --report docs/validation/rp-3d-lifecycle.json` 通过 8 项检查。对拍直接 import 只读 Node v0.18.2 的 PID/log helper，覆盖 Node 识别 Rust 活锁、双方拒绝存活 owner、默认日志参数、JSON 日志字段、正常释放重启、仅本脚本子进程的 SIGKILL 锁恢复，以及前次 boot 的回收判定。
- 脱敏结果见 [rp-3d-lifecycle.json](../validation/rp-3d-lifecycle.json)。不保存动态 home、PID、hostname、bootId 或凭据；临时 home 自动清理，不涉及生产 daemon。
- 所有 Rust 新文件经 rustfmt；`git diff --check` 通过。额外覆盖了 FIFO 路径不阻塞、显式 release 后可立即重新抢锁、同进程组禁止孤儿清理等边界。
- 未测完整服务的性能和内存，不给出性能提升或 RSS 降低数值。预研交付完成，整体仍为 30%，等待前置交付后接入。

## 7. 第 2 轮交付与等待条件

- 新增 `log_worker.rs`：有界固定事件队列、单独日志线程、异步启动握手与线程 join，后台完成打开、尾行修复、JSON 序列化、10 MiB / 3 归档轮转及文件/目录同步；调用者只做 `try_log` 入队。
- 完成 active JSONL 尾行修复；覆盖完整前缀不变、合法但无换行 JSON、截断 UTF-8、无完整记录、跨 8 KiB 缓冲、修复幂等和修复后轮转大小核算。
- 验证满队列停机不抢槽位、8 路 producer 共 8000 次尝试的成功/拒绝/实际写入精确记账、写入失败关闭入队并在 shutdown 返回错误、owner 丢弃或尚未 poll 的 shutdown future 被取消时自动排空，以及持有旧 producer 的释放/重启。
- 指定验收命令通过 **33 项**非空测试（3 个模块内测试 + 30 个集成测试，比第 1 轮增加 10 项）；CLI 仍为占位入口，没有正式 CLI 启停测试。`cargo clippy -p paseo-daemon -p paseo-cli --all-targets -- -D warnings` 通过，保留占位 manifest 的 unused dependency 警告；修复了上轮生命周期模块的 non-exhaustive 与嵌套 if 写法，不改运行语义。改动 Rust 文件的 rustfmt 检查与 `git diff --check` 通过。
- 复跑只读 Node v0.18.2 oracle，8 项仍通过；旧报告内容未变，不重写无关历史证据。第 2 轮脱敏汇总、复现命令和范围见 [rp-3d-lifecycle-round2.json](../validation/rp-3d-lifecycle-round2.json)。未测完整 daemon 的性能、RSS、真实断电/信号持久化恢复，不填写性能提升数字。
- 前置 handoff `rp-3a-daemon-ws-core`、`rp-3c-rust-cli` 均为 `done=false`；当前 worktree 的 daemon、CLI、storage、Provider/PTY 公共入口仍未交付。预研收尾设置 `progress_pct=50`、`pre_research_done=true`、`done=false`、`blocked=true`（等待前置），请监督器释放槽位进入 waiting_deps，不再重复预研。前置全部完成并同步到本 worktree 后，先核对公共 API，再按 §3–4 接入正式入口、恢复和停机流程。

## 8. 第 3 轮路径修正与预研收尾

- 复核依赖：W3.1 daemon 核心的当前 handoff 已为 `done=true`；W3.3 CLI 仍为 `done=false`、`pre_research_done=true`。本分支的正式 daemon/CLI/storage/Provider/PTY 仍是占位入口，不能把其他分支的完成状态当成本分支已经集成。
- 修正 `scripts/lifecycle_oracle.mjs` 的默认 Cargo target 为 `/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3d-daemon-lifecycle-supervisor`，继续固定 `CARGO_INCREMENTAL=0`；脚本会覆盖调用方继承的旧 target 环境变量。未修改第 1、2 轮历史验证报告，也未读取或清理旧 `/dev/shm` 构建目录。
- 在指定磁盘 target 下执行 §5 的验收命令，**33 项 Rust 测试全部通过，0 失败**。运行 `node scripts/lifecycle_oracle.mjs`（不传入预构建探针，实际验证修正后的默认构建分支），**8 项 Node v0.18.2 差分检查全部通过**；只操作脚本自己的临时 home 与子进程，没有网络 listener。
- 本轮仅修正构建脚本及对应 PRD/证据，不新增原型功能，不改正式入口。已有 manifest unused dependency 警告仍属占位依赖；没有新增 Rust 改动，不重复运行 Clippy 或扩展测试。脱敏复现记录见 [rp-3d-lifecycle-round3.json](../validation/rp-3d-lifecycle-round3.json)。
- 预研交付已经完成并提交，保持 **50%**，`done=false`、`pre_research_done=true`、`blocked=true`。剩余阻塞为 **rp-3c-rust-cli 未完成，正式公共 API 尚未同步**。请监督器置为 `waiting_deps`，依赖完成并同步后再唤醒；下一步按 §3–4 核对接口并接入真实服务，不继续重复预研。

## 9. 第 5–6 轮：已同步 daemon 的独立接入

### 9.1 前台入口接入合同（本轮先实现）

- `lifecycle::service::run_foreground` 接受显式 home、loopback listen、可选 Unix socket、ProviderLaunchConfig 与 ShutdownCoordinator。main 在任何存储初始化前注册 SIGTERM/SIGINT，两种信号都只提交首次停机请求；startup 中收到请求不发布 ready。
- 首先在 blocking pool 抢占 `PidLock`，PID JSON 的 `listen` 初值为 null；重复实例在读取存储、轮转日志或创建监听器前失败。后台日志打开成功后才启动 dispatcher。绑定并初始化成功后，`PidLock::publish_ready(listen, server_id)` 以 0600 临时文件、sync、原子 rename 与目录 sync 发布真实端点；发布前必须检查原 inode 与原内容仍归本实例所有，失败不覆盖观察到的替换锁；序列化结果必须在读锁的 16 KiB 预算内，超限时保留原锁，避免发布自己无法释放的 metadata。
- PID `listen` 是不带 `ws://` 的实际 `SocketAddr`（端口 0 必须替换为已绑定端口）；保留 stdout `{event:"listening", address:...}` 作为已有探针就绪合同。不添加 heartbeat=true；尚未实现 heartbeat 时不得声称支持。
- 关闭先等待 SessionServer 完成已接收请求和 Provider/PTY teardown，再排空并同步日志，最后释放自己的 PID。重复信号不能重新延长截止时间；不得因 timeout 丢弃 cleanup future 后提前释放 PID。受限故障路径也要等待日志 worker 退出。本阶段沿用服务现有有界关闭；总 15 秒 deadline 与完整失败持久化仍需后续验证，不将其视为已实现。
- 生命周期日志只用固定事件；新增 `startup_failed` 与 `shutdown_failed`，只记固定消息，不记录错误原文、路径或认证内容。进程测试在临时 home 和 loopback:0 下验证竞争启动、正常重启、SIGKILL 锁接管、失败绑定清理、断电尾行修复和真实 10 MiB 轮转。

### 9.2 已发现的公共实现差异（先记录，随后分阶段实现）

- `durable_runs.rs` 当前持久化 running/idle，但没有 `ownerExecutionId`；不能直接把本 home 的所有 running 记录视作旧 owner。后续须先在 run writer 记录 serverId + executionId，再按旧执行身份 CAS 修复；没有身份的 legacy/Node 记录保持保守跳过。
- storage 已有 `CreationStore::cleanup` 和共享 lease/stripe 锁，默认完成收据 24 小时、遗弃收据/claim 7 天、扫描预算 256；`inFlight`/outcomeUnknown 不删。该安全策略比早期纯 mtime 原型精确，本服务接入时使用 storage 默认策略，不另实现文件删除或重复互斥；本 PRD §3.5 的 7 天只保留为 abandoned/orphan TTL。
- Provider/PTY 当前有活进程 teardown，但还没有跨崩溃的完整 ProcessIdentity 所有权 journal；不能凭 PID 或进程名扫描回收。跨崩溃孤儿 TERM/KILL 留待后续接入。

### 9.3 第 6 轮发现的接入缺口与修复合同

- 上轮未提交的 `/health` 实现使用 WebSocket handshake callback；tungstenite 会先检查 Upgrade 等头，普通 HTTP GET 到不了 callback。改为在既有连接/握手预算内，用同一 tungstenite HTTP parser 读取最多 16 KiB 请求头；`GET /health` 直接返回 JSON HTTP 响应，其他请求仍通过 tungstenite 的标准 WebSocket 握手验证，保留已读入的后续 frame 字节。不增加 listener 或绕过 hello 鉴权。健康响应要求恰好一个合法 Bearer header，复用 `LocalCredential::matches`，加 `Cache-Control: no-store`，未经授权不暴露指标。
- `activeConnections` 统计已接收且未释放的 socket（含当前 health 请求），`activeSessions` 统计通过 hello 的 WebSocket session，均使用 RAII 退出计数；不把它们误报为运行中的 Agent 数量。
- 上轮 GC 接线只在 shutdown 读取 storage 的最后一轮 report，导致运行中的 `gcRemoved` 永远为 0，且丢失较早轮次计数。daemon 新增一个受自身停机协调器管理的定时适配器，每轮直接调用共享 `CreationStore::cleanup`，成功后立即累计 receipt/claim/lease 删除数。仍完全复用 storage lease/stripe/cursor 和 TTL 策略，不实现第二套删除算法。默认启动即扫、间隔一小时、预算 256，错过 tick 跳过；时间和 policy 允许测试注入。失败只记录固定 `gc_failed` 事件，下轮重试；停机发取消通知并等待在途 sweep 完成，不 abort blocking 事务。
- 所有已绑定 server 的失败分支必须显式等待 `server.shutdown()`，GC join 失败也不能跳过 server teardown。Ready 后同时等待首次停机请求和 server supervisor 退出；监听器意外退出必须以错误退出前台，不永久保留 ready PID。总 15 秒端到端 deadline 仍是后续交付，不能以取消清理 future 假装达标。
- 最终全量复跑暴露旧日志 writer 仅靠 close 释放 advisory lock 的竞态：同进程其他任务 fork/exec 时可能短暂继承同一 open file description，使已完成 drain 的 writer 仍无法立即重开。`JsonLogWriter` 析构时显式 `unlock`，再关闭自身句柄；不 unlink sidecar。用 `try_clone` 保持同一 open file description 的确定性语料验证 owner drop 后可立即重开，不以 sleep/retry 掩盖问题。正常同步仍由 `shutdown` 负责，析构只处理锁释放。
- 本轮验证覆盖普通/错误/重复认证 health、分片请求头、16 KiB 上限、WebSocket 正常接入与计数释放，以及多个短间隔 GC tick 的实时累计、活动 lease 保护和 await 停机。仍使用临时 home、随机端口；不验证未同步的 CLI，不把 SIGKILL 锁恢复称为 running 会话恢复。

## 10. 第 7 轮验收结果

- 指定验收命令 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3d-daemon-lifecycle-supervisor cargo test -p paseo-daemon -p paseo-cli` 复跑通过：206 项测试全部成功；额外 `--all-targets` 验收也通过。覆盖真实进程启停、SIGKILL 锁回收、JSONL 轮转、认证 health、定时 storage 清理、停机时序及 workspace 既有回归。
- Node v0.18.2 lifecycle oracle 8/8 通过，新报告见 [rp-3d-lifecycle-round7.json](../validation/rp-3d-lifecycle-round7.json)。脚本报告明确范围仅为 PID/log helper 差分探针；综合 daemon 行为由 Rust 全量测试验证，不能把 oracle 自身说成覆盖 health 或 CLI。
- 严格 Clippy `cargo clippy -p paseo-daemon -p paseo-cli --all-targets -- -D warnings` 通过，期间发现并修复新测试模块位于实现项之前（`items_after_test_module`）；剩余提示仅为 manifest 中未使用的占位依赖警告。
- 未完成项包括旧 running 会话 owner execution 身份持久化恢复、跨崩溃 Provider/PTY 孤儿身份 journal、完整 15 秒停机预算，以及 CLI E2E。尚无该 daemon 的 P99/RSS 测量，不声称达标。
- rp-3c-rust-cli handoff 已更新为 **95%、done=false**，并不再是未完成预研；因此当前不满足“前置仍未交付”的预研槽位释放条件，也不在本轮误设 `pre_research_done=true`。本分支 CLI 尚未同步接入，须等待依赖代码合并并向本 worktree 同步，再补 CLI 生命周期命令和端到端验证。
- Provider 进程测试曾有一次瞬时行数 3/4 的时序失败；单测重跑和随后的完整指定命令复跑均通过。保留为后续可修的间歇性稳定性风险，不计作生命周期回归。

## 11. 第 8 轮预研退出条件修正与复验结果

- 用户本轮明确要求：当 PRD、独立模块/原型、离线测试已提交，且前置仍未 `done`，必须以 `pre_research_done=true`、`progress_pct=85` 交回监督器。本 PRD §10 以“CLI 已不是预研”为由否定退出条件的判断与该指令冲突；本节及 §5 的当前合同取代该历史判断，历史结果和验证报告保持原样。
- 已只读核对 W3.3 handoff：`progress_pct=95`、`done=false`，本 worktree 的 `crates/paseo-cli/src/main.rs` 仍为占位入口。不得把其他分支的功能或性能数据算作本分支已接通，也不合并未完成的 CLI 前置。
- 本轮不增加无依赖的新范围。收尾复验使用本子项目专属磁盘 target、`CARGO_INCREMENTAL=0`、临时 home 与临时端口。Rust 实现没有改动；本轮仅提交当前 PRD 修正和 [rp-3d-lifecycle-round8.json](../validation/rp-3d-lifecycle-round8.json) 脱敏证据。handoff 以外部 CLI 依赖为阻塞，交由监督器置为 waiting_deps。
- 指定完整验收命令最终通过 **206 项测试，0 失败**；只读 Node v0.18.2 helper Oracle **8/8 通过**。Rust/Node 源码均未修改，未重复运行上一轮已通过的 Clippy、rustfmt；本轮检查 JSON 有效性及 `git diff --check`。
- 复验首次调用在编译阶段到达 60 秒工具时限，没有测试结果；后台完整调用随后在既有 checkout 订阅用例 `pipelined_legacy_controls_replace_one_slot_and_preserve_peer_delivery` 遇到空 WebSocket 帧的 JSON EOF 失败。该用例单独复跑通过，随后原始完整验收命令通过，期间没有修改测试或实现。保留为尚未定位的稳定性风险，不把复跑通过视作已修复，也不扩大本轮范围去修改 checkout 订阅实现。
- 正式阶段仍须按 §3–4、§9 核对 CLI 与 daemon RPC 合同，完成 owner execution 持久化恢复、受限孤儿身份 journal、完整 15 秒停机预算和 CLI E2E。没有本分支真实 daemon 的 P99/RSS 数据，不作达标声明。

## 12. 第 9 轮正式集成合同

- 前置 CLI `86e735a` 已合入为 `b64b604`，同时保留其 relay、Node admission、PR checkout 功能。CLI 不再写 `rust-cli-daemon.json`、独立锁或直接把 stderr 追加到 `daemon.log`；全部使用 `PidLock` 和同一 foreground runtime。CLI 自动托管使用原子发布的随机 loopback TCP 端点，显式 Unix socket 仍由独立 daemon 支持。`status` 对活进程但未完成连接的状态报告 `not_ready`，连接成功才为 `running`。
- `daemon restart` 先完成受身份保护的 stop 再 start；start 遇到竞争胜出的活实例仅复用，不替换或杀死。stop 使用有界、拒绝 symlink/FIFO 的 PID 读入，核对 bootId、UID、processStartTicks；pidfd 固定最终发信号的进程。Node legacy 无完整身份时拒绝强杀。`--keep-terminals` 保持前置的明确 unsupported，不能伪装成支持 RPC。
- 正式会话恢复使用本 home 的 `daemon-execution.json`（0600、16 KiB 上限、原子写入与目录同步），记录 schemaVersion、serverId、executionId 和完整 daemon PID 身份。必须在持有 home PID 锁时、监听器绑定前执行恢复；不能由普通 `SessionDispatcher::open` 或只读 CLI 隐式触发。
- 每次 running 状态提交同时写入 `ownerExecutionId`、`ownerServerId`，与状态处于同一个原子 AgentStorage 更新。启动只修复 journal 指定的旧 execution + 同一 serverId 的 running 记录；逐条更新再次核对状态和 owner，相当于 CAS。legacy 无 owner、其他 server/execution、非 running、已归档记录均保留。修复落盘为 error 与固定 lastError，计入 `recoveredSessions`，客户端 snapshot 同步反映 error。
- 恢复完成后才原子切换 journal 至新 execution；恢复中断时 journal 仍指向旧 execution，下一次能幂等继续。仍活着的其他 daemon execution 使启动失败；同进程多次正常启动由已获取的 PID 独占锁证明串行。损坏或未知 schema 的 journal 不覆盖、不猜测修复。
- 跨崩溃 Provider/PTY 身份登记和完整 15 秒 deadline 仍是独立未完成项，不能因会话状态恢复通过就声明完成。正式最终验收须重跑指定完整测试，并补独立 Oracle 与三轮串行耗时/RSS 数据。

## 13. 第 10 轮进程监督合同（实现前登记）

- Provider 由同一 daemon / CLI 可执行文件的内部监督入口启动，覆盖 Pi、Claude、Codex 和 Antigravity 的长运行 session。Provider 配置显式注入监督程序，离线库调用保持可用。监督程序使用独立进程组、Linux subreaper 与父进程 pidfd；父 daemon 消失、TERM 或 Provider leader 退出时，按自己直接子进程及其后续收养的后代执行 TERM → 250ms → KILL 并 wait，不扫描宿主机进程表，不按名称或 cwd 清理。
- 监督程序先核对 execution journal 的 daemon 完整身份与自身父进程，再在显式 home 的 `daemon-processes/` 持久化 0600 的独立身份记录，最后才允许启动实际 Provider。记录仅含 schema、server/execution、daemon/supervisor ProcessIdentity，不含 argv、环境、提示词或密钥；子进程启动前再次检查父 pidfd，关闭“已启动但尚未登记”的崩溃窗口。
- 启动恢复在切换 execution 前逐条核对旧 server/execution 和完整 supervisor 身份，用 pidfd 向核验后的监督进程发 TERM，由其回收后代；身份不匹配不发信号。未知/损坏登记保守报错，不覆盖；重复恢复幂等。正常监督程序完成回收后删除自己的登记。
- PTY 已有原生独立 subreaper，独占 control socket 的 EOF 在 daemon SIGKILL 时触发同样的后代回收与 wait；复用该所有权机制，以真实 daemon 崩溃测试补证，不重复实现 PID-only PTY 清理。
- 完整停机预算覆盖停止接收、在途请求、Provider/PTY、GC、持久化、日志同步和 PID 释放。正式二进制在第一次停机请求时启动独立 OS 线程的同一个 15 秒截止监视，重复信号不续期；正常路径等待所有清理及日志同步。若磁盘、在途 Git 或运行时任务无法在 deadline 内完成，监视线程直接 `_exit(1)`，保留 PID / execution journal 供重启恢复，不运行析构、不释放 PID 后留下仍在写盘的 detached worker、不输出 stopped。该兜底是异常退出而非“优雅完成”；不能以杀掉 future 或单层 timeout 宣称成功。测试同时覆盖正常预算内退出和真实进程的 deadline 异常退出。
- 新增文件范围：`crates/paseo-daemon/src/lifecycle/supervisor*.rs`、Provider launch contract 的可选 supervisor 配置，以及 CLI/daemon 内部监督入口和对应隔离测试。
- 新增验证路径：`crates/paseo-daemon/tests/lifecycle_supervisor.rs`（真实 executable 的 Pi/Claude/Codex + PTY 崩溃、逃逸后代与 15 秒优雅停机），`crates/paseo-daemon/tests/lifecycle_runtime.rs`（独立 watchdog 超时保留残留与正常解除），`scripts/lifecycle_bench.mjs`（与只读 Node v0.18.2 test daemon 的三轮串行对比）。本轮证据单独存放 `docs/validation/rp-3d-lifecycle-round10*.json`，不改写历史报告。
- 第一阶段结果：全部目标 `cargo check -p paseo-daemon -p paseo-cli --all-targets` 通过；11 项 lifecycle 模块测试（含 4 项 supervisor 身份/损坏/符号链接边界）、5 项 runtime 测试和 2 项真实崩溃/停机测试通过。首次验收在运行时编辑源码，使 rustdoc 源码与已编译依赖不一致，虽行为测试通过仍视为命令失败；正式验收须在固定源码后重新完整执行。

## 14. 第 11 轮验收缺陷与验证合同

- 首次固定源码的指定验收命令通过 327 项，额外 Provider 整包通过 84 项；CLI 的 3 项真实进程 E2E 覆盖 SIGKILL 恢复后状态/历史、恢复后新 turn、并发启动、身份受保护的超时/force、restart、前台 SIGINT。该结果是修复下述 Clippy 缺陷前的基线，最终交付仍须对修正后的源码重新完整验收。
- 严格 Clippy 发现 §13 在 Provider actor 中添加 process-group guard 后，`run_actor` 从 7 个参数增加为 8 个，触发 `too_many_arguments`。在本范围内将子进程与其 RAII 进程组 guard 合并成一个私有所有权参数，保留 spawn 前建立 guard、取消时清理和原有信号时序，不用 lint 豁免。后续 lint 继续发现 daemon 参数解析在 Default 初始化后单独设置 `supervisor_binary`，触发 `field_reassign_with_default`；将该字段直接置于结构体初始化式，仍由原有循环解析 Provider binary 选项。两处均没有公共协议、默认值或配置行为变更。
- 性能口径保持 §13：release、4 worker、每轮各一个 Rust/Node 实例串行运行、50 个 WS 客户端各发 100 次 ping、保留全部原始 RTT 并用 nearest-rank 计算 P99；采样空闲/负载后 RSS 与 VmHWM，记录启动和带连接的 SIGTERM 退出耗时。基准入口须校验只读 Node server 确为 0.18.2、每个连接已完成 server_info 握手，并记录 CPU/架构、Node 版本及起止主机负载，便于解释共享主机抖动。完整五分钟 Agent/轮询混合压测是上位系统验收，不以该本地 ping 基准代替。Node 使用只读 v0.18.2 `createTestPaseoDaemon`（确定性 Provider），其启动包含测试 fixture 初始化；比较必须保留该限制。
- 独立 Node helper、严格 v0.18.2 SDK 和 CLI 对拍分别出具本轮脱敏报告；第 10 轮已存在但尚未提交的两份 Oracle 证据随本轮保存，不重写其内容。最终数据与门禁结果追加于本节。
- release CLI Oracle 首次在 host `serverId` 比较遇到异步发现竞态：只读 Node `connected-hosts/index.js` 的 `accept` 先异步持久化发现的 serverId，再判定 self_host；顺序执行的两次 CLI 读取可能跨过该提交。Rust CLI 直接透传 `hosts.list`，没有独立缓存。将原本位于比较之后的 `host disable` 检查提前，在 Node 共享 mutation writer 完成停用后再比较两份静态投影；仍比较 serverId 和所有原有字段，不加入重试、不删除断言、不变更 daemon/CLI 实现。原始失败单独保存为 `docs/validation/rp-3d-lifecycle-round11-cli-oracle-initial-failure.json`，随后重新完整运行 30 项对拍。

### 14.1 最终交付与实测结果

- 最终 Rust 源码为 `f25802c`，可复现 Oracle 与基准入口为 `a0dd9c3`。指定 `cargo test -p paseo-daemon -p paseo-cli` **327/327**、Provider 整包 **84/84**、`cargo clippy -p paseo-daemon -p paseo-cli --all-targets -- -D warnings`、`cargo fmt --all --check` 和两个二进制的 release 构建全部成功。所有 Cargo 构建/测试固定 `CARGO_INCREMENTAL=0` 与本子项目专属磁盘 target。
- 独立 v0.18.2 Node helper **8/8**、release daemon 上的真实 SDK 恢复 **6/6**（9 帧通过官方 schema）、release CLI 对原版 Node daemon 的 **30/30** 均成功。3 项 CLI 生命周期 E2E 和 2 项真实 Provider/PTY 崩溃/正常停机测试包含在 327 项中。两处 lint 仅改私有参数和初始化表达式，最终无需 lint 豁免。
- 总验证报告、完整复现命令与 release 二进制 SHA-256：[rp-3d-lifecycle-round11.json](../validation/rp-3d-lifecycle-round11.json)；三轮全部 30,000 个原始 RTT：[rp-3d-lifecycle-round11-bench.json](../validation/rp-3d-lifecycle-round11-bench.json)。每轮严格 Rust → 停机 → Node → 停机，50 连接、每连接 100 次 ping；每种服务共 15,000 次。Linux ARM64 / 4 核 Neoverse-N1，release Rust 4 worker，Node v26.13.1 + server 0.18.2。所有 home/端口均为临时隔离资源。

| 指标 | Rust | Node 0.18.2 test daemon |
| --- | ---: | ---: |
| 第 1 / 2 / 3 轮 ping P99（ms） | 18.888 / 16.970 / 8.618 | 33.022 / 15.677 / 16.559 |
| 合并 15,000 次 ping P99（ms） | 17.489 | 24.502 |
| 空闲 RSS 三轮中位数（MiB） | 9.070 | 251.926 |
| 负载后 RSS 三轮范围（MiB） | 19.219–19.766 | 272.195–278.590 |
| 启动至 ready 三轮中位数（ms） | 44.871 | 2117.555 |
| 带 50 连接 SIGTERM 至实际退出中位数（ms） | 42.688 | 67.427 |

- 本地 ping 合并 P99 降低 **28.6%**，空闲 RSS 中位数降低 **96.4%**；Rust 三轮均满足本基准的 P99 < 50ms 和空闲 RSS < 35 MiB。第 2 轮 Rust P99 比 Node 高，不声称每轮都更快；这些是本次共享主机观测值，不是跨负载性能保证。
- 起止主机 1 分钟负载为 10.80 / 9.74，未中断其他项目来获取独占 CPU。RTT 包含 JS 客户端调度；Node 测试 daemon 的确定性 Provider/fixture 与 Rust 的功能集合不同，Node 启动包含 fixture 初始化。RSS 仅为服务进程、没有活跃 Provider/PTY 子进程。本结果不覆盖真实模型、relay、官方 UI，也不替代上位 PRD 五分钟混合 Agent/短连接压测或 RSS 长期稳定性验收。
- W3.4 约定的实现、隔离端到端恢复、日志轮转、鉴权健康、TTL、独立 Oracle 与三轮串行对比均已完成；本子项目可上报 `done=true`。上位系统混合负载与生产割接仍由集成流水线单独验收，本轮没有触碰生产 home、6767 listener 或只读 Node 安装。

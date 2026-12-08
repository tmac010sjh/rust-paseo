# W3.4 Daemon 生命周期、日志轮转与崩溃恢复

- 子项目：`rp-3d-daemon-lifecycle-supervisor`
- 状态：第 1 轮预研；依赖 W3.1 (`rp-3a-daemon-ws-core`) 与 W3.3 (`rp-3c-rust-cli`) 尚未交付，禁止声明完成。
- 上位需求：[rust-paseo-core.md](rust-paseo-core.md) §2–4。
- 本轮范围：独立生命周期库、恢复/GC 判定原型、离线测试、Node v0.18.2 差分脚本。暂不替换 daemon/CLI 主入口、不启动实际网络服务、不接管 Provider/PTY。

## 1. 文件路径台账

用户要求不修改 AGENTS.md / ROADMAP.md，本子范围在此登记：

| 交付 | 路径 |
| --- | --- |
| 需求、冻结合同与阶段差异 | `docs/prd/rp-3d-daemon-lifecycle-supervisor.md` |
| PID 锁、JSON 日志、恢复判定、健康指标、GC 判定、停机协调 | `crates/paseo-daemon/src/lifecycle/` |
| 隔离文件/进程测试与数据语料 | `crates/paseo-daemon/tests/lifecycle*.rs`、`crates/paseo-daemon/tests/fixtures/lifecycle/` |
| Rust 差分探针 | `crates/paseo-daemon/examples/lifecycle_oracle.rs` |
| 只读 Node 差分入口、脱敏验证结果 | `scripts/lifecycle_oracle.mjs`、`docs/validation/rp-3d-lifecycle.json` |
| 待前置交付后接入 | `crates/paseo-daemon/src/main.rs`、daemon 路由/AgentManager、`crates/paseo-cli/src/` |

## 2. 已核对的基线与差异

只读基线实际安装位置为 `/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server/`，版本 0.18.2。参考 `dist/src/server/pid-lock.js`、`dist/scripts/supervisor-log-config.js`、`dist/server/server/logger.js`、`dist/server/server/agent/agent-storage.js` 与 CLI `dist/chunks/chunk-TUDEZBV4.js`。

- `paseo.pid` 是 JSON，不能简化成裸 PID。必需字段为 `pid`、`startedAt`、`hostname`、`uid`、可空 `listen`；可选 `serverId`、`desktopManaged`、`heartbeat: true`、`bootId`。
- 日志默认 `daemon.log`、10 MiB、3 个归档；JSON 兼容 Pino 的 `time`（Unix ms）、`level`（10/20/30/40/50/60）、`pid`、`hostname`、`msg`。扩展生命周期 `event`，不存认证信息、环境变量或用户输入。
- Node 存储使用 `lastStatus`，协议没有 `interrupted` 状态。Rust 的断电恢复目标是将残留 `running` 转成 `error`，`lastError = "Daemon interrupted before the session completed"`；不能发明新的线缆状态。恢复只处理旧 daemon execution 的记录，不影响其他 daemon 的 Agent。
- 本轮仓库 daemon、CLI、storage 均为占位入口。预研模块不会宣称实际服务已有恢复、健康路由、定时 GC 或信号处理能力。
- Rust 额外保存 `processStartTicks`（Linux `/proc/<pid>/stat` 第 22 字段，JSON 字符串）防止 PID 重用；保留 Node 可读字段。缺少该字段的 Node 活锁采取保守拒绝策略。
- Rust 使用永久的 `paseo.pid.lock` 内核建议锁串行化同一 home 的 Rust 操作，`paseo.pid` 用已同步临时文件的 hard-link 独占发布，避免半截 JSON。Node 不遵守 sidecar 锁；保证拒绝已存活 Node，禁止混合实现同时抢占残留锁作为部署方式。
- 空/损坏锁采取 fail-closed，不猜测 owner 后删除。Node 会短暂重读空锁并可能回收；这是有意收紧的恢复策略，须在显式修复流程中解决，不能据此杀进程。缺少 bootId/start ticks 的旧 Node 锁若 PID 存活也保守拒绝，避免只凭 wall clock 猜测身份。

## 3. 冻结的数据与模块合同（v1）

### 3.1 PID

`PidLockInfo` 对应上述 camelCase JSON。`PidLock::acquire(home, listen)` 的 home 必须由调用方显式传入；返回 RAII guard。重复启动返回 `AlreadyExists`，未知/损坏状态返回 `InvalidData`。只删除自己发布且 inode/内容仍匹配的 PID 文件；sidecar 永不 unlink。文件模式 0600，新增 home 模式 0700，拒绝 symlink 文件。重启从 bootId/start ticks 判定过期；读锁只读，不顺带清理。

### 3.2 日志

`RotationPolicy { max_bytes: u64, archives: usize }`，默认 10 * 1024 * 1024、3。`JsonLogWriter` 单 writer、按完整 JSONL 记录边界在超过上限前轮转为 `daemon.log.1` … `.3`；拒绝单条超过上限的记录。重启追加前读取现存文件大小；shutdown 明确 `sync_all`。该同步原型在正式接入时放入有界队列的单独 blocking worker，禁止在 Tokio 请求路径同步写盘。默认不接受自由字段，调用方只能记录非敏感的生命周期事件。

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
2. JSONL 10 MiB 边界、重启追加、三份保留、超大行拒绝单测。
3. 恢复幂等、PID 重用/旧 boot/跨用户保护、GC 时间/类型/路径与公平 cursor 语料。
4. 原子计数与幂等停机离线测试；独立 Node 差分脚本读取双方锁，核对默认轮转策略、基本 JSON 字段。脚本只 import 纯 helper，不启动 Node daemon、不发信号。
5. `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3d-daemon-lifecycle-supervisor cargo test -p paseo-daemon -p paseo-cli` 通过并 commit；pre_research_done=true、progress_pct=30、done=false。

正式阶段仍需：接入真实 daemon/CLI，持久化修复、受限孤儿清理、SIGTERM/SIGINT 与 SIGKILL 重启恢复测试、带认证健康端点与 GC 定时任务、完整启停重启隔离测试。日志原型尚未处理断电导致的半条 JSONL 尾行，接入 worker 时需明确隔离/修复策略。P99/RSS 需要真实服务压测，预研不能宣称达标。

## 6. 第 1 轮实测结果

- 指定验收命令已通过：`CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3d-daemon-lifecycle-supervisor cargo test -p paseo-daemon -p paseo-cli`，23 项非空测试全部通过（2 个模块内测试 + 21 个集成测试）；CLI 当前仍为占位入口，因此没有 CLI 行为测试。已有占位依赖的 unused dependency 警告保留，未为了消警告删除前置将使用的依赖。
- `node scripts/lifecycle_oracle.mjs --report docs/validation/rp-3d-lifecycle.json` 通过 8 项检查。对拍直接 import 只读 Node v0.18.2 的 PID/log helper，覆盖 Node 识别 Rust 活锁、双方拒绝存活 owner、默认日志参数、JSON 日志字段、正常释放重启、仅本脚本子进程的 SIGKILL 锁恢复，以及前次 boot 的回收判定。
- 脱敏结果见 [rp-3d-lifecycle.json](../validation/rp-3d-lifecycle.json)。不保存动态 home、PID、hostname、bootId 或凭据；临时 home 自动清理，不涉及生产 daemon。
- 所有 Rust 新文件经 rustfmt；`git diff --check` 通过。额外覆盖了 FIFO 路径不阻塞、显式 release 后可立即重新抢锁、同进程组禁止孤儿清理等边界。
- 未测完整服务的性能和内存，不给出性能提升或 RSS 降低数值。预研交付完成，整体仍为 30%，等待前置交付后接入。

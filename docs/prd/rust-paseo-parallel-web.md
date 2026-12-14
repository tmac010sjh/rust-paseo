# rust-paseo 并行开发控制台 PRD

- **版本**：v1.0
- **日期**：2026-12-08
- **状态**：已获用户授权

## 1. 目标
沿用 `rust-atool` 已验证成熟的多子项目并行开发工作流（`pi_parallel_dev.py` + `pi_parallel_swarm.py` + `pi_parallel_web.py` + `paseo_parallel_gc.py`），在 `/home/ubuntu/ws/project/rust-paseo` 建立独立并行开发控制台，并接入阿里云 ONE 统一门户 `https://one.culab.top/app/rust-paseo/`（旧 `.xyz` 域名已弃用）。

## 2. 关键契约
1. **端口与门户**：通过 `~/ws/project/one/bin/one-ctl alloc-port` 分配独立回环端口 `127.0.0.1:8812`，本机经 `one-ctl register ./one-app.json` 注册并同步挂载到阿里云 `https://one.culab.top/app/rust-paseo/`，保留 `ONE_PROXY_SECRET_FILE` 网关鉴权、`--allowed-origin https://one.culab.top` 与相对路径资源/API 规范。
2. **默认暂停保护 4 核主机**：systemd 服务 `rust-paseo-control.service` 启动参数固定带 `--no-auto-start`（默认 `global_paused=true`），避免在 `rust-atool` 仍在高并发运行时立刻抢占 4 核 CPU；待用户手动点击「全部继续」或按需单独启动任务后才开始跑。
3. **模型选择与并发配额**：直连 Pi 使用 `pi / a-xc / gpt-6.3-astra / max`，`lock_model: false`（见 §16）；默认 `max_concurrency: 4`、`swarm_max_concurrent_tasks: 1`、`paseo_run_timeout_sec: 120`、`paseo_max_concurrent_spawns: 2`，适配 4 核主机并保护现有 Paseo。
4. **私有配置与状态隔离**：私有任务配置存放于 `/home/ubuntu/.config/rust-paseo/tasks.json`（权限 `0600`），运行日志与 worktree 存放于 `/home/ubuntu/ws/project/rust-paseo/target/experiments/pi-parallel-dev/live`，与 `rust-atool` 完全隔离。
5. **只读对接宿主级 CPU 巡检**：`/api/status` 透出 `/home/ubuntu/.local/state/host-cpu-guardian/status.json` 只读快照。

## 3. 验收标准
- `rust-paseo-control.service` 处于 `active (running)`，监听 `127.0.0.1:8812`，启动后 `global_paused=true`（0 个任务擅自开跑）。
- `~/ws/project/one/bin/one-ctl verify rust-paseo` 通过。
- 未携带 `X-One-Proxy-Secret` 访问 `/api/status` 返回 `401`；携带合法网关密钥访问 `/api/status` 返回 `200` 且包含全部 `rust-paseo` 任务与 `provider=a-xc`、`lock_model=false`、`global_paused=true`。

## 4. 补齐常驻自主巡检调度 AI 与阻塞根治（2026-12-08 用户授权）
1. **背景**：`rust-paseo` 初始 15 项任务未配置 `ops-dispatch-guardian`，且 `merge-integration-main` 在首轮无更多 `done` 分支时误入 `paused/blocked` 后未被新完成分支自动唤醒、`rp-1d-git-worktree-service` 在共享 4 核高负载下卡在严格冷 P99 复测，导致下游 7 项任务全部停滞于 `waiting_deps`（0 并发）。
2. **改造内容**：
   - 在 `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/.config/rust-paseo/tasks.json`（权限 `0600`、`lock_model: true` 保持）新增第 16 项常驻任务 `ops-dispatch-guardian`（`periodic_interval_sec: 900`、`ops_patrol: true`、`ops_target_concurrency: 3`、`ops_max_spawn_per_patrol: 2`、`ops_max_active_pool: 6`、`worktree: false`、`swarm_enabled: false`），并补充顶层 `dep_merge_refs: ["main", "pi-dev/merge-integration-main"]` 供上游合入推进自动解阻；
   - `scripts/run_parallel_web.py` 在 `RUST_PASEO_SUITES` 的 `verify-cutover` 套件新增独立柱子 `自主巡检与并发调度`（`ops-dispatch-guardian`），实现 16/16 归组；
   - 继承共用监督器 `rust-atool/scripts/pi_parallel_dev.py` 的 §31 加固：`merge-integration-main` 不再因无待合入分支而假阻塞，且新完成上游分支将自动唤醒合入。

## 5. `CARGO_TARGET_DIR` 全量迁离 `/dev/shm` 至磁盘隔离目录（2026-12-09 用户授权）
1. **背景**：`rust-paseo` 15 项子任务将 `CARGO_TARGET_DIR` 指向 12G 共享 tmpfs `/dev/shm/rust-paseo-wt-<id>`，单个 `merge-integration-main`（6.7G）叠加 `rp-3a`（3.2G）与休眠态 `rp-3b/3c/3d/4a`（1.5G）即占满 100% `/dev/shm`，连带阻塞同机 `rust-atool` 任务。
2. **改造内容**：
   - 将 `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/.config/rust-paseo/tasks.json`（权限 `0600`、`lock_model: true`）中的 `global_instructions` 与全部任务 `verify_cmd` 统一由 `/dev/shm/rust-paseo-wt-<id>` 迁移至磁盘隔离目录 `/home/ubuntu/ws/project/rust-paseo/target/wt-<id>`，明确禁止再写入 `/dev/shm`；
   - 联动 `rust-atool` PRD §31.7：允许宿主机全盘磁盘巡逻员在 `/dev/shm >= 80%` 时安全回收 `waiting_deps`/`done` 且无进程占用的历史 `/dev/shm/rust-paseo-wt-*` 缓存。

## 6. 新增 Antigravity（`agy`）Provider 适配任务（2026-12-09 用户授权）
1. **背景**：用户要求 `rust-paseo` 的 `paseo-providers` 除 `pi`/`claude`/`codex` 外一并适配 Google Antigravity CLI（`agy`，本机路径 `/home/ubuntu/.local/bin/agy`）；同时当前仅 `rp-3a-daemon-ws-core` 在开发，其余 6 个下游任务均依赖 `rp-3a` 且预研已达上限，新任务 `rp-2c-provider-antigravity` 仅依赖已 `done` 合入主干的 `rp-1a`/`rp-1c`/`rp-2a`/`rp-2b`，与 `rp-3a` 零文件冲突，可立即并行开发。
2. **改造内容**：
   - 在 `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/.config/rust-paseo/tasks.json`（权限 `0600`、`lock_model: true`）新增第 17 项任务 `rp-2c-provider-antigravity`（Wave 2，基于 `pi-dev/merge-integration-main` 预建分支，`CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-2c-provider-antigravity`）：在 `crates/paseo-providers` 中实现 `ProviderKind::Antigravity`（兼容 `"antigravity"` / `"agy"`）、`AntigravityCodec`（支持 `agy --print --input-format stream-json --output-format stream-json` 双向 NDJSON 流式会话、`--model`、`--effort`、`--mode`、`--dangerously-skip-permissions`、`--conversation`/`--resume` 续会话、`--add-dir`、模型列表与 Singleflight 目录探测，并同步注册进 `ProviderRegistry` 与 `fake_agy` 全流程集成测试）；
   - 在 `scripts/run_parallel_web.py` 的 Wave 2 `providers` 套件新增独立柱子 `Antigravity Provider`（`rp-2c-provider-antigravity`），实现 17/17 归组；
   - 同步更新 `docs/prd/rust-paseo-core.md` 与 `AGENTS.md` 台账，保持 `lock_model: true` 与 ONE 门户安全契约不变。

## 7. 共用多主理人来回 Battle 蜂群引擎 v2 与取消次数上限（2026-12-09 用户授权）
1. **共用引擎升级**：`rust-paseo` 直接复用 `rust-atool/scripts/pi_parallel_swarm.py` 与 `pi_parallel_web.py` 的 §32 多主理人来回 Battle 蜂群架构（1 人只扛 1 案 → 交叉点名炮轰 + 红队拷问 → 原主理人亲自反驳与升级定稿 → 主席按战果裁定上场分支 PK → 看板分回合展示）。
2. **取消蜂群次数上限与性能专项强化**：
   - 将 `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/.config/rust-paseo/tasks.json`（`0600`、`lock_model: true`）顶层 `swarm_max_cycles` 从 `3` 改为 `0`（不限次数，解除 `rp-3a-daemon-ws-core` 等高难任务达 3/3 上限无法再自动拉起蜂群的限制，遇瓶颈过冷却期随时自动触发）；
   - 为 50 并发压测与极限调优任务 `rp-4b-high-concurrency-bench` 开启 `swarm_perf_mode: true`、`swarm_always: true`、`swarm_max_cycles: 0`，确保进入性能调优阶段即直通多维算法/无锁/零拷贝 Battle 蜂群。

## 8. 切换直连 `pi` 后端与全机全力冲刺模式（2026-12-10 用户授权）
1. **背景**：生产 Node Paseo 在高并发场景下出现 `paseo run --no-wait` 120s 超时与 spawn 阻塞，已成为并行工厂核心瓶颈；用户指示暂停 `rust-atool` 与 `rdk-foundry`，集中全机算力与 XC 10 并发全力猛攻 `rust-paseo`。
2. **改造内容**：
   - 将 `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/.config/rust-paseo/tasks.json`（`0600`、`lock_model: true` 保持）的 `backend` 由 `"paseo"` 切换为直连 `"pi"`（秒级启动，彻底解耦 Node Paseo 守护进程瓶颈）；
   - 独占冲刺期将 `max_parallel` 提升至 `8`、`swarm_max_concurrent_tasks` 提升至 `2`，并将 `ops-dispatch-guardian` 的 `ops_target_concurrency` 调整为 `6`、`ops_max_active_pool` 调整为 `10`、`periodic_interval_sec` 缩短为 `300`，在 4 核 23 GiB 零 Swap 安全边界内尽快收口 `rp-3a-daemon-ws-core`（93% → 100%）并解锁 Wave 3–4 全链路。
   - 同步对齐 `rust-atool` 最新蜂群引擎配置：`swarm_strategy: "auto"`（自动切换 Battle / Search 策略）、`swarm_reuse_target_cache: true`（跨蜂群工人复用 Cargo 编译缓存）、`swarm_max_workers: 5`、`swarm_max_concurrent_tasks: 3`、`swarm_worker_timeout_sec: 1200`。

## 9. 关键路径解阻：轮次超时、rp-3a 验收补录与下游预研提额（2026-12-10 用户授权）
1. **阻塞诊断（11:45 实测）**：
   - `rp-3b-daemon-relay-bridge` / `rp-3c-rust-cli` 已进入正式开发并持续提交真实代码（如 3c `15613c7`、`496cc1f`），但直连 `pi` 为 `--no-session` 冷启动，每轮需重新摸底，连续 4 轮均撞 `round_timeout_sec=1800` 被杀，未输出 `PROGRESS_JSON`/handoff，看板进度长期停在 55%；
   - `rp-3a-daemon-ws-core` 于 09:07 被标记 `done` 但 `last_verify_status` 为“未运行”，`integration_gate.py` 以 “independent supervisor verification has not passed” 拒绝认可，合入主干静默待命；
   - `rp-3d` / `rp-4a` / `rp-4b` 已达预研上限进入 `waiting_deps`，活跃槽位仅 3 个（3b、3c、巡检），`max_parallel=8` 大量空闲。
2. **改造内容**：
   - `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/.config/rust-paseo/tasks.json` 顶层 `round_timeout_sec` 由 `1800` 提升至 `3600`；`global_instructions` 第 5 条追加“每完成一个可编译阶段或至少每 20 分钟即 commit 并刷新 handoff JSON”，确保即使被超时截断，监督器也能从本轮新鲜 handoff 记账；
   - 由运维按原 `verify_cmd`（`cargo test -p paseo-daemon`，磁盘隔离 `target/wt-rp-3a-daemon-ws-core`，固定 SHA `6830aa2`）独立复跑验收，通过后在服务停机窗口补录 `last_verify_status=✅ 通过（时间）`，解锁合入门禁；
   - 前置 `rp-3a` 已真实完成，下游可直接对接真实 Daemon 深化开发：`pre_research_cap_pct` 调整为 `rp-3d` `50→80`、`rp-4a` `30→75`、`rp-4b` `30→70`，重启后自动唤醒继续预研（仍不得在前置未完成时 `done`）。
3. **验收**：服务 `--resume` 重启后 3b/3c/3d/4a/4b 与巡检、合入共同活跃；`integration_gate.py plan` 中 `rp-3a` 进入 `already_integrated`；3b/3c 后续轮次产出有效进度记账而非连续 `timeout_continue`。

## 10. 公共鉴权子任务同步与 `rp-3b` / 主干合入门禁解阻（2026-12-10）
1. **阻塞诊断（15:00 实测）**：
   - `rp-3b-daemon-relay-bridge`（97%）因官方无凭据配对被公共 `authenticate_hello` 仅支持 `localCredential` 的策略阻断而自动暂停，且其 worktree 遗留 11 个纯格式化脏文件（`checkout_subscriptions.rs` + `vendor/vt100`）并落后 `pi-dev/merge-integration-main`（其中 `e053d8d` 已修复 `vendor/vt100` 与 workspace metadata Clippy lint）；
   - `ops-dispatch-guardian` 第 190 轮已动态派生 `rp-3e-auth-admission-compat` 实现公共鉴权准入策略模块，但动态任务仅写入运行态 `/home/ubuntu/.config/rust-paseo/tasks.json` 与 `status.json`，未同步回版本化配置 `scripts/pi_parallel_rust_paseo.json`，导致 `merge-integration-main` 的 `scripts/integration_gate.py plan` 退出 1（`state contains projects absent from config: rp-3e-auth-admission-compat`），即将卡死主干合入与 `rp-3b` 解阻闭环。
2. **改造内容**：
   - 将运行态已生效的 `rp-3e-auth-admission-compat` 与已提额的 `pre_research_cap_pct` 同步回 `scripts/pi_parallel_rust_paseo.json`，保持与 `/home/ubuntu/.config/rust-paseo/tasks.json`（`0600`、`lock_model: true`）一致；
   - 在 `/home/ubuntu/ws/project/agent-swarm/presets/rust-paseo.ui.json` 的 Wave 3 套件补齐 `公共鉴权兼容`（`rp-3e-auth-admission-compat`），实现 18/18 归组；
   - 清理 `rp-3b-daemon-relay-bridge` worktree 的 11 个无关格式化脏文件并合入最新 `pi-dev/merge-integration-main`，预先消除 `vendor/vt100` / workspace metadata Clippy 阻断，待 `rp-3e-auth-admission-compat` 独立验收合入后立即恢复 `rp-3b` 完成公共 `authenticate_hello` 接线与官方配对验收。
3. **验收**：`integration_gate.py plan --config scripts/pi_parallel_rust_paseo.json --state target/experiments/pi-parallel-dev/live/status.json` 退出码 0；`rp-3b` worktree 干净且与最新集成主干对齐。
4. **全盘磁盘巡逻解耦联动**：因单项目停机导致旧 `disk-space-guardian` 停摆，已同步在 `agent-swarm`（`docs/prd/agent-swarm-core.md` §4）上线独立宿主机守护进程 `host-disk-guardian.service`，跨项目自动回收已 `done` 任务编译缓存、非活跃 `swarm-target` 与过期 `/tmp`、`/dev/shm` 缓存。

## 11. `rp-4b` 关闭强制蜂群、保护正式压测窗口（2026-12-11，用户指示"往前推进"）
1. **阻塞诊断（02:50 实测）**：
   - `rp-4b-high-concurrency-bench`（93%）首个正式 300 秒窗口 Rust 已全面达标（15000 次长连接 + 6000 次 CLI 零错误，各命令 P99 最高 10.42ms，空闲 RSS 20.54MiB），剩余工作仅为完成三对串行正式对照并记账；
   - 但 §7 的 `swarm_always: true` + `swarm_cooldown_rounds: 1` 使其**每轮结束必进约 1 小时 Battle 蜂群**：圆桌 #3、#4 共耗时约 2 小时、均 `hybrid_plan` 零合入；第 13 轮已在独立会话启动 `--backend compare --rounds 3` 正式对照（约 35 分钟），而第 13 轮将于 02:59:36 撞 3600s 轮次上限，随即触发圆桌 #5，其 4–5 路工人 `cargo` 编译将与正式压测同时抢占 4 核，污染 Node/Rust 正式数据（违背 `no_compilation_during_formal`）。
2. **改造内容**：
   - `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/.config/rust-paseo/tasks.json`（`0600`、`lock_model: true` 保持）中 `rp-4b` 改为 `swarm_always: false`、`swarm_cooldown_rounds: 4`；保留 `swarm_enabled`/`swarm_perf_mode`，停滞（≥2 轮）或连续异常（≥3 次）时仍自动拉起蜂群；
   - 重启前用 systemd `StartTransientUnit` 将正式压测进程树（`target/bench-round13/run_formal.py` 会话）迁入独立 scope `rp4b-formal-bench.scope`，避免控制台重启（`KillMode=control-group`）杀掉正式对照；
   - 重启后按 `--no-auto-start` 契约处于 `global_paused=true`，需在控制台点击「全部继续」恢复。
3. **验收**：重启后正式对照进程仍存活并写出 `formal.json`/`formal.exit`；`rp-4b` 恢复后不再先进蜂群，直接进入第 14 轮分析正式对照并按 `verify_cmd` 收口。

## 12. 跟随最新 `@getpaseo/*` v0.21.0 基线、同步动态任务并补齐最新版兼容任务（2026-12-11 用户指示“直接 follow 最新版本”）
1. **阻塞诊断（06:19 实测）**：
   - `rp-4c-cutover-readiness-pack`（96%）在官方在线页面 `https://app.paseo.sh` 验收中命中版本阻塞：线上 `app.paseo.sh` 与 npm `@getpaseo/*` `latest` 均已升级到 **v0.21.0**，要求 `paseo.bearer` WebSocket 子协议回选、`projectAdd` 与 `stableProjectIdentity`，而项目此前基线仍锁定本机生产安装的 v0.18.2；
   - 同时巡检动态派生的 `rp-3f-pr-worktree-checkout`（已 `done`）与 `rp-3g-hosted-client-compat`（正在收尾）尚未同步回版本化 `scripts/pi_parallel_rust_paseo.json` 与 `agent-swarm/presets/rust-paseo.ui.json`，若不及时同步将再次触发 `integration_gate.py plan` 校验失败；
   - 进一步全量比对 `@getpaseo/*` v0.18.2 与 v0.21.0 发现：除 `rp-3g` 已修复的 3 项官方页面入口门槛外，v0.21.0 还包含 `@getpaseo/relay` `binaryCiphertext` 全量二进制密文帧变更以及 19 个新增协议消息类型与配套核心能力标志（0 项移除，`WS_PROTOCOL_VERSION = 1`）。
2. **改造内容**：
   - **隔离只读最新版对照副本**：在 `/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/paseo-0.21.0` 安装 `@getpaseo/cli@0.21.0` 并建立软链 `target/upstream-ref/latest`，完整提供 `@getpaseo/{cli,client,protocol,relay,server}` v0.21.0 只读对照，**零触碰**宿主机生产 Node Paseo（v0.18.2）与 `~/.paseo/`；
   - **同步版本化任务清单与看板归组**：将 `rp-3f-pr-worktree-checkout` 与 `rp-3g-hosted-client-compat` 同步至 `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/ws/project/agent-swarm/presets/rust-paseo.ui.json`；
   - **新增 Wave 10 任务 `rp-3h-latest-v021-compat`**（`depends_on: ["rp-3g-hosted-client-compat"]`）：在 `rp-3g` 合入后的 `pi-dev/merge-integration-main` 上，以 `target/upstream-ref/latest`（v0.21.0）为对照基线，补齐 `@getpaseo/relay@0.21.0` `binaryCiphertext` 传输、核心 v0.21.0 协议/RPC/能力标志（严格按实际实现宣告，不碰 Out-of-Scope 插件/语音/浏览器工具）与 v0.21.0 SDK/CLI 跨语言对拍，并通过 `POST /api/subprojects/add` 热注册至运行中的控制台（**不中断**正在收尾的 `rp-3g`）；
   - **更新版本口径**：同步更新 `docs/prd/rust-paseo-core.md` §5.2、`AGENTS.md`、`docs/LEDGER.md` 及 `scripts/pi_parallel_rust_paseo.json` 的 `global_instructions` / `rp-4c` 目标，统一明确跟随最新 `@getpaseo/*` v0.21.0 与 `app.paseo.sh` v0.21.0。
3. **验收**：
   - `target/upstream-ref/latest/node_modules/@getpaseo/{cli,client,protocol,relay,server}/package.json` 版本均为 `0.21.0` 且宿主机生产 v0.18.2 与 `~/.paseo/` 零改动；
   - `rp-3h-latest-v021-compat` 已热注册到运行中的 `rust-paseo-control.service`（不中断 `rp-3g`），版本化 `scripts/pi_parallel_rust_paseo.json`、运行态 `/home/ubuntu/.config/rust-paseo/tasks.json` 与 `agent-swarm/presets/rust-paseo.ui.json` 三方任务 ID 100% 一致（21/21 归组）。

## 13. 根盘告警抢救、`rp-3i` 同步、`rp-4c` 依赖收口与巡检防空转（2026-12-11 用户指示“又阻塞了，解决下”）
1. **阻塞诊断（08:35 实测）**：
   - **`rp-4c-cutover-readiness-pack`（98%）反复显示阻塞并触发 90 秒巡检风暴**：第 8 轮已通过官方 `app.paseo.sh` v0.21.0 direct/Relay 鉴权与 `project-add`，因隔离 Daemon 缺少 Provider catalog RPC（`listProviderModels`）正确置为 `blocked=true`；巡检第 421 轮已动态派生 `rp-3i-provider-catalog-compat`（当前 75% 正在收尾）且 `rp-3h-latest-v021-compat`（当前 55%+）仍在推进，但 `rp-4c` 的 `depends_on` 仅含已完成依赖 `rp-4a`/`rp-4b`，未声明依赖 `rp-3h`/`rp-3i`，导致看板持续挂红 `paused/blocked`；同时 `ops-dispatch-guardian` 每 90 秒被 `_auto_paused_subprojects` 与 `ops_target_concurrency=6`（收口期仅余 2 个开发任务）双重提前唤醒，50 分钟内连续空转 13 轮（#422–#434）；
   - **`integration_gate.py plan` 再次失配**：动态派生的 `rp-3i-provider-catalog-compat` 仅存在于运行态 `/home/ubuntu/.config/rust-paseo/tasks.json`，未同步至版本化 `scripts/pi_parallel_rust_paseo.json` 与 `agent-swarm/presets/rust-paseo.ui.json`，`integration_gate.py plan` 已直接退出 1（`state contains projects absent from config: rp-3i-provider-catalog-compat`），即将卡死 `rp-3i` 合入闭环；
   - **根盘 `/` 迫近 100%（实测 99%，仅剩 2.2 GiB）**：常驻休眠任务 `merge-integration-main` 永不进入 `done`（不被 `host-disk-guardian` 回收），其 `target/wt-merge-integration-main/debug/build/paseo-*` 经 24 轮合入累积 648 个历史哈希目录达 46 GB，即将导致 `rp-3h`/`rp-3i` 编译 `ENOSPC` 崩溃。
2. **改造内容**：
   - **根盘无损瘦身**：确认无进程占用 `wt-merge-integration-main` 后，仅清理 `target/wt-merge-integration-main/debug/build/paseo-*` 中早于 3 小时的历史过期哈希目录（保留全部第三方依赖缓存与 round-24 最新产物，不执行 `cargo clean`），立即释放 40 GB（`/` 回落至 79%、可用 41 GiB）；
   - **三方配置与看板 22/22 同步**：将 `rp-3i-provider-catalog-compat` 同步至版本化 `scripts/pi_parallel_rust_paseo.json` 与 `/home/ubuntu/ws/project/agent-swarm/presets/rust-paseo.ui.json`（Wave 3 新增 `Provider 目录解阻`，22/22 全量归组）；
   - **`rp-4c` 依赖收口为 `waiting_deps`**：在版本化与运行态配置中将 `rp-4c` 的 `depends_on` 补齐为 `["rp-4a-node-client-compat-e2e", "rp-4b-high-concurrency-bench", "rp-3h-latest-v021-compat", "rp-3i-provider-catalog-compat"]`，并在停机窗口将 `rp-4c` 由 `paused/blocked` 平滑转入 `waiting_deps`，待 `rp-3h` 与 `rp-3i` 独立验收并合入 `pi-dev/merge-integration-main` 后自动唤醒执行最终一轮官方页面全生命周期验收；
   - **收口期巡检防空转调优**：将 `ops-dispatch-guardian` 调整为 `ops_target_concurrency: 2`、`periodic_interval_sec: 600`、`ops_wake_min_interval_sec: 300`，消除收口期仅剩 2 个开发任务时的 90 秒空转唤醒风暴（遇真实阻塞或活跃开发跌至 0 仍立即提前唤醒）。
3. **验收**：
   - `df -h /` 可用空间充足（>= 35 GiB）；
   - `integration_gate.py plan --config scripts/pi_parallel_rust_paseo.json --state target/experiments/pi-parallel-dev/live/status.json` 退出码 0；
   - 服务重启并恢复运行后：`rp-3h` 与 `rp-3i` 正常继续开发，`rp-4c` 处于 `waiting_deps`（0 个 `paused/blocked` 阻塞任务），三方任务清单 22/22 一致且 `lock_model: true` 保持。

## 14. 方案 A 外科手术收口：`rp-3h` 裁边交付、`rp-4c` 官方页面全生命周期验收与全盘合入（2026-12-13 用户授权）
1. **背景诊断**：全部 20 项开发任务中 18 项已 `done` 合入，唯独 `rp-3h-latest-v021-compat` 在连续运行 53 轮 / 11 次蜂群（44.5 小时）后陷入 Claude 子 Agent 工具卡细节的范围膨胀与 25 步串行门禁时间税，连带锁死下游 `rp-4c`。用户授权执行方案 A：由主控直接接管收口与终验。
2. **改造与收口动作**：
   - 将 `rust-paseo-control.service` 重启至 `--no-auto-start` 全局暂停态（清停 `rp-3h` 后台进程，释放 4 核 CPU）；
   - 在 `rp-3h` 专属 PRD 补充 §67 明确核心交付范围与 Wave 11 剥离清单（所有未完成长尾保持 `feature=false` 不虚报），跑通全工作区 113 组 871 项测试 + 9 组 2 项 doctest + 严格 Clippy + `cargo fmt --check`，固定提交 `8308467` 并双父合入 `pi-dev/merge-integration-main`（`403b291`）；
   - 将 `403b291` 合入 `rp-4c-cutover-readiness-pack`，重建 release 候选，修复官方 `app.paseo.sh` v0.21.2 实测暴露的终端 `defaultColors`/`palette` 与 `workspaceTerminals`/`terminal-restore-modes`/`terminal-size-ownership` 能力宣告缺口；
   - 跑通 `scripts/cutover_verify.py --dry-run`、56 项 Python 单测、Browser Upgrade Oracle、protected Noise 6/6、`cutover_live.py` 17/17（Rust 启动 24.341 ms、跨进程回滚 77.539 ms）及官方 `https://app.paseo.sh` v0.21.2 direct + protected Relay 双模式 6/6 全生命周期，固定提交 `dc0a147` 并双父合入 `pi-dev/merge-integration-main`（`ff0aa60`）；
   - 同步更新总 PRD、详细台账、控制台 `status.json` 与 `handoff/`，确保全部 20/20 开发任务处于 `done` 且 `integration_gate.py plan` 零待合入/零阻塞（服务继续保持 `--no-auto-start` 全局暂停，不触碰生产 `~/.paseo/` 或 6767 端口）。
3. **验收**：
   - `integration_gate.py plan` 退出码 0，`ready: []`、`waiting: []`、`unverified_in_head: []`；
   - `pi-dev/merge-integration-main` 处于 `ff0aa60`，覆盖全部 20 项已完成且独立验证的开发分支；
   - `rust-paseo-control.service` 处于 `active (running)` 且 `global_paused=true`。

## 15. 控制台 Token 采集与北京时间（2026-12-13）

- §14 记录收口时的快照。后续运行态新增 3J、3K、3L，现场为 25 项且模型锁定与 §2 的初始配置有差异。本次只核对运行状态和修复看板，保留现有任务、模型、并发、启动策略与 ONE 接入。
- 直连 `pi --no-session` 的用量只出现在 `live/raw/<任务>/round-*.jsonl`。旧看板只采集保存的 Pi 会话，导致任务运行期间显示「待机对齐」。由共享 `agent-swarm` 引擎补采实际完成的助手响应。任务运行数与用量分开显示，暂无新用量时明确提示，保留已有会话累计。
- 控制台更新时间、最近一次用量、进展流水、验收和巡检时间按北京时间（`Asia/Shanghai`）显示。保留原始日志与 API 时间格式，今日用量以北京时间零点为界。
- 使用隔离数据和 Playwright 验证计数、等待状态、时区跨日与日志筛选。部署不得中断正在执行的任务或自行启动新轮次。
- 当前控制台与任务同进程，未提供热加载。过渡发布仅为该次运行使用 `rust-paseo-telemetry.service`（`127.0.0.1:8814`），在现有 ONE 子路径精确匹配首页、`api/status`、`api/tokens` 的只读请求，沿用网关鉴权。调度状态读自原服务，补采缓存隔离，所有操作继续交给 8812。原控制服务停止时撤下临时路由，下次启动由原服务直接加载新版。

## 16. 工作区自动验收分段计时（2026-12-14）

- 2026-12-14 用户确认直连 Pi 提供方为 `a-xc`。控制服务重启后从私有配置读到旧值 `xc`，导致任务启动失败。运行态、私有配置和版本化清单均使用 `a-xc/gpt-6.3-astra`。本机 Pi 模型列表中已无模板旧值 `gpt-6.1-sol`，模板跟随当前实际可用模型。共享引擎的 `lock_model: true` 会把显式配置覆盖为 `xc/gpt-6.1-sol`，已用引擎 `load_config` 复现。模板沿用私有配置的 `lock_model: false`，保留 `max` 思考强度和并发设置。用 `model_selection` 核对每个任务，不改共享引擎。

- `rp-3l` 第 19 轮本地编译用时 18 分 27 秒，测试约 8 分钟。监督器旧命令共用 600 秒基础预算，超过预算后仅在近期有输出时有限续时，实际曾在编译期间超时。SDK 专项、严格 Clippy、fmt 属于交付检查，继续独立执行。
- `rp-3l-workspace-script-tunnels` 和 `merge-integration-main` 的监督器验收先运行 `cargo test --locked --workspace -j 1 --no-run`（上限 2400 秒），成功后立即在同一工作树、临时 HOME、任务专属磁盘 target 和串行参数下执行完整 `cargo test`（单独 600 秒，含 Cargo 新鲜度检查和文档测试）。保持 `CARGO_INCREMENTAL=0` 和 `RUST_TEST_THREADS=1`。两任务的外层基础预算为 3120 秒，预留退出和清理时间。分段超时由脚本强制执行，并终止本段 Cargo 进程组。其他任务及全局时限不变。
- 每段记录耗时和退出码。编译失败禁止启动测试，测试失败或任一阶段超时均不得放行。复用当前控制目录的脚本，不修改待验收提交、集成门禁或共享监督器。用隔离用例核对分段、缓存复用、失败传播和超时，再核对运行配置和真实 Cargo 结果。
- `main` 清单缺少运行态的 `rp-3l` 条目，本次仅补入该任务并同步两项验收配置。保留运行中任务、既有验收状态和 `--no-auto-start` 启动策略。
- 第 60 轮文档测试失败前，主机巡检在 `verifying` 期间清理了本任务 12 个构建目录，其中包含 `getrandom` 和 `rand_core` 的库文件。监督器仅保存命令尾部，无法确认失败原因。分段脚本在预编译至测试结束期间保持任务 target 目录的只读文件描述符，供现有巡检按活跃引用保留缓存。退出或取消后释放引用，不更改主机清理策略。
- 第 34 轮在开发会话本地编译时触发了另一个独立限制，Pi 连续 480 秒没有新事件。保留全局空闲检测，给以上两项任务补充本地长命令的执行说明，要求复用在跑的构建、分段检查日志并核对退出码。监督器的独立验收仍以前台命令的退出码判定。

## 17. 新增无头浏览器真实模型全场景实测任务 `rp-4d-live-browser-e2e`（2026-12-14 用户授权）

- **背景与授权**：24/24 代码开发任务已全部合入 `main`（`86309bf`），此前全部自动化测试与官方页面验收均基于离线 mock Provider，尚未实测真实 `pi` 与 `antigravity`（`agy`）CLI 的端到端流式会话。用户明确授权新增并行任务 `rp-4d-live-browser-e2e`，在完全隔离的临时 `--home` 与随机端口上使用 Playwright 无头浏览器连接真实 `https://app.paseo.sh` 进行真实模型实测。
- **真实模型与额度红线**：
  - `pi`（额度充足）：使用 `/home/ubuntu/.local/bin/pi`、`a-xc` / `gpt-6.3-astra`，覆盖直连 + 隔离 Relay、侧边栏已有会话加载（`rp-3j`）、Provider 目录加载（`rp-3i`）、`frameCodecs` 协商（`rp-3k`）、真实多轮流式对话与只读工具调用、>16 KiB 初始 Prompt 提交、页面刷新历史回放、PTY 终端交互、打断与归档；
  - `antigravity`（`agy`，额度紧张，严格限量）：使用 `/home/ubuntu/.local/bin/agy`、模型 `gemini-4-hydrogen-low`、`--effort low`，**全任务累计真实 `agy` 对话硬上限为 3 次短请求**，禁止在重试循环、蜂群或 `verify_cmd` 中重复触发真实 `agy` 请求；
  - 任务配置 `swarm_enabled: false`、`max_rounds: 8`，`verify_cmd` 仅执行离线报告校验（`scripts/verify_rp_4d_evidence.py`）与隔离 Cargo 测试，零真实模型消耗；
  - 运行期间保持 `ops-dispatch-guardian` 手动暂停，防止无待办时 60 秒周期空转唤醒。
- **看板与配置同步**：同步新增至版本化 `scripts/pi_parallel_rust_paseo.json`、私有 `/home/ubuntu/.config/rust-paseo/tasks.json`（`0600`）及 `/home/ubuntu/ws/project/agent-swarm/presets/rust-paseo.ui.json`（27/27 全量归组）。

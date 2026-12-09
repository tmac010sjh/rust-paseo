# rust-paseo 并行开发控制台 PRD

- **版本**：v1.0
- **日期**：2026-12-08
- **状态**：已获用户授权

## 1. 目标
沿用 `rust-atool` 已验证成熟的多子项目并行开发工作流（`pi_parallel_dev.py` + `pi_parallel_swarm.py` + `pi_parallel_web.py` + `paseo_parallel_gc.py`），在 `/home/ubuntu/ws/project/rust-paseo` 建立独立并行开发控制台，并接入阿里云 ONE 统一门户 `https://one.culab.top/app/rust-paseo/`（旧 `.xyz` 域名已弃用）。

## 2. 关键契约
1. **端口与门户**：通过 `~/ws/project/one/bin/one-ctl alloc-port` 分配独立回环端口 `127.0.0.1:8812`，本机经 `one-ctl register ./one-app.json` 注册并同步挂载到阿里云 `https://one.culab.top/app/rust-paseo/`，保留 `ONE_PROXY_SECRET_FILE` 网关鉴权、`--allowed-origin https://one.culab.top` 与相对路径资源/API 规范。
2. **默认暂停保护 4 核主机**：systemd 服务 `rust-paseo-control.service` 启动参数固定带 `--no-auto-start`（默认 `global_paused=true`），避免在 `rust-atool` 仍在高并发运行时立刻抢占 4 核 CPU；待用户手动点击「全部继续」或按需单独启动任务后才开始跑。
3. **模型固定与并发配额**：`lock_model: true`，固定 `pi / xc / gpt-6.1-sol / max`；默认 `max_concurrency: 4`、`swarm_max_concurrent_tasks: 1`、`paseo_run_timeout_sec: 120`、`paseo_max_concurrent_spawns: 2`，适配 4 核主机并保护现有 Paseo。
4. **私有配置与状态隔离**：私有任务配置存放于 `/home/ubuntu/.config/rust-paseo/tasks.json`（权限 `0600`），运行日志与 worktree 存放于 `/home/ubuntu/ws/project/rust-paseo/target/experiments/pi-parallel-dev/live`，与 `rust-atool` 完全隔离。
5. **只读对接宿主级 CPU 巡检**：`/api/status` 透出 `/home/ubuntu/.local/state/host-cpu-guardian/status.json` 只读快照。

## 3. 验收标准
- `rust-paseo-control.service` 处于 `active (running)`，监听 `127.0.0.1:8812`，启动后 `global_paused=true`（0 个任务擅自开跑）。
- `~/ws/project/one/bin/one-ctl verify rust-paseo` 通过。
- 未携带 `X-One-Proxy-Secret` 访问 `/api/status` 返回 `401`；携带合法网关密钥访问 `/api/status` 返回 `200` 且包含全部 `rust-paseo` 任务与 `lock_model=true`、`global_paused=true`。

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

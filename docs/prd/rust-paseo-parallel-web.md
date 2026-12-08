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

# rust-paseo Rule

`rust-paseo` is a pure-Rust, high-concurrency, wire-compatible reimplementation of the Paseo daemon, Noise E2EE relay transport, and CLI (`@getpaseo/*` v0.18.2 core profile). It targets official `app.paseo.sh` client compatibility, native multi-threaded Tokio concurrency without Node event-loop stalls, and drop-in replacement for local parallel AI coding workflows.

## PRD 回溯规则与文件路径台账

### PRD 回溯规则

- 需求变更前先更新对应 PRD，再修改实现。
- 新增独立范围时创建或指定对应 PRD，并同步更新文件路径台账。
- 发现实现与 PRD 冲突时，先在 PRD 中记录差异和待确认事项，不得无说明地只修改一方。
- 交付说明、变更说明和验证结果应引用受影响的 PRD。

### 文件路径台账

| 范围 | PRD | 相关路径 | 备注 |
| --- | --- | --- | --- |
| 纯 Rust Paseo 核心兼容版（Daemon / Noise E2EE Relay / Protocol / Storage / Providers / PTY / Git / CLI） | `docs/prd/rust-paseo-core.md` | `AGENTS.md`、`docs/prd/rust-paseo-core.md`、`docs/ROADMAP.md`、`Cargo.toml`、`crates/paseo-{protocol,relay,storage,git,pty,providers,daemon,cli}/` | 以本机 `@getpaseo/*` v0.18.2 为协议对照基线，覆盖官方 `app.paseo.sh` 客户端、自建中继 E2EE、核心 CLI、`pi`/`claude`/`codex` Provider、Workspace/Worktree/Git 与 PTY；砍掉语音/听写/浏览器自动化/插件市场/冷门 Provider。 |
| `rust-paseo` 多子项目并行开发控制台与 ONE 门户接入 | `docs/prd/rust-paseo-parallel-web.md` | `one-app.json`、`scripts/pi_parallel_rust_paseo.json`、`scripts/run_parallel_web.py`、`/home/ubuntu/.config/rust-paseo/tasks.json`（私有 `0600`）、`/etc/systemd/system/rust-paseo-control.service` | 复用 `rust-atool` 成熟并行开发引擎（含蜂群圆桌、周期巡检与防环熔断），独立监听 `127.0.0.1:8812`，本机与阿里云 ONE 统一门户入口 `https://one.culab.top/app/rust-paseo/`（旧 `.xyz` 域名已弃用），启动默认 `--no-auto-start`（暂停待手动启动，避免与 `rust-atool` 争抢 4 核 CPU），模型锁定 `pi / xc / gpt-6.1-sol / max`。 |

## ONE 统一门户约束

- 并行开发控制台（`127.0.0.1:8812`）接入统一门户（slug: `rust-paseo`，正式入口为阿里云 `https://one.culab.top/app/rust-paseo/`，清单见 `one-app.json`）。
- 必须保留 `ONE_PROXY_SECRET_FILE`（`X-One-Proxy-Secret`）网关鉴权、`--allowed-origin https://one.culab.top`、相对路径资源/API 调用、`SAMEORIGIN`（网关请求）及子路径跳过根 Service Worker；详细规范见 `~/ws/project/one/AGENTS.md` 与 `~/.agents/skills/one-portal/SKILL.md`。

## 并行开发模型与安全红线

- 本项目所有并行开发子任务默认启用 `lock_model: true`，固定执行客户端为 Paseo `pi`（provider `xc`、模型 `gpt-6.1-sol`、thinking `max`）。
- 任何测试与基准均须在独立临时 `--home` 目录与临时端口运行，**严禁**在未获用户明确割接授权前修改或覆盖生产 `~/.paseo/` 数据，也不得中断宿主机运行中的 Node `Paseo Daemon`（`127.0.0.1:6767`）。
- 本机 `@getpaseo/*` 安装目录（`/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/`）仅作只读协议/行为对照参考，严禁修改。

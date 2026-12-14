# rust-paseo Rule

`rust-paseo` is a pure-Rust, high-concurrency, wire-compatible reimplementation of the Paseo daemon, Noise E2EE relay transport, and CLI (tracking latest `@getpaseo/*` core profile, currently **v0.21.0**, while preserving backward compatibility with host v0.18.2). It targets official `app.paseo.sh` client compatibility, native multi-threaded Tokio concurrency without Node event-loop stalls, and drop-in replacement for local parallel AI coding workflows.

## PRD 回溯规则与文件路径台账

### PRD 回溯规则

- 需求变更前先更新对应 PRD，再修改实现。
- 新增独立范围时创建或指定对应 PRD，并同步更新文件路径台账。
- 发现实现与 PRD 冲突时，先在 PRD 中记录差异和待确认事项，不得无说明地只修改一方。
- 交付说明、变更说明和验证结果应引用受影响的 PRD。
- **分层台账按需阅读机制**：本文件仅维护精简核心索引与有效红线；各 Wave 模块明细与控制面历史演进统一归档于 [docs/LEDGER.md](docs/LEDGER.md)，日常会话按需定向查阅、不整篇重复堆积到 `AGENTS.md`。

### 文件路径台账（核心索引）

| 范围 | PRD | 相关路径 | 备注 |
| --- | --- | --- | --- |
| 本机自动发布 | `docs/prd/rust-paseo-release.md` | `scripts/release/`、`scripts/tests/test_main_release.py`、`README.md` | Oracle 本机按 GitHub `main` 第一父链发布 Linux ARM64/AMD64，不动生产。 |
| 详细模块与演进台账（按需阅读） | — | `docs/LEDGER.md` | 收录 Wave 1–4、Wave 10 补齐任务与控制面 §1–§13 演进台账，按需检索。 |
| 纯 Rust Paseo 核心兼容版 | `docs/prd/rust-paseo-core.md` | `docs/ROADMAP.md`、`Cargo.toml`、`crates/paseo-{protocol,relay,storage,git,pty,providers,daemon,cli}/` | 跟随最新 `@getpaseo/*` 核心协议（当前 **v0.21.0**，独立只读对照副本 `target/upstream-ref/latest`）、Noise E2EE 中继、核心 CLI 与 `pi`/`claude`/`codex`/`antigravity`（`agy`）四大 Provider；砍掉语音/浏览器/插件市场/冷门 Provider。 |
| 并行开发控制台、Battle 蜂群 v2 与 ONE 门户接入 | `docs/prd/rust-paseo-parallel-web.md` | `one-app.json`、`scripts/pi_parallel_rust_paseo.json`、`scripts/run_parallel_web.py`、`/home/ubuntu/.config/rust-paseo/tasks.json`（`0600`）、`/etc/systemd/system/rust-paseo-control.service` | 复用 `agent-swarm` 并行与 Battle 蜂群 v2 引擎（`swarm_max_cycles=0` 不限次数、`22/22` 看板归组），监听 `127.0.0.1:8812`，入口 `https://one.culab.top/app/rust-paseo/`，默认 `--no-auto-start`。 |

## ONE 统一门户约束

- 并行开发控制台（`127.0.0.1:8812`）接入统一门户（slug: `rust-paseo`，正式入口 `https://one.culab.top/app/rust-paseo/`，清单见 `one-app.json`）。
- 必须保留 `ONE_PROXY_SECRET_FILE`（`X-One-Proxy-Secret`）网关鉴权、`--allowed-origin https://one.culab.top`、相对路径资源/API 调用、`SAMEORIGIN`（网关请求）及子路径跳过根 Service Worker；详细规范见 `~/ws/project/one/AGENTS.md` 与 `~/.agents/skills/one-portal/SKILL.md`。

## 并行开发、蜂群与安全红线

- **模型选择与蜂群 v2**：直连 `pi` 使用 `a-xc/gpt-6.3-astra/max`。共享引擎的 `lock_model: true` 会覆盖为旧提供方，当前直连配置沿用 `lock_model: false`（并行 PRD §16）。与 `rust-atool` 共用多主理人 4 回合真·来回 Battle 蜂群引擎，取消次数硬上限（`swarm_max_cycles=0`，遇瓶颈过冷却期随时可拉起）。
- **构建缓存落盘禁写 `/dev/shm`**：所有编译与测试一律使用 `CARGO_INCREMENTAL=0` 并将 `CARGO_TARGET_DIR` 指向磁盘隔离目录 `/home/ubuntu/ws/project/rust-paseo/target/wt-<id>`，**严禁写入 `/dev/shm`**，严禁 `cargo clean` 或 `git reset --hard`。
- **生产零触碰与只读对照**：所有测试与压测必须使用独立临时 `--home` 与随机端口，**严禁**在未获用户明确割接授权前修改生产 `~/.paseo/` 或中断运行中的 Node `Paseo Daemon`（`127.0.0.1:6767`）；最新上游只读对照副本位于 `/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/`（当前 v0.21.0），宿主机历史安装 `/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/`（v0.18.2）与 `agy` CLI 仅作只读契约对照，严禁修改或消耗真实外部模型配额。

# rust-paseo 详细台账（按需阅读）

> 本文档为 `rust-paseo` 独立详细路径与演进台账，与精简版 `AGENTS.md` 配套使用。
> **按需阅读规则**：日常会话仅加载精简版 `AGENTS.md`；仅在定位具体 Crate、Wave 1–4 并行子任务、或追溯控制面各节 PRD 变更时，按需定向检索本文件。

---

## 一、核心 Crate 与 Wave 1–4 任务台账

| Wave / 模块 | 任务 ID | 核心路径 | 职责与验收摘要 |
| --- | --- | --- | --- |
| W1.1 协议 Schema | `rp-1a-protocol-schema` | `crates/paseo-protocol/` | Hello/Auth 握手、ClientMessage/DaemonMessage 完整信封与 `@getpaseo/protocol` golden fixture 对拍（已 `done` 合入） |
| W1.2 Noise E2EE 中继 | `rp-1b-relay-noise-e2ee` | `crates/paseo-relay/` | Noise 握手/加解密与本机 `@getpaseo/relay` 跨语言字节级互通（已 `done` 合入） |
| W1.3 兼容存储与索引 | `rp-1c-storage-index` | `crates/paseo-storage/` | `~/.paseo/` 兼容原子读写、分片内存索引、timeline 尾部读取与 `creations/` TTL 清理（已 `done` 合入） |
| W1.4 Git/Worktree 引擎 | `rp-1d-git-worktree-service` | `crates/paseo-git/` | 有界并发信号量 + TTL 缓存 + Singleflight 防风暴 Git/Diff/Worktree 服务（已 `done` 合入） |
| W1.5 原生 PTY 终端 | `rp-1e-pty-terminal` | `crates/paseo-pty/` | 纯 Rust PTY 会话、多订阅者环形回放与进程组零僵尸回收（已 `done` 合入） |
| W2.1 Pi Provider | `rp-2a-provider-pi` | `crates/paseo-providers/src/{pi,launch,protocol,session,translate,catalog}.rs` | `pi` JSON/RPC 流式适配、Singleflight 目录刷新与 `fake_pi` 集成对拍（已 `done` 合入） |
| W2.2 Claude/Codex Provider | `rp-2b-provider-claude-codex` | `crates/paseo-providers/src/{claude,codex,contract,registry,runtime}.rs` | Claude `stream-json` 与 Codex 同步 Codec 状态机 + `ProviderRegistry`（已 `done` 合入） |
| W2.3 Antigravity Provider | `rp-2c-provider-antigravity` | `crates/paseo-providers/src/antigravity.rs`、`crates/paseo-providers/tests/w23_antigravity.rs` | 本机 `agy` CLI 双向 `stream-json`、`--effort`/`--mode`/`--conversation`、`agy models` 探测与 `fake_agy` 集成测试（已 `done` 合入） |
| W3.1 Daemon WS 核心 | `rp-3a-daemon-ws-core` | `crates/paseo-daemon/` | 多线程 Tokio TCP WS + Unix Socket、分片 AgentManager、订阅扇出广播与 Diff 订阅（已 `done` 合入） |
| W3.2 Relay 中继桥接 | `rp-3b-daemon-relay-bridge` | `crates/paseo-daemon/` | TLS 出站中继 + Noise E2EE 远端高优通道与 loopback mock relay 测试（已 `done` 合入） |
| W3.3 纯 Rust CLI | `rp-3c-rust-cli` | `crates/paseo-cli/` | 单二进制高速 `rust-paseo` CLI，严格兼容原版 `--json`/`--format` 输出（已 `done` 合入） |
| W3.4 Daemon 托管恢复 | `rp-3d-daemon-lifecycle-supervisor` | `crates/paseo-daemon/`、`crates/paseo-cli/` | PID 锁、10MiB JSON 日志轮转、优雅停机、断电孤儿清理与 `creations/` 定时 GC（已 `done` 合入） |
| W4.1 Node 客户端互通 | `rp-4a-node-client-compat-e2e` | `tests/e2e_node_compat.mjs` | 真实 `@getpaseo/client` + Node CLI 双向互通自动化验收（已 `done` 合入） |
| W4.2 50 并发压测调优 | `rp-4b-high-concurrency-bench` | `scripts/bench_high_concurrency.py` | 50 并发压测与极限调优（P99 < 50ms、RSS < 35MiB、CLI < 15ms；已 `done` 合入） |
| W4.3 灰度割接预案 | `rp-4c-cutover-readiness-pack` | `scripts/cutover_verify.py`、`docs/CUTOVER.md`、`tests/cutover_official_page.mjs` | 脱敏只读快照演练、跨进程 77.5ms 回滚验证、官方 `app.paseo.sh` v0.21.2 direct + protected Relay 6/6 全生命周期验收与终端兼容修复（已 `done` 合入 `ff0aa60`） |
| W10 公共鉴权兼容 | `rp-3e-auth-admission-compat` | `crates/paseo-daemon/src/auth_admission.rs` | 公共鉴权准入策略与 Node 配对兼容模块（已 `done` 合入） |
| W10 PR 检出后端 | `rp-3f-pr-worktree-checkout` | `crates/paseo-daemon/src/persistent_directory.rs`、`crates/paseo-git/` | `workspace.create.request` 有界 PR fetch/checkout 后端（已 `done` 合入） |
| W10 托管客户端兼容 | `rp-3g-hosted-client-compat` | `crates/paseo-daemon/`、`tests/rp-3g-*.mjs` | `paseo.bearer` 子协议回选、`projectAdd` 与 `stableProjectIdentity` 修复及 `app.paseo.sh` v0.21.0 页面验收（已 `done` 合入） |
| W10 最新版 v0.21.0 对齐 | `rp-3h-latest-v021-compat` | `crates/paseo-{protocol,relay,daemon,cli}/`、`target/upstream-ref/latest` | 跟随最新 `@getpaseo/*` v0.21.0 核心收口（§67）：Relay `binaryCiphertext`、v0.21.0 核心协议/RPC/队列/密码/Provider 切换（113 组 871 项测试 + Clippy/fmt 全绿；未开放长尾剥离 Wave 11，已 `done` 合入 `403b291`） |
| W10 Provider 目录解阻 | `rp-3i-provider-catalog-compat` | `crates/paseo-daemon/src/provider_catalog.rs`、`crates/paseo-providers/` | 补齐 `listProviderModels`/`listProviderModes`/available/snapshot 公共目录 RPC 与四 Provider 真实无 prompt 发现（已 `done` 合入） |
| W10 PTY 取消测试修复 | `rp-1f-pty-pid-handoff` | `docs/prd/rp-1f-pty-pid-handoff.md`、`crates/paseo-pty/tests/terminal.rs` | 用有界完整 PID 发布信号修复 `cancelled_create_remains_owned_until_manager_shutdown` 偶发空 PID 竞态（已 `done` 合入 `4c3cc1b`） |
| W11 目录订阅与 1 MiB 输入 | `rp-3j-directory-subscriptions-and-prompt-limit` | `docs/prd/rp-3j-directory-subscriptions-and-prompt-limit.md`、`crates/paseo-daemon/src/directory_subscriptions.rs`、`crates/paseo-storage/src/agents.rs`、`docs/validation/rp-3j/` | 补齐 `fetch_workspaces`/`fetch_agents`/label 目录订阅与释放、初始 Prompt 上限放宽至 1 MiB，`app.paseo.sh` direct/Relay 侧边栏渲染验通（已 `done` 合入 `67e8e6b`） |
| W11 帧编解码协商 | `rp-3k-frame-codecs-negotiation` | `docs/prd/rp-3k-frame-codecs-negotiation.md`、`crates/paseo-protocol/src/frame_transport.rs`、`crates/paseo-daemon/src/transport/framing.rs` | 补齐 v0.21 `frameCodecs`（`deflate-raw` / opcode `0x31`）与 `binaryChunkingV1` 直连/受保护 Relay 协商、分片与回退（已 `done` 合入 `bcddc26`） |
| W11 工作区脚本隧道 | `rp-3l-workspace-script-tunnels` | `docs/prd/rp-3l-workspace-script-tunnels.md`、`crates/paseo-daemon/src/workspace_scripts/`、`crates/paseo-daemon/tests/workspace_script_tunnels.rs` | 补齐 v0.21 `workspace.script.tunnel.open/close` 与授权策略、`workspaceScriptTunnels` 生命周期及离线 SDK 回归（已 `done` 合入 `1b72070`） |
| W4.4 真实模型浏览器实测 | `rp-4d-live-browser-e2e` | `docs/prd/rp-4d-live-browser-e2e.md`、`scripts/live_browser_e2e.mjs`、`scripts/live_fixture.mjs`、`scripts/live_approval.py`、`scripts/tests/{mock_live_agy,test_live_approval}.py`、`scripts/verify_rp_4d_evidence.py`、`docs/validation/rp-4d-live-browser-e2e{.json,/*.webp}` | 官网直连及隔离 Noise Relay 实测 Pi，官网直连 Hydrogen Low 计入 3 次尝试。修复 `crates/paseo-daemon/src/provider_catalog.rs` 及 `crates/paseo-providers/src/antigravity.rs`，离线覆盖 `provider_catalog` 与 `w23_antigravity`。 |

---

## 二、并行开发控制面 PRD 演进台账

| 节次 | 日期 | PRD | 变更摘要 |
| --- | --- | --- | --- |
| §1–§3 | 2026-12-08 | `docs/prd/rust-paseo-parallel-web.md` | 复用 `rust-atool` 并行开发引擎上线独立控制台（`127.0.0.1:8812`）、接入 ONE 门户 `https://one.culab.top/app/rust-paseo/`、`--no-auto-start`、`lock_model: true`。 |
| §4 | 2026-12-08 | `docs/prd/rust-paseo-parallel-web.md` §4 | 补齐常驻自主巡检调度 AI `ops-dispatch-guardian`、配置 `dep_merge_refs` 与 `merge-integration-main` 防假阻塞自动唤醒。 |
| §5 | 2026-12-09 | `docs/prd/rust-paseo-parallel-web.md` §5 | 全部 14+ 任务 `CARGO_TARGET_DIR` 与 `global_instructions` 从 `/dev/shm/rust-paseo-wt-*` 迁至磁盘 `target/wt-<id>`，禁止写入 `/dev/shm`。 |
| §6 | 2026-12-09 | `docs/prd/rust-paseo-parallel-web.md` §6 | 新增 Wave 2 任务 `rp-2c-provider-antigravity`（适配 `agy` CLI），看板扩展至 17/17 归组。 |
| §7 | 2026-12-09 | `docs/prd/rust-paseo-parallel-web.md` §7 | 共用 `rust-atool` 多主理人 4 回合来回 Battle 蜂群引擎 v2，取消蜂群次数硬上限（`swarm_max_cycles=0`），为 `rp-4b` 开启 `swarm_perf_mode`/`swarm_always`。 |
| §11 | 2026-12-11 | `docs/prd/rust-paseo-parallel-web.md` §11 | `rp-4b` 关闭 `swarm_always`（冷却 `1→4` 轮），保护正式 300 秒三对照不被蜂群编译污染；正式压测进程迁入独立 scope 后重启控制台。 |
| §12 | 2026-12-11 | `docs/prd/rust-paseo-parallel-web.md` §12 | 跟随最新 `@getpaseo/*` v0.21.0 基线（隔离只读副本 `target/upstream-ref/latest`），同步 `rp-3f`/`rp-3g` 至版本化配置与 UI 预设，新增 `rp-3h-latest-v021-compat` 并解阻 `rp-4c` 版本口径。 |
| §13 | 2026-12-11 | `docs/prd/rust-paseo-parallel-web.md` §13 | 清理 `wt-merge-integration-main` 过期哈希释放 40 GB 解除 99% 根盘危机；同步 `rp-3i` 至版本化配置与 22/22 看板修复 `integration_gate`；将 `rp-4c` 依赖收口为 `waiting_deps`（等 `rp-3h`+`rp-3i`）并调优收口期巡检参数消除 90s 空转风暴。 |
| §14 | 2026-12-13 | `docs/prd/rust-paseo-parallel-web.md` §14 | 方案 A 外科手术收口：`rp-3h` 按核心 v0.21.0 能力固定 `8308467` 收口合入（长尾剥离 Wave 11），`rp-4c` 修复官方页面终端 `defaultColors`/能力宣告并在 `app.paseo.sh` v0.21.2 direct + protected Relay 双模式全 6 步通过，固定 `dc0a147` 合入 `pi-dev/merge-integration-main`（`ff0aa60`），20/20 开发任务全绿收官。 |
| §15 | 2026-12-13 | `docs/prd/rust-paseo-parallel-web.md` §15 | 共享 `agent-swarm/engine/{pi_parallel_dev,pi_token_usage,pi_parallel_web}.py` 补采直连 Pi 响应，区分运行状态和用量，时间统一按北京时间显示。浏览器回归见 `tests/parallel_web_telemetry.cjs`。 |
| §16 | 2026-12-14 | `docs/prd/rust-paseo-parallel-web.md` §16 | `scripts/verify_workspace.py`、`scripts/tests/test_verify_workspace.py`、`scripts/pi_parallel_rust_paseo.json` 和私有 `tasks.json` 统一使用 `a-xc/gpt-6.3-astra`，为 `rp-3l` 和主干集成分别计时预编译与完整测试，复用任务专属缓存。 |
| §17 | 2026-12-14 | `docs/prd/rust-paseo-parallel-web.md` §17 | 新增无头浏览器真实模型实测任务 `rp-4d-live-browser-e2e`（`pi` `a-xc/gpt-6.3-astra` + 限量 ≤3 次 `agy` `gemini-4-hydrogen-low`/`low`），同步 27/27 清单与看板预设，并保持 `ops-dispatch-guardian` 手动暂停。 |

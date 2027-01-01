<div align="center">

<p>
  <img src="docs/assets/hero-banner-zh.svg" alt="rust-paseo — 纯 Rust 高并发 Paseo 守护进程、Noise 端到端加密中继与单二进制 CLI" width="100%" />
</p>

<p>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-blue.svg?style=flat-square" alt="License: Apache-2.0" /></a>
  <a href="https://github.com/tmac010sjh/rust-paseo/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/tmac010sjh/rust-paseo/ci.yml?style=flat-square&label=CI" alt="CI" /></a>
  <a href="https://github.com/tmac010sjh/rust-paseo/releases/latest"><img src="https://img.shields.io/github/v/release/tmac010sjh/rust-paseo?style=flat-square&label=Release" alt="Latest Release" /></a>
  <a href="Cargo.toml"><img src="https://img.shields.io/badge/Rust-Edition%202024-orange.svg?style=flat-square&logo=rust&logoColor=white" alt="Rust Edition 2024" /></a>
  <img src="https://img.shields.io/badge/Protocol-v0.21.0%20%7C%20v0.18.2-0ea5e9.svg?style=flat-square" alt="协议兼容" />
</p>

<p>
  <a href="./README.md">English</a> &nbsp;|&nbsp; <strong>简体中文</strong>
</p>

<p>
  <a href="#快速使用">快速使用</a> &nbsp;·&nbsp;
  <a href="docs/USAGE.zh-CN.md"><strong>详细使用文档</strong></a> &nbsp;·&nbsp;
  <a href="#为什么需要-rust-paseo">解决什么痛点</a> &nbsp;·&nbsp;
  <a href="#性能基准测试">性能基准</a> &nbsp;·&nbsp;
  <a href="#兼容性与-provider-支持">兼容矩阵</a> &nbsp;·&nbsp;
  <a href="#架构设计">架构设计</a> &nbsp;·&nbsp;
  <a href="#安装部署">安装部署</a>
</p>

</div>

---

## 项目简介

`rust-paseo` 是 [Paseo](https://github.com/getpaseo/paseo) 守护进程（`@getpaseo/server`）、Noise NK 端到端加密中继通道（`@getpaseo/relay`）与 CLI（`@getpaseo/cli`）的**纯 Rust 高并发重写实现**。

面向重度并行 AI 编程工作流（数十个并发 Agent 会话、多 Git Worktree 与高频 CLI 轮询调度），`rust-paseo` 以多线程 Tokio 运行时、分片并发状态、Singleflight 请求合并和原生 Rust PTY 引擎取代单线程 Node.js 守护进程，同时保持与官方 [`app.paseo.sh`](https://app.paseo.sh) 客户端及本地 `~/.paseo` 存储目录的无缝兼容。

## 为什么需要 `rust-paseo`？

在同时驱动 30–50+ 个 Git Worktree 和高频自动化监督器的并行开发场景下，原版 Node.js 守护进程容易出现事件循环阻塞、内存膨胀与连锁超时。`rust-paseo` 从底层架构彻底解决这些问题：

| 并行工作流常见痛点 | 原版 Node Paseo | `rust-paseo` 方案 |
| :--- | :--- | :--- |
| **高并发事件循环卡顿** | 长连接 WS P99 飙至 `803 ms`、CLI P99 达 `1,909 ms`，压测累计 `6,943` 次失败 | 多线程 Tokio + 分片 `AgentManager`（WS P99 **`8.2 ms`**，CLI P99 **`16.6 ms`**，**`0` 错误**） |
| **常驻内存占用过高** | 空闲 `261.7 MiB` / 峰值 `334.7 MiB` | 空闲 **`20.8 MiB`** / 峰值 **`31.7 MiB`**（**降低 92.1% / 90.5%**） |
| **CLI 高频轮询冷启动慢** | 每次调用需拉起 Node 运行时（P99 `58.7 ms`） | 单二进制原生启动，P99 仅 **`3.0 ms`**（**快 19.4×**） |
| **多 Worktree Git 查询风暴** | 并发查询频繁触发 `WorkspaceGitWatcherSubscriptionTimeoutError` | 有界异步 Git 执行器 + TTL 缓存 + Singleflight 请求合并 |
| **磁盘小文件堆积拖慢 IO** | `creations/` 声明文件持续堆积、频繁全盘扫描 | 分片内存索引 + 高效尾部读取 + `creations/` 自动 TTL 垃圾回收 |
| **终端 PTY 进程托管** | 依赖 Node PTY Worker 桥接 | 原生 Rust PTY 引擎，多端扇出广播、环形回放缓冲与进程组级回收 |

---

## 性能基准测试

在 4 核 Linux ARM64（`aarch64`）宿主机上执行 **3 轮 × 300 秒串行正式对照压测**（`Node v26.13.1` + `@getpaseo/server` 对比 `rust-paseo --release`）：

- **压测负载**：`50` 条长连接 WebSocket（各 `1 req/s`）+ 每秒 `20` 次短连接 CLI 轮询（`logs` / `inspect` / `project ls` / `workspace ls`）+ `10` 个 `20 Hz` 活跃流式离线 Pi RPC 子进程（总计 `70 req/s`，单请求 `2 s` 超时）。
- **总样本量**：每端各执行 `45,000` 次长连接请求 + `18,000` 次 CLI 轮询 + `60` 次 CLI 冷启动（合计 `63,060` 次操作）。

### 1. 核心性能与资源占用总览

<p align="center">
  <img src="docs/assets/bench-overview-zh.svg" alt="核心性能与资源占用对比：Node Paseo vs rust-paseo" width="100%" />
</p>

| 指标 | 原版 Node Paseo (`@getpaseo/server`) | `rust-paseo` (`--release`) | 提升幅度 |
| :--- | ---: | ---: | :--- |
| **Daemon 空闲内存 (RSS)** | `261.7 MiB` | **`20.8 MiB`** | **降低 92.1%**（`12.6×`） |
| **高负载峰值内存 (VmHWM)** | `334.7 MiB` | **`31.7 MiB`** | **降低 90.5%**（`10.6×`） |
| **CLI 冷启动 P50 / P99** | `55.5 ms` / `58.7 ms` | **`2.7 ms` / `3.0 ms`** | **P99 快 19.4×** |
| **长连接 WS 延迟 P50 / P99** | `4.9 ms` / `803.4 ms` | **`1.8 ms` / `8.2 ms`** | **P99 降低 98.0×**（-99.0%） |
| **短连接 CLI 轮询 P50 / P99** | `162.0 ms` / `1,908.8 ms` | **`10.9 ms` / `16.6 ms`** | **P99 降低 115.0×**（-99.1%） |
| **持续吞吐量** | `68.4 req/s`（含大量失败） | **`70.0 req/s`**（100% 吃满） | 零堆积 |
| **稳定性（共 `63,060` 次请求）** | `2,963` 次 CLI 超时、`558` 次 WS 超时、`3,372` 次 WS 错误、`50` 路流错误 | **`0` 超时、`0` 错误、`0` 丢帧** | **100% 完整通过**（`6,943 → 0`） |

### 2. 分命令延迟明细与提速倍数

<p align="center">
  <img src="docs/assets/bench-per-op-zh.svg" alt="分命令 P99 延迟对比与提速倍数" width="100%" />
</p>

| 操作 | Node P50 | Node P99 | `rust-paseo` P50 | `rust-paseo` P99 | P99 提升幅度 |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `persistent.logs` | `4.0 ms` | `436.1 ms` | **`3.3 ms`** | **`9.4 ms`** | **快 46.4×**（-97.8%） |
| `persistent.inspect` | `3.9 ms` | `441.4 ms` | **`1.7 ms`** | **`7.6 ms`** | **快 58.1×**（-98.3%） |
| `persistent.project_ls` | `6.3 ms` | `1,210.1 ms` | **`1.4 ms`** | **`7.4 ms`** | **快 163.5×**（-99.4%） |
| `persistent.workspace_ls` | `5.4 ms` | `746.5 ms` | **`1.5 ms`** | **`7.5 ms`** | **快 99.5×**（-99.0%） |
| `cli.logs` | `169.1 ms` | `1,919.8 ms` | **`12.8 ms`** | **`18.7 ms`** | **快 102.7×**（-99.0%） |
| `cli.inspect` | `154.1 ms` | `1,906.9 ms` | **`10.7 ms`** | **`15.0 ms`** | **快 127.1×**（-99.2%） |
| `cli.project_ls` | `156.1 ms` | `1,908.8 ms` | **`9.9 ms`** | **`15.0 ms`** | **快 127.3×**（-99.2%） |
| `cli.workspace_ls` | `155.8 ms` | `1,922.1 ms` | **`10.6 ms`** | **`14.8 ms`** | **快 129.9×**（-99.2%） |

<details>
<summary><strong>测试口径与复现说明</strong></summary>

- 延迟从计划到达时间起计（包含压测驱动排队时间），热页缓存，采用 nearest-rank P50/P99 统计。
- CPU 与 RSS 仅统计 Daemon 进程本身（不含 Provider 与 CLI 子进程）。
- 在共享 4 核主机第 3 轮背景负载较高时，`rust-paseo` 单轮 CLI 轮询总体 P99 最高为 `54.9 ms`（`logs` 单项 P99 `83.7 ms`），同期全部长连接命令 P99 均 `≤ 27.9 ms`，且 63,060 次操作全部成功零超时。
- 压测脚本位于 [`scripts/bench_high_concurrency.py`](scripts/bench_high_concurrency.py)，全程在临时隔离 `--home` 与随机端口下运行，不触碰生产数据。

</details>

---

## 兼容性与 Provider 支持

### 协议、中继与存储兼容矩阵

| 兼容维度 | 状态 | 说明 |
| :--- | :---: | :--- |
| **协议版本** | ✅ | 跟随最新 `@getpaseo/*` **v0.21.0**，并向下兼容 **v0.18.2** 客户端 |
| **官方页面（`app.paseo.sh`）** | ✅ | 支持 `paseo.bearer` 子协议、直连 WS 与 Noise E2EE 中继配对接入 |
| **Noise E2EE 中继** | ✅ | 与官方字节级互通的 Noise NK 握手、受保护记录与 `binaryCiphertext` 二进制密文帧 |
| **本地 `~/.paseo` 目录** | ✅ | 兼容原子读写 `config.json`、`daemon-keypair.json`、`local-credential`、项目/工作区元数据与持久化时间线 |
| **CLI 命令集** | ✅ | 平滑兼容 `onboard`/`doctor`/`run`/`ls`/`logs`/`inspect`/`send`/`stop`/`archive`/`project`/`workspace`/`daemon`（`start`/`stop`/`restart`/`set-password`/`status`）/`status`/`host`/`import`/`agent`（支持 `--json`、`-o table\|json\|yaml`、`--tail`、`--home`、`--host`） |
| **Rust 客户端 SDK** | ✅ | 提供独立的本地 Tokio 客户端 [`sdk/rust/`](sdk/rust/README.md)，支持托管目录订阅与断线退避重连 |

### 内置 Agent Provider

| Provider | 可执行程序 | 核心能力 |
| :--- | :--- | :--- |
| **Pi** (`pi`) | `pi` | JSON/RPC 流式事件、`--provider`/`--model`/`--thinking`、Singleflight 目录防风暴缓存 |
| **Claude Code** (`claude`) | `claude` | 双向 `stream-json` 协议、权限模式与思考事件流 |
| **Codex** (`codex`) | `codex` | JSON 事件流适配与会话恢复 |
| **Google Antigravity** (`antigravity` / `agy`) | `agy` | 原生 NDJSON `stream-json`、`--effort`/`--mode`、会话恢复与 `agy models` Singleflight 缓存 |
| **OpenCode** (`opencode`) | `opencode` | ACP 流式对话、工具权限、会话恢复、`build` / `plan` 与模型发现 |

> **主动收敛的能力边界**：为保持核心守护进程极致轻量与可审计，语音（STT/TTS）、浏览器自动化工具及第三方插件市场不在本项目范围之内。

---

## 架构设计

```mermaid
flowchart LR
    subgraph Clients["客户端与控制面"]
        UI["app.paseo.sh<br/>Web / 移动端"]
        CLI["rust-paseo CLI<br/>（冷启动 ~3 ms）"]
        SDK["@getpaseo/client<br/>v0.21.0 / v0.18.2"]
    end

    subgraph Transport["传输与安全层"]
        RELAY["Noise NK E2EE 中继<br/>(paseo-relay)"]
        DIRECT["本地直连 WS / UDS<br/>(local-credential / bearer)"]
    end

    subgraph Daemon["paseo-daemon（多线程 Tokio 运行时）"]
        MGR["分片 AgentManager<br/>与时间线扇出广播"]
        GIT["paseo-git<br/>有界并发 + Singleflight + TTL"]
        STORE["paseo-storage<br/>分片索引 + creations/ TTL 回收"]
        PTY["paseo-pty<br/>原生 PTY + 环形回放缓冲"]
    end

    subgraph Providers["paseo-providers（统一 AgentProvider 抽象）"]
        PI["Pi (pi)"]
        CLAUDE["Claude Code"]
        CODEX["Codex"]
        AGY["Antigravity (agy)"]
        OC["OpenCode (ACP)"]
    end

    UI --> RELAY & DIRECT
    CLI --> DIRECT
    SDK --> RELAY & DIRECT
    RELAY --> MGR
    DIRECT --> MGR
    MGR --> GIT & STORE & PTY
    MGR --> PI & CLAUDE & CODEX & AGY & OC
```

工作区由 8 个职责清晰的 Rust Crate 组成：

| Crate | 职责说明 |
| :--- | :--- |
| [`crates/paseo-protocol`](crates/paseo-protocol) | 核心协议 Schema、客户端/服务端消息信封与 v0.21.0 / v0.18.2 编解码 |
| [`crates/paseo-relay`](crates/paseo-relay) | Noise NK E2EE 握手状态机、受保护记录与二进制/文本密文线缆帧 |
| [`crates/paseo-storage`](crates/paseo-storage) | 兼容 `~/.paseo` 原子持久化、分片内存索引、尾部时间线读取与 `creations/` TTL 清理 |
| [`crates/paseo-git`](crates/paseo-git) | 有界异步 Git / Worktree / Diff 服务，内置 TTL 缓存与 Singleflight 请求合并 |
| [`crates/paseo-pty`](crates/paseo-pty) | 原生 Rust PTY 会话引擎、多订阅者广播、有界环形回放与进程组级回收 |
| [`crates/paseo-providers`](crates/paseo-providers) | 统一 `AgentProvider` 抽象与 `pi` / `claude` / `codex` / `antigravity`（`agy`）/ `opencode` 适配器 |
| [`crates/paseo-daemon`](crates/paseo-daemon) | 多线程 Tokio WS/UDS 服务端、分片 `AgentManager`、中继桥接与生命周期托管 |
| [`crates/paseo-cli`](crates/paseo-cli) | 纯 Rust 单二进制 `rust-paseo` CLI 与 Daemon 入口 |

---

## 安装部署

### 直接下载预编译产物（GitHub Releases）

每次合入 `main` 的代码变更或推送 `v*` 标签，都会通过 GitHub Actions 自动编译并发布 Linux（`x86_64`、`aarch64`）原生二进制包及 `SHA256SUMS`：

```bash
mkdir -p /tmp/rust-paseo-dl && cd /tmp/rust-paseo-dl
gh release download -R tmac010sjh/rust-paseo --pattern '*'
sha256sum -c SHA256SUMS --ignore-missing

# 解压（Linux x86_64；ARM64 请替换为 linux-aarch64）
tar -xzf rust-paseo-linux-x86_64.tar.gz
./rust-paseo --version
```

### 本地原子部署与回滚

如需为 CLI 与 `systemd` 服务维护稳定的共用入口 `current/rust-paseo`，可使用内置事务部署脚本 [`scripts/release/deploy.py`](scripts/release/deploy.py)：

```bash
# 安装下载好的 Release 压缩包（先校验 SHA256、BUILD.txt、ELF 架构/动态链接器及真实启动）
python3 scripts/release/deploy.py --root "$root" install \
  --archive "$archive" --sha256 "$checksum" --commit "$sha"
python3 scripts/release/deploy.py --root "$root" inspect
python3 scripts/release/deploy.py --root "$root" prune --keep 2
python3 scripts/release/deploy.py --root "$root" rollback
# 需要联动重启 systemd 服务时，追加 --service <unit.service> --home <daemon-home>（用户服务再加 --user）
```

`current -> entry/` 保持稳定，仅原子替换二进制；每次操作记入 `<root>/deploy.jsonl`，重启失败自动恢复上一已验证版本。完整 `systemd` 配置与回归验证见 [详细使用文档 · 守护进程生命周期与部署运维](docs/USAGE.zh-CN.md#4-守护进程生命周期与部署运维)。

### 从源码构建

需要支持 **Rust Edition 2024** 的工具链（`rustc >= 1.85`）：

```bash
git clone https://github.com/tmac010sjh/rust-paseo.git
cd rust-paseo
cargo build --locked --release -p paseo-cli --bin rust-paseo
./target/release/rust-paseo --help
```

---

## 快速使用

> **需要完整手册？** 请查阅 **[详细使用文档（`docs/USAGE.zh-CN.md`）](docs/USAGE.zh-CN.md)**（[English Usage Guide](docs/USAGE.md)），覆盖安装、目标选择、`onboard` 配对、守护进程与 `systemd` 运维、认证与密码管理、Agent 与 Git Worktree 隔离开发、`config.json` 配置、环境变量、`doctor` 体检及 Rust SDK。

### 1. 一键初始化并启动隔离 Daemon（不影响现有 `~/.paseo`）

使用 `onboard` 在独立目录和端口（`6768`）初始化配置并启动守护进程，完全不触碰默认 `~/.paseo` 与 `6767` 端口：

```bash
# 仅本地体验（不连外部中继）
rust-paseo onboard --home /tmp/paseo-dev --listen 127.0.0.1:6768 --no-relay

# 或启用 Noise E2EE 中继并输出 app.paseo.sh 配对链接与二维码
# rust-paseo onboard --home /tmp/paseo-dev --listen 127.0.0.1:6768 --relay
```

也可以在单独终端前台启动以便观察输出：

```bash
rust-paseo --home /tmp/paseo-dev daemon start --foreground --listen 127.0.0.1:6768
```

### 2. 检查服务状态与环境体检

```bash
rust-paseo --home /tmp/paseo-dev status
rust-paseo --home /tmp/paseo-dev doctor
```

### 3. 注册项目并驱动 Agent

```bash
# 注册代码仓库并后台启动一个 Agent（支持 pi / claude / codex / antigravity(agy) / opencode）
rust-paseo --home /tmp/paseo-dev project create /path/to/your/repo
AGENT_ID=$(rust-paseo --home /tmp/paseo-dev run "梳理当前仓库的目录结构与核心模块" \
  --provider pi \
  --cwd /path/to/your/repo \
  --no-wait -q)

# 查看会话、拉取时间线日志、发送追加指令，完成后停止并归档
rust-paseo --home /tmp/paseo-dev ls
rust-paseo --home /tmp/paseo-dev inspect "$AGENT_ID"
rust-paseo --home /tmp/paseo-dev logs "$AGENT_ID" --tail 20
rust-paseo --home /tmp/paseo-dev send "$AGENT_ID" "继续列出主要入口文件"
rust-paseo --home /tmp/paseo-dev stop "$AGENT_ID"
rust-paseo --home /tmp/paseo-dev archive "$AGENT_ID"

# 体验结束后停止隔离守护进程
rust-paseo --home /tmp/paseo-dev daemon stop
```

### 4. 从原版 Node Paseo 平滑迁移

1. 切换前先备份现有 `~/.paseo` 目录（`cp -a ~/.paseo ~/.paseo.backup`）。
2. 先在隔离目录与端口（`--home /tmp/paseo-preview --listen 127.0.0.1:6768`）验证常用 Provider 与 `app.paseo.sh` 直连/中继配对。
3. 确认无误后停止原版 Node Paseo，执行 `rust-paseo --home ~/.paseo daemon start --listen 127.0.0.1:6767` 接管 `~/.paseo`；原有 `daemon-keypair.json`、`local-credential`、项目、工作区与历史会话均可无缝复用。

---

## 文档导航

| 文档 | 内容说明 |
| :--- | :--- |
| **[详细使用文档（`docs/USAGE.zh-CN.md`）](docs/USAGE.zh-CN.md)** | 完整中文手册：安装、`--home`/`--host` 目标选择、`onboard` 配对、守护进程与 `systemd` 运维、认证与密码、Agent/Worktree 工作流、`config.json`、环境变量、`doctor` 与故障排查 |
| **[Detailed Usage Guide (`docs/USAGE.md`)](docs/USAGE.md)** | 完整英文使用文档 |
| **[Rust 客户端 SDK (`sdk/rust/README.md`)](sdk/rust/README.md)** | 独立 Tokio 客户端 `paseo-client` 接口说明与验收方式 |

---

## 持续集成与自动发布

- **CI 门禁（[`.github/workflows/ci.yml`](.github/workflows/ci.yml)）**：每次推送 `main` 或提交 PR 自动运行 `cargo fmt --check`、严格 `cargo clippy --workspace --all-targets -- -D warnings`、工作区单元测试与核心 CLI/Daemon 集成测试。
- **[候选构建与验证](.github/workflows/candidate-release.yml)**：GitHub 托管的标准 Linux Runner 先生成 x86_64 和 aarch64 候选包。两个架构分别下载原包，必须通过全量回归、业务冒烟和正式压测。任一检查缺失或失败，撤下本次候选，不改变 Latest。只有检查全部通过且发布开关已开启，才会将同一份包发布为正式版。

---

## 致谢与声明

`rust-paseo` 是受 [Paseo（`getpaseo/paseo`）](https://github.com/getpaseo/paseo) 启发、以协议与存储兼容为目标的社区独立 Rust 实现，与 Paseo 官方无隶属或背书关系。

## 开源协议

本项目采用 [Apache License, Version 2.0](LICENSE) 协议开源；上游协议归属与第三方组件声明见 [`NOTICE`](NOTICE)。

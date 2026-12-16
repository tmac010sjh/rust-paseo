<div align="center">

# rust-paseo

**A pure-Rust, high-concurrency, wire-compatible reimplementation of the Paseo daemon, Noise E2EE relay transport, and CLI.**

**纯 Rust 高并发、协议兼容的 Paseo 守护进程、Noise 端到端加密中继与单二进制 CLI。**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![CI](https://github.com/tmac010sjh/rust-paseo/actions/workflows/ci.yml/badge.svg)](https://github.com/tmac010sjh/rust-paseo/actions/workflows/ci.yml)
[![Release](https://github.com/tmac010sjh/rust-paseo/actions/workflows/release.yml/badge.svg)](https://github.com/tmac010sjh/rust-paseo/releases/latest)
[![Rust](https://img.shields.io/badge/Rust-Edition%202024-orange.svg)](Cargo.toml)

[English](#english) · [简体中文](#简体中文)

</div>

---

<a id="english"></a>

## English

### Overview

`rust-paseo` is a ground-up, pure-Rust drop-in replacement for the Node.js Paseo daemon (`@getpaseo/server`), Noise E2EE relay transport (`@getpaseo/relay`), and CLI (`@getpaseo/cli`).

Built on multi-threaded Tokio with sharded lock-free/fine-grained state, singleflight request coalescing, and native OS PTY management, `rust-paseo` eliminates Node.js event-loop stalls and high memory overhead in parallel multi-agent coding workflows—while remaining wire-compatible with the hosted [`app.paseo.sh`](https://app.paseo.sh) client and tracking `@getpaseo/*` **v0.21.0** (with backward compatibility for **v0.18.2** clients).

### Key Highlights

- **Drop-In Protocol & Storage Compatibility**: Compatible with `~/.paseo` on-disk layout (`config.json`, `daemon-keypair.json`, `local-credential`, projects, workspaces, agent metadata & durable timelines) and official `app.paseo.sh` direct & Noise E2EE relay connections.
- **Zero Event-Loop Stalls**: Multi-threaded Tokio runtime, sharded indexes, bounded async Git/worktree execution with TTL + singleflight caching, and automatic `creations/` TTL garbage collection.
- **Native Multi-Provider Support**: Built-in adapters for **Pi** (`pi`), **Claude Code** (`claude`), **Codex** (`codex`), and **Google Antigravity** (`agy`) with singleflight provider catalog caching.
- **Single Static-Friendly Binary**: One fast CLI & daemon binary (`rust-paseo`) with ~3 ms cold start and ~21 MiB idle RSS.
- **Native Rust PTY Engine**: Multi-subscriber broadcast, bounded ring replay buffer, and process-group cleanup with zero zombie processes.

### Benchmarks (Node Paseo vs. `rust-paseo`)

Measured across **3 × 300-second serial formal comparison rounds** on a 4-core Linux ARM64 (`aarch64`) host (Node `v26.13.1` vs. `rust-paseo --release`).

- **Workload**: 50 persistent WebSocket connections (`1 req/s` each) + `20 req/s` short-lived CLI polls (`logs`, `inspect`, `project ls`, `workspace ls`) + 10 concurrent 20 Hz streaming mock Pi RPC agents (`70 req/s` offered, 2 s request deadline).
- **Total Volume**: `45,000` persistent WS requests + `18,000` CLI poll requests + `60` CLI cold-start runs per backend.

#### Summary

| Metric | Node Paseo (`@getpaseo/server`) | `rust-paseo` (`--release`) | Improvement |
| :--- | ---: | ---: | :--- |
| **Idle Daemon RSS** | `261.7 MiB` | **`20.8 MiB`** | **-92.1%** (~12.6× lower) |
| **Peak Loaded RSS (VmHWM)** | `334.7 MiB` | **`31.7 MiB`** | **-90.5%** (~10.6× lower) |
| **CLI Cold Start P50 / P99** | `55.5 ms` / `58.7 ms` | **`2.7 ms` / `3.0 ms`** | **~19.4× faster (P99)** |
| **Persistent WS P50 / P99** | `4.9 ms` / `803.4 ms` | **`1.8 ms` / `8.2 ms`** | **~98× lower P99** |
| **CLI Poll P50 / P99** | `162.0 ms` / `1,908.8 ms` | **`10.9 ms` / `16.6 ms`** | **~115× lower P99** |
| **Sustained Throughput** | `68.4 req/s` (degraded) | **`70.0 req/s`** (100% offered) | Zero backlog |
| **Timeouts & Errors (3 × 300s)** | `2,963` CLI timeouts, `558` WS timeouts, `3,372` WS errors, `50` stream errors | **`0` timeouts, `0` errors, `0` stream drops** | **100% integrity** |

#### Per-Operation Latency Breakdown (3-Round Summary)

| Operation | Node P50 | Node P99 | `rust-paseo` P50 | `rust-paseo` P99 |
| :--- | ---: | ---: | ---: | ---: |
| `persistent.logs` | `4.0 ms` | `436.1 ms` | **`3.3 ms`** | **`9.4 ms`** |
| `persistent.inspect` | `3.9 ms` | `441.4 ms` | **`1.7 ms`** | **`7.6 ms`** |
| `persistent.project_ls` | `6.3 ms` | `1,210.1 ms` | **`1.4 ms`** | **`7.4 ms`** |
| `persistent.workspace_ls` | `5.4 ms` | `746.5 ms` | **`1.5 ms`** | **`7.5 ms`** |
| `cli.logs` | `169.1 ms` | `1,919.8 ms` | **`12.8 ms`** | **`18.7 ms`** |
| `cli.inspect` | `154.1 ms` | `1,906.9 ms` | **`10.7 ms`** | **`15.0 ms`** |
| `cli.project_ls` | `156.1 ms` | `1,908.8 ms` | **`9.9 ms`** | **`15.0 ms`** |
| `cli.workspace_ls` | `155.8 ms` | `1,922.1 ms` | **`10.6 ms`** | **`14.8 ms`** |

> **Methodology Notes**: Latency is measured from scheduled arrival time (including load-generator queueing) using nearest-rank P50/P99 on warm page cache. Daemon RSS/CPU measures the daemon process only (child provider/CLI processes excluded). Under shared 4-core host contention in Round 3, single-round `rust-paseo` CLI network poll P99 peaked at `54.9 ms` (`logs` P99 `83.7 ms`), while every persistent WS operation remained `≤ 27.9 ms` P99 with 100% request success across all 63,060 operations.

### Architecture

`rust-paseo` is organized as an 8-crate Cargo workspace:

| Crate | Responsibility |
| :--- | :--- |
| `crates/paseo-protocol` | Core protocol schemas, client/daemon message envelopes, v0.21.0 + v0.18.2 compatibility |
| `crates/paseo-relay` | Noise E2EE handshake, protected records, binary/text ciphertext wire frames |
| `crates/paseo-storage` | `~/.paseo`-compatible atomic storage, sharded in-memory index, durable timeline & `creations/` TTL GC |
| `crates/paseo-git` | Bounded async Git/Worktree/Diff service with TTL cache and singleflight coalescing |
| `crates/paseo-pty` | Native Rust PTY manager, broadcast streaming, ring replay buffer, process-group reaping |
| `crates/paseo-providers` | Unified `AgentProvider` trait & adapters for `pi`, `claude`, `codex`, and `antigravity` (`agy`) |
| `crates/paseo-daemon` | Multi-threaded Tokio WS/UDS server, sharded `AgentManager`, relay bridge & lifecycle supervisor |
| `crates/paseo-cli` | Single-binary `rust-paseo` CLI (`run`, `ls`, `logs`, `inspect`, `send`, `stop`, `archive`, `daemon`, etc.) |

### Installation

#### Prebuilt Binaries (GitHub Releases)

Every code update merged to `main` and every `v*` tag automatically builds and publishes verified binaries for Linux (`x86_64`, `aarch64`) and macOS (`aarch64`) via GitHub Actions.

```bash
# Download the latest release with GitHub CLI
mkdir -p /tmp/rust-paseo-dl && cd /tmp/rust-paseo-dl
gh release download -R tmac010sjh/rust-paseo --pattern '*'
sha256sum -c SHA256SUMS --ignore-missing

# Extract (example: Linux x86_64)
tar -xzf rust-paseo-linux-x86_64.tar.gz
./rust-paseo --version
```

#### Build from Source

Requires Rust toolchain with Edition 2024 support (`rustc >= 1.85`):

```bash
git clone https://github.com/tmac010sjh/rust-paseo.git
cd rust-paseo
cargo build --locked --release -p paseo-cli --bin rust-paseo
./target/release/rust-paseo --help
```

### Quick Start

Run an isolated daemon instance without touching an existing `~/.paseo`:

```bash
# Start foreground daemon on an isolated home and port
rust-paseo --home /tmp/paseo-dev daemon start --foreground --listen 127.0.0.1:6768

# In another terminal, check status and manage agents
rust-paseo --home /tmp/paseo-dev status
rust-paseo --home /tmp/paseo-dev ls
rust-paseo --home /tmp/paseo-dev logs <agent-id> --tail 20
```

### Continuous Integration & Releases

- **CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))**: Runs `cargo fmt --check`, strict `cargo clippy --workspace --all-targets -- -D warnings`, workspace unit tests, and core CLI/Daemon integration tests on every push and pull request.
- **Automated Releases ([`.github/workflows/release.yml`](.github/workflows/release.yml))**: Automatically builds native `linux-x86_64`, `linux-aarch64`, and `macos-aarch64` release tarballs with `SHA256SUMS` on every code push to `main`, any `v*` tag, or manual `workflow_dispatch`.

### License

Licensed under the [MIT License](LICENSE).

---

<a id="简体中文"></a>

## 简体中文

### 项目简介

`rust-paseo` 是 Paseo 守护进程（`@getpaseo/server`）、Noise 端到端加密中继通道（`@getpaseo/relay`）与 CLI（`@getpaseo/cli`）的**纯 Rust 高并发重写实现**。

基于多线程 Tokio 架构、分片并发状态、Singleflight 请求合并以及原生 Rust PTY 引擎，`rust-paseo` 彻底消除高并发多 Agent 编码场景下的 Node.js 事件循环卡顿与高内存占用问题；同时完整兼容官方 [`app.paseo.sh`](https://app.paseo.sh) 客户端，跟随最新 `@getpaseo/*` **v0.21.0** 协议并向下兼容 **v0.18.2**。

### 核心特性

- **协议与存储无缝兼容**：兼容 `~/.paseo` 目录结构（`config.json`、`daemon-keypair.json`、`local-credential`、项目/工作区元数据与持久化时间线），支持官方 `app.paseo.sh` 直连与 Noise E2EE 中继接入。
- **高并发零卡顿**：多线程 Tokio 调度、分片内存索引、有界异步 Git/Worktree 执行 + TTL/Singleflight 缓存，以及 `creations/` 自动 TTL 垃圾回收。
- **多 Agent Provider 原生支持**：内置 **Pi**（`pi`）、**Claude Code**（`claude`）、**Codex**（`codex`）与 **Google Antigravity**（`agy`）适配器，支持目录 Singleflight 防风暴缓存。
- **极致轻量单二进制**：单个 `rust-paseo` 可执行文件同时提供高速 CLI 与 Daemon，CLI 冷启动约 `3 ms`，Daemon 空闲内存仅约 `21 MiB`。
- **原生 Rust PTY 终端**：多订阅者无阻塞扇出、有界环形回放缓冲与进程组级资源回收，零僵尸进程。

### 性能基准测试（Node Paseo vs. `rust-paseo`）

在 4 核 Linux ARM64（`aarch64`）宿主机上执行 **3 轮 × 300 秒串行正式对照测试**（Node `v26.13.1` 对比 `rust-paseo --release`）：

- **压测负载**：50 条长连接 WebSocket（各 `1 req/s`）+ 每秒 `20` 次短连接 CLI 轮询（`logs` / `inspect` / `project ls` / `workspace ls`）+ 10 个 20 Hz 活跃流式离线 Pi RPC 子进程（总计 `70 req/s`，单请求 2 秒超时）。
- **总样本量**：每端各执行 `45,000` 次长连接请求 + `18,000` 次 CLI 轮询 + `60` 次 CLI 冷启动。

#### 核心指标汇总

| 指标 | 原版 Node Paseo (`@getpaseo/server`) | `rust-paseo` (`--release`) | 提升幅度 |
| :--- | ---: | ---: | :--- |
| **Daemon 空闲内存 (RSS)** | `261.7 MiB` | **`20.8 MiB`** | **降低 92.1%**（约 12.6×） |
| **高负载峰值内存 (VmHWM)** | `334.7 MiB` | **`31.7 MiB`** | **降低 90.5%**（约 10.6×） |
| **CLI 冷启动 P50 / P99** | `55.5 ms` / `58.7 ms` | **`2.7 ms` / `3.0 ms`** | **P99 快约 19.4×** |
| **长连接 WS 延迟 P50 / P99** | `4.9 ms` / `803.4 ms` | **`1.8 ms` / `8.2 ms`** | **P99 降低约 98×** |
| **短连接 CLI 轮询 P50 / P99** | `162.0 ms` / `1,908.8 ms` | **`10.9 ms` / `16.6 ms`** | **P99 降低约 115×** |
| **持续吞吐量** | `68.4 req/s`（含大量失败） | **`70.0 req/s`**（100% 吃满） | 零堆积 |
| **稳定性（3 × 300s 共 63,000 请求）** | `2,963` 次 CLI 超时、`558` 次 WS 超时、`3,372` 次 WS 错误、`50` 路流错误 | **`0` 超时、`0` 错误、`0` 丢帧** | **100% 完整通过** |

#### 分命令延迟明细（三轮汇总）

| 操作 | Node P50 | Node P99 | `rust-paseo` P50 | `rust-paseo` P99 |
| :--- | ---: | ---: | ---: | ---: |
| `persistent.logs` | `4.0 ms` | `436.1 ms` | **`3.3 ms`** | **`9.4 ms`** |
| `persistent.inspect` | `3.9 ms` | `441.4 ms` | **`1.7 ms`** | **`7.6 ms`** |
| `persistent.project_ls` | `6.3 ms` | `1,210.1 ms` | **`1.4 ms`** | **`7.4 ms`** |
| `persistent.workspace_ls` | `5.4 ms` | `746.5 ms` | **`1.5 ms`** | **`7.5 ms`** |
| `cli.logs` | `169.1 ms` | `1,919.8 ms` | **`12.8 ms`** | **`18.7 ms`** |
| `cli.inspect` | `154.1 ms` | `1,906.9 ms` | **`10.7 ms`** | **`15.0 ms`** |
| `cli.project_ls` | `156.1 ms` | `1,908.8 ms` | **`9.9 ms`** | **`15.0 ms`** |
| `cli.workspace_ls` | `155.8 ms` | `1,922.1 ms` | **`10.6 ms`** | **`14.8 ms`** |

> **测试口径说明**：延迟从计划到达时间起计（包含压测驱动排队时间），热页缓存，采用 nearest-rank P50/P99；CPU 与 RSS 仅统计 Daemon 进程本身（不含 Provider 与 CLI 子进程）。在共享 4 核主机第 3 轮背景负载较高时，`rust-paseo` 单轮 CLI 轮询总体 P99 最高为 `54.9 ms`（`logs` 单项 P99 `83.7 ms`），同期全部长连接命令 P99 均 `≤ 27.9 ms`，且 63,060 次请求全部成功零超时。

### 架构组成

工作区由 8 个职责清晰的 Rust Crate 组成：

| Crate | 职责说明 |
| :--- | :--- |
| `crates/paseo-protocol` | 核心协议 Schema、消息信封与 v0.21.0 / v0.18.2 编解码兼容 |
| `crates/paseo-relay` | Noise E2EE 握手状态机、受保护记录与二进制/文本密文线缆帧 |
| `crates/paseo-storage` | 兼容 `~/.paseo` 原子存储、分片内存索引、持久化时间线与 `creations/` TTL 清理 |
| `crates/paseo-git` | 有界异步 Git / Worktree / Diff 服务，内置 TTL 缓存与 Singleflight 合并 |
| `crates/paseo-pty` | 原生 Rust PTY 会话引擎、多端广播流、环形回放缓冲与进程组回收 |
| `crates/paseo-providers` | 统一 `AgentProvider` 抽象与 `pi` / `claude` / `codex` / `antigravity`（`agy`）适配器 |
| `crates/paseo-daemon` | 多线程 Tokio WS/UDS 服务端、分片 `AgentManager`、中继桥接与生命周期托管 |
| `crates/paseo-cli` | 纯 Rust 单二进制 `rust-paseo` CLI（`run`/`ls`/`logs`/`inspect`/`send`/`stop`/`archive`/`daemon` 等） |

### 安装与使用

#### 直接下载预编译产物（GitHub Releases）

每次合入 `main` 的代码变更或推送 `v*` 标签都会通过 GitHub Actions 自动构建并发布 Linux（`x86_64`、`aarch64`）与 macOS（`aarch64`）原生二进制包：

```bash
mkdir -p /tmp/rust-paseo-dl && cd /tmp/rust-paseo-dl
gh release download -R tmac010sjh/rust-paseo --pattern '*'
sha256sum -c SHA256SUMS --ignore-missing

# 解压（以 Linux x86_64 为例）
tar -xzf rust-paseo-linux-x86_64.tar.gz
./rust-paseo --version
```

#### 从源码构建

需要支持 Rust Edition 2024 的工具链（`rustc >= 1.85`）：

```bash
git clone https://github.com/tmac010sjh/rust-paseo.git
cd rust-paseo
cargo build --locked --release -p paseo-cli --bin rust-paseo
./target/release/rust-paseo --help
```

#### 快速体验（独立隔离目录，不影响现有 `~/.paseo`）

```bash
# 使用独立 home 和端口前台启动 Daemon
rust-paseo --home /tmp/paseo-dev daemon start --foreground --listen 127.0.0.1:6768

# 另一终端查询状态与日志
rust-paseo --home /tmp/paseo-dev status
rust-paseo --home /tmp/paseo-dev ls
rust-paseo --home /tmp/paseo-dev logs <agent-id> --tail 20
```

### 持续集成与高频发布

- **CI 门禁（[`.github/workflows/ci.yml`](.github/workflows/ci.yml)）**：每次推送 `main` 或发起 PR 自动运行 `cargo fmt --check`、严格 `cargo clippy --workspace --all-targets -- -D warnings`、工作区单测与核心 CLI/Daemon 集成测试。
- **GitHub 自动构建发布（[`.github/workflows/release.yml`](.github/workflows/release.yml)）**：每次向 `main` 推送代码变更、推送 `v*` 版本标签或手动触发 `workflow_dispatch`，自动并行编译 `linux-x86_64`、`linux-aarch64`、`macos-aarch64` 三端原生 Release 包并校验发布 `SHA256SUMS`。

### 开源协议

本项目基于 [MIT License](LICENSE) 开源。

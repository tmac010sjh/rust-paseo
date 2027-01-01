<div align="center">

<p>
  <img src="docs/assets/hero-banner.svg" alt="rust-paseo — Pure-Rust High-Concurrency Paseo Daemon, Noise E2EE Relay, and CLI" width="100%" />
</p>

<p>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-blue.svg?style=flat-square" alt="License: Apache-2.0" /></a>
  <a href="https://github.com/tmac010sjh/rust-paseo/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/tmac010sjh/rust-paseo/ci.yml?style=flat-square&label=CI" alt="CI" /></a>
  <a href="https://github.com/tmac010sjh/rust-paseo/releases/latest"><img src="https://img.shields.io/github/v/release/tmac010sjh/rust-paseo?style=flat-square&label=Release" alt="Latest Release" /></a>
  <a href="Cargo.toml"><img src="https://img.shields.io/badge/Rust-Edition%202024-orange.svg?style=flat-square&logo=rust&logoColor=white" alt="Rust Edition 2024" /></a>
  <img src="https://img.shields.io/badge/Protocol-v0.21.0%20%7C%20v0.18.2-0ea5e9.svg?style=flat-square" alt="Protocol Compatibility" />
</p>

<p>
  <strong>English</strong> &nbsp;|&nbsp; <a href="./README.zh-CN.md">简体中文</a>
</p>

<p>
  <a href="#quick-start">Quick Start</a> &nbsp;·&nbsp;
  <a href="docs/USAGE.md"><strong>Usage Guide</strong></a> &nbsp;·&nbsp;
  <a href="#why-rust-paseo">Why rust-paseo</a> &nbsp;·&nbsp;
  <a href="#benchmarks">Benchmarks</a> &nbsp;·&nbsp;
  <a href="#compatibility--providers">Compatibility</a> &nbsp;·&nbsp;
  <a href="#architecture">Architecture</a> &nbsp;·&nbsp;
  <a href="#installation">Installation</a>
</p>

</div>

---

## Overview

`rust-paseo` is a pure-Rust, high-concurrency, wire-compatible reimplementation of the [Paseo](https://github.com/getpaseo/paseo) daemon (`@getpaseo/server`), Noise NK end-to-end encrypted relay transport (`@getpaseo/relay`), and CLI (`@getpaseo/cli`).

Designed for heavy parallel AI-coding workflows (dozens of concurrent agent sessions, worktrees, and live CLI pollers), `rust-paseo` replaces the single-threaded Node.js daemon with a multi-threaded Tokio runtime, sharded state, singleflight request coalescing, and a native Rust PTY engine—while remaining drop-in compatible with the hosted [`app.paseo.sh`](https://app.paseo.sh) client and `~/.paseo` on-disk layout.

## Why `rust-paseo`?

When orchestrating parallel coding agents across 30–50+ Git worktrees and high-frequency CLI supervision, the reference Node.js daemon hits event-loop contention, memory bloat, and timeout cascades. `rust-paseo` eliminates those bottlenecks at the architecture level:

| Bottleneck in Parallel Workflows | Reference Node Paseo | `rust-paseo` Solution |
| :--- | :--- | :--- |
| **Event-loop stalls under load** | P99 spikes to `803 ms` (WS) and `1,909 ms` (CLI) with `6,943` timeouts/errors | Multi-threaded Tokio + sharded `AgentManager` (**`8.2 ms`** WS P99, **`16.6 ms`** CLI P99, **`0`** errors) |
| **Memory footprint** | `261.7 MiB` idle / `334.7 MiB` peak RSS | **`20.8 MiB`** idle / **`31.7 MiB`** peak RSS (**-92.1%** / **-90.5%**) |
| **CLI supervision overhead** | `58.7 ms` P99 Node startup per poll | Single native binary with **`3.0 ms`** P99 cold start (**19.4× faster**) |
| **Git / worktree storms** | `WorkspaceGitWatcherSubscriptionTimeoutError` under concurrent queries | Bounded async Git executor + TTL cache + singleflight coalescing |
| **Disk metadata pileup** | Unbounded `creations/` claim files & full-directory rescans | Sharded in-memory index + efficient tail reads + automatic `creations/` TTL GC |
| **Terminal subprocesses** | Node PTY worker overhead | Native OS PTY manager with ring replay buffer & process-group reaping |

---

## Benchmarks

Measured across **3 × 300-second serial formal comparison rounds** on a 4-core Linux ARM64 (`aarch64`) host (`Node v26.13.1` + `@getpaseo/server` vs. `rust-paseo --release`).

- **Workload**: `50` persistent WebSocket connections (`1 req/s` each) + `20 req/s` short-lived CLI polls (`logs`, `inspect`, `project ls`, `workspace ls`) + `10` concurrent `20 Hz` streaming mock Pi RPC agents (`70 req/s` offered, `2 s` deadline).
- **Total Volume**: `45,000` persistent WS requests + `18,000` CLI poll requests + `60` CLI cold-start runs per backend (`63,060` total operations each).

### 1. Headline Performance & Resource Summary

<p align="center">
  <img src="docs/assets/bench-overview.svg" alt="Headline Benchmark: Node Paseo vs rust-paseo" width="100%" />
</p>

| Metric | Node Paseo (`@getpaseo/server`) | `rust-paseo` (`--release`) | Improvement |
| :--- | ---: | ---: | :--- |
| **Idle Daemon RSS** | `261.7 MiB` | **`20.8 MiB`** | **-92.1%** (`12.6×` lower) |
| **Peak Loaded RSS (VmHWM)** | `334.7 MiB` | **`31.7 MiB`** | **-90.5%** (`10.6×` lower) |
| **CLI Cold Start P50 / P99** | `55.5 ms` / `58.7 ms` | **`2.7 ms` / `3.0 ms`** | **19.4× faster** (P99) |
| **Persistent WS P50 / P99** | `4.9 ms` / `803.4 ms` | **`1.8 ms` / `8.2 ms`** | **98.0× lower P99** (-99.0%) |
| **CLI Poll P50 / P99** | `162.0 ms` / `1,908.8 ms` | **`10.9 ms` / `16.6 ms`** | **115.0× lower P99** (-99.1%) |
| **Sustained Throughput** | `68.4 req/s` (degraded) | **`70.0 req/s`** (100% offered) | Zero backlog |
| **Reliability (`63,060` ops)** | `2,963` CLI timeouts, `558` WS timeouts, `3,372` WS errors, `50` stream drops | **`0` timeouts, `0` errors, `0` stream drops** | **100% integrity** (`6,943 → 0`) |

### 2. Per-Operation Latency Breakdown

<p align="center">
  <img src="docs/assets/bench-per-op.svg" alt="Per-Operation P99 Latency Breakdown and Speedup" width="100%" />
</p>

| Operation | Node P50 | Node P99 | `rust-paseo` P50 | `rust-paseo` P99 | P99 Improvement |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `persistent.logs` | `4.0 ms` | `436.1 ms` | **`3.3 ms`** | **`9.4 ms`** | **46.4× faster** (-97.8%) |
| `persistent.inspect` | `3.9 ms` | `441.4 ms` | **`1.7 ms`** | **`7.6 ms`** | **58.1× faster** (-98.3%) |
| `persistent.project_ls` | `6.3 ms` | `1,210.1 ms` | **`1.4 ms`** | **`7.4 ms`** | **163.5× faster** (-99.4%) |
| `persistent.workspace_ls` | `5.4 ms` | `746.5 ms` | **`1.5 ms`** | **`7.5 ms`** | **99.5× faster** (-99.0%) |
| `cli.logs` | `169.1 ms` | `1,919.8 ms` | **`12.8 ms`** | **`18.7 ms`** | **102.7× faster** (-99.0%) |
| `cli.inspect` | `154.1 ms` | `1,906.9 ms` | **`10.7 ms`** | **`15.0 ms`** | **127.1× faster** (-99.2%) |
| `cli.project_ls` | `156.1 ms` | `1,908.8 ms` | **`9.9 ms`** | **`15.0 ms`** | **127.3× faster** (-99.2%) |
| `cli.workspace_ls` | `155.8 ms` | `1,922.1 ms` | **`10.6 ms`** | **`14.8 ms`** | **129.9× faster** (-99.2%) |

<details>
<summary><strong>Methodology &amp; Benchmark Notes</strong></summary>

- Latency is measured from scheduled arrival time (including load-generator queueing) using nearest-rank P50/P99 on a warm page cache.
- Daemon RSS and CPU measure the daemon process only (child provider and CLI processes excluded).
- Under shared 4-core host contention in Round 3, single-round `rust-paseo` CLI network poll P99 peaked at `54.9 ms` (`logs` P99 `83.7 ms`), while every persistent WS operation stayed `≤ 27.9 ms` P99 with 100% success across all `63,060` operations.
- Benchmark harness scripts live in [`scripts/bench_high_concurrency.py`](scripts/bench_high_concurrency.py) and run strictly against isolated temporary `--home` directories and ephemeral ports.

</details>

---

## Compatibility & Providers

### Wire, Relay & Storage Compatibility

| Surface | Status | Details |
| :--- | :---: | :--- |
| **Protocol Profile** | ✅ | Tracks `@getpaseo/*` **v0.21.0** with backward compatibility for **v0.18.2** clients |
| **Hosted Web UI (`app.paseo.sh`)** | ✅ | Supports `paseo.bearer` subprotocol, direct WS, and Noise E2EE relay pairing |
| **Noise E2EE Relay** | ✅ | Byte-compatible Noise NK handshake, protected records, and `binaryCiphertext` wire frames |
| **On-Disk `~/.paseo` Layout** | ✅ | Atomic read/write for `config.json`, `daemon-keypair.json`, `local-credential`, projects, workspaces, and durable agent timelines |
| **CLI Surface** | ✅ | Drop-in `onboard`, `doctor`, `run`, `ls`, `logs`, `inspect`, `send`, `stop`, `archive`, `project`, `workspace`, `daemon` (`start`/`stop`/`restart`/`set-password`/`status`), `status`, `host`, `import`, `agent` (`--json`, `-o table\|json\|yaml`, `--tail`, `--home`, `--host`) |
| **Rust Client SDK** | ✅ | Standalone Tokio client at [`sdk/rust/`](sdk/rust/README.md) with managed directory subscriptions & automatic reconnect |

### Built-in Agent Providers

| Provider | CLI / Binary | Highlights |
| :--- | :--- | :--- |
| **Pi** (`pi`) | `pi` | JSON/RPC streaming, `--provider`/`--model`/`--thinking`, singleflight catalog cache |
| **Claude Code** (`claude`) | `claude` | Bidirectional `stream-json`, permission modes, thinking events |
| **Codex** (`codex`) | `codex` | JSON event stream adapter & session resume |
| **Google Antigravity** (`antigravity` / `agy`) | `agy` | Native NDJSON `stream-json`, `--effort`/`--mode`, session resume & singleflight `agy models` cache |
| **OpenCode** (`opencode`) | `opencode` | ACP streaming, tool approvals, session resume, `build` / `plan` and model discovery |

> **Intentional Scope Boundaries**: Voice/STT/TTS, browser automation tools, and third-party plugin marketplaces are intentionally excluded so the core daemon stays lean, predictable, and easy to audit.

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients["Clients & Control Surfaces"]
        UI["app.paseo.sh<br/>Web / Mobile UI"]
        CLI["rust-paseo CLI<br/>(~3 ms cold start)"]
        SDK["@getpaseo/client<br/>v0.21.0 / v0.18.2"]
    end

    subgraph Transport["Transport & Security"]
        RELAY["Noise NK E2EE Relay<br/>(paseo-relay)"]
        DIRECT["Direct WS / UDS<br/>(local-credential / bearer)"]
    end

    subgraph Daemon["paseo-daemon (Multi-Threaded Tokio)"]
        MGR["Sharded AgentManager<br/>& Timeline Broadcast"]
        GIT["paseo-git<br/>Bounded + Singleflight + TTL"]
        STORE["paseo-storage<br/>Sharded Index + creations/ TTL GC"]
        PTY["paseo-pty<br/>Native PTY + Ring Buffer"]
    end

    subgraph Providers["paseo-providers (Unified AgentProvider)"]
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

`rust-paseo` is structured as an 8-crate Cargo workspace:

| Crate | Responsibility |
| :--- | :--- |
| [`crates/paseo-protocol`](crates/paseo-protocol) | Core protocol schemas, client/daemon envelopes, and v0.21.0 / v0.18.2 codecs |
| [`crates/paseo-relay`](crates/paseo-relay) | Noise NK E2EE handshake, protected records, and binary/text ciphertext wire frames |
| [`crates/paseo-storage`](crates/paseo-storage) | `~/.paseo`-compatible atomic persistence, sharded in-memory index, tail timeline reader & `creations/` TTL GC |
| [`crates/paseo-git`](crates/paseo-git) | Bounded async Git / Worktree / Diff service with TTL cache and singleflight coalescing |
| [`crates/paseo-pty`](crates/paseo-pty) | Native Rust PTY manager, multi-subscriber broadcast, bounded ring replay & process-group cleanup |
| [`crates/paseo-providers`](crates/paseo-providers) | Unified `AgentProvider` trait & adapters for `pi`, `claude`, `codex`, `antigravity` (`agy`), and `opencode` |
| [`crates/paseo-daemon`](crates/paseo-daemon) | Multi-threaded Tokio WS/UDS server, sharded `AgentManager`, relay bridge & lifecycle supervisor |
| [`crates/paseo-cli`](crates/paseo-cli) | Single-binary `rust-paseo` CLI & daemon entrypoint |

---

## Installation

### Prebuilt Binaries (GitHub Releases)

Native Linux (`x86_64`, `aarch64`) release tarballs with `SHA256SUMS` are built and published automatically on every merge to `main` and every `v*` tag:

```bash
mkdir -p /tmp/rust-paseo-dl && cd /tmp/rust-paseo-dl
gh release download -R tmac010sjh/rust-paseo --pattern '*'
sha256sum -c SHA256SUMS --ignore-missing

# Extract (Linux x86_64; use linux-aarch64 on ARM64)
tar -xzf rust-paseo-linux-x86_64.tar.gz
./rust-paseo --version
```

### Local Deployment and Rollback

For production-style local installations where both the CLI and a `systemd` service share a stable `current/rust-paseo` entrypoint, use the transactional deployer [`scripts/release/deploy.py`](scripts/release/deploy.py):

```bash
# Install a downloaded release tarball (verifies SHA256, BUILD.txt, ELF arch/interpreter, and startup)
python3 scripts/release/deploy.py --root "$root" install \
  --archive "$archive" --sha256 "$checksum" --commit "$sha"
python3 scripts/release/deploy.py --root "$root" inspect
python3 scripts/release/deploy.py --root "$root" prune --keep 2
python3 scripts/release/deploy.py --root "$root" rollback
# Append --service <unit.service> --home <daemon-home> (and --user for user units)
# to restart a systemd daemon transactionally with automatic rollback on failure.
```

`current -> entry/` stays stable while `entry/rust-paseo` is atomically swapped; every transaction is audited in `<root>/deploy.jsonl`. See [Daemon Lifecycle & Operations](docs/USAGE.md#4-daemon-lifecycle--operations) for full `systemd` setup and isolated deployment regression tests.

### Build from Source

Requires a Rust toolchain with **Edition 2024** support (`rustc >= 1.85`):

```bash
git clone https://github.com/tmac010sjh/rust-paseo.git
cd rust-paseo
cargo build --locked --release -p paseo-cli --bin rust-paseo
./target/release/rust-paseo --help
```

---

## Quick Start

> **Looking for the complete manual?** Read the **[Detailed Usage Guide (`docs/USAGE.md`)](docs/USAGE.md)** ([简体中文详细文档](docs/USAGE.zh-CN.md)) for full CLI reference, `onboard` & Noise E2EE pairing, `config.json`, authentication & passwords, Git worktree workflows, `systemd` deployment, environment variables, `doctor` diagnostics, and the Rust SDK.

### 1. Start an Isolated Daemon (Preview Without Touching `~/.paseo`)

Use `onboard` to initialize an isolated home directory, configure `config.json`, and start the daemon on a separate loopback port (`6768`, leaving any existing `~/.paseo` on `6767` untouched):

```bash
# Local-only preview (no external relay)
rust-paseo onboard --home /tmp/paseo-dev --listen 127.0.0.1:6768 --no-relay

# Or enable Noise E2EE relay pairing for app.paseo.sh (prints pairing URL & QR code)
# rust-paseo onboard --home /tmp/paseo-dev --listen 127.0.0.1:6768 --relay
```

Prefer running the daemon in the foreground in a dedicated terminal?

```bash
rust-paseo --home /tmp/paseo-dev daemon start --foreground --listen 127.0.0.1:6768
```

### 2. Verify Status & Run Diagnostics

```bash
rust-paseo --home /tmp/paseo-dev status
rust-paseo --home /tmp/paseo-dev doctor
```

### 3. Register a Project & Drive an Agent

```bash
# Register a repository and launch a detached agent (providers: pi, claude, codex, antigravity/agy, opencode)
rust-paseo --home /tmp/paseo-dev project create /path/to/your/repo
AGENT_ID=$(rust-paseo --home /tmp/paseo-dev run "Summarize this repository structure" \
  --provider pi \
  --cwd /path/to/your/repo \
  --no-wait -q)

# Inspect status, stream timeline logs, send a follow-up, then stop & archive
rust-paseo --home /tmp/paseo-dev ls
rust-paseo --home /tmp/paseo-dev inspect "$AGENT_ID"
rust-paseo --home /tmp/paseo-dev logs "$AGENT_ID" --tail 20
rust-paseo --home /tmp/paseo-dev send "$AGENT_ID" "Now list the main entrypoints"
rust-paseo --home /tmp/paseo-dev stop "$AGENT_ID"
rust-paseo --home /tmp/paseo-dev archive "$AGENT_ID"

# Shut down the preview daemon when finished
rust-paseo --home /tmp/paseo-dev daemon stop
```

### 4. Safe Drop-In Migration from Node Paseo

1. Back up your existing `~/.paseo` directory (`cp -a ~/.paseo ~/.paseo.backup`).
2. Validate your providers and `app.paseo.sh` pairing against an isolated port (`--home /tmp/paseo-preview --listen 127.0.0.1:6768`) before cutting over.
3. Stop the Node Paseo daemon and start `rust-paseo --home ~/.paseo daemon start --listen 127.0.0.1:6767`—existing `daemon-keypair.json`, `local-credential`, projects, workspaces, and agent histories remain intact.

---

## Documentation

| Document | Description |
| :--- | :--- |
| **[Detailed Usage Guide (`docs/USAGE.md`)](docs/USAGE.md)** | Complete guide: installation, `--home`/`--host` targeting, `onboard` pairing, daemon & `systemd` ops, auth & passwords, agent/worktree workflows, `config.json`, env vars, `doctor` & troubleshooting |
| **[详细使用文档 (`docs/USAGE.zh-CN.md`)](docs/USAGE.zh-CN.md)** | Full Simplified Chinese usage documentation |
| **[Rust Client SDK (`sdk/rust/README.md`)](sdk/rust/README.md)** | Standalone Tokio `paseo-client` SDK reference and verification workflow |

---

## Continuous Integration & Releases

- **CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))**: Runs `cargo fmt --check`, strict `cargo clippy --workspace --all-targets -- -D warnings`, workspace unit tests, and core CLI/Daemon integration tests on every push and pull request.
- **[Release candidates](.github/workflows/candidate-release.yml)**: Standard GitHub-hosted Linux runners build x86_64 and aarch64 archives. Native runners download those exact archives for full regression, smoke and load tests. Missing or failed checks withdraw the candidate without changing Latest. Publication requires all checks and an enabled release switch; packages are never rebuilt for promotion.

---

## Acknowledgements & Disclaimer

`rust-paseo` is an independent community Rust reimplementation inspired by and built for wire/storage compatibility with [Paseo (`getpaseo/paseo`)](https://github.com/getpaseo/paseo). It is not officially affiliated with or endorsed by Paseo.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [`NOTICE`](NOTICE) for attribution and third-party notices.

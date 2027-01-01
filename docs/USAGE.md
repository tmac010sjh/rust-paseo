# `rust-paseo` Usage Guide

<p>
  <strong>English</strong> &nbsp;|&nbsp; <a href="./USAGE.zh-CN.md">简体中文</a> &nbsp;·&nbsp;
  <a href="../README.md">Back to README</a>
</p>

This guide covers everything needed to install, configure, run, pair, operate, and troubleshoot `rust-paseo`—a pure-Rust, high-concurrency, wire-compatible implementation of the Paseo daemon, Noise NK E2EE relay transport, and CLI.

## Table of Contents

1. [Installation & Binaries](#1-installation--binaries)
2. [Targeting, Transports & Global Options](#2-targeting-transports--global-options)
3. [First-Time Setup & Pairing (`onboard`)](#3-first-time-setup--pairing-onboard)
4. [Daemon Lifecycle & Operations](#4-daemon-lifecycle--operations)
5. [Authentication, Passwords & Noise E2EE Relay](#5-authentication-passwords--noise-e2ee-relay)
6. [Managing Projects, Agents, Workspaces & Hosts](#6-managing-projects-agents-workspaces--hosts)
7. [Configuration (`config.json`), On-Disk Layout & Environment Variables](#7-configuration-configjson-on-disk-layout--environment-variables)
8. [Diagnostics (`doctor`), Migration & Troubleshooting](#8-diagnostics-doctor-migration--troubleshooting)
9. [Rust Client SDK (`paseo-client`)](#9-rust-client-sdk-paseo-client)

---

## 1. Installation & Binaries

### Option A: Prebuilt Linux Binaries (GitHub Releases)

Prebuilt native archives for Linux `x86_64` and `aarch64` are published with `SHA256SUMS` on [GitHub Releases](https://github.com/tmac010sjh/rust-paseo/releases/latest):

```bash
mkdir -p /tmp/rust-paseo-dl && cd /tmp/rust-paseo-dl
gh release download -R tmac010sjh/rust-paseo --pattern '*'
sha256sum -c SHA256SUMS --ignore-missing

# Pick the archive matching your CPU architecture:
#   x86_64:  rust-paseo-linux-x86_64.tar.gz
#   aarch64: rust-paseo-linux-aarch64.tar.gz
tar -xzf rust-paseo-linux-x86_64.tar.gz
./rust-paseo --version
```

To install onto your `PATH` (optional):

```bash
install -m 0755 ./rust-paseo ~/.local/bin/rust-paseo
# Optional drop-in alias if you do not have Node Paseo installed:
# ln -sf ~/.local/bin/rust-paseo ~/.local/bin/paseo
```

### Option B: Build from Source

Requires a Rust toolchain with **Edition 2024** support (`rustc >= 1.85`):

```bash
git clone https://github.com/tmac010sjh/rust-paseo.git
cd rust-paseo

# Single-binary CLI + embedded daemon (recommended)
cargo build --locked --release -p paseo-cli --bin rust-paseo
./target/release/rust-paseo --version

# Optional: enable mimalloc global allocator
cargo build --locked --release -p paseo-cli --bin rust-paseo --features mimalloc

# Optional: standalone daemon binary (for custom supervisor / systemd setups)
cargo build --locked --release -p paseo-daemon --bin paseo-daemon
```

| Binary | Crate | Typical Use |
| :--- | :--- | :--- |
| `rust-paseo` | `paseo-cli` | All-in-one CLI and embedded daemon (`daemon start`, `onboard`, `run`, `ls`, `logs`, etc.) |
| `paseo-daemon` | `paseo-daemon` | Standalone foreground daemon binary with explicit binary path and worker-thread flags |

---

## 2. Targeting, Transports & Global Options

Every `rust-paseo` command resolves a single target daemon before making any network or disk calls.

### Target Resolution Precedence

1. Explicit `--home <path>` (local daemon directory; `~` is expanded).
2. Explicit `--host <endpoint>` (remote or explicit daemon endpoint).
3. Environment variables `PASEO_HOME` or `PASEO_HOST`.
4. Default local home: `~/.paseo`.

> **Conflict safety**: Passing both `--home` and `--host` (or setting both `PASEO_HOME` and `PASEO_HOST` without an explicit flag) fails fast with `TARGET_AMBIGUOUS`. Duplicate `--home` or `--host` flags with differing values also fail fast.
>
> **Local-only operations**: `onboard`, `daemon start`, `daemon stop`, `daemon restart`, and `daemon set-password` require a local `--home` (`--host` is rejected).

### Supported Transports

- **Local `--home`**: Reads `<home>/paseo.pid`, prefers the published Unix domain socket when available, and falls back to the loopback WebSocket listener (`127.0.0.1:<port>`).
- **Explicit `--host`**: Accepts Unix socket paths (`/path/to/socket` or `unix:///path/to/socket`) and plaintext WebSocket / TCP endpoints (`ws://host:port/ws`, `tcp://host:port`, `host:port`).

### Global Flags

All global flags can be placed before or after the subcommand:

| Flag | Description |
| :--- | :--- |
| `--home <PATH>` | Select a local daemon home directory (default: `~/.paseo`) |
| `--host <ENDPOINT>` | Connect directly to an explicit daemon endpoint |
| `--json` | Shorthand for `--format json` |
| `-o, --format <FORMAT>` | Output format: `table` (default, alias `cli`), `json`, or `yaml` |
| `-q, --quiet` | Minimal output (IDs only where applicable) |
| `--no-headers` | Omit column headers in table output |
| `--no-color` | Disable colored output |
| `-v, --version` | Print version information |
| `-h, --help` | Print command help |

---

## 3. First-Time Setup & Pairing (`onboard`)

`rust-paseo onboard` writes/updates `<home>/config.json`, starts (or hot-reloads/restarts) the local daemon, and prints pairing instructions for [`app.paseo.sh`](https://app.paseo.sh).

### Local-Only Preview (No Relay)

Ideal for trying `rust-paseo` in an isolated directory without touching `~/.paseo` or connecting to any external relay:

```bash
rust-paseo onboard --home /tmp/paseo-dev --listen 127.0.0.1:6768 --no-relay
```

### Standard Setup with Noise E2EE Relay Pairing

Enables the Noise NK end-to-end encrypted relay and outputs a pairing link (and terminal QR code when stdout is a wide-enough TTY):

```bash
rust-paseo onboard --home ~/.paseo --port 6767 --relay
```

Or obtain machine-readable pairing output for automation:

```bash
rust-paseo onboard --home /tmp/paseo-dev --port 0 --relay --json
```

### `onboard` Options Reference

| Flag | Description |
| :--- | :--- |
| `--listen <ADDR>` | Loopback listen address, e.g. `127.0.0.1:6768` (conflicts with `--port`) |
| `--port <PORT>` | Loopback port on `127.0.0.1`; `0` picks an ephemeral available port (conflicts with `--listen`) |
| `--relay` | Enable Noise E2EE relay pairing in `config.json` |
| `--no-relay` | Disable relay pairing in `config.json` |
| `--no-mcp` | Disable the daemon Agent MCP HTTP endpoint |
| `--hostnames <HOSTS>` | Comma-separated allowed hostnames (e.g. `myhost,.example.com`) or `true` for any |
| `--timeout <SECONDS>` | Maximum time to wait for daemon readiness (default: `600`) |
| `--voice <MODE>` | Voice config flag stored in `config.json`: `ask` (default), `enable`, or `disable` |

> **Idempotent reruns**: If `config.json` did not change, `onboard` does not rewrite the file (preserving mtime, inode, and daemon identity). If the daemon is already running, `onboard` requests a live `daemon.config.reload` and only restarts the daemon if changed fields require a restart.
>
> **Security note**: Treat the printed pairing URL like a password—anyone holding it can pair a client to your daemon.

---

## 4. Daemon Lifecycle & Operations

### Managing the Daemon with `rust-paseo daemon`

```bash
# Start in background (writes PID/socket metadata to <home>/paseo.pid and JSON logs to <home>/daemon.log)
rust-paseo --home ~/.paseo daemon start --listen 127.0.0.1:6767

# Start in foreground (ideal for systemd or terminal debugging)
rust-paseo --home ~/.paseo daemon start --foreground --listen 127.0.0.1:6767

# Check status (top-level `status` is equivalent to `daemon status`)
rust-paseo --home ~/.paseo status
rust-paseo --home ~/.paseo daemon status --json

# Graceful stop (optional --keep-terminals preserves attached PTY sessions; --force escalates)
rust-paseo --home ~/.paseo daemon stop
rust-paseo --home ~/.paseo daemon stop --timeout 15 --kill-timeout 3 --keep-terminals

# Graceful restart (optionally switching listen address)
rust-paseo --home ~/.paseo daemon restart --listen 127.0.0.1:6767
```

Key flags:

| Subcommand | Flags |
| :--- | :--- |
| `daemon start` | `--listen <LOOPBACK_ADDR>` (default `127.0.0.1:0`), `--foreground`, `--timeout <SECONDS>` (default `600`) |
| `daemon stop` | `--timeout <SECONDS>` (default `15`), `--kill-timeout <SECONDS>` (default `3`), `--force`, `--keep-terminals` |
| `daemon restart` | `--listen <LOOPBACK_ADDR>`, `--timeout <SECONDS>` (default `15`), `--kill-timeout <SECONDS>` (default `3`), `--force` |
| `daemon set-password` | `--remove` (clears password without prompting) |
| `daemon status` | Global format flags (`--json`, `-o yaml`, etc.) |

### Standalone `paseo-daemon` Binary

When running the standalone daemon executable directly:

```bash
paseo-daemon \
  --home /home/user/.paseo \
  --listen 127.0.0.1:6767 \
  --unix-socket /home/user/.paseo/paseo.sock \
  --worker-threads 4 \
  --pi-binary /usr/local/bin/pi \
  --claude-binary /usr/local/bin/claude \
  --codex-binary /usr/local/bin/codex
```

Optional flags: `--mcp-listen 127.0.0.1:<port>`, `--worker-threads <1..256>` (default `4`). Both `--home` and `--unix-socket` must be absolute paths, and `--listen` / `--mcp-listen` must be loopback addresses.

### Running Under `systemd` + Transactional Local Deployment

You can run `rust-paseo` as a user or system `systemd` service pointing at a stable symlinked entrypoint:

```ini
[Unit]
Description=rust-paseo daemon
After=network-online.target

[Service]
Type=simple
ExecStart=/opt/rust-paseo/current/rust-paseo --home /home/ubuntu/.paseo daemon start --foreground --listen 127.0.0.1:6767
Restart=on-failure
RestartSec=2
Environment=PASEO_MAX_PROVIDER_PROCESSES=64

[Install]
WantedBy=default.target
```

For safe, verified binary upgrades and rollbacks of `current/rust-paseo`, use [`scripts/release/deploy.py`](../scripts/release/deploy.py):

```bash
# Install a downloaded release tarball (verifies SHA256, BUILD.txt, ELF arch/interpreter, and startup probe)
python3 scripts/release/deploy.py --root /opt/rust-paseo install \
  --archive /tmp/rust-paseo-dl/rust-paseo-linux-x86_64.tar.gz \
  --sha256 "<sha256-from-SHA256SUMS>" \
  --commit "<40-char-commit-sha>"

# Optional: restart a systemd unit as part of install/rollback
# Add: --service rust-paseo.service --home /home/ubuntu/.paseo [--user]

# Inspect active deployment, prune old versions (keeping current + previous), or roll back
python3 scripts/release/deploy.py --root /opt/rust-paseo inspect
python3 scripts/release/deploy.py --root /opt/rust-paseo prune --keep 2
python3 scripts/release/deploy.py --root /opt/rust-paseo rollback
```

`deploy.py` keeps `current -> entry/` stable and atomically swaps `entry/rust-paseo`, logs every transaction to `<root>/deploy.jsonl`, protects both current and previous versions during pruning, and restores the prior verified binary if a restart fails.

---

## 5. Authentication, Passwords & Noise E2EE Relay

### Admission Modes

`rust-paseo` supports two session admission modes configured under `daemon.auth.mode` in `config.json`:

1. **`localCredential` (default)**: Authenticates local CLI/SDK sessions with the 43-character token stored in `<home>/local-credential` (auto-generated on first boot, verified in constant time).
2. **`nodeCompatible`**: Compatible with `app.paseo.sh` password login (bcrypt hash in `daemon.auth.password` or `PASEO_PASSWORD` environment variable) while still accepting `local-credential` for trusted local clients.

### Managing the Daemon Password

```bash
# Interactive TTY prompt (input hidden, confirmed twice, max 72 bytes for bcrypt)
rust-paseo --home ~/.paseo daemon set-password

# Remove the persisted daemon password
rust-paseo --home ~/.paseo daemon set-password --remove
```

- If the daemon is running and supports live password management, the update applies immediately and disconnects invalidated sessions.
- If the daemon is stopped, the bcrypt hash is written atomically to `<home>/config.json` and takes effect on next start.
- If `PASEO_PASSWORD` is set in the daemon's environment under `nodeCompatible` mode, it overrides the config file password at runtime (live `set-password` returns `PASSWORD_MANAGED_BY_ENV`).
- When authenticating a remote CLI call against a password-protected daemon, supply `PASEO_PASSWORD` in the CLI environment; credential values are never accepted as CLI arguments or printed in diagnostics.

### Noise NK E2EE Relay

When `daemon.relay.enabled` is `true`, the daemon maintains an outbound WebSocket control/data bridge to the relay server (default `relay.paseo.sh:443` over TLS). All payloads are end-to-end encrypted with Noise NK using `<home>/daemon-keypair.json`, so the relay only forwards opaque ciphertext frames.

---

## 6. Managing Projects, Agents, Workspaces & Hosts

> **Compatibility alias**: All core agent commands (`run`, `ls`, `logs`, `inspect`, `send`, `stop`, `archive`, `import`) are also available under `rust-paseo agent <subcommand>` (e.g. `rust-paseo agent ls`).

### 6.1 Projects

```bash
# Register a local directory as a project
rust-paseo project create /path/to/repo

# List registered projects
rust-paseo project ls
rust-paseo project ls --json

# Unregister a project by ID
rust-paseo project delete <project-id>
```

### 6.2 Starting an Agent (`run`)

Supported `--provider` values:
- `pi` (Pi CLI)
- `claude` (Claude Code CLI)
- `codex` (Codex CLI)
- `antigravity` or `agy` (Google Antigravity CLI)
- `opencode` (OpenCode CLI, tested with 1.19.6)

Put `opencode` on the daemon's PATH. Rust Paseo stores OpenCode configuration, sign-in and sessions under `provider-home` in the selected `--home`. If needed, run `opencode auth login` in the same environment. Use a full ID from `opencode models` or omit `--model` for the default. Choose `build` (default) or `plan`. Approve individual tool requests in the Paseo client.

```bash
paseo_dir="$HOME/.paseo"
(
  export HOME="$paseo_dir/provider-home"
  export XDG_CONFIG_HOME="$HOME/.config" XDG_DATA_HOME="$HOME/.local/share"
  export XDG_CACHE_HOME="$HOME/.cache" XDG_STATE_HOME="$HOME/.local/state"
  opencode models
)
rust-paseo --home "$paseo_dir" run "Review this project" --provider opencode --mode plan
```


You can pass `--provider <provider>` with `--model <model>`, or use the shorthand `--provider <provider>/<model>`:

```bash
# Run synchronously and wait for the agent to finish
rust-paseo run "Summarize the test failures in crates/paseo-git" \
  --provider pi \
  --model claude-sonnet-4-5 \
  --thinking medium \
  --cwd /path/to/repo

# Start detached in the background (-d / --no-wait) and capture the agent ID (-q)
AGENT_ID=$(rust-paseo run "Implement feature X and run unit tests" \
  --provider claude \
  --title "Feature X" \
  --label team=core \
  --label ticket=42 \
  --env RUST_LOG=info \
  --no-wait -q)
```

#### Structured Output & Attachments

```bash
# Enforce a JSON Schema on the final response (requires waiting; cannot combine with --no-wait)
rust-paseo run "Return a JSON summary of open TODOs" \
  --provider codex \
  --wait-timeout 2m \
  --output-schema ./schema.json \
  --json

# Attach one or more images
rust-paseo run "Inspect this UI screenshot" \
  --provider agy \
  --image ./screenshot.png
```

#### Git Worktree Isolation

Create an isolated Git worktree automatically when launching an agent:

```bash
# Branch off a base branch into a new worktree
rust-paseo run "Refactor storage index" \
  --provider pi \
  --cwd /path/to/repo \
  --new-workspace worktree \
  --worktree-mode branch-off \
  --base main \
  --new-branch feat/storage-index \
  --worktree-slug storage-index \
  --no-wait

# Check out an existing branch into a worktree
rust-paseo run "Review branch changes" \
  --provider claude \
  --cwd /path/to/repo \
  --new-workspace worktree \
  --worktree-mode checkout-branch \
  --branch fix/ws-reconnect

# Check out a pull request into a worktree
rust-paseo run "Review PR #128" \
  --provider codex \
  --cwd /path/to/repo \
  --new-workspace worktree \
  --worktree-mode checkout-pr \
  --pr-number 128 \
  --forge github
```

Full `run` flags: `--provider`, `--model`, `--thinking`, `--mode`, `--title` (alias `--name`), `--cwd`, `--workspace <id>`, `--new-workspace <local|worktree>`, `--worktree <slug>`, `--worktree-mode <branch-off|checkout-branch|checkout-pr>`, `--worktree-slug <slug>`, `--new-branch <name>`, `--base <branch>`, `--branch <name>`, `--pr-number <n>`, `--forge <name>`, `--image <path>` (repeatable), `--env KEY=VALUE` (repeatable), `--label KEY=VALUE` (repeatable), `-d/--no-wait` (aliases `--background`, `--detach`), `--wait-timeout <duration>` (e.g. `500ms`, `30s`, `5m`, `1h`), `--output-schema <path-or-json>`.

### 6.3 Listing, Inspecting & Streaming Logs

Agent IDs accept either the full ID or a unique prefix.

```bash
# List active agents
rust-paseo ls

# Include archived, global, or background agents; filter by label or thinking level
rust-paseo ls --all --global --background --label team=core --json

# Inspect full metadata & status of an agent
rust-paseo inspect <agent-id>
rust-paseo inspect <agent-id> --json

# Read the last 50 timeline events
rust-paseo logs <agent-id> --tail 50

# Follow live timeline events, filtered by timestamp or text
rust-paseo logs <agent-id> --follow --since 2026-12-25T00:00:00Z --filter error
```

### 6.4 Sending Follow-Ups, Stopping, Archiving & Importing

`send --no-wait` waits for daemon acknowledgement and skips waiting for the agent to finish. Connection, lookups and acknowledgement share a 25-second budget. The CLI does not retry automatically.

- On compatible daemons, if provider startup is still pending after at most 20 seconds, the CLI can return `admitted` (saved to the timeline) or `queued` (saved to the queue) with a `messageId`. Check the queue and timeline for that ID to see whether startup succeeded. Do not resend on the strength of a pending startup alone.
- `SEND_ADMISSION_TIMEOUT` means this request expired before the daemon admitted the message. The error identifies the stage, such as `agent_lock` or `process_admission`.
- If `SEND_ACK_TIMEOUT` includes a `messageId`, delivery is uncertain. A `queue_write` or `timeline_write` may finish after the CLI exits. Check the agent's queue and timeline for that ID before resending.

When the daemon reaches the acknowledgement deadline, look for `agent_send_ack` in `daemon.log`. Match the agent and request IDs, then check the phase, time in that phase (`phase_ms`), total elapsed time (`elapsed_ms`) and outcome. After saving the message, the daemon may still be saving provider session information (`resume_write`), submitting the prompt to the provider adapter (`prompt_submit`), waiting for first-turn confirmation (`first_turn`), or recording the confirmation (`confirmation_write`). If startup already failed and cleanup is pending (`failure_cleanup`), the CLI reports that failure.

If work continues past the deadline, the daemon keeps the agent lock. Match subsequent events to `agent_send_ack` by agent ID and request ID. A request withdrawn while waiting for the lock has no follow-up event.

- If the send is still pending after 30 seconds, `agent_send_pending` records the current phase and its duration once. The daemon measures this interval from dispatch. A caller's timeout may start earlier, during connection or lookup. Logging this event leaves the send running without a second reply.
- When the work finishes, `agent_send_finished` reports the longest phase and its full duration (`phase`, `phase_ms`), total send time (`elapsed_ms`) and final outcome. An `accepted` send can still have a running agent.

If a later `stop` waits at `agent_lock`, compare its timestamps with the send events for the same agent. Each command has its own request ID. On older daemons that log only `agent_stop`, the lock wait alone cannot identify which step delayed the send.

- For a direct send, the daemon waits for process capacity (`process_admission`) before saving the message. After saving it, the daemon prepares the provider (`provider_prepare`), including checking Pi's session file. At `startup_queue` the message is already durable and the daemon is waiting for a startup slot. It has yet to launch the new process.
- A new session uses `provider_handshake` and a restored session uses `resume_handshake`. These phases include process startup and the initial exchange, such as Pi's `get_state` or Codex's `thread/resume`.
- `session_validation` covers checks after the handshake, including Pi session identity and file validation. If the daemon detects a failure before the acknowledgement deadline, the CLI reports it even while the daemon is still closing the session.
- During `prompt_submit`, Pi may still be writing to the process pipe, or the Codex adapter may still be queuing the command. Once that write or enqueue completes, the daemon enters `first_turn` to wait for provider confirmation.

```bash
# Send a follow-up prompt (positional, --prompt, or --prompt-file)
rust-paseo send <agent-id> "Now add regression tests for the edge case"
rust-paseo send <agent-id> --prompt-file ./next-step.md --behavior steer --no-wait

# Supported --behavior modes: queue | steer | interrupt
rust-paseo send <agent-id> "Stop and focus on the failing test" --behavior interrupt

# Stop a single agent, all agents in a directory, or all running agents
rust-paseo stop <agent-id>
rust-paseo stop --cwd /path/to/repo
rust-paseo stop --all

# Archive a completed/stopped agent (use --force to archive even if active)
rust-paseo archive <agent-id>
rust-paseo archive <agent-id> --force

# Import an existing external provider session into Paseo
rust-paseo import <external-session-id> --provider claude --cwd /path/to/repo --label imported=true
```

### 6.5 Workspaces & Remote Hosts

```bash
# List and archive workspaces
rust-paseo workspace ls
rust-paseo workspace ls --background --json
rust-paseo workspace archive <workspace-id>

# Manage saved remote host registrations
rust-paseo host ls
rust-paseo host add ws://127.0.0.1:6768/ws --label dev-box --meta env=staging
rust-paseo host inspect <registration-id>
rust-paseo host update <registration-id> --label prod-preview --meta region=us
rust-paseo host disable <registration-id>
rust-paseo host enable <registration-id>
rust-paseo host rm <registration-id>
```

---

## 7. Configuration (`config.json`), On-Disk Layout & Environment Variables

### Annotated `<home>/config.json`

```json
{
  "version": 1,
  "app": {
    "baseUrl": "https://app.paseo.sh"
  },
  "daemon": {
    "listen": "127.0.0.1:6767",
    "hostnames": ["myhost.local"],
    "cors": {
      "allowedOrigins": ["https://app.paseo.sh"]
    },
    "auth": {
      "mode": "localCredential"
    },
    "relay": {
      "enabled": true,
      "endpoint": "relay.paseo.sh:443",
      "publicEndpoint": "relay.paseo.sh:443",
      "useTls": true,
      "publicUseTls": true,
      "requireProtectedSecurity": false
    },
    "mcp": {
      "enabled": true
    }
  },
  "features": {
    "dictation": { "enabled": false },
    "voiceMode": { "enabled": false }
  }
}
```

- Set `daemon.auth.mode` to `"nodeCompatible"` (with `daemon.auth.password` bcrypt hash managed via `daemon set-password`, or `PASEO_PASSWORD`) when connecting from `app.paseo.sh` with a password.
- Custom relay servers can override `daemon.relay.endpoint` / `publicEndpoint` (`host:port`) and `useTls` / `publicUseTls`.

### On-Disk `<home>` Layout (`~/.paseo`)

`rust-paseo` uses an atomic, `~/.paseo`-compatible directory layout:

| Path | Purpose |
| :--- | :--- |
| `config.json` | Daemon, relay, auth, CORS, and app configuration (`0600`) |
| `local-credential` | Auto-generated 43-character token for local CLI/SDK auth |
| `daemon-keypair.json` | Persistent Noise NK keypair for E2EE relay identity |
| `server-id` | Stable daemon server identifier |
| `paseo.pid` / `paseo.pid.lock` | Active daemon ownership record (PID, listen address, Unix socket path, boot/start identity) |
| `daemon.log` | Structured JSON lifecycle log managed by the daemon log worker |
| `projects/`, `workspaces/`, `agents/` | Persisted project/workspace registries, agent records, and append-only timeline logs |
| `creations/` | Idempotent creation claim records (automatically cleaned by built-in TTL GC) |

### Environment Variables Reference

| Variable | Scope | Default / Bounds | Description |
| :--- | :--- | :--- | :--- |
| `PASEO_HOME` | CLI | `~/.paseo` | Default local daemon home directory |
| `PASEO_HOST` | CLI | — | Default explicit daemon endpoint (conflicts with `PASEO_HOME` unless overridden by `--home`/`--host`) |
| `PASEO_PASSWORD` | Daemon & CLI | — | Daemon: overrides password in `nodeCompatible` mode. CLI: supplies password for password-protected daemons |
| `PASEO_MAX_PROVIDER_PROCESSES` | Daemon | `64` (`1..=256`) | Maximum concurrent running provider subprocesses |
| `PASEO_MAX_PROVIDER_STARTUPS` | Daemon | `4` (`1..=256`) | Maximum concurrent provider startup handshakes in flight |
| `PASEO_PROVIDER_STARTUP_TIMEOUT_SECS` | Daemon | `45` (`5..=300`) | Timeout in seconds for a provider process to complete startup handshake |
| `PASEO_AGENT_ID` | CLI (nested agent) | — | Identifies the calling agent when a running agent invokes `rust-paseo` |
| `PASEO_WORKSPACE_ID` | CLI (nested agent) | — | Default workspace context when invoked from inside a managed agent |

---

## 8. Diagnostics (`doctor`), Migration & Troubleshooting

### Running `doctor`

`rust-paseo doctor` performs read-only checks without modifying state and exits non-zero if any check reports `error`:

```bash
# Full local + live daemon + relay diagnostics
rust-paseo --home ~/.paseo doctor

# Offline check only (skips daemon connection & relay checks)
rust-paseo --home ~/.paseo doctor --offline --json
```

Checks performed:
- `home`: Directory existence, read/write permissions (warns on group/world-writable modes), and JSON validity of `config.json` and `daemon-keypair.json`.
- `processes`: Verifies `<home>/paseo.pid` ownership identity and liveness (detects stale PID records).
- `disk`: Checks available filesystem space (warns below `1 GiB` or `< 5%` free).
- `providers`: Scans `PATH` for executable provider CLIs (`pi`, `claude`, `codex`).
- `daemon`: Connects and completes protocol handshake with the target daemon.
- `relay`: Reports live relay connection state from the daemon.

### Safe Migration from Node Paseo

1. **Back up** your existing `~/.paseo`:
   ```bash
   cp -a ~/.paseo ~/.paseo.backup-$(date +%Y%m%d)
   ```
2. **Dry-run in isolation** on a separate port and temporary home:
   ```bash
   rust-paseo onboard --home /tmp/paseo-preview --listen 127.0.0.1:6768 --no-relay
   rust-paseo --home /tmp/paseo-preview doctor
   rust-paseo --home /tmp/paseo-preview daemon stop
   ```
3. **Cut over**: Stop your existing Node Paseo daemon, then start `rust-paseo` against `~/.paseo`:
   ```bash
   rust-paseo --home ~/.paseo daemon start --listen 127.0.0.1:6767
   rust-paseo --home ~/.paseo doctor
   ```
   Existing `daemon-keypair.json`, `local-credential`, projects, workspaces, and agent timelines are preserved automatically.
4. **Rollback if needed**: Stop `rust-paseo` (`rust-paseo --home ~/.paseo daemon stop`) and restart Node Paseo, or restore `~/.paseo.backup-*`.

### Common Error Codes & Fixes

| Error Code | Cause | Resolution |
| :--- | :--- | :--- |
| `TARGET_AMBIGUOUS` | Both `--home` and `--host` (or `PASEO_HOME` and `PASEO_HOST`) are set | Pass only one target selector explicitly |
| `DAEMON_NOT_RUNNING` | No active daemon published in `<home>/paseo.pid` | Start it with `rust-paseo --home <path> daemon start` |
| `INVALID_LISTEN` / `ONBOARD_INVALID_LISTEN` | Non-loopback bind address supplied (e.g. `0.0.0.0:6767`) | Bind to a loopback address (`127.0.0.1:<port>` or `[::1]:<port>`) and use Noise E2EE Relay or SSH tunneling for remote access |
| `AUTH_REQUIRED` / `AUTH_FAILED` | Missing or invalid credential / password | Verify `<home>/local-credential` permissions or set `PASEO_PASSWORD` for password-protected daemons |
| `PASSWORD_MANAGED_BY_ENV` | `daemon set-password` called while daemon uses `PASEO_PASSWORD` | Unset `PASEO_PASSWORD` in the daemon environment and restart, or update the env var directly |
| `TRANSPORT_UNSUPPORTED` | Unsupported URL scheme passed to `--host` | Use a Unix socket path, `ws://`, `tcp://`, or `host:port` |

---

## 9. Rust Client SDK (`paseo-client`)

This repository also includes a standalone Tokio Rust client SDK at [`sdk/rust/`](../sdk/rust/README.md) targeting the `paseo-protocol` v0.21.0 contract, with managed directory subscriptions (`Directory::Workspaces`, `Directory::Agents`), automatic reconnect backoff, and bounded RPC concurrency:

```rust
use paseo_client::{Client, Config, Directory, Event};
use serde_json::json;
use std::{net::SocketAddr, time::Duration};

async fn inspect(addr: SocketAddr, token: &str) -> paseo_client::Result<()> {
    let config = Config::new(addr).with_local_credential(token);
    let (client, mut events) = Client::connect_watching(config, Directory::Workspaces).await?;
    if let Some(Event::Snapshot(page)) = events.recv().await {
        println!("Workspaces on first page: {}", page["entries"].as_array().unwrap().len());
    }
    let projects = client
        .rpc(json!({"type": "project.list.request"}), Duration::from_secs(5))
        .await?;
    println!("Projects: {}", projects["projects"].as_array().unwrap().len());
    client.close().await;
    Ok(())
}
```

See [`sdk/rust/README.md`](../sdk/rust/README.md) for complete SDK semantics, reconnect guarantees, and verification instructions.

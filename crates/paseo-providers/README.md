# Pi, Claude and Codex Providers

The integrated crate keeps both session APIs. Pi uses `AgentProvider` / `PiProvider` and the root `ProviderEvent` / `ProviderError`. Claude and Codex use `ProviderRegistry` / `SessionHandle` and `contract::{ProviderEvent, ProviderError, Result}`; root aliases are `CodecEvent`, `CodecError`, and `CodecResult`. Import `paseo_providers::contract::*` when implementing a `Codec`. `ProviderRegistry::new()` registers Claude and Codex; Pi remains available through `PiProvider`. Daemon routing must select the matching session contract. See [core PRD §6](../../docs/prd/rust-paseo-core.md) and [Claude/Codex usage](validation/README.md).

The `provider_coexistence` integration test runs all three mock providers in one process and checks that closing one leaves the others usable.

## Pi Provider

Implements [`rp-2a-provider-pi`](../../docs/prd/rp-2a-provider-pi.md). `AgentProvider` is `Send + Sync`; a shared `PiProvider` owns the executable, fixed catalog environment, limits and Singleflight cache.

`start_session(config)` runs one prompt in JSON or RPC mode. Consume `recv()` (internal events) **or** `recv_protocol_event()` (official `paseo_protocol::AgentStreamEvent`) until `None`, then call `wait()`. `cancel()` is idempotent, `close()` cancels and waits, and dropping the handle starts cleanup. A full queue cannot prevent cancellation or lose the unique terminal.

`open_session(config)` opens a persistent RPC actor without submitting `config.prompt`. Its `send(text)` returns a `PiTurn`, which has the same two stream receivers. Consume each turn before sending the next; overlapping sends return an error. `steer(text)` sends an active-turn correction. `interrupt()` aborts that turn and retains a cooperative Pi process for the next send. Unanswered RPCs or aborts that never settle time out and reclaim the process. Prompt rejection and handled commands (`agentInvoked: false`) finish their turn and allow another send. `control()` returns a cloneable control handle so a stream consumer can run concurrently with inspect/steer/close. `close()` and owner Drop always shut down the process group, including when the event queue is full. Dropping an unfinished turn also ends the session to prevent abandoned model work. Control acknowledgements share Pi stdout with streaming data, so a saturated consumer must drain for RPC replies; close uses an independent signal.

`inspect().await` refreshes actual RPC `get_state` and returns the formal `AgentSnapshotRuntimeInfo`. `runtime_info()` is a local snapshot. Provider/model/thinking reflect Pi's response, including `pi / xc/gpt-6.1-sol / max`, rather than requested options. `resume_config()` exports caller-owned launch configuration when an explicit `session_file` is configured; reopen it with the same isolated home to resume. The daemon owns durable Paseo records and routing; this crate never accesses production Paseo storage. A no-session launch cannot produce a persistence handle.

`PiProtocolAdapter` converts internal text/thinking/tool/error/end events to official timeline/turn events. Its fixed `pi` timeline envelope is constructed directly; each concrete payload still goes through the formal schema decoder. Dispatching by item type avoids repeated validation through nested envelope/untagged-union layers. Tool results and partial outputs update the original callId. Builtin argument validation, read/bash/write/edit (array and legacy forms), find/grep/ls, unknown tool JSON and missing-vs-null fields match the v0.18.2 Oracle. Persistent streams include turnId and turn_started. Pi's internal tool-loop turn_end and retry agent_end do not finish a user prompt before agent_settled. Error diagnostics include the original model, response ID/model and bounded partial text.

Image content is removed from tool text, including duplicated structured image data, and represented by `[image]`. Async protocol receivers materialize final images under the explicit home's `.paseo/paseo-attachments`, with SHA-256 names, private directory/file permissions and atomic publication. The following assistant item uses a file URI. The synchronous adapter strips base64 but does not materialize images; use `translate_all` for the ordered image items. This file path contract matches upstream and lets the daemon's attachment route serve the file. No raw frames, stderr, credentials or environment values are written to logs.

Processes inherit the environment, apply explicit overlays, then enforce `PI_OFFLINE=1`, `HOME`, and `PI_CODING_AGENT_DIR`. CLI arguments use arrays, never a shell. Each process owns a Unix process group; close escalates through abort/SIGTERM/SIGKILL and reaps the leader. Stderr is continuously drained into a sink. Frames and event queues are bounded. Each session has an independent actor; no global session lock is held over I/O.

Catalog queries share one refresh task per provider instance. Success and error TTLs default to 300 and 30 seconds. Canceling the first reader cannot cancel the shared refresh, and failing/timeout catalogs are negative-cached to prevent spawn storms.

Run offline verification from the repository root:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi cargo test -p paseo-providers
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi cargo clippy -p paseo-providers --all-targets -- -D warnings
node crates/paseo-providers/tools/pi_oracle.mjs --check
node crates/paseo-providers/tools/pi_protocol_oracle.mjs --check
node crates/paseo-providers/tools/pi_live_oracle.mjs --check
```

Tests copy fake Pi into temporary directories, use separate explicit homes, and require Python 3 and Linux `/proc`. They call no models and open no ports. Normal Cargo tests use checked-in Oracle snapshots. The three Node tools import v0.18.2 functions read-only in a temporary home; set `PASEO_PI_ORACLE_ROOT` for another installation. Refresh reviewed snapshots with `--write`.

For an end-to-end Provider smoke test through the installed **real Pi CLI**, using a temporary loopback mock SSE endpoint and a dummy model key:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi cargo build -p paseo-providers --example pi_local_probe
python3 crates/paseo-providers/tools/real_pi_smoke.py \
  --binary /dev/shm/rust-paseo-wt-rp-2a-provider-pi/debug/examples/pi_local_probe \
  --pi "$(command -v pi)" \
  --output crates/paseo-providers/tools/results/real_pi_smoke.json
```

The Rust probe and the original v0.18.2 runtime/session each send two turns on one Pi process, close it, and restore a third turn from the native session file. The mock checks all prior user messages after resume; the probes compare native session identity before/after restart and actual inspect against `pi / xc/gpt-6.1-sol / max`. The driver uses a minimal environment and generated temporary homes/configs. Its six requests remain on `127.0.0.1` at an OS-assigned port, without external model calls. Results omit the temporary paths, native IDs, headers and diagnostics.

For three serial time/RSS comparisons of the same 21 tool lifecycles (not production daemon/model performance):

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi cargo build -p paseo-providers --release --example pi_tool_bench
python3 crates/paseo-providers/tools/compare_pi_tools.py \
  --binary /dev/shm/rust-paseo-wt-rp-2a-provider-pi/release/examples/pi_tool_bench \
  --output crates/paseo-providers/tools/results/pi_tools_compare.json
```

This measures mapping and serialization over a pre-parsed corpus; Rust includes formal output-schema validation and Node uses original argument/result Zod validation. Process RSS includes each runtime/modules and is sampled from Linux post-exec `/proc/<pid>/status` VmHWM every 1ms. This excludes pre-exec launcher RSS; the final unsampled interval can be missed. Wall time uses a parent monotonic clock from spawn to exit; the benchmark also reports its inner loop elapsed time and P99 for a full round of 21 tool lifecycles. The helper loop excludes image I/O and Pi process/model/daemon/relay work; whole-process wall time includes executable startup and module loading. The report retains all six samples and medians, including regressions. The separate `pi_replay_bench` example remains an internal-translator throughput smoke test.

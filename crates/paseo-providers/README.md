# Pi Provider core prototype

Tracks [`rp-2a-provider-pi`](../../docs/prd/rp-2a-provider-pi.md), under the core PRD's Provider requirements. This pre-research crate deliberately has no protocol/storage dependency until the protocol prerequisite is merged. Its event names are internal, not Paseo wire tags.

`PiProvider` implements `AgentProvider + Send + Sync`. Construct it with a Pi executable path, an explicit catalog `SessionConfig` (including a home directory), and `ProviderLimits`. `start_session` starts one prompt in RPC or JSON mode and returns a `ProviderSession`. Read `recv()` until `None`, then call `wait()` for the exit status. `cancel()` is idempotent; `close()` cancels and waits even when the stream's queue is full. Dropping the handle starts cleanup. `runtime_info()` reports the actual RPC `get_state` response; before that response, and in JSON mode, unknown values remain `None`.

The process inherits the parent environment with explicit overlays, then enforces `PI_OFFLINE=1`, `HOME`, and `PI_CODING_AGENT_DIR`. Arguments never go through a shell. Each process has its own Unix process group. Cancellation sends RPC `abort` where available, then escalates through SIGTERM/SIGKILL and waits for the leader. Stderr is drained into a sink and never copied into errors or logs.

Each provider instance owns one catalog cache, so use a shared provider for sessions with the same catalog configuration. Concurrent catalog calls share one refresh, including errors. Success and error TTLs default to 300 and 30 seconds. A reader canceling its request cannot cancel the shared refresh. The cache lock covers only local metadata and is never held over an await.

Run everything offline from the repository root:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi cargo test -p paseo-providers
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi cargo clippy -p paseo-providers --all-targets -- -D warnings
node crates/paseo-providers/tools/pi_oracle.mjs --check
```

Tests copy the Python fake Pi into temporary directories and use separate temporary homes. They require Python 3 and Linux `/proc`; they use no network ports, real models or production Paseo data. Cargo tests consume the checked-in Oracle snapshot, so Node and the upstream installation are not needed for normal Rust tests. The explicit Node Oracle imports the installed v0.18.2 implementation read-only, with a temporary home. Set `PASEO_PI_ORACLE_ROOT` to another v0.18.2 server package root if necessary. Refresh a reviewed snapshot with `--write`.

The Oracle compares four CLI core argument cases (qualified model, explicit upstream provider, resume, JSON mode), four actual runtime inspect states, semantic text/thinking/shell-tool rows from the stream corpus, and retry/settled boundaries. It does not claim complete timeline schema or daemon integration compatibility. JSON `--print -- <prompt>` transport is tested with the fake; the Node Oracle compares its common launch prefix.

For an optional CPU replay smoke benchmark:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-2a-provider-pi cargo run -p paseo-providers --example pi_replay_bench -- 1000
```

This replays the 16-frame fixture as independent turns and reports throughput. It does not launch Pi and does not measure production P99, process RSS or improvement over Node. Persistent multi-turn RPC control, protocol types, complete tool detail mapping, image handling and daemon inspect integration remain for the post-prerequisite implementation.

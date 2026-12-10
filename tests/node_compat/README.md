# Node compatibility Oracle (W4.1 research)

Requirement and file ledger: [W4.1 PRD](../../docs/prd/rp-4a-node-client-compat-e2e.md), tracing [core PRD §3.4 / §4.1–2](../../docs/prd/rust-paseo-core.md).

The Rust daemon now has foreground startup, an explicit temporary home, ephemeral loopback listening and local credential authentication (reviewed in `crates/paseo-daemon/src/main.rs` and `tests/daemon_binary.rs`). The Rust CLI in this worktree is still a bootstrap; the supervisor reports W3 relay/CLI dependencies unfinished. This suite prepares executable contracts while those dependencies are pending. **An Oracle pass does not establish Rust interoperability.** No test here starts a Provider or an agent subprocess.

## Run

From this worktree, with Node 26 (tested) and the existing read-only `@getpaseo/cli` 0.18.2 installation:

```sh
node --test tests/node_compat/contract.test.mjs
node tests/e2e_node_compat.mjs --oracle
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo test --workspace
```

There is no npm install step. The harness resolves `@getpaseo/client/node`, `@getpaseo/protocol/messages`, and `ws` relative to the installed CLI package, including nested installations. It checks the CLI/client/protocol versions before starting the Oracle. An alternate installation can be selected with `PASEO_NODE_CLI_ROOT` (the directory containing the CLI's `package.json`).

To save a fresh report, use an **unused filename with an existing parent inside this worktree**:

```sh
node tests/e2e_node_compat.mjs --oracle --report target/node-compat/replay-1.json
```

The writer rejects existing files, symlink escapes and paths outside the worktree. The runner prints one JSON report to stdout whether it succeeds, fails or is blocked. Exit codes: `0` Oracle/differential passed, `1` failed, `2` full integration not implemented yet. Reports always retain `fullInterop:false` during research and list the three missing real integration directions.

The required final acceptance entry is present:

```sh
node tests/e2e_node_compat.mjs
```

It currently returns a structured `blocked` report and exit code 2. It does not silently run Oracle mode or convert skipped Rust checks into a successful integration result.

## What the Oracle actually exercises

`oracle.mjs` binds a WebSocket fixture to `127.0.0.1:0`. Its state consists of synthetic projects, one workspace, one agent snapshot and a nonempty timeline. Both incoming requests and outgoing replies are checked with the original protocol schemas. Intentional malformed replies are only available through explicit negative-test options.

The strict original SDK performs hello, status, project create/list/delete, workspace list/archive, create, fetch, nonempty timeline read, send, cancel, archive and missing-agent lookup. It verifies state after the operations. Creation is a client API call into the in-memory fixture; there is no `paseo run` or `paseo agent` process.

The real Node CLI then runs 20 vectors against a fresh fixture, including `status`, `project create/ls/delete`, `workspace ls/archive`, `ls`, `inspect`, `logs --tail`, `send --no-wait`, `stop`, and `archive`. Checks inspect the fixture state as well as CLI outputs. In particular:

- Sending increases timeline entries from 2 to 3 and preserves Chinese text, quotes and a newline.
- Stop uses `cancel_agent_request`, changes the agent from running to idle, and returns `stoppedCount:1`.
- Archive sets the timestamp, preserves exact-ID inspection, and removes the agent from the default list.
- Missing-agent failure exits 1 and emits JSON on **stderr**, leaving stdout empty.
- `--home` and `--host` are mutually exclusive in the reference CLI. The harness supplies explicit `--host` plus isolated `PASEO_HOME` instead.
- The strict SDK requires `server_info.features.workspaceMultiplicity=true` to send the workspace RPC directly. Otherwise it falls back to synthesizing workspaces from agent results. The fixture advertises this feature.

`../fixtures/node_compat/cli-golden.json` stores actual observed Node CLI JSON, not hand-written expected return values. Object key order is ignored; array order, missing vs null, scalar types and extra fields remain significant. Only this run's temporary root and endpoint are replaced. The human relative-age `ls.created` field is syntax-checked then normalized to `<relative-age>`. Stable fixture timestamps, process number and runtime fields are preserved. Secret-valued keys are redacted before any baseline/report persistence.

The fixture is intentionally finite. It does not implement a real Node daemon's persistence, provider execution, general event streaming, relay transport or Git behavior. The current `project create` vector registers a synthetic in-memory project rather than performing a filesystem operation.

A separate fixture advertises `creationLifecycle=true`. The same real SDK must switch to `agent.create.request` with `subscribe:true`, preserve the idempotency key and Unicode prompt, observe four revisioned `agent.create.update` phases, consume the correlated `agent.create.response`, and inspect the resulting entity. The original 20 CLI vectors retain the legacy fixture and unchanged baseline. Additional offline tests verify that stale/duplicate revisions and unrelated keys do not reach the observer, identical concurrent intentions share one wire request and notify both observers, conflicting intentions fail, and a terminal creation failure rejects without publishing an agent. The shared-key test measures SDK deduplication, not daemon persistence. An outer deadline bounds modern creation because the reference SDK disables the RPC timeout for it.

## Differential replay for W3 CLI

Once the Rust CLI is available, compare it against the Node reference using the same vectors and independent fixture instances:

```sh
node tests/e2e_node_compat.mjs --oracle --rust-cli /absolute/path/to/rust-paseo
```

The Node CLI first revalidates the committed baseline, then the Rust CLI gets a newly seeded fixture. Every command's exit code, JSON output channel and normalized JSON must match. A `differential` pass still has `fullInterop:false`: this direction uses the synthetic protocol Oracle, not the original Node daemon. No result currently claims an actual Rust CLI differential pass.

To regenerate the Node baseline intentionally, move/remove only the existing generated golden file in this worktree, then run:

```sh
node tests/e2e_node_compat.mjs --oracle --record-golden
```

Recording requires explicit Oracle mode and cannot be combined with a Rust executable. Review the resulting diff; do not re-record to conceal a compatibility failure.

## Isolation and evidence

Temporary homes, XDG directories, CLI client IDs and temporary project paths live in this worktree's ignored `target/node-compat/tmp/`. Cleanup runs in `finally`. Commands receive an environment allowlist, an 8-second deadline and a 1 MiB combined output cap. The process runner retains UTF-8 bytes across stream chunks and escalates SIGTERM to SIGKILL for its own test process group. It uses argument arrays with `shell:false`.

Endpoint guards reject port 6767, implicit/default hosts, DNS names, non-loopback addresses and credential-bearing URLs. CLI guards reject target overrides (including `--host=...`), argument terminators, and run/agent/daemon commands. The suite never probes or connects to the production daemon and never reads its `~/.paseo/` configuration. Installed reference packages are only imported/read.

Committed evidence: [round 1 Oracle report](../fixtures/node_compat/oracle-report.json), 33 checks passed; [round 2 Oracle report](../fixtures/node_compat/oracle-round2-report.json), **37 checks passed** (1 package check, 12 legacy SDK lifecycle checks, 4 modern creation checks, 20 unchanged CLI vectors). Both explicitly retain `mode:oracle` and `fullInterop:false`. The offline suite now has **30/30** passing tests with no skips, adding modern lifecycle, observer filtering, shared/conflicting intentions, creation failure and bounded waiting to the original 25 tests. These are correctness measurements; no daemon P99, throughput, RSS or speedup claim has been measured.

## Next integration work after dependencies complete

1. Build an isolated lifecycle adapter for the reviewed W3 foreground contract: `paseo-daemon --home <absolute-temporary> --listen 127.0.0.1:0 --worker-threads 2`, one `{event:"listening",address}` stdout line and `local-credential` read privately from that temporary home. Replace the explicit integration blocker only after real scenarios are wired.
2. Reuse the SDK/CLI scenarios against that isolated Rust daemon. Add the modern `creationLifecycle=true` feature path, authorized deterministic Provider execution, run output and streaming checks.
3. Add an isolated original Node daemon adapter and drive it with the actual Rust CLI. Disable production relay/provider discovery before startup and preserve the same home/endpoint guards.
4. Add the isolated relay adapter after W3 relay completion and validate auth and reconnect behavior.
5. Run the full required workspace-plus-default-E2E command and only then claim completion.

# Node compatibility Oracle (W4.1 research)

Requirement and file ledger: [W4.1 PRD](../../docs/prd/rp-4a-node-client-compat-e2e.md), tracing [core PRD §3.4 / §4.1–2](../../docs/prd/rust-paseo-core.md).

The Rust daemon now has foreground startup, an explicit temporary home, ephemeral loopback listening, local credential authentication and the daemon status RPC. The optional `--daemon-smoke` probe uses the real Rust binary, original SDK and original Node CLI for a limited scenario without an agent or Provider. The Rust CLI in this worktree is still a bootstrap. The latest supervisor handoffs mark W3 relay complete but not yet merged here and W3 CLI unfinished. **An Oracle or limited smoke pass does not establish full interoperability.**

## Run

From this worktree, with Node 26 (tested) and the existing read-only `@getpaseo/cli` 0.18.2 installation:

```sh
node --test tests/node_compat/contract.test.mjs tests/node_compat/daemon.test.mjs tests/node_compat/wire.test.mjs
node tests/e2e_node_compat.mjs --oracle
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo test --workspace
```

There is no npm install step. The harness resolves `@getpaseo/client/node`, `@getpaseo/protocol/messages`, and `ws` relative to the installed CLI package, including nested installations. It checks the CLI/client/protocol versions before starting the Oracle. An alternate installation can be selected with `PASEO_NODE_CLI_ROOT` (the directory containing the CLI's `package.json`).

To save a fresh report, use an **unused filename with an existing parent inside this worktree**:

```sh
node tests/e2e_node_compat.mjs --oracle --report target/node-compat/replay-1.json
```

The writer rejects existing files, symlink escapes and paths outside the worktree. The runner prints one JSON report to stdout whether it succeeds, fails or is blocked. Exit codes: `0` the explicitly selected Oracle/differential/limited smoke scenario passed, `1` failed, `2` full integration not implemented yet. Reports always retain `fullInterop:false` during research and list the three missing full integration directions. A limited real daemon probe has `mode:integration, scope:daemon-smoke`; its scope and compatibility gaps must be reviewed alongside its status.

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

## Limited real Rust Daemon probe

Build the actual binary into this task's dedicated target directory, then select the probe explicitly:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo build -j 2 -p paseo-daemon
node tests/e2e_node_compat.mjs --daemon-smoke /home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e/debug/paseo-daemon
```

`daemon.mjs` launches that binary with its sandbox's `--home`, `--listen 127.0.0.1:0` and two workers. It validates the first readiness line before any client connects, reads only that home’s private credential, and supplies it through the original SDK's `localCredential` callback. The SDK checks missing/wrong credential rejection, hello, ping, real project registration/listing, creates an Agent-less workspace in a new sandbox directory, and checks missing-agent lookup. It then closes the SDK and daemon, restarts the same binary against the same isolated `PASEO_HOME`, reconnects with the private test credential, and verifies the stable server ID and persisted project record survive process restart. The Node CLI lists the project, observes the official agent-backed fallback for the empty workspace when `workspaceMultiplicity` is unavailable, archives that workspace by ID, checks the missing-agent JSON error channel, deletes the project, and the SDK confirms deletion. The project is a new sandbox Git repository so Git discovery cannot escape into this worktree. No agent is created or Provider started. This proves local single-home workspace/project restart persistence and SDK/CLI mutation only; relay reconnect and Agent/Provider recovery are not covered.

`wire.mjs` is a read-only auxiliary check using the installed original protocol schemas directly. It sends a correlated `fetch_workspaces_request` after local-credential hello and closes its socket on every path. This exists to inspect real descriptors without SDK legacy synthesis; it does not emulate or replace the original SDK and does not change the daemon's advertised feature set.

The latest limited-run evidence is the [round 7 daemon smoke](../fixtures/node_compat/daemon-smoke-round7-report.json), **28 checks passed / 0 failed**. It adds the original strict SDK status RPC before restart, status after same-home restart, and the original Node CLI `status` output compared field-for-field against SDK metadata for the restarted daemon. Checks validate request IDs, the actual child PID, server ID, version, runtime path, startup timestamp, relay state and Provider availability metadata. Provider availability only inspects executable files; no Provider process or model session runs. Before the test discovery record is installed, `listen:null` is recorded as `NATIVE_STATUS_LISTEN_UNAVAILABLE`; an endpoint observed after that adapter is not evidence of native daemon discovery. The report retains `fullInterop:false` and three full integration directions pending.

The [round 6 daemon smoke](../fixtures/node_compat/daemon-smoke-round6-report.json) adds direct schema-validated workspace descriptor reads after SDK creation, after same-home daemon restart, and after CLI archive (including the now-empty project's descriptor). These checks expose rather than hide the lack of `workspaceMultiplicity`; they do not implement full SDK workspace compatibility.

Evidence from the previous run: [round 4 limited daemon smoke](../fixtures/node_compat/daemon-smoke-round4-report.json), **20 checks passed / 0 failed**. It retains `fullInterop:false` and all three full directions pending.

The original CLI requires an endpoint-matching `paseo.pid` to discover the local credential. The current Rust foreground daemon does not create it, so the probe writes a discovery fixture containing only its own child PID and endpoint in the temporary home. `adapters` and `compatibilityGaps` disclose this; these checks do not validate native CLI discovery. Gaps also record the missing `workspaceMultiplicity` feature, `creationLifecycle:false` and native status's null listen address. A missing optional feature can select a legacy SDK path; it is not automatically a malformed protocol response. Status RPC and same-home restart are covered by the limited probe; modern creation, nonempty workspace/agent lifecycles, run, streaming, relay and reverse Rust CLI scenarios remain unverified.

The first probe found a real difference: unknown-agent fetches carried `error:"Agent not found"` and made the SDK throw. The original Node daemon's `handleFetchAgent` returns `agent:null, project:null, error:null`. The Rust route now follows that contract, with a Rust regression for a missing full ID and a missing identifier, plus an original SDK replay. Evidence: [before fix](../fixtures/node_compat/daemon-smoke-round3-before-fix.json) (11 passed / 1 failed) and [after fix](../fixtures/node_compat/daemon-smoke-round3-report.json) (19 passed / 0 failed). The early report initialized the planned discovery adapter label before reaching that step; the checks show it did not execute. Current reports add adapter labels only after installing them.

The managed process adapter bounds startup, continuous combined output and shutdown; it escalates SIGTERM to SIGKILL for its own process group and reports forced shutdown as a failure. Tests use child processes with readiness fixtures and no sockets to cover split records, bad JSON, extra secret fields, unsafe endpoints, early EOF/exit, startup timeout, output overflow before/after readiness, post-ready crash, noncooperative shutdown, invalid/private credential enforcement and spawn failure. Each child is checked as reaped, and its sandbox is removed. The round 7 combined Node test command passes **44/44** tests (30 protocol/SDK contracts, 11 daemon adapter tests, 3 read-only wire tests), with no skips. During development the public-credential fixture initially inherited the host's restrictive umask and its intended mode 0644 became 0600; the fixture now explicitly sets its mode and always closes an unexpectedly accepted child. All children from that failed test attempt were terminated and reaped before the final run.

## Next integration work after dependencies complete

1. Reuse the implemented foreground lifecycle adapter for the full integration scenarios; retain the explicit default integration blocker until all required directions are wired.
2. Extend the SDK/CLI scenarios against the isolated Rust daemon. Add the modern `creationLifecycle=true` feature path, authorized deterministic Provider execution, run output and streaming checks.
3. Add an isolated original Node daemon adapter and drive it with the actual Rust CLI. Disable production relay/provider discovery before startup and preserve the same home/endpoint guards.
4. Add the isolated relay adapter after W3 relay completion and validate auth and reconnect behavior.
5. Run the full required workspace-plus-default-E2E command and only then claim completion.

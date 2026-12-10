# Node ↔ Rust compatibility acceptance (W4.1)

Requirement and file ledger: [W4.1 PRD](../../docs/prd/rp-4a-node-client-compat-e2e.md) §§19–24, tracing [core PRD](../../docs/prd/rust-paseo-core.md) §3.4 / §4.1–2.

The default entry runs the installed **0.18.2** SDK, CLI and original Node test Daemon against this worktree's Rust implementation. All model activity is replaced by explicitly injected offline providers. The fixed protocol Oracle and 20 original CLI golden vectors remain separate from the real Daemon scenarios.

Round10 fixes the intermittent outer-gate workspace timeout and passed the exact workspace-plus-default-Node command: **480 Cargo tests/doctests**, **97 default integration checks**, and **46 offline Node tests**, with no failures or skips. The [integration report](../fixtures/node_compat/integration-round10-report.json) has `fullInterop:true`, all four directions passed and no pending direction. Two subsequent sequential default runs each passed 97/97. The [validation record](../fixtures/node_compat/validation-round10.json) includes exit codes, counts, log digests, delayed/lost-response regressions, cleanup and diagnostic limits. Final cleanup found no remaining suite process or sandbox.

The [supplied outer failure excerpt](../fixtures/node_compat/outer-gate-round10-failure.json) and the successful unmodified replay are recorded separately; the exact original slow subrequest and host contention source were not reproduced. A schema-valid 2,200 ms workspace reply deterministically reproduces the former 2,000 ms deadline failure with the real SDK. Round9 integration and three sequential release comparison artifacts remain historical evidence; this timeout repair adds no new performance measurements.

## Run the acceptance gate

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo test --workspace
node tests/e2e_node_compat.mjs
```

Cargo integration tests build the `paseo-daemon` and `rust-paseo` binaries into the task target. For a standalone Node run before Cargo tests, prepare them explicitly:

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo build -j 2 -p paseo-daemon -p paseo-cli
node tests/e2e_node_compat.mjs --report target/node-compat/my-integration.json
```

The binary resolver honors an explicit `CARGO_TARGET_DIR`; its standalone fallback is the original W4.1 task target shown above. When replaying in another integration worktree, set `CARGO_INCREMENTAL=0` and the same worktree-specific `CARGO_TARGET_DIR` on both the Cargo and Node commands. Build the binaries from that worktree before the Node run so the report covers the intended tree.

There is no npm install step. `loadReference` resolves `@getpaseo/client/node`, `@getpaseo/protocol/messages`, and `ws` from the installed CLI, checks versions, and only reads/imports upstream files. The installed reference was exercised with Node 26. `PASEO_NODE_CLI_ROOT` can select another existing 0.18.2 CLI installation; it must include the original server's test utilities for reverse acceptance.

The runner emits a single structured JSON report. Exit 0 means the selected scope passed; exit 1 means failure. Default integration only sets `fullInterop:true` after every required direction passes, with no pending direction. Missing binaries, unavailable reference packages, failed assertions and cleanup failures fail the run. Oracle and limited smoke modes always retain `fullInterop:false`.

`--report` requires a **new filename with an existing parent in this worktree**. The writer rejects existing files, symlink escapes and external paths. Reports contain check labels, timings, stable error codes and assertion types; no raw child output, frames, credentials or random private homes. SDK deadline failures also record `deadline.timeoutMs` and, when supplied, a static `deadline.operation` label. For example, a workspace check distinguishes `workspace.create` from `workspace.list`.

Real SDK project/workspace creation and their visibility queries have explicit **10,000 ms per-request** deadlines. These requests perform Git placement and persistence on the shared host; the former generic 2,000 ms budget caused an intermittent outer-gate timeout. No request is retried, and all strict schema, side-effect and visibility assertions still apply. The generic Oracle deadline and deliberately short negative-test budgets are unchanged. These limits bound waiting and cleanup; they do not assert the product latency SLO. Offline tests delay both workspace responses by 2,200 ms to cross the former budget, and drop each response separately to prove bounded, labelled failures with no duplicate creation.

## What the default entry exercises

1. **Independent fixed Oracle:** the strict original SDK covers legacy and modern creation, status, project/workspace, timeline, send, stop and archive against schema-validated in-memory WS fixtures. Both original Node CLI and Rust CLI then run 20 vectors against separately initialized fixtures and compare exact normalized JSON, exit codes and output channels to the unchanged original golden.
2. **Original SDK → Rust Daemon:** missing/incorrect credential refusal; status; project and agent-less workspace visibility; modern creation receipts and idempotent replay through an independent connection; timeline subscriptions, streaming and UTF-8 prompt delivery; running cancellation, archive, and same-home process restart persistence.
3. **Original CLI → Rust Daemon:** status, project create/list, offline `run`, inspect/list/workspace, logs, send side effects, running stop, archive, missing-agent error, workspace archive and project delete. SDK observations independently verify state transitions.
4. **Rust CLI → original Node Daemon:** the same lifecycle uses the real upstream `createTestPaseoDaemon` in a separate process with upstream deterministic providers. Read operations and missing-agent errors are compared field-for-field with the original CLI on the same stable state. The provider's original `onStartTurn` hook records exact initial-prompt delivery; timeline checks assert the expected assistant reply and subsequent user message.
5. **Original strict SDK → protected Noise relay → Rust:** a temporary loopback router carries ciphertext, using installed original Noise transport. Checks cover creation with prompt, subscription/stream/send, relay control reconnect and retained history, running cancellation, archive, and shutdown reclaiming all routes/sockets. No production relay is contacted.

The fixed Oracle is not a Node Daemon. Its passing report alone cannot establish either real direction. The relay router only routes encrypted frames; its upstream harness performs plaintext-leak assertions, and this suite owns the isolated Daemon, keys, home and offline provider configuration.

`controlled-provider.py` speaks Pi RPC and Claude stream-json offline. The real Rust provider adapters spawn these injected executables and process their streams; they do not call a real model. The original Node Daemon uses its own in-memory deterministic providers. The dedicated CLI runner only permits the fixed `run --provider claude --mode bypassPermissions --wait-timeout 5s` vector after starting a controlled Daemon. This is product command acceptance, not a pipeline sub-agent invocation.

The Rust foreground Daemon's local CLI discovery is adapted by writing `paseo.pid` with the suite's own child PID, endpoint and complete original PID-lock metadata (`startedAt`, `hostname`, `uid`) into the private test home. Tests assert a valid status start timestamp, so malformed records cannot silently trigger the original server's retry/degraded-status path. Reports disclose this adapter. These tests do not validate native background lifecycle discovery, official app UI, production relay deployment, real models, or the full-product latency/memory SLO.

## Reproduce the independent Oracle

```sh
node --test tests/node_compat/contract.test.mjs tests/node_compat/daemon.test.mjs tests/node_compat/wire.test.mjs
node tests/e2e_node_compat.mjs --oracle
node tests/e2e_node_compat.mjs --oracle --rust-cli /home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e/debug/rust-paseo
```

The Node CLI's 20 original golden vectors include status, project create/list/delete, workspace list/archive, ls, inspect, logs, send, stop, archive and missing-agent failure. A failed command must leave stdout empty, write one JSON error document to stderr, and exit 1. Success returns one JSON document on stdout and exits 0.

Comparison ignores object key ordering, and preserves array ordering, null versus missing, scalar types and extra fields. Only the run's explicit temporary path/endpoint replacements and syntax-validated relative age in `ls.created` are normalized. No unknown field is discarded. Do not regenerate the golden to conceal a compatibility failure.

To intentionally record a new baseline, first move/remove only the existing generated golden in this worktree, then run `node tests/e2e_node_compat.mjs --oracle --record-golden` and review the diff. Recording cannot be combined with a Rust executable or real integration.

Offline tests include malformed envelopes/schema, wrong/late request IDs, out-of-order responses, RPC errors, disconnect/deadline behavior, auth refusal, feature negotiation, modern revision filtering, SDK deduplication/conflicting intents, terminal creation failure, process timeout/output caps and managed Daemon startup/shutdown failures. `finishIntegration` has negative checks against falsely marking partial/failed directions complete.

## Three sequential release comparisons

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e cargo build --release -j 2 -p paseo-daemon -p paseo-cli
node tests/node_compat/benchmark.mjs --report target/node-compat/my-release-comparison.json
```

The benchmark performs three sequential pairs, alternating Rust/Node order. Each sample has a fresh temporary home, project and random endpoint. The same strict original SDK executes 30 serial status RPCs, project/workspace creation, controlled creation with initial prompt, send with confirmed assistant reply, running cancel, archive and cleanup.

Reports preserve six samples, 90 status latencies per implementation, binary SHA-256, Node/reference versions, architecture/kernel/CPU count and before/after load averages. Wall time excludes startup/cleanup; startup is reported separately and includes adapter setup plus SDK handshake. Polling for completion contributes to workload time.

Memory records Linux `/proc` Daemon VmRSS/VmHWM and a separately summed process-tree RSS at readiness, a held running turn and workload end. Shared pages can be counted more than once when summing RSS. Sampled peak is not lifetime peak; VmHWM is reported independently. Median per-run sampled peaks are used for comparisons. Rust includes an offline provider subprocess; the original Node provider runs in memory. These are controlled compatibility workloads, not real-model speedups. Nearest-rank P99 on 90 serial status requests is descriptive and does not establish the mixed-load P99 SLO.

The [corrected round9 release report](../fixtures/node_compat/benchmark-round9-report.json) preserves three pairs with the complete PID record:

| Measurement | Rust release | Original Node 0.18.2 |
| --- | ---: | ---: |
| Median controlled workload | 391.956 ms | 633.726 ms |
| Median startup + SDK handshake | 64.244 ms | 2702.571 ms |
| Median per-run sampled Daemon RSS peak | 20.148 MiB | 261.535 MiB |
| Median per-run sampled process-tree RSS peak | 30.742 MiB | 261.535 MiB |
| Status RPC nearest-rank P99 (90 serial samples each) | 13.431 ms | 22.764 ms |

For this workload, the median time ratio is **1.617×** (38.151% lower time), Daemon RSS is 92.296% lower, and process-tree RSS is 88.246% lower. The scope and sampling limits above apply to all these figures.

The [first round9 comparison](../fixtures/node_compat/benchmark-round9-before-discovery-fix.json) is marked `validity:invalid-comparison`: the initial incomplete PID fixture caused 10 × 50ms retries on each original Node status request. Its derived 61× speedup is withdrawn. Corrected measurements require a complete PID record and non-null status start timestamps on every timed request.

## Isolation and historical evidence

All test homes, XDG/TMPDIR paths and project data live under the ignored `target/node-compat/tmp/`. Child environments use an allowlist and do not inherit production credentials. Commands use argument arrays, `shell:false`, bounded output and deadlines. Managed process groups receive SIGTERM and bounded SIGKILL escalation if required; forced Daemon shutdown is a failure. SDKs, WS routes, child processes and homes are released in `finally`.

Connections require an explicit `127.0.0.1:<random-port>` endpoint; port 6767, remote hosts, implicit defaults and credential-bearing URLs are rejected. The generic Oracle runner rejects run/agent/daemon and target overrides. Installed upstream files and production `~/.paseo/` are never modified.

The optional `--daemon-smoke <absolute-binary>` retains the narrower project/workspace/status/restart probe without providers. `wire.mjs` is an auxiliary schema-validated workspace WS probe, explicitly separate from the original SDK. Historical round1–round7 reports retain their original `fullInterop:false`, pending directions, feature gaps and discovery-adapter caveats; they are not rewritten as full interoperability evidence. The [round8 before-fix report](../fixtures/node_compat/integration-round8-before-fix.json) preserves the real SDK workspace visibility failure that motivated truthful feature negotiation.

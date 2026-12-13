# W2.3 Antigravity verification

The scope and unresolved requirements are recorded in [core PRD §5.2](../../../docs/prd/rust-paseo-core.md#52-w23-antigravity-agy-provider第-5-轮协议纠正).

The codec implements agy's native print protocol: `event: user` input and `init`, `step_update`, `result` output. The initial Claude-shaped mock profile in commits `dc8c39c` / `c3fc5d7` was an incorrect assumption and has been replaced, including its tests. Those earlier mock passes are not evidence of native compatibility.

## Upstream limits

Google's [headless documentation](https://antigravity.google/docs/cli/headless/#unsupported-messages) explicitly states that `control_request` and `control_response` input produce an ERROR result and exit code 2. Headless permissions are determined before launch; actions requiring unavailable approval are soft-denied. There is no interactive permission callback in this transport. Thinking-token usage does not provide thinking text.

`AntigravityCodec::CAPABILITIES` exposes these limits. Permission replies fail explicitly instead of writing an unsupported frame. Interrupt closes the current transport, gracefully closes stdin where possible, and uses the shared runtime's SIGTERM/SIGKILL process-group cleanup. A saved `ResumeHandle` can open the conversation in a new process. This is not cooperative, reusable in-process cancellation. Per the confirmed 2026-12-09 scope decision in core PRD §5.2, W2.3 delivers this native print-stream capability surface honestly without faking unsupported control frames, while an `agy acp` transport for mid-turn interactive permission approval and in-process cooperative cancellation is deferred to a separate follow-up scope.

## Evidence sources

- CLI flags were inspected read-only using `/home/ubuntu/.local/bin/agy --help` and `agy acp --help`. No real `agy models`, prompts, production HOME, sockets, or model APIs are used. A separate capture confirmed successful `agy --help` writes to stderr, so availability accepts bounded stdout and stderr.
- [Official headless protocol](https://antigravity.google/docs/cli/headless/): exact two-turn `apple` example is preserved in `tests/fixtures/agy_headless_golden.jsonl`. Directory rows copied from the official model-list example are in `tests/fixtures/agy_models_golden.txt`; they are protocol fixtures, not a claim about account model availability.
- [Official flag reference](https://antigravity.google/docs/cli/reference/): model/effort/mode/add-dir configuration.
- [Untether's captured stream notes](https://littlebearapps.com/help/untether/antigravity-stream-json-cheatsheet/): corroborates early errors without init, denied_actions, DONE-only tools, tool errors, and native resume-ID mismatch behavior. This third-party capture is not a local agy run.

The main integration tests copy `fake_agy.py` into a private temporary HOME/cwd. That peer validates native input and simulates native output, abnormal exits, delayed startup, partial UTF-8/CRLF frames, blocked input/output, stubborn descendants and discovery errors. Tests reject the old `type` framing, validate native capability limits, exercise 64-way discovery success/error singleflight, first-reader cancellation, TTL expiry, and 12 concurrent sessions. The coexistence test runs Pi, Claude, Codex and Antigravity together and checks peers remain usable when one closes.

## Reproduction

Run from this worktree. All compilation artifacts must stay in the dedicated disk target directory:

```sh
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-2c-provider-antigravity
cargo test -p paseo-providers
cargo clippy -p paseo-providers --all-targets -- -D warnings
cargo fmt -p paseo-providers -- --check
cargo build -p paseo-providers --release --example w23_probe
python3 crates/paseo-providers/validation/w23_run.py
python3 crates/paseo-providers/validation/w23_verify.py
```

`w23_results.json` retains the raw latencies from 12 serial processes: 3 rounds × streaming/DONE-only × Rust/Node, 200 turns per process. Each round alternates which driver runs first. Every completed turn must match text, tool/result counts and completion status. P99 uses nearest rank and the script enforces Rust P99 < 50ms and parent peak RSS < 35 MiB for this mock workload. `w23_verify.py` checks all samples and source hashes without spawning any provider.

### Round 6 measured result

The recorded run is in `w23_results.json` (generated with `--turns 200`): all 2,400 synthetic turns matched the independent driver; all Rust P99/RSS thresholds passed. Across 6 runs per driver, median process wall time was 99.13 ms for Rust and 161.72 ms for Node (1.63× in this bounded mock workload); median Rust turn P99 was 0.645 ms. Parent-process VmHWM medians were 3.29 MiB Rust vs 52.69 MiB Node, a 93.75% reduction. These are measurements of the specified mock workload, not real provider/model latency or daemon P99. `w23_results_initial.json` is retained as an earlier exploratory run that failed one noisy P99 threshold; it is superseded by the verifier-passing `w23_results.json` and is not included in these medians.

The independent Node driver projects final native result text and terminal tool steps. The Rust probe exercises the real registry, codec and bounded Tokio runtime, including live text deltas. Both use the same fake child. This is an independent documented-protocol Oracle; it is not an installed Node Antigravity provider or an actual native wire capture. `elapsed_ms` includes mock startup, turns and cleanup; `wall_ms` also includes parent startup. `hwm_kib` is parent `/proc/self/status` VmHWM, excluding the identical Python child, not an entire daemon's memory. Shared-host scheduling and startup overhead affect ratios. These results say nothing about real model inference latency, arbitrary workloads, interactive permission performance, or full daemon P99. The corresponding PRD is `docs/prd/rust-paseo-core.md` §5.2.

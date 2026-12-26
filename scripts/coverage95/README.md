# Production coverage (rp-12a)

Contract: [`docs/prd/rp-12a-cov-meter.md`](../../docs/prd/rp-12a-cov-meter.md).
Run from a clean worktree, **not from inside a Cargo slot**:

```sh
python3 -B -m unittest discover -s scripts/coverage95 -v
python3 -B scripts/coverage95/probe.py
python3 -B scripts/coverage95/verify.py baseline
python3 -B scripts/coverage95/verify.py check --crate paseo-pty --crate paseo-relay --min-c0 95 --min-c1 95
python3 -B scripts/coverage95/verify.py check --crate paseo-client
```

`check` with no `--crate` measures all nine; each package independently needs both percentages (defaults 95/95). Compare exact fractions, never displayed percentages. To diagnose a single shard below target use both minima `0`; this does **not** establish 95% compliance. `baseline` has no threshold. All measurements must be valid even when thresholds are disabled. Do not aggregate separate `check` reports into a baseline.

## Complete baseline sample

One clean run of `python3 -B scripts/coverage95/verify.py baseline` at `37f8ca121e2559aa5c22037aa5b0e732ac79bab0` (aarch64 Linux, rustc 1.100.1, LLVM 23.1.5) exited 0 with `ok: true`, `stage: complete`. The same-line probe reported 0/0 by default and 1/2 → 2/2 with branch instrumentation. Neither `match` nor `?` produced outcomes in the probe.

| Package | Test targets | Passed | Ignored | C0 lines | C1 outcomes |
| --- | ---: | ---: | ---: | ---: | ---: |
| paseo-cli | 25 | 249 | 0 | 3586/3922 | 875/1030 |
| paseo-daemon | 58 | 729 | 9 | 21437/23766 | 4447/5823 |
| paseo-protocol | 9 | 53 | 0 | 872/917 | 229/258 |
| paseo-relay | 8 | 44 | 0 | 976/1031 | 180/212 |
| paseo-storage | 29 | 224 | 6 | 7531/7924 | 1918/2436 |
| paseo-git | 14 | 60 | 4 | 1336/1546 | 248/332 |
| paseo-pty | 7 | 36 | 0 | 953/1079 | 197/286 |
| paseo-providers | 30 | 218 | 0 | 7616/8393 | 2232/2872 |
| paseo-client (separate SDK) | 3 | 9 | 0 | 422/457 | 98/130 |

The run accounted for 277 Rust files under `src/`: 199 mapped production files, 6 production inputs without independent mappings and 72 test-only files. The 1,332 raw profiles yielded 4,306 missing lines and 2,955 missing outcomes. The SDK included the isolated daemon test and the `status` example check.

This is a measurement, **not a 95/95 pass**. Applying the gate to these counts rejected 16 of 18 metrics. Only protocol and storage reached 95% C0; no package reached 95% C1. Use the fresh run's printed report for current gaps, never this table as input.

## Real rejection sample (not a baseline)

At `060fd1377956cd06701aeb0bf85198c9fa819f9e` on aarch64, `python3 -B scripts/coverage95/verify.py check --crate paseo-pty --min-c0 95 --min-c1 95` ran 36 passing tests in seven targets. C0 **725/1079**, C1 **105/286**; `manager.rs` missed the true outcome at 90:12. It correctly exited 1 at `gate` for both metrics. The subsequent relay build exposed Cargo omitting `extra-filename` for interop; the wrapper now handles that non-hashed bin. The separate relay development run after the fix passed 44 tests (C0 973/1031, C1 180/212).

## Continuous counters and interrupted runs

`1525843f` stopped at storage with `llvm-profdata exited 1` after protocol (53 passed) and relay (44 passed). Do not skip damaged inputs: one test lowers its child file-size limit. After enabling LLVM continuous profile writes, the `81c486d1` storage check passed 224 tests (C0 7531/7924, C1 1920/2436). At `023d26bc` the same 36 PTY tests now yielded C0 952/1079, C1 196/286: the `terminal` harness produced ten profiles instead of one, accounting for additional `native.rs` hits. This is a **measurement change**, not new tests. The same two-package check stopped in `paseo-client:test:daemon` because the SDK requires `$HOME/daemon`, not the generic `$HOME/paseo`. It was not a valid joint result.

`3ed4d670ff70bb05b333c1ba4cda0d72d9adcc68` fixed the SDK home. `python3 -B scripts/coverage95/verify.py check --crate paseo-pty --crate paseo-client --min-c0 0 --min-c1 0` exited 0. PTY: 36 tests, C0 953/1079, C1 197/286; SDK: 9 tests including `isolated_daemon` plus `status`, C0 422/457, C1 98/130. This proves joint collection, **not** threshold compliance. Real PTY I/O outcomes can vary between runs (the additional hit here was `native.rs:475:34`, true).

Watch the logged stage and minute heartbeat during queue waits. An interrupted run never qualifies, even if some package metrics are present. Re-run from scratch, not from a previous report. `binary_main_lines` records the independent `main.rs` line counts using the production executable alone; these are evidence, not an additional term in package totals.

## Lifecycle diagnostics

`f3f64710c1e8d2142a5288b9a7c28adfaaf5d0e0` completed all nine packages once, then failed a separate baseline at `paseo-cli:test:lifecycle` (exit 101, `agent_identity::agent_identity_survives_storage_layouts_and_binary_switch`, shared `success()` assertion at `lifecycle.rs:100:5`). The original report has no CLI code; the cause is unknown. With a fresh queued instrumented CLI build on the same Rust sources, 15 independent diagnostic invocations of the `lifecycle` harness (`--test-threads=1 --format=pretty agent_identity::agent_identity_survives_storage_layouts_and_binary_switch --exact`, each with a fresh temporary home and the offline peer) returned 0, 29 raw profiles each. Those profiles were discarded, **not** used for coverage. To check the full CLI package only, run `python3 -B scripts/coverage95/verify.py check --crate paseo-cli --min-c0 0 --min-c1 0`.

CLI now runs first to surface failures early. A lifecycle failure still aborts the measurement immediately; `cli_codes` reports only allowlisted error labels from the shared CLI assertion, never the message or details. No automatic retries or per-test filters are used in `baseline` or `check`.

## CLI short deadlines and temporary homes

The acceptance run `baseline-run-_u1w01_f.json` at `5673efc7` failed at `live.rs:1242`: the offline structured peer did not record the expected eight prompts. The old report did not record the actual count. The two invalid-response scenarios expect three attempts each, but a 1 s per-turn timeout also returns `OUTPUT_SCHEMA_FAILED` without completing those attempts. During investigation, one 4 KiB file sync followed by rename and directory sync in `/tmp` took over 3 s. That is a risk, not proof of what happened in that earlier run.

The CLI `live` and `lifecycle` harnesses and daemon `password_management` and `provider_startup` integration harnesses prefer a fresh `0700` temporary home under the local user's `/run/user/<uid>` for their sockets, executable offline peers and scratch state. The parent must be private, owned by that user, not a symlink, writable, executable, on a different device from `/dev/shm` and have at least 64 MiB free. Otherwise the runner chooses `/tmp` **before** launching the harness. No existing home is used. The compiler, real executables, LLVM raw/merged profiles and reports stay on the dedicated coverage disk. `fixture_home` identifies the choice without publishing a path. No clocks, sync calls, deadlines or tests are modified. If the exact count assertion fails, only the bounded numeric `structured_prompts` and expected count are added to the fatal diagnostic. Regression: `python3 -B -m unittest discover -s scripts/coverage95 -p 'test_fixture.py' -v`.

## Early provider exit

At `9bc571a4`, `baseline-run-jux0_rx2.json` stopped at `provider_startup_tests.rs:447`. The expected `exited` prefix was missing. The actual label was unavailable. The integration harness gives the real supervisor one second to start the offline peer, including registration syncs. It now uses the private home selection above. On this failure, `startup_category` reports only a known label from the assertion's `payload.error` field or `unknown`. The runner logs test counts and elapsed time after merging each of the password, startup and backpressure suites. These lines can help diagnose an interrupted run. Only a complete report qualifies as a baseline.

## Pending daemon handshake

At `ffee8b41` the CLI passed all 249 tests, including 19 in `live` and 12 in `lifecycle`. That baseline (`baseline-run-oahyx3ng.json`) exited 1 when `paseo-daemon:test:password_management` timed out after 360.1 s. Two diagnostic snapshots of the current counters showed `tests/password_management.rs:69` rising from 1.49G to 1.69G iterations while line 146 remained unexecuted. The pending connection entered the handshake failure path at `src/transport.rs:938` once, with no hit on the rotation close at line 917. The snapshots cannot identify how much of the five-second budget was spent on CPU work or disk sync. Both snapshots were discarded.

The daemon test build sets Cargo test-profile `opt-level=2` for the third-party `bcrypt` and `blowfish` dependencies. The daemon `password_management` integration suite uses the same private temporary home selection as the two CLI suites above. The password cost, handshake deadline, actual disk sync calls, test assertions and suite timeout are unchanged.

## WebSocket backpressure

At `5bd1ec3a` the password suite completed, then `baseline-run-num5c_08.json` failed in `transport_backpressure` (harness exit 101, baseline exit 1). All four stalled readers reached the 30 s timeout at line 161 and the producer observed a closed queue at line 124. The assertions do not establish how long scheduling, serialization or socket I/O took.

The daemon test build also optimizes the uninstrumented `serde_json` and `tungstenite` libraries at level 2. The test still broadcasts 32 KiB JSON frames to 56 healthy and four stalled loopback peers with its original deadlines and queue quotas. The runner checks Cargo's actual optimization levels for all four dependencies and requires level 0 for every measured target. The package's `cargo` field records the overrides. No other package receives them.

## Slow or stalled test suites

At `e877c360` the nine-package run completed (daemon library: 377 passed, 8 ignored), but a separate acceptance run stopped at `paseo-daemon:lib:paseo_daemon` after the old 360 s whole-suite limit. The old `TimeoutExpired` did not identify whether that run stalled. Neither partial reports nor profiles are reused.

Only this serial daemon library harness gets a 1200 s hard deadline. It still fails after 360 s without a completed libtest row. Other normal harnesses retain their 360 s total limit; the SDK daemon fixture retains its own runner. A timeout kills the test process group and fails the run without retry. Only completion counts and times are emitted during long tests. See `packages.<name>.tests.<target>.elapsed_ms` for successful harness wall time (includes temporary home setup and cleanup, excludes profile merge).

## Queued builds

At `859f09af` the CLI wrapper was still waiting at 2396.54 s, with no Cargo child or target directory. The combined 2400 s timeout ended `baseline-run-p5h_4u57.json` before any package completed (exit 1). Each queued build now allows up to 7200 s in the queue and 2400 s of compilation. Only the wrapper's own PID in `cargo-queued --status --json` earns waiting time. Missing status or a PATH shim without that interface grants no extra time. The progress log shows the phase, confirmed wait and elapsed seconds. A timeout requests queue termination and fails the measurement. No test deadline changes.

## Measurement details

- A nonblocking lock in `<common git parent>/target/wt-rp-12a-cov-meter/coverage.lock` protects all worktrees; retry a busy run later. Use the existing project queue or queued PATH shim, offline and locked. A run-private Cargo target prevents old executables, incremental state or counters from other SHAs. Fresh profiles are merged per harness then package, not across packages. After export, retire the measured test executables and private incremental intermediates, retaining compiled dependencies for the next package. The absolute `report:` path is printed at startup. JSON is replaced atomically, including on failure. Only `ok: true` and exit 0 indicate success. `packages` may be partial on failure; see `stage`, `error`.
- Platform: project Linux host, rustc `1.100.1` commit `20ddd01716a87c0fcf06ae4752d85a4abc15bcdf` with matching `llvm-tools` (LLVM 23.1.5), GNU ar and readelf, cc, linker and the offline fixture dependencies. No installation or rustup default change. Only the instrumented rustc children receive a crate-name scoped `RUSTC_BOOTSTRAP` for `-Zcoverage-options=branch`. The same-line probe also compiles with only `-Cinstrument-coverage` as a negative control.
- Default features and native cfg. Inventory from both manifests (vendored vt100 is not a Paseo package). `cargo test --no-run --tests` per package, then run all default unit and integration harnesses off-slot under temporary homes; `#[ignore]` manual benchmarks remain ignored and are listed by count. SDK integration reuses `sdk/rust/verify.py:run_real` with an isolated daemon on `127.0.0.1:0` and disabled providers. No doctests, examples, benchmarks, dependencies or other packages' test suites credited to the measured package. The relay interop fixture can exercise its library but is not a production bin.
- Rustc dep-info reconciles `src/**/*.rs` with production and test-only inputs. The non-test rlib objects and production bins provide an **empty-profile source mask**. The merged profile is read against those objects plus the Cargo test artifacts. This includes unit-only hits without counting inline `#[cfg(test)]` code. A linked default profile filename also catches binaries whose test parents use `env_clear()` or remove the working directory. The instrumented objects use relocatable counters and `%c` continuous profiles, including the linked default for children. A child killed before runtime initialization cannot be credited.
- `8bf77d6f` reached the providers export after five complete packages but was **not** a valid baseline. LLVM's source prefix filter can select `src/../../../tests/fixtures/provider_nofile.rs` and display its resolved path outside `src/`. `fixture_sources` lists repository Rust fixtures verified by test dep-info; only the combined test view may contain them. They are excluded before counting. Unrecognized paths and duplicate file headers still fail.
- `c889a478` confirmed the providers exclusion (218 tests, C0 7616/8393, C1 2231/2872) but stopped at the daemon bin unit harness. `rustc --test` replaces `main`; with zero unit tests the harness may have an LLVM coverage map but no profile data or counter sections. The runner still executes it, verifies the zero-test result and ELF sections, and records `counterless_bin_harness: true` without making up a profile. This requires a matching production executable whose `main.rs` must independently show hits. Packages with no tests or no real profiles still fail. The two packages with production binaries run first.
- C0: mapped LLVM execution lines (`llvm-cov show`, one per file/line). C1: only LLVM `Branch (line:column): [True: ..., False: ...]` outcomes. OR hits at the same coordinate across harnesses/instantiations. Exclude `Folded - Ignored`, not actual 0/0 execution counts on real counters. `4dbbe08b` ran all 58 daemon targets but failed to parse a partially folded branch. In `[True: n, Folded]` or `[Folded, False: n]` only the numeric side counts, even for n=0. This agrees with native LLVM branch summaries on `true || x` and `false && x`. `folded_outcomes` lists each excluded side of these partially folded branches after merging instantiations. C1 denominators can be odd. `missing_outcomes` uses `[line, column, "true"|"false"]`; `folded_branches` uses `[line, column]`. Probe blind spots such as `match` and `?` are **not** invented branches. See `unmapped_sources` for declarations or macro invocation files with no independent mappings. These are source-coverage proxies, not a claim of all control-flow paths.

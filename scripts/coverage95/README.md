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

## Real rejection sample (not a baseline)

At `060fd1377956cd06701aeb0bf85198c9fa819f9e` on aarch64, `python3 -B scripts/coverage95/verify.py check --crate paseo-pty --min-c0 95 --min-c1 95` ran 36 passing tests in seven targets. C0 **725/1079**, C1 **105/286**; `manager.rs` missed the true outcome at 90:12. It correctly exited 1 at `gate` for both metrics. The subsequent relay build exposed Cargo omitting `extra-filename` for interop; the wrapper now handles that non-hashed bin. The separate relay development run after the fix passed 44 tests (C0 973/1031, C1 180/212).

## Continuous counters and interrupted runs

`1525843f` stopped at storage with `llvm-profdata exited 1` after protocol (53 passed) and relay (44 passed). Do not skip damaged inputs: one test lowers its child file-size limit. After enabling LLVM continuous profile writes, the `81c486d1` storage check passed 224 tests (C0 7531/7924, C1 1920/2436). At `023d26bc` the same 36 PTY tests now yielded C0 952/1079, C1 196/286: the `terminal` harness produced ten profiles instead of one, accounting for additional `native.rs` hits. This is a **measurement change**, not new tests. The same two-package check stopped in `paseo-client:test:daemon` because the SDK requires `$HOME/daemon`, not the generic `$HOME/paseo`. It was not a valid joint result.

`3ed4d670ff70bb05b333c1ba4cda0d72d9adcc68` fixed the SDK home. `python3 -B scripts/coverage95/verify.py check --crate paseo-pty --crate paseo-client --min-c0 0 --min-c1 0` exited 0. PTY: 36 tests, C0 953/1079, C1 197/286; SDK: 9 tests including `isolated_daemon` plus `status`, C0 422/457, C1 98/130. This proves joint collection, **not** threshold compliance. Real PTY I/O outcomes can vary between runs (the additional hit here was `native.rs:475:34`, true).

Watch the logged stage and minute heartbeat during queue waits. An interrupted run never qualifies, even if some package metrics are present. Re-run from scratch, not from a previous report. `binary_main_lines` records the independent `main.rs` line counts using the production executable alone; these are evidence, not an additional term in package totals.

## Measurement details

- A nonblocking lock in `<common git parent>/target/wt-rp-12a-cov-meter/coverage.lock` protects all worktrees; retry a busy run later. Use the existing project queue or queued PATH shim, offline and locked. A run-private Cargo target prevents old executables, incremental state or counters from other SHAs. Fresh profiles are merged per harness then package, not across packages. After export, retire the measured test executables and private incremental intermediates, retaining compiled dependencies for the next package. The absolute `report:` path is printed at startup. JSON is replaced atomically, including on failure. Only `ok: true` and exit 0 indicate success. `packages` may be partial on failure; see `stage`, `error`.
- Platform: project Linux host, rustc `1.100.1` commit `20ddd01716a87c0fcf06ae4752d85a4abc15bcdf` with matching `llvm-tools` (LLVM 23.1.5), GNU ar, cc, linker and the offline fixture dependencies. No installation or rustup default change. Only the instrumented rustc children receive a crate-name scoped `RUSTC_BOOTSTRAP` for `-Zcoverage-options=branch`. The same-line probe also compiles with only `-Cinstrument-coverage` as a negative control.
- Default features and native cfg. Inventory from both manifests (vendored vt100 is not a Paseo package). `cargo test --no-run --tests` per package, then run all default unit and integration harnesses off-slot under temporary homes; `#[ignore]` manual benchmarks remain ignored and are listed by count. SDK integration reuses `sdk/rust/verify.py:run_real` with an isolated daemon on `127.0.0.1:0` and disabled providers. No doctests, examples, benchmarks, dependencies or other packages' test suites credited to the measured package. The relay interop fixture can exercise its library but is not a production bin.
- Rustc dep-info reconciles `src/**/*.rs` with production and test-only inputs. The non-test rlib objects and production bins provide an **empty-profile source mask**. The merged profile is read against those objects plus the Cargo test artifacts. This includes unit-only hits without counting inline `#[cfg(test)]` code. A linked default profile filename also catches binaries whose test parents use `env_clear()` or remove the working directory. The instrumented objects use relocatable counters and `%c` continuous profiles, including the linked default for children. A child killed before runtime initialization cannot be credited.
- `8bf77d6f` reached the providers export after five complete packages but was **not** a valid baseline. LLVM's source prefix filter can select `src/../../../tests/fixtures/provider_nofile.rs` and display its resolved path outside `src/`. `fixture_sources` lists repository Rust fixtures verified by test dep-info; only the combined test view may contain them. They are excluded before counting. Unrecognized paths and duplicate file headers still fail.
- C0: mapped LLVM execution lines (`llvm-cov show`, one per file/line). C1: only LLVM `Branch (line:column): [True: ..., False: ...]` outcomes. OR hits at the same coordinate across harnesses/instantiations. Exclude `Folded - Ignored`, not actual 0/0 execution counts on real counters. `missing_outcomes` uses `[line, column, "true"|"false"]`; `folded_branches` uses `[line, column]`. Probe blind spots such as `match` and `?` are **not** invented branches. See `unmapped_sources` for declarations or macro invocation files with no independent mappings. These are source-coverage proxies, not a claim of all control-flow paths.

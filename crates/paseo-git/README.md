# paseo-git

Rust / Tokio service for local Git reads and worktree lifecycle operations. This implements [core PRD W1.4](../../docs/prd/rust-paseo-core.md#61-w14有界异步-git--worktree--diff-服务). It uses the installed Git CLI as its repository backend, with no Node runtime, watcher subscription, fetch, or daemon connection. Linux is the primary target.

Create one service and clone it across request handlers; clones share the process semaphore, cache, and singleflight table:

```rust,no_run
use paseo_git::{DiffTarget, GitService, WorktreeCheckout};

# async fn example() -> paseo_git::Result<()> {
let git = GitService::default();
let repo = git.probe("/path/to/repo").await?;
let branches = git.branches(&repo.root).await?;
let status = git.status(&repo.root).await?;
let diff = git.diff_summary(&repo.root, DiffTarget::Head).await?;

let created = git.create_worktree(
    &repo.root,
    "/path/to/new-worktree", // Parent must exist; destination must not exist.
    WorktreeCheckout::NewBranch {
        name: "feature/example".into(),
        start_point: Some("HEAD".into()),
    },
).await?;
git.archive_worktree(&repo.root, &created.path).await?; // Keeps the branch.
# Ok(())
# }
```

The public structs are service data types with camelCase serde fields. Daemon/protocol handlers can project these into wire responses; this crate does not register RPC routes. Paths preserve native Unix bytes, including non-UTF-8 names; JSON serialization of a non-UTF-8 path returns a serde error rather than silently replacing bytes.

- Defaults: 4 concurrent Git processes, 500ms result/path TTL, 100ms failure TTL, 512 entries in each of the result and path-resolution caches, 30s execution deadline, 4MiB output limit per stream, and at most 4,096 file entries in each diff summary. Diff stdout is parsed in fixed 8KiB chunks with only a split record buffered (max 64KiB); the runner reads one overflow byte to detect excess and rejects it before retaining it. Reaching either cap returns `GitError::OutputLimit` rather than publishing a partial summary. On Linux the default executable is `/usr/bin/git` when available, avoiding shell launchers in PATH; otherwise it is `git` from PATH. `GitServiceOptions` can select another executable and configure these limits. Read results are `Arc`s, so fan-out does not copy entire status/diff snapshots.
- Canonical paths, subdirectories, and symlink aliases share a working-tree key. Concurrent resolution of the same input path shares one filesystem discovery, and warm lookups perform no filesystem work until the TTL expires. Explicit invalidation resolves the input afresh, so it also handles a retargeted symlink. Git validates each cold read. Probe, branches, worktrees, status, and each diff target have separate singleflight keys and each executes one Git command per load. Separate linked worktrees keep separate status/diff snapshots.
- Cache admission uses up to 64 short-held map shards (bounded by the configured entry capacity). Ready entries can be evicted at capacity; pending entries cannot. When a shard is full of pending reads it returns `GitError::Overloaded` for callers to retry. No filesystem or process work runs while a map lock is held.
- Queue time does not count against a Git command's execution deadline. Timeout/output overflow kills and reaps the process; on Unix, the entire process group is killed, including filters retaining pipes. Caller cancellation leaves shared reads running. Worktree writes also finish after caller cancellation so invalidation is not skipped. Git hooks and fsmonitor are disabled, and ambient `GIT_*` overrides plus global/system Git config are excluded.
- Worktree writes serialize by canonical common Git directory using sharded asynchronous locks. Fresh registry reads identify the affected worktrees; invalidation before and after writes prevents an old in-flight result from repopulating the cache. Reads during writes can still see an intermediate snapshot. Call `invalidate(cwd)` after external changes; TTL is the fallback. Invalidating a tree invalidates all its read types.
- Archive refuses main, unregistered, locked, or dirty worktrees and never forces deletion. It removes the linked working directory and its Git registration; it retains the branch. New-branch creation never resets an existing branch. Bare repositories and invalid repositories return errors.
- Status includes untracked files and conflicts. Diff summaries cover tracked files: `WorkingTree` compares against the index, `Index` covers staged changes (including an unborn repository), and `Head` covers all tracked changes against an existing HEAD. Binary line counts are `None`, and renames retain both paths. Failures and malformed output never become an empty/clean result.

Run the acceptance suite through the queued Cargo command using the shared incremental build cache:

```sh
CARGO_INCREMENTAL=1 cargo test --offline --locked -p paseo-git
```

Diff responses are parsed incrementally from fixed-size reads; the service does not first materialize `git diff --numstat -z` output. Each stream has the configured byte budget, a diff record is limited to 64 KiB, and a summary is limited to 4,096 entries. Overflow fails closed with `OutputLimit`, terminates/reaps the process group, and never returns a partial summary. Cache and path-resolution metadata use up to 64 capacity-bounded shards. A full shard rejects a new distinct in-flight key rather than evicting work; a matching in-flight key still joins, completed entries remain evictable, and unrelated shards continue independently.

The crate also uses a real repository to verify the exact 4,096-entry success boundary, 4,097th-entry fail-closed behavior, and successful recovery with no cached partial summary.

To reproduce the load-test evidence, use an optional report destination (otherwise tests only print the report):

```sh
PASEO_GIT_BENCH_REPORT="$PWD/crates/paseo-git/scale-evidence.json" \
CARGO_INCREMENTAL=1 \
cargo test --offline --locked -p paseo-git --test concurrency -- --nocapture
```

The load test uses repositories in the system temporary directory. It issues 50 simultaneous status reads against root/subdirectory/symlink aliases, checks exactly one Git process, then issues another 5,000 reads in batches of 50. The combined P99 (including the cold 50), cold P99 and warm P99 must each be below 20ms in strict performance mode; the default suite checks functional invariants and records the measurements. The initial cold batch P99 is reported separately: those 50 times share one scan and can all reflect one host scheduling delay. It also checks singleflight on every other read type, creates 100 real linked worktrees with distinct dirty paths, and queries status with a process limit of two. It then concurrently checks 100 distinct tracked diff summaries and verifies each worktree's unique line counts. An artificial 100ms command delay makes the status queue exceed the 2s execution deadline while all 100 reads still succeed. That deliberately delayed, queue-inclusive P99 is reported separately from the same-repository latency gate.

The report also contains a separate cold-batch target flag. To enforce the requested 50-concurrent cold-query P99 <20ms, add `PASEO_GIT_REQUIRE_COLD_P99=1` to the report command above. This strict check runs after writing the evidence, including on failure, and also enforces the warm and combined P99 gates. A passing functional suite or combined polling P99 does not establish that the cold target passed.

The current rp-5d report is in [`scale-evidence.json`](scale-evidence.json). In this single debug run, 50 cold same-repository requests coalesced into one Git command (P99 3.733ms), the 5,000 warm requests had P99 0.012ms, and the combined 5,050 requests had P99 0.298ms. All 100 distinct dirty worktrees and 100 distinct tracked diff summaries succeeded with peak Git child concurrency two; the deliberately delayed status run took 5.50s overall (queue-inclusive P99 5.47s). The test-process RSS was 11,132 KiB and excludes Git children. These are one shared-host sample on small temporary repositories, not an improvement ratio or a large-repository/production-daemon measurement.

[Round 3 acceptance evidence](tests/evidence/w1-4-round3.json) contains five independent strict test-process reports, all passing, plus commands and available host-load measurements:

| Metric | Minimum | Maximum |
| --- | ---: | ---: |
| 50 cold status requests, P99 | 3.976ms | 14.286ms |
| 5,000 warm status requests, P99 | 0.031ms | 0.296ms |
| Combined 5,050 requests, P99 | 0.648ms | 2.239ms |
| Rust test-process RSS | 5,956 KiB | 6,784 KiB |

Every run executed exactly one Git command for the same-repository status requests, and all 52 distinct dirty worktrees succeeded with peak Git concurrency two. The complete 22-test suite and `cargo clippy -p paseo-git --all-targets -- -D warnings` also passed. This completes W1.4 acceptance for the measured small-repository workload. Runs 2–5 recorded shared-host 1-minute load averages of 12.54–12.85; no other project's processes were stopped or reconfigured, and no exclusive CPU window is claimed.

Historical measurements remain available: the [earlier passing sample](tests/evidence/w1-4.json) recorded cold P99 14.332ms; later shared-host contention produced cold P99 20–120ms and [combined P99 44.398ms](tests/evidence/w1-4-latest.json). The five passing runs do not imply a hard real-time guarantee under arbitrary scheduling contention, large repositories, or slow disks. All RSS figures exclude Git children and the production daemon; no Node speedup or memory reduction was measured. Functional tests use temporary homes and repositories, no service ports, and never access production Paseo data.

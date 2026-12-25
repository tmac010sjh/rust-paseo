# v0.21 parity matrix

`scripts/parity/contracts.json` is the checked-in v0.21.0 inventory snapshot, collected from the read-only upstream package tree. It records package/file hashes, 542 distinct WS tags, 234 error codes, and 132 captured CLI help pages. `scripts/parity/report.json` is regenerated with `compare`; its current CLI section uses the 41-page, zero-failure Rust help capture in `scripts/parity/traces/rust-cli-help.json`, collected after a successful queued current-worktree build. The evidence includes source revision, build command and binary SHA-256 (checked before/after capture). Static source inventory never proves live compatibility, and CLI help is not command execution or WS behavior proof. Regenerate the upstream inventory with a larger `--cli-time-budget` when needed; failed or timed-out paths remain explicit in `cli.failures`.

## Commands

```bash
python3 -B scripts/parity/matrix.py snapshot \
  --upstream /home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo \
  --cli-time-budget 480 --cli-timeout 20 --output scripts/parity/contracts.json
python3 -B scripts/parity/matrix.py compare \
  --contracts scripts/parity/contracts.json --rust-root . \
  --rust-cli-help scripts/parity/traces/rust-cli-help.json --report scripts/parity/report.json
python3 -B scripts/parity/matrix.py check \
  --contracts scripts/parity/contracts.json --rust-root . \
  --rust-cli-help scripts/parity/traces/rust-cli-help.json --report target/parity-rp5l/check.json
python3 -B scripts/parity/matrix.py probe-node \
  --requests scripts/parity/requests/daemon-status.json \
  --output scripts/parity/traces/node-daemon-status.json
# From this worktree; cargo on PATH is the global queue wrapper.
export CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/shared-dev
mkdir -p target/parity-rp5l
export PARITY_CARGO_MESSAGES=$PWD/target/parity-rp5l/build.jsonl
export PARITY_RUST_DAEMON=$CARGO_TARGET_DIR/debug/paseo-daemon
CARGO_INCREMENTAL=1 cargo build --locked -p paseo-daemon --bin paseo-daemon \
  --target-dir "$CARGO_TARGET_DIR" --message-format=json > "$PARITY_CARGO_MESSAGES" &&
python3 -B scripts/parity/matrix.py probe-rust \
  --rust-daemon "$PARITY_RUST_DAEMON" --cargo-messages "$PARITY_CARGO_MESSAGES" \
  --requests scripts/parity/requests/daemon-status.json \
  --output target/parity-rp5l/rust-daemon-status.json
python3 -B scripts/parity/matrix.py trace \
  --upstream-trace scripts/parity/traces/node-daemon-status.json \
  --rust-trace target/parity-rp5l/rust-daemon-status.json \
  --output target/parity-rp5l/status-diff.json
```

The snapshot records file hashes, package versions, upstream schemas, recursive CLI help pages, error-code strings, config fields and timeline schema fields. CLI help is invoked with a per-call temporary `HOME` and `PASEO_HOME`; no command is invoked except `--help`. Only zero-exit output with a parsed `Usage` line becomes a page; nonzero exits and successful non-help output are explicit failures without stderr text. The recursive probe is bounded by `--cli-timeout` per command and `--cli-time-budget` in total. A missing Node runtime or an exhausted/failing help capture is recorded as unavailable/unverified, never as a pass.

`probe-node` starts the pinned v0.21.0 server package's real test daemon with offline fake Agent clients under a temporary allowlisted environment and random loopback port. It reads the private local credential only inside that temporary root, injects a `hello`, sends the checked-in session request vector, and writes only a recursively redacted trace. It never imports production HOME/config or starts a real Provider. The fixed sample is a Node-side oracle; it is not Rust parity until compared against a separately captured Rust daemon using `trace`.

`probe-rust` requires a trusted local executable and its original single successful Cargo JSONL stream. Pass `--target-dir` explicitly: the queue shim can override an environment-only setting for long-lived worktrees. When both `PARITY_RUST_DAEMON` and `PARITY_CARGO_MESSAGES` are exported, the parity unittest reruns the live Rust sample alongside Node; otherwise no unverified shared binary is launched. Do not commit, edit or reuse build logs from other checkouts. The tool checks the bin target, manifest, main source and executable paths against this worktree and rejects dirty or newer Rust inputs and newer binaries. It pins a private copy, verifies SHA-256 before and after capture and records the Git revision; these checks detect stale inputs and concurrent changes, not malicious build logs. The daemon listens on `127.0.0.1:0` with an empty private `--home`; only its own PID document with a server ID and bound listener qualifies as ready. Both probes inject the same hello, require unique session request IDs, and shut down only their own child. Use only reviewed offline vectors, never requests that start providers or access external services.

`trace` exits 0 for equal normalized records, 1 for observed differences, 2 for input/probe errors. `count` counts mismatched records; `mismatches[].changes` indexes field deltas by JSON Pointer relative to the record. Fixed request IDs, boolean vs number, missing vs null, and null vs a runtime timestamp remain distinct. The compared values are redacted before reporting. The saved static report does not silently turn these behavioral deltas into passes.

## What has actually been exercised?

Run `python3 -B scripts/parity/coverage_report.py` after regenerating the checked-in reports. It rebuilds the CLI and RPC comparisons offline from validated traces, requires byte-identical behavior reports, checks the upstream CLI paths/Usage and WS request schema evidence against the static report, and writes `coverage-report.json`. Exit 0 means indexing succeeded, **not parity**; exit 2 means invalid inputs. Use `--output target/parity-rp5l/coverage.json` to avoid touching the checked-in index. It does not rebuild Rust or refresh the static source inventory.

`interfaces` is keyed by static ID. Each row points to any static repair, the exact samples, the distribution of their outcomes and any behavioral repairs. Empty `sample_ids` means **not exercised** even when `static_status` is `match`. A sample exercises one case, never all argument combinations or all routes. In particular, `cli:run` has matching static help but no argument replay. The snapshot currently covers:

| Inventory class | Rows (including static OOS) | Rows with dual samples | Cases | No samples |
| --- | ---: | ---: | ---: | ---: |
| WS request-shaped schemas | 242 (45 OOS) | 53 | 291 | 189 |
| CLI leaf commands | 115 (40 OOS) | 30 | 417 | 85 |
| CLI command groups | 16 (6 OOS) | 0 | 0 | 16 |

`unsampled_breakdown` counts each gap once, taking static OOS first. Of the 189 unsampled WS shapes, 45 are OOS (including the outbound browser request); among the rest, one is server-to-client, eight have no top-level request ID, and 135 are correlated client requests. This partition is **not** an execution allowlist. `static_cli_matches_with_differences` lists leaf IDs whose static command row matched but at least one paired sample has a behavioral repair. It excludes both untested commands and commands whose sampled cases all matched. Look up `interfaces[id].behavior_repair_ids` for the actions, not the help verdict.

**v8 inventory correction (core PRD §5.3).** The scan now intersects standalone `protocol/dist/**/*.d.ts` declarations with the five WS / session / tunnel handshake unions in `messages.d.ts`. `test_parity_inventory.py` loads the real `messages.js` exports to independently compare every union member and top-level key set. Relative to v7 this adds 70 tags (including 18 `hosts.*`) and removes 16 non-members. Nested `config.mcpServers.type = stdio` no longer hides `agent.create.request`. `daemon.clients.list.request` has four fields, not the concatenated session union. `ping`, `pong` and `session` keep both declarations under one tag with `alternatives`. Dotted paths retain nested fields, including repeated union alternatives; these are not an exhaustive type checker. The Rust macro scanner sees immediate members only, so nested paths remain unverified, not missing. The Timeline/config cross-file indexes still compare bare field names, not paths.

The request denominator includes `chat/*`, `schedule/*` and `loop/*` slash RPCs, even though they are outside this profile. Inspect `session_union` and `top_level_request_id`: two request-shaped rows are server-to-client (`agent_permission_request`, `browser.automation.execute.request`); eight client-to-server shapes lack a top-level `requestId`. Only 232 satisfy both prerequisites for correlated replay, **not** proof of support or safety. `unsampled_critical` now includes `agent.create.request` alongside two Hub operations. Do not automate Agent creation, real sends or Hub calls from this list. CLI counts exclude the root page; child samples don't count for their parents.

`observed_codes` maps 27 codes to sample IDs separately for CLI JSON, RPC `payload.code` and typed `payload.error.code`. `WORKSPACE_NOT_FOUND` and `WORKSPACE_SCRIPT_LIST_FAILED` are CLI diagnostics, not codes from the script list reply. `TERMINAL_NOT_FOUND` is observed on 18 Node CLI lookups, not in the direct terminal capture responses. The ten Node `UNKNOWN_ERROR` cases are configuration validation failures, not missing arguments. `AGENT_ALREADY_ARCHIVED` occurs on 24 Node CLI samples only. `paired_samples_by_field` intersects both sides on the **same sample, field and value**. `AGENT_NOT_FOUND` appears in 26 Rust CLI samples. Twelve also return it on Node: `stop:id`, `inspect:absent`, the four `archive` cases with IDs, and their aliases. `MISSING_PROMPT` pairs on two blank-input samples, `INVALID_TIMESTAMP` on two malformed `--since` cases and `invalid_cursor` on seven list errors. `host_unknown` pairs on 12 lookups, all with different messages. These 35 pairs do not establish general semantic equivalence. `rpc_retry_fields` lists only explicit `retryable` or `retryAfterMs` fields in RPC summaries. It is currently empty, not proof that retry is disabled.

The v5 Rust scanner records direct string arguments to `CliError::new` and `DispatchError::coded` plus literal struct/JSON code fields. It skips test files, ordinary inline test items, comments and string examples; this is a source heuristic, not Rust expansion or data flow through wrappers. It no longer invents codes by uppercasing helper names. `rust_literal_sources` gives candidate file/line/syntax, not a stack trace. `AGENT_NOT_FOUND` was missed because its literal is passed to `CliError::new` in `execute.rs`.

The v6 upstream refresh retains all 117 help pages and the original five package inventories. It adds **9 distinct codes at 12 throw sites** in exactly two server files: `session.js` and `workspace-labels/internal/service.js` under `server/dist/server/server/`. `upstream_errors.py` recognizes first-argument literals in standalone `throw new SessionRequestError(...)` and `throw new WorkspaceLabelError(...)` in the formatted distribution, not arbitrary JS or the embedded UI. Dynamic arguments, including `creation.errorCode ?? "unknown"`, are not treated as direct literals. That refresh brought the count to 229 codes. The eight additional static repairs were new inventory evidence, not eight newly observed failures.

The v7 scan adds **5 codes at 6 response sites** in the same `session.js`, without changing the earlier help or package inventories. `upstream_reply_sites` identifies the direct `handler_error` literal (line 1685) and `agent_refresh_failed` fallback (4128); the latter is not used when forwarding a `WorktreeRequestError.code`. The other three codes (`agent_resume_failed`, `project_list_failed`, `project_suggestions_failed`) have only static evidence. This narrow `this.emit` pattern does not follow shorthand variables or arbitrary expressions. Of 234 upstream static codes, 36 have Rust literals (**unverified**), 198 have none and 35 additional Rust literals have no upstream row.

For observed codes, `upstream_throw_sites` lists file, line, syntax and enclosing function when recognized. `invalid_cursor` now has three upstream candidates, not a Rust-only `extra`. Seven paired occurrences do not cover the history error. The four observed label codes have upstream locations but no Rust literals. `missing_static_sources` now flags only `ENOENT`: the CLI `send` bundle reads the prompt file and rethrows exceptions with a code before the `PROMPT_FILE_READ_ERROR` fallback. `upstream_forwarding_candidates` points to the 1-based call location and the two absent-file samples. This narrow minified-bundle check does not fabricate a literal `ENOENT`, prove the sampled call stack, or infer retry policy.

## RPC behavior report

`python3 -B scripts/parity/matrix.py rpc-report` rebuilds `scripts/parity/rpc-report.json` offline from the sixteen reviewed request files and thirty-two saved traces. It exits **1** on the recorded differences (0 if all sampled replies and handshakes agree, 2 for invalid evidence). `summary` counts each RPC once, not repeated `server_info` differences. `unsupported` counts a Rust `rpc_error / UNSUPPORTED_REQUEST` against a typed Node reply separately from `changed`. Both produce repair entries. Each row links the static `ws_item_id`, fixed request ID and zero-based response record index. `changes` uses JSON Pointers relative to that record. Missing `error_fields` keys mean **not on the wire**; `null`, `false` and `0` are not missing. Retry policy is unknown when not emitted. Only reviewed synthetic error messages are reproduced verbatim. This report does not upgrade static error-code rows or imply a full method pass.

To capture fresh pairs after the queued build above, keep the exported paths and run:

```bash
out=target/parity-rp5l/replay
for suite in daemon-status empty-home config project project-edit timeline directory directory-capable workspace labels agent-missing hosts terminals terminals-owned scripts usage; do
  python3 -B scripts/parity/matrix.py probe-node \
    --requests "scripts/parity/requests/$suite.json" --output "$out/node-$suite.json" || exit 2
  python3 -B scripts/parity/matrix.py probe-rust \
    --rust-daemon "$PARITY_RUST_DAEMON" --cargo-messages "$PARITY_CARGO_MESSAGES" \
    --requests "scripts/parity/requests/$suite.json" --output "$out/rust-$suite.json" || exit 2
done
python3 -B scripts/parity/matrix.py rpc-report --traces-dir "$out" --report "$out/report.json"
```

Observed empty-home behavior: **6 of 11** read-only samples matched. Missing Agent and Workspace lookups returned null; blank Workspace, child-list and both child Timeline errors agreed. A blank Agent identifier produced a Node error but Rust returned null error. Queue lookup errors differed in wording. All three missing-Agent Timeline queries (`tail`, inferred `after`, explicit `before`) returned a typed empty window with `error` in Node versus `rpc_error / NOT_FOUND` in Rust. This does not exercise nonempty history or provider execution. The repair entries identify dispatch/test targets per case; run the same vector after fixing a handler.

### Empty Host directory over direct WS (core PRD §5.3)

`requests/hosts.json` is the only permitted `hosts.*` vector in the isolated probes. It performs six reads on one fresh connection per peer, without registering, routing to or contacting another host. The generic endpoint probe rejects these methods. Capture checks the directory's `self.serverId` against that daemon's handshake, `self.label` against the local hostname and `hosts` against `[]` before aliasing local identities. It rejects a blank or reused subscription ID before assigning sequence aliases. Replay requires the same ordered vector and identities.

- `default`, `off`, `after-off`, `after`: **4 matches**. Both omitted `subscriptionId` for omitted/false `observe`, including after two observation attempts. The `host ls` CLI cases are separate, not evidence of these WS fields.
- `on`, `again`: **2 unsupported**. With `observe:true`, Node returned the same initial directory with two distinct subscription IDs; Rust returned `rpc_error / UNSUPPORTED_REQUEST` both times. This confirms the documented Rust limitation. See `repair:rpc:hosts:on` and `:again`: implement connection-scoped observers in `dispatch.rs` / `hosts.rs`, preserving plain reads. Test `hosts.changed` delivery and disconnect cleanup separately. Empty snapshots alone cannot prove push, release or nonempty-host behavior.

Sixteen suites total **53 methods / 291 pairs / 73 matches / 168 changed / 50 unsupported / 218 sample-linked repairs**.

### No-source usage queries (rp-5l PRD rounds 54–59)

`requests/usage.json` runs only against a private empty home. The v0.21 test loader has no builtins, external plugins are disabled, and the worker checks the source registry, account caches and pending fetches are empty before each real handler. It accepts only reviewed synthetic filters and never `forceRefresh:true`. Each dispatched method and handler argument projection is checked after shutdown. Omitting refresh alone does **not** guarantee offline behavior on a normal daemon. The generic endpoint probe refuses both families.

- **15** `usage.list_reports.request` pairs: Node returned 9 successful completions (including unknown, blank and repeated report IDs), 4 `Unknown agent: <id>` errors, and 2 `agentId and reportIds cannot be combined` errors. Presence wins over truthiness: even `agentId:""` and `reportIds:[]` conflict. All are typed completions with `error` and **no** `reports` field or preceding update. Any update or unexpected payload fails the capture; no report contents are stored.
- **2** `provider.usage.list.request` pairs bracketing the modern reads: Node returned `providers:[]` and a valid UTC millisecond `fetchedAt` (aliased only after validation). Rust returned `rpc_error / INVALID_REQUEST` on **all 17** requests, not `UNSUPPORTED_REQUEST`. Fix protocol decoding and authorized dispatch before adding either reply shape. Node advertised all four `usage_features`; Rust omitted them. Empty reads cannot establish stream, refresh, credential or quota compatibility.
- For a live dual recheck with the verified daemon build paths above: `python3 -B -m unittest -v scripts.tests.test_parity_usage scripts.tests.test_parity_matrix.RpcBehaviorTests.test_no_source_usage_vector_replays_real_daemons`.

### Stopped workspace scripts (rp-5l PRD round 53)

`requests/scripts.json` is the only permitted workspace script vector. It uses fresh Node and Rust daemons, the same non-Git Workspace registry as the CLI and a fixed `A1/paseo.json`. The two declarations reference nonexistent relative commands. `43210` is configuration data, not a listener. Nothing is started, stopped, probed for health or exposed via a tunnel. The harness checks the config digest after shutdown. To rerun both sides, export the two verified daemon build paths above and run `python3 -B -m unittest -v scripts.tests.test_parity_scripts scripts.tests.test_parity_matrix.RpcBehaviorTests.test_script_list_vector_replays_real_daemons`.

- **4 equal replies** (`empty`, `other`, `background`, `archived`): `scripts:[]`, `error:null` on both sides. This cannot prove the Rust daemon resolved the supplied ID.
- **3 different replies**: for `configured` and `after`, Node returns `task2` (service, configured port) before `task10` (plain script, null port), both stopped. Rust returns `[]` both times. For `absent` both return `[]`, but Node also reports `Workspace not found: rp5l-absent` in `payload.error` while Rust returns null. Check the empty-policy branch in `crates/paseo-daemon/src/workspace_scripts/mod.rs`: enforce read access, resolve the workspace and project the configured scripts independently of execution grants.
- The suite's `management_gate` records `workspaceScriptManagement:true` on Node and an omitted field on Rust. The direct WS reader does not enforce the CLI's feature gate. This is not evidence that the upstream CLI would issue these queries against Rust. Do not advertise full script management on the basis of list support alone.

### Empty terminal directories and absent streams (rp-5l PRD round 51)

`terminals` and `terminals-owned` issue the same 25 reads in the same order on fresh isolated peers. The latter adds only `owned_subscriptions:true` to hello and prefixes request IDs with `owned-`. Both profiles use the same verified Rust build. The generic endpoint probe rejects terminal calls. No PTY is created, written to or killed. `subscribe_terminals_request` counts **one correlated initial `terminals_changed` frame**, not an additional event. A successful owned watch needs a nonempty ID unique on that connection; aliases use the request name so a rejected watch cannot shift the remaining comparisons.

| Method | Match | Changed | Evidence and repair |
| --- | ---: | ---: | --- |
| `list_terminals_request` | 12 | 6 | Without `workspaceId`, blank and absent-directory `cwd` return an empty list on Node but `NOT_FOUND` on Rust. With `workspaceId`, both return a list, but Rust also echoes `cwd:""`. In `terminal_collections.rs`, distinguish `Query::parse` path handling from `Query::snapshot` field omission. Never turn a failed filter into an unfiltered list. |
| `subscribe_terminals_request` | 6 | 10 | Rust returns `NOT_FOUND` on blank or missing directories even with `workspaceId` (8 cases). On two successful legacy watches Rust echoes an extra `workspaceId`. Mirror `legacyMessage` in the upstream server's `session/owned-subscriptions/index.js` **only for legacy delivery**, not for filtering or owned snapshots. |
| `capture_terminal_request` | 8 | 0 | Missing ID, default, ANSI and range options: both return `lines:[]` and integer `totalLines:0`. |
| `subscribe_terminal_request` | 8 | 0 | Same absent ID with no restore, live, visible or full snapshot: typed `Terminal not found` error with no slot or subscription ID. |

In `rpc-report.json`, `terminals-owned.changes_vs_legacy` (on the named suite) compares each side to itself, ignoring only the correlated response ID. Node adds `subscriptionId` on all eight watches and `workspaceId` on the four filtered by workspace. Rust adds `subscriptionId` on four successful watches; the other four remain errors. Both finish with an empty unfiltered list. These results do not test nonempty selection, terminal output, change delivery or release. With the two exported Rust build paths above, run `python3 -B -m unittest -v scripts.tests.test_parity_terminals scripts.tests.test_parity_matrix.RpcBehaviorTests.test_empty_terminal_vectors_replay_real_daemons` for focused replay and fresh dual captures.

### Missing-Agent controls: rejection is not delivery

Use the exact `agent-missing` vector with `probe-node` / `probe-rust`, never the generic WS endpoint. Each daemon gets a new empty home. Two synthetic identifiers (a short name and a well-formed UUID) and a blank string are the only targets. No setup/import, live Agent, model, external service or terminal is needed. Capture stops before the next request if a fetch does not confirm absence or a send does not return an explicit typed rejection. Each peer was recorded twice: identical exchanges after the hello; normalized handshake differences within each peer: zero. These are **50 pairs / 21 methods (19 new) / 9 matches / 30 changed / 11 unsupported**.

- `suites[].agent_missing` reports eight explicit null reads per peer. Both peers returned typed `accepted:false` for all eleven sends. Only `/message/message/payload/error` changed in each pair. For both short and blank identifiers, empty text changes Rust's error to the byte limit; Node keeps the identifier error. Fix lookup/validation order in `dispatch.rs` / `provider_runs.rs` without admitting messages. Queue controls preserve false and null, but their wording differs. `wait` still has `status:error`, `final:null`, `lastMessage:null` on both sides.
- The twelve within-peer `controls` compare against the named base, ignoring only `payload.requestId`. Repeating `send-keyed`, reusing the same `messageId` with different text, and repeating delete have stable replies per peer. These are **manual** repeats, not evidence of deduplication, retry policy or a successful turn. Rust differs from its own controls on empty text and both nonempty close batches; Node has no within-control deltas.
- Node sent seven `activity_log` errors before replies (rename and config) and three between a failed reply (refresh or archive) and the following `fetch_agent_response`. Rust sent none in those windows. `events_after` belongs to the preceding sample, bounded by `barriers`, not to the following read. This is ordering evidence; the events have no `requestId`. Only one reviewed frame is allowed per window, with exact text and envelope; only its UUIDv4 and millisecond UTC timestamp are aliased. Unexpected frames fail capture. `refresh` counts as changed, **not** unsupported: both reply with `rpc_error`, even though Rust's code is `UNSUPPORTED_REQUEST`.
- For rewind/archive, distinguish bad format from missing UUID. Node drops missing agents from `close_items_response`, but Rust returns `NOT_FOUND` for the whole batch. Node acknowledges missing and repeated deletes with `agent_deleted`, not `delete_agent_response`; Rust reports unsupported. These are not deletion tests against real data. See the per-case actions and reproduction targets in `rpc-report.json`.

### Configuration sequence

Use `probe-node` / `probe-rust`, **not** `probe-ws`, for `requests/config.json`. It writes only a boolean in each private daemon home and attempts an empty write to an unregistered relative root under the temporary cwd. The isolated probes restrict these methods to this field and synthetic project. For set/reload only, `events_before` is the ordered list of intervening `session → status → daemon_config_changed` frames (maximum four). Each frame must have a config object and no correlation ID. An unrelated push, excess frames or wrong reply ID fails capture. `[]` means no such frame before the reply, **not** no later notifications. The report compares the whole redacted exchange, but summarizes only the selected boolean and reviewed error details.

| Observed sequence | Node v0.21.0 | Rust worktree | Retest focus |
| --- | --- | --- | --- |
| `autoArchiveAfterMerge` get → set true → get → reload → get → set false → get | Four reads: false, true, true, false. Both writes have typed replies. Three config pushes precede set/reload/set replies. | All reads false; both writes `UNSUPPORTED_REQUEST`; no pre-reply pushes. | Check dispatch, authorized patch handling and notification ordering, not just schema defaults. |
| Reload | Reports `agents.catalogRefreshTimeoutMs`, `daemon.cors.allowedOrigins` applied and `daemon.listen` needing restart. | Empty path arrays. | Inspect `pairing_rpc.rs`; the Node harness sets launch overrides. Don't copy its settings to production. |
| Absent project, read / write | Typed `ok:false`, `error.code:project_not_found` twice. | Read succeeds with null config/revision; write returns `rpc_error / INVALID_REQUEST`. | Check root visibility before file I/O; verify the v0.21 write variant is decoded before testing revision conflicts. |

The **9 configuration requests** produced 7 changes and 2 unsupported responses, including differences in default fields even when the selected boolean matches. This is single-session readback, not persistence across restart or a successful registered-project write.

### Registered project and restart

`requests/project.json` is a complete 11-RPC experiment, **not** a template for testing a real project. Use `probe-node` or `probe-rust` as above. Only the pinned canonical vector can bind `<project>` to the child’s empty non-Git cwd. The parent waits for the first daemon to exit cleanly, starts a second on another ephemeral listener with the **same** isolated home and cwd, and performs a fresh local hello before `project-list-restarted`. The second hello is at record 20; it is not an RPC. Unexpected pushes or wrong request IDs fail the sequence. This measures replies and intervening frames, not notifications after disconnect.

Each config exchange includes `file_after`: `null` means no `paseo.json`, otherwise it records the reviewed config, SHA-256 of the actual bytes and stat revision **before the next request**. Within each run, the same positive `mtimeMs`, project ID or server ID uses the same alias across both processes. Project ID hex length, the `host:` prefix, revision size and the stale request’s literal `0` stay visible. Node v0.21.0 writes `{}\n` (3 bytes) for `{}` with `expectedRevision:null`. Both the repeated null and `{mtimeMs:0,size:3}` attempts to save `{"worktree":{}}` return `stale_project_config` with the original `currentRevision`. The file, config, revision and registered project survive restart. This is not a test of global daemon config persistence.

The `restart` summary separates registration identity, file presence, unchanged content + revision, and API readback. `null` for a retention check means there was no pre-restart value to retain. The `phase` and `response_index` fields skip the second handshake when counting RPCs. The descriptor comparison keeps observable ID format differences; it does not require changing already persisted identifiers.

### Existing file and controlled retry

`requests/project-edit.json` runs six more RPCs in a **different** temporary home. It starts from a known `{}\n` on disk, created exclusively by the collector and checked against the expected 3-byte hash and `mtimeMs:1700000000000` before registration. `edit-read-seed` therefore tests actual reads even if `project-write-new` was rejected in the previous suite. `edit-stale` and `edit-retry` request the same inert edit, first with the wrong mtime and then the known seed version. The retry input is fixed **before** observing either daemon. `conditional_retry.reported_revision_matches_retry` (per side) compares it with the reported `currentRevision`; absent conflict evidence yields `null`. `retry_saved_edit` checks that the daemon returned the newly saved content and revision and that they match the actual file. This tests a specific conditional retry, not automatic retry behavior, backoff, or a `retryable` flag.

### Project findings and repair order

The two project suites add **17 samples**. Only the initial empty list and the initial read of a registered project without a file agree. No unsolicited frame was observed between these requests and their replies. Before adding seeded history: **14 methods / 38 requests / 8 match / 28 changed / 2 unsupported**, with 30 sample-linked repairs. No observed error explicitly set `retryable` or `retryAfterMs`.

1. **Write dispatch** (`project-write-new`, `project-conflict-*`, `edit-stale`, `edit-retry`): all five registered-project Rust writes returned `rpc_error / INVALID_REQUEST`. No file appeared in the first run; the seed remained unchanged in the second. Check the protocol decoder and authorized dispatch before implementing atomic compare-and-replace. Do not interpret missing files as data lost on restart.
2. **Existing-file reads** (`edit-read-seed`): both disks held the same 3-byte file, but Rust returned `ok:true, config:null, revision:null` on all three seeded reads. Node read the seed, rejected the stale edit, then accepted the correct revision and read back the new 21-byte file. This isolates a read difference independent of the rejected writes. Replace the unconditional null reply only after checking project visibility and safe file access.
3. **Project descriptors** (`project-add`, `project-list-added`, `project-list-restarted`): both sides retained the registered ID and key across restart. Node used `host:<server>:<project>` and an automatic icon revision; Rust used only the path and omitted the icon revision. Node's sampled ID suffix had 16 hex digits, Rust's 32. Rust also included `errorCode:null` on successful add where Node omitted it. Review wire shape before changing storage or identity semantics.

### Closed Timeline, projection and search

Use the complete `requests/timeline.json` with `probe-node` and `probe-rust` only. Each isolated daemon gets the same synthetic `closed` UUID, a temporary cwd, no persistence handle and eight timestamped source events. The Node worker uses `agentStorage.upsert` and `timeline.create/append` and checks that no live Agent was loaded. Rust starts on a fresh `agents` record and a `timelines` JSONL file. The two tool lifecycle rows are display data, not executable commands. No Provider session is started. `timeline_seed.sha256` covers the logical agent and entries before binding the cwd, not database bytes.

The first nonempty tail supplies each peer's own epoch (`<epoch:1>` in the vector and traces). Before sending a navigation request the recorder checks its sequence against the indicated earlier response from the same peer. Offline replay repeats those checks. The stale literal, positional probes, numeric search offset, event timestamps and exact source ranges are not normalized away. `page.startCursor` and `page.endCursor` in the summary show the sequence or null; `entry_spans` are `[seqStart, seqEnd]`, not a list of all covered sources. Consult the trace for disjoint `sourceSeqRanges`.

| Cases | Observed wire behavior | Follow-up |
| --- | --- | --- |
| `history-tail`, `-before`, `-after`, both boundaries and `-all` | Both sides: tail 7–8, before 7 returns four entries ending at cursor 6, after 6 returns the tail. No entries and null cursors beyond either edge. Full read merges fragments 2–3 and tool updates 4 and 6, preserving the intervening reply at 5. | Regress ordered content, timestamps and `collapsed` as well as cursors. |
| `history-span`, `-turn`, `-inside-span` | Both sides: limit 3 extends to four entries; one whole turn returns two entries. After 5 with limit 1 returns the 4–6 tool with both cursors at 6. | Do not equate source bounds with the requested row count or assume a row's anchor must equal its page cursor. |
| `history-stale`, `-future` | Both reset to the last two entries, preserving direction `after`. Wrong epoch sets `staleCursor`, sequence 9 in the current epoch sets `gap`. | Distinguish a stale identity from a future sequence. No reboot or retirement tested. |
| `history-canonical` | Node v0.21.0 still returns projected (6 entries); Rust returns canonical (8). | Review extension negotiation before changing raw-history clients. |
| `history-search-*`, `history-prompts` | Node finds `PART   two` at the merged end 3. `e` hits 5, 7, 8; cursor 5 excludes 5. The miss is an empty success. Prompt index selects 1 and 7. Rust returns `UNSUPPORTED_REQUEST` for all five. | Implement authorized reads against stored projection/prompt data; no live provider is required. |

**All 12 page replies differ as complete RPCs**: the stored Agent descriptor has 15 field differences even on otherwise identical pages. For example, Node supplies no available modes and false streaming/dynamic mode/reasoning capabilities; Rust supplies four modes and true flags. Check `agent_snapshot` for offline vs runtime defaults, including null/omitted attention fields. `timeline.page_match` excludes only the `agent` object (not `agentId`); **11/12** match on that basis. `entries_match` compares only the entry list; substantive differences still count in the full RPC status.

### Agent directory and history

`requests/directory.json` runs 36 read-only RPCs. Each new home contains identical registry arrays for a non-Git project and workspace, plus five closed Agent records (no persistence, no resume). `directory_seed.sha256` covers these logical inputs with the temporary cwd replaced by `<project>`. IDs ending in 1–5 denote an attention row, its peer, that peer’s child, an archived row and a background row. Rows 2 and 3 tie on `updatedAt`. No subscription or live Agent is required.

The fixed vector includes the **literal** opaque pagination strings from an upstream pre-pass, not session credentials. Replays verify each source `nextCursor` on Node and send the same bytes to both sides. `cursor_from.also_issued_by_rust` is true for the six list continuations/mismatches and null for both history continuations (no Rust cursor). Full diffs are positional; the directory summary additionally compares common rows by ID to avoid misdiagnosing an inserted row as multiple changed projects.

| Cases | Result and next check |
| --- | --- |
| `dir-*` (24) | All three invalid cursor errors match, including lowercase `invalid_cursor` and the different diagnostics for bad format, changed sort and changed query. On 19 of 21 paired pages the ordered IDs and complete `pageInfo` agree, including default/title/attention/query pagination. All 21 replies differ: Node omits `subscriptionId` on unsubscribed reads; Rust sends null. Across 36 common row observations all project placements match and all closed descriptors differ. Reuse the offline Timeline snapshot checks. |
| `dir-background`, `dir-background-filter` | With the default CLI hello (no `background_agents`), Node returns 3 rows, Rust 4 including the background Agent. Recheck capability gating in addition to the top-level and filter flags. A background workspace is a distinct case, not tested here. |
| `past-*` (12) | Node history includes archived rows by default, does not return `totalCount`, and the title-sorted search ` NoTe ` yields 2 then 4,1. `project` matches four rows without a workspace constraint, none with one. Rust returns `UNSUPPORTED_REQUEST` in all 12. Implement authorized history reads and error handling: eleven typed-vs-error cases count as unsupported; `past-invalid` counts as changed because Node also returned `rpc_error` but with `invalid_cursor`. |

`directory-capable.json` repeats five of these requests **including the same IDs** in a fresh home, changing only the CLI hello to declare `capabilities.background_agents:true`. Use `(suite, request_id)` for joins. The report checks the same Rust binary hash, seed and exact control requests. `membership_vs_directory` shows the change on each side: Node adds row 5 to both inclusive lists and inclusive history; its default list and history are unchanged. Rust’s inclusive lists already returned row 5 and stay unchanged; history effects are null because there is no typed Rust page. With this capability all three list pairs agree on IDs and `pageInfo` but still differ on subscription and offline Agent fields. Preserve the legacy-client gate without globally hiding background rows.

### Workspace registry relations

`requests/workspace.json` is a read-only vector over three non-Git projects and five workspaces, with no Agents. `workspace_seed` identifies the fixed registry, including the public synthetic server ID used to stabilize host project keys during Node boot. Only exact registry paths become `<registry>/…`. Use the isolated commands above. With the same `PARITY_RUST_DAEMON` and `PARITY_CARGO_MESSAGES`, run `PYTHONPATH=scripts/tests python3 -B -m unittest -v test_parity_workspace` to replay both peers.

| Request IDs | Observed behavior |
| --- | --- |
| `P`, `D/DH/DT`, `F/H/T` | Both page heads end at B1. Default order A2,B1 → A1 and name order A1,B1 → A2 each reconstruct their full list. C is empty on the first page, absent on continuation. Keep raw project order: Rust iterates sharded storage, so cross-run P checks compare descriptors by project ID. Rust omits `projectIconRevision`. |
| `G`, `GF`, `A`, `C`, `Q` | Both include-background forms add only BG, whose **workspace** flag is true. A returns A1,A2; C has no rows; trimmed mixed-case search finds A2. All 11 paired list pages agree on ordered IDs, `emptyProjects` IDs and `pageInfo`. All 11 differ on `subscriptionId` (absent vs null). |
| `I`, `S`, `J`, `X` | Malformed, changed sort, changed query presence, and foreign Agent cursor all give paired `invalid_cursor`. The latter three use literal Node strings from H, DH and `directory:dir-first`, respectively. No cursor decoding or translation. |
| `L`, `LA`, `LX`, `R`, `RI`, `RX` | A1 agrees with its own list descriptor on each peer, but Rust omits fields including `project`, `metadata` and `updatedAt`. Both AR and an absent ID yield null on lookup. The archive lists return AR, AR, and no rows respectively. |

`derive_from` identifies the base request, `cursor_from` identifies the issuing page, and `suites[name=workspace].relations.*.inputs` names the replies a predicate actually reads. A failed RPC blocks only its consumers. `missing`/`extra` preserve multiplicity. A differing relation links only existing repairs with intersecting JSON Pointer changes; those repairs carry the exact witness paths in `workspace_relations`. These links indicate affected fields, not presumed causes.

The nine-suite total is **20 methods / 118 requests / 20 match / 78 changed / 20 unsupported**, with 98 sample-linked repairs. The 25 relations add no samples or tickets.

### Workspace labels, journal and subscription

Run `requests/labels.json` intact via `probe-node` and `probe-rust`, never `probe-ws`. With the build inputs exported above, `PYTHONPATH=scripts/tests python3 -B -m unittest -v test_parity_labels` reruns both peers. Each fresh home starts with the Workspace registry plus two catalog definitions. A1 holds `Stable` and `Needs Review`; BG and AR hold `Needs Review`. `label_disk` projects only the catalog and assigned names after each mutation attempt and each unfiltered full read. The 23 checkpoints per peer are separate from wire status. Disk changes are relative to the preceding checkpoint (initially the seed), not proof of atomicity, restart recovery or exclusive causality.

Every `<generation:1>` in a request binds to that peer’s actual first list generation. Repeated and changed generations get stable aliases within the connection. The numeric `afterSeq` is **not** adjusted to fit Rust. `seed`, `after-conflict` and `colored` verify the Node source for 0, 1 and 2; `stale` and `future` deliberately exercise fallback. At most four uncorrelated `workspace.label.update` frames may occur before a reply. `events_before` is observed order, not a claim that the request caused the event. Closing the connection ends observation.

| Cases | Findings and retest focus |
| --- | --- |
| `seed`, `current`, `stale`, `future`, `assignments-only` | Node reads two definitions, returns empty **changes** at the current head and full snapshots on foreign generation or future sequence. Rust’s 17 list calls all return an empty **snapshot** at 0. Node matches the on-disk catalog on 6/6 unfiltered reads, Rust on 0/6, including the first read **before any mutation**. Audit `dispatch.rs::labels_snapshot`. |
| `count-*`, `join`, `leave`, `archived`, `collision`, `recolor`, `rename`, `delete*` | Node counts 3 → 4 → 3, including BG and AR, but rejects new assignments on AR. Reusing a name keeps its catalog color. The collision changes neither color nor assignments; recolor affects 0 workspaces, rename rewrites 3. The first delete affects 1, repeat 0. Rust returns `UNSUPPORTED_REQUEST` for all 24 non-list label operations (17 vs typed replies and 7 vs Node errors); the disk projection never changes. Implement authorized reads/edits and verify both files before comparing push behavior. |
| `subscribe`, `release`, `release-again`, `after-release` | Legacy hello: Node omits `subscriptionId` in bootstrap and events, Rust echoes the requested ID in bootstrap. Node pushes upserts 1–3 before create/recolor/rename replies and removal 4 before delete. Both release ACKs match. A subsequent Node delete advances the catalog to 5; no further update observed before the final reply. Rust has no successful writes to test delivery. Check `directory_subscriptions.rs`; these are not owned-subscription tests. |

`labels.<side>.catch_up` tests a **single peer's** name-keyed merge: start from a full read, remove `sync.removals`, apply `labels`, then compare names and colors with a full read at the returned head. Five Node windows reconstruct the snapshot. Four leave an extra `Needs Review`: e.g. from head 1 through recolor and rename (`renamed`), Node supplies `In Progress` but no removal for the old name. From head 2 (`rename-only`) it supplies the removal at 3 and reconstruction succeeds. Check upstream `workspace-labels/internal/sequence.js` and client assumptions before copying compaction logic. This is not a client failure claim. All nine Rust windows are blocked (six snapshot fallbacks, three source cursors never issued), not successful empty merges.

The label suite adds 6 methods and **43 pairs: 2 match / 24 changed / 17 unsupported**. Before adding `agent-missing`, ten suites totaled **26 methods / 161 pairs / 22 match / 102 changed / 37 unsupported**, with 139 sample-linked repairs. Disk, journal reconstruction and push observations do not count as additional RPCs.

### Web UI label replica: real code, offline schedules

`python3 -B scripts/parity/label_replica.py` regenerates `label-replica-report.json` (0 = replayed, 2 = invalid, not a compatibility verdict). Use `--output target/parity-rp5l/replica.json` to check a new run. The worker verifies the server bundle against a fixed SHA-256 and reports line hashes for Metro modules 595 (normalization), 2872 (`HostWorkspaceLabelReplica`) and 2868 (caller, **not executed**). The bundle hash must also match the five-package contract. Only the two pure factories run, in a temporary Node home; no app startup or traffic. This tests the copy shipped with server 0.21.0, not a live site or a reconnect policy. `@getpaseo/client` supplies the transport, not this reducer.

- `applyList` starting at each independently observed base matches **5/9** Node catalogs. All nine cursors reach the expected generation and head. `renamed`, `from-create`, `from-seed`, `end-changes` leave `Needs Review:sky` even after the cursor advances. `rename-only` gets the catalog right but the Map insertion order differs. `order_equal:null` means membership differs. Rust has **no** usable window, not nine successes.
- `applyUpdate` accepts all four consecutive captured pushes, with correct catalogs at every head. Rename and delete differ in insertion order only. The duplicate and gap runs are **offline rearrangements**. A duplicate seq 2 or a jump 1 → 3 is rejected without changing state. After the jump, replaying `renamed` from 1 advances to 3 with the stale key; even the accepted delete at 4 leaves it. Applying the full read at 4 fixes it. Using the full read at 3 instead also yields the correct state at 4.
- Review `workspace-labels/internal/sequence.js` removal compaction before implementing Rust catch-up. Compare `renamed` vs `rename-only` and continuous pushes; do not treat a matching cursor as proof of a matching catalog. `sample_id` links to the original `rpc:labels:*` pair. No offline schedule adds samples or proves a real dropped frame.

## Reading the CLI report

`--rust-cli-help` reuses a complete **historical** capture, with revision and hash in `cli_help_evidence`. For a fresh capture, replace it with `--rust-cli /path/to/rust-paseo`; the flags are mutually exclusive. `check` returns 1 while unresolved differences remain. CLI command rows use each child's path-checked `Usage:`. Parent signatures are context, not evidence that clap accepts zero operands. `arguments.differences` distinguishes positional shape, single-argument label, explicitly listed options and subcommand placeholders. A difference describes help, not proven parser behavior.

The v8 recursive scan recovers 15 visible pages without losing any of the original 117. Commander printed rows without descriptions for six `host` children, `daemon config get/set/unset`, `hub status/disconnect` and `hub permissions grant/list/revoke`. `plugin install|add` is one canonical child with an alias, not two executions. Descriptionless options such as `host add --label <name>` are also retained.

Of 40 shared non-root commands in the saved pair, 21 have matching Usage contracts. Fifteen have text differences: 5 subcommand placeholders, 2 explicit `--provider` options, 7 ID labels (including five `host` commands) and one optional `[path]` vs required `<PATH>` (`project create`). Four `send` / `stop` variants have mixed option/operand alternatives and remain `unverified` in the static report. See the separate execution report below. Option rows are compared separately.

## CLI argument replay

`cli_behavior.py` executes only its built-in cases; it never executes an argv array from a trace. Each side uses a **fresh real upstream v0.21 test daemon** so a different daemon implementation cannot explain a CLI difference. The worker publishes its actual PID and random listener through the upstream PID API only for this suite. The runner checks both before each command. `--home` and `--host` are tested separately; `PASEO_HOME` always points at the temporary instance. Each invocation gets a fresh cwd. The two command forms of `send`, `stop` and `archive` use an absent ID or an empty agent list; no agents are created or started. These are not provider delivery tests.

```bash
out=target/parity-rp5l/cli
mkdir -p "$out"
python3 -B scripts/parity/cli_behavior.py probe-node --output "$out/node-cli-cases.json"
export CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/shared-dev
export PARITY_RUST_CLI=$CARGO_TARGET_DIR/debug/rust-paseo
export PARITY_CLI_CARGO_MESSAGES=$PWD/$out/cli-build.jsonl
CARGO_INCREMENTAL=1 cargo build --locked -p paseo-cli --bin rust-paseo \
  --target-dir "$CARGO_TARGET_DIR" --message-format=json > "$PARITY_CLI_CARGO_MESSAGES" &&
python3 -B scripts/parity/cli_behavior.py probe-rust --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --output "$out/rust-cli-cases.json"
python3 -B scripts/parity/cli_behavior.py report --traces-dir "$out" --report "$out/cli-report.json"
```

The Node suite has 56 cases: 4 project-create target/path combinations and, per command form, 8 prompt subsets, 4 extra prompt edges, 8 stop-selector subsets and 6 archive variants. `PARITY_LIVE_NODE_CLI=1` reruns all 56 during unittest. The default replay validates saved CLI evidence, hashes and order without running unverified shared binaries. Raw stdout, stderr, prompt contents from files, project IDs, absolute paths and endpoint addresses are not recorded. A CLI transport failure, unexpected result shape, or generic `SEND_FAILED` without the reviewed missing-Agent diagnostic aborts capture.

`python3 -B scripts/parity/cli_behavior.py report` rebuilds `cli-report.json` from the saved pair (0 equal, 1 differences, 2 invalid input). With both `PARITY_RUST_CLI` and `PARITY_CLI_CARGO_MESSAGES` exported, unittest also replays the Rust CLI against another fresh Node instance. Use a new queued build if a concurrent job has replaced the shared binary. The pinned CLI SHA-256 belongs to this capture, not the older help fixture.

**Observed on 56 pairs:** 20 matched on the selected fields, 25 changed only in diagnostics (exit, format or error code), and 11 changed in outcome. `cli_item_id` links the 7 help rows. Six repair groups cover 36 differing cases including aliases. This is not a byte comparison of error messages or a claim about other commands.

- `project create`: with `--home`, Node registers cwd, Rust requires a path. With `--host`, both require a path but Node returns JSON `MISSING_PATH` / exit 1 vs clap text / exit 2. Explicit subdirectories worked in both modes.
- `archive` and `agent archive`, with and without `--force`: omitting the ID gives Commander text / exit 1 on Node and clap usage / exit 2 on Rust. For absent short IDs and UUIDs, both return JSON `AGENT_NOT_FOUND` with the original ID and the same `paseo ls` hint. No successful archive was attempted in this empty-Agent suite; see the closed-history test below.
- `stop` and `agent stop`: with the absent ID plus `--all`, `--cwd` or both, Node reports zero interrupted, Rust returns `AGENT_NOT_FOUND`. Neither rejects these combinations at parse time. Empty lists cannot prove what would be stopped in a live project; do not broaden stop scope without review.
- `send` and `agent send`: for ordinary dual/triple sources both reject the prompt (Node JSON vs clap). Blank positional input plus `--prompt`, and a whitespace-only file, reach the missing-Agent error on Node but Rust rejects them earlier. Single valid sources reach the missing-Agent error on both (`SEND_FAILED` vs `AGENT_NOT_FOUND`); a missing file yields `ENOENT` vs `PROMPT_FILE_READ_ERROR`.

### Closed history: archive, repeat and readback

```bash
# Use the queued paseo-cli build and exports from CLI argument replay.
python3 -B scripts/parity/archive_cli.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out"
python3 -B scripts/parity/archive_cli.py report --traces-dir "$out" --report "$out/cli-archive-report.json"
# Without paths, report replays the checked-in traces (0 equal, 1 differences, 2 invalid).
```

Each CLI targets a **separate v0.21 Node test daemon**, not a Rust server. The archive worker's Pino hook saves the three reviewed inbound session method names, never the log arguments. A successful independent `fetch_agents_request` brackets each invocation and must add exactly one line to the audit journal. These queries check the closed history identities and archive times, not just the CLI exit status. The runner checks raw IDs and timestamps in memory, including the time in the diagnostic, then keeps only F/B/R and timestamp relationships. This tests neither active Agents nor the effect of `--force` on in-flight work.

- **12 rechecks**, not new samples: the earlier CLI diagnostics replayed identically with a fresh Rust build. Four no-ID invocations issued no observed session methods. For the other eight, Rust fetched a single Agent then the directory. Node listed then fetched for `rp5l-absent`, and fetched only for the absent UUID. Neither sent an archive request. `direct_rpc_comparisons` links the same synthetic selectors to the two independent direct RPC cases, **not** calls made by these commands.
- **40 new pairs**: each alias × full UUID/seven-character prefix × default/force has a fresh restarted F/B/R seed per peer. All 16 first archives matched on CLI outcome and readback. In 16 repeated commands and 8 attempts on pre-archived R, Node returned exit 1, `AGENT_ALREADY_ARCHIVED` and the existing time without sending another archive. Rust sent `archive_agent_request` and returned exit 0 with that same time. No timestamp replacement was observed. `repair:cli-archive:already-archived` targets the missing `snapshot.archived_at` guard before the running/force branch in `execute.rs`.
- Lookup differences are separate from CLI verdicts: 20 prefix cases plus eight empty-store rechecks differ. Node uses the directory for F/R prefixes and a further single fetch for B; Rust used a single fetch for these prefixes. Before changing the shared resolver, check ambiguous prefixes and background visibility. The audit records method order, not payloads, frame counts or transport retries.

### Paired list replay

`PYTHONPATH=scripts/tests python3 -B -m unittest -v test_parity_lists` checks the saved pair. For new evidence, use the queued **dev** build and exported CLI variables above, then run:

```bash
python3 -B scripts/parity/list_behavior.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out" &&
python3 -B scripts/parity/list_behavior.py report --traces-dir "$out" --report "$out/cli-lists-report.json"
```

`report` alone defaults to the checked-in traces and report (0 equal, 1 differences, 2 invalid). `coverage_report.py` requires both shards and the byte-exact report, separately from the 56 argument cases. Capture checks the five upstream package inventories, pins a verified private CLI copy before starting the oracles, and compares both CLIs on the **same Node daemon per database**, not on a Rust daemon. A seeded instance is restarted with closed histories F (foreground), B (background), R (archived); a second instance has an independent empty home. Project, workspace and Agent controls are re-read between passes and at the end.

Read `list-ABCDE` as host vs home, outside vs project cwd, empty vs seed, trailing vs leading `--json`, and `--background` vs default. E applies only to `ls` and `agent ls`. `-G` adds `--global`, `-GA` further adds `--all`. Each bit is 1 for the first choice. **40 pairs, 17 matches, 23 differences**. All 80 primary calls returned JSON lists. The six `reverse_ids` per side, 12 alias comparisons, 34 one-factor edges and 128 pairwise design cells are not additional samples. Neither alias differed from its counterpart within either CLI. Input cells do not imply exhaustive combinations.

1. **10 missing B results** across `ls` and `agent ls`. On all four E-only edges Node adds B and Rust does not. The two `--all` edges add R on both sides. Check the CLI hello background capability and `model.rs` filter together, using the directory capability pair above before changing daemon defaults.
2. **18 F and 2 R field witnesses**, including all ten missing-B cases. Check `model.rs` list output: Rust omits `createdAt`, `updatedAt`, `lastUserMessageAt` and `archivedAt` (null on F, timestamp on R), plus F's `waitingOn:0`. The `field_deltas` index groups Node → Rust transitions by common member and links to the exact values in `items`. Coverage counts each field only once per case, not once per member.
3. **5 W field witnesses**: `workspace_summary` omits `status:"done"`. All eight `project ls` samples match. Re-run the same cases after fixes; this one-project fixture does not establish multi-project scoping.

### Closed history: inspect and logs

Use the same queued CLI build variables as above. `history_cli.py` checks the upstream trees and executable, restarts a fresh seeded Node oracle, then runs `--json` in its private project. No `--follow`, resume or Provider invocation. Run `report` without options to replay the committed pair. Exit 1 indicates differences, not a capture error.

```bash
python3 -B scripts/parity/history_cli.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out" &&
python3 -B scripts/parity/history_cli.py report --traces-dir "$out" --report "$out/cli-history-report.json"
```

**62 pairs: 52 match, 6 parser differences, 4 diagnostic differences**. The 31 alias edges are not extra samples. Both `inspect` forms agree on the 19-field F/B/R summaries and foreground prefix. Non-streaming logs resolve those same selectors, including B despite the `ls` issue. `events` lists exact synthetic item IDs in output order; `event_dictionary` contains the verified bodies. At `since-3` the entire joined `a1` survives. At `since-6` the completed `t1` survives but the interleaved `a2` does not. `tail-2` returns `u2,a3`, while `tail-tools` returns `t1`, consistent with filtering before truncation. No errors or permissions were seeded; empty filter results are negative controls only.

- `no-id` on all four paths and `bad-tail` on both log paths: Node exits 1; Rust exits 2. Compare parser routing in `args.rs`.
- `logs:absent` and its alias: Node emits plain stderr even with `--json`; Rust returns JSON `AGENT_NOT_FOUND`. Both `inspect` forms instead agree on that JSON error. Review the logs-specific lookup path, not all Agent lookups.
- `bad-since`: both emit `INVALID_TIMESTAMP`, but only Node includes an example in `details`. Compare CLI validation in `execute.rs` before attributing it to RPC errors. Trace exit 0 requires JSON stdout and empty stderr; error rows require stderr and empty stdout. Only reviewed diagnostic classes are retained.

### Read-only status and empty host directory

```bash
# Use the same queued CLI build inputs as above, with a fresh output directory.
python3 -B scripts/parity/status_cli.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out"
python3 -B scripts/parity/status_cli.py report --traces-dir "$out" --report "$out/cli-status-report.json"
```

`status`, `daemon status` and `host ls` run with both `--home` and `--host` against one temporary v0.21 Node worker. Each uses `--json` and `--format json` before/after the command plus a trailing invalid format. The two status commands also run with fresh stopped homes, with and without a v1 config. No connection is made to a displayed default or configured socket. The harness checks the worker PID, bound listener, greeting identity and status RPC before and after each pass. Worker provider lists, relay and Tailscale fields must equal the independent read in full before aliasing. The oracle uses offline test clients. These reads use default provider inclusion, unlike `requests/daemon-status.json`; **no** Rust daemon requests are added here.

**34 pairs:** eight matched (empty host lists), 20 status payloads differed, and six bad formats produced plain text / exit 1 vs clap / exit 2. The 16 live status pairs expose missing `terminalCleanupUnconfirmed: []` on Rust, not a null or a confirmed terminal cleanup result. In 12 local status pairs, both CLIs agreed on actual `listen` (null when stopped), but Rust showed `<zero>` (loopback port zero) for `configuredListen` rather than the upstream `<default>` or the synthetic `<socket>`. In the two configured stopped homes Rust also ignored the custom relative log path. Both reported stopped/not_probed and left no new files there. The four repair groups in `cli-status-report.json` distinguish format handling, worker field projection and local config, including the eight cases with both field issues. Replaying `status_cli.py report` without flags checks the saved evidence; exit 1 is expected until the differences are resolved.

### Host CLI: missing arguments and absent registrations (core PRD §5.3)

```bash
# Fresh, independent Node replay against traces/node-cli-hosts.json (no shared executable).
PARITY_LIVE_NODE_CLI=1 python3 -B -m unittest scripts.tests.test_parity_host_cli -v
# Paired capture uses the queued CLI build inputs above; a single trace cannot produce a report.
python3 -B scripts/parity/host_cli.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out"
python3 -B scripts/parity/host_cli.py report --traces-dir "$out" --report "$out/cli-hosts-report.json"
```

Each CLI gets a fresh, empty v0.21 Node worker. The same 20 fixed negative cases run via `--home` and `--host`, always with `--json`. These are the remaining six Host leaves, **not** six successful operations. `add` never receives a connection. Only the synthetic `rp5l-absent` is used for lookups; no update supplies `--connection`. The server records only inbound session method names and rejects non-list methods before dispatch. An actual `host ls` must return `[]` and log exactly one `hosts.list.request` at each boundary (21 per target per CLI). A missing log, late event, nonempty list, unexpected result or unreviewed command vector aborts capture. Controls and internal lookups do not count as additional CLI or dual-daemon WS samples.

Node emits Commander text and exits 1 without a business request in 20 cases: 12 missing registration IDs, four missing connections and four missing option values. In the other 20 it lists exactly once and returns JSON `host_unknown` with the supplied ID, even for malformed `update --meta` values. There is no evidence here for the `invalid_metadata` error on existing registrations or for any write, identity replacement or outgoing host connection.

**40 pairs, five repair groups** (`cli-hosts-report.json`, report exit 1). Each count includes both targeting modes:

- **12 outcome changes**: Rust validates `--meta` in clap before checking the required argument (four missing-position cases) or resolving the ID (eight malformed updates). Node does the latter lookup even for an empty key or a bad second value. Preserve raw Host metadata until those checks finish; do not relax validation on other commands. The workers saw 20 Node and 12 Rust primary list requests, excluding the 42 controls per side.
- **28 diagnostic differences**: 12 bare missing arguments and four missing `--meta` values get clap exit 2, not Commander exit 1. The 12 matching JSON codes have exit 1 on both sides, but Rust says `Unknown host registration` instead of `Unknown registration rp5l-absent`. Include the requested ID, not connection details.

### Terminal CLI: list filters and capture lookup order (rp-5l PRD round 52)

```bash
# Reuse the queued CLI build inputs above. Both CLIs run against empty Node workers.
python3 -B scripts/parity/terminal_cli.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out"
python3 -B scripts/parity/terminal_cli.py report --traces-dir "$out" --report "$out/cli-terminals-report.json"
# Full independent Node recheck; normal discovery runs a four-command live smoke test and offline replay.
PARITY_LIVE_NODE_CLI=1 python3 -B -m unittest scripts.tests.test_parity_terminal_cli -v
```

`terminal ls` and `terminal capture` use `--json` with separate `--home` and `--host` passes. Before dispatch the worker allows only `list_terminals_request`. For each inbound method it also records the real list handler's normalized filters, not just a payload length. A process-local wrapper calls the original method with unchanged arguments and returns its result. Only fixed synthetic fields and `<project>` can enter the journal. Each primary command is bracketed by independent upstream `terminal ls --all` reads of `[]`, each with one unfiltered inbound query. Adjacent cases share a boundary (29 per target, 58 per worker). Controls are not CLI cases or dual-daemon WS samples.

- **24 Node empty lists:** the default sends the actual project cwd, `--all` omits it, and explicit `.`, `rp5l-absent` and `""` pass through unchanged. A nonempty `--workspace` suppresses cwd in either option order. An empty workspace ID is sent alongside the default or explicit cwd. Repeated options keep their last value.
- **18 Node missing targets:** even with malformed `--start` or `--end` values, capture sends one unfiltered list query, then returns JSON `TERMINAL_NOT_FOUND` and exit 1. It never sends `capture_terminal_request`. This does not establish how valid targets handle line ranges, ANSI or scrollback. **14 parser failures** (conflicts or missing arguments) instead exit 1 with plain stderr and no observed query.
- **56 pairs, all unsupported on Rust:** the queued CLI build rejected the top-level `terminal` command in clap (exit 2, no query) on every case, including the 14 parser failures on Node. `cli-terminals-report.json` groups the repairs into list arguments, scope and precedence, plus capture arguments and lookup. Add the command group in `args.rs` and implement these paths in `execute.rs`; report exit 1 means differences, not failed evidence validation.
- `coverage-report.json` links only identical list selectors via `list_rpc_comparisons` (not the CLI handshake). For the two default `capture` attempts, `capture_rpc_contrasts` points to the separately recorded direct WS request for the same absent ID. That request returned `lines:[]` and `totalLines:0`; it is **not** a CLI success or a second CLI request.

The upstream-only `kill` and `send-keys` checks run against the same empty directory with a list-only worker. Run `PARITY_LIVE_NODE_CLI=1 python3 -B -m unittest -v scripts.tests.test_parity_terminal_cli.TerminalCliTests.test_empty_directory_rejects_targets_before_any_terminal_action` for all 32 cases (four by default). Eight missing arguments stop before lookup; 24 calls list once and return `TERMINAL_NOT_FOUND`. No input, kill or other PTY request is allowed. These checks do not add paired CLI cases or WS samples.

### Script CLI: directory vs ID lookup (rp-5l PRD round 53)

```bash
# Use the queued CLI build paths above; two independent real Node test daemons.
python3 -B scripts/parity/script_cli.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out"
python3 -B scripts/parity/script_cli.py report --traces-dir "$out" --report "$out/cli-scripts-report.json"
# Exit 1 means differences. The default test runs four live Node cases and checks both saved captures.
PARITY_LIVE_NODE_CLI=1 python3 -B -m unittest -v scripts.tests.test_parity_script_cli
```

**50 pairs** (`--json`, separate `--home` and `--host` passes). The disposable worker checks each Pino inbound method against the arguments of the real handler; it accepts only the reviewed directory page or a list for a synthetic ID. Independent Node CLI reads of the configured workspace surround every case, sharing adjacent boundaries (26 per target, 52 per worker). Each must perform both queries and return the same two stopped entries. No command text, local path, credential or request ID is logged by this audit.

- **28 Node directory searches**: absent or empty `--workspace` uses resolved cwd and fetches `project_id` ascending with limit 200. Of these, 12 then list scripts. The other 16 return `WORKSPACE_NOT_FOUND` with the resolved directory and a `--workspace` hint. A parent or child is not a match. The background and archived directories are not found this way. No pagination beyond the first page or duplicate-cwd ambiguity was exercised.
- **18 direct ID reads**: nonempty `--workspace` wins in both option orders, even over a valid cwd when the ID is absent. Repetition uses the final option value. The background and archived IDs both work. Four absent IDs produce `WORKSPACE_SCRIPT_LIST_FAILED`, not `WORKSPACE_NOT_FOUND`. The 30 combined list calls give 12 configured snapshots, 14 empty successes and those four failures. Four missing option values are instead Commander exit 1, plain stderr, no query.
- **Rust: 50 unsupported**, clap exit 2 at `script`, no primary queries. The five `cli-scripts-report.json` groups target `args.rs` and `execute.rs`. The coverage index joins the 30 list calls to the initial direct WS samples by selected ID, checking the same seed and script rows or exact error translation. Neither the CLI's internal calls nor controls add to the WS counts.

### Usage CLI without sources (rp-5l PRD rounds 61–63)

```bash
# Use the queued CLI build paths above. No --refresh, external plugin, or real account.
python3 -B scripts/parity/usage_cli.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out"
python3 -B scripts/parity/usage_cli.py report --traces-dir "$out" --report "$out/cli-usage-report.json"
# report exits 1 for differences, 2 for invalid evidence.
PARITY_LIVE_NODE_CLI=1 python3 -B -m unittest -v scripts.tests.test_parity_usage_cli
```

**62 Node cases** with `--json` and either `--home` or `--host`, on an isolated test daemon with the same empty source guard as the WS suite. `traces/node-cli-usage.json` is upstream-only; these cases are not counted in the paired coverage index. `argv` preserves all tokens after the global options; `path` identifies the semantic command. 14 default actions belong to the `usage` group, 24 cases to `usage ls` and 24 to `usage inspect`. Each worker also checks 64 unfiltered Node control reads, shared between adjacent cases for the same target.

For each read the isolated Node worker records the inbound method, projected handler arguments and a matching `Session.emit` completion. It checks the request ID in memory only and rejects updates, unexpected fields, unpaired requests or replies, and unreviewed error text. The ordered `completions` in the trace come from the server, not from the CLI exit code: 28 primary completions with `error:null` and 26 with an unknown-agent error. The CLI receives the original reply unchanged.

- **8 empty lists, 26 agent errors** on Node. The last `--agent` wins across the parent and `ls`. Even an empty value sends `agentId:""`; the response error becomes CLI `UNKNOWN_ERROR`, not a fallback list. Stack details are checked then replaced by a marker.
- **10 `REPORT_NOT_FOUND`**: `inspect` reads unfiltered, then by `reportIds:[first operand]`, even for an empty ID. Both reads complete with `error:null`. The CLI ignores extra operands. **8 `INVALID_OPTIONS`** conflicts with `--agent` and **10 plain Commander errors** send no queries. Missing required arguments take precedence over the conflict.
- The cross-check links 54 observed reads to seven existing direct WS samples by exact fields and completion. Repeated unfiltered reads cite `default`, not `after` or `forceRefresh:false`. Neither controls nor internal reads increase RPC coverage. No nonempty stream, quota or refresh was tested.

### Local daemon config while stopped (core PRD §5.3)

```bash
PARITY_LIVE_NODE_CLI=1 python3 -B -m unittest scripts.tests.test_parity_config_cli -v
# Use the same queued CLI build inputs as above, with a fresh output directory.
python3 -B scripts/parity/config_cli.py capture --rust-cli "$PARITY_RUST_CLI" \
  --cargo-messages "$PARITY_CLI_CARGO_MESSAGES" --traces-dir "$out"
python3 -B scripts/parity/config_cli.py report --traces-dir "$out" --report "$out/cli-config-report.json"
```

`--json --home <home> daemon config` runs in a new temporary directory **per case and side**, with an empty `PASEO_HOME` decoy. These are local file operations, not access to `get_daemon_config_request` or a running server. Only two `get` cases start without a config. All edits start with a private, synthetic v1 file. A read or rejection must preserve the original bytes (or absence). A save must leave a mode-0600 file containing the reviewed object; another CLI process must read the entire object back without changing it. Exit, streams, JSON types, `applied:false` and the exact quoted start hint are checked before replacing the temporary path with `<home>`. No hint is executed. No stack traces are saved. The 16 Node readbacks are controls, not additional cases.

The pinned Node vector has **39 primary cases**: 10 configured reads, nine `set` saves, seven `unset` saves, 10 JSON `UNKNOWN_ERROR` rejections (six invalid/unknown paths and four invalid values), and three missing arguments on plain stderr. Notable details:

- An absent file reads as `{}` at the root. An unset field omits `value` with `set:false`, unlike an explicitly configured `false`. A UTF-8 BOM is accepted.
- `set` tries JSON first unless `--string` is present. Replacing `daemon.git` drops its previous child. `unset` leaves empty parents and can create them even for an absent path.
- Legacy `allowedHosts` is normalized into `hostnames` before lookup and again before saving. Once `hostnames` exists it wins over an edit to `allowedHosts`; unsetting the legacy spelling does not remove the canonical key.

The pinned Rust executable rejected `config` in clap (exit 2, no JSON, file unchanged) on **all 39 cases**, including the 13 that Node also rejected. They are `unsupported`, not equivalent error handling. Replay `python3 -B scripts/parity/config_cli.py report` (exit 1 for this pair). `cli-config-report.json` groups the fixes by parser, configured reads, set, unset, alias normalization, path validation and value validation. Start by adding the local subcommands in `args.rs` and dispatch in `execute.rs`; use `HomeStorage` for private atomic file access rather than invoking the running daemon. The checks do not imply that all schema paths may be edited.

### Which configuration paths were actually tested?

`python3 -B scripts/parity/config_paths.py` regenerates `config-paths.json` from the pinned server under a temporary home. The worker follows the input side of `PersistedConfigSchema`, including the first object variant declaring a key, and verifies every fixed path with `getPersistedConfigValue` on a frozen empty object. It never loads a file, expands record keys or array indices, or runs commands from the inventory. `schema_node` is the unwrapped Zod node, not a promise about the normalized value. The 117 paths include parent objects and legacy spellings. The generated list is checked against a reviewed digest before offline indexing.

`coverage-report.json` → `persisted_config` separates three kinds of evidence:

- **Direct CLI arguments**: 27 comparisons on seven paths (seven Node reads, 16 saves, four value rejections). The other 12 are three root reads, three missing arguments and six rejected paths. A whole-object replacement, seeded key or control read does not give its children coverage.
- **WS name candidates**: after stripping only the local `daemon.` prefix, 63 paths occur under each response (`get_daemon_config_response.payload.config` and `set_daemon_config_response.payload.config`) and 56 under `set_daemon_config_request.config`. These sets overlap. `daemon.git.maxProcessConcurrency` occurs only in the responses. The index does not infer translations such as `agents.*`, writability, value types or Rust support from similar names.
- **Observed WS values**: `daemon.autoArchiveAfterMerge` is projected by the existing direct RPC suite. Two replies agree on the flag, two differ, and two have it only on Node. Three pre-reply event windows contain this flag only on Node. Equal flag values do not imply equal responses; the links add no requests or CLI samples.

## Live status findings and repair checklist

Replay without starting either daemon: `python3 -B scripts/parity/matrix.py trace --upstream-trace scripts/parity/traces/node-daemon-status.json --rust-trace scripts/parity/traces/rust-daemon-status.json`. Expected exit **1** at the captured revision: both request records agree, both response records differ. These are field/index differences, not independent bugs. Node uses the v0.21 test server with relay disabled; Rust uses a fresh standalone home with no relay configuration. Do not infer configured relay behavior from this vector.

| Record / payload path | Evidence | Implementation and retest |
| --- | --- | --- |
| 1 `status` → `features` | 113 keys absent; `daemonPasswordManagement`, `directorySync`, `relayProtectedSecurity` false vs true | Audit `crates/paseo-daemon/src/dispatch.rs::initial_state_with_relay` against actual handlers and `crates/paseo-daemon/tests/password_management.rs`; separate OOS/disabled flags and never advertise unavailable capabilities. |
| 1 `permissions`, metadata | Rust omits `tunnel.manage`, `access.manage`, `automation.manage`, `hub.execute`; array shifts account for 7 index differences. Missing `capabilities`, `desktopManaged`, `hostname`, `machineKind`, `sourceId`. | Verify owner role and server-info transformations at `crates/paseo-daemon/src/server.rs` and `dispatch.rs` before changing fields. Do not grant privileges to match a test server. |
| 3 `daemon.get_status.response` | Missing `extraListeners` and `tailscale`; `relay` null vs disabled object; `startedAt` timestamp vs null | Add fresh-home and explicitly disabled relay cases to `crates/paseo-daemon/tests/cli_rpcs.rs`, check nullable/optional fields and PID metadata in `dispatch.rs::daemon_status`, then replay. |
| 1 and 3 `version` | `0.1.0` vs `0.21.0` | Check client version gating in addition to protocol version. Preserve the real package version unless a separate compatibility field is specified. |

## Safety and interpretation

- Dynamic/live behavior claims require a later isolated trace. Static Rust source hits are inventory evidence only.
- The endpoint safety helper rejects non-loopback hosts and production port 6767; snapshot/compare/check do no network probe. `probe-node` launches a child using a temporary PASEO_HOME and ephemeral loopback listener and terminates only that child.
- `probe-ws` sends JSON text messages to an explicit loopback `ws://host:port/path`, verifies the RFC6455 upgrade, and captures one text frame per request. The input file must be a JSON array; request/response JSON is recursively redacted before writing the output. Local absolute paths and ephemeral loopback listener ports are normalized in output and comparisons. Frame size is capped at 8 MiB and each socket operation is timeout-limited. It rejects malformed URL syntax, masked server frames and non-canonical frame lengths rather than treating protocol-invalid responses as golden evidence. It performs no login or credential discovery: callers must provide only explicitly authorized, isolated endpoint details and any handshake messages themselves. It does not prove Node/Rust parity, understand streaming subscriptions, or handle unsolicited server events as part of the RPC exchange. Compare separately captured upstream and Rust records with `trace`; a live single-side capture is evidence, not a pass.
- A missing Rust route is not silently accepted because the generated protocol type exists.
- Unsupported/OOS classifications are not matches and require PRD scope review.
- Trace comparison uses original values to detect differences, then redacts credential values in mismatch output; it does not normalize secret fields into a match.
- Error-code name matches and retryability values inferred from code-name heuristics are not treated as semantic proof; absent explicit `semantic_evidence`, matching error codes remain `unverified`.
- The JSON report intentionally contains relative source paths, not host absolute paths, and must not contain passwords, tokens, session keys or cookies.

This first implementation is a matrix foundation, not a claim that every v0.21 API has been behaviorally validated.

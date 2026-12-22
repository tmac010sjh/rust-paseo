# paseo-protocol

`paseo_protocol::federation` defines a separate multi-host discovery, host-label routing, read-only Agent/Timeline snapshot and inbound read-only capability contract. It does not extend the official v0.21 client wire schema or perform network I/O. `aggregate_read_only` keeps disconnected/expired snapshots visible as stale and makes a partial view explicit; see [the federation PRD](../../docs/prd/multi-host-federation.md) and its fixture in `tests/fixtures/federation-golden.json`.

Core JSON wire schemas for `@getpaseo/protocol` **0.21.0**, implementing the [v0.21 compatibility PRD](../../docs/prd/rp-3h-latest-v021-compat.md) and the W1.1 contract in [the core PRD](../../docs/prd/rust-paseo-core.md). The preserved v0.18.2 oracle corpus is checked independently; the real v0.21 Zod uses UTF-16 string bounds and rejects the two synthetic 129/256 emoji host-label cases accepted by v0.18.2. All other legacy core envelope fixtures remain decodable.

`ClientMessage` and `DaemonMessage` are complete WebSocket frames. A `session` frame contains `ClientSessionMessage` or `DaemonSessionMessage`. The generated models use the upstream wire names verbatim, including both legacy `fetch_agent_request` and newer `agent.create.request` naming. Requests generally carry `requestId` directly; responses generally carry it under `payload`. Hello is client initiated; the daemon announces itself through the `status` / `server_info` session payload. There is no invented `auth` RPC or `hello.ok` frame.

```rust
use paseo_protocol::{ClientMessage, decode_client, encode_client};

let message = decode_client(br#"{
    "type": "session",
    "message": {"type": "project.list.request", "requestId": "example"}
}"#)?;
assert!(message.as_session().is_some());
let encoded = encode_client(&message)?;
# Ok::<(), serde_json::Error>(())
```

All generated structs and enums are public and implement `Serialize`, `Deserialize`, `Clone`, `Debug`, and `PartialEq`. Standalone struct deserialization validates the upstream schema as well; callers do not have to remember a separate validation pass. A public struct or untagged union normalizes its entire subtree once, then reads nested fields through a private `FromNormalized` trait. Containers propagate that private path without reapplying schema transforms. Public `Deserialize` always validates, with no ambient validation switch; integer reads retain safe-integer bounds so an untagged union's opaque fallback keeps its original branch semantics. Message enums dispatch by tag and box their payloads. `wire_type()` returns the exact upstream discriminator, and `WIRE_TYPES` lists every supported discriminator for that enum. The byte codecs validate constructed values when encoding and never access a daemon, home directory, credential file, or network port.

`Optional<T>` distinguishes omission from a present value. `Nullable<T>` distinguishes a required null from a non-null value. For example, `Optional<String>` rejects explicit null, while `Optional<Nullable<String>>` can represent omission, null, and a string. Defaulted fields take the upstream default on decoding. Open metadata and provider options remain JSON values; provider IDs are open strings as in upstream. Known enum and literal fields remain checked. RPC error codes intentionally remain open strings where upstream specifies strings; checkout and diff error codes use their upstream enums.

The profile covers Agent create/list/get/send/wait/cancel/archive/delete/resume/import/config/permission/timeline/stream/receipts, Project list/add/remove and metadata, Workspace list/create/archive/recovery/worktrees/scripts, Terminal management/input/resize/snapshots, Checkout/Git/Diff/branches/stashes/forge queries, Host routing, daemon status/config and provider catalog queries, heartbeats, and event subscriptions. The golden manifest records the exact inbound and outbound tag lists. Independently exported legacy `send_agent_message` and `agent_list` data models remain available, but are not added to the upstream Session unions, which do not admit them.

Speech/dictation, browser automation RPCs, plugin runtime RPCs, Chat/Schedule/Loop, binary file transfer, provider installation, and deployment/update/editor operations are outside this profile. The JSON `file.upload` request/response remains available for Agent attachments. Browser capabilities, opaque plugin timeline data, and shared config metadata remain parseable where core schemas reference them. Terminal and diff **binary frame transport** belongs to the transport layer; this crate covers their JSON control messages and snapshots.

The checked-in schema table encodes bounds, safe integer normalization, the actual oracle's Unicode string lengths and ECMAScript trim, defaults, nullable/optional properties, record keys, strict/strip/passthrough objects, unions/intersections, catch fallbacks, and the upstream compatibility transforms. Object and record parsing drops `__proto__` as the upstream Zod parser does, while JSON held by `z.unknown()` remains opaque (including nested keys with that name). Those transforms include filtering legacy attachments, sanitizing text attachment context, filling Checkout `worktreeRoot` and Workspace `workspaceDirectory`/`statusEnteredAt`, normalizing `server_info`, and filtering browser capability commands. Unsupported source refinements or transforms make regeneration fail rather than silently weakening a schema. The immutable table and compiled regular expressions initialize once; normal decoding requires no global mutex.

Regenerate only against the read-only upstream installation:

```sh
node crates/paseo-protocol/tools/export-oracle.mjs \
  /home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/protocol/dist
```

The script requires the exact baseline package version. It hashes the transitive source modules and Zod validation code, records the installed Zod version and probes its string length semantics, extracts the selected Zod graph and typed Rust models, and calls the **real upstream `safeParse`** to produce golden expected values and negative cases. It writes only this crate's generated artifacts. `generated.rs`, `schema.json`, and `tests/fixtures/golden.json` are committed; normal Rust builds and tests need neither Node nor the upstream installation. An explicit alternate `dist` argument makes reproduction possible on other hosts. Use `--check` to re-extract everything and fail if any checked-in artifact is stale, without writing files:

```sh
node crates/paseo-protocol/tools/export-oracle.mjs --check
```

```sh
CARGO_INCREMENTAL=0 \
CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat \
cargo test -p paseo-protocol
```

The offline tests compare Rust serde output with upstream parsed output, treating JSON `1` and `1.0` as the same number. They check every admitted core message plus reachable nested union alternatives, every enum value, required fields, bad field types, auth boundaries, defaults (including defaults wrapped in optional fields), null/omission, emoji and combining character boundaries, safe integers, extension fields and sanitized error reporting. All core client and daemon session tags in the current manifest have minimal and populated upstream fixtures exercised through the checked byte codecs and decoded again. The exporter probes string length boundaries up to 16,384 characters; the 100 MiB base64 upload bound stays in the schema table without allocating giant fixtures. This establishes schema/codec compatibility; live daemon/provider/relay behavior and performance acceptance are covered by their respective workstreams.

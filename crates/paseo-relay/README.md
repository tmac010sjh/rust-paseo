# paseo-relay

Pure Rust endpoint security compatible with the installed, read-only
`@getpaseo/relay` **v0.21.0**, with **v0.18.2** peer compatibility. Requirements
and wire mapping are tracked in
[`rp-3h PRD`](../../docs/prd/rp-3h-latest-v021-compat.md) and the original
[`core PRD`](../../docs/prd/rust-paseo-core.md), section W1.2.

## API and integration

- `crypto::KeyPair`: generate X25519 identities, import/export public and secret
  Base64 keys, import/export the actual `daemon-keypair.json` v2 document
  (`v`, `publicKeyB64`, `secretKeyB64`). The crate does not access a Paseo home or
  replace an identity on an import error. Persist exported documents atomically
  with private permissions in the storage adapter. Private fields and shared
  keys are cleared on drop; `Debug` never includes the private key.
- `noise::{CipherState, SymmetricState, HandshakeState}`: conforming
  `Noise_NK_25519_ChaChaPoly_SHA256`. Supports injected ephemeral keys for protocol
  vectors, AD, full 64-bit little-endian counters, rejected low-order DH inputs,
  directional key split, and poisoned failed handshakes. DH, HKDF, SHA256,
  ChaCha20-Poly1305, HSalsa20 and XSalsa20-Poly1305 use dalek / RustCrypto crates.
- `ClientHandshake` / `accept_daemon_hello`: synchronous, transport-independent
  endpoint admission. Pass `WireFrame::Text` or `WireFrame::Binary` with the
  actual WebSocket opcode preserved. A ready contains an opened
  `EncryptedChannel`. Use `encode` for outbound frames and `receive` for inbound
  events (`Frame`, `Reply`, `Ignored`). Send `Reply` verbatim. On error, apply
  `close_info()` to the physical transport; the endpoint has already discarded
  its keys. `ClientHandshake::legacy` can emulate a pre-protected client.
- `open_client_secure_channel` / `open_daemon_secure_channel`: Tokio wrappers
  over the `Transport` trait. They return an opened `SecureChannel<T>` that owns
  ordered I/O and counters. The client retries the original hello every second.
  Unlike Node's callback API, the Rust client future resolves **after ready**;
  completion replaces `onopen`, and `receive()` delivers app messages. Callers
  that accept application work before open should use their own bounded queue
  (the Node reference keeps the latest 200 pending sends). The pull interface
  naturally keeps early records queued until ready has been sent. Route,
  WebSocket reconnect, liveness heartbeats, and credentials belong to the
  daemon's physical relay adapter, outside this endpoint security crate.

There is no global state or shared lock. Drive one connection from one Tokio
select loop, selecting between cancellation-safe `receive()` and a bounded
outbound queue. Mutably borrowing the endpoint reserves nonces before awaiting
I/O. Cancelling a send poisons the endpoint, so a skipped counter cannot persist
on a supposedly open connection. Wrap either open future in
`tokio::time::timeout` when the caller needs an admission deadline.

The physical adapter must preserve message boundaries, implement ordered writes
and cancellation-safe receive, and apply its deployment's memory/frame budget
before reading large WebSocket messages. The protocol frame limit is
`u32::MAX`; that is a compatibility limit, not an invitation to allow a 4 GiB
allocation on a server. Record decoding checks the exact wire length before
allocating its claimed plaintext length. No partial frame escapes on an error.

## Wire contract

Protected admission uses prologue `paseo-relay-e2ee/1`. A Base64 NK message travels
inside `protected: {"v":1,"message":"…"}` on `e2ee_hello` / `e2ee_ready`. Its
**encrypted** two-byte payload is `[1, binaryCiphertext ? 1 : 0]`; outer JSON
capabilities do not override authenticated parameters. A malformed present
protected field never falls back to legacy. `SecurityMode::Protected` refuses
an absent field as well.

Application records are sequences of
`ciphertextLength(u16 BE) || ChaChaPoly(kind || flags || totalLength(u32 BE) || data)`.
Transport AD is empty. FIRST=1 and FINAL=2. Ciphertext chunks are at most 65,535
bytes, of which at most **65,513** are application data. Even an empty frame has
one authenticated chunk. Record lengths, flags, kind and data sizes must agree
exactly. Text uses fatal UTF-8 decoding. Replays, reorderings and changed
handshake transcripts close the connection. An exact repeated daemon-side hello
gets the cached ready, without regenerating ephemeral keys or resetting counters.

With binary ciphertext negotiated, **all protected records** use binary
WebSocket messages, including text application payloads (v0.21.0 behavior).
Receivers accept both binary records and the Base64 text records sent by v0.18.2;
the authenticated header preserves the application kind. If binary ciphertext
is not negotiated, both kinds use Base64. Legacy channels keep text applications
on Base64 text and negotiated binary applications on binary WebSocket messages,
since their ciphertext has no authenticated kind header. Wire Base64
accepts URL-safe alphabet, omitted padding and surrounding whitespace; pairing
public keys require canonical padded standard Base64. Sizing helpers preserve
the Node implementation's conservative result at chunk boundaries.

Legacy support uses NaCl-compatible HSalsa20-precomputed keys and bundles
`nonce(24) || tag(16) || XSalsa20 ciphertext`. It deliberately matches the old
non-negotiated UTF-8/binary inference and has no replay counter, as in the
reference. Require protected mode to exclude that older construction.

## Reproducible verification

Run from the worktree root:

```sh
CARGO_INCREMENTAL=0 \
CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat \
cargo test --locked -p paseo-relay -j 1
```

Tests use memory, bounded Tokio channels, isolated temporary HOME directories,
and stdio pipes. They never contact a relay or the production daemon and never
load production keys. The Node differential test requires Node and the real
installed v0.18.2 and isolated v0.21.0 modules; it fails explicitly if either
oracle is missing. To use other read-only installations, set `PASEO_RELAY_DIST`
(v0.18.2) and `PASEO_RELAY_V021_DIST` (v0.21.0) to their `dist` directories.
Direct script runs also require `PASEO_RELAY_VERSION=0.21.0` for the new baseline.

`tests/node_interop.mjs` calls the actual `openClientSecureChannel`,
`openDaemonSecureChannel`, `createClientChannel`, `createDaemonChannel`, Noise,
protected-record and crypto exports. It connects them to the validation-only
`paseo-relay-interop` JSON-lines peer built by Cargo. It verifies both endpoint
roles, modern/legacy negotiation, fallback to an older daemon, exact retries,
text/binary framing, non-ASCII UTF-8, multiple chunk boundaries, replay and
corruption closes, protected-only admission and refusal of invalid protected
fields. Fixed ephemeral-key vectors compare both NK messages, transcript hash,
both directional record keys, 64-bit nonce/AD, NaCl shared key and legacy bundle.
Sizing and Base64 helpers are also compared against Node.

Rust tests additionally cover invalid keys, altered AD, nonce exhaustion,
handshake ordering and poisoning, authenticated metadata attacks, split/merged
records, allocation claims, fatal UTF-8, transport EOF/failure/cancellation and
**50 independent Tokio connections**. The concurrency check is functional; it
is not an end-to-end daemon latency/RSS benchmark.

The original [v0.18.2 verification summary](tests/evidence/interop.json) is kept
for historical comparison. The [v0.21.0 and v0.18.2 verification summary](../../docs/validation/rp-3h-round1.json)
records the updated matrix. These reports contain only counts and pass/fail
metadata; synthetic secrets and application payloads are exchanged only over
the temporary subprocess pipes.

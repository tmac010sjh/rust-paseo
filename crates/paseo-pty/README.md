# paseo-pty

W1.5 of [the core PRD](../../docs/prd/rust-paseo-core.md): a Linux-native Rust PTY engine. It runs inside a multi-threaded Tokio runtime, needs Linux 5.9+ with devpts and procfs, and has been tested on Linux arm64. There is no Node dependency, worker executable, daemon, listening port, or persistent terminal data.

## Use

```rust,no_run
use paseo_pty::{SessionOptions, TerminalManager, TerminalSize};

async fn example() -> std::io::Result<()> {
let manager = TerminalManager::new();
let mut options = SessionOptions::new(std::env::current_dir()?);
options.command = "/bin/sh".into();
options.size = TerminalSize { rows: 30, cols: 100 };
let session = manager.create("workspace-terminal", options).await?;
let mut subscription = session.attach();
// Deliver subscription.replay.data first. Subsequent chunks carry byte offsets.
session.write(b"printf 'hello\n'\n").await?;
let chunk = subscription.recv().await.unwrap();
assert_eq!(chunk.offset, subscription.replay.end_offset);
session.resize(TerminalSize { rows: 40, cols: 120 })?;
let exit = session.close().await;
assert!(exit.error.is_none());
manager.shutdown().await;
Ok(())
}
```

`Session::spawn` also works without a registry. `SessionOptions` accepts a command, argument vector (no implicit shell interpolation), cwd, environment overrides, environment inheritance policy, dimensions, buffer limits, and a shutdown grace period. A bare executable name searches the effective child PATH; the default command is `/bin/sh`. `TERM` defaults to `xterm-256color`. For an isolated environment set `inherit_env = false` and supply HOME/PATH explicitly. Invalid dimensions, limits, embedded NULs, nonexistent executables/cwd, and exec permission failures return `io::Error`.

`Session::write` waits for bounded queue space before copying data, then acknowledges the complete kernel write. Inputs are serialized and handle partial writes. Cancelling an enqueued write does not retract the data. Closing a session interrupts both queued and blocked inputs with errors. Terminal bytes retain normal line discipline: newline translation, echo, Ctrl-C, and other terminal controls behave as configured by the child (`stty` or `termios`). Output is raw bytes, including invalid UTF-8 and NULs.

## Streaming and bounds

Each session has its own output lock. PTY reads append to the replay ring and broadcast a chunk under that lock; `attach` takes a replay cut and registers its receiver under the same lock. The replay's `[start_offset, end_offset)` and every live chunk's `offset` refer to the same byte stream. The first live chunk begins at `replay.end_offset`. Detaching simply drops the subscription.

Live output never waits for viewers. Tokio broadcast reports `RecvError::Lagged` if a viewer falls behind. Callers can attach again for a fresh atomic replay/live cut, or use `replay_from(offset)` and reconcile overlapping live chunks by offset. Eviction is explicit when the returned `start_offset` exceeds the requested offset. A future offset is an error. Closed sessions retain replay and status while handles/registry entries remain, and late subscribers get their replay followed by `Closed`.

Default limits per session:

| Resource | Default | Accepted range |
| --- | --- | --- |
| Retained replay bytes | 256 KiB | 0–64 MiB |
| Live chunks | 128 | 1–65,536 (Tokio rounds up to a power of two) |
| Bytes in one output chunk | up to 16 KiB | fixed |
| Queued inputs | 16 | 1–65,536, plus one active write |
| Bytes in one input | up to 64 KiB | 1 byte–1 MiB |
| TERM grace before KILL | 250 ms | 0–30 seconds |

These bounds describe queue payloads and retained bytes, not whole-process RSS. Configuration should be sized for the number of terminals and expected viewer scheduling delays. Replay may start in the middle of an ANSI sequence or UTF-8 character. Screen reconstruction and Paseo wire serialization belong to the daemon/protocol adapter.

## Ownership and cleanup

The registry uses 16 independent shards. An ID is reserved before process creation, so concurrent duplicate creation returns `AlreadyExists` without spawning a second PTY. A failed create releases the reservation; exited sessions remain registered for inspection until `remove`. Removal transfers ownership of the returned session without closing it.

Standalone startup survives caller cancellation; an abandoned result is dropped and cleaned up. Once a manager reserves an ID, creation continues under registry ownership even if its caller cancels. `shutdown` permanently rejects new IDs and waits for both ready sessions and in-flight creation. Multiple shutdown or session-close waiters are supported. Dropping the last manager handle requests closure of all managed sessions, including sessions with external handles. Dropping the last standalone session handle requests closure even if output subscribers remain.

Each terminal has one small forked Rust supervisor and one shell/command process. Only that supervisor enables Linux child-subreaper behavior. It uses signalfd/poll to wait for its own children and control socket; the daemon uses nonblocking PTY descriptors and pidfd readiness. There is no per-terminal I/O thread. Exceptional cleanup during startup errors or runtime destruction uses blocking cleanup outside Tokio workers.

The supervisor creates a new shell session/process group and controlling TTY. It closes inherited daemon descriptors, handles exec startup errors, and reaps children with `waitpid`. Inherited signal handlers stay blocked in the fork supervisor; the shell resets dispositions and unblocks signals before exec. The daemon thread's original signal mask is restored immediately after fork. A startup acknowledgement keeps the supervisor alive until the parent has opened its pidfd, including hosts that auto-reap SIGCHLD.

Closure first signals the shell process group with TERM, then KILL after the grace period. As a private subreaper, the supervisor also terminates and reaps adopted children, including job-control groups and double-forked/setsid descendants. It does the same after natural shell exit and parent/control disconnection. A completed `wait`/`close` means output has drained, the process tree has been reaped, the supervisor itself has been reaped (or auto-reaped), and the master descriptor has been released. Runtime destruction publishes an infrastructure failure only after fallback reaping has finished.

## Verification

```sh
CARGO_INCREMENTAL=1 cargo test --offline --locked -p paseo-pty
CARGO_INCREMENTAL=1 cargo clippy --offline --locked -p paseo-pty --all-targets -- -D warnings
```

The 3 unit tests and 23 integration-test entries cover ring offsets/eviction, stale ID reservation cleanup, cwd/env and binary echo, initial size/SIGWINCH, rapid repeated resize, independent subscribers, replay/live continuity, exit-code/output drain, TERM and KILL, foreground Ctrl-C, background/double-fork descendant cleanup, last-handle drop, cancelled callers, runtime destruction, 32 simultaneous starts versus shutdown, ID reuse, a 1 MiB binary input round trip, a 4 MiB binary output with fast/slow viewers, a 64 MiB output storm with a 64 KiB replay ring, xterm-256color ANSI/screen replay via a test-only vt100 parser, split UTF-8 output bytes, and blocked input alongside another active terminal.

The integration executable also serves as its own filtered Rust fixture. All test sessions use temporary cwd/HOME and no network service. The isolated resource audit runs 32 successful and 32 failed starts in each of two processes: ordinary signal state, and inherited SIGCHLD/SIGTERM ignored plus SIGINT blocked. On this Linux arm64 host both reported `fds_before=8 fds_after=8 children=0`. Child checks cover every thread's `/proc/self/task/*/children`; the descendant tests verify both shell and supervisor PIDs have disappeared.

The extreme-output test verifies replay/broadcast bounds and offset integrity; it does not measure process RSS or constitute an OOM benchmark. The ANSI emulator is test-only; production PTY output remains a raw byte stream. These are engine correctness and cleanup measurements. No Node performance comparison, daemon-wide P99/RSS benchmark, or official-client end-to-end integration is claimed here.

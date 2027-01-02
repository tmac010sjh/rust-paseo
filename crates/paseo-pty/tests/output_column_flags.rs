//! Linux N_TTY column state across writes and live changes to c_oflag.
#![cfg(target_os = "linux")]

#[path = "output_column_flags/fixture.rs"]
mod fixture;
#[path = "output_column_flags/termios.rs"]
mod termios;

use std::time::Duration;

use libc::{OCRNL, ONLCR, ONLRET, ONOCR, OPOST};
use paseo_pty::{Session, SessionExit};
use tokio::{
    sync::{broadcast::error::RecvError, oneshot},
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(15);

struct Stage {
    flags: libc::tcflag_t,
    label: &'static str,
    input: &'static [u8],
    expected: &'static [u8],
}

macro_rules! stage {
    ($flags:expr, $input:expr, $expected:expr) => {
        Stage {
            flags: $flags,
            label: stringify!($flags),
            input: $input,
            expected: $expected,
        }
    };
}

fn check(source: &str, index: usize, stage: &Stage, expected: &[u8], actual: &[u8]) {
    if expected != actual {
        let pos = expected
            .iter()
            .zip(actual)
            .take_while(|(a, b)| a == b)
            .count();
        let byte = |data: &[u8]| data.get(pos).map_or("EOF".into(), |b| format!("{b:02x}"));
        panic!(
            "{source} stage {index} {} ({:#x}) input {:02x?}, byte {pos}: expected {}, got {}",
            stage.label,
            stage.flags,
            stage.input,
            byte(expected),
            byte(actual)
        );
    }
}

fn check_stream(source: &str, stages: &[Stage], mut bytes: &[u8]) {
    for (i, stage) in stages.iter().enumerate() {
        // Charge any extra trailing bytes to the last write.
        let len = if i + 1 == stages.len() {
            bytes.len()
        } else {
            stage.expected.len().min(bytes.len())
        };
        let (actual, rest) = bytes.split_at(len);
        check(source, i, stage, stage.expected, actual);
        bytes = rest;
    }
}

async fn exercise(
    session: Session,
    control: &fixture::Control,
    stages: &[Stage],
    native: &[u8],
) -> SessionExit {
    let mut sub = session.attach();
    assert_eq!(sub.replay.start_offset, 0);
    assert_eq!(sub.replay.end_offset, 0);
    assert!(sub.replay.data.is_empty());
    let mut live = Vec::new();
    for (i, stage) in stages.iter().enumerate() {
        let tag = u8::try_from(i).unwrap();
        control
            .expect(&session, [b'R', tag])
            .await
            .unwrap_or_else(|exit| {
                panic!("stage {i} {} exited before ready: {exit:?}", stage.label)
            });
        let start = live.len();
        let end = start + stage.expected.len();
        let expected = &native[start..end];
        control.ack([b'R', tag]);
        control
            .expect(&session, [b'D', tag])
            .await
            .unwrap_or_else(|exit| {
                panic!(
                    "stage {i} {} exited before write completion: {exit:?}",
                    stage.label
                )
            });

        // The FIFO event can arrive before the PTY reader publishes the bytes.
        // The slave waits for our second reply before changing modes.
        while live.len() < end {
            let Ok(Ok(chunk)) = timeout(Duration::from_secs(5), sub.recv()).await else {
                break; // Report the first missing byte with its mode below.
            };
            assert_eq!(chunk.offset, live.len() as u64);
            live.extend_from_slice(&chunk.data);
            assert_eq!(chunk.end_offset(), live.len() as u64);
        }
        check("live", i, stage, expected, &live[start..]);
        let replay = session.replay_from(start as u64).unwrap();
        check("replay_from", i, stage, expected, &replay.data);
        assert_eq!(replay.start_offset, start as u64);
        assert_eq!(replay.end_offset, end as u64);
        control.ack([b'D', tag]);
    }
    let exit = session.wait().await;
    assert!(exit.success(), "{exit:?}");
    let replay = session.replay();
    check_stream("final replay", stages, &replay.data);
    assert_eq!(replay.start_offset, 0);
    assert_eq!(replay.end_offset, native.len() as u64);
    assert_eq!(sub.recv().await, Err(RecvError::Closed));
    exit
}

async fn run(name: &'static str, stages: &'static [Stage]) {
    if fixture::is_child(name) {
        return fixture::slave(stages);
    }
    let native = timeout(LIMIT, termios::observe(stages))
        .await
        .expect("native PTY timeout");
    check_stream("native", stages, &native);
    let (closed, result) = fixture::drive(name, async move |session, control| {
        exercise(session, &control, stages, &native).await
    })
    .await;
    assert_eq!(result.expect("PTY interaction failed"), closed);
}

#[tokio::test]
async fn exit_before_opening_events_is_not_readiness() {
    const NAME: &str = "exit_before_opening_events_is_not_readiness";
    if fixture::is_child(NAME) {
        return; // Even exit code zero cannot stand in for a FIFO event.
    }
    let (exit, result) = fixture::drive(NAME, async |session, control| {
        control.expect(&session, [b'R', 0]).await.unwrap_err()
    })
    .await;
    assert!(exit.success(), "{exit:?}");
    assert_eq!(result.unwrap(), exit);
}

#[tokio::test]
async fn panic_before_write_ack_reaps_waiting_child() {
    const NAME: &str = "panic_before_write_ack_reaps_waiting_child";
    const FAILURE: &str = "stop before acknowledging the write";
    if fixture::is_child(NAME) {
        return fixture::slave(&[stage!(OPOST | ONOCR, b"\rA", b"A")]);
    }
    let (tx, mut rx) = oneshot::channel();
    let (exit, result) = fixture::drive(NAME, async move |session, control| {
        control.expect(&session, [b'R', 0]).await.unwrap();
        control.ack([b'R', 0]);
        control.expect(&session, [b'D', 0]).await.unwrap();
        // Keep a handle alive so last-handle drop cannot trigger cleanup.
        assert!(tx.send(session).is_ok());
        std::panic::panic_any(FAILURE)
    })
    .await;
    let failure = result.unwrap_err().into_panic();
    assert_eq!(failure.downcast_ref::<&str>(), Some(&FAILURE));
    assert_eq!(exit.error, None);
    assert_eq!(exit.signal, Some(libc::SIGTERM));
    let session = rx.try_recv().unwrap();
    assert_eq!(session.exit_status(), Some(exit));
    assert_eq!(session.replay().data, b"A");
    let child = std::path::PathBuf::from(format!("/proc/{}", session.pid()));
    assert!(!child.try_exists().unwrap(), "unreaped PTY child");
}

#[tokio::test]
async fn ocrnl_does_not_feed_onlcr() {
    const MIXED: &[u8] = b"A\rB\nC\r\n";
    run(
        "ocrnl_does_not_feed_onlcr",
        &[
            stage!(OPOST, MIXED, MIXED),
            stage!(OPOST | OCRNL, MIXED, b"A\nB\nC\n\n"),
            stage!(OPOST | OCRNL | ONLCR, MIXED, b"A\nB\r\nC\n\r\n"),
            stage!(OPOST | ONLCR, MIXED, b"A\rB\r\nC\r\r\n"),
        ],
    )
    .await;
}

#[tokio::test]
async fn onocr_distinguishes_zero_and_nonzero_columns() {
    run(
        "onocr_distinguishes_zero_and_nonzero_columns",
        &[
            stage!(OPOST | ONOCR, b"\rA", b"A"),
            // A left the column nonzero. The first CR resets it for the second.
            stage!(OPOST | ONOCR, b"\r\rB\r\r", b"\rB\r"),
            stage!(OPOST | ONOCR | OCRNL, b"\rZ\r", b"Z\n"),
        ],
    )
    .await;
}

#[tokio::test]
async fn onlret_changes_the_next_onocr_write() {
    run(
        "onlret_changes_the_next_onocr_write",
        &[
            stage!(OPOST | ONOCR, b"a\n", b"a\n"),
            stage!(OPOST | ONOCR, b"\rX\r", b"\rX\r"),
            stage!(OPOST | ONOCR | ONLRET, b"a\n", b"a\n"),
            // ONLRET is already off again. Only the preceding LF can explain
            // the difference between the two otherwise identical CR probes.
            stage!(OPOST | ONOCR, b"\rX\r", b"X\r"),
        ],
    )
    .await;
}

#[tokio::test]
async fn opost_off_then_on_preserves_the_tracked_column() {
    const FLAGS: libc::tcflag_t = ONOCR | OCRNL | ONLCR | ONLRET;
    const SAMPLE: &[u8] = b"\rX\r\n";
    run(
        "opost_off_then_on_preserves_the_tracked_column",
        &[
            stage!(OPOST | FLAGS, SAMPLE, b"X\n\r\n"),
            stage!(FLAGS, SAMPLE, SAMPLE),
            stage!(OPOST | FLAGS, SAMPLE, b"X\n\r\n"),
            stage!(OPOST | FLAGS, b"Q", b"Q"),
            // Raw CR/LF does not reset the nonzero column recorded for Q.
            stage!(FLAGS, b"\r\n", b"\r\n"),
            stage!(OPOST | FLAGS, SAMPLE, b"\nX\n\r\n"),
        ],
    )
    .await;
}

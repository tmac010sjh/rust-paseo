//! Linux canonical word erase, its visual echo and the bytes delivered to read.
#![cfg(target_os = "linux")]

#[path = "word_erase_echo/fixture.rs"]
mod fixture;

use std::{fs::Permissions, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};

use paseo_pty::{Session, SessionExit, SessionOptions, Subscription};
use tokio::{net::UnixDatagram, sync::broadcast::error::RecvError, time::timeout};

const CHILD: &str = "PASEO_WORD_ERASE_CHILD";
const LIMIT: Duration = Duration::from_secs(15);

struct Case {
    prefix: &'static [&'static [u8]],
    suffix: &'static [u8],
    erased: usize,
    edited: &'static [u8],
    literal: &'static [u8],
}

enum Scenario {
    RoundTrip(Case),
    CancelBeforeAck,
}

struct Transcript {
    sub: Subscription,
    bytes: Vec<u8>,
}

impl Transcript {
    async fn receive(&mut self) {
        let chunk = self.sub.recv().await.expect("missing PTY output");
        assert_eq!(chunk.offset, self.bytes.len() as u64);
        self.bytes.extend_from_slice(&chunk.data);
        assert_eq!(chunk.end_offset(), self.bytes.len() as u64);
    }

    // Each producer waits for us before the next stage. An unexpected byte,
    // even at the end of a chunk, must not be skipped.
    async fn expect(&mut self, expected: &[u8]) {
        let start = self.bytes.len();
        while self.bytes.len() - start < expected.len() {
            self.receive().await;
        }
        assert_eq!(&self.bytes[start..], expected, "PTY offset {start}");
    }
}

async fn event(session: &Session, control: &UnixDatagram, expected: &[u8]) {
    // A datagram socket has no EOF if the fixture exits before sending.
    let mut buf = [0; 3];
    tokio::select! {
        len = control.recv(&mut buf) => assert_eq!(&buf[..len.unwrap()], expected),
        exit = session.wait() => panic!("fixture exited before {expected:?}: {exit:?}"),
    }
}

async fn exercise(
    session: Session,
    control: UnixDatagram,
    slave: PathBuf,
    scenario: Scenario,
) -> Option<SessionExit> {
    let mut sub = session.attach();
    assert_eq!(sub.replay.start_offset, 0);
    let bytes = std::mem::take(&mut sub.replay.data);
    assert_eq!(sub.replay.end_offset, bytes.len() as u64);
    let mut out = Transcript { sub, bytes };
    // The terse libtest banner can straddle the snapshot and live chunks.
    // Drain it before any input, independently of the slave's readiness.
    while !out.bytes.ends_with(b"\n") || out.bytes.iter().all(u8::is_ascii_whitespace) {
        out.receive().await;
    }

    for extended in [true, false] {
        event(&session, &control, &[u8::from(extended)]).await;
        let Scenario::RoundTrip(case) = &scenario else {
            session.write(b"\n").await.unwrap();
            out.expect(b"\n").await;
            event(&session, &control, &[b'R', 1]).await;
            // Leave the slave waiting for the ACK. Only outer cleanup can stop it.
            assert_eq!(session.exit_status(), None);
            return None;
        };
        for part in case.prefix {
            session.write(part).await.unwrap();
            out.expect(part).await;
        }
        session.write(&[fixture::WERASE]).await.unwrap();
        if extended {
            // On an empty line, the following LF must be the very next byte.
            out.expect(&b"\x08 \x08".repeat(case.erased)).await;
        } else {
            out.expect(b"^W").await;
        }
        session.write(case.suffix).await.unwrap();
        out.expect(case.suffix).await;
        let line = if extended { case.edited } else { case.literal };
        event(&session, &control, &[b'R', line.len() as u8]).await;
        control.send_to(b"echoed", &slave).await.unwrap();
        out.expect(line).await;
    }

    let exit = session.wait().await;
    assert_eq!(exit.error, None);
    assert_eq!((exit.code, exit.signal), (Some(0), None));
    assert_eq!(out.sub.recv().await, Err(RecvError::Closed));
    assert_eq!(session.replay().data, out.bytes);
    Some(exit)
}

async fn run(name: &str, scenario: Scenario) {
    let args = [
        "--exact",
        name,
        "--quiet",
        "--nocapture",
        "--test-threads=1",
    ];
    if std::env::var(CHILD).as_deref() == Ok(name) && std::env::args_os().skip(1).eq(args) {
        fixture::slave();
    }
    // Set the mode at creation without changing the umask of parallel tests.
    let home = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let mode = home.path().metadata().unwrap().permissions().mode();
    assert_eq!(mode & 0o077, 0);
    let control = UnixDatagram::bind(home.path().join(fixture::DRIVER)).unwrap();
    let slave = home.path().join(fixture::SLAVE);
    let mut options = SessionOptions::new(home.path());
    options.command = std::env::current_exe().unwrap();
    options.args = args.map(Into::into).into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert(CHILD.into(), name.into());
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup timed out")
        .unwrap();

    // Keep a handle outside the task for cleanup on panic or timeout.
    let result = tokio::spawn(timeout(
        LIMIT,
        exercise(session.clone(), control, slave, scenario),
    ))
    .await;
    let closed = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    home.close().expect("remove PTY control directory");
    if !matches!(result, Ok(Ok(_))) {
        eprintln!(
            "fixture exit {closed:?}, PTY bytes {:?}",
            session.replay().data
        );
    }
    let waited = result
        .expect("PTY interaction failed")
        .expect("PTY interaction timed out");
    if let Some(waited) = waited {
        assert_eq!(closed, waited);
    } else {
        assert_eq!(closed.error, None);
        assert_eq!(closed.signal, Some(libc::SIGTERM));
        let child = PathBuf::from(format!("/proc/{}", session.pid()));
        assert!(!child.try_exists().unwrap(), "unreaped PTY child");
    }
    assert_eq!(session.exit_status(), Some(closed));
}

// Each test re-executes just itself, so every listed test exercises a real PTY.
macro_rules! case {
    ($name:ident, $case:expr) => {
        #[tokio::test]
        async fn $name() {
            run(stringify!($name), Scenario::RoundTrip($case)).await;
        }
    };
}

#[tokio::test]
async fn cancel_before_echo_ack() {
    run("cancel_before_echo_ack", Scenario::CancelBeforeAck).await;
}

case!(
    empty_line,
    Case {
        prefix: &[],
        suffix: b"\n",
        erased: 0,
        edited: b"\n",
        literal: b"\x17\n",
    }
);

case!(
    whitespace_around_word,
    Case {
        prefix: &[b"one\t  two  "],
        suffix: b"\n",
        erased: 5,
        edited: b"one\t  \n",
        literal: b"one\t  two  \x17\n",
    }
);

case!(
    word_split_across_writes,
    Case {
        prefix: &[b"keep dr", b"op"],
        suffix: b"next\n",
        erased: 4,
        edited: b"keep next\n",
        literal: b"keep drop\x17next\n",
    }
);

//! Pending Linux canonical input across TCIFLUSH and foreground SIGINT.
#![cfg(target_os = "linux")]

#[path = "input_flush/fixture.rs"]
mod fixture;

use std::{fs, path::Path, time::Duration};

use fixture::Action;
use paseo_pty::{Session, SessionExit, SessionOptions, Subscription};
use tempfile::TempDir;
use tokio::{
    net::UnixDatagram,
    sync::{Mutex, broadcast::error::RecvError},
    time::timeout,
};

const CHILD: &str = "PASEO_INPUT_FLUSH_CHILD";
const LIMIT: Duration = Duration::from_secs(15);
static SERIAL: Mutex<()> = Mutex::const_new(());

async fn event(control: &UnixDatagram, expected: &[u8]) {
    let mut buf = [0; 65];
    let n = control.recv(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], expected);
}

async fn receive(sub: &mut Subscription, bytes: &mut Vec<u8>) {
    let chunk = sub.recv().await.expect("missing PTY output");
    assert_eq!(chunk.offset, bytes.len() as u64);
    bytes.extend_from_slice(&chunk.data);
    assert_eq!(chunk.end_offset(), bytes.len() as u64);
}

async fn exercise(
    session: Session,
    control: UnixDatagram,
    action: Action,
    expected: &[u8],
) -> SessionExit {
    // Only the foreground session leader that read back its termios may
    // authorize the first write (including any later VINTR).
    event(&control, &session.pid().to_ne_bytes()).await;
    let driver = control.local_addr().unwrap();
    let peer = driver.as_pathname().unwrap().with_file_name(fixture::SLAVE);
    control.connect(peer).unwrap();
    let mut sub = session.attach();
    assert_eq!(sub.replay.start_offset, 0);
    let mut bytes = std::mem::take(&mut sub.replay.data);
    assert_eq!(sub.replay.end_offset, bytes.len() as u64);
    // The libtest banner and marker may straddle the replay/live cut.
    while !bytes.ends_with(fixture::READY) {
        receive(&mut sub, &mut bytes).await;
    }
    let start = bytes.len();

    // A completed master write alone doesn't establish N_TTY processing.
    // Require a real canonical erase of the final byte, leaving "draft".
    session.write(b"draft!").await.unwrap();
    session.write(&[fixture::ERASE]).await.unwrap();
    let echo = b"draft!\x08 \x08";
    while bytes.len() < start + echo.len() {
        receive(&mut sub, &mut bytes).await;
    }
    assert_eq!(&bytes[start..], echo);
    control.send(b"echoed").await.unwrap();
    event(&control, b"pending").await;

    match action {
        Action::Flush => {
            control.send(b"flush").await.unwrap();
            event(&control, b"flushed").await;
        }
        Action::Interrupt | Action::InterruptNoFlush => {
            session.write(&[fixture::INTR]).await.unwrap();
            event(&control, &[libc::SIGINT as u8]).await;
        }
    }
    // The same foreground process must survive the operation to read the suffix.
    assert_eq!(session.exit_status(), None);
    session.write(b"next\n").await.unwrap();
    event(&control, expected).await;
    let exit = session.wait().await;
    assert_eq!(exit.error, None);
    assert_eq!((exit.code, exit.signal), (Some(0), None));

    let report = start + echo.len();
    while bytes.len() < report + expected.len() {
        receive(&mut sub, &mut bytes).await;
    }
    assert_eq!(&bytes[report..], expected);
    assert_eq!(sub.recv().await, Err(RecvError::Closed));
    for offset in [0, start, report] {
        let replay = session.replay_from(offset as u64).unwrap();
        assert_eq!(replay.start_offset, offset as u64);
        assert_eq!(replay.end_offset, bytes.len() as u64);
        assert_eq!(replay.data, &bytes[offset..]);
    }
    exit
}

async fn run(name: &str, action: Action, expected: &'static [u8]) {
    // Reuse the selected row as its own child, with no empty helper test.
    if std::env::var(CHILD).as_deref() == Ok(name) {
        fixture::slave(action);
    }
    let _serial = SERIAL.lock().await;
    let home = TempDir::new().unwrap();
    let control = UnixDatagram::bind(home.path().join(fixture::DRIVER)).unwrap();
    let mut options = SessionOptions::new(home.path());
    options.command = std::env::current_exe().unwrap();
    options.args = ["--exact", name, "--nocapture", "--test-threads=1"]
        .map(Into::into)
        .into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert(CHILD.into(), name.into());
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup timed out")
        .unwrap();

    // Capture the supervisor before the child can finish. Keep the handle
    // outside the task so even a panic or timeout goes through close.
    let child = session.pid();
    let status = fs::read_to_string(format!("/proc/{child}/status"));
    let result = tokio::spawn(timeout(
        LIMIT,
        exercise(session.clone(), control, action, expected),
    ))
    .await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    if !matches!(result, Ok(Ok(_))) {
        eprintln!(
            "fixture exit {exit:?}, PTY bytes {:?}",
            session.replay().data
        );
    }
    let supervisor: u32 = status
        .unwrap()
        .lines()
        .find_map(|s| s.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    for pid in [child, supervisor] {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "unreaped PID {pid}"
        );
    }
    let waited = result
        .expect("PTY interaction failed")
        .expect("PTY interaction timed out");
    assert_eq!(exit, waited, "close changed the natural exit status");
    assert_eq!(session.exit_status(), Some(waited));
}

macro_rules! case {
    ($name:ident, $action:expr, $expected:expr) => {
        #[tokio::test]
        async fn $name() {
            run(stringify!($name), $action, $expected).await;
        }
    };
}

case!(tciflush_discards_pending_input, Action::Flush, b"next\n");
case!(vintr_discards_pending_input, Action::Interrupt, b"next\n");
case!(
    vintr_preserves_pending_input_with_noflsh,
    Action::InterruptNoFlush,
    b"draftnext\n"
);

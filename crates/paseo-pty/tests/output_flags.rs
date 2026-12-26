//! Linux slave output processing must be identical in live and replayed bytes.
#![cfg(target_os = "linux")]

use std::{
    io::{self, Read, Write},
    time::Duration,
};

use paseo_pty::{Session, SessionOptions, Subscription};
use tempfile::TempDir;
use tokio::{sync::broadcast::error::RecvError, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);
const CHILD: &str = "PASEO_OUTPUT_FLAGS_CHILD";
const RAW: &[u8] = "LF\n中\r\n🦀".as_bytes();
// ONLCR expands every LF, including the one already preceded by CR.
const EXPANDED: &[u8] = "LF\r\n中\r\r\n🦀".as_bytes();

// Leave ONLCR set in the initial mode to prove OPOST gates it.
const INITIAL: libc::tcflag_t = libc::ONLCR;
const STAGES: [(u8, libc::tcflag_t, &[u8]); 4] = [
    (b'A', INITIAL, RAW),
    (b'B', libc::OPOST, RAW),
    (b'C', libc::OPOST | libc::ONLCR, EXPANDED),
    (b'D', INITIAL, RAW),
];

fn attributes() -> libc::termios {
    // SAFETY: termios is integer storage and stdin is the open PTY slave.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut attrs) },
        0
    );
    attrs
}

fn configure(flags: libc::tcflag_t) {
    let mut attrs = attributes();
    attrs.c_iflag = 0;
    attrs.c_oflag = flags;
    attrs.c_lflag = 0; // Noncanonical single-byte acknowledgements, no echo.
    attrs.c_cc[libc::VMIN] = 1;
    attrs.c_cc[libc::VTIME] = 0;
    // SAFETY: attrs was obtained from this same live slave descriptor.
    assert_eq!(
        unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &attrs) },
        0
    );
    let actual = attributes();
    assert_eq!(actual.c_oflag, flags);
    assert_eq!(actual.c_iflag, 0);
    assert_eq!(actual.c_lflag, 0);
    assert_eq!(actual.c_cc[libc::VMIN], 1);
    assert_eq!(actual.c_cc[libc::VTIME], 0);
}

#[test]
fn child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let mut send = |bytes: &[u8], ack: u8| {
        output.write_all(bytes).unwrap();
        output.flush().unwrap();
        let mut byte = [0];
        input.read_exact(&mut byte).unwrap();
        assert_eq!(byte, [ack]);
    };

    // Force a read boundary inside the last UTF-8 character.
    let (head, tail) = RAW.split_at(RAW.len() - 2);
    for (tag, flags, _) in STAGES {
        configure(flags);
        send(&[0, tag], tag);
        send(head, b'+');
        send(tail, b'!'); // Wait for replay verification before changing flags.
    }
    std::process::exit(0); // Suppress the libtest footer.
}

struct Output {
    sub: Subscription,
    bytes: Vec<u8>,
    checked: usize,
}

impl Output {
    async fn receive(&mut self) {
        let chunk = self.sub.recv().await.expect("missing PTY output");
        assert_eq!(chunk.offset, self.bytes.len() as u64);
        self.bytes.extend_from_slice(&chunk.data);
        assert_eq!(chunk.end_offset(), self.bytes.len() as u64);
    }

    async fn expect(&mut self, expected: &[u8]) {
        loop {
            let received = &self.bytes[self.checked..];
            // The child awaits an acknowledgement, so even one extra byte fails.
            assert!(
                expected.starts_with(received),
                "at offset {} expected {expected:?}, got {received:?}",
                self.checked
            );
            if received.len() == expected.len() {
                self.checked = self.bytes.len();
                return;
            }
            self.receive().await;
        }
    }
}

fn check_replay(session: &Session, start: usize, expected: &[u8]) {
    let replay = session.replay_from(start as u64).unwrap();
    assert_eq!(replay.start_offset, start as u64);
    assert_eq!(replay.end_offset, (start + expected.len()) as u64);
    assert_eq!(replay.data, expected);
}

async fn exercise(session: Session) {
    let mut sub = session.attach();
    assert_eq!(sub.replay.start_offset, 0);
    assert_eq!(sub.replay.end_offset, sub.replay.data.len() as u64);
    let bytes = std::mem::take(&mut sub.replay.data);
    let mut out = Output {
        sub,
        bytes,
        checked: 0,
    };
    // The variable libtest banner can be in the attach snapshot or live stream.
    while !out.bytes.contains(&0) {
        out.receive().await;
    }
    out.checked = out.bytes.iter().position(|&b| b == 0).unwrap();

    for (tag, _, expected) in STAGES {
        out.expect(&[0, tag]).await;
        let start = out.checked;
        let (head, tail) = expected.split_at(expected.len() - 2);
        session.write(&[tag]).await.unwrap();
        out.expect(head).await;
        check_replay(&session, start, head);
        session.write(b"+").await.unwrap();
        out.expect(tail).await;
        check_replay(&session, start, expected);
        check_replay(&session, start + head.len(), tail);
        session.write(b"!").await.unwrap();
    }

    let exit = session.wait().await;
    assert!(exit.success(), "{exit:?}");
    assert_eq!(out.sub.recv().await, Err(RecvError::Closed));
    check_replay(&session, 0, &out.bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opost_and_onlcr_preserve_live_and_replay_byte_offsets() {
    let home = TempDir::new().unwrap();
    let mut options = SessionOptions::new(home.path());
    options.command = std::env::current_exe().unwrap();
    options.args = ["--exact", "child", "--nocapture", "--test-threads=1"]
        .map(Into::into)
        .into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert(CHILD.into(), "1".into());
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup timed out")
        .unwrap();

    // Keep a handle for cleanup even if the interaction panics or times out.
    let result = tokio::spawn(timeout(LIMIT, exercise(session.clone()))).await;
    timeout(LIMIT, session.close())
        .await
        .expect("PTY cleanup timed out");
    result
        .expect("PTY interaction failed")
        .expect("PTY interaction timed out");
}

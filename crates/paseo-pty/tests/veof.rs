//! A zero-length canonical read is local to that read on the PTY slave.
#![cfg(target_os = "linux")]

use std::{
    fs::File,
    io::{self, Read, Write},
    os::fd::AsFd,
    time::Duration,
};

use paseo_pty::{Session, SessionOptions, Subscription};
use tempfile::TempDir;
use tokio::{sync::broadcast::error::RecvError, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);
const CHILD: &str = "PASEO_VEOF_CHILD";
const VEOF: u8 = 0x04;

fn attributes() -> libc::termios {
    // SAFETY: termios is integer storage, initialized by tcgetattr on the slave.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut attrs) },
        0
    );
    attrs
}

fn configure(canonical: bool) {
    let mut attrs = attributes();
    attrs.c_iflag = 0;
    attrs.c_oflag = 0;
    attrs.c_lflag = if canonical { libc::ICANON } else { 0 };
    attrs.c_cc[libc::VEOF] = VEOF;
    attrs.c_cc[libc::VMIN] = 1;
    attrs.c_cc[libc::VTIME] = 0;
    // SAFETY: stdin is the same open slave from which we obtained attrs.
    assert_eq!(
        unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &attrs) },
        0
    );
    let actual = attributes();
    assert_eq!(actual.c_iflag, 0);
    assert_eq!(actual.c_oflag, 0);
    assert_eq!(actual.c_lflag, attrs.c_lflag);
    for index in [libc::VEOF, libc::VMIN, libc::VTIME] {
        assert_eq!(actual.c_cc[index], attrs.c_cc[index]);
    }
}

#[test]
fn child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    // Use unbuffered reads with space for an entire line, even when expecting 0.
    let mut slave = File::from(io::stdin().as_fd().try_clone_to_owned().unwrap());
    let mut buf = [0; 64];
    for (mode, reads) in [("canonical", 3), ("raw", 1)] {
        configure(mode == "canonical");
        println!("@ready:{mode}");
        for _ in 0..reads {
            let n = slave.read(&mut buf).unwrap();
            println!("@read:{n}:{:02x?}", &buf[..n]);
        }
    }
    io::stdout().flush().unwrap();
    std::process::exit(0); // Skip the libtest footer.
}

// A readiness line can share an output chunk with the previous read report.
async fn line(sub: &mut Subscription, pending: &mut Vec<u8>) -> String {
    loop {
        if let Some(end) = pending.iter().position(|&b| b == b'\n') {
            return String::from_utf8(pending.drain(..=end).collect()).unwrap();
        }
        let chunk = sub.recv().await.expect("missing PTY report");
        pending.extend_from_slice(&chunk.data);
    }
}

async fn exercise(session: Session) {
    let mut sub = session.attach();
    let mut pending = std::mem::take(&mut sub.replay.data);
    // The test harness may print its banner on the same line as the first tag.
    loop {
        let banner = line(&mut sub, &mut pending).await;
        if let Some(start) = banner.find('@') {
            assert_eq!(&banner[start..], "@ready:canonical\n");
            break;
        }
    }

    session.write(b"abc").await.unwrap();
    session.write(&[VEOF]).await.unwrap();
    assert_eq!(line(&mut sub, &mut pending).await, "@read:3:[61, 62, 63]\n");

    session.write(&[VEOF]).await.unwrap();
    assert_eq!(line(&mut sub, &mut pending).await, "@read:0:[]\n");
    assert!(!session.is_closing());
    assert_eq!(session.exit_status(), None);

    session.write(b"ok\n").await.unwrap();
    assert_eq!(line(&mut sub, &mut pending).await, "@read:3:[6f, 6b, 0a]\n");
    assert_eq!(line(&mut sub, &mut pending).await, "@ready:raw\n");
    session.write(&[VEOF]).await.unwrap();
    assert_eq!(line(&mut sub, &mut pending).await, "@read:1:[04]\n");

    let exit = session.wait().await;
    assert_eq!(exit.code, Some(0), "{exit:?}");
    assert_eq!(exit.signal, None);
    assert_eq!(exit.error, None);
    assert!(pending.is_empty());
    assert_eq!(sub.recv().await, Err(RecvError::Closed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canonical_veof_commits_pending_bytes_then_allows_more_input_and_raw_veof() {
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

    // Keep a handle outside the task so a failed assertion also runs cleanup.
    let result = tokio::spawn(timeout(LIMIT, exercise(session.clone()))).await;
    timeout(LIMIT, session.close())
        .await
        .expect("PTY cleanup timed out");
    result
        .expect("VEOF interaction failed")
        .expect("VEOF interaction timed out");
}

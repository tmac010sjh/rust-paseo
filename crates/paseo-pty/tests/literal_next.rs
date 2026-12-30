//! Verify Linux canonical literal-next and kill-line handling on a real PTY.
#![cfg(target_os = "linux")]

use std::{
    fs,
    io::{self, Read, Write},
    path::Path,
    time::Duration,
};

use paseo_pty::{Session, SessionOptions, Subscription};
use tempfile::TempDir;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(15);
const CHILD: &str = "PASEO_LITERAL_NEXT_CHILD";
const VLNEXT: u8 = 0x16;
const VKILL: u8 = 0x15;

fn configure() {
    // SAFETY: termios is initialized by tcgetattr on this child's PTY slave.
    let mut attrs: libc::termios = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut attrs) },
        0
    );
    attrs.c_iflag = 0;
    attrs.c_oflag = 0;
    attrs.c_lflag = libc::ICANON | libc::IEXTEN; // ECHO remains disabled.
    attrs.c_cc[libc::VLNEXT] = VLNEXT;
    attrs.c_cc[libc::VKILL] = VKILL;
    assert_eq!(
        unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &attrs) },
        0
    );

    // Do not announce readiness until the kernel reports the requested mode.
    let mut actual: libc::termios = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut actual) },
        0
    );
    assert_eq!(
        actual.c_lflag & (libc::ICANON | libc::IEXTEN | libc::ECHO),
        libc::ICANON | libc::IEXTEN
    );
    assert_eq!(actual.c_cc[libc::VLNEXT], VLNEXT);
    assert_eq!(actual.c_cc[libc::VKILL], VKILL);
}

#[test]
fn child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    configure();
    let mut stdin = io::stdin().lock();
    let mut buf = [0; 64];
    for name in ["quoted", "unquoted"] {
        println!("@ready:{name}");
        let count = stdin.read(&mut buf).unwrap();
        assert_ne!(count, 0);
        println!("@read:{:02x?}", &buf[..count]);
    }
    io::stdout().flush().unwrap();
    std::process::exit(0);
}

async fn output_line(sub: &mut Subscription, pending: &mut Vec<u8>) -> Vec<u8> {
    loop {
        if let Some(end) = pending.iter().position(|&byte| byte == b'\n') {
            return pending.drain(..=end).collect();
        }
        let chunk = sub
            .recv()
            .await
            .expect("PTY child exited before its report");
        pending.extend_from_slice(&chunk.data);
    }
}

async fn exercise(session: Session) {
    let mut sub = session.attach();
    let mut pending = std::mem::take(&mut sub.replay.data);
    loop {
        let line = output_line(&mut sub, &mut pending).await;
        if let Some(start) = line.iter().position(|&byte| byte == b'@') {
            assert_eq!(&line[start..], b"@ready:quoted\n");
            break;
        }
    }

    // Capture both PIDs while the child is blocked on the first canonical read.
    // After its final report, it may already be reaped before replay is drained.
    let child = session.pid();
    let status = fs::read_to_string(format!("/proc/{child}/status")).unwrap();
    let supervisor: u32 = status
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(supervisor > 1);
    assert_ne!(supervisor, std::process::id());
    assert_ne!(supervisor, child);

    // Each control byte is a separate PTY write. VLNEXT quotes the following
    // VKILL, so that byte must reach the child's canonical read unchanged.
    for bytes in [&b"keep"[..], &[VLNEXT], &[VKILL], &b"me\n"[..]] {
        session.write(bytes).await.unwrap();
    }
    assert_eq!(
        output_line(&mut sub, &mut pending).await,
        b"@read:[6b, 65, 65, 70, 15, 6d, 65, 0a]\n"
    );
    assert_eq!(
        output_line(&mut sub, &mut pending).await,
        b"@ready:unquoted\n"
    );

    // The unquoted VKILL removes the pending prefix before the next line.
    for bytes in [&b"discard"[..], &[VKILL], &b"next\n"[..]] {
        session.write(bytes).await.unwrap();
    }
    assert_eq!(
        output_line(&mut sub, &mut pending).await,
        b"@read:[6e, 65, 78, 74, 0a]\n"
    );
    assert!(pending.is_empty(), "unexpected child output: {pending:?}");

    let exit = session.wait().await;
    assert!(exit.success(), "{exit:?}");
    for pid in [child, supervisor] {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "unreaped PTY process {pid}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn literal_next_quotes_kill_and_unquoted_kill_clears_the_line() {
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

    // Keep an owner outside the interaction task so failures still close the PTY.
    let result = tokio::spawn(timeout(LIMIT, exercise(session.clone()))).await;
    let exit = timeout(LIMIT, session.close())
        .await
        .expect("PTY cleanup timed out");
    if !matches!(result, Ok(Ok(()))) {
        eprintln!(
            "PTY transcript: {:?}",
            String::from_utf8_lossy(&session.replay().data)
        );
    }
    result
        .expect("literal-next interaction task failed")
        .expect("literal-next interaction timed out");
    assert!(exit.success(), "{exit:?}");
}

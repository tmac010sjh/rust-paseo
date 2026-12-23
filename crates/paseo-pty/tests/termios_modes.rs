//! Check Linux line editing, input delivery and kernel echo on the same PTY.
#![cfg(target_os = "linux")]

#[path = "termios_modes/fixture.rs"]
mod fixture;

use std::{fs, path::Path, time::Duration};

use paseo_pty::{Session, SessionOptions, Subscription};
use tempfile::TempDir;
use tokio::{sync::broadcast::error::RecvError, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);

struct Terminal {
    session: Session,
    sub: Subscription,
    bytes: Vec<u8>,
    checked: usize,
}

impl Terminal {
    async fn receive(&mut self) {
        let chunk = self.sub.recv().await.expect("premature end of PTY output");
        assert_eq!(chunk.offset, self.bytes.len() as u64);
        self.bytes.extend_from_slice(&chunk.data);
    }

    // Keep any suffix in the same chunk for the next assertion. Never search
    // past unexpected echo, including when echo should be completely disabled.
    async fn expect(&mut self, expected: &[u8]) {
        let end = self.checked + expected.len();
        loop {
            let available = &self.bytes[self.checked..end.min(self.bytes.len())];
            assert_eq!(available, &expected[..available.len()]);
            if self.bytes.len() >= end {
                self.checked = end;
                return;
            }
            self.receive().await;
        }
    }

    async fn line(&mut self, erase: u8, terminator: u8, echo: bool) {
        // Split both the retained and the erased UTF-8 character across writes.
        for byte in "a中é".as_bytes() {
            self.session.write(&[*byte]).await.unwrap();
        }
        self.session.write(&[erase]).await.unwrap();
        if echo {
            // IUTF8 + ECHOE: one visual erase, before the line is submitted.
            self.expect("a中é\x08 \x08".as_bytes()).await;
        }
        self.session.write(&[terminator]).await.unwrap();
        if echo {
            self.expect(b"\r\n").await;
        }
        // ICRNL maps CR to LF on input; ONLCR only affects output.
        self.expect(b"@read:[61, e4, b8, ad, 0a]\r\n").await;
    }

    async fn raw(&mut self, echo: bool) {
        // Each byte must be readable before sending the next, including an
        // incomplete UTF-8 lead byte, both erase keys and an untranslated CR.
        for &byte in "a中é\x7f\x08\r\n".as_bytes() {
            self.session.write(&[byte]).await.unwrap();
            if echo {
                self.expect(&[byte]).await;
            }
            self.expect(format!("@read:[{byte:02x}]\n").as_bytes())
                .await;
        }
    }
}

async fn exercise(session: Session) {
    let mut sub = session.attach();
    let bytes = std::mem::take(&mut sub.replay.data);
    let mut tty = Terminal {
        session,
        sub,
        bytes,
        checked: 0,
    };
    // Discard only the variable libtest banner preceding the first ready tag.
    while !tty.bytes.contains(&b'@') {
        tty.receive().await;
    }
    tty.checked = tty.bytes.iter().position(|&b| b == b'@').unwrap();
    tty.expect(b"@ready:canonical\r\n").await;
    let child = tty.session.pid();
    let status = fs::read_to_string(format!("/proc/{child}/status")).unwrap();
    let supervisor: u32 = status
        .lines()
        .find_map(|s| s.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    tty.line(0x7f, b'\r', true).await;
    tty.expect(b"@ready:quiet\r\n").await;
    tty.line(0x7f, b'\n', false).await;
    tty.expect(b"@ready:raw\n").await;
    tty.raw(false).await;
    tty.expect(b"@ready:literal\n").await;
    tty.raw(true).await;
    tty.expect(b"@ready:restored\r\n").await;
    tty.line(0x08, b'\n', true).await;

    let exit = tty.session.wait().await;
    assert!(exit.success(), "{exit:?}");
    assert_eq!(tty.checked, tty.bytes.len());
    assert_eq!(tty.sub.recv().await.unwrap_err(), RecvError::Closed);
    assert_eq!(tty.session.replay().data, tty.bytes);
    for pid in [child, supervisor] {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "unreaped PID {pid}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn line_discipline_and_echo_follow_the_slave() {
    let home = TempDir::new().unwrap();
    let mut options = SessionOptions::new(home.path());
    options.command = std::env::current_exe().unwrap();
    options.args = [
        "--exact",
        "fixture::child",
        "--nocapture",
        "--test-threads=1",
    ]
    .map(Into::into)
    .into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert("PASEO_TERMIOS_CHILD".into(), "1".into());
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup")
        .unwrap();

    // Keep ownership outside the interaction task for cleanup on panic or timeout.
    let result = tokio::spawn(timeout(LIMIT, exercise(session.clone()))).await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    if !matches!(result, Ok(Ok(()))) {
        eprintln!(
            "PTY transcript: {:?}",
            String::from_utf8_lossy(&session.replay().data)
        );
    }
    result
        .expect("termios interaction failed")
        .expect("termios interaction timed out");
    assert!(exit.success(), "{exit:?}");
}

//! Run in the policy harness's isolated process so the FD inventory is private.
use super::{deny, descriptors};
use crate::{Session, SessionOptions, Subscription, TerminalSize};
use std::{fs, path::Path, time::Duration};

async fn expect_bytes(stream: &mut Subscription, actual: &mut Vec<u8>, expected: &[u8]) {
    while actual.len() < expected.len() {
        actual.extend_from_slice(&stream.recv().await.unwrap().data);
    }
    assert_eq!(actual.as_slice(), expected);
}

pub(super) fn denied_resize_keeps_the_terminal_usable(mut options: SessionOptions) {
    options.inherit_env = false;
    options.env.insert("PATH".into(), "/usr/bin:/bin".into());
    options.size = TerminalSize { rows: 29, cols: 87 };
    options.args = vec![
        "-ec".into(),
        r#"
        stty icanon -echo -opost eof '^D'
        printf 'ready\n'
        read first; stty size
        read second; stty size
        cat
        printf '|eof\n'
        exit 19
    "#
        .into(),
    ];
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(15), async {
            let before = descriptors();
            let session = Session::spawn(options).await.unwrap();
            let mut stream = session.attach();
            let mut output = stream.replay.data.clone();
            expect_bytes(&mut stream, &mut output, b"ready\n").await;
            let status = fs::read_to_string(format!("/proc/{}/status", session.pid())).unwrap();
            let supervisor: u32 = status
                .lines()
                .find_map(|s| s.strip_prefix("PPid:"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            assert!(supervisor > 1 && supervisor != std::process::id());
            let size = TerminalSize {
                rows: 41,
                cols: 103,
            };
            let error = std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        deny(libc::SYS_ioctl, Some(libc::TIOCSWINSZ));
                        session.resize(size).unwrap_err()
                    })
                    .join()
                    .unwrap()
            });
            assert_eq!(error.raw_os_error(), Some(libc::EPERM));
            session.write(b"check\n").await.unwrap();
            expect_bytes(&mut stream, &mut output, b"ready\n29 87\n").await;
            session.resize(size).unwrap();
            session.write(b"check\n").await.unwrap();
            expect_bytes(&mut stream, &mut output, b"ready\n29 87\n41 103\n").await;
            // In canonical mode VEOF after pending data completes one read.
            // It takes a second VEOF on an empty line to end cat.
            session.write(b"partial\x04").await.unwrap();
            expect_bytes(&mut stream, &mut output, b"ready\n29 87\n41 103\npartial").await;
            assert_eq!(session.exit_status(), None);
            session.write(b"\x04").await.unwrap();
            let exit = session.wait().await;
            assert_eq!((exit.code, exit.signal, exit.error), (Some(19), None, None));
            expect_bytes(
                &mut stream,
                &mut output,
                b"ready\n29 87\n41 103\npartial|eof\n",
            )
            .await;
            assert_eq!(
                stream.recv().await.unwrap_err(),
                tokio::sync::broadcast::error::RecvError::Closed
            );
            assert_eq!(session.replay().data, output);
            for pid in [session.pid(), supervisor] {
                assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
            }
            assert_eq!(descriptors(), before);
        })
        .await
        .expect("resize recovery or EOF stalled");
    });
}

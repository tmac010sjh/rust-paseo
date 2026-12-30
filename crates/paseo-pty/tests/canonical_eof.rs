#![cfg(target_os = "linux")]

use paseo_pty::{Session, SessionOptions, TerminalSize};
use std::{fs, io::ErrorKind, path::Path, time::Duration};
use tokio::{sync::broadcast::error::RecvError, time::timeout};

#[path = "support/descriptors.rs"]
mod inventory;
use inventory::descriptors;

// Keep this test in its own process: /proc/self/fd includes all test threads.
#[tokio::test]
async fn canonical_eof_drains_resized_terminal_and_releases_resources() {
    timeout(Duration::from_secs(15), async {
        let home = tempfile::tempdir().unwrap();
        let mut options = SessionOptions::new(home.path());
        options.inherit_env = false;
        options
            .env
            .insert("HOME".into(), home.path().as_os_str().into());
        options.env.insert("PATH".into(), "/bin:/usr/bin".into());
        let script = r#"
            set -e
            stty icanon -echo -opost eof '^D'
            printf 'ready\n'
            cat
            stty size
            printf 'EOF\n'
            exit 23
        "#;
        options.args = vec!["-c".into(), script.into()];
        let before = descriptors();
        let session = Session::spawn(options).await.unwrap();
        let mut stream = session.attach();
        let mut bytes = stream.replay.data.clone();
        while bytes.len() < b"ready\n".len() {
            bytes.extend_from_slice(&stream.recv().await.unwrap().data);
        }
        assert_eq!(bytes, b"ready\n");
        assert!(descriptors().len() > before.len());
        let status = fs::read_to_string(format!("/proc/{}/status", session.pid())).unwrap();
        let supervisor: u32 = status
            .lines()
            .find_map(|s| s.strip_prefix("PPid:"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();

        let size = TerminalSize {
            rows: 37,
            cols: 113,
        };
        session.resize(size).unwrap();
        let invalid = session.resize(TerminalSize { cols: 0, ..size });
        assert_eq!(invalid.unwrap_err().kind(), ErrorKind::InvalidInput);
        session.write(b"line\n\x04").await.unwrap();
        let exit = session.wait().await;
        assert_eq!(exit.code, Some(23));
        assert_eq!(exit.signal, None);
        assert_eq!(exit.error, None);
        loop {
            match stream.recv().await {
                Ok(chunk) => bytes.extend_from_slice(&chunk.data),
                Err(RecvError::Closed) => break,
                Err(error) => panic!("lost PTY output: {error}"),
            }
        }
        assert_eq!(bytes, b"ready\nline\n37 113\nEOF\n");
        assert_eq!(session.replay().data, bytes);
        assert_eq!(
            session.resize(size).unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        assert_eq!(
            session.write(b"late").await.unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        for pid in [session.pid(), supervisor] {
            assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
        }
        assert_eq!(descriptors(), before);
    })
    .await
    .expect("terminal stalled during canonical EOF or reaping");
}

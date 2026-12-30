#![cfg(target_os = "linux")]
//! This test owns the entire process's descriptor inventory.
use paseo_pty::{Session, SessionOptions, TerminalSize};
use std::{fs, io::ErrorKind, path::PathBuf, time::Duration};
use tokio::{sync::broadcast::error::RecvError, time::timeout};

#[path = "support/descriptors.rs"]
mod inventory;
use inventory::descriptors;

async fn stopped_parent(pid: u32) -> u32 {
    loop {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        if status.lines().any(|line| line.starts_with("State:\tT")) {
            return status
                .lines()
                .find_map(|line| line.strip_prefix("PPid:"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn stopped_group_is_reaped_before_either_close_waiter_returns() {
    timeout(Duration::from_secs(10), async {
        let home = tempfile::tempdir().unwrap();
        let mut opts = SessionOptions::new(home.path());
        opts.inherit_env = false;
        opts.env.insert("HOME".into(), home.path().into());
        opts.env.insert("PATH".into(), "/usr/bin:/bin".into());
        opts.shutdown_grace = Duration::from_millis(50);
        opts.args = vec![
            "-ec".into(),
            r#"
            stty -opost -echo
            sleep 60 &
            child=$!
            kill -STOP "$child"
            printf '%s\n' "$child"
            kill -STOP "$$"
            exit 41
        "#
            .into(),
        ];
        let before = descriptors();
        let session = Session::spawn(opts).await.unwrap();
        let mut sub = session.attach();
        let mut bytes = sub.replay.data.clone();
        while !bytes.ends_with(b"\n") {
            bytes.extend_from_slice(&sub.recv().await.unwrap().data);
        }
        let child: u32 = std::str::from_utf8(&bytes).unwrap().trim().parse().unwrap();
        let shell = session.pid();
        assert_eq!(stopped_parent(child).await, shell);
        let supervisor = stopped_parent(shell).await;
        assert!(supervisor > 1 && supervisor != std::process::id());
        assert_eq!(unsafe { libc::getpgid(child as i32) }, shell as i32);
        assert!(descriptors().len() > before.len());
        let size = TerminalSize { rows: 43, cols: 97 };
        session.resize(size).unwrap();
        assert!(session.exit_status().is_none());

        let close = || async {
            let exit = session.close().await;
            for pid in [child, shell, supervisor] {
                assert!(!PathBuf::from(format!("/proc/{pid}")).try_exists().unwrap());
            }
            assert_eq!(descriptors(), before);
            exit
        };
        let (first, second) = tokio::join!(close(), close());
        assert_eq!(first, second);
        assert_eq!(first.code, None);
        assert_eq!(first.signal, Some(libc::SIGKILL));
        assert_eq!(first.error, None);
        assert_eq!(session.wait().await, first);
        assert_eq!(session.replay().data, bytes);
        assert_eq!(sub.recv().await.unwrap_err(), RecvError::Closed);
        assert_eq!(
            session.resize(size).unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
        assert_eq!(
            session.write(b"late").await.unwrap_err().kind(),
            ErrorKind::BrokenPipe
        );
    })
    .await
    .expect("stopped job did not reach its readiness or cleanup barrier");
}

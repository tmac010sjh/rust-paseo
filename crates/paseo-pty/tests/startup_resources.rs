#![cfg(target_os = "linux")]
use paseo_pty::{SessionOptions, TerminalManager};
use std::{fs, io::ErrorKind, os::unix::fs::PermissionsExt, path::Path, time::Duration};

#[path = "support/descriptors.rs"]
mod inventory;

// The only test in this harness owns the process-wide FD inventory.
#[tokio::test]
async fn failed_exec_releases_descriptors_and_reservations_before_retry() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let home = tempfile::tempdir().unwrap();
        let manager = TerminalManager::default();
        let mut options = SessionOptions::new(home.path());
        options.inherit_env = false;
        options.command = "local-helper".into();
        options.env.insert("HOME".into(), home.path().into());
        // An ordinary file in PATH yields ENOTDIR. Search must continue, and
        // encountering it after a denied candidate must not erase EACCES.
        fs::write(home.path().join("not-a-dir"), b"keep").unwrap();
        options
            .env
            .insert("PATH".into(), "missing:not-a-dir::not-a-dir".into());
        let helper = home.path().join("local-helper");
        let fds = inventory::descriptors;
        let initial = fds();
        let error = manager.create("", options.clone()).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert!(manager.remove("missing").is_none());
        for field in ["command", "key", "replay", "cols"] {
            let mut bad = options.clone();
            match field {
                "command" => bad.command.clear(),
                "key" => {
                    bad.env.insert("".into(), "ignored".into());
                }
                "replay" => bad.replay_capacity = 64 * 1024 * 1024 + 1,
                "cols" => bad.size.cols = 0,
                _ => unreachable!(),
            }
            let error = manager.create("retry", bad).await.err().unwrap();
            assert_eq!(error.kind(), ErrorKind::InvalidInput, "{field}");
            assert!(manager.list().is_empty());
            assert_eq!(fds(), initial);
        }
        fs::write(&helper, b"no interpreter").unwrap();
        for (mode, expected) in [(0o600, libc::EACCES), (0o700, libc::ENOEXEC)] {
            fs::set_permissions(&helper, fs::Permissions::from_mode(mode)).unwrap();
            let error = manager
                .create("retry", options.clone())
                .await
                .err()
                .unwrap();
            assert_eq!(error.raw_os_error(), Some(expected));
            assert!(manager.remove("retry").is_none());
            assert_eq!(fds(), initial);
        }
        fs::write(&helper, b"#!/bin/sh\nprintf '%s' \"$HOME:$TERM\"\nexit 9\n").unwrap();
        let session = manager.create("retry", options).await.unwrap();
        let exit = session.wait().await;
        assert_eq!(exit.code, Some(9));
        assert!(!exit.success());
        assert_eq!((exit.signal, exit.error), (None, None));
        assert_eq!(
            session.replay().data,
            format!("{}:xterm-256color", home.path().display()).as_bytes()
        );
        assert!(
            !Path::new(&format!("/proc/{}", session.pid()))
                .try_exists()
                .unwrap()
        );
        assert_eq!(manager.remove("retry").unwrap().pid(), session.pid());
        manager.shutdown().await;
        assert_eq!(fs::read(home.path().join("not-a-dir")).unwrap(), b"keep");
        assert_eq!(fds(), initial);
    })
    .await
    .expect("PTY startup or reaping stalled");
}

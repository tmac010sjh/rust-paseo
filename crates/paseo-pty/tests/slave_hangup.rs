#![cfg(target_os = "linux")]
//! The terminal can hang up while the session leader still owns a live process.
use paseo_pty::{Session, SessionOptions, TerminalSize};
use std::{fs, path::Path, time::Duration};
use tokio::{
    sync::broadcast::error::RecvError,
    time::{sleep, timeout},
};

#[path = "support/descriptors.rs"]
mod inventory;
use inventory::descriptors;

#[tokio::test]
async fn slave_hangup_drains_output_but_does_not_publish_a_premature_exit() {
    timeout(Duration::from_secs(12), async {
        let home = tempfile::tempdir().unwrap();
        let mut opts = SessionOptions::new(home.path());
        opts.inherit_env = false;
        opts.env.insert("HOME".into(), home.path().into());
        opts.env.insert("PATH".into(), "/bin:/usr/bin".into());
        opts.args = vec![
            "-ec".into(),
            r#"
            stty -echo -opost icanon
            printf 'ready\n'
            read line
            test "$line" = resize
            stty size
            printf 'last byte!'
            exec </dev/null >/dev/null 2>&1
            kill -STOP "$$"
            exit 27
        "#
            .into(),
        ];
        let before = descriptors();
        let session = Session::spawn(opts).await.unwrap();
        let mut stream = session.attach();
        let mut bytes = stream.replay.data.clone();
        while bytes.len() < b"ready\n".len() {
            bytes.extend_from_slice(&stream.recv().await.unwrap().data);
        }
        assert_eq!(bytes, b"ready\n");
        session
            .resize(TerminalSize {
                rows: 35,
                cols: 101,
            })
            .unwrap();
        session.write(b"resize\n").await.unwrap();
        let expected = b"ready\n35 101\nlast byte!";
        while bytes.len() < expected.len() {
            bytes.extend_from_slice(&stream.recv().await.unwrap().data);
        }
        assert_eq!(bytes, expected);
        let pid = session.pid();
        let shell = Path::new("/proc").join(pid.to_string());
        let supervisor: u32 = loop {
            let status = fs::read_to_string(shell.join("status")).unwrap();
            if status.lines().any(|l| l.starts_with("State:\tT")) {
                break status
                    .lines()
                    .find_map(|l| l.strip_prefix("PPid:"))
                    .unwrap()
                    .trim()
                    .parse()
                    .unwrap();
            }
            sleep(Duration::from_millis(2)).await;
        };
        assert!(supervisor > 1 && supervisor != std::process::id());
        for fd in 0..3 {
            assert_eq!(
                fs::read_link(shell.join(format!("fd/{fd}"))).unwrap(),
                Path::new("/dev/null")
            );
        }
        // The sole test owns this process's PTY inventory. The master is still
        // held by the session's write task while the shell is stopped.
        let masters: Vec<_> = descriptors()
            .into_iter()
            .filter_map(|(fd, path)| {
                (path.ends_with("ptmx") && !before.contains_key(&fd)).then_some(fd)
            })
            .collect();
        assert_eq!(masters.len(), 1);
        let mut poll = libc::pollfd {
            fd: masters[0],
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: poll borrows a single live pollfd and does not consume data.
        assert_eq!(unsafe { libc::poll(&mut poll, 1, 0) }, 1);
        assert_ne!(poll.revents & libc::POLLHUP, 0);
        assert_eq!(session.replay().data, expected);
        assert!(session.exit_status().is_none());
        assert!(!session.is_closing());
        // SAFETY: the stopped session leader is our own unreaped child.
        assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGCONT) }, 0);
        let exit = session.wait().await;
        assert_eq!(exit.code, Some(27));
        assert_eq!((exit.signal, exit.error), (None, None));
        assert_eq!(stream.recv().await.unwrap_err(), RecvError::Closed);
        assert_eq!(session.replay().data, expected);
        assert!(!shell.try_exists().unwrap());
        assert!(
            !Path::new(&format!("/proc/{supervisor}"))
                .try_exists()
                .unwrap()
        );
        assert_eq!(descriptors(), before);
    })
    .await
    .expect("slave hangup or reaping stalled");
}

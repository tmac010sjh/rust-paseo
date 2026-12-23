//! Drive the real persistent actor one poll at a time at the exit boundary.
use super::*;
use std::{fs::OpenOptions, future::poll_fn, io::Write, task::Poll, time::Duration};

async fn exit_wait(seed: u8, exit_first: bool) {
    let order = if exit_first { "exit>wait" } else { "wait>exit" };
    eprintln!("seed={seed} order={order}>reap>send>drain");
    timeout(Duration::from_secs(8), async {
        let home = tempfile::tempdir().unwrap();
        let config = SessionConfig::new(home.path(), home.path(), "");
        let limits = ProviderLimits::default();
        let mut process = PiProcess::spawn(
            &PiLaunch {
                executable: "/bin/sh".into(),
                args: vec![
                    "-c".into(),
                    "echo '{}'; read -r release || exit 1; exit 23".into(),
                ],
                cwd: home.path().into(),
                env: [("HOME".into(), home.path().to_string_lossy().into_owned())].into(),
                supervisor: None,
            },
            &limits,
        )
        .unwrap();
        assert_eq!(process.next().await.unwrap(), Some(json!({})));
        let pid = process.pid().unwrap();
        let proc = PathBuf::from(format!("/proc/{pid}"));
        let writer = |fd| {
            OpenOptions::new()
                .write(true)
                .open(proc.join(format!("fd/{fd}")))
                .unwrap()
        };
        // Hold a duplicate writer as if a descendant inherited stdout. Do not
        // let the actor observe EOF before it polls the competing command.
        let held = writer(1);
        let mut gate = writer(0);
        let (commands, rx) = mpsc::channel(1);
        let (_stop, stopped) = watch::channel(false);
        let mut actor = std::pin::pin!(run(
            process,
            config,
            home.path().into(),
            limits,
            rx,
            stopped,
            (
                watch::channel(RuntimeInfo::default()).0,
                watch::channel(None).0
            )
        ));
        if !exit_first {
            // The only available frame has been consumed, so wait must pend.
            poll_fn(|cx| {
                assert!(actor.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        writeln!(gate, "exit").unwrap();
        drop(gate);
        if exit_first {
            // Prove waitability without stealing Tokio's status.
            loop {
                // SAFETY: pid is the still-owned child, info is initialized by waitid.
                unsafe {
                    let mut info = std::mem::zeroed();
                    assert_eq!(
                        libc::waitid(
                            libc::P_PID,
                            pid,
                            &mut info,
                            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT
                        ),
                        0
                    );
                    if info.si_pid() == pid as i32 {
                        assert_eq!(info.si_status(), 23);
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
        }
        poll_fn(|cx| {
            assert!(actor.as_mut().poll(cx).is_pending(), "actor skipped drain");
            if proc.try_exists().unwrap() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        let (reply, result) = oneshot::channel();
        commands
            .try_send(Command::Send {
                message: "late".into(),
                reply,
            })
            .unwrap();
        let report = actor.await.unwrap();
        drop(held);
        assert!(matches!(
            result.await.unwrap(),
            Err(ProviderError::EarlyExit(Some(23)))
        ));
        assert_eq!(report.exit_code, Some(23));
        assert_eq!(report.status, TurnStatus::Failed);
        assert!(commands.is_closed());
        assert!(!proc.try_exists().unwrap());
        eprintln!(
            "reaped exit={} status={:?}",
            report.exit_code.unwrap(),
            report.status
        );
    })
    .await
    .expect("exit/wait did not settle");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_codec_close_is_retryable() {
    use crate::{ProviderKind, ProviderRegistry, SessionSpec};
    use std::{fs, os::unix::fs::PermissionsExt};
    eprintln!("seed=7 order=spawn>close-pending>drop-wait>rejoin>reap");
    timeout(Duration::from_secs(8), async {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("peer");
        fs::write(
            &binary,
            r#"#!/usr/bin/python3 -I
import os, signal
signal.signal(signal.SIGTERM, signal.SIG_IGN)
signal.alarm(15)
with open('pid.tmp', 'w') as f:
    f.write(str(os.getpid()))
os.rename('pid.tmp', 'pid')
signal.pause()
"#,
        )
        .unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let mut spec = SessionSpec::new(ProviderKind::Codex, binary, home.path());
        spec.env
            .insert("HOME".into(), home.path().to_string_lossy().into_owned());
        spec.handshake_timeout = Duration::from_secs(6);
        let mut session = ProviderRegistry::new().spawn(spec).await.unwrap();
        let file = home.path().join("pid");
        while !file.try_exists().unwrap() {
            tokio::task::yield_now().await;
        }
        let pid: u32 = fs::read_to_string(file).unwrap().parse().unwrap();
        let proc = PathBuf::from(format!("/proc/{pid}"));
        tokio::select! {
            biased;
            report = session.close() => panic!("close did not pend: {report:?}"),
            _ = std::future::ready(()) => {}
        }
        let rejoined = session.close().await;
        // Wait for real teardown even on the pre-fix failure path.
        while proc.try_exists().unwrap() {
            tokio::task::yield_now().await;
        }
        let report = rejoined.expect("dropped close lost actor join handle");
        assert_eq!(report.code, Some(128 + libc::SIGKILL));
        assert_eq!(report.pending_count, 0);
        eprintln!(
            "rejoined exit={} pending={}",
            report.code.unwrap(),
            report.pending_count
        );
        assert!(matches!(
            session.close().await,
            Err(crate::CodecError::Closed)
        ));
    })
    .await
    .expect("codec close leaked its child");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exit_before_wait() {
    exit_wait(1, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_before_exit() {
    exit_wait(2, false).await;
}

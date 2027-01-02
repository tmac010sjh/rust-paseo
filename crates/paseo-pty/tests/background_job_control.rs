//! Linux N_TTY job control, with independent control traffic and real slave I/O.
#![cfg(target_os = "linux")]

#[path = "background_job_control/fixture.rs"]
mod fixture;

use std::{
    fs,
    os::{
        fd::AsRawFd,
        unix::fs::{FileTypeExt, PermissionsExt},
    },
    path::Path,
    time::Duration,
};

use fixture::{Case, DONE, LINE, OUTPUT, READY, STOPPED};
use paseo_pty::{Session, SessionExit, SessionOptions, Subscription};
use tokio::{net::UnixDatagram, sync::broadcast::error::RecvError, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);

fn parent(pid: u32) -> u32 {
    fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

fn assert_reaped(pids: [u32; 3]) {
    for pid in pids {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "unreaped PID {pid}"
        );
    }
}

async fn event(session: &Session, control: &UnixDatagram) -> u32 {
    let mut buf = [0; 5];
    tokio::select! {
        result = control.recv(&mut buf) => assert_eq!(result.unwrap(), 4),
        exit = session.wait() => panic!("controller exited before handshake: {exit:?}"),
    }
    u32::from_ne_bytes(buf[..4].try_into().unwrap())
}

async fn receive(sub: &mut Subscription, bytes: &mut Vec<u8>) {
    let chunk = sub.recv().await.expect("missing PTY output");
    assert_eq!(chunk.offset, bytes.len() as u64);
    bytes.extend_from_slice(&chunk.data);
}

async fn exercise(session: Session, control: UnixDatagram, case: Case) -> SessionExit {
    let job = event(&session, &control).await;
    assert_eq!(parent(job), session.pid());
    let supervisor = parent(session.pid());
    assert_eq!(parent(supervisor), std::process::id());
    let pids = [job, session.pid(), supervisor];
    let driver = control.local_addr().unwrap();
    let path = driver.as_pathname().unwrap();
    let stderr = fs::metadata(path.with_file_name(fixture::JOB_STDERR)).unwrap();
    assert_eq!(stderr.permissions().mode() & 0o777, 0o600);
    control
        .connect(path.with_file_name(fixture::CONTROLLER))
        .unwrap();

    // The libtest banner may cross the replay/live boundary. Only the
    // controller can write READY, and the job is still behind its start gate.
    let mut sub = session.attach();
    let mut bytes = std::mem::take(&mut sub.replay.data);
    assert_eq!(sub.replay.start_offset, 0);
    assert_eq!(sub.replay.end_offset, bytes.len() as u64);
    while !bytes.ends_with(READY) {
        receive(&mut sub, &mut bytes).await;
    }
    let start = bytes.len();
    if case.reads() {
        session.write(LINE).await.unwrap();
    }
    control.send(b"go").await.unwrap();

    let mut expected = Vec::new();
    if let Some(signal) = case.stop_signal() {
        assert_eq!(event(&session, &control).await, signal as u32);
        // A control datagram can overtake PTY output. Require the in-band
        // fence written *after* waitpid before checking for premature bytes.
        expected.extend_from_slice(STOPPED);
        while bytes.len() < start + expected.len() {
            receive(&mut sub, &mut bytes).await;
        }
        assert_eq!(&bytes[start..], expected);
        assert_eq!(session.replay_from(start as u64).unwrap().data, expected);
        assert_eq!(session.exit_status(), None);
    }

    let exit = if case == Case::CloseStopped {
        let close = || async {
            let exit = session.close().await;
            assert_reaped(pids);
            exit
        };
        let (exit, other, waited) = tokio::join!(close(), close(), session.wait());
        assert_eq!(exit, other);
        assert_eq!(exit, waited);
        assert_eq!((exit.code, exit.signal), (None, Some(libc::SIGTERM)));
        exit
    } else {
        if case.stop_signal().is_some() {
            if case == Case::LostDriver {
                // Unlink before granting the handoff. Our connected fd can
                // still send, but the controller's reply by path must fail.
                fs::remove_file(path).unwrap();
            }
            control.send(b"handoff").await.unwrap();
            if case != Case::LostDriver {
                assert_eq!(event(&session, &control).await, job);
                control.send(b"resume").await.unwrap();
            }
        }
        let code = if case == Case::LostDriver {
            fixture::HANDOFF_FAILED
        } else {
            expected.extend_from_slice(if case.reads() { LINE } else { OUTPUT });
            0
        };
        expected.extend_from_slice(DONE);
        let exit = session.wait().await;
        assert_reaped(pids);
        assert_eq!((exit.code, exit.signal), (Some(code), None));
        exit
    };
    assert_eq!(exit.error, None);
    while bytes.len() < start + expected.len() {
        receive(&mut sub, &mut bytes).await;
    }
    assert_eq!(sub.recv().await, Err(RecvError::Closed));
    assert_eq!(&bytes[start..], expected);
    assert_eq!(session.replay().data, bytes);
    let tail = session.replay_from(start as u64).unwrap();
    assert_eq!(tail.start_offset, start as u64);
    assert_eq!(tail.end_offset, bytes.len() as u64);
    assert_eq!(tail.data, expected);
    assert_eq!(session.wait().await, exit);
    exit
}

async fn run(name: &str, case: Case) {
    // An inherited role variable alone must never arm an alarm or touch the
    // terminal in the parent test runner.
    if std::env::args_os().skip(1).eq(fixture::args(name))
        && fs::symlink_metadata(fixture::DRIVER).is_ok_and(|m| m.file_type().is_socket())
    {
        match std::env::var(fixture::ROLE).as_deref() {
            Ok(fixture::CONTROLLER) => fixture::controller(name, case),
            Ok(fixture::JOB) => fixture::job(case),
            _ => {}
        }
    }

    // Exercise a path longer than Linux sockaddr_un.sun_path in the case
    // that also unlinks the driver's socket during handoff.
    let long_prefix = "paseo-pty-".repeat(11);
    let mut builder = tempfile::Builder::new();
    if case == Case::LostDriver {
        builder.prefix(&long_prefix);
    }
    let home = builder
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    assert_eq!(
        home.path().metadata().unwrap().permissions().mode() & 0o777,
        0o700
    );
    // Keep the directory open through cleanup. This short alias works even
    // with a long TMPDIR, without changing cwd in the concurrent test runner.
    let directory = fs::File::open(home.path()).unwrap();
    let alias = format!("/proc/self/fd/{}", directory.as_raw_fd());
    let control = UnixDatagram::bind(Path::new(&alias).join(fixture::DRIVER)).unwrap();
    let mut options = SessionOptions::new(home.path());
    options.command = std::env::current_exe().unwrap();
    options.args = fixture::args(name).map(Into::into).into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options
        .env
        .insert(fixture::ROLE.into(), fixture::CONTROLLER.into());
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup timed out")
        .unwrap();

    // Keep the handle outside the assertions. Even a panic or a deadlocked
    // fixture goes through the session's private subreaper before we unwind.
    let result = tokio::spawn(timeout(LIMIT, exercise(session.clone(), control, case))).await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    if !matches!(result, Ok(Ok(_))) {
        let stderr = fs::read_to_string(home.path().join(fixture::JOB_STDERR)).unwrap_or_default();
        let output = session.replay();
        eprintln!(
            "exit {exit:?}, PTY {}, job {stderr}",
            String::from_utf8_lossy(&output.data)
        );
    }
    let waited = result
        .expect("job control failed")
        .expect("job control timed out");
    assert_eq!(exit, waited);
    assert_eq!(session.exit_status(), Some(waited));
}

macro_rules! case {
    ($name:ident, $case:expr) => {
        #[tokio::test]
        async fn $name() {
            run(stringify!($name), $case).await;
        }
    };
}

case!(
    background_read_stops_with_sigttin_then_reads_original_line,
    Case::Read
);
case!(
    tostop_write_stops_with_sigttou_then_writes_once,
    Case::WriteStop
);
case!(background_write_without_tostop_does_not_stop, Case::Write);
case!(
    close_reaps_sigttin_stopped_background_job,
    Case::CloseStopped
);
case!(
    failed_handoff_reclaims_foreground_and_reaps_stopped_writer,
    Case::LostDriver
);

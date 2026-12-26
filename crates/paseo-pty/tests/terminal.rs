//! Real Linux PTYs, isolated temporary cwd/HOME, no daemon or network listeners.
#![cfg(target_os = "linux")]

use std::{
    ffi::OsString,
    future::Future,
    io::{Read, Write},
    time::Duration,
};

use paseo_pty::{Session, SessionOptions, Subscription, TerminalManager, TerminalSize};
use tempfile::TempDir;
use tokio::{
    sync::broadcast::error::{RecvError, TryRecvError},
    time::timeout,
};

async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(15), future)
        .await
        .expect("PTY test timed out")
}

fn options(home: &TempDir, script: &str) -> SessionOptions {
    let mut options = SessionOptions::new(home.path());
    options.args = vec!["-c".into(), script.into()];
    options.inherit_env = false;
    options
        .env
        .insert("HOME".into(), home.path().as_os_str().into());
    options.env.insert("PATH".into(), "/bin:/usr/bin".into());
    options
}

async fn spawn(home: &TempDir, script: &str) -> Session {
    within(Session::spawn(options(home, script))).await.unwrap()
}

async fn until(subscription: &mut Subscription, marker: &[u8]) -> Vec<u8> {
    within(async {
        let mut output = subscription.replay.data.clone();
        while !output.windows(marker.len()).any(|part| part == marker) {
            output.extend_from_slice(
                &subscription
                    .recv()
                    .await
                    .expect("output ended before marker")
                    .data,
            );
        }
        output
    })
    .await
}

async fn gone(pid: u32) {
    within(async {
        while std::path::Path::new(&format!("/proc/{pid}")).exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

fn supervisor_pid(session: &Session) -> u32 {
    let status = std::fs::read_to_string(format!("/proc/{}/status", session.pid())).unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn echo_cwd_environment_and_natural_exit_drain() {
    let home = TempDir::new().unwrap();
    let mut config = options(
        &home,
        "printf '%s|%s|%s|' \"$PWD\" \"$HOME\" \"$PTY_TEST\"; printf '\\377\\000'; printf '\\n'; exit 7",
    );
    config.env.insert("PTY_TEST".into(), "hello=world".into());
    let session = within(Session::spawn(config)).await.unwrap();
    let exit = within(session.wait()).await;
    assert_eq!(exit.code, Some(7));
    assert_eq!(exit.signal, None);
    assert_eq!(exit.error, None);
    let replay = session.replay();
    let prefix = format!(
        "{}|{}|hello=world|",
        home.path().display(),
        home.path().display()
    );
    assert_eq!(
        replay.data,
        [prefix.as_bytes(), &[255, 0, b'\r', b'\n']].concat()
    );
    assert_eq!(replay.end_offset as usize, replay.data.len());
    let mut after_exit = session.attach();
    assert_eq!(after_exit.replay, replay);
    assert_eq!(after_exit.recv().await.unwrap_err(), RecvError::Closed);
    assert_eq!(session.close().await, exit);
    gone(session.pid()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_size_input_and_sigwinch_resize() {
    let home = TempDir::new().unwrap();
    let mut config = options(
        &home,
        "stty -echo; trap 'printf WINCH:; stty size' WINCH; printf INITIAL:; stty size; printf READY; while :; do if IFS= read -r line; then printf 'GOT:%s\\n' \"$line\"; fi; done",
    );
    config.size = TerminalSize { rows: 31, cols: 97 };
    let session = within(Session::spawn(config)).await.unwrap();
    let mut sub = session.attach();
    let initial = until(&mut sub, b"READY").await;
    assert!(String::from_utf8_lossy(&initial).contains("INITIAL:31 97"));
    session
        .resize(TerminalSize {
            rows: 49,
            cols: 132,
        })
        .unwrap();
    within(session.write(b"hello terminal\n")).await.unwrap();
    let result = until(&mut sub, b"GOT:hello terminal\r\n").await;
    // SIGWINCH can interrupt read, so the trap is checked independently.
    let mut all = initial;
    all.extend_from_slice(&result);
    if !all
        .windows(b"WINCH:49 132".len())
        .any(|part| part == b"WINCH:49 132")
    {
        all.extend_from_slice(&until(&mut sub, b"WINCH:49 132").await);
    }
    assert!(String::from_utf8_lossy(&all).contains("WINCH:49 132"));
    let parent = supervisor_pid(&session);
    let exit = within(session.close()).await;
    assert!(exit.error.is_none(), "{exit:?}");
    gone(session.pid()).await;
    gone(parent).await;
    assert_eq!(
        session.write(b"late").await.unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        session.resize(TerminalSize::default()).unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribers_detach_independently_and_replay_has_no_seam() {
    let home = TempDir::new().unwrap();
    let session = spawn(
        &home,
        "stty -echo; printf READY; while IFS= read -r line; do printf '<%s>' \"$line\"; done",
    )
    .await;
    let mut one = session.attach();
    until(&mut one, b"READY").await;
    let mut two = session.attach();
    let seam = two.replay.end_offset;
    within(session.write(b"first\n")).await.unwrap();
    let chunk = within(two.recv()).await.unwrap();
    assert_eq!(chunk.offset, seam);
    assert_eq!(&*chunk.data, b"<first>");
    until(&mut one, b"<first>").await;
    drop(one);
    let mut three = session.attach();
    assert!(three.replay.data.ends_with(b"<first>"));
    let start = three.replay.end_offset;
    within(session.write(b"second\n")).await.unwrap();
    let chunk = within(three.recv()).await.unwrap();
    assert_eq!(chunk.offset, start);
    assert_eq!(&*chunk.data, b"<second>");
    until(&mut two, b"<second>").await;
    within(session.close()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graceful_term_and_simultaneous_close_waiters() {
    let home = TempDir::new().unwrap();
    let session = spawn(&home, "stty -echo; trap 'printf CLEAN_EXIT; exit 23' TERM; printf READY; while IFS= read -r line; do :; done").await;
    until(&mut session.attach(), b"READY").await;
    let parent = supervisor_pid(&session);
    let (first, second, third) =
        within(async { tokio::join!(session.close(), session.close(), session.wait()) }).await;
    assert_eq!(first, second);
    assert_eq!(first, third);
    assert_eq!(first.code, Some(23), "{first:?}");
    assert_eq!(first.error, None);
    assert!(session.replay().data.ends_with(b"CLEAN_EXIT"));
    gone(session.pid()).await;
    gone(parent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kill_escalates_and_reaps_background_process_group() {
    let home = TempDir::new().unwrap();
    let mut config = options(
        &home,
        "stty -echo; trap '' TERM HUP; sleep 600 & printf 'BACKGROUND:%s:READY' \"$!\"; while IFS= read -r line; do :; done",
    );
    config.shutdown_grace = Duration::from_millis(60);
    let session = within(Session::spawn(config)).await.unwrap();
    let data = until(&mut session.attach(), b":READY").await;
    let text = String::from_utf8(data).unwrap();
    let background: u32 = text
        .strip_prefix("BACKGROUND:")
        .unwrap()
        .split(':')
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let parent = supervisor_pid(&session);
    let exit = within(session.close()).await;
    assert_eq!(exit.signal, Some(libc::SIGKILL), "{exit:?}");
    assert_eq!(exit.error, None);
    gone(session.pid()).await;
    gone(background).await;
    gone(parent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_last_session_handle_cleans_up_but_dropping_clone_does_not() {
    let home = TempDir::new().unwrap();
    let session = spawn(
        &home,
        "stty -echo; printf READY; while IFS= read -r line; do printf '<%s>' \"$line\"; done",
    )
    .await;
    let clone = session.clone();
    drop(session);
    let mut sub = clone.attach();
    until(&mut sub, b"READY").await;
    within(clone.write(b"still alive\n")).await.unwrap();
    until(&mut sub, b"<still alive>").await;
    let pid = clone.pid();
    let parent = supervisor_pid(&clone);
    drop(clone);
    gone(pid).await;
    gone(parent).await;
    // A remaining subscription sees EOF and cannot retain the child process.
    within(async {
        loop {
            if sub.recv().await == Err(RecvError::Closed) {
                break;
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_options_and_spawn_errors_are_reported() {
    let home = TempDir::new().unwrap();
    for change in [0, 1, 2, 3, 4, 5, 6] {
        let mut config = options(&home, "exit 0");
        match change {
            0 => config.size.rows = 0,
            1 => config.broadcast_capacity = 0,
            2 => config.input_queue_capacity = 0,
            3 => config.max_input_bytes = 0,
            4 => config
                .env
                .insert("bad=key".into(), "x".into())
                .map(|_| ())
                .unwrap_or(()),
            5 => config.args.push(OsString::from("bad\0arg")),
            _ => config.shutdown_grace = Duration::from_secs(31),
        }
        let error = within(Session::spawn(config))
            .await
            .err()
            .expect("invalid options accepted");
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    }
    let mut missing = options(&home, "");
    missing.command = home.path().join("does-not-exist");
    assert_eq!(
        within(Session::spawn(missing)).await.err().unwrap().kind(),
        std::io::ErrorKind::NotFound
    );
    let mut missing_cwd = options(&home, "exit 0");
    missing_cwd.cwd = home.path().join("does-not-exist");
    assert_eq!(
        within(Session::spawn(missing_cwd))
            .await
            .err()
            .unwrap()
            .kind(),
        std::io::ErrorKind::NotFound
    );
    // A failed start does not poison a later start.
    let session = spawn(&home, "exit 0").await;
    assert!(within(session.wait()).await.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_deduplicates_ids_releases_failures_and_shutdown_waits() {
    let home = TempDir::new().unwrap();
    let manager = TerminalManager::new();
    let (a, b) = within(async {
        tokio::join!(
            manager.create("same", options(&home, "read line")),
            manager.create("same", options(&home, "read line")),
        )
    })
    .await;
    let session = match (a, b) {
        (Ok(session), Err(error)) | (Err(error), Ok(session)) => {
            assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
            session
        }
        _ => panic!("duplicate ID must spawn exactly one session"),
    };
    assert_eq!(manager.get("same").unwrap().pid(), session.pid());
    let parent = supervisor_pid(&session);
    let mut failed = options(&home, "");
    failed.command = home.path().join("missing");
    assert!(within(manager.create("retry", failed)).await.is_err());
    let retry = within(manager.create("retry", options(&home, "read line")))
        .await
        .unwrap();
    assert_eq!(manager.list().len(), 2);
    within(async { tokio::join!(manager.shutdown(), manager.shutdown()) }).await;
    assert!(manager.is_shutdown());
    assert!(session.exit_status().is_some());
    assert!(retry.exit_status().is_some());
    gone(session.pid()).await;
    gone(parent).await;
    gone(retry.pid()).await;
    assert_eq!(
        within(manager.create("late", options(&home, "exit 0")))
            .await
            .err()
            .unwrap()
            .kind(),
        std::io::ErrorKind::BrokenPipe
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_remove_transfers_ownership_and_last_manager_drop_closes_others() {
    let home = TempDir::new().unwrap();
    let manager = TerminalManager::new();
    let transferred = within(manager.create("take", options(&home, "read line")))
        .await
        .unwrap();
    let kept = within(manager.create("keep", options(&home, "read line")))
        .await
        .unwrap();
    let removed = manager.remove("take").unwrap();
    assert_eq!(removed.pid(), transferred.pid());
    assert!(manager.get("take").is_none());
    let clone = manager.clone();
    drop(manager);
    assert!(!kept.is_closing());
    drop(clone);
    within(kept.wait()).await;
    assert!(!transferred.is_closing());
    within(removed.close()).await;
}

// A real Rust executable fixture, launched as a filtered child copy of this test
// binary. It needs no Python, Node, external worker, or port. All fork branches
// below use syscall-only code then _exit, as in the production supervisor.
#[test]
fn fixture_entrypoint() {
    let Ok(mode) = std::env::var("PASEO_PTY_FIXTURE") else {
        return;
    };
    if mode == "resources" || mode == "inherited-signals" {
        if mode == "inherited-signals" {
            // This fixture is an isolated OS process: never change the parallel
            // test runner's process-wide dispositions or another test's mask.
            unsafe {
                libc::signal(libc::SIGCHLD, libc::SIG_IGN);
                libc::signal(libc::SIGTERM, libc::SIG_IGN);
                let mut mask: libc::sigset_t = std::mem::zeroed();
                libc::sigemptyset(&mut mask);
                libc::sigaddset(&mut mask, libc::SIGINT);
                libc::pthread_sigmask(libc::SIG_BLOCK, &mask, std::ptr::null_mut());
            }
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let home = TempDir::new().unwrap();
            // Warm the blocking pool/reactor before measuring open descriptors.
            let warmup = spawn(&home, "exit 0").await;
            assert!(within(warmup.wait()).await.success());
            drop(warmup);
            tokio::task::yield_now().await;
            let fd_count = || std::fs::read_dir("/proc/self/fd").unwrap().count();
            let before = fd_count();
            for _ in 0..32 {
                let session = spawn(&home, "printf done").await;
                assert!(within(session.wait()).await.success());
                assert_eq!(session.replay().data, b"done");
                let mut missing = options(&home, "");
                missing.command = home.path().join("missing-executable");
                assert!(within(Session::spawn(missing)).await.is_err());
            }
            let waiting = spawn(&home, "printf READY; exec sleep 600").await;
            until(&mut waiting.attach(), b"READY").await;
            within(waiting.write(&[3])).await.unwrap();
            assert_eq!(within(waiting.wait()).await.signal, Some(libc::SIGINT));
            drop(waiting);
            tokio::task::yield_now().await;
            assert_eq!(
                fd_count(),
                before,
                "open descriptors grew across successful/failed startups"
            );
            let mut children = 0;
            for task in std::fs::read_dir("/proc/self/task").unwrap() {
                let task = task.unwrap();
                if let Ok(child_pids) = std::fs::read_to_string(task.path().join("children")) {
                    children += child_pids.split_whitespace().count();
                }
            }
            assert_eq!(children, 0, "unreaped or running child left behind");
            println!(
                "RESOURCE_AUDIT_OK: cycles=32 fds_before={before} fds_after={} children={children}",
                fd_count()
            );
        });
        drop(runtime);
    } else if mode == "binary"
        || mode == "roundtrip"
        || mode == "vt100"
        || mode == "utf8-split"
        || mode == "storm"
    {
        unsafe {
            let mut termios: libc::termios = std::mem::zeroed();
            assert_eq!(libc::tcgetattr(0, &mut termios), 0);
            libc::cfmakeraw(&mut termios);
            assert_eq!(libc::tcsetattr(0, libc::TCSANOW, &termios), 0);
        }
        let mut out = std::io::stdout().lock();
        if mode == "vt100" {
            out.write_all(
                b"\x1b[2J\x1b[H\x1b[38;5;196;48;5;22mR\x1b[0m\x1b[3;5HVT100\x1b[?25lANSI_READY",
            )
            .unwrap();
            out.flush().unwrap();
            std::io::stdin().read_exact(&mut [0u8; 1]).unwrap();
        } else if mode == "utf8-split" {
            out.write_all(b"UTF8_READY").unwrap();
            out.flush().unwrap();
            let mut input = std::io::stdin().lock();
            let mut ack = [0u8; 1];
            input.read_exact(&mut ack).unwrap();
            out.write_all(&[0xf0, 0x9f]).unwrap();
            out.flush().unwrap();
            input.read_exact(&mut ack).unwrap();
            out.write_all(&[0xa6, 0x80]).unwrap();
            out.flush().unwrap();
            input.read_exact(&mut ack).unwrap();
        } else if mode == "storm" {
            out.write_all(b"STORM_READY").unwrap();
            out.flush().unwrap();
            std::io::stdin().read_exact(&mut [0u8; 1]).unwrap();
            let data: Vec<u8> = (0..16384).map(|n| (n % 251) as u8).collect();
            for _ in 0..4096 {
                out.write_all(&data).unwrap();
            }
        } else if mode == "roundtrip" {
            out.write_all(b"ROUNDTRIP_READY").unwrap();
            out.flush().unwrap();
            let mut remaining = 1024 * 1024;
            let mut buffer = [0u8; 7919];
            let mut input = std::io::stdin().lock();
            while remaining > 0 {
                let count = input.read(&mut buffer[..remaining.min(7919)]).unwrap();
                assert!(count > 0);
                out.write_all(&buffer[..count]).unwrap();
                remaining -= count;
            }
        } else {
            out.write_all(b"BINARY_READY").unwrap();
            out.flush().unwrap();
            std::io::stdin().read_exact(&mut [0u8; 1]).unwrap();
            let data: Vec<u8> = (0..16384).map(|n| (n % 256) as u8).collect();
            for _ in 0..256 {
                out.write_all(&data).unwrap();
            }
        }
        out.flush().unwrap();
    } else if mode == "detached" {
        let mut fds = [-1; 2];
        unsafe {
            assert_eq!(libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC), 0);
            let intermediate = libc::fork();
            assert!(intermediate >= 0);
            if intermediate == 0 {
                libc::close(fds[0]);
                if libc::setsid() < 0 {
                    libc::_exit(101);
                }
                let descendant = libc::fork();
                if descendant < 0 {
                    libc::_exit(102);
                }
                if descendant > 0 {
                    libc::_exit(0);
                }
                libc::signal(libc::SIGTERM, libc::SIG_IGN);
                libc::signal(libc::SIGHUP, libc::SIG_IGN);
                let pid = libc::getpid().to_ne_bytes();
                libc::write(fds[1], pid.as_ptr().cast(), pid.len());
                libc::close(fds[1]);
                loop {
                    libc::pause();
                }
            }
            libc::close(fds[1]);
            let mut pid = [0u8; 4];
            assert_eq!(libc::read(fds[0], pid.as_mut_ptr().cast(), 4), 4);
            libc::close(fds[0]);
            assert_eq!(
                libc::waitpid(intermediate, std::ptr::null_mut(), 0),
                intermediate
            );
            println!("DESCENDANT:{}:READY", i32::from_ne_bytes(pid));
            std::io::stdout().flush().unwrap();
            std::io::stdin().read_exact(&mut [0u8; 1]).unwrap();
        }
    } else {
        panic!("unknown fixture");
    }
    unsafe {
        libc::_exit(0);
    }
}

fn fixture_options(home: &TempDir, mode: &str) -> SessionOptions {
    let mut config = options(home, "");
    config.command = std::env::current_exe().unwrap();
    config.args = vec![
        "--exact".into(),
        "fixture_entrypoint".into(),
        "--nocapture".into(),
    ];
    config.env.insert("PASEO_PTY_FIXTURE".into(), mode.into());
    config.shutdown_grace = Duration::from_millis(50);
    config
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_double_fork_is_reaped_on_both_natural_exit_and_close() {
    let home = TempDir::new().unwrap();
    for natural in [true, false] {
        let session = within(Session::spawn(fixture_options(&home, "detached")))
            .await
            .unwrap();
        let data = until(&mut session.attach(), b":READY").await;
        let text = String::from_utf8_lossy(&data);
        let descendant: u32 = text
            .split("DESCENDANT:")
            .nth(1)
            .unwrap()
            .split(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let parent = supervisor_pid(&session);
        let exit = if natural {
            within(session.write(b"\n")).await.unwrap();
            within(session.wait()).await
        } else {
            within(session.close()).await
        };
        assert_eq!(exit.error, None, "{exit:?}");
        gone(descendant).await;
        gone(session.pid()).await;
        gone(parent).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vt100_ansi_256color_and_reconnect_snapshot_restore_exactly() {
    let home = TempDir::new().unwrap();
    let mut config = fixture_options(&home, "vt100");
    config.size = TerminalSize { rows: 8, cols: 32 };
    let session = within(Session::spawn(config)).await.unwrap();
    until(&mut session.attach(), b"ANSI_READY").await;

    let first = session.attach();
    let raw_snapshot = first.replay.data.clone();
    assert!(
        raw_snapshot
            .windows(b"\x1b[38;5;196;48;5;22m".len())
            .any(|w| { w == b"\x1b[38;5;196;48;5;22m" })
    );
    let mut screen = vt100::Parser::new(8.try_into().unwrap(), 32.try_into().unwrap(), 32);
    screen.process(&raw_snapshot);
    assert_eq!(screen.screen().cell(0, 0).unwrap().contents(), "R");
    assert_eq!(
        screen.screen().cell(0, 0).unwrap().fgcolor(),
        vt100::Color::Idx(196)
    );
    assert_eq!(
        screen.screen().cell(0, 0).unwrap().bgcolor(),
        vt100::Color::Idx(22)
    );
    assert_eq!(screen.screen().cell(2, 4).unwrap().contents(), "V");
    assert_eq!(screen.screen().cursor_position(), (2, 19));

    drop(first); // model a detached terminal client
    let reconnected = session.attach();
    assert_eq!(reconnected.replay.data, raw_snapshot);
    let mut restored = vt100::Parser::new(8.try_into().unwrap(), 32.try_into().unwrap(), 32);
    restored.process(&reconnected.replay.data);
    assert_eq!(
        restored.screen().contents_formatted(),
        screen.screen().contents_formatted()
    );
    assert_eq!(
        restored.screen().cursor_position(),
        screen.screen().cursor_position()
    );
    assert_eq!(restored.screen().cell(0, 0), screen.screen().cell(0, 0));

    let state = screen.screen().state_formatted();
    let mut state_restored = vt100::Parser::new(8.try_into().unwrap(), 32.try_into().unwrap(), 32);
    state_restored.process(state.as_bytes());
    assert_eq!(
        state_restored.screen().contents_formatted(),
        screen.screen().contents_formatted()
    );
    assert_eq!(
        state_restored.screen().cursor_position(),
        screen.screen().cursor_position()
    );
    within(session.close()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn utf8_codepoint_split_across_pty_output_chunks_is_reassembled_by_terminal_parser() {
    let home = TempDir::new().unwrap();
    let session = within(Session::spawn(fixture_options(&home, "utf8-split")))
        .await
        .unwrap();
    let mut subscription = session.attach();
    until(&mut subscription, b"UTF8_READY").await;
    let before = session.replay().end_offset;
    within(session.write(b"a")).await.unwrap();
    let first = within(subscription.recv()).await.unwrap();
    assert_eq!(first.offset, before);
    assert_eq!(&*first.data, &[0xf0, 0x9f]);
    within(session.write(b"b")).await.unwrap();
    let second = within(subscription.recv()).await.unwrap();
    assert_eq!(second.offset, first.end_offset());
    assert_eq!(&*second.data, &[0xa6, 0x80]);
    let mut parser = vt100::Parser::default();
    parser.process(&first.data);
    parser.process(&second.data);
    assert_eq!(parser.screen().cell(0, 0).unwrap().contents(), "🦀");
    within(session.write(b"c")).await.unwrap();
    assert!(within(session.wait()).await.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rapid_resize_storm_keeps_kernel_and_shell_window_sizes_in_sync() {
    let home = TempDir::new().unwrap();
    let session = spawn(
        &home,
        "stty -echo; trap 'printf SIZE:; stty size' WINCH; printf READY; while :; do sleep 1; done",
    )
    .await;
    let mut subscription = session.attach();
    until(&mut subscription, b"READY").await;
    for index in 0..40u16 {
        let size = TerminalSize {
            rows: 10 + index,
            cols: 40 + index * 2,
        };
        session.resize(size).unwrap();
        let marker = format!("SIZE:{} {}", size.rows, size.cols);
        until(&mut subscription, marker.as_bytes()).await;
    }
    assert!(within(session.close()).await.error.is_none());
    gone(session.pid()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sixty_four_mib_output_storm_keeps_replay_and_slow_viewer_bounded() {
    const OUTPUT_BYTES: usize = 64 * 1024 * 1024;
    const REPLAY_BYTES: usize = 64 * 1024;
    let home = TempDir::new().unwrap();
    let mut config = fixture_options(&home, "storm");
    config.replay_capacity = REPLAY_BYTES;
    config.broadcast_capacity = 1;
    let session = within(Session::spawn(config)).await.unwrap();
    until(&mut session.attach(), b"STORM_READY").await;
    let baseline_end = session.replay().end_offset;
    let mut slow = session.attach();
    within(session.write(b"x")).await.unwrap();
    let exit = within(session.wait()).await;
    assert!(exit.success(), "{exit:?}");
    let replay = session.replay();
    assert_eq!(replay.data.len(), REPLAY_BYTES);
    assert_eq!(replay.end_offset, baseline_end + OUTPUT_BYTES as u64);
    assert_eq!(replay.start_offset, replay.end_offset - REPLAY_BYTES as u64);
    assert!(replay.data.iter().enumerate().all(|(index, byte)| {
        *byte == (((OUTPUT_BYTES - REPLAY_BYTES + index) % 16384) % 251) as u8
    }));
    assert!(matches!(slow.try_recv(), Err(TryRecvError::Lagged(_))));
    assert_eq!(session.replay_from(replay.start_offset).unwrap(), replay);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn four_mib_binary_stream_slow_viewer_and_bounded_replay() {
    let home = TempDir::new().unwrap();
    let mut config = fixture_options(&home, "binary");
    config.broadcast_capacity = 128;
    config.replay_capacity = 4096;
    let session = within(Session::spawn(config)).await.unwrap();
    until(&mut session.attach(), b"BINARY_READY").await;
    let mut slow = session.attach();
    let mut active = session.attach();
    let start = active.replay.end_offset;
    let reading = tokio::spawn(async move {
        let mut expected = start;
        let mut bytes = Vec::new();
        loop {
            match active.recv().await {
                Ok(chunk) => {
                    assert_eq!(chunk.offset, expected);
                    expected = chunk.end_offset();
                    bytes.extend_from_slice(&chunk.data);
                }
                Err(RecvError::Closed) => break,
                Err(error) => panic!("active viewer lost bytes: {error}"),
            }
        }
        bytes
    });
    within(session.write(b"x")).await.unwrap();
    let exit = within(session.wait()).await;
    assert!(exit.success(), "{exit:?}");
    let bytes = within(reading).await.unwrap();
    assert_eq!(bytes.len(), 4 * 1024 * 1024);
    assert!(
        bytes
            .iter()
            .enumerate()
            .all(|(n, byte)| *byte == (n % 256) as u8)
    );
    assert!(matches!(slow.try_recv(), Err(TryRecvError::Lagged(_))));
    let replay = session.replay_from(start).unwrap();
    assert_eq!(replay.data.len(), 4096);
    assert_eq!(replay.end_offset, start + bytes.len() as u64);
    assert_eq!(replay.start_offset, replay.end_offset - 4096);
    assert_eq!(replay.data, bytes[bytes.len() - 4096..]);
    assert!(session.replay_from(replay.end_offset + 1).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocked_input_does_not_block_resize_other_sessions_or_cleanup() {
    let home = TempDir::new().unwrap();
    let mut config = options(
        &home,
        "stty raw -echo; trap '' TERM; printf READY; sleep 600",
    );
    config.max_input_bytes = 1024 * 1024;
    config.input_queue_capacity = 1;
    config.shutdown_grace = Duration::from_millis(50);
    let session = within(Session::spawn(config)).await.unwrap();
    until(&mut session.attach(), b"READY").await;
    assert_eq!(
        session
            .write(&vec![0; 1024 * 1024 + 1])
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );
    let mut writers = vec![];
    for _ in 0..4 {
        let session = session.clone();
        writers.push(tokio::spawn(async move {
            session.write(&vec![b'x'; 1024 * 1024]).await
        }));
    }
    // Wait until the tty input buffer has filled and an actual write is blocked.
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(writers.iter().all(|writer| !writer.is_finished()));
    session.resize(TerminalSize { rows: 20, cols: 60 }).unwrap();
    let independent = spawn(&home, "printf independent").await;
    assert!(within(independent.wait()).await.success());
    assert_eq!(independent.replay().data, b"independent");
    within(session.close()).await;
    for writer in writers {
        assert!(within(writer).await.unwrap().is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_mib_binary_input_roundtrip_handles_partial_writes() {
    let home = TempDir::new().unwrap();
    let mut config = fixture_options(&home, "roundtrip");
    config.max_input_bytes = 1024 * 1024;
    config.replay_capacity = 2 * 1024 * 1024;
    let session = within(Session::spawn(config)).await.unwrap();
    until(&mut session.attach(), b"ROUNDTRIP_READY").await;
    let start = session.replay().end_offset;
    let data: Vec<u8> = (0..1024 * 1024).map(|n| (n % 251) as u8).collect();
    within(session.write(&data)).await.unwrap();
    let exit = within(session.wait()).await;
    assert!(exit.success(), "{exit:?}");
    assert_eq!(session.replay_from(start).unwrap().data, data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_control_c_signals_foreground_group() {
    let home = TempDir::new().unwrap();
    let session = spawn(&home, "printf READY; exec sleep 600").await;
    until(&mut session.attach(), b"READY").await;
    within(session.write(&[3])).await.unwrap();
    let exit = within(session.wait()).await;
    assert_eq!(exit.signal, Some(libc::SIGINT), "{exit:?}");
    assert_eq!(exit.error, None);
    gone(session.pid()).await;
}

#[test]
fn runtime_teardown_reaps_before_publishing_failure() {
    let home = TempDir::new().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let session = runtime.block_on(spawn(
        &home,
        "trap '' TERM HUP; printf READY; while IFS= read -r line; do :; done",
    ));
    runtime.block_on(until(&mut session.attach(), b"READY"));
    let supervisor = supervisor_pid(&session);
    let pid = session.pid();
    drop(runtime);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let exit = runtime.block_on(within(session.wait()));
    assert!(exit.error.as_ref().unwrap().contains("cancelled"));
    // Completion must mean actual reaping, even when the original reactor died.
    assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    assert!(!std::path::Path::new(&format!("/proc/{supervisor}")).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_creation_shutdown_and_id_reuse_do_not_leak() {
    let home = TempDir::new().unwrap();
    let manager = TerminalManager::new();
    let mut creating = vec![];
    for n in 0..32 {
        let manager = manager.clone();
        let config = options(&home, "read line");
        creating.push(tokio::spawn(async move {
            manager.create(format!("terminal-{n}"), config).await
        }));
    }
    // Wait for some starts and reservations, then race shutdown with both.
    within(async {
        while manager.list().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    within(manager.shutdown()).await;
    for creating in creating {
        match within(creating).await.unwrap() {
            Ok(session) => {
                assert!(session.exit_status().is_some());
                assert!(!std::path::Path::new(&format!("/proc/{}", session.pid())).exists());
            }
            Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe),
        }
    }
    let reusable = TerminalManager::new();
    for _ in 0..32 {
        let session = within(reusable.create("reused", options(&home, "printf ok")))
            .await
            .unwrap();
        assert!(within(session.wait()).await.success());
        assert_eq!(session.replay().data, b"ok");
        reusable.remove("reused").unwrap();
    }
    within(reusable.shutdown()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_create_remains_owned_until_manager_shutdown() {
    let home = TempDir::new().unwrap();
    let manager = TerminalManager::new();
    let task = {
        let manager = manager.clone();
        let config = options(
            &home,
            r#"printf '%s' "$$" > child.pid && : > child.ready && read line"#,
        );
        tokio::spawn(async move { manager.create("cancelled", config).await })
    };
    // Redirection creates child.pid before printf writes the PID. Wait for its success marker.
    let ready = home.path().join("child.ready");
    within(async {
        while !ready.try_exists().unwrap() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let pid: u32 = std::fs::read_to_string(home.path().join("child.pid"))
        .unwrap()
        .parse()
        .unwrap();
    let process = std::path::PathBuf::from(format!("/proc/{pid}"));
    assert!(process.try_exists().unwrap());
    task.abort();
    match within(task).await {
        Ok(session) => assert_eq!(session.unwrap().pid(), pid),
        Err(error) => assert!(error.is_cancelled(), "{error}"),
    }
    within(manager.shutdown()).await;
    assert!(!process.try_exists().unwrap());
}

#[test]
fn isolated_resource_audit_and_inherited_signal_state() {
    for mode in ["resources", "inherited-signals"] {
        let home = TempDir::new().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "fixture_entrypoint", "--nocapture"])
            .current_dir(home.path())
            .env_clear()
            .env("HOME", home.path())
            .env("PATH", "/bin:/usr/bin")
            .env("PASEO_PTY_FIXTURE", mode)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while child.try_wait().unwrap().is_none() {
            if std::time::Instant::now() > deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("resource audit timed out: {mode}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{mode}: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(stdout.contains("RESOURCE_AUDIT_OK"), "{stdout}");
        println!("{mode}: {}", stdout.trim());
    }
}

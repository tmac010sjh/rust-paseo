use std::{
    fs,
    io::ErrorKind,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use paseo_pty::{Session, SessionExit, SessionOptions, TerminalManager, TerminalSize};
use tempfile::TempDir;
use tokio::{runtime::Runtime, sync::broadcast::error::TryRecvError, time::timeout};

use super::audit::{self, Outcome};

const GRACE: Duration = Duration::from_millis(50);

// A single scheduler makes the first poll deterministic: no Tokio task can
// consume a queued write or publish a newly reserved session until we yield.
pub fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

pub fn run<T>(rt: &Runtime, case: impl Future<Output = T>) -> T {
    rt.block_on(async {
        timeout(Duration::from_secs(10), case)
            .await
            .expect("PTY matrix row timed out")
    })
}

fn pending<F: Future>(future: F) -> Pin<Box<F>> {
    let mut future = Box::pin(future);
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    future
}

fn options(home: &TempDir, script: &str) -> SessionOptions {
    let mut opts = SessionOptions::new(home.path());
    opts.inherit_env = false;
    opts.env.insert("HOME".into(), home.path().into());
    opts.env.insert("PATH".into(), "/bin:/usr/bin".into());
    opts.args = ["-ceu", script].map(Into::into).into();
    opts.shutdown_grace = GRACE;
    opts
}

fn tree_options(home: &TempDir, mode: &str) -> SessionOptions {
    fs::write(home.path().join("tree.sh"), include_bytes!("tree.sh")).unwrap();
    let mut opts = options(home, "");
    opts.args = ["tree.sh", mode].map(Into::into).into();
    opts
}

async fn expect_output(session: &Session, expected: &[u8]) {
    let mut sub = session.attach();
    let mut bytes = std::mem::take(&mut sub.replay.data);
    while bytes.len() < expected.len() {
        let chunk = sub.recv().await.expect("missing PTY output");
        assert_eq!(chunk.offset, bytes.len() as u64);
        bytes.extend_from_slice(&chunk.data);
    }
    assert_eq!(bytes, expected);
}

async fn check_exit(session: &Session, exit: &SessionExit, code: Option<i32>, signal: Option<i32>) {
    assert_eq!(exit.error, None);
    assert_eq!((exit.code, exit.signal), (code, signal));
    assert_eq!(exit.success(), code == Some(0));
    assert_eq!(session.exit_status().as_ref(), Some(exit));
    assert_eq!(session.attach().try_recv(), Err(TryRecvError::Closed));
    assert_eq!(&session.wait().await, exit);
    assert_eq!(&session.close().await, exit);
    check_closed_input(session).await;
}

async fn check_closed_input(session: &Session) {
    assert!(session.is_closing());
    assert_eq!(
        session.write(b"late").await.unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    assert_eq!(
        session.resize(TerminalSize::default()).unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
}

pub async fn stdio_resize_eof() {
    let home = TempDir::new().unwrap();
    let before = audit::fds();
    let mut opts = options(
        &home,
        r#"
        test -t 0 && test -t 1 && test -t 2 || exit 90
        stty icanon -echo -opost eof '^D'
        printf 'stdout:'
        stty size
        IFS= read -r line
        printf 'stderr:%s:' "$line" >&2
        stty size >&2
        if IFS= read -r extra; then exit 91; fi
        printf 'eof'
    "#,
    );
    opts.size = TerminalSize { rows: 27, cols: 89 };
    let session = Session::spawn(opts).await.unwrap();
    expect_output(&session, b"stdout:27 89\n").await;
    let pids = audit::session_pids(session.pid());
    let start = Instant::now();
    assert!(
        timeout(Duration::from_millis(20), session.wait())
            .await
            .is_err()
    );
    assert_eq!(session.exit_status(), None);
    assert!(!session.is_closing());
    session
        .resize(TerminalSize {
            rows: 44,
            cols: 113,
        })
        .unwrap();
    // Cancelling the acknowledgement cannot retract an already queued line.
    drop(pending(session.write(b"from stdin\n")));
    expect_output(&session, b"stdout:27 89\nstderr:from stdin:44 113\n").await;
    let mut live = session.attach();
    session.write(&[4]).await.unwrap();
    let exit = session.wait().await;
    audit::report(
        "stdio-resize-eof",
        &before,
        &pids,
        start,
        Outcome::Exit(&exit),
    );
    check_exit(&session, &exit, Some(0), None).await;
    let mut bytes = std::mem::take(&mut live.replay.data);
    loop {
        match live.try_recv() {
            Ok(chunk) => {
                assert_eq!(chunk.offset, bytes.len() as u64);
                bytes.extend_from_slice(&chunk.data);
            }
            Err(TryRecvError::Closed) => break,
            Err(error) => panic!("incomplete output at exit: {error}"),
        }
    }
    assert_eq!(bytes, b"stdout:27 89\nstderr:from stdin:44 113\neof");
    assert_eq!(session.replay().data, bytes);
}

pub async fn ctrl_c() {
    let home = TempDir::new().unwrap();
    let before = audit::fds();
    let session = Session::spawn(options(
        &home,
        "stty isig -echo intr '^C'; printf ready; IFS= read -r line; exit 92",
    ))
    .await
    .unwrap();
    expect_output(&session, b"ready").await;
    let pids = audit::session_pids(session.pid());
    let start = Instant::now();
    session.write(&[3]).await.unwrap();
    let exit = session.wait().await;
    audit::report("ctrl-c", &before, &pids, start, Outcome::Exit(&exit));
    check_exit(&session, &exit, None, Some(libc::SIGINT)).await;
}

pub async fn shutdown_during_create() {
    let home = TempDir::new().unwrap();
    let before = audit::fds();
    let manager = TerminalManager::new();
    let mut creating = pending(manager.create("late", options(&home, "read line")));
    assert!(manager.get("late").is_none());
    let start = Instant::now();
    // Registration is reserved but the worker has not run. Shutdown must wait
    // for it to start and reap the rejected session before returning.
    pending(manager.shutdown()).await;
    let Poll::Ready(Err(error)) = creating
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("shutdown did not finish rejecting the in-flight create");
    };
    audit::report(
        "shutdown-starting",
        &before,
        &[],
        start,
        Outcome::Rejected(error.kind()),
    );
    assert_eq!(error.kind(), ErrorKind::BrokenPipe);
    assert!(manager.list().is_empty());
}

async fn session_tree(home: &TempDir, opts: SessionOptions) -> (Session, Vec<u32>) {
    let session = Session::spawn(opts).await.unwrap();
    let pids = audit::tree(home.path()).await;
    assert_eq!(pids[1], session.pid());
    (session, pids)
}

pub async fn tree_exit(term: bool) {
    let home = TempDir::new().unwrap();
    let before = audit::fds();
    let mode = if term { "term" } else { "natural" };
    let (session, pids) = session_tree(&home, tree_options(&home, mode)).await;
    let start = Instant::now();
    let exit = if term {
        session.close().await
    } else {
        session.write(b"finish\n").await.unwrap();
        session.wait().await
    };
    audit::report(mode, &before, &pids, start, Outcome::Exit(&exit));
    if term {
        check_exit(&session, &exit, None, Some(libc::SIGTERM)).await;
    } else {
        check_exit(&session, &exit, Some(37), None).await;
        assert_eq!(session.replay().data, b"tail");
    }
}

pub async fn cancel_close() {
    let home = TempDir::new().unwrap();
    let before = audit::fds();
    let mut opts = tree_options(&home, "blocked");
    opts.input_queue_capacity = 1;
    opts.max_input_bytes = 1024 * 1024;
    let (session, pids) = session_tree(&home, opts).await;
    let mut bytes = vec![b'x'; 1024 * 1024];
    bytes[..6].copy_from_slice(b"start\n");
    let mut active = pending(session.write(&bytes));
    audit::marker(home.path(), "consumed").await;
    assert!(
        active
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    let queued = pending(session.write(b"queued"));
    let reserving = pending(session.write(b"no space"));
    let start = Instant::now();
    drop(pending(session.close()));
    check_closed_input(&session).await;
    assert_eq!(session.exit_status(), None);
    let exit = session.wait().await;
    audit::report("cancel-close", &before, &pids, start, Outcome::Exit(&exit));
    // The native grace deadline uses integer milliseconds.
    assert!(start.elapsed() + Duration::from_millis(1) >= GRACE);
    check_exit(&session, &exit, None, Some(libc::SIGKILL)).await;
    for write in [active, queued, reserving] {
        assert_eq!(write.await.unwrap_err().kind(), ErrorKind::BrokenPipe);
    }
}

pub async fn cancel_spawn() {
    let home = TempDir::new().unwrap();
    let before = audit::fds();
    let spawning = pending(Session::spawn(tree_options(&home, "hold")));
    // Leave the result unclaimed until all three generations are observable.
    let pids = audit::tree(home.path()).await;
    let start = Instant::now();
    drop(spawning);
    audit::wait_for_cleanup(&pids, &before).await;
    audit::report("cancel-spawn", &before, &pids, start, Outcome::Unclaimed);
}

pub async fn cancel_create_and_shutdown() {
    let home = TempDir::new().unwrap();
    let before = audit::fds();
    let manager = TerminalManager::new();
    drop(pending(
        manager.create("owned", tree_options(&home, "hold")),
    ));
    assert_eq!(
        manager
            .create("owned", options(&home, "exit 0"))
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::AlreadyExists
    );
    let pids = audit::tree(home.path()).await;
    let session = loop {
        if let Some(session) = manager.get("owned") {
            break session;
        }
        tokio::task::yield_now().await;
    };
    assert_eq!(session.pid(), pids[1]);
    assert!(!session.is_closing());
    let start = Instant::now();
    drop(pending(manager.shutdown()));
    assert!(manager.is_shutdown() && session.is_closing());
    let exit = session.wait().await;
    audit::report(
        "cancel-create-shutdown",
        &before,
        &pids,
        start,
        Outcome::Exit(&exit),
    );
    check_exit(&session, &exit, None, Some(libc::SIGKILL)).await;
    manager.shutdown().await;
    assert_eq!(
        manager
            .create("late", options(&home, "exit 0"))
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::BrokenPipe
    );
}

pub fn runtime_drop(observer: &Runtime) {
    let home = TempDir::new().unwrap();
    let before = audit::fds();
    let worker = runtime();
    let (session, pids) = run(&worker, session_tree(&home, tree_options(&home, "hold")));
    let start = Instant::now();
    drop(worker);
    let exit = run(observer, session.wait());
    audit::report("runtime-drop", &before, &pids, start, Outcome::Exit(&exit));
    assert_eq!(exit.error.as_deref(), Some("terminal task cancelled"));
    assert_eq!((exit.code, exit.signal), (None, None));
    assert!(!exit.success());
    assert_eq!(session.exit_status(), Some(exit));
}

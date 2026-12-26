//! Current-thread barriers: no task can reap while we observe a real waitable
//! exit. Only the actor consumes status. A duplicate writer models inherited stdout.
use super::*;
use crate::{
    CodecEvent, ProviderKind, ProviderRegistry, SessionSpec,
    startup::{StartupCategory, StartupStage},
};
use std::{cell::Cell, fs, io::Write, os::unix::fs::PermissionsExt, time::Duration};
use tokio::time::sleep;

thread_local! {
    static AFTER_PARSE: Cell<Option<Box<dyn FnOnce()>>> = const { Cell::new(None) };
}

pub(crate) fn after_parse() {
    if let Some(action) = AFTER_PARSE.take() {
        action();
    }
}

fn kill_and_observe(pid: i32, signal: i32) {
    assert!(pid > 1);
    // SAFETY: the private fixture wrote this child PID after reading our request.
    assert_eq!(unsafe { libc::kill(pid, signal) }, 0);
    observe_exit(pid, signal);
}

fn observe_exit(pid: i32, expected: i32) {
    // SAFETY: WNOWAIT leaves this child for the one Tokio Child owner.
    unsafe {
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            let mut info = std::mem::zeroed();
            assert_eq!(
                libc::waitid(
                    libc::P_PID,
                    pid as u32,
                    &mut info,
                    libc::WEXITED | libc::WNOWAIT | libc::WNOHANG
                ),
                0
            );
            if info.si_pid() == pid {
                assert_eq!(info.si_status(), expected);
                break;
            }
            assert!(std::time::Instant::now() < deadline, "peer did not exit");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn assert_reaped(pid: u32) {
    assert!(
        !PathBuf::from(format!("/proc/{pid}")).try_exists().unwrap(),
        "peer {pid} was still present after teardown"
    );
}

#[tokio::test]
async fn startup_verdict_pi_exit_before_first_write() {
    let home = tempfile::tempdir().unwrap();
    for (binary, code) in [("/bin/false", 1), ("/bin/true", 0)] {
        let config = SessionConfig::new(home.path(), home.path(), "");
        let (mut session, ready) =
            PiSession::start_open(binary.into(), config, ProviderLimits::default()).unwrap();
        // The current-thread actor cannot write get_state until our first await.
        let pid = session.pid();
        observe_exit(pid as i32, code);
        let result = timeout(Duration::from_secs(4), ready)
            .await
            .unwrap()
            .unwrap();
        assert_reaped(pid);
        assert_eq!(session.runtime_info().session_id, None);
        assert_eq!(session.close().await, Err(ProviderError::TaskStopped));
        let Err(ProviderError::Startup(failure)) = result else {
            panic!("unexpected handshake result: {result:?}");
        };
        assert_eq!(failure.stage, StartupStage::Handshake);
        assert_eq!(failure.exit_code, Some(code));
        assert_eq!(failure.category, StartupCategory::Exited, "{failure:?}");
    }
}

#[tokio::test]
async fn startup_verdict_pi_one_shot_exit_before_first_write() {
    use crate::{AgentProvider, PiProvider};
    let home = tempfile::tempdir().unwrap();
    let config = SessionConfig::new(home.path(), home.path(), "offline");
    let provider = PiProvider::new("/bin/true", config.clone(), ProviderLimits::default()).unwrap();
    let mut session = provider.start_session(config).await.unwrap();
    let pid = session.pid();
    observe_exit(pid as i32, 0);
    let exit = timeout(Duration::from_secs(4), session.wait())
        .await
        .unwrap()
        .unwrap();
    assert_reaped(pid);
    assert_eq!(
        exit,
        SessionExit {
            status: TurnStatus::Failed,
            exit_code: Some(0)
        }
    );
    assert_eq!(
        session.recv().await,
        Some(ProviderEvent::Error {
            message: ProviderError::EarlyExit(Some(0)).to_string(),
        })
    );
    assert_eq!(
        session.recv().await,
        Some(ProviderEvent::TurnEnd {
            status: TurnStatus::Failed
        })
    );
    assert_eq!(session.recv().await, None);
}

#[derive(Clone, Copy, Debug)]
enum Order {
    Reaped,
    BothReadable,
    Parsed,
}

struct Peer(tempfile::TempDir);
impl Peer {
    fn new(late_exit: Option<i32>) -> Self {
        let peer = Self(tempfile::tempdir().unwrap());
        if let Some(signal) = late_exit {
            // Adopt the real writer for group-scoped reaping in the direct Pi test.
            assert_eq!(
                unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
                0
            );
            fs::write(peer.0.path().join("late"), signal.to_string()).unwrap();
            // Require that the post-exit frame actually reached the verdict.
            AFTER_PARSE.set(Some(Box::new(|| {})));
        }
        fs::write(
            peer.binary(),
            include_str!("../tests/fixtures/startup_verdict.py"),
        )
        .unwrap();
        fs::set_permissions(peer.binary(), fs::Permissions::from_mode(0o700)).unwrap();
        peer
    }
    fn binary(&self) -> PathBuf {
        self.0.path().join("peer")
    }
    fn pi(&self) -> SessionConfig {
        SessionConfig::new(self.0.path(), self.0.path(), "")
    }
    async fn pid(&self) -> i32 {
        timeout(Duration::from_secs(4), async {
            loop {
                if let Ok(pid) = fs::read_to_string(self.0.path().join("pid")) {
                    return pid.parse().unwrap();
                }
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn collide(&self, order: Order, signal: i32) {
        if matches!(order, Order::Reaped) {
            return;
        }
        self.reply(
            matches!(order, Order::BothReadable).then_some(signal),
            move |pid| {
                if matches!(order, Order::Parsed) {
                    kill_and_observe(pid, signal);
                }
            },
        )
        .await;
    }
    async fn reply(&self, kill_first: Option<i32>, parsed: impl FnOnce(i32) + 'static) {
        let pid = self.pid().await;
        let mut pipe = fs::OpenOptions::new()
            .write(true)
            .open(format!("/proc/{pid}/fd/1"))
            .unwrap();
        let reply = fs::read(self.0.path().join("reply")).unwrap();
        AFTER_PARSE.set(Some(Box::new(move || parsed(pid))));
        if let Some(signal) = kill_first {
            kill_and_observe(pid, signal);
        }
        pipe.write_all(&reply).unwrap();
    }
    fn assert_clean(&self, order: Order) {
        assert!(
            AFTER_PARSE.take().is_none(),
            "{order:?} never reached publication"
        );
        let file = if matches!(order, Order::Reaped) {
            "pids"
        } else {
            "pid"
        };
        let pids = fs::read_to_string(self.0.path().join(file)).unwrap();
        for pid in pids.split_whitespace() {
            assert_reaped(pid.parse().unwrap());
        }
    }
}

fn expected(signal: i32) -> StartupCategory {
    if signal == 9 {
        StartupCategory::Killed
    } else {
        StartupCategory::Terminated
    }
}

#[tokio::test]
async fn startup_verdict_pi_exit_before_publication() {
    let mut bad = vec![];
    for order in [Order::Reaped, Order::Parsed, Order::BothReadable] {
        for signal in [9, 15] {
            let peer = Peer::new(matches!(order, Order::Reaped).then_some(signal));
            let (mut session, ready) =
                PiSession::start_open(peer.binary(), peer.pi(), ProviderLimits::default()).unwrap();
            peer.collide(order, signal).await;
            let outcome = timeout(Duration::from_secs(3), ready)
                .await
                .unwrap()
                .unwrap();
            let _ = session.close().await;
            let info = session.runtime_info();
            peer.assert_clean(order);
            if !matches!(&outcome, Err(ProviderError::Startup(f)) if f.category == expected(signal) && f.stage == StartupStage::Handshake && f.exit_code == Some(128+signal))
                || info.session_id.is_some()
            {
                bad.push(format!("{order:?} {signal}: {outcome:?} {info:?}"));
            }
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

#[tokio::test]
async fn startup_verdict_codec_exit_before_publication() {
    let mut bad = vec![];
    for order in [Order::Reaped, Order::Parsed, Order::BothReadable] {
        for signal in [9, 15] {
            let peer = Peer::new(matches!(order, Order::Reaped).then_some(signal));
            let spec = SessionSpec::new(ProviderKind::Codex, peer.binary(), peer.0.path());
            let mut handle = ProviderRegistry::new().spawn(spec).await.unwrap();
            peer.collide(order, signal).await;
            let events = timeout(Duration::from_secs(4), async {
                let mut events = vec![];
                while let Some(event) = handle.events.recv().await {
                    events.push(event);
                }
                events
            })
            .await
            .unwrap();
            let report = handle.close().await.unwrap();
            peer.assert_clean(order);
            assert_eq!(report.pending_count, 0);
            if !matches!(&report.startup_failure, Some(f) if f.category == expected(signal) && f.stage == StartupStage::Handshake && f.exit_code == Some(128+signal))
                || !matches!(events.as_slice(), [CodecEvent::SessionFailed { .. }])
                || handle.latest_persistence().is_some()
            {
                bad.push(format!(
                    "{order:?} {signal}: {events:?} watch={:?} failure={:?}",
                    handle.latest_persistence(),
                    report.startup_failure
                ));
            }
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

#[tokio::test]
async fn startup_verdict_claude_earlier_persistence_depends_on_ready() {
    for kill in [false, true] {
        let peer = Peer::new(None);
        let mut spec = SessionSpec::new(ProviderKind::Claude, peer.binary(), peer.0.path());
        spec.queue_capacity = 1;
        let mut handle = ProviderRegistry::new().spawn(spec).await.unwrap();
        peer.reply(None, move |pid| {
            if kill {
                kill_and_observe(pid, libc::SIGTERM);
            }
        })
        .await;
        let events = timeout(Duration::from_secs(4), async {
            let mut events = vec![];
            while let Some(event) = handle.events.recv().await {
                let terminal =
                    matches!(event, CodecEvent::Ready | CodecEvent::SessionFailed { .. });
                events.push(event);
                if terminal {
                    break;
                }
            }
            events
        })
        .await
        .unwrap();
        let report = handle.close().await.unwrap();
        peer.assert_clean(Order::Parsed);
        if kill {
            assert!(
                matches!(events.as_slice(), [CodecEvent::SessionFailed { .. }]),
                "{events:?}"
            );
            assert!(handle.latest_persistence().is_none());
            let failure = report.startup_failure.unwrap();
            assert_eq!(failure.category, StartupCategory::Terminated);
            assert_eq!(failure.stage, StartupStage::Handshake);
        } else {
            assert!(
                matches!(events.as_slice(), [CodecEvent::PersistenceUpdated(h), CodecEvent::Ready] if h.native_id == "early"),
                "{events:?}"
            );
            assert_eq!(handle.latest_persistence().unwrap().native_id, "early");
        }
    }
}

#[tokio::test]
async fn startup_verdict_pi_cancel_during_parse_publishes_nothing() {
    let peer = Peer::new(None);
    let (mut session, ready) =
        PiSession::start_open(peer.binary(), peer.pi(), ProviderLimits::default()).unwrap();
    let control = session.control();
    peer.reply(None, move |_| control.close()).await;
    let result = timeout(Duration::from_secs(4), ready)
        .await
        .unwrap()
        .unwrap();
    let _ = session.close().await;
    peer.assert_clean(Order::Parsed);
    assert!(
        matches!(&result, Err(ProviderError::Startup(f)) if f.category == StartupCategory::Stopped),
        "{result:?}"
    );
    assert_eq!(session.runtime_info().session_id, None);
}

#[tokio::test]
async fn startup_verdict_codec_deadline_during_parse_rejects_persistence() {
    let peer = Peer::new(None);
    let spec = SessionSpec::new(ProviderKind::Codex, peer.binary(), peer.0.path());
    let budget = spec.handshake_timeout;
    let mut handle = ProviderRegistry::new().spawn(spec).await.unwrap();
    // Simulate the actor being descheduled after decoding. No select branch
    // can race this synchronous pause; publication must recheck its own clock.
    let resume = Instant::now() + budget + Duration::from_millis(50);
    peer.reply(None, move |_| {
        std::thread::sleep(resume.saturating_duration_since(Instant::now()));
    })
    .await;
    let first = timeout(Duration::from_secs(5), handle.events.recv())
        .await
        .unwrap();
    let report = handle.close().await.unwrap();
    peer.assert_clean(Order::Parsed);
    assert!(
        matches!(first, Some(CodecEvent::SessionFailed { .. })),
        "{first:?}"
    );
    assert!(handle.latest_persistence().is_none());
    let failure = report.startup_failure.unwrap();
    assert_eq!(failure.stage, StartupStage::Handshake);
    assert_eq!(failure.category, StartupCategory::Timeout);
    assert_eq!(failure.exit_code, Some(143));
}

#[tokio::test]
async fn startup_verdict_pi_stop_snapshots_before_cleanup() {
    for signal in [None, Some(9), Some(15)] {
        let peer = Peer::new(None);
        let (mut session, ready) =
            PiSession::start_open(peer.binary(), peer.pi(), ProviderLimits::default()).unwrap();
        let pid = peer.pid().await;
        if let Some(s) = signal {
            kill_and_observe(pid, s);
        }
        session.control.close();
        let result = timeout(Duration::from_secs(4), ready)
            .await
            .unwrap()
            .unwrap();
        let _ = session.close().await;
        assert!(
            matches!(&result, Err(ProviderError::Startup(f)) if f.category == signal.map_or(StartupCategory::Stopped,expected) && f.exit_code == Some(128 + signal.unwrap_or(15))),
            "{result:?}"
        );
    }
}

#[path = "support/mod.rs"]
mod support;
use paseo_providers::{contract::*, spawn_session};
use std::{fs, path::Path, time::Duration};
use support::*;
use tokio::time::{Instant, sleep, timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handshake_and_framing_failures_reap_children_and_clear_pending() {
    for provider in [ProviderKind::Claude, ProviderKind::Codex] {
        for scenario in [
            "silent",
            "malformed",
            "partial",
            "oversize",
            "early_exit",
            "eof",
            "init_error",
        ] {
            let mut peer = Peer::new(provider, scenario);
            peer.spec.handshake_timeout = Duration::from_millis(600);
            peer.spec.max_frame_bytes = 1024;
            let mut session = peer.spawn().await;
            let event = next(&mut session).await;
            assert!(
                matches!(event, ProviderEvent::SessionFailed { .. }),
                "{provider:?}/{scenario}: {event:?}"
            );
            let report = timeout(Duration::from_secs(2), session.close())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                report.pending_count, 0,
                "{provider:?}/{scenario}: {report:?}"
            );
            assert!(report.error.is_some(), "{report:?}");
            if scenario == "silent" {
                assert_eq!(
                    report
                        .startup_failure
                        .as_ref()
                        .and_then(|failure| failure.exit_code),
                    Some(143),
                    "SIGTERM must be retained as shell-style diagnostic exit 143: {report:?}"
                );
            }
            if let Ok(pid) = fs::read_to_string(peer.file("pid")) {
                let pid: i32 = pid.parse().unwrap();
                assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "child {pid} survived");
            }
            assert!(
                session.events.recv().await.is_none(),
                "duplicate failure event"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incomplete_tool_declarations_fail_closed_and_reap_the_native_turn() {
    for provider in [ProviderKind::Claude, ProviderKind::Codex] {
        let peer = Peer::new(provider, "tool_incomplete");
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        session
            .send(Command::Send {
                turn_id: "incomplete-tool-turn".into(),
                text: "offline prompt".into(),
            })
            .await
            .unwrap();

        let (mut failure, mut tool_calls, mut outcomes) = (0, 0, Vec::new());
        timeout(Duration::from_secs(5), async {
            while let Some(event) = session.events.recv().await {
                match event {
                    ProviderEvent::SessionFailed { .. } => failure += 1,
                    ProviderEvent::ToolCall { .. } => tool_calls += 1,
                    ProviderEvent::TurnFinished { turn_id, outcome } => {
                        assert_eq!(turn_id, "incomplete-tool-turn");
                        outcomes.push(outcome);
                    }
                    ProviderEvent::TextDelta { .. } | ProviderEvent::ThinkingDelta { .. } => {}
                    event => panic!("unexpected {provider:?} incomplete-tool event: {event:?}"),
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{provider:?} incomplete tool call did not terminate"));

        let report = session.close().await.unwrap();
        assert_eq!(failure, 1, "{provider:?}: {report:?}");
        assert_eq!(
            tool_calls, 0,
            "{provider:?} published an incomplete tool call"
        );
        assert_eq!(outcomes.len(), 1, "{provider:?}: {report:?}");
        assert!(matches!(outcomes[0], TurnOutcome::Failed { .. }));
        assert_eq!(report.pending_count, 0, "{provider:?}: {report:?}");
        assert!(report.error.is_some(), "{provider:?}: {report:?}");
        let pid: i32 = fs::read_to_string(peer.file("pid"))
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "child {pid} survived");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn silent_active_turn_times_out_and_reaps_claude_codex_and_antigravity() {
    for provider in [
        ProviderKind::Claude,
        ProviderKind::Codex,
        ProviderKind::Antigravity,
    ] {
        let mut peer = Peer::new(provider, "turn_stall");
        peer.spec.turn_idle_timeout = Duration::from_millis(150);
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        session
            .send(Command::Send {
                turn_id: "silent-turn".into(),
                text: "offline prompt".into(),
            })
            .await
            .unwrap();
        assert!(matches!(
            next(&mut session).await,
            ProviderEvent::TextDelta { turn_id, .. } if turn_id == "silent-turn"
        ));
        let mut failure_count = 0;
        let mut terminal_count = 0;
        while terminal_count == 0 {
            match timeout(Duration::from_secs(3), session.events.recv())
                .await
                .expect("silent turn did not time out")
                .expect("event channel closed before the terminal")
            {
                ProviderEvent::SessionFailed { message } => {
                    assert!(message.contains("provider turn idle"), "{message}");
                    failure_count += 1;
                }
                ProviderEvent::TurnFinished { turn_id, outcome } => {
                    assert_eq!(turn_id, "silent-turn");
                    assert!(matches!(outcome, TurnOutcome::Failed { .. }));
                    terminal_count += 1;
                }
                event => panic!("unexpected silent-turn event for {provider:?}: {event:?}"),
            }
        }
        let report = session.close().await.unwrap();
        assert_eq!(failure_count, 1, "{provider:?}: {report:?}");
        assert_eq!(terminal_count, 1, "{provider:?}: {report:?}");
        assert!(report.error.unwrap().contains("provider turn idle"));
        let pid: i32 = fs::read_to_string(peer.file("pid"))
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            unsafe { libc::kill(pid, 0) },
            -1,
            "{provider:?} child survived"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unexpected_eof_and_exit_fail_idle_or_live_sessions_without_losing_tail_frames() {
    for provider in [ProviderKind::Claude, ProviderKind::Codex] {
        for phase in ["idle", "running", "completed"] {
            for ending in ["eof", "exit", "crash"] {
                let scenario = format!("{phase}_{ending}");
                let peer = Peer::new(provider, &scenario);
                let mut session = peer.spawn().await;
                ready(&mut session).await;
                if phase != "idle" {
                    session
                        .send(Command::Send {
                            turn_id: scenario.clone(),
                            text: "offline prompt".into(),
                        })
                        .await
                        .unwrap();
                }
                let (mut failures, mut outcomes, mut text, mut child_declarations) =
                    (vec![], vec![], String::new(), 0);
                timeout(Duration::from_secs(5), async {
                    while let Some(event) = session.events.recv().await {
                        match event {
                            ProviderEvent::SessionFailed { message } => failures.push(message),
                            ProviderEvent::TurnFinished { turn_id, outcome } => {
                                assert_eq!(turn_id, scenario);
                                outcomes.push(outcome);
                            }
                            ProviderEvent::TextDelta { text: delta, .. } => text.push_str(&delta),
                            ProviderEvent::PermissionRequest { request_id, .. } => {
                                session
                                    .send(Command::ReplyPermission {
                                        request_id,
                                        decision: PermissionDecision::Allow {
                                            updated_input: (provider == ProviderKind::Claude).then(
                                                || serde_json::json!({"command":"echo allowed"}),
                                            ),
                                        },
                                    })
                                    .await
                                    .unwrap();
                            }
                            ProviderEvent::ThinkingDelta { .. }
                            | ProviderEvent::ToolCall { .. } => {}
                            ProviderEvent::ProviderSubagent { turn_id, event } => {
                                assert_eq!(provider, ProviderKind::Claude);
                                assert_eq!(phase, "completed");
                                assert_eq!(turn_id, scenario);
                                assert_eq!(
                                    event,
                                    serde_json::json!({"type":"upsert","id":"child-tool","title":"Claude subagent","description":null,"status":"running","toolCallId":"child-tool"})
                                );
                                child_declarations += 1;
                            }
                            event => panic!("unexpected {provider:?}/{scenario} event: {event:?}"),
                        }
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("{provider:?}/{scenario} did not close its stream"));
                let report = session.close().await.unwrap();
                assert_eq!(failures.len(), 1, "{provider:?}/{scenario}: {report:?}");
                assert_eq!(report.error.as_ref(), failures.first());
                assert_eq!(report.pending_count, 0);
                assert_eq!(
                    child_declarations,
                    usize::from(provider == ProviderKind::Claude && phase == "completed"),
                    "{provider:?}/{scenario} legacy child declarations"
                );
                match phase {
                    "idle" => {
                        assert!(outcomes.is_empty());
                        assert!(text.is_empty());
                    }
                    "running" => {
                        assert!(matches!(outcomes.as_slice(), [TurnOutcome::Failed { .. }]));
                        assert_eq!(text, "Hello 🌏\u{2028}\n");
                    }
                    "completed" => {
                        assert_eq!(outcomes, [TurnOutcome::Completed]);
                        assert_eq!(text, "Hello 🌏\u{2028}\n done");
                    }
                    _ => unreachable!(),
                }
                let pid: i32 = fs::read_to_string(peer.file("pid"))
                    .unwrap()
                    .parse()
                    .unwrap();
                assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "child {pid} survived");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_close_wait_keeps_ownership_until_stubborn_process_group_is_reaped() {
    let mut peer = Peer::new(ProviderKind::Codex, "silent_descendant");
    // Interpreter startup can be delayed under concurrent Cargo/test load. Keep
    // enough handshake budget for the fixture to publish its PID markers before
    // deliberately exercising timeout cleanup.
    peer.spec.handshake_timeout = Duration::from_secs(3);
    let mut session = peer.spawn().await;
    let parent: i32 = marker(&peer, "pid").await.parse().unwrap();
    let descendant: i32 = marker(&peer, "descendant").await.parse().unwrap();
    // The actor reaches its real handshake timeout and starts escalation. Cancel
    // the first close waiter during that cleanup, then prove the same actor can
    // still be joined and owns the stubborn descendant through SIGKILL/reaping.
    marker(&peer, "term").await;
    // Poll exactly once, then cancel the waiter. Do not guess where the actor
    // is in its TERM-to-KILL grace period from interpreter startup time.
    tokio::select! {
        biased;
        result = session.close() => panic!("cleanup finished before cancellation: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    let report = timeout(Duration::from_secs(3), session.close())
        .await
        .expect("second close must join the original cleanup")
        .expect("actor cleanup must complete");
    assert_eq!(report.pending_count, 0);
    assert!(
        report.error.is_some(),
        "handshake timeout must be preserved: {report:?}"
    );
    assert_eq!(
        report
            .startup_failure
            .as_ref()
            .map(|failure| failure.category),
        Some(paseo_providers::startup::StartupCategory::Timeout),
        "{report:?}"
    );
    assert_eq!(
        report
            .startup_failure
            .as_ref()
            .and_then(|failure| failure.exit_code),
        Some(137),
        "SIGKILL must be retained as shell-style diagnostic exit 137: {report:?}"
    );
    stopped(parent as u32).await;
    stopped(descendant as u32).await;
    reaped(parent as u32).await;
    reaped(descendant as u32).await;
    assert!(!running(parent as u32), "provider parent survived cleanup");
    assert!(
        !running(descendant as u32),
        "provider descendant survived cleanup"
    );
}

fn running(pid: u32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .is_some_and(|stat| {
            !matches!(
                stat.rsplit_once(") ").unwrap().1.chars().next().unwrap(),
                'Z' | 'X'
            )
        })
}

async fn reaped(pid: u32) {
    timeout(Duration::from_secs(3), async {
        while Path::new(&format!("/proc/{pid}")).exists() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("provider process {pid} was not reaped"));
}

async fn stopped(pid: u32) {
    timeout(Duration::from_secs(4), async {
        while running(pid) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("provider process {pid} remained alive"));
}

async fn marker(peer: &Peer, name: &str) -> String {
    timeout(
        peer.spec.handshake_timeout + Duration::from_secs(2),
        async {
            loop {
                if let Ok(value) = fs::read_to_string(peer.file(name))
                    && !value.trim().is_empty()
                {
                    return value;
                }
                sleep(Duration::from_millis(2)).await;
            }
        },
    )
    .await
    .unwrap_or_else(|_| panic!("provider fixture did not publish {name} marker"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_handshake_timeouts_reap_process_groups_and_allow_new_start() {
    // Repeat in one runtime/process so leaked tasks, process groups, or request
    // state accumulate instead of being hidden by restarting the test binary.
    for round in 0..8 {
        concurrent_timeout_round().await;
        // Observational only: other tests share this process and allocator, so
        // a global RSS assertion would misattribute unrelated allocations.
        let status = fs::read_to_string("/proc/self/status").unwrap();
        let rss = status.lines().find(|line| line.starts_with("VmRSS:"));
        eprintln!("handshake cleanup stress round={round} rss={rss:?}");
    }
}

async fn concurrent_timeout_round() {
    let peers: Vec<_> = (0..4)
        .map(|_| {
            let mut peer = Peer::new(ProviderKind::Codex, "silent_descendant");
            peer.spec.handshake_timeout = Duration::from_secs(3);
            peer
        })
        .collect();
    let mut sessions = Vec::with_capacity(peers.len());
    for peer in &peers {
        sessions.push(peer.spawn().await);
    }
    let mut pids = Vec::with_capacity(peers.len());
    for peer in &peers {
        let parent: u32 = marker(peer, "pid").await.parse().unwrap();
        let descendant: u32 = marker(peer, "descendant").await.parse().unwrap();
        pids.push((parent, descendant));
    }

    let mut cleanup = tokio::task::JoinSet::new();
    for mut session in sessions {
        cleanup.spawn(async move {
            assert!(matches!(
                session.events.recv().await,
                Some(ProviderEvent::SessionFailed { .. })
            ));
            session.close().await
        });
    }
    loop {
        let Some(result) = timeout(Duration::from_secs(6), cleanup.join_next())
            .await
            .expect("parallel provider cleanup must remain responsive")
        else {
            break;
        };
        let report = result.unwrap().unwrap();
        assert_eq!(
            report
                .startup_failure
                .as_ref()
                .map(|failure| failure.category),
            Some(paseo_providers::startup::StartupCategory::Timeout),
            "{report:?}"
        );
    }
    for (parent, descendant) in pids {
        stopped(parent).await;
        stopped(descendant).await;
        reaped(parent).await;
        reaped(descendant).await;
    }

    let healthy = Peer::new(ProviderKind::Codex, "normal");
    let mut session = healthy.spawn().await;
    ready(&mut session).await;
    let report = timeout(Duration::from_secs(2), session.close())
        .await
        .expect("subsequent provider start must remain responsive")
        .unwrap();
    assert!(report.error.is_none(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stderr_is_drained_without_buffering_or_blocking_protocol() {
    for provider in [ProviderKind::Claude, ProviderKind::Codex] {
        let peer = Peer::new(provider, "stderr");
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        let report = session.close().await.unwrap();
        assert!(report.stderr_bytes >= 2 * 1024 * 1024, "{report:?}");
        assert_eq!(report.pending_count, 0);
        assert!(report.error.is_none(), "{report:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_and_drop_kill_only_session_process_group_including_stubborn_descendant() {
    let unaffected = Peer::new(ProviderKind::Codex, "normal");
    let mut other = unaffected.spawn().await;
    ready(&mut other).await;
    for drop_only in [false, true] {
        let peer = Peer::new(ProviderKind::Claude, "descendant");
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        let parent: i32 = fs::read_to_string(peer.file("pid"))
            .unwrap()
            .parse()
            .unwrap();
        let descendant: i32 = fs::read_to_string(peer.file("descendant"))
            .unwrap()
            .parse()
            .unwrap();
        if drop_only {
            drop(session);
        } else {
            session.close().await.unwrap();
        }
        timeout(Duration::from_secs(3), async {
            while unsafe { libc::kill(parent, 0) } == 0 || unsafe { libc::kill(descendant, 0) } == 0
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("session process group leaked");
    }
    other
        .send(Command::Send {
            turn_id: "still-alive".into(),
            text: "hi".into(),
        })
        .await
        .unwrap();
    assert!(matches!(
        next(&mut other).await,
        ProviderEvent::TextDelta { .. }
    ));
    other.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_is_prompt_with_unread_stdin() {
    for provider in [ProviderKind::Claude, ProviderKind::Codex] {
        let mut peer = Peer::new(provider, "no_stdin");
        peer.spec.queue_capacity = 1;
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        session
            .send(Command::Send {
                turn_id: "stalled".into(),
                text: "x".repeat(2 * 1024 * 1024),
            })
            .await
            .unwrap();
        // The peer consumes only a prefix and acknowledges that write_all reached
        // its pipe. Even under contention this tests cancellation of an actual
        // blocked writer, rather than racing the encoding of a 2 MiB command.
        timeout(Duration::from_secs(10), async {
            while !peer.file("stdin-stalled").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("peer never entered the stalled-stdin state");
        let started = Instant::now();
        let report = timeout(Duration::from_secs(2), session.close())
            .await
            .unwrap()
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(report.pending_count, 0);
        let mut terminals = 0;
        while let Some(event) = session.events.recv().await {
            if let ProviderEvent::TurnFinished { turn_id, .. } = event {
                assert_eq!(turn_id, "stalled");
                terminals += 1;
            }
        }
        assert_eq!(terminals, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_bypasses_a_full_event_queue_and_settles_permission_state() {
    for provider in [ProviderKind::Claude, ProviderKind::Codex] {
        let mut peer = Peer::new(provider, "normal");
        peer.spec.queue_capacity = 1;
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        session
            .send(Command::Send {
                turn_id: "slow-consumer".into(),
                text: "hi".into(),
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let report = timeout(Duration::from_secs(2), session.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.pending_count, 0);
        let mut terminals = 0;
        while let Some(event) = session.events.recv().await {
            match event {
                ProviderEvent::TurnFinished { outcome, .. } => {
                    assert_eq!(outcome, TurnOutcome::Interrupted);
                    terminals += 1;
                }
                ProviderEvent::SessionFailed { message } => panic!("{message}"),
                _ => {}
            }
        }
        assert_eq!(terminals, 1);
    }
}

#[tokio::test]
async fn ignored_interrupt_has_a_deadline_and_does_not_leave_pending_requests() {
    for provider in [ProviderKind::Claude, ProviderKind::Codex] {
        let mut peer = Peer::new(provider, "ignore_interrupt");
        peer.spec.shutdown_timeout = Duration::from_millis(150);
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        session
            .send(Command::Send {
                turn_id: "ignored".into(),
                text: "hi".into(),
            })
            .await
            .unwrap();
        assert!(matches!(
            next(&mut session).await,
            ProviderEvent::TextDelta { .. }
        ));
        session.interrupt().unwrap();
        let mut failed = false;
        let mut terminal = false;
        while !failed || !terminal {
            match next(&mut session).await {
                ProviderEvent::SessionFailed { message } => {
                    assert!(message.contains("interrupt"));
                    failed = true;
                }
                ProviderEvent::TurnFinished { .. } => terminal = true,
                e => panic!("unexpected ignored-interrupt event {e:?}"),
            }
        }
        let report = session.close().await.unwrap();
        assert_eq!(report.pending_count, 0);
        assert!(report.error.unwrap().contains("interrupt"));
    }
}

/// Deliberately floods the shared actor while a real child refuses to read.
struct FloodCodec;
impl Codec for FloodCodec {
    fn start(&mut self, _: &SessionSpec) -> Result<Vec<Action>> {
        Ok(vec![Action::Emit(ProviderEvent::Ready)])
    }
    fn on_command(&mut self, command: Command) -> Result<Vec<Action>> {
        Ok(match command {
            Command::Send { .. } => (0..8)
                .map(|_| Action::WriteJson(serde_json::json!({"large":"x".repeat(128 * 1024)})))
                .collect(),
            Command::Close => vec![Action::Close],
            _ => vec![],
        })
    }
    fn on_frame(&mut self, _: serde_json::Value) -> Result<Vec<Action>> {
        Ok(vec![])
    }
    fn on_exit(&mut self, _: Option<i32>) -> Result<Vec<Action>> {
        Ok(vec![])
    }
}

#[tokio::test]
async fn saturated_stdin_queue_fails_explicitly_and_cleans_up() {
    let mut peer = Peer::new(ProviderKind::Claude, "silent");
    peer.spec.queue_capacity = 1;
    let mut session = spawn_session(peer.spec.clone(), Box::new(FloodCodec))
        .await
        .unwrap();
    assert_eq!(next(&mut session).await, ProviderEvent::Ready);
    session
        .send(Command::Send {
            turn_id: "flood".into(),
            text: "go".into(),
        })
        .await
        .unwrap();
    assert!(
        matches!(next(&mut session).await, ProviderEvent::SessionFailed { message } if message.contains("queue is full"))
    );
    assert!(matches!(
        next(&mut session).await,
        ProviderEvent::TurnFinished {
            outcome: TurnOutcome::Failed { .. },
            ..
        }
    ));
    let report = session.close().await.unwrap();
    assert_eq!(report.pending_count, 0);
    assert!(report.error.unwrap().contains("queue is full"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_sessions_do_not_share_state_or_native_turns() {
    let mut tasks = tokio::task::JoinSet::new();
    for ordinal in 0..12 {
        tasks.spawn(async move {
            let kind = if ordinal % 2 == 0 {
                ProviderKind::Claude
            } else {
                ProviderKind::Codex
            };
            conversation(&Peer::new(kind, "normal"), false).await;
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
}

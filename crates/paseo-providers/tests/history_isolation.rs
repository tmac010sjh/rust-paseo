#[path = "support/codex_history.rs"]
mod codex_history;
#[path = "support/mod.rs"]
mod support;

use codex_history::{checkpoint, gone, peer, wire};
use paseo_providers::{ExitReport, SessionHandle, contract::*};
use std::{fs, time::Duration};
use support::{Peer, next, ready};
use tokio::time::timeout;

async fn resume(thread: &str) -> (Peer, SessionHandle, ResumeHandle) {
    let mut peer = peer("isolated_pages");
    let handle = ResumeHandle {
        provider: ProviderKind::Codex,
        native_id: thread.into(),
        cwd: peer.spec.cwd.clone(),
    };
    peer.spec.resume = Some(handle.clone());
    let mut session = peer.spawn().await;
    assert_eq!(ready(&mut session).await, handle);
    (peer, session, handle)
}

fn expected(thread: &str) -> NativePromptHistory {
    // The page boundary repeats m1 consecutively, then m3 returns on the last page.
    NativePromptHistory {
        prompts: [("m3", "t4"), ("m1", "t3"), ("m2", "t3")]
            .into_iter()
            .map(|(message, turn)| NativePrompt {
                message_id: format!("{thread}-{message}"),
                turn_id: Some(format!("{thread}-{turn}")),
            })
            .collect(),
        replay_prompt_ids: ["m3", "m1", "m2", "m3"]
            .map(|message| format!("{thread}-{message}"))
            .into(),
    }
}

async fn close(peer: &Peer, session: &mut SessionHandle, handle: &ResumeHandle) -> ExitReport {
    let report = session.close().await.unwrap();
    assert!(report.processes_reaped, "{report:?}");
    gone(peer);
    assert_eq!(report.pending_count, 0);
    assert_eq!(session.latest_persistence().as_ref(), Some(handle));
    assert_eq!(session.events.recv().await, None, "extra terminal event");
    report
}

fn check_wire(peer: &Peer, thread: &str, continued: bool) {
    let frames = wire(peer);
    let mut methods = vec![
        "initialize",
        "initialized",
        "thread/resume",
        "thread/read",
        "thread/items/list",
        "thread/items/list",
    ];
    if continued {
        methods.extend(["thread/items/list", "turn/start"]);
    }
    assert_eq!(
        frames
            .iter()
            .map(|frame| frame["method"].as_str().unwrap())
            .collect::<Vec<_>>(),
        methods
    );
    for frame in &frames[2..] {
        assert_eq!(frame["params"]["threadId"], thread);
    }
    assert_eq!(frames[3]["params"]["includeTurns"], false);
    assert!(frames[4]["params"].get("cursor").is_none());
    assert_eq!(frames[5]["params"]["cursor"], "middle");
    if continued {
        assert_eq!(frames[6]["params"]["cursor"], "last");
        assert_eq!(
            frames[7]["params"]["input"][0]["text"],
            format!("continue-{thread}")
        );
    }
}

async fn run_case(fail_source: bool) {
    let source = resume("source").await;
    let fork = resume("forked").await;
    let ((bad, mut failed, original), (good, mut healthy, survivor)) = if fail_source {
        (source, fork)
    } else {
        (fork, source)
    };

    {
        let healthy_read = healthy.read_prompt_history();
        tokio::pin!(healthy_read);
        {
            let failed_read = failed.read_prompt_history();
            tokio::pin!(failed_read);
            // Neither read can finish until both sessions have consumed page one.
            tokio::select! {
                biased;
                result = &mut failed_read => panic!("early failed-side history: {result:?}"),
                result = &mut healthy_read => panic!("early healthy history: {result:?}"),
                _ = async {
                    tokio::join!(checkpoint(&bad, "history-stalled"), checkpoint(&good, "history-stalled"));
                } => {}
            }
            fs::write(bad.file("disconnect"), b"").unwrap();
            fs::write(bad.file("release-history"), b"").unwrap();
            assert_eq!(failed_read.await, Err(PromptHistoryFailure::Unavailable));
        }
        let ProviderEvent::SessionFailed { message } = next(&mut failed).await else {
            panic!("missing failure on {}", original.native_id);
        };
        let report = close(&bad, &mut failed, &original).await;
        assert_eq!(report.code, Some(23));
        assert_eq!(report.error, Some(message));
        assert_eq!(
            failed.read_prompt_history().await,
            Err(PromptHistoryFailure::Unavailable)
        );
        check_wire(&bad, &original.native_id, false);

        // Finish the in-flight read on the original process after its sibling is reaped.
        assert_eq!(healthy.latest_persistence().as_ref(), Some(&survivor));
        assert_eq!(
            healthy.read_prompt_history().await,
            Err(PromptHistoryFailure::Busy)
        );
        fs::write(good.file("release-history"), b"").unwrap();
        assert_eq!(healthy_read.await.unwrap(), expected(&survivor.native_id));
    }
    assert_eq!(healthy.latest_persistence().as_ref(), Some(&survivor));
    let turn_id = format!("after-{}", survivor.native_id);
    healthy
        .send(Command::Send {
            turn_id: turn_id.clone(),
            text: format!("continue-{}", survivor.native_id),
        })
        .await
        .unwrap();
    assert_eq!(
        next(&mut healthy).await,
        ProviderEvent::TurnFinished {
            turn_id,
            outcome: TurnOutcome::Completed,
        }
    );
    let report = close(&good, &mut healthy, &survivor).await;
    assert_eq!(report.error, None);
    check_wire(&good, &survivor.native_id, true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn middle_page_disconnect_is_local_to_either_codex_session() {
    for fail_source in [true, false] {
        timeout(Duration::from_secs(10), run_case(fail_source))
            .await
            .unwrap_or_else(|_| panic!("history isolation timed out: fail_source={fail_source}"));
    }
}

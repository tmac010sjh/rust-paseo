//! A failed anonymous overflow allocation must precede the durable append.
use paseo_daemon::dispatch::SessionDispatcher;
use serde_json::json;
use std::{path::PathBuf, process::Command};

const AGENT: &str = "00000000-0000-4000-8000-000000000022";
const CHILD: &str = "RP_3H_OVERFLOW_TEST_HOME";

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn failed_overflow_allocation_preserves_history_and_installed_view() {
    let Ok(path) = std::env::var(CHILD) else {
        let root = tempfile::tempdir().unwrap();
        let bad_temp = root.path().join("not-a-directory");
        std::fs::write(&bad_temp, "offline allocation failure").unwrap();
        // Only this isolated test process sees the unavailable temp directory.
        // No unsafe process-wide env mutation or global fault injection hook.
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "failed_overflow_allocation_preserves_history_and_installed_view",
                "--nocapture",
            ])
            .env(CHILD, root.path().join("home"))
            .env("TMPDIR", bad_temp)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };
    let home = PathBuf::from(path);
    let dispatcher = SessionDispatcher::open(&home).await.unwrap();
    let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":home}})).await;
    assert_eq!(created["type"], "agent.create.response", "{created}");
    let history = home.join(format!("timelines/{AGENT}.jsonl"));
    for seq in 1..=250 {
        let before = std::fs::metadata(&history).ok().map(|m| m.len());
        let reply = dispatcher.dispatch(json!({"type":"agent.timeline.append.request","requestId":format!("append-{seq}"),"agentId":AGENT,"item":{"type":"plugin","id":format!("m-{seq}"),"kind":"overflow-fixture","version":1,"data":{"text":"x".repeat(24000)}}})).await;
        if reply["type"] == "rpc_error" {
            assert!(
                seq > 100,
                "the failure must reach the overflow boundary: {reply}"
            );
            assert_eq!(std::fs::metadata(&history).ok().map(|m| m.len()), before);
            let first = dispatcher.dispatch(json!({"type":"fetch_agent_timeline_request","requestId":"first","agentId":AGENT,"direction":"after","cursor":{"epoch":"stale","seq":0},"limit":1})).await;
            assert_eq!(first["type"], "fetch_agent_timeline_response", "{first}");
            assert_eq!(first["payload"]["window"]["maxSeq"], seq - 1);
            let last = first["payload"]["entries"]
                .as_array()
                .unwrap()
                .last()
                .unwrap();
            assert_eq!(last["seqEnd"], seq - 1);
            // Small subsequent writes still use the original installed view.
            let next = dispatcher.dispatch(json!({"type":"agent.timeline.append.request","requestId":"small","agentId":AGENT,"item":{"type":"plugin","id":"small","kind":"overflow-fixture","version":1,"data":{"text":"fits"}}})).await;
            assert_eq!(next["payload"]["seq"], seq, "{next}");
            return;
        }
        assert_eq!(reply["payload"]["seq"], seq, "{reply}");
    }
    panic!("overflow was never exercised");
}

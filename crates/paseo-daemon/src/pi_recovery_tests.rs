//! Pi native identity and recovery admission (§59), offline stdio peers only.
use super::*;
use crate::{dispatch::SessionDispatcher, provider_runs::ProviderLaunchConfig};
use paseo_storage::TimelineRewindCut;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
use tokio::time::{sleep, timeout};

const AGENT: &str = "00000000-0000-4000-8000-000000000793";
const NATIVE: &str = "00000000-0000-4000-8000-000000000201";

struct Fixture {
    home: tempfile::TempDir,
    config: ProviderLaunchConfig,
}
impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("pi-peer");
        fs::write(&binary, r#"#!/usr/bin/python3
import json, os, sys, uuid
from pathlib import Path
file = Path(sys.argv[sys.argv.index('--session') + 1])
log = Path(sys.argv[0]).parent / 'peer.jsonl'
def record(value):
    with log.open('a') as out: out.write(json.dumps(value)+'\n')
def emit(value): print(json.dumps(value),flush=True)
record({'kind':'spawn','pid':os.getpid()})
for line in sys.stdin:
    cmd=json.loads(line)
    if cmd['type']=='get_state':
        header=json.loads(file.read_text().splitlines()[0])
        hold = file.stem == os.environ.get('HOLD_REWIND_AGENT')
        if hold:
            import fcntl, time
            txn = (log.parent / 'timelines' / (file.stem + '.txn.lock')).open()
            fcntl.flock(txn, fcntl.LOCK_EX)
        emit({'type':'response','id':cmd['id'],'success':True,'data':{'sessionId':header['id']}})
        if hold:
            (log.parent / 'locked').touch()
            deadline = time.monotonic() + 10
            while not (log.parent / 'release').exists() and time.monotonic() < deadline:
                time.sleep(.01)
            txn.close()
    elif cmd['type']=='prompt':
        record({'kind':'prompt','message':cmd['message']})
        entry=str(uuid.uuid4())
        rows=[json.loads(s) for s in file.read_text().splitlines() if s.strip()]
        parent=rows[-1].get('id') if len(rows)>1 else None
        with file.open('a') as out: out.write(json.dumps({'type':'message','id':entry,'parentId':parent,'message':{'role':'user','content':cmd['message']}})+'\n')
        record({'kind':'identity','entry':entry})
        emit({'type':'extension_ui_request','method':'notify','message':'paseo_submitted_user_entry '+json.dumps({'id':entry})})
        emit({'type':'response','id':cmd['id'],'success':True,'data':{'agentInvoked':True}})
        emit({'type':'message_update','assistantMessageEvent':{'type':'text_delta','delta':'offline'}})
        emit({'type':'agent_end','willRetry':False,'messages':[]})
        emit({'type':'agent_settled'})
    else:
        record({'kind':'other','type':cmd['type']})
        emit({'type':'response','id':cmd['id'],'success':True,'data':{}})
"#).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let config = ProviderLaunchConfig {
            pi: binary,
            max_processes: 1,
            startup_timeout: Duration::from_secs(3),
            shutdown_timeout: Duration::from_millis(100),
            ..Default::default()
        };
        Self { home, config }
    }
    async fn open(&self) -> Arc<SessionDispatcher> {
        SessionDispatcher::open_with_providers(self.home.path(), self.config.clone())
            .await
            .unwrap()
    }
    fn file(&self) -> PathBuf {
        crate::pi_sessions::default_file(self.home.path(), AGENT)
    }
    fn native(&self, prompts: &[&str]) -> Vec<u8> {
        let mut rows =
            vec![json!({"type":"session","version":3,"id":NATIVE,"cwd":self.home.path()})];
        for (i, prompt) in prompts.iter().enumerate() {
            rows.push(json!({"type":"message","id":prompt,"parentId":i.checked_sub(1).map(|n| prompts[n]),"message":{"role":"user","content":"same text"}}));
        }
        let data = rows
            .iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>()
            .into_bytes();
        fs::write(self.file(), &data).unwrap();
        data
    }
    async fn seed(&self) {
        let dispatcher = self.open().await;
        let response=dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":self.home.path()}})).await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        fs::create_dir_all(self.file().parent().unwrap()).unwrap();
        self.native(&["native-a", "native-b", "native-c"]);
        let persistence = json!({"provider":"pi","native_id":NATIVE,"nativeHandle":self.file(),"cwd":self.home.path()});
        dispatcher
            .storage()
            .agents
            .update(AGENT, move |record| {
                record.extra.insert("providerResume".into(), persistence);
                Ok(())
            })
            .await
            .unwrap();
        let timeline = dispatcher.timeline_for_test();
        for id in ["a", "b", "c"] {
            timeline.publish(AGENT,json!({"type":"timeline","provider":"pi","turnId":id,"providerMessageId":format!("native-{id}"),"item":{"type":"user_message","messageId":id,"text":"same text"}})).await.unwrap();
        }
        timeline
            .storage
            .timelines
            .begin_rewind(AGENT, "pending", "c")
            .await
            .unwrap();
        dispatcher.shutdown().await;
    }
    fn logs(&self) -> Vec<Value> {
        fs::read_to_string(self.home.path().join("peer.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect()
    }
    fn source(&self) -> Vec<u8> {
        fs::read(self.home.path().join(format!("timelines/{AGENT}.jsonl"))).unwrap()
    }
    fn reaped(&self) {
        for row in self.logs().iter().filter(|r| r["kind"] == "spawn") {
            assert_eq!(
                unsafe { libc::kill(row["pid"].as_i64().unwrap() as i32, 0) },
                -1
            );
        }
    }
}
fn request(id: &str) -> Value {
    json!({"agentId":AGENT,"messageId":id,"text":"same text"})
}
async fn idle(dispatcher: &SessionDispatcher) {
    timeout(Duration::from_secs(5), async {
        while dispatcher.storage().agents.get(AGENT).unwrap().last_status == "running" {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        dispatcher.storage().agents.get(AGENT).unwrap().last_status,
        "idle"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_ready_waiting_for_rewind_does_not_block_another_send() {
    let mut f = Fixture::new();
    f.config.max_processes = 32;
    f.config.max_starting_processes = 1;
    f.config
        .env
        .insert("HOLD_REWIND_AGENT".into(), AGENT.into());
    f.seed().await;
    let dispatcher = f.open().await;
    let other = uuid::Uuid::new_v4().to_string();
    let created = dispatcher
        .dispatch(json!({"type":"agent.create.request","requestId":"other",
        "agentId":other,"config":{"provider":"pi","cwd":f.home.path()}}))
        .await;
    assert_eq!(created["type"], "agent.create.response");
    let header = json!({"type":"session","version":3,"id":uuid::Uuid::new_v4().to_string(),"cwd":f.home.path()});
    fs::write(
        crate::pi_sessions::default_file(f.home.path(), &other),
        format!("{header}\n"),
    )
    .unwrap();
    let runs = dispatcher.provider_runs();
    let (_, processes, startups, _) = runs.catalog_launch();
    let recovery = request("recovery");
    let (resumed, independent) = timeout(Duration::from_secs(8), async {
        tokio::join!(runs.send(&recovery), async {
            // The first peer locks its timeline after preflight, just before
            // get_state replies. Only the post-ready control read can block.
            while !f.home.path().join("locked").exists() {
                sleep(Duration::from_millis(5)).await;
            }
            let sent = runs
                .send(&json!({"agentId":other,"text":"independent"}))
                .await;
            fs::write(f.home.path().join("release"), b"ready").unwrap();
            sent
        })
    })
    .await
    .unwrap();
    dispatcher.shutdown().await;
    f.reaped();
    independent.expect("Pi startup permit retained across rewind");
    resumed.unwrap();
    let prompts: Vec<_> = f
        .logs()
        .into_iter()
        .filter(|r| r["kind"] == "prompt")
        .map(|r| r["message"].clone())
        .collect();
    assert_eq!(prompts, ["independent", "same text"]);
    assert!(
        dispatcher
            .storage()
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .rewind
            .is_none()
    );
    assert_eq!(startups.available_permits(), 1);
    assert_eq!(processes.available_permits(), 32);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_unknown_recovery_preserves_receipts_then_reuses_the_single_process_budget() {
    for fault in [
        "empty",
        "divergent",
        "duplicate",
        "missing-parent",
        "broken-json",
        "bad-user",
        "legacy-v1",
        "legacy-v2",
        "cycle",
    ] {
        let f = Fixture::new();
        f.seed().await;
        match fault {
            "empty" => {
                f.native(&[]);
            }
            "divergent" => {
                f.native(&["native-a", "foreign"]);
            }
            "duplicate" => {
                f.native(&["native-a", "native-a"]);
            }
            "missing-parent" => {
                f.native(&["native-a"]);
                let mut s = fs::read_to_string(f.file()).unwrap();
                s = s.replace("\"parentId\":null", "\"parentId\":\"missing\"");
                fs::write(f.file(), s).unwrap();
            }
            "broken-json" => {
                f.native(&["native-a"]);
                use std::io::Write;
                fs::OpenOptions::new()
                    .append(true)
                    .open(f.file())
                    .unwrap()
                    .write_all(b"{broken\n")
                    .unwrap();
            }
            "bad-user" => {
                f.native(&["native-a"]);
                let s = fs::read_to_string(f.file())
                    .unwrap()
                    .replace("\"content\":\"same text\"", "\"content\":42");
                fs::write(f.file(), s).unwrap();
            }
            "legacy-v1" | "legacy-v2" => {
                f.native(&["native-a"]);
                let version = if fault == "legacy-v1" { 1 } else { 2 };
                let s = fs::read_to_string(f.file())
                    .unwrap()
                    .replace("\"version\":3", &format!("\"version\":{version}"));
                fs::write(f.file(), s).unwrap();
            }
            "cycle" => {
                f.native(&["native-a", "native-b"]);
                let s = fs::read_to_string(f.file())
                    .unwrap()
                    .replace("\"parentId\":null", "\"parentId\":\"native-b\"");
                fs::write(f.file(), s).unwrap();
            }
            _ => unreachable!(),
        }
        let preflight_reject = !matches!(fault, "empty" | "divergent");
        let native = fs::read(f.file()).unwrap();
        let dispatcher = f.open().await;
        let timeline = dispatcher.timeline_for_test();
        let before = timeline.storage.timelines.control(AGENT).await.unwrap();
        let source = f.source();
        let error = dispatcher
            .provider_runs()
            .send(&request("new"))
            .await
            .unwrap_err();
        assert_eq!(error.code, "CONFLICT", "{fault}");
        assert_eq!(error.message, "Agent history operation is pending");
        f.reaped();
        assert_eq!(f.source(), source);
        assert_eq!(fs::read(f.file()).unwrap(), native);
        assert_eq!(
            timeline.storage.timelines.control(AGENT).await.unwrap(),
            before
        );
        assert!(f.logs().iter().all(|r| r["kind"] != "prompt"));
        assert_eq!(
            f.logs().iter().filter(|r| r["kind"] == "spawn").count(),
            usize::from(!preflight_reject),
            "{fault}: malformed/legacy evidence must be rejected before native load"
        );
        f.native(&["native-a"]);
        dispatcher
            .provider_runs()
            .send(&request("new"))
            .await
            .unwrap();
        idle(&dispatcher).await;
        let after = timeline.storage.timelines.control(AGENT).await.unwrap();
        assert!(after.rewind.is_none());
        assert_eq!(after.retirements.len(), 1);
        assert_eq!(after.retirements[0].retire_from_seq, 2);
        let logs = f.logs();
        assert_eq!(
            logs.iter().filter(|r| r["kind"] == "spawn").count(),
            1 + usize::from(!preflight_reject),
            "{fault}"
        );
        assert_eq!(logs.iter().filter(|r| r["kind"] == "prompt").count(), 1);
        assert!(f.source().starts_with(&source));
        dispatcher.shutdown().await;
        f.reaped();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_known_cut_skips_history_and_stays_settled_after_dispatcher_restart() {
    for (cut, boundary) in [
        (TimelineRewindCut::AtTarget {}, 3),
        (
            TimelineRewindCut::After {
                retained_message_id: Some("native-a".into()),
            },
            2,
        ),
        (
            TimelineRewindCut::After {
                retained_message_id: None,
            },
            1,
        ),
    ] {
        let f = Fixture::new();
        f.seed().await;
        let dispatcher = f.open().await;
        dispatcher
            .storage()
            .timelines
            .record_rewind_cut(AGENT, "pending", cut)
            .await
            .unwrap();
        // A valid header and divergent branch would be unknown if history was read.
        f.native(&["foreign"]);
        dispatcher
            .provider_runs()
            .send(&request("first"))
            .await
            .unwrap();
        idle(&dispatcher).await;
        let first = dispatcher.storage().timelines.control(AGENT).await.unwrap();
        assert!(first.rewind.is_none());
        assert_eq!(first.retirements.len(), 1);
        assert_eq!(first.retirements[0].retire_from_seq, boundary);
        dispatcher.shutdown().await;
        f.reaped();
        let dispatcher = f.open().await;
        dispatcher
            .provider_runs()
            .send(&request("second"))
            .await
            .unwrap();
        idle(&dispatcher).await;
        let second = dispatcher.storage().timelines.control(AGENT).await.unwrap();
        assert_eq!(first.retirements, second.retirements);
        let logs = f.logs();
        assert_eq!(logs.iter().filter(|r| r["kind"] == "prompt").count(), 2);
        assert!(
            logs.iter()
                .filter(|r| r["kind"] == "other")
                .all(|r| matches!(r["type"].as_str(), Some("clear_queue" | "abort")))
        );
        dispatcher.shutdown().await;
        f.reaped();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_unchanged_history_and_repeated_text_bind_each_receipt_to_exact_native_entry() {
    let f = Fixture::new();
    f.seed().await;
    let source = f.source();
    let dispatcher = f.open().await;
    for receipt in ["first", "second"] {
        dispatcher
            .provider_runs()
            .send(&request(receipt))
            .await
            .unwrap();
        idle(&dispatcher).await;
    }
    let control = dispatcher.storage().timelines.control(AGENT).await.unwrap();
    assert!(control.rewind.is_none());
    assert!(control.retirements.is_empty());
    let manifest = dispatcher
        .storage()
        .timelines
        .snapshot(AGENT)
        .await
        .unwrap();
    let mut users = Vec::new();
    manifest
        .scan(|row| {
            if row.entry.item["type"] == "user_message" {
                users.push(serde_json::to_value(row).unwrap());
            }
            Ok(())
        })
        .unwrap();
    let native = f
        .logs()
        .into_iter()
        .filter(|r| r["kind"] == "identity")
        .collect::<Vec<_>>();
    assert_eq!(native.len(), 2);
    assert_ne!(native[0]["entry"], native[1]["entry"]);
    for (n, receipt) in ["first", "second"].into_iter().enumerate() {
        let row = users
            .iter()
            .find(|r| r["item"]["clientMessageId"] == receipt)
            .unwrap();
        assert_eq!(row["providerMessageId"], native[n]["entry"]);
        assert_eq!(row["item"]["messageId"], receipt);
    }
    assert!(f.source().starts_with(&source));
    dispatcher.shutdown().await;
    f.reaped();
}

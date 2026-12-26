use std::{
    env, fs,
    io::{self, Read, Write},
    path::Path,
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use paseo_storage::{
    WorkspaceLabelColor as Color, WorkspaceLabelDefinition as Label, WorkspaceLabelStore,
    write_json_atomic,
};
use serde_json::{Value, json};

const ROLE: &str = "PASEO_TEST_LABEL_PROCESS_ROLE";
const TARGETS: [&str; 2] = ["Release", "RELEASE"];
const WORKSPACES: &str = "projects/workspaces.json";
const JOURNAL: &str = "projects/workspace-labels.transaction.json";

fn originals() -> [Label; 2] {
    [("Alpha", Color::Sky), ("Beta", Color::Orange)].map(|(name, color)| Label {
        name: name.into(),
        color,
    })
}

// Compare whole arrays so duplicates cannot disappear through set conversion.
fn check_disk(home: &Path, mut expected: [Label; 2]) -> Vec<Label> {
    let catalog: Vec<Label> =
        serde_json::from_slice(&fs::read(home.join("projects/workspace-labels.json")).unwrap())
            .unwrap();
    let mut sorted = catalog.clone();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    expected.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(sorted, expected);

    let [row]: [Value; 1] =
        serde_json::from_slice(&fs::read(home.join(WORKSPACES)).unwrap()).unwrap();
    assert_eq!(row["workspaceId"], "shared");
    let mut names: Vec<String> = serde_json::from_value(row["labels"].clone()).unwrap();
    names.sort();
    assert_eq!(names, expected.map(|label| label.name));
    assert!(!home.join(JOURNAL).try_exists().unwrap());
    catalog
}

fn ready(id: usize, phase: &str) {
    fs::File::create_new(format!("{phase}-{id}.ready")).unwrap();
    // Each round consumes one byte. EOF also releases the child if the parent dies.
    io::stdin().read_exact(&mut [0]).unwrap();
}

async fn write_labels(id: usize) {
    let store = WorkspaceLabelStore::open(".").await.unwrap();
    let label = &originals()[id];
    ready(id, "assign");
    let assigned = store
        .set_assignment("shared", label.clone(), true)
        .await
        .unwrap();
    assert_eq!(&assigned.label, label);
    assert!(assigned.workspace_labels.contains(&label.name));

    ready(id, "rename");
    let outcome = match store.update(&label.name, Some(TARGETS[id]), None).await {
        Ok(edit) => {
            assert_eq!(edit.affected_workspace_count, 1);
            assert_eq!(edit.label.name, TARGETS[id]);
            assert_eq!(edit.label.color, label.color);
            "ok"
        }
        Err(error) => error.code(),
    };
    fs::write(format!("result-{id}"), outcome).unwrap();
}

async fn verify_reopen() {
    let results = [0, 1].map(|id| fs::read_to_string(format!("result-{id}")).unwrap());
    let winner = match results.each_ref().map(String::as_str) {
        ["ok", "label_name_taken"] => 0,
        ["label_name_taken", "ok"] => 1,
        _ => panic!("unexpected rename outcomes: {results:?}"),
    };
    let mut expected = originals();
    expected[winner].name = TARGETS[winner].into();

    // Opening the store can clean up a committed journal. Check before recovery too.
    assert!(!Path::new(JOURNAL).try_exists().unwrap());
    let store = WorkspaceLabelStore::open(".").await.unwrap();
    assert_eq!(
        store.list().await.unwrap(),
        check_disk(Path::new("."), expected)
    );
    fs::File::create_new("verified").unwrap();
}

struct Process(Child);

impl Process {
    fn spawn(home: &Path, role: &str) -> Self {
        Self(
            Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "concurrent_label_edits_across_processes",
                    "--nocapture",
                ])
                .current_dir(home)
                .env("HOME", home)
                .env(ROLE, role)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    fn wait_for(&mut self, ready: Option<&Path>) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert!(
                    ready.is_none() && status.success(),
                    "child exited with {status} waiting for {ready:?}"
                );
                return;
            }
            if ready.is_some_and(|path| path.try_exists().unwrap()) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "child {} timed out waiting for {ready:?}",
                self.0.id()
            );
            thread::sleep(Duration::from_millis(2));
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Reap every child even on timeout, failed assertions or a failed sibling spawn.
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[tokio::test]
async fn concurrent_label_edits_across_processes() {
    if let Ok(role) = env::var(ROLE) {
        assert_eq!(
            env::current_dir().unwrap(),
            fs::canonicalize(env::var_os("HOME").unwrap()).unwrap()
        );
        return match role.as_str() {
            "verify" => verify_reopen().await,
            "0" | "1" => write_labels(role.parse().unwrap()).await,
            _ => panic!("invalid child role"),
        };
    }

    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    write_json_atomic(
        &home.join(WORKSPACES),
        &json!([{
            "workspaceId": "shared", "updatedAt": "2026-01-02T03:04:05.000Z"
        }]),
    )
    .unwrap();

    let mut writers = ["0", "1"].map(|role| Process::spawn(home, role));
    for phase in ["assign", "rename"] {
        for (id, writer) in writers.iter_mut().enumerate() {
            writer.wait_for(Some(&home.join(format!("{phase}-{id}.ready"))));
        }
        if phase == "rename" {
            check_disk(home, originals());
        }
        for writer in &mut writers {
            writer.0.stdin.as_mut().unwrap().write_all(&[1]).unwrap();
        }
    }
    for mut writer in writers {
        writer.wait_for(None);
    }
    Process::spawn(home, "verify").wait_for(None);
    assert!(home.join("verified").try_exists().unwrap());
}

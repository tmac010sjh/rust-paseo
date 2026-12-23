use std::{fs, path::PathBuf};

use paseo_storage::{
    WorkspaceLabelColor as Color, WorkspaceLabelDefinition as Label, WorkspaceLabelStore,
    write_json_atomic,
};
use serde_json::{Value, json};
use tempfile::TempDir;

const CATALOG: &str = "workspace-labels.json";
const WORKSPACES: &str = "workspaces.json";
const JOURNAL: &str = "workspace-labels.transaction.json";
const START: &str = "2026-01-02T03:04:05.000Z";

struct Home(TempDir);

impl Home {
    fn new() -> Self {
        let home = Self(tempfile::tempdir().unwrap());
        let rows: Vec<_> = ["one", "two"]
            .map(|id| {
                json!({
                    "workspaceId": id, "projectId": "project", "kind": "directory",
                    "displayName": id, "cwd": home.0.path().join(id), "title": null,
                    "createdAt": START, "updatedAt": START, "archivedAt": null,
                    "metadata": {"plugin": {"nested": [true, id]}}
                })
            })
            .into();
        home.write(WORKSPACES, json!(rows));
        home
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join("projects").join(name)
    }

    fn write(&self, name: &str, value: Value) {
        write_json_atomic(&self.path(name), &value).unwrap();
    }

    fn read(&self, name: &str) -> Value {
        serde_json::from_slice(&fs::read(self.path(name)).unwrap()).unwrap()
    }

    fn files(&self) -> [Vec<u8>; 2] {
        [CATALOG, WORKSPACES].map(|name| fs::read(self.path(name)).unwrap())
    }

    async fn open(&self) -> WorkspaceLabelStore {
        WorkspaceLabelStore::open(self.0.path()).await.unwrap()
    }
}

fn label(name: &str, color: Color) -> Label {
    Label {
        name: name.into(),
        color,
    }
}

#[tokio::test]
async fn assignments_are_idempotent_and_keep_the_original_definition() {
    let home = Home::new();
    let original = home.read(WORKSPACES);
    let store = home.open().await;
    assert!(store.list().await.unwrap().is_empty());
    let first = label("Release Plan", Color::Sky);
    let variant = label("\u{feff}RELEASE\t\nplan  ", Color::Red);
    let absent = store
        .set_assignment("one", variant.clone(), false)
        .await
        .unwrap();
    assert_eq!(absent.label, label("RELEASE plan", Color::Red));
    assert!(absent.workspace_labels.is_empty());
    assert!(!home.path(CATALOG).exists());
    assert_eq!(home.read(WORKSPACES), original);

    let assigned = store
        .set_assignment("one", label(" Release\u{a0} Plan ", Color::Sky), true)
        .await
        .unwrap();
    assert_eq!(assigned.label, first);
    assert_eq!(assigned.workspace_labels, ["Release Plan"]);
    let before = home.files();
    assert_eq!(
        store
            .set_assignment("one", variant.clone(), true)
            .await
            .unwrap(),
        assigned
    );
    assert_eq!(home.files(), before);
    assert_eq!(
        store
            .set_assignment("two", variant.clone(), true)
            .await
            .unwrap(),
        assigned
    );
    assert_eq!(
        home.read(CATALOG),
        json!([{"name":"Release Plan","color":"sky"}])
    );
    let rows = home.read(WORKSPACES);
    for i in 0..2 {
        assert_eq!(rows[i]["labels"], json!(["Release Plan"]));
        assert_eq!(rows[i]["metadata"], original[i]["metadata"]);
        assert_ne!(rows[i]["updatedAt"], START);
        let updated = rows[i]["updatedAt"].as_str().unwrap();
        assert_eq!(updated.len(), 24);
        assert!(updated.ends_with('Z'));
    }
    let removed = store
        .set_assignment("one", variant.clone(), false)
        .await
        .unwrap();
    assert_eq!(removed.label, first);
    assert!(removed.workspace_labels.is_empty());
    let before = home.files();
    assert_eq!(
        store.set_assignment("one", variant, false).await.unwrap(),
        removed
    );
    assert_eq!(home.files(), before);
    let after = home.read(WORKSPACES);
    assert!(after[0].get("labels").is_none());
    assert_eq!(after[1], rows[1]);
    assert!(!home.path(JOURNAL).exists());
    let reopened = home.open().await;
    assert_eq!(reopened.list().await.unwrap(), [first]);
    assert_eq!(
        reopened
            .count_affected_workspaces("release PLAN")
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn edit_conflicts_are_atomic_and_delete_includes_archived_workspaces() {
    let home = Home::new();
    let mut rows = home.read(WORKSPACES);
    rows[0]["labels"] = json!(["Release Plan", "Other"]);
    rows[1]["labels"] = json!(["RELEASE\tPlan"]);
    rows[1]["archivedAt"] = json!(START);
    home.write(WORKSPACES, rows.clone());
    home.write(
        CATALOG,
        json!([
            label("Release Plan", Color::Sky),
            label("Other", Color::Pink)
        ]),
    );
    let store = home.open().await;
    let before = home.files();
    for id in ["two", "missing"] {
        assert_eq!(
            store
                .set_assignment(id, label("X", Color::Blue), true)
                .await
                .unwrap_err()
                .code(),
            "workspace_not_found"
        );
    }
    assert_eq!(
        store
            .update("Release plan", Some("  oTHER "), Some(Color::Orange))
            .await
            .unwrap_err()
            .code(),
        "label_name_taken"
    );
    assert_eq!(
        store
            .update("missing", None, None)
            .await
            .unwrap_err()
            .code(),
        "label_not_found"
    );
    for error in [
        store
            .update("Other", Some(" \t\u{feff}"), Some(Color::Blue))
            .await
            .unwrap_err(),
        store
            .set_assignment("one", label("\u{2028}", Color::Blue), true)
            .await
            .unwrap_err(),
        store.delete(" ").await.unwrap_err(),
        store.count_affected_workspaces("").await.unwrap_err(),
    ] {
        assert_eq!(error.code(), "label_name_empty");
    }
    assert_eq!(
        store
            .update("other", Some("Other"), Some(Color::Pink))
            .await
            .unwrap()
            .affected_workspace_count,
        0
    );
    assert_eq!(home.files(), before);
    assert!(!home.path(JOURNAL).exists());

    let recolored = store
        .update("other", None, Some(Color::Teal))
        .await
        .unwrap();
    assert_eq!(recolored.affected_workspace_count, 0);
    assert_eq!(recolored.label, label("Other", Color::Teal));
    assert_eq!(home.files()[1], before[1]);
    let case_only = store
        .update("Release plan", Some("RELEASE PLAN"), None)
        .await
        .unwrap();
    assert_eq!(case_only.affected_workspace_count, 2);
    assert_eq!(case_only.label, label("RELEASE PLAN", Color::Sky));
    let renamed = store
        .update("Release plan", Some("  New\n name "), Some(Color::Indigo))
        .await
        .unwrap();
    assert_eq!(renamed.affected_workspace_count, 2);
    assert_eq!(renamed.label, label("New name", Color::Indigo));
    let after = home.read(WORKSPACES);
    assert_eq!(after[0]["labels"], json!(["New name", "Other"]));
    assert_eq!(after[1]["labels"], json!(["New name"]));
    assert_eq!(after[0]["updatedAt"], after[1]["updatedAt"]);
    assert_eq!(after[1]["archivedAt"], START);
    assert_eq!(after[1]["metadata"], rows[1]["metadata"]);
    let store = home.open().await;
    let checkpoint = home.files();
    assert_eq!(
        store.list().await.unwrap(),
        [renamed.label, recolored.label.clone()]
    );
    assert_eq!(
        store
            .count_affected_workspaces("release plan")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store.count_affected_workspaces("new   NAME").await.unwrap(),
        2
    );
    assert_eq!(home.files(), checkpoint);
    assert_eq!(store.delete("NEW name").await.unwrap(), 2);
    let checkpoint = home.files();
    assert_eq!(store.delete("new name").await.unwrap(), 0);
    assert_eq!(home.files(), checkpoint);
    let after = home.read(WORKSPACES);
    assert_eq!(after[0]["labels"], json!(["Other"]));
    assert!(after[1].get("labels").is_none());
    assert_eq!(home.open().await.list().await.unwrap(), [recolored.label]);
    assert!(!home.path(JOURNAL).exists());
}

#[tokio::test]
async fn preview_counts_rows_even_for_legacy_duplicates_and_missing_definitions() {
    let home = Home::new();
    let mut rows = home.read(WORKSPACES);
    rows[0]["labels"] = json!(["Task", " TASK ", "orphan"]);
    rows[1]["labels"] = json!(["task"]);
    home.write(WORKSPACES, rows);
    home.write(CATALOG, json!([label("Task", Color::Red)]));
    let store = home.open().await;
    let before = home.files();
    assert_eq!(store.count_affected_workspaces("orphan").await.unwrap(), 1);
    assert_eq!(store.delete("orphan").await.unwrap(), 0);
    assert_eq!(store.count_affected_workspaces("task").await.unwrap(), 2);
    assert_eq!(home.files(), before);
    assert_eq!(store.delete("Task").await.unwrap(), 2);
    assert_eq!(home.read(WORKSPACES)[0]["labels"], json!(["orphan"]));
    assert!(home.read(WORKSPACES)[1].get("labels").is_none());
    assert_eq!(home.read(CATALOG), json!([]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_independent_handles_and_clones_do_not_lose_assignments_or_merge_edits() {
    use std::{collections::BTreeSet, sync::Arc};
    use tokio::{sync::Barrier, task::JoinSet};

    let home = Home::new();
    let left = home.open().await;
    let right = home.open().await;
    let start = Arc::new(Barrier::new(16));
    let mut tasks = JoinSet::new();
    for i in 0..8 {
        for (id, handle) in [("one", &left), ("two", &right)] {
            let start = start.clone();
            let handle = handle.clone();
            tasks.spawn(async move {
                start.wait().await;
                handle
                    .set_assignment(id, label(&format!("L{i}"), Color::Blue), true)
                    .await
                    .unwrap();
            });
        }
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    let (a, b) = tokio::join!(
        left.update("L0", Some("Target"), Some(Color::Emerald)),
        right.update("L1", Some("target"), Some(Color::Amber)),
    );
    let (winner, loser, old) = match (a, b) {
        (Ok(result), Err(error)) => (result, error, "L1"),
        (Err(error), Ok(result)) => (result, error, "L0"),
        outcome => panic!("expected one winning edit, got {outcome:?}"),
    };
    assert_eq!(loser.code(), "label_name_taken");
    assert_eq!(winner.affected_workspace_count, 2);
    let mut expected: BTreeSet<_> = (2..8).map(|i| format!("L{i}")).collect();
    expected.insert(old.into());
    expected.insert(winner.label.name.clone());
    let catalog = home.open().await.list().await.unwrap();
    assert_eq!(left.list().await.unwrap(), catalog);
    assert_eq!(right.list().await.unwrap(), catalog);
    assert_eq!(catalog.len(), 8);
    assert!(catalog.contains(&winner.label));
    assert!(catalog.contains(&label(old, Color::Blue)));
    assert_eq!(
        catalog
            .into_iter()
            .map(|label| label.name)
            .collect::<BTreeSet<_>>(),
        expected
    );
    for row in home.read(WORKSPACES).as_array().unwrap() {
        let names: Vec<String> = serde_json::from_value(row["labels"].clone()).unwrap();
        assert_eq!(names.len(), 8);
        assert_eq!(names.into_iter().collect::<BTreeSet<_>>(), expected);
    }
    assert!(!home.path(JOURNAL).exists());
}

fn interrupted_edit(phase: &str) -> Value {
    // v0.21 keeps only the changed label fields, not whole workspace rows.
    json!({
        "phase": phase,
        "beforeLabels": [{"name":"Old", "color":"sky"}],
        "afterLabels": [{"name":"New", "color":"pink"}],
        "beforeWorkspaces": [
            {"workspaceId":"one", "labels":["Old"], "updatedAt":START},
            {"workspaceId":"two", "labels":["Old"], "updatedAt":START}
        ],
        "afterWorkspaces": [
            {"workspaceId":"one", "labels":["New"], "updatedAt":"2026-02-01T00:00:00.000Z"},
            {"workspaceId":"two", "labels":["New"], "updatedAt":"2026-02-01T00:00:00.000Z"}
        ]
    })
}

#[tokio::test]
async fn prepared_recovery_undoes_catalog_or_both_files_and_preserves_other_fields() {
    for workspace_written in [false, true] {
        let home = Home::new();
        let marker = interrupted_edit("prepared");
        home.write(JOURNAL, marker.clone());
        home.write(CATALOG, marker["afterLabels"].clone());
        let mut expected = home.read(WORKSPACES);
        let mut current = expected.clone();
        for i in 0..2 {
            expected[i]["labels"] = json!(["Old"]);
            let image = if workspace_written {
                "afterWorkspaces"
            } else {
                "beforeWorkspaces"
            };
            current[i]["labels"] = marker[image][i]["labels"].clone();
            current[i]["updatedAt"] = marker[image][i]["updatedAt"].clone();
        }
        home.write(WORKSPACES, current);
        let store = home.open().await;
        assert_eq!(store.list().await.unwrap(), [label("Old", Color::Sky)]);
        assert_eq!(home.read(WORKSPACES), expected);
        assert_eq!(home.read(CATALOG), marker["beforeLabels"]);
        assert!(!home.path(JOURNAL).exists());
        assert_eq!(
            home.open()
                .await
                .count_affected_workspaces("Old")
                .await
                .unwrap(),
            2
        );
    }
}

#[tokio::test]
async fn prepared_assignment_restores_omitted_labels_and_never_resurrects_a_removed_workspace() {
    let home = Home::new();
    let mut marker = interrupted_edit("prepared");
    marker["beforeLabels"] = json!([]);
    for row in marker["beforeWorkspaces"].as_array_mut().unwrap() {
        row.as_object_mut().unwrap().remove("labels");
    }
    let mut rows = home.read(WORKSPACES);
    rows.as_array_mut().unwrap().pop();
    rows[0]["labels"] = json!(["New"]);
    rows[0]["updatedAt"] = marker["afterWorkspaces"][0]["updatedAt"].clone();
    home.write(WORKSPACES, rows);
    home.write(CATALOG, marker["afterLabels"].clone());
    home.write(JOURNAL, marker);
    assert!(home.open().await.list().await.unwrap().is_empty());
    let rows = home.read(WORKSPACES);
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert!(rows[0].get("labels").is_none());
    assert_eq!(rows[0]["updatedAt"], START);
    assert!(!home.path(JOURNAL).exists());
}

#[tokio::test]
async fn committed_recovery_only_cleans_up_even_after_later_mutations() {
    let home = Home::new();
    let mut rows = home.read(WORKSPACES);
    rows[1]["labels"] = json!(["Later"]);
    home.write(WORKSPACES, rows);
    home.write(CATALOG, json!([label("Later", Color::Violet)]));
    home.write(JOURNAL, interrupted_edit("committed"));
    let before = home.files();
    let reopened = home.open().await;
    assert_eq!(
        reopened.list().await.unwrap(),
        [label("Later", Color::Violet)]
    );
    assert_eq!(
        reopened.count_affected_workspaces("Later").await.unwrap(),
        1
    );
    assert_eq!(home.files(), before);
    assert!(!home.path(JOURNAL).exists());
}

#[tokio::test]
async fn malformed_files_are_not_replaced_or_treated_as_empty() {
    let home = Home::new();
    let store = home.open().await;
    home.write(CATALOG, json!([{"name":"Task", "color":"not-a-color"}]));
    let before = home.files();
    assert!(WorkspaceLabelStore::open(home.0.path()).await.is_err());
    assert!(store.delete("Task").await.is_err());
    assert_eq!(home.files(), before);
    home.write(CATALOG, json!([label("Task", Color::Orange)]));
    let rows = home.read(WORKSPACES);
    let mut invalid = rows.clone();
    invalid[0]["labels"] = Value::Null;
    home.write(WORKSPACES, invalid);
    let before = home.files();
    assert!(store.delete("Task").await.is_err());
    assert_eq!(home.files(), before);
    home.write(WORKSPACES, rows);
    let marker = json!({"phase":"prepared","beforeLabels":[]});
    home.write(JOURNAL, marker.clone());
    let before = home.files();
    assert!(WorkspaceLabelStore::open(home.0.path()).await.is_err());
    assert!(store.delete("Task").await.is_err());
    assert_eq!(home.files(), before);
    assert_eq!(home.read(JOURNAL), marker);
}

#[cfg(unix)]
#[tokio::test]
async fn failed_workspace_write_rolls_back_an_already_written_catalog() {
    use paseo_storage::{StorageError, WorkspaceLabelError};
    use std::process::Command;

    // Keep the file-size limit and signal disposition confined to this test's
    // own subprocess. Real writes succeed for the journal and catalog, but fail
    // with EFBIG for workspaces.json because plugin metadata is not journaled.
    const CHILD: &str = "PASEO_WORKSPACE_LABEL_LIMIT_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "failed_workspace_write_rolls_back_an_already_written_catalog",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }
    let home = Home::new();
    let mut rows = home.read(WORKSPACES);
    rows[0]["metadata"]["plugin"]["large"] = json!("x".repeat(32768));
    rows[0]["labels"] = json!(["Old"]);
    rows[1]["labels"] = json!(["Old"]);
    home.write(WORKSPACES, rows);
    home.write(CATALOG, json!([label("Old", Color::Sky)]));
    let before = home.files();
    let limit = libc::rlimit {
        rlim_cur: 8192,
        rlim_max: 8192,
    };
    // SAFETY: only the disposable child changes its own limits and ignores
    // SIGXFSZ. The kernel reads a fully initialized limit for this call.
    unsafe {
        assert_ne!(libc::signal(libc::SIGXFSZ, libc::SIG_IGN), libc::SIG_ERR);
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &limit), 0);
    }
    let store = home.open().await;
    let error = store
        .update("Old", Some("New"), Some(Color::Pink))
        .await
        .unwrap_err();
    // tempfile wraps the OS error with a path, preserving its kind but not raw_os_error().
    let WorkspaceLabelError::Storage(StorageError::Io(io)) = error else {
        panic!("expected a workspace write failure, got {error:?}");
    };
    assert_eq!(io.kind(), std::io::ErrorKind::FileTooLarge);
    assert_eq!(home.files(), before);
    assert!(!home.path(JOURNAL).exists());
    assert!(fs::read_dir(home.path("")).unwrap().all(|file| {
        !file
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".tmp")
    }));
    assert_eq!(store.list().await.unwrap(), [label("Old", Color::Sky)]);
    assert_eq!(
        home.open()
            .await
            .count_affected_workspaces("Old")
            .await
            .unwrap(),
        2
    );
    // The same handle is usable after confirmed rollback. A color-only
    // edit must not attempt to rewrite the oversized workspace file.
    assert_eq!(
        store
            .update("Old", None, Some(Color::Pink))
            .await
            .unwrap()
            .affected_workspace_count,
        0
    );
    assert_eq!(
        home.open().await.list().await.unwrap(),
        [label("Old", Color::Pink)]
    );
    assert_eq!(home.files()[1], before[1]);
}

use std::fs;

use paseo_storage::{RegistryChange, RegistryCommit, Storage, StorageError};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::{broadcast::error::TryRecvError, oneshot};

const CREATED: &str = "2026-01-01T00:00:00.000Z";
const RENAMED: &str = "2026-01-02T00:00:00.123Z";
const CLEARED: &str = "2026-01-03T00:00:00.456Z";

async fn seeded() -> (TempDir, Storage) {
    let home = tempfile::tempdir().unwrap();
    let store = Storage::open(home.path()).await.unwrap();
    for id in ["a", "b"] {
        let root = home.path().join(id).join("repo");
        fs::create_dir_all(&root).unwrap();
        // Legacy rows can lack customName entirely.
        let row = json!({
            "projectId": id, "rootPath": root, "kind": "git", "displayName": "repo",
            "projectKey": root, "customIconRevision": "icon-v1", "archivedAt": null,
            "createdAt": CREATED, "updatedAt": CREATED, "future": {"tags": [1, null, "x"]}
        });
        store.projects.upsert(row).await.unwrap();
    }
    (home, store)
}

fn assert_upsert(commit: RegistryCommit, sequence: u64, expected: &Value) {
    assert_eq!(commit.sequence, sequence);
    let [RegistryChange::Upsert(row)] = commit.changes.as_slice() else {
        panic!("expected exactly one project upsert");
    };
    assert_eq!(row.as_ref(), expected);
}

#[tokio::test]
async fn rename_and_clear_survive_reopen_without_touching_a_same_named_project() {
    let (home, store) = seeded().await;
    let mut expected = (*store.projects.get("b").unwrap()).clone();
    let other = store.projects.get("a").unwrap();
    let mut commits = store.projects.subscribe_commits();
    let before = store.projects.commit_sequence();
    let renamed = store
        .rename_project("b", Some("\u{feff}\t 自用  Repo\u{3000}\n"), RENAMED)
        .await
        .unwrap()
        .unwrap();
    expected["customName"] = json!("自用  Repo");
    expected["updatedAt"] = json!(RENAMED);
    assert_eq!(*renamed, expected);
    assert_eq!(store.projects.get("b").unwrap(), renamed);
    assert_upsert(commits.try_recv().unwrap(), before + 1, &expected);
    assert!(matches!(commits.try_recv(), Err(TryRecvError::Empty)));
    drop(store);

    let store = Storage::open(home.path()).await.unwrap();
    assert_eq!(*store.projects.get("b").unwrap(), expected);
    assert_eq!(store.projects.get("a").unwrap(), other);
    let mut commits = store.projects.subscribe_commits();
    let cleared = store
        .rename_project("b", None, CLEARED)
        .await
        .unwrap()
        .unwrap();
    expected["customName"] = Value::Null;
    expected["updatedAt"] = json!(CLEARED);
    assert_eq!(*cleared, expected);
    assert_upsert(commits.try_recv().unwrap(), 1, &expected);
    drop(store);

    let store = Storage::open(home.path()).await.unwrap();
    assert_eq!(*store.projects.get("b").unwrap(), expected);
    assert_eq!(store.projects.get("a").unwrap(), other);
}

#[tokio::test]
async fn js_trim_empty_and_repeated_names_preserve_archive_state() {
    let (_home, store) = seeded().await;
    store
        .projects
        .update("a", |row| {
            row["archivedAt"] = json!(CREATED);
            Ok(())
        })
        .await
        .unwrap();
    let before = store.projects.commit_sequence();
    let cases = [
        ("  \u{85}Hi\u{85}  ", json!("\u{85}Hi\u{85}")),
        ("", Value::Null),
        ("Name", json!("Name")),
        (" Name ", json!("Name")),
        ("\u{feff} \r\n\t\u{a0}\u{3000}", Value::Null),
    ];
    for (index, (input, expected)) in cases.into_iter().enumerate() {
        let row = store
            .rename_project("a", Some(input), RENAMED)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.get("customName"), Some(&expected));
        assert_eq!(row["archivedAt"], CREATED);
        assert_eq!(store.projects.commit_sequence(), before + index as u64 + 1);
    }
}

#[tokio::test]
async fn unknown_id_never_falls_back_to_name_or_path_or_creates_a_row() {
    let (home, store) = seeded().await;
    let file = home.path().join("projects/projects.json");
    let bytes = fs::read(&file).unwrap();
    let before = store.projects.commit_sequence();
    let mut commits = store.projects.subscribe_commits();
    let a = store.projects.get("a").unwrap();
    for id in [
        "missing",
        "",
        " a ",
        "repo",
        a["rootPath"].as_str().unwrap(),
    ] {
        assert!(
            store
                .rename_project(id, Some("wrong"), RENAMED)
                .await
                .unwrap()
                .is_none()
        );
        assert!(store.projects.get(id).is_none());
    }
    assert_eq!(store.projects.commit_sequence(), before);
    assert!(matches!(commits.try_recv(), Err(TryRecvError::Empty)));
    assert_eq!(fs::read(file).unwrap(), bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_rename_preserves_concurrent_edits_and_publishes_each_commit_in_order() {
    let (home, store) = seeded().await;
    let peer = store.clone();
    let mut commits = store.projects.subscribe_commits();
    let before = store.projects.commit_sequence();
    let (release, wait) = oneshot::channel();
    // Poll in order: hold the actual registry writer, queue the rename while the
    // index still has the old row, then let the first update publish its changes.
    let (edited, renamed, ()) = tokio::join!(biased;
        store.projects.update("a", move |row| {
            wait.blocking_recv().unwrap();
            row["customIconRevision"] = json!("icon-v2");
            row["displayName"] = json!("derived-v2");
            row["future"]["revision"] = json!(2);
            Ok(())
        }),
        peer.rename_project("a", Some("Alias"), RENAMED),
        async { release.send(()).unwrap() },
    );
    let edited = edited.unwrap().unwrap();
    let renamed = renamed.unwrap().unwrap();
    let mut expected = (*edited).clone();
    expected["customName"] = json!("Alias");
    expected["updatedAt"] = json!(RENAMED);
    assert_eq!(*renamed, expected);
    assert_upsert(commits.try_recv().unwrap(), before + 1, &edited);
    assert_upsert(commits.try_recv().unwrap(), before + 2, &expected);
    assert_eq!(store.projects.commit_sequence(), before + 2);
    drop((store, peer));
    let reopened = Storage::open(home.path()).await.unwrap();
    assert_eq!(*reopened.projects.get("a").unwrap(), expected);
}

#[tokio::test]
async fn failed_atomic_replace_does_not_publish_or_change_the_index() {
    let (home, store) = seeded().await;
    let file = home.path().join("projects/projects.json");
    let saved = file.with_extension("saved");
    let old = store.projects.get("a").unwrap();
    let before = store.projects.commit_sequence();
    let mut commits = store.projects.subscribe_commits();
    // A directory cannot be replaced by the temporary file, even as root.
    fs::rename(&file, &saved).unwrap();
    fs::create_dir(&file).unwrap();
    let failed = store
        .rename_project("a", Some("not committed"), RENAMED)
        .await;
    assert!(matches!(failed, Err(StorageError::Io(_))));
    assert_eq!(store.projects.get("a").unwrap(), old);
    assert_eq!(store.projects.commit_sequence(), before);
    assert!(matches!(commits.try_recv(), Err(TryRecvError::Empty)));
    fs::remove_dir(&file).unwrap();
    fs::rename(saved, file).unwrap();
    drop(store);
    let reopened = Storage::open(home.path()).await.unwrap();
    assert_eq!(reopened.projects.get("a").unwrap(), old);
}

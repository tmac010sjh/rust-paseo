use std::{
    fs,
    path::{Path, PathBuf},
};

use paseo_storage::{BranchPatch, JsonRegistry, RegistryChange, RegistryCommit};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::broadcast::{Receiver, error::TryRecvError};

pub fn row(id: &str, branch: &str) -> Value {
    json!({
        "workspaceId": id, "cwd": format!("/repo/{id}"), "kind": "worktree",
        "branch": branch, "archivedAt": null, "future": {"tags": [id, null, 7]}
    })
}

pub async fn seeded() -> (TempDir, PathBuf, JsonRegistry) {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("workspaces.json");
    let rows = [row("a", "main"), row("b", "main")];
    fs::write(&path, serde_json::to_vec(&rows).unwrap()).unwrap();
    let registry = JsonRegistry::open(&path, "workspaceId").await.unwrap();
    assert_eq!(registry.commit_sequence(), 0);
    (home, path, registry)
}

pub fn patch(registry: &JsonRegistry, id: &str, branch: &str) -> BranchPatch {
    BranchPatch {
        expected_record: registry.get(id).unwrap(),
        cwd: format!("/repo/{id}"),
        branch: json!(branch),
        fence: None,
    }
}

pub fn assert_empty(events: &mut Receiver<RegistryCommit>) {
    assert_eq!(events.try_recv().unwrap_err(), TryRecvError::Empty);
}

pub fn assert_upserts(commit: RegistryCommit, sequence: u64, expected: &[Value]) {
    assert_eq!(commit.sequence, sequence);
    assert_eq!(commit.changes.len(), expected.len(), "commit {sequence}");
    for (change, row) in commit.changes.iter().zip(expected) {
        let RegistryChange::Upsert(actual) = change else {
            panic!("expected upsert at commit {sequence}, got {change:?}");
        };
        assert_eq!(actual.as_ref(), row, "commit {sequence}");
    }
}

pub fn assert_remove(commit: RegistryCommit, sequence: u64, id: &str) {
    assert_eq!(commit.sequence, sequence);
    let [RegistryChange::Remove(actual)] = commit.changes.as_slice() else {
        panic!("expected one removal, got {commit:?}");
    };
    assert_eq!(actual, id, "commit {sequence}");
}

pub fn assert_index(registry: &JsonRegistry, expected: &[Value]) {
    let mut rows = registry.list_all();
    rows.sort_by(|a, b| a["workspaceId"].as_str().cmp(&b["workspaceId"].as_str()));
    assert_eq!(rows.len(), expected.len());
    for (actual, row) in rows.iter().zip(expected) {
        let id = row["workspaceId"].as_str().unwrap();
        assert_eq!(actual.as_ref(), row);
        assert_eq!(registry.get(id).as_deref(), Some(row));
    }
}

pub async fn assert_persisted(
    registry: &JsonRegistry,
    path: &Path,
    expected: &[Value],
) -> JsonRegistry {
    assert_index(registry, expected);
    let disk: Vec<Value> = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(disk, expected);
    // Each case owns the entire directory. A failed replacement must clean up its staging file.
    for entry in fs::read_dir(path.parent().unwrap()).unwrap() {
        assert_eq!(entry.unwrap().path(), path, "unexpected file after commit");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(path).unwrap().permissions().mode();
        assert_eq!(mode & 0o7777, 0o600);
    }
    let reopened = JsonRegistry::open(path, "workspaceId").await.unwrap();
    assert_index(&reopened, expected);
    assert_eq!(reopened.commit_sequence(), 0);
    assert_empty(&mut reopened.subscribe_commits());
    reopened
}

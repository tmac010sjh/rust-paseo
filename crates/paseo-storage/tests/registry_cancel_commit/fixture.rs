use std::{
    fs,
    future::poll_fn,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, mpsc},
    task::Poll,
    time::Duration,
};

use paseo_storage::{JsonRegistry, RegistryChange, RegistryCommit, StorageError};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    sync::{broadcast, oneshot},
    task::JoinHandle,
    time::timeout,
};

pub async fn within<F: Future>(future: F) -> F::Output {
    timeout(Duration::from_secs(5), future)
        .await
        .expect("registry operation timed out")
}

// The caller owns the pinned future, so dropping it cancels the actual queue wait.
pub async fn queued<F: Future>(write: F) -> Pin<Box<F>> {
    let mut write = Box::pin(write);
    poll_fn(|cx| {
        assert!(write.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    write
}

pub fn pause_point() -> (oneshot::Receiver<()>, mpsc::Sender<()>, impl FnOnce()) {
    let (entered, waiting) = oneshot::channel();
    let (release, paused) = mpsc::channel();
    (waiting, release, move || {
        entered.send(()).unwrap();
        // Only the blocking worker waits here. Unwinding drops the sender.
        paused.recv_timeout(Duration::from_secs(15)).unwrap();
    })
}

pub fn workspace(id: &str, branch: &str) -> Value {
    json!({
        "workspaceId": id, "cwd": format!("/{id}"), "kind": "local_checkout",
        "archivedAt": null, "branch": branch, "extension": {"keep": [id, 42]}
    })
}

pub struct Fixture {
    dir: TempDir,
    pub file: PathBuf,
    pub registry: JsonRegistry,
    pub events: broadcast::Receiver<RegistryCommit>,
}

impl Fixture {
    pub async fn open() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("workspaces.json");
        let rows = [workspace("a", "old"), workspace("b", "old")];
        fs::write(&file, serde_json::to_vec(&rows).unwrap()).unwrap();
        let registry = within(JsonRegistry::open(&file, "workspaceId"))
            .await
            .unwrap();
        let events = registry.subscribe_commits();
        assert_eq!(registry.commit_sequence(), 0);
        Self {
            dir,
            file,
            registry,
            events,
        }
    }

    pub async fn pause_update(&self) -> (JoinHandle<Arc<Value>>, mpsc::Sender<()>) {
        let writer = self.registry.clone();
        let (waiting, release, pause) = pause_point();
        let task = tokio::spawn(async move {
            writer
                .update("a", move |row| {
                    row["branch"] = json!("admitted");
                    pause();
                    Ok(())
                })
                .await
                .unwrap()
                .unwrap()
        });
        within(waiting).await.unwrap();
        (task, release)
    }

    pub fn assert_quiet(&mut self, sequence: u64) {
        assert_eq!(self.registry.commit_sequence(), sequence);
        assert!(matches!(
            self.events.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    pub async fn expect_upsert(&mut self, sequence: u64, expected: &Value) {
        self.expect_upserts(sequence, std::slice::from_ref(expected))
            .await;
    }

    pub async fn expect_upserts(&mut self, sequence: u64, expected: &[Value]) {
        let event = within(self.events.recv()).await.unwrap();
        assert_eq!(event.sequence, sequence);
        assert_eq!(event.changes.len(), expected.len());
        for (change, value) in event.changes.iter().zip(expected) {
            let RegistryChange::Upsert(row) = change else {
                panic!("expected an upsert, got {change:?}");
            };
            assert_eq!(row.as_ref(), value);
            let id = value["workspaceId"].as_str().unwrap();
            assert!(Arc::ptr_eq(row, &self.registry.get(id).unwrap()));
        }
        self.assert_quiet(sequence);
    }

    fn assert_no_leftovers(&self) {
        let files: Vec<_> = fs::read_dir(self.dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(files, std::slice::from_ref(&self.file));
    }

    pub async fn expect_replace_failure<T>(
        &mut self,
        write: impl Future<Output = paseo_storage::Result<T>>,
    ) {
        let sequence = self.registry.commit_sequence();
        let rows = self.registry.list_all();
        let bytes = fs::read(&self.file).unwrap();
        let saved = self.file.with_extension("saved");
        fs::rename(&self.file, &saved).unwrap();
        fs::create_dir(&self.file).unwrap();
        let result = within(write).await;
        fs::remove_dir(&self.file).unwrap();
        fs::rename(saved, &self.file).unwrap();

        assert!(matches!(result, Err(StorageError::Io(_))));
        assert_eq!(fs::read(&self.file).unwrap(), bytes);
        self.assert_no_leftovers();
        assert_eq!(self.registry.list_all().len(), rows.len());
        for row in rows {
            let id = row["workspaceId"].as_str().unwrap();
            assert!(Arc::ptr_eq(&row, &self.registry.get(id).unwrap()));
        }
        self.assert_quiet(sequence);
    }

    pub async fn assert_persisted(&self, expected: &[Value]) {
        self.assert_no_leftovers();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&self.file).unwrap().permissions().mode();
            assert_eq!(mode & 0o7777, 0o600);
        }
        let disk: Vec<Value> = serde_json::from_slice(&fs::read(&self.file).unwrap()).unwrap();
        assert_eq!(disk, expected);
        let reopened = within(JsonRegistry::open(&self.file, "workspaceId"))
            .await
            .unwrap();
        assert_eq!(reopened.commit_sequence(), 0);
        for view in [&self.registry, &reopened] {
            assert_eq!(view.list_all().len(), expected.len());
            for row in expected {
                let id = row["workspaceId"].as_str().unwrap();
                assert_eq!(view.get(id).as_deref(), Some(row));
            }
        }
    }
}

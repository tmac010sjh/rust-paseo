//! The label store commits directly to workspaces.json. Serialize it with ALL
//! daemon writers of that array and replace the cached index as a unit, never
//! replaying individual rows through upsert (which would persist stale peers).
use paseo_storage::{
    BranchPatch, BranchPatchResult, JsonRegistry, RegistryChange, RegistryCommit, Result, Storage,
    StorageError,
};
use serde_json::Value;
use std::{
    ops::Deref,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::{Mutex, OwnedMutexGuard, broadcast};

pub struct DirectoryStorage {
    base: Storage,
    pub workspaces: WorkspaceRegistry,
}

impl DirectoryStorage {
    pub(crate) fn new(base: Storage) -> Self {
        Self {
            workspaces: base.workspaces.clone().into(),
            base,
        }
    }

    /// For consumers of a point-in-time Storage (e.g. the archive projection).
    pub(crate) fn snapshot(&self) -> Storage {
        Storage {
            workspaces: self.workspaces.current(),
            ..self.base.clone()
        }
    }
}

// Non-workspace stores retain their original handles and independent queues.
impl Deref for DirectoryStorage {
    type Target = Storage;
    fn deref(&self) -> &Storage {
        &self.base
    }
}

#[derive(Clone)]
pub struct WorkspaceRegistry(Arc<Inner>);

struct Inner {
    current: RwLock<JsonRegistry>,
    // True if a label transaction could not be reconciled with the cache.
    writes: Arc<Mutex<bool>>,
    sequence: AtomicU64,
    commits: broadcast::Sender<RegistryCommit>,
}

impl From<Storage> for WorkspaceRegistry {
    fn from(storage: Storage) -> Self {
        storage.workspaces.into()
    }
}

impl From<JsonRegistry> for WorkspaceRegistry {
    fn from(registry: JsonRegistry) -> Self {
        Self(Arc::new(Inner {
            sequence: AtomicU64::new(registry.commit_sequence()),
            current: RwLock::new(registry),
            writes: Arc::default(),
            commits: broadcast::channel(256).0,
        }))
    }
}

impl WorkspaceRegistry {
    pub(crate) fn current(&self) -> JsonRegistry {
        self.0.current.read().unwrap().clone()
    }

    pub fn get(&self, id: &str) -> Option<Arc<Value>> {
        self.current().get(id)
    }
    pub fn list_active(&self) -> Vec<Arc<Value>> {
        self.current().list_active()
    }
    pub fn list_all(&self) -> Vec<Arc<Value>> {
        self.current().list_all()
    }
    pub fn subscribe_commits(&self) -> broadcast::Receiver<RegistryCommit> {
        self.0.commits.subscribe()
    }
    pub fn commit_sequence(&self) -> u64 {
        self.0.sequence.load(Ordering::Acquire)
    }

    pub(super) async fn lock(&self) -> OwnedMutexGuard<bool> {
        self.0.writes.clone().lock_owned().await
    }

    fn committed(&self, changes: Vec<RegistryChange>) {
        let sequence = self.0.sequence.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = self.0.commits.send(RegistryCommit { sequence, changes });
    }

    /// Diff under the CRUD write lease but outside the catalog snapshot lock.
    /// Only the index swap and notification belong in the publication section.
    pub(super) fn prepare_install(&self, registry: JsonRegistry) -> impl FnOnce() + '_ {
        let old = self.current();
        let changes = registry
            .list_all()
            .into_iter()
            .filter(|row| old.get(row["workspaceId"].as_str().unwrap()).as_ref() != Some(row))
            .map(RegistryChange::Upsert)
            .collect::<Vec<_>>();
        move || {
            *self.0.current.write().unwrap() = registry;
            if !changes.is_empty() {
                self.committed(changes);
            }
        }
    }

    async fn write<T, F, Fut>(&self, op: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(JsonRegistry) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send,
    {
        let guard = self.lock().await;
        if *guard {
            return Err(StorageError::Invalid("workspace index needs recovery"));
        }
        let this = self.clone();
        // The underlying blocking write outlives a cancelled RPC. Retain the
        // permit and publish its commit even on connection loss.
        tokio::spawn(async move {
            let _guard = guard;
            let registry = this.current();
            let mut events = registry.subscribe_commits();
            let result = op(registry).await?;
            if let Ok(event) = events.try_recv() {
                this.committed(event.changes);
            }
            Ok(result)
        })
        .await?
    }

    pub async fn upsert(&self, record: Value) -> Result<()> {
        self.write(move |registry| async move { registry.upsert(record).await })
            .await
    }

    pub async fn update<F>(&self, id: &str, update: F) -> Result<Option<Arc<Value>>>
    where
        F: FnOnce(&mut Value) -> Result<()> + Send + 'static,
    {
        let id = id.to_owned();
        self.write(move |registry| async move { registry.update(&id, update).await })
            .await
    }

    pub async fn remove(&self, id: &str) -> Result<bool> {
        let id = id.to_owned();
        self.write(move |registry| async move { registry.remove(&id).await })
            .await
    }

    pub async fn patch_branches(
        &self,
        patches: Vec<BranchPatch>,
    ) -> Result<Vec<BranchPatchResult>> {
        self.write(move |registry| async move { registry.patch_branches(patches).await })
            .await
    }
}

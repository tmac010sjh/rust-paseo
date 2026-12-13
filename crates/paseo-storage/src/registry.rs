use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use serde_json::Value;
use tokio::sync::{Mutex, broadcast};

use crate::{
    Result, StorageError, blocking, index::ShardedIndex, read_optional, write_json_atomic,
};

struct Inner {
    file: PathBuf,
    id_field: &'static str,
    index: ShardedIndex<Value>,
    /// One queue per legacy array file, never shared with Agents or other registries.
    writes: Arc<Mutex<()>>,
    sequence: AtomicU64,
    commits: broadcast::Sender<RegistryCommit>,
}

/// Node-compatible JSON-array registry with sharded reads and serialized commits.
/// Unknown fields are preserved. Invalid arrays fail open instead of being silently
/// replaced with an empty registry. Lists are weak snapshots across shards.
#[derive(Clone)]
pub struct JsonRegistry {
    inner: Arc<Inner>,
}

impl JsonRegistry {
    pub async fn open(file: impl AsRef<Path>, id_field: &'static str) -> Result<Self> {
        let file = file.as_ref().to_path_buf();
        blocking(move || {
            let records: Vec<Value> = read_optional(&file)?
                .map(|bytes| serde_json::from_slice(&bytes))
                .transpose()?
                .unwrap_or_default();
            validate_records(&records, id_field)?;
            let index = ShardedIndex::default();
            for record in records {
                index.insert(record[id_field].as_str().unwrap().to_owned(), record);
            }
            Ok(Self {
                inner: Arc::new(Inner {
                    file,
                    id_field,
                    index,
                    writes: Arc::new(Mutex::new(())),
                    sequence: AtomicU64::new(0),
                    commits: broadcast::channel(256).0,
                }),
            })
        })
        .await
    }

    pub fn get(&self, id: &str) -> Option<Arc<Value>> {
        self.inner.index.get(id)
    }

    pub fn list_all(&self) -> Vec<Arc<Value>> {
        self.inner.index.values()
    }

    pub fn list_active(&self) -> Vec<Arc<Value>> {
        self.list_all()
            .into_iter()
            .filter(|record| {
                !record
                    .get("archivedAt")
                    .is_some_and(|v| v.as_str().is_some_and(|s| !s.is_empty()))
            })
            .collect()
    }

    pub async fn upsert(&self, record: Value) -> Result<()> {
        let id = record_id(&record, self.inner.id_field)?.to_owned();
        let inner = self.inner.clone();
        let guard = inner.writes.clone().lock_owned().await;
        blocking(move || {
            let _guard = guard;
            let mut records = snapshot(&inner);
            records.retain(|record| record[inner.id_field] != id);
            records.push(record.clone());
            persist(&inner, &records)?;
            inner.index.insert(id.clone(), record);
            committed(
                &inner,
                vec![RegistryChange::Upsert(inner.index.get(&id).unwrap())],
            );
            Ok(())
        })
        .await
    }

    pub async fn update<F>(&self, id: &str, update: F) -> Result<Option<Arc<Value>>>
    where
        F: FnOnce(&mut Value) -> Result<()> + Send + 'static,
    {
        let id = id.to_owned();
        let inner = self.inner.clone();
        let guard = inner.writes.clone().lock_owned().await;
        blocking(move || {
            let _guard = guard;
            let Some(existing) = inner.index.get(&id) else {
                return Ok(None);
            };
            let mut record = (*existing).clone();
            update(&mut record)?;
            if record_id(&record, inner.id_field)? != id {
                return Err(StorageError::Invalid("registry update cannot change ID"));
            }
            let mut records = snapshot(&inner);
            records.retain(|record| record[inner.id_field] != id);
            records.push(record.clone());
            persist(&inner, &records)?;
            inner.index.insert(id.clone(), record);
            committed(
                &inner,
                vec![RegistryChange::Upsert(inner.index.get(&id).unwrap())],
            );
            Ok(inner.index.get(&id))
        })
        .await
    }

    pub fn subscribe_commits(&self) -> broadcast::Receiver<RegistryCommit> {
        self.inner.commits.subscribe()
    }

    /// Number of successful file commits, shared by CRUD and conditional batches.
    pub fn commit_sequence(&self) -> u64 {
        self.inner.sequence.load(Ordering::Acquire)
    }

    /// Compare record identity *inside* the original CRUD write queue. A caller
    /// cannot resurrect an archived/replaced record after waiting for disk I/O.
    /// One bad candidate does not prevent the remaining candidates committing;
    /// an I/O failure rolls back the entire file, index and commit stream.
    pub async fn patch_branches(
        &self,
        patches: Vec<BranchPatch>,
    ) -> Result<Vec<BranchPatchResult>> {
        if patches.len() > 256 {
            return Err(StorageError::Invalid("too many branch patches"));
        }
        let inner = self.inner.clone();
        let guard = inner.writes.clone().lock_owned().await;
        blocking(move || {
            let _guard = guard;
            let mut results = Vec::with_capacity(patches.len());
            let mut changes = Vec::new();
            let mut seen = HashSet::new();
            for patch in patches {
                let id = record_id(&patch.expected_record, inner.id_field)?.to_owned();
                let current = inner.index.get(&id);
                let valid = current.as_ref().is_some_and(|current| {
                    Arc::ptr_eq(current, &patch.expected_record)
                        && patch
                            .fence
                            .as_ref()
                            .is_none_or(BranchPatchFence::is_current)
                        && current["cwd"] == patch.cwd
                        && current["archivedAt"].is_null()
                        && matches!(
                            current["kind"].as_str(),
                            Some("local_checkout" | "worktree")
                        )
                }) && seen.insert(id.clone());
                if !valid {
                    results.push(BranchPatchResult::Conflict);
                    continue;
                }
                let current = current.unwrap();
                if current["branch"] == patch.branch {
                    results.push(BranchPatchResult::Unchanged);
                    continue;
                }
                let mut value = (*current).clone();
                value["branch"] = patch.branch;
                changes.push((id, value));
                results.push(BranchPatchResult::Updated);
            }
            if changes.is_empty() {
                return Ok(results);
            }
            let mut records = snapshot(&inner);
            for (id, value) in &changes {
                if let Some(record) = records.iter_mut().find(|r| r[inner.id_field] == *id) {
                    *record = value.clone();
                }
            }
            persist(&inner, &records)?;
            let mut events = Vec::with_capacity(changes.len());
            for (id, value) in changes {
                inner.index.insert(id.clone(), value);
                events.push(RegistryChange::Upsert(inner.index.get(&id).unwrap()));
            }
            committed(&inner, events);
            Ok(results)
        })
        .await
    }

    pub async fn remove(&self, id: &str) -> Result<bool> {
        let id = id.to_owned();
        let inner = self.inner.clone();
        let guard = inner.writes.clone().lock_owned().await;
        blocking(move || {
            let _guard = guard;
            if inner.index.get(&id).is_none() {
                return Ok(false);
            }
            let mut records = snapshot(&inner);
            records.retain(|record| record[inner.id_field] != id);
            persist(&inner, &records)?;
            inner.index.remove(&id);
            committed(&inner, vec![RegistryChange::Remove(id)]);
            Ok(true)
        })
        .await
    }
}

/// A narrow branch-only compare-and-patch; never a stale full-record upsert.
pub struct BranchPatch {
    pub expected_record: Arc<Value>,
    pub cwd: String,
    pub branch: Value,
    /// Checked after waiting for the file queue, at transaction admission.
    pub fence: Option<BranchPatchFence>,
}

/// Revocable fact identity. Revocation requires no registry or filesystem lock.
/// An admitted transaction may finish after revocation; the next fact converges
/// it. This fence prevents a queued transaction from admitting a stale fact.
#[derive(Clone)]
pub struct BranchPatchFence {
    active: Arc<AtomicBool>,
    source: Option<(Arc<AtomicU64>, u64)>,
}
impl Default for BranchPatchFence {
    fn default() -> Self {
        Self {
            active: Arc::new(AtomicBool::new(true)),
            source: None,
        }
    }
}
impl BranchPatchFence {
    pub fn from_epoch(epoch: Arc<AtomicU64>) -> Self {
        let expected = epoch.load(Ordering::Acquire);
        Self {
            source: Some((epoch, expected)),
            ..Self::default()
        }
    }
    pub fn invalidate(&self) {
        self.active.store(false, Ordering::Release);
    }
    pub fn is_current(&self) -> bool {
        self.active.load(Ordering::Acquire)
            && self
                .source
                .as_ref()
                .is_none_or(|(epoch, expected)| epoch.load(Ordering::Acquire) == *expected)
    }
}
#[derive(Debug, PartialEq, Eq)]
pub enum BranchPatchResult {
    Updated,
    Unchanged,
    Conflict,
}
#[derive(Clone, Debug)]
pub enum RegistryChange {
    Upsert(Arc<Value>),
    Remove(String),
}
#[derive(Clone, Debug)]
pub struct RegistryCommit {
    pub sequence: u64,
    pub changes: Vec<RegistryChange>,
}

fn committed(inner: &Inner, changes: Vec<RegistryChange>) {
    let sequence = inner.sequence.fetch_add(1, Ordering::AcqRel) + 1;
    let _ = inner.commits.send(RegistryCommit { sequence, changes });
}

fn record_id<'a>(record: &'a Value, field: &str) -> Result<&'a str> {
    record
        .get(field)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(StorageError::Invalid(
            "registry record requires a nonempty string ID",
        ))
}

fn validate_records(records: &[Value], field: &str) -> Result<()> {
    let mut seen = HashSet::new();
    for record in records {
        if !seen.insert(record_id(record, field)?) {
            return Err(StorageError::Invalid("duplicate registry ID"));
        }
    }
    Ok(())
}

fn snapshot(inner: &Inner) -> Vec<Value> {
    inner
        .index
        .values()
        .into_iter()
        .map(|record| (*record).clone())
        .collect()
}

fn persist(inner: &Inner, records: &[Value]) -> Result<()> {
    // Stable on-disk ordering reduces unnecessary churn in diagnostics/backups.
    let mut records: Vec<&Value> = records.iter().collect();
    records.sort_by_key(|record| record[inner.id_field].as_str().unwrap());
    write_json_atomic(&inner.file, &records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::{sync::atomic::AtomicU64, time::Duration};
    use tokio::time::timeout;

    #[tokio::test]
    async fn queued_branch_facts_recheck_epoch_and_revocation_after_crud_admission() {
        let home = tempfile::tempdir().unwrap();
        let registry = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
            .await
            .unwrap();
        for id in ["epoch", "retired", "healthy"] {
            registry.upsert(json!({"workspaceId":id,"cwd":id,"kind":"local_checkout","branch":"old","archivedAt":null})).await.unwrap();
        }
        let epoch = Arc::new(AtomicU64::new(7));
        let epoch_fence = BranchPatchFence::from_epoch(epoch.clone());
        let retired = BranchPatchFence::default();
        let patches = [
            ("epoch", epoch_fence),
            ("retired", retired.clone()),
            ("healthy", BranchPatchFence::default()),
        ]
        .into_iter()
        .map(|(id, fence)| BranchPatch {
            expected_record: registry.get(id).unwrap(),
            cwd: id.into(),
            branch: json!("new"),
            fence: Some(fence),
        })
        .collect();
        let mut events = registry.subscribe_commits();
        let before = registry.commit_sequence();
        let queue = registry.inner.writes.clone().lock_owned().await;
        let pending = registry.patch_branches(patches);
        tokio::pin!(pending);
        // Poll the real operation until it is parked behind the CRUD queue.
        assert!(
            timeout(Duration::from_millis(20), &mut pending)
                .await
                .is_err()
        );
        epoch.fetch_add(1, Ordering::AcqRel);
        retired.invalidate();
        drop(queue);
        assert_eq!(
            pending.await.unwrap(),
            [
                BranchPatchResult::Conflict,
                BranchPatchResult::Conflict,
                BranchPatchResult::Updated
            ]
        );
        assert_eq!(registry.get("epoch").unwrap()["branch"], "old");
        assert_eq!(registry.get("retired").unwrap()["branch"], "old");
        assert_eq!(registry.get("healthy").unwrap()["branch"], "new");
        let event = events.recv().await.unwrap();
        assert_eq!(event.sequence, before + 1);
        assert_eq!(event.changes.len(), 1);
        assert!(events.try_recv().is_err());
        let reopened = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
            .await
            .unwrap();
        assert_eq!(reopened.get("epoch").unwrap()["branch"], "old");
        assert_eq!(reopened.get("healthy").unwrap()["branch"], "new");
    }

    #[tokio::test]
    async fn queued_branch_cannot_resurrect_same_id_recreated_record() {
        let home = tempfile::tempdir().unwrap();
        let registry = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
            .await
            .unwrap();
        let record = json!({"workspaceId":"a","cwd":"/repo","kind":"local_checkout","branch":"old","archivedAt":null});
        registry.upsert(record.clone()).await.unwrap();
        let expected_record = registry.get("a").unwrap();
        let queue = registry.inner.writes.clone().lock_owned().await;
        let replacement = registry.upsert(record);
        tokio::pin!(replacement);
        assert!(
            timeout(Duration::from_millis(20), &mut replacement)
                .await
                .is_err()
        );
        let patch = registry.patch_branches(vec![BranchPatch {
            expected_record,
            cwd: "/repo".into(),
            branch: json!("stale"),
            fence: Some(BranchPatchFence::default()),
        }]);
        tokio::pin!(patch);
        assert!(
            timeout(Duration::from_millis(20), &mut patch)
                .await
                .is_err()
        );
        drop(queue);
        replacement.await.unwrap();
        assert_eq!(patch.await.unwrap(), [BranchPatchResult::Conflict]);
        assert_eq!(registry.get("a").unwrap()["branch"], "old");
    }
}

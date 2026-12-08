use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
};

use serde_json::Value;
use tokio::sync::Mutex;

use crate::{
    Result, StorageError, blocking, index::ShardedIndex, read_optional, write_json_atomic,
};

struct Inner {
    file: PathBuf,
    id_field: &'static str,
    index: ShardedIndex<Value>,
    /// One queue per legacy array file, never shared with Agents or other registries.
    writes: Arc<Mutex<()>>,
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
            inner.index.insert(id, record);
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
            Ok(inner.index.get(&id))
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
            Ok(true)
        })
        .await
    }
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

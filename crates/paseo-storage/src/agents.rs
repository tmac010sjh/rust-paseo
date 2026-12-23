use std::{
    collections::{BTreeMap, hash_map::Entry},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Result, StorageError, blocking, component,
    index::{KeyedLocks, ShardedIndex},
    remove_optional, write_json_atomic,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentRecord {
    pub id: String,
    pub provider: String,
    pub cwd: String,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<String>,
    #[serde(default = "closed")]
    pub last_status: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, Value>,
    /// Keep provider persistence handles, controls, owner, attention state, etc.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

fn closed() -> String {
    "closed".into()
}

impl AgentRecord {
    pub fn validate(&self) -> Result<()> {
        crate::no_reserved_fields(
            &self.extra,
            &[
                "id",
                "provider",
                "cwd",
                "createdAt",
                "updatedAt",
                "workspaceId",
                "archivedAt",
                "lastStatus",
                "labels",
                "metadata",
            ],
        )?;
        component(&self.id)?;
        component(&Self::project_directory(&self.cwd))?;
        if self.cwd.is_empty() || self.provider.is_empty() {
            return Err(StorageError::Invalid("agent cwd and provider are required"));
        }
        Ok(())
    }

    /// Node path.win32.parse + root/separator sanitization, on every host OS.
    pub fn project_directory(cwd: &str) -> String {
        let is_sep = |c: char| c == '/' || c == '\\';
        let (root, rest) = if cwd.len() >= 2
            && cwd.as_bytes()[0].is_ascii_alphabetic()
            && cwd.as_bytes()[1] == b':'
        {
            let root_end = if cwd
                .as_bytes()
                .get(2)
                .is_some_and(|b| *b == b'/' || *b == b'\\')
            {
                3
            } else {
                2
            };
            (&cwd[..root_end], &cwd[root_end..])
        } else if cwd
            .as_bytes()
            .first()
            .is_some_and(|b| *b == b'/' || *b == b'\\')
            && cwd
                .as_bytes()
                .get(1)
                .is_some_and(|b| *b == b'/' || *b == b'\\')
        {
            // UNC is valid only with a nonempty server and share. An incomplete
            // UNC (or a third leading separator) has a one-character root.
            let bytes = cwd.as_bytes();
            let separator = |b: u8| b == b'/' || b == b'\\';
            let mut end = 2;
            while end < bytes.len() && !separator(bytes[end]) {
                end += 1;
            }
            let server_end = end;
            while end < bytes.len() && separator(bytes[end]) {
                end += 1;
            }
            let share_start = end;
            while end < bytes.len() && !separator(bytes[end]) {
                end += 1;
            }
            if server_end > 2 && end > share_start {
                if end < bytes.len() {
                    end += 1;
                }
                (&cwd[..end], &cwd[end..])
            } else {
                (&cwd[..1], &cwd[1..])
            }
        } else if cwd.starts_with(is_sep) {
            (&cwd[..1], &cwd[1..])
        } else {
            ("", cwd)
        };
        let root = collapse_separators(root, true)
            .trim_matches('-')
            .to_string();
        let rest = rest.trim_end_matches(is_sep);
        if rest.is_empty() {
            return if root.is_empty() { "root".into() } else { root };
        }
        let rest = collapse_separators(rest, false);
        if root.is_empty() {
            rest
        } else {
            format!("{root}-{rest}")
        }
    }
}

fn collapse_separators(value: &str, colon: bool) -> String {
    let mut result = String::new();
    let mut previous = false;
    for ch in value.chars() {
        let separator = ch == '/' || ch == '\\' || (colon && ch == ':');
        if separator {
            if !previous {
                result.push('-');
            }
        } else {
            result.push(ch);
        }
        previous = separator;
    }
    result
}

#[derive(Clone, Debug)]
pub struct LoadIssue {
    pub path: PathBuf,
    /// No persisted data or credentials in diagnostics.
    pub reason: &'static str,
}

#[derive(Clone)]
struct IndexedAgent {
    record: Arc<AgentRecord>,
    paths: Vec<PathBuf>,
    // Allocate a watch channel only when a live resource needs this incarnation.
    lifetime: Arc<OnceLock<tokio::sync::watch::Sender<()>>>,
}

struct Inner {
    directory: PathBuf,
    records: ShardedIndex<IndexedAgent>,
    writes: KeyedLocks,
    issues: Vec<LoadIssue>,
    changes: tokio::sync::watch::Sender<()>,
}

type AgentLifetime = (Arc<AgentRecord>, Option<tokio::sync::watch::Receiver<()>>);

#[derive(Clone)]
pub struct AgentStorage {
    inner: Arc<Inner>,
}

impl AgentStorage {
    pub async fn open(directory: impl AsRef<Path>) -> Result<Self> {
        let directory = directory.as_ref().to_path_buf();
        blocking(move || {
            let mut records = ShardedIndex::<IndexedAgent>::default();
            let mut paths = Vec::new();
            scan_level(&directory, true, &mut paths)?;
            paths.sort();
            let mut issues = Vec::new();
            for path in paths {
                let record = fs::read(&path)
                    .map_err(StorageError::from)
                    .and_then(|bytes| Ok(serde_json::from_slice::<AgentRecord>(&bytes)?))
                    .and_then(|record| {
                        record.validate()?;
                        Ok(record)
                    });
                match record {
                    Ok(record) => match records.entry(record.id.clone()) {
                        Entry::Vacant(slot) => {
                            slot.insert(Arc::new(IndexedAgent {
                                record: Arc::new(record),
                                paths: vec![path],
                                lifetime: Arc::default(),
                            }));
                        }
                        Entry::Occupied(mut slot) => {
                            // No published readers yet: grow the path list in place.
                            // Sorted path order breaks ties, not older snapshots.
                            let agent = Arc::make_mut(slot.get_mut());
                            agent.paths.push(path);
                            if record.updated_at >= agent.record.updated_at {
                                agent.record = Arc::new(record);
                            }
                        }
                    },
                    Err(_) => issues.push(LoadIssue {
                        path,
                        reason: "unreadable or invalid agent record",
                    }),
                }
            }
            Ok(Self {
                inner: Arc::new(Inner {
                    directory,
                    records,
                    writes: KeyedLocks::default(),
                    changes: tokio::sync::watch::channel(()).0,
                    issues,
                }),
            })
        })
        .await
    }

    /// A coalescing invalidation, published after the durable index changes.
    pub fn subscribe_changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.inner.changes.subscribe()
    }

    pub fn load_issues(&self) -> &[LoadIssue] {
        &self.inner.issues
    }

    pub fn get(&self, id: &str) -> Option<Arc<AgentRecord>> {
        self.inner.records.get(id).map(|entry| entry.record.clone())
    }

    /// Closes on archive or removal, never on ordinary status/metadata changes.
    /// No other agent is woken up. Archived records have no active lifetime.
    pub fn subscribe_active(&self, id: &str) -> Option<AgentLifetime> {
        let entry = self.inner.records.get(id)?;
        let lifetime = entry.record.archived_at.is_none().then(|| {
            entry
                .lifetime
                .get_or_init(|| tokio::sync::watch::channel(()).0)
                .subscribe()
        });
        Some((entry.record.clone(), lifetime))
    }

    pub fn list_all(&self) -> Vec<Arc<AgentRecord>> {
        self.inner
            .records
            .values()
            .iter()
            .map(|entry| entry.record.clone())
            .collect()
    }

    pub fn list_active(&self) -> Vec<Arc<AgentRecord>> {
        self.list_all()
            .into_iter()
            .filter(|record| record.archived_at.as_deref().is_none_or(str::is_empty))
            .collect()
    }

    pub fn list_by_workspaces(
        &self,
        ids: &[&str],
        include_archived: bool,
    ) -> Vec<Arc<AgentRecord>> {
        self.list_all()
            .into_iter()
            .filter(|record| {
                record
                    .workspace_id
                    .as_deref()
                    .is_some_and(|id| ids.contains(&id))
                    && (include_archived || record.archived_at.as_deref().is_none_or(str::is_empty))
            })
            .collect()
    }

    pub async fn upsert(&self, record: AgentRecord) -> Result<()> {
        record.validate()?;
        let guard = self.inner.writes.get(&record.id).lock_owned().await;
        let inner = self.inner.clone();
        blocking(move || {
            let _guard = guard;
            commit(&inner, record)
        })
        .await
    }

    /// Mutation runs under the per-agent queue, avoiding stale snapshot overwrites.
    /// Cancellation after admission cannot separate the disk and cache commit.
    pub async fn update<F>(&self, id: &str, update: F) -> Result<Option<Arc<AgentRecord>>>
    where
        F: FnOnce(&mut AgentRecord) -> Result<()> + Send + 'static,
    {
        component(id)?;
        let guard = self.inner.writes.get(id).lock_owned().await;
        let id = id.to_owned();
        let inner = self.inner.clone();
        blocking(move || {
            let _guard = guard;
            let Some(entry) = inner.records.get(&id) else {
                return Ok(None);
            };
            let mut record = (*entry.record).clone();
            update(&mut record)?;
            if record.id != id {
                return Err(StorageError::Invalid("agent update cannot change ID"));
            }
            record.validate()?;
            commit(&inner, record)?;
            Ok(inner.records.get(&id).map(|entry| entry.record.clone()))
        })
        .await
    }

    pub async fn remove(&self, id: &str) -> Result<()> {
        component(id)?;
        let guard = self.inner.writes.get(id).lock_owned().await;
        let inner = self.inner.clone();
        let id = id.to_owned();
        blocking(move || {
            let _guard = guard;
            if let Some(entry) = inner.records.get(&id) {
                for path in &entry.paths {
                    remove_optional(path)?;
                }
                inner.records.remove(&id);
                let _ = inner.changes.send(());
            }
            Ok(())
        })
        .await
    }
}

fn commit(inner: &Inner, record: AgentRecord) -> Result<()> {
    let path = inner
        .directory
        .join(AgentRecord::project_directory(&record.cwd))
        .join(format!("{}.json", record.id));
    let previous = inner.records.get(&record.id);
    write_json_atomic(&path, &record)?;
    // Publish the durable snapshot even if deleting an obsolete duplicate fails.
    // Retain failed paths so remove() can still clean them on a future attempt.
    let mut paths = vec![path.clone()];
    let lifetime = previous
        .as_ref()
        .filter(|old| old.record.archived_at.is_none() && record.archived_at.is_none())
        .map(|old| old.lifetime.clone())
        .unwrap_or_default();
    if let Some(previous) = previous {
        for old in &previous.paths {
            if old != &path && remove_optional(old).is_err() {
                paths.push(old.clone());
            }
        }
    }
    inner.records.insert(
        record.id.clone(),
        IndexedAgent {
            record: Arc::new(record),
            paths,
            lifetime,
        },
    );
    let _ = inner.changes.send(());
    Ok(())
}

fn scan_level(directory: &Path, descend: bool, paths: &mut Vec<PathBuf>) -> Result<()> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let entry = entry?;
        let kind = entry.file_type()?;
        if descend && kind.is_dir() {
            scan_level(&entry.path(), false, paths)?;
        } else if kind.is_file() && entry.path().extension().is_some_and(|ext| ext == "json") {
            paths.push(entry.path());
        }
    }
    Ok(())
}

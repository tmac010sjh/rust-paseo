//! v0.21 workspace labels. This standalone store owns its home’s workspace file;
//! do not run a separate cached `JsonRegistry` writer against the same file.

use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use fs2::FileExt;
use paseo_protocol::Optional;
pub use paseo_protocol::{WorkspaceLabelColor, WorkspaceLabelDefinition};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use tokio::sync::Mutex;

use crate::{StorageError, read_optional, remove_optional, write_json_atomic};

type Result<T> = std::result::Result<T, WorkspaceLabelError>;
type Catalog = Vec<WorkspaceLabelDefinition>;

#[derive(Debug, thiserror::Error)]
pub enum WorkspaceLabelError {
    #[error("Label name cannot be empty")]
    EmptyName,
    #[error("Workspace not found")]
    WorkspaceNotFound,
    #[error("Label not found")]
    LabelNotFound,
    #[error("A label with that name already exists")]
    NameTaken,
    #[error("Workspace label storage outcome is uncertain; restart the daemon before retrying")]
    StorageUncertain,
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl WorkspaceLabelError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::EmptyName => "label_name_empty",
            Self::WorkspaceNotFound => "workspace_not_found",
            Self::LabelNotFound => "label_not_found",
            Self::NameTaken => "label_name_taken",
            Self::StorageUncertain => "workspace_label_storage_uncertain",
            Self::Storage(_) => "workspace_label_failed",
        }
    }
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceLabelAssignment {
    pub label: WorkspaceLabelDefinition,
    pub workspace_labels: Vec<String>,
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceLabelEdit {
    pub label: WorkspaceLabelDefinition,
    pub affected_workspace_count: usize,
}

// ECMAScript \s includes BOM but not NEXT LINE, unlike Rust's White_Space.
fn normalize(name: &str) -> String {
    name.split(|c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}'))
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn require_name(input: &str) -> Result<String> {
    let name = normalize(input);
    if name.is_empty() {
        return Err(WorkspaceLabelError::EmptyName);
    }
    Ok(name)
}

fn key(name: &str) -> String {
    normalize(name).to_lowercase()
}

/// Clones queue on the same async gate. A stable file lock also protects
/// independent opens; each reads the latest disk snapshot inside that lock.
#[derive(Clone)]
pub struct WorkspaceLabelStore {
    files: Arc<Files>,
    blocked: Arc<Mutex<bool>>,
}

impl WorkspaceLabelStore {
    pub async fn open(home: impl AsRef<Path>) -> Result<Self> {
        let projects = home.as_ref().join("projects");
        let store = Self {
            files: Arc::new(Files {
                catalog: projects.join("workspace-labels.json"),
                workspaces: projects.join("workspaces.json"),
                journal: projects.join("workspace-labels.transaction.json"),
                projects,
            }),
            blocked: Arc::default(),
        };
        store.list().await?;
        Ok(store)
    }

    pub async fn list(&self) -> Result<Catalog> {
        self.exclusive(|_, labels| Ok(labels)).await
    }

    /// Assign or unassign by normalized name. Existing catalog entries win,
    /// including their original display spelling and color.
    pub async fn set_assignment(
        &self,
        workspace_id: &str,
        mut label: WorkspaceLabelDefinition,
        assigned: bool,
    ) -> Result<WorkspaceLabelAssignment> {
        label.name = require_name(&label.name)?;
        let workspace_id = workspace_id.to_owned();
        self.mutate(move |txn, rows| {
            let row = rows
                .iter_mut()
                .find(|row| row.state.workspace_id == workspace_id && !row.archived())
                .ok_or(WorkspaceLabelError::WorkspaceNotFound)?;
            let target = label.name.to_lowercase();
            if let Some(existing) = txn
                .after_labels
                .iter()
                .find(|item| key(&item.name) == target)
            {
                label = existing.clone();
            } else if assigned {
                txn.after_labels.push(label.clone());
            }
            let mut names = row.state.names().to_vec();
            let index = names.iter().position(|name| key(name) == target);
            if assigned != index.is_some() {
                if let Some(index) = index {
                    names.remove(index);
                } else {
                    names.push(label.name.clone());
                }
                txn.replace(&mut row.state, names.clone(), &now_iso()?);
            }
            Ok(WorkspaceLabelAssignment {
                label,
                workspace_labels: names,
            })
        })
        .await
    }

    /// Rename and/or recolor in one commit. A name collision never merges labels.
    pub async fn update(
        &self,
        name: &str,
        new_name: Option<&str>,
        color: Option<WorkspaceLabelColor>,
    ) -> Result<WorkspaceLabelEdit> {
        let from = require_name(name)?.to_lowercase();
        let new_name = new_name.map(require_name).transpose()?;
        self.mutate(move |txn, rows| {
            let index = txn
                .after_labels
                .iter()
                .position(|item| key(&item.name) == from)
                .ok_or(WorkspaceLabelError::LabelNotFound)?;
            let mut label = txn.after_labels[index].clone();
            if let Some(name) = new_name.filter(|name| *name != label.name) {
                let to = name.to_lowercase();
                if to != from && txn.after_labels.iter().any(|item| key(&item.name) == to) {
                    return Err(WorkspaceLabelError::NameTaken);
                }
                txn.rewrite(rows, &from, Some(&name))?;
                label.name = name;
            }
            if let Some(color) = color {
                label.color = color;
            }
            txn.after_labels[index] = label.clone();
            Ok(WorkspaceLabelEdit {
                label,
                affected_workspace_count: txn.after_workspaces.len(),
            })
        })
        .await
    }

    /// Delete inspection counts workspaces, including archived ones, not occurrences.
    pub async fn count_affected_workspaces(&self, name: &str) -> Result<usize> {
        let target = require_name(name)?.to_lowercase();
        self.exclusive(move |files, _| {
            Ok(files
                .rows()?
                .iter()
                .filter(|row| row.state.has(&target))
                .count())
        })
        .await
    }

    pub async fn delete(&self, name: &str) -> Result<usize> {
        let target = require_name(name)?.to_lowercase();
        self.mutate(move |txn, rows| {
            let Some(index) = txn
                .after_labels
                .iter()
                .position(|item| key(&item.name) == target)
            else {
                return Ok(0);
            };
            txn.after_labels.remove(index);
            txn.rewrite(rows, &target, None)?;
            Ok(txn.after_workspaces.len())
        })
        .await
    }

    async fn mutate<T: Send + 'static>(
        &self,
        plan: impl FnOnce(&mut Transaction, &mut [Workspace]) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.exclusive(move |files, labels| {
            let mut rows = files.rows()?;
            let mut txn = Transaction {
                phase: Phase::Prepared,
                after_labels: labels.clone(),
                before_labels: labels,
                before_workspaces: vec![],
                after_workspaces: vec![],
            };
            let result = plan(&mut txn, &mut rows)?;
            if !txn.after_workspaces.is_empty() || txn.before_labels != txn.after_labels {
                files.commit(txn, &rows)?;
            }
            Ok(result)
        })
        .await
    }

    async fn exclusive<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Files, Catalog) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut blocked = self.blocked.clone().lock_owned().await;
        if *blocked {
            return Err(WorkspaceLabelError::StorageUncertain);
        }
        let files = self.files.clone();
        // Move both admission and the whole transaction into the worker so
        // cancellation cannot release a lease between the two file writes.
        tokio::task::spawn_blocking(move || {
            let _lock = files.lock()?;
            let labels = files.recover_and_load()?;
            let result = operation(&files, labels);
            *blocked = matches!(result, Err(WorkspaceLabelError::StorageUncertain));
            result
        })
        .await
        .map_err(StorageError::from)?
    }
}

#[derive(Serialize, Deserialize)]
struct Workspace {
    #[serde(flatten)]
    state: WorkspaceState,
    #[serde(flatten)]
    other: Map<String, Value>,
}

impl Workspace {
    fn archived(&self) -> bool {
        self.other
            .get("archivedAt")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkspaceState {
    workspace_id: String,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    labels: Optional<Vec<String>>,
    updated_at: String,
}

impl WorkspaceState {
    fn names(&self) -> &[String] {
        self.labels.as_ref().map_or(&[], Vec::as_slice)
    }

    fn has(&self, target: &str) -> bool {
        self.names().iter().any(|name| key(name) == target)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Phase {
    Prepared,
    Committed,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Transaction {
    phase: Phase,
    before_labels: Catalog,
    after_labels: Catalog,
    before_workspaces: Vec<WorkspaceState>,
    after_workspaces: Vec<WorkspaceState>,
}

impl Transaction {
    fn replace(&mut self, row: &mut WorkspaceState, names: Vec<String>, now: &str) {
        self.before_workspaces.push(row.clone());
        row.labels = if names.is_empty() {
            Optional::Missing
        } else {
            Optional::Present(names)
        };
        row.updated_at = now.to_owned();
        self.after_workspaces.push(row.clone());
    }

    fn rewrite(
        &mut self,
        rows: &mut [Workspace],
        from: &str,
        to: Option<&str>,
    ) -> crate::Result<()> {
        let now = now_iso()?;
        for row in rows.iter_mut().filter(|row| row.state.has(from)) {
            let names = row
                .state
                .names()
                .iter()
                .filter_map(|name| {
                    if key(name) == from {
                        to.map(str::to_owned)
                    } else {
                        Some(name.clone())
                    }
                })
                .collect();
            self.replace(&mut row.state, names, &now);
        }
        Ok(())
    }
}

struct Files {
    projects: PathBuf,
    catalog: PathBuf,
    workspaces: PathBuf,
    journal: PathBuf,
}

fn read_json<T: DeserializeOwned>(path: &Path) -> crate::Result<Option<T>> {
    Ok(read_optional(path)?
        .map(|bytes| serde_json::from_slice(&bytes))
        .transpose()?)
}

impl Files {
    fn lock(&self) -> crate::Result<File> {
        fs::create_dir_all(&self.projects)?;
        let mut options = File::options();
        options.create(true).truncate(false).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let lock = options.open(self.projects.join("workspace-labels.lock"))?;
        FileExt::lock_exclusive(&lock)?;
        Ok(lock)
    }

    fn rows(&self) -> crate::Result<Vec<Workspace>> {
        let rows: Vec<Workspace> = read_json(&self.workspaces)?.unwrap_or_default();
        let mut ids = HashSet::new();
        for row in &rows {
            if row.state.workspace_id.is_empty()
                || !ids.insert(&row.state.workspace_id)
                || row
                    .other
                    .get("archivedAt")
                    .is_some_and(|v| !v.is_null() && !v.is_string())
            {
                return Err(StorageError::Invalid("invalid workspace registry record"));
            }
        }
        Ok(rows)
    }

    fn recover_and_load(&self) -> crate::Result<Catalog> {
        let pending = read_json::<Transaction>(&self.journal)?;
        if let Some(txn) = &pending
            && matches!(txn.phase, Phase::Prepared)
        {
            self.rollback(txn)?;
            return Ok(txn.before_labels.clone());
        }
        // A committed marker is only cleanup: later edits outrank its images.
        let labels = read_json(&self.catalog)?.unwrap_or_default();
        if pending.is_some() {
            let _ = remove_optional(&self.journal);
        }
        Ok(labels)
    }

    fn commit(&self, mut txn: Transaction, rows: &[Workspace]) -> Result<()> {
        let mut persist = || -> crate::Result<()> {
            write_json_atomic(&self.journal, &txn)?;
            write_json_atomic(&self.catalog, &txn.after_labels)?;
            if !txn.after_workspaces.is_empty() {
                write_json_atomic(&self.workspaces, &rows)?;
            }
            txn.phase = Phase::Committed;
            write_json_atomic(&self.journal, &txn)
        };
        if let Err(error) = persist() {
            // A directory sync can fail *after* rename. Decide from the durable
            // marker, not from how far the in-memory transaction progressed.
            match read_json::<Transaction>(&self.journal) {
                Ok(None) => (),
                Ok(Some(saved)) if matches!(saved.phase, Phase::Prepared) => {
                    self.rollback(&saved)
                        .map_err(|_| WorkspaceLabelError::StorageUncertain)?;
                }
                _ => return Err(WorkspaceLabelError::StorageUncertain),
            }
            return Err(error.into());
        }
        let _ = remove_optional(&self.journal);
        Ok(())
    }

    fn rollback(&self, txn: &Transaction) -> crate::Result<()> {
        let mut rows = self.rows()?;
        let old: HashMap<_, _> = txn
            .before_workspaces
            .iter()
            .map(|s| (&s.workspace_id, s))
            .collect();
        let mut changed = false;
        for row in &mut rows {
            if let Some(&before) = old.get(&row.state.workspace_id)
                && row.state != *before
            {
                row.state = before.clone();
                changed = true;
            }
        }
        write_json_atomic(&self.catalog, &txn.before_labels)?;
        if changed {
            write_json_atomic(&self.workspaces, &rows)?;
        }
        remove_optional(&self.journal)?;
        #[cfg(unix)]
        File::open(&self.projects)?.sync_all()?;
        Ok(())
    }
}

fn now_iso() -> crate::Result<String> {
    let invalid = || StorageError::Invalid("invalid workspace label timestamp");
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| invalid())?;
    let seconds = elapsed.as_secs() as libc::time_t;
    let mut utc = std::mem::MaybeUninit::<libc::tm>::uninit();
    // SAFETY: gmtime_r writes into this local buffer; only read it on success.
    if unsafe { libc::gmtime_r(&seconds, utc.as_mut_ptr()) }.is_null() {
        return Err(invalid());
    }
    let utc = unsafe { utc.assume_init() };
    Ok(format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        utc.tm_year + 1900,
        utc.tm_mon + 1,
        utc.tm_mday,
        utc.tm_hour,
        utc.tm_min,
        utc.tm_sec,
        elapsed.subsec_millis()
    ))
}

//! Daemon-owned PTYs. Short sharded lookups never span process or disk I/O.
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, Weak},
};

use paseo_pty::{Session, SessionOptions, TerminalManager, TerminalSize};
use serde_json::{Value, json};
use tokio::sync::{OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

use crate::{
    dispatch::{DispatchError, Result, now, text},
    sharded::ShardedIndex,
    terminal_screen::TerminalScreen,
};

const MAX_TERMINALS: usize = 32;
pub(crate) const MAX_TERMINAL_INPUT_BYTES: usize = 64 * 1024;

pub(crate) type SizeConnection = OnceLock<tokio::task::Id>;

pub(crate) enum SizeSource {
    // A terminal must not keep its owning connection alive. All of the
    // connection's slots share one token, including across re-subscriptions.
    Socket(Weak<SizeConnection>),
    Json(tokio::task::Id),
}

impl SizeSource {
    fn same_connection(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Socket(a), Self::Socket(b)) => a.ptr_eq(b),
            (Self::Json(a), Self::Json(b)) => a == b,
            (Self::Socket(socket), Self::Json(lane)) | (Self::Json(lane), Self::Socket(socket)) => {
                socket.upgrade().is_some_and(|id| id.get() == Some(lane))
            }
        }
    }
}

struct InputState {
    size: Option<TerminalSize>,
    owner: Option<SizeSource>,
}

pub(crate) struct TerminalRecord {
    pub id: String,
    pub cwd: PathBuf,
    pub workspace_id: String,
    pub session: Session,
    pub screen: TerminalScreen,
    name: String,
    is_script: bool,
    title: Mutex<Option<String>>,
    created_at: String,
    // Input backpressure is local to this terminal; kill never needs this lock.
    input: tokio::sync::Mutex<InputState>,
    _permit: OwnedSemaphorePermit,
}

impl TerminalRecord {
    pub fn info(&self) -> Value {
        let mut info = json!({"id":self.id,"cwd":self.cwd,"workspaceId":self.workspace_id,
            "name":self.name,"createdAt":self.created_at,"isScript":self.is_script});
        if let Some(title) = &*self.title.lock().unwrap() {
            info["title"] = json!(title);
        }
        info
    }

    pub async fn write(&self, bytes: &[u8]) -> Result<()> {
        if self.is_script {
            return Err(DispatchError::invalid("Service terminals are read-only"));
        }
        if bytes.len() > MAX_TERMINAL_INPUT_BYTES {
            return Err(DispatchError::invalid("Terminal input exceeds chunk limit"));
        }
        let _input = self.input.lock().await;
        self.session
            .write(bytes)
            .await
            .map_err(|_| DispatchError::conflict("Terminal input is closed"))
    }

    pub async fn resize(&self, source: SizeSource, value: &Value) -> Result<()> {
        let size = parse_size(value)?;
        let claim = match value.get("intent") {
            None => true, // Legacy resize (including restore.size) implicitly claims.
            Some(intent) if intent == "claim" => true,
            Some(intent) if intent == "update" => false,
            Some(_) => return Err(DispatchError::invalid("Invalid terminal resize intent")),
        };
        if self.is_script {
            // Subscribers can request an initial size. Keep the service PTY fixed.
            return Ok(());
        }
        let mut input = self.input.lock().await;
        let current = input
            .owner
            .as_ref()
            .is_some_and(|owner| owner.same_connection(&source));
        if !claim && !current {
            return Ok(());
        }
        // Even an equal-size claim transfers ownership. Prefer a weak socket
        // token once available, including after a JSON-only initial claim.
        if !current || matches!(source, SizeSource::Socket(_)) {
            input.owner = Some(source);
        }
        if input.size != Some(size) {
            // A cancelled waiter may have already queued the screen command.
            // Don't skip the next resize based on a now uncertain old size.
            input.size = None;
            self.screen.resize(size).await?;
            input.size = Some(size);
        }
        Ok(())
    }
}

pub(crate) fn parse_size(value: &Value) -> Result<TerminalSize> {
    let dimension = |key| {
        value[key]
            .as_f64()
            .filter(|number| {
                number.is_finite()
                    && number.fract() == 0.0
                    && (1.0..=f64::from(u16::MAX)).contains(number)
            })
            .map(|number| number as u16)
            .ok_or_else(|| {
                DispatchError::invalid("Terminal dimensions must be positive 16-bit integers")
            })
    };
    let size = TerminalSize {
        rows: dimension("rows")?,
        cols: dimension("cols")?,
    };
    if size.rows > 128 || size.cols > 256 {
        return Err(DispatchError::invalid(
            "Terminal screen exceeds 128 rows or 256 columns",
        ));
    }
    Ok(size)
}

pub(crate) struct TerminalService {
    manager: TerminalManager,
    records: ShardedIndex<String, Arc<TerminalRecord>>,
    capacity: Arc<Semaphore>,
    changes: tokio::sync::broadcast::Sender<()>,
    home: PathBuf,
}

impl TerminalService {
    pub fn new(home: &Path) -> Arc<Self> {
        let (changes, _) = tokio::sync::broadcast::channel(32);
        Arc::new(Self {
            manager: TerminalManager::new(),
            records: ShardedIndex::new(16),
            capacity: Arc::new(Semaphore::new(MAX_TERMINALS)),
            changes,
            home: home.join("terminal-home"),
        })
    }

    pub(crate) fn subscribe_changes(&self) -> tokio::sync::broadcast::Receiver<()> {
        self.changes.subscribe()
    }

    pub(crate) fn notify_changed(&self) {
        let _ = self.changes.send(());
    }

    pub async fn get(&self, id: &str) -> Result<Arc<TerminalRecord>> {
        self.records
            .read(&id.to_owned(), |record| record.cloned())
            .await
            .ok_or_else(|| DispatchError::not_found("Terminal not found"))
    }

    pub async fn list(&self) -> Vec<Arc<TerminalRecord>> {
        let mut records = self.records.collect(Arc::clone).await;
        records.sort_by(|a, b| a.id.cmp(&b.id));
        records
    }

    /// Registration and the workspace guard survive a dropped request future.
    /// TerminalManager owns creation and shutdown even before metadata is ready.
    pub async fn create(
        self: &Arc<Self>,
        request: &Value,
        cwd: PathBuf,
        workspace_id: String,
        guard: OwnedMutexGuard<()>,
    ) -> Result<Value> {
        if request.get("agentId").is_some() {
            return Err(DispatchError::unsupported(
                "Agent-backed terminals are not supported",
            ));
        }
        if let Some(colors) = request.get("defaultColors")
            && !colors.is_object()
        {
            return Err(DispatchError::invalid("Invalid terminal defaultColors"));
        }
        let name = request["name"].as_str().unwrap_or("Terminal").trim();
        if name.is_empty() || name.len() > 200 {
            return Err(DispatchError::invalid(
                "Terminal name must contain 1 to 200 bytes",
            ));
        }
        let mut options = SessionOptions::new(&cwd);
        if let Some(command) = request.get("command") {
            let command = command
                .as_str()
                .ok_or_else(|| DispatchError::invalid("Invalid terminal command"))?;
            if command.is_empty() || command.len() > 4096 || command.contains('\0') {
                return Err(DispatchError::invalid("Invalid terminal command"));
            }
            options.command = command.into();
        }
        if let Some(args) = request["args"].as_array() {
            if args.len() > 128 {
                return Err(DispatchError::invalid("Too many terminal arguments"));
            }
            for arg in args {
                let arg = arg
                    .as_str()
                    .ok_or_else(|| DispatchError::invalid("Invalid terminal argument"))?;
                if arg.len() > 4096 || arg.contains('\0') {
                    return Err(DispatchError::invalid("Invalid terminal argument"));
                }
                options.args.push(OsString::from(arg));
            }
        }
        if let Some(size) = request.get("size") {
            options.size = parse_size(size)?;
        }
        // Never inherit provider credentials or the host's HOME into test PTYs.
        options.inherit_env = false;
        options
            .env
            .insert("HOME".into(), self.home.clone().into_os_string());
        options.env.insert(
            "PATH".into(),
            std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()),
        );
        options.env.insert("TERM".into(), "xterm-256color".into());
        options.env.insert("LANG".into(), "C.UTF-8".into());
        let service = self.clone();
        let name = name.to_owned();
        tokio::spawn(async move {
            let _workspace_guard = guard;
            let record = service
                .launch(options, cwd, workspace_id, name, false)
                .await?;
            let info = record.info();
            let ended = record.session.clone();
            // wait() observes even an exit that preceded registration, and only
            // completes once final PTY output and the process tree are reaped.
            // Retain the bounded record for final screen restore, but active
            // snapshots omit exited sessions. The watcher never owns the service.
            let weak = Arc::downgrade(&service);
            tokio::spawn(async move {
                ended.wait().await;
                if let Some(service) = weak.upgrade() {
                    service.notify_changed();
                }
            });
            Ok(info)
        })
        .await
        .map_err(|_| DispatchError::internal("Terminal creation task failed"))?
    }

    /// The caller owns the workspace guard and the exit watcher.
    pub(crate) async fn launch(
        &self,
        options: SessionOptions,
        cwd: PathBuf,
        workspace_id: String,
        name: String,
        is_script: bool,
    ) -> Result<Arc<TerminalRecord>> {
        let permit = self.capacity.clone().try_acquire_owned().map_err(|_| {
            DispatchError::conflict("Terminal capacity reached; close an existing terminal")
        })?;
        tokio::fs::create_dir_all(&self.home)
            .await
            .map_err(|_| DispatchError::internal("Terminal home initialization failed"))?;
        let id = format!("term_{}", Uuid::new_v4().simple());
        let size = options.size;
        let session = self
            .manager
            .create(&id, options)
            .await
            .map_err(|_| DispatchError::internal("Terminal process creation failed"))?;
        let record = Arc::new(TerminalRecord {
            id: id.clone(),
            cwd,
            workspace_id,
            screen: TerminalScreen::start(session.clone(), size),
            session,
            name,
            is_script,
            title: Mutex::new(None),
            created_at: now(),
            input: tokio::sync::Mutex::new(InputState {
                size: Some(size),
                owner: None,
            }),
            _permit: permit,
        });
        self.records
            .write(&id, |records| {
                records.insert(id.clone(), record.clone());
            })
            .await;
        self.notify_changed();
        Ok(record)
    }

    pub async fn rename(&self, request: &Value) -> Result<()> {
        let title = text(request, "title")?.trim();
        if title.is_empty() || title.len() > 200 {
            return Err(DispatchError::invalid(
                "Terminal title must contain 1 to 200 bytes",
            ));
        }
        let terminal = self.get(text(request, "terminalId")?).await?;
        if terminal.is_script {
            return Err(DispatchError::invalid("Service terminals are read-only"));
        }
        *terminal.title.lock().unwrap() = Some(title.to_owned());
        self.notify_changed();
        Ok(())
    }

    pub async fn kill(&self, id: &str) -> bool {
        let record = self
            .records
            .read(&id.to_owned(), |record| record.cloned())
            .await;
        let Some(record) = record else {
            return false;
        };
        // Only workspace.script.stop owns script teardown. A generic kill or
        // close_items request cannot skip authorization and the tunnel drain.
        if record.is_script {
            return false;
        }
        self.close_record(&record).await;
        true
    }

    pub(crate) async fn close_record(&self, record: &TerminalRecord) {
        // Keep the record (and capacity permit) until the entire tree is reaped.
        record.session.close().await;
        self.manager.remove(&record.id);
        self.records
            .write(&record.id, |records| {
                records.remove(&record.id);
            })
            .await;
        self.notify_changed();
    }

    pub async fn kill_workspace(&self, workspace_id: &str) {
        let mut closing = tokio::task::JoinSet::new();
        for record in self.list().await {
            if record.workspace_id == workspace_id {
                closing.spawn(async move {
                    record.session.close().await;
                    record
                });
            }
        }
        while let Some(Ok(record)) = closing.join_next().await {
            self.manager.remove(&record.id);
            self.records
                .write(&record.id, |records| {
                    records.remove(&record.id);
                })
                .await;
        }
        self.notify_changed();
    }

    pub async fn shutdown(&self) {
        self.capacity.close();
        self.manager.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resource_locks::ResourceLocks;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exited_records_keep_capacity_until_closed_and_shutdown_rejects_creation() {
        let home = tempfile::tempdir().unwrap();
        let mut service = TerminalService::new(home.path());
        Arc::get_mut(&mut service).unwrap().capacity = Arc::new(Semaphore::new(2));
        let locks = ResourceLocks::default();
        let request = json!({"command":"/bin/true"});
        let mut ids = vec![];
        for _ in 0..2 {
            let guard = locks.lock("workspace".into()).await;
            let info = service
                .create(&request, home.path().to_owned(), "workspace".into(), guard)
                .await
                .unwrap();
            let id = info["id"].as_str().unwrap().to_owned();
            service.get(&id).await.unwrap().session.wait().await;
            ids.push(id);
        }
        let guard = locks.lock("workspace".into()).await;
        assert_eq!(
            service
                .create(&request, home.path().to_owned(), "workspace".into(), guard)
                .await
                .unwrap_err()
                .code,
            "CONFLICT"
        );
        assert_eq!(service.list().await.len(), 2);
        assert!(service.kill(&ids[0]).await);
        let guard = locks.lock("workspace".into()).await;
        service
            .create(&request, home.path().to_owned(), "workspace".into(), guard)
            .await
            .unwrap();
        service.shutdown().await;
        let guard = locks.lock("workspace".into()).await;
        assert_eq!(
            service
                .create(&request, home.path().to_owned(), "workspace".into(), guard)
                .await
                .unwrap_err()
                .code,
            "CONFLICT"
        );
    }
}

#[cfg(test)]
#[path = "terminal_admission_tests.rs"]
mod terminal_admission_tests;

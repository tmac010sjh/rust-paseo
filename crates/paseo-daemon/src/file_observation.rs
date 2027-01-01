//! Connection-scoped text reads and metadata snapshots. File descriptors are
//! opened beneath the same checked directory on every sample. No ambient cwd.
use crate::dispatch::{DispatchError, Result, reply};
use crate::session_context::SessionContext;
use paseo_protocol::{
    Optional,
    file::{FileEncoding, FileExplorerFile, FileKind, FileRequest},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Semaphore, task::JoinHandle};

const LIMIT: u64 = 256 * 1024;
static READERS: Semaphore = Semaphore::const_new(8);
const DENIED: &str = "File access denied";
const LARGE: &str = "File is too large to display";

#[derive(Clone)]
struct Target {
    home: PathBuf,
    cwd: String,
    path: String,
}

impl Target {
    fn new(home: &Path, cwd: &str, path: &str) -> Result<Self> {
        let root = Path::new(cwd);
        let relative = Path::new(path);
        if !root.is_absolute()
            || root.components().any(|part| part == Component::ParentDir)
            || path.is_empty()
            || !relative
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
            || cwd.len() > 4096
            || path.len() > 4096
            || cwd.contains('\0')
            || path.contains('\0')
        {
            return Err(DispatchError::invalid("Invalid file path"));
        }
        Ok(Self {
            home: home.to_owned(),
            cwd: cwd.to_owned(),
            path: path.to_owned(),
        })
    }

    async fn sample(
        &self,
        bytes: Option<u64>,
    ) -> std::result::Result<Option<FileExplorerFile>, &'static str> {
        let slot = READERS.acquire().await.map_err(|_| DENIED)?;
        let target = self.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            target.open(bytes)
        })
        .await
        .map_err(|_| DENIED)?
    }

    fn open(
        &self,
        bytes: Option<u64>,
    ) -> std::result::Result<Option<FileExplorerFile>, &'static str> {
        use rustix::fs::{CWD, Mode, OFlags, openat};
        let home = fs::canonicalize(&self.home).map_err(|_| DENIED)?;
        let root = Path::new(&self.cwd);
        let path = root.join(&self.path);
        if path.starts_with(&home)
            || ["/proc", "/sys", "/dev"]
                .iter()
                .any(|base| path.starts_with(base))
        {
            return Err(DENIED);
        }
        // Walk from the filesystem root, rejecting symlinks at every component.
        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
        let mut parent =
            openat(CWD, "/", flags | OFlags::DIRECTORY, Mode::empty()).map_err(|_| DENIED)?;
        for part in path.parent().ok_or(DENIED)?.components() {
            if let Component::Normal(name) = part {
                parent = openat(&parent, name, flags | OFlags::DIRECTORY, Mode::empty())
                    .map_err(|_| DENIED)?;
            }
        }
        let mut file = match openat(
            &parent,
            path.file_name().ok_or(DENIED)?,
            flags | OFlags::NOCTTY,
            Mode::empty(),
        ) {
            Ok(fd) => File::from(fd),
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(_) => return Err(DENIED),
        };
        let metadata = file.metadata().map_err(|_| DENIED)?;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(DENIED);
        }
        let size = metadata.len();
        let limit = bytes.unwrap_or(LIMIT).min(LIMIT);
        if size > limit {
            return Err(LARGE);
        }
        let check = || -> std::result::Result<(), &'static str> {
            let live = fs::symlink_metadata(&path).map_err(|_| DENIED)?;
            if !live.is_file()
                || live.nlink() != 1
                || live.dev() != metadata.dev()
                || live.ino() != metadata.ino()
                || live.ctime() != metadata.ctime()
                || live.ctime_nsec() != metadata.ctime_nsec()
                || fs::canonicalize(&path).map_err(|_| DENIED)? != path
            {
                return Err(DENIED);
            }
            Ok(())
        };
        check()?;
        let content = if bytes.is_some() {
            let mut buf = Vec::with_capacity(size as usize);
            (&mut file)
                .take(limit + 1)
                .read_to_end(&mut buf)
                .map_err(|_| DENIED)?;
            check()?;
            if buf.len() as u64 != size || buf.contains(&0) {
                return Err(DENIED);
            }
            Optional::Present(String::from_utf8(buf).map_err(|_| "Not a text file")?)
        } else {
            Optional::Missing
        };
        let modified_at =
            chrono::DateTime::<chrono::Utc>::from(metadata.modified().map_err(|_| DENIED)?)
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        Ok(Some(FileExplorerFile {
            path: self.path.clone(),
            kind: FileKind::Text,
            encoding: FileEncoding::Utf8,
            content,
            mime_type: Optional::Missing,
            size: size.into(),
            modified_at,
            revision: Optional::Missing,
        }))
    }
    async fn version(&self) -> Value {
        match self.sample(None).await {
            Ok(Some(file)) => {
                json!({"status":"ready","cwd":self.cwd,"path":self.path,"size":file.size,"modifiedAt":file.modified_at})
            }
            Ok(None) => json!({"status":"missing","cwd":self.cwd,"path":self.path}),
            Err(error) => json!({"status":"error","cwd":self.cwd,"path":self.path,"error":error}),
        }
    }
}

pub(crate) async fn read(
    home: &Path,
    cwd: &str,
    path: &str,
    max: u64,
) -> std::result::Result<FileExplorerFile, &'static str> {
    Target::new(home, cwd, path)
        .map_err(|_| DENIED)?
        .sample(Some(max))
        .await?
        .ok_or("File not found")
}

#[derive(Default)]
pub(crate) struct Observations(Mutex<BTreeMap<String, JoinHandle<()>>>);
impl Observations {
    pub(crate) fn release(&self, id: &str) -> bool {
        if let Some(task) = self.0.lock().unwrap().remove(id) {
            task.abort();
            true
        } else {
            false
        }
    }
    pub(crate) fn shutdown(&self) {
        for (_, task) in std::mem::take(&mut *self.0.lock().unwrap()) {
            task.abort();
        }
    }
}

// Enqueue the snapshot under the same fence as updates and release. A cancelled
// read may finish on a blocking worker but cannot publish after a release ack.
pub(crate) async fn route(
    home: &Path,
    context: Option<&Arc<SessionContext>>,
    request: Value,
) -> Result<()> {
    let ctx = context.ok_or_else(|| DispatchError::coded("access_denied", DENIED))?;
    crate::dispatch::folder_routes::authorize(Some(ctx))?;
    let input: FileRequest = serde_json::from_value(request)
        .map_err(|_| DispatchError::invalid("Invalid file subscription"))?;
    let rid = input.request_id();
    if rid.is_empty() || rid.len() > 512 {
        return Err(DispatchError::invalid("Invalid file request ID"));
    }
    let fail = || {
        ctx.stopping.send_replace(true);
        DispatchError::conflict("Session output queue is full")
    };
    match input {
        FileRequest::Subscribe(ref sub) => {
            let id = if ctx.owned {
                uuid::Uuid::new_v4().to_string()
            } else {
                sub.subscription_id
                    .clone()
                    .into_option()
                    .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
            };
            if id.is_empty() || id.len() > 512 {
                return Err(DispatchError::invalid("Invalid subscription ID"));
            }
            let target = Target::new(home, &sub.cwd, &sub.path)?;
            let mut previous = target.version().await;
            let mut owners = ctx.files.0.lock().unwrap();
            if *ctx.stopping.borrow() || owners.len() >= 16 || owners.contains_key(&id) {
                return Err(DispatchError::conflict("File subscription unavailable"));
            }
            ctx.outbound
                .try_send(reply(
                    "fs.file.subscribe.response",
                    json!({"requestId":rid,"subscriptionId":id,"initial":previous}),
                ))
                .map_err(|_| fail())?;
            let weak = Arc::downgrade(ctx);
            owners.insert(
                id.clone(),
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        let current = target.version().await;
                        if current == previous {
                            continue;
                        }
                        let Some(ctx) = weak.upgrade() else {
                            break;
                        };
                        let owners = ctx.files.0.lock().unwrap();
                        if *ctx.stopping.borrow()
                            || owners
                                .get(&id)
                                .is_none_or(|task| task.id() != tokio::task::id())
                        {
                            break;
                        }
                        if ctx
                            .outbound
                            .try_send(reply(
                                "fs.file.update",
                                json!({"subscriptionId":id,"version":current}),
                            ))
                            .is_err()
                        {
                            ctx.stopping.send_replace(true);
                            break;
                        }
                        previous = current;
                    }
                }),
            );
        }
        FileRequest::Unsubscribe(ref sub) => {
            ctx.files.release(&sub.subscription_id);
            ctx.outbound
                .try_send(reply(
                    "fs.file.unsubscribe.response",
                    json!({"requestId":rid,"subscriptionId":sub.subscription_id}),
                ))
                .map_err(|_| fail())?;
        }
        _ => return Err(DispatchError::invalid("Expected file subscription")),
    }
    Ok(())
}

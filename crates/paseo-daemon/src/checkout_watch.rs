//! Linux hints for prompt checkout updates. Timer reads remain authoritative
//! when a watch is unavailable, a nested file changes, or events are lost.
use rustix::fs::inotify::{self, CreateFlags, WatchFlags};
use std::{
    collections::HashMap,
    mem::MaybeUninit,
    os::fd::OwnedFd,
    path::PathBuf,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

// One descriptor per pipeline. Multiple paths may refer to the same inode,
// including a new owner arriving before the old one has been pruned.
#[derive(Clone, Default)]
pub(super) struct Watches(Arc<Mutex<Option<Active>>>);
struct Active {
    fd: OwnedFd,
    owners: HashMap<i32, Vec<Owner>>,
}
struct Owner {
    changed: Weak<AtomicBool>,
    metadata: bool,
}

impl Watches {
    pub(super) async fn register(
        &self,
        root: PathBuf,
        git_dir: PathBuf,
        changed: Weak<AtomicBool>,
    ) {
        let shared = self.0.clone();
        // Resolving a path can block. The registry and Git gates are never
        // held here, and the reconciliation tick skips a busy watcher.
        let _ = tokio::task::spawn_blocking(move || {
            let mut guard = shared.lock().unwrap();
            if guard.is_none() {
                let Ok(fd) = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC) else {
                    return;
                };
                *guard = Some(Active {
                    fd,
                    owners: HashMap::new(),
                });
            }
            let active = guard.as_mut().unwrap();
            let flags = WatchFlags::CLOSE_WRITE
                | WatchFlags::CREATE
                | WatchFlags::DELETE
                | WatchFlags::MOVE
                | WatchFlags::ATTRIB
                | WatchFlags::ONLYDIR;
            for (dir, metadata) in [(root, false), (git_dir, true)] {
                if let Ok(wd) = inotify::add_watch(&active.fd, dir, flags) {
                    active.owners.entry(wd).or_default().push(Owner {
                        changed: changed.clone(),
                        metadata,
                    });
                }
            }
        })
        .await;
    }

    pub(super) fn poll(&self) {
        let Ok(mut guard) = self.0.try_lock() else {
            return;
        };
        let Some(active) = guard.as_mut() else { return };
        active.owners.retain(|wd, owners| {
            owners.retain(|owner| owner.changed.strong_count() > 0);
            if owners.is_empty() {
                let _ = inotify::remove_watch(&active.fd, *wd);
            }
            !owners.is_empty()
        });
        if active.owners.is_empty() {
            *guard = None;
            return;
        }
        // One nonblocking read per tick bounds work even during a noisy build.
        let mut buf = [MaybeUninit::uninit(); 8192];
        let mut reader = inotify::Reader::new(&active.fd, &mut buf);
        while let Ok(event) = reader.next() {
            if let Some(owners) = active.owners.get(&event.wd()) {
                for owner in owners {
                    // Do not react to transient lock files from Git itself.
                    if owner.metadata
                        && !matches!(
                            event.file_name().map(|name| name.to_bytes()),
                            Some(b"HEAD" | b"index" | b"config" | b"packed-refs")
                        )
                    {
                        continue;
                    }
                    if let Some(changed) = owner.changed.upgrade() {
                        changed.store(true, Ordering::Relaxed);
                    }
                }
            }
            if reader.is_buffer_empty() {
                break;
            }
        }
    }

    #[cfg(test)]
    pub(super) fn active(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }
}

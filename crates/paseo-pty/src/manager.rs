use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{Session, SessionOptions};
use tokio::sync::watch;

const SHARDS: usize = 16;

enum Entry {
    Starting(watch::Receiver<()>),
    Ready(Session),
}

struct State {
    shards: [Mutex<HashMap<String, Entry>>; SHARDS],
    closed: AtomicBool,
}

impl State {
    fn shard(&self, id: &str) -> usize {
        let mut hash = DefaultHasher::new();
        id.hash(&mut hash);
        hash.finish() as usize % SHARDS
    }

    fn stop(&self) -> (Vec<Session>, Vec<watch::Receiver<()>>) {
        self.closed.store(true, Ordering::Release);
        let mut sessions = vec![];
        let mut pending = vec![];
        for shard in &self.shards {
            for entry in shard.lock().unwrap().values() {
                match entry {
                    Entry::Ready(session) => {
                        session.request_close();
                        sessions.push(session.clone());
                    }
                    Entry::Starting(done) => pending.push(done.clone()),
                }
            }
        }
        (sessions, pending)
    }
}

struct Owner(Arc<State>);
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Sharded registry. IDs remain reserved after process exit so replay/status can
/// be inspected until `remove` is called. Shutdown permanently rejects new creates.
/// Dropping the last manager handle requests cleanup of every managed session,
/// even if external Session handles still exist.
#[derive(Clone)]
pub struct TerminalManager(Arc<Owner>);

impl Default for TerminalManager {
    fn default() -> Self {
        Self::new()
    }
}

impl TerminalManager {
    pub fn new() -> Self {
        Self(Arc::new(Owner(Arc::new(State {
            shards: std::array::from_fn(|_| Mutex::new(HashMap::new())),
            closed: AtomicBool::new(false),
        }))))
    }

    /// An ID is reserved before starting any process. Concurrent duplicate
    /// creates return AlreadyExists instead of spawning duplicate PTYs. Once
    /// reserved, creation survives cancellation of its caller and remains owned
    /// by the registry; shutdown also waits for these in-flight creations.
    pub async fn create(
        &self,
        id: impl Into<String>,
        options: SessionOptions,
    ) -> io::Result<Session> {
        let id = id.into();
        if id.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "empty terminal ID",
            ));
        }
        let state = self.0.0.clone();
        let shard_index = state.shard(&id);
        let (done, receiver) = watch::channel(());
        {
            let mut shard = state.shards[shard_index].lock().unwrap();
            if state.closed.load(Ordering::Acquire) {
                return Err(manager_closed());
            }
            if shard.contains_key(&id) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "terminal ID already exists",
                ));
            }
            shard.insert(id.clone(), Entry::Starting(receiver));
        }
        let registration = Registration {
            state,
            id,
            shard: shard_index,
            done: Some(done),
        };
        tokio::spawn(async move {
            let session = Session::spawn(options).await?;
            let accepted = {
                let mut shard = registration.state.shards[registration.shard]
                    .lock()
                    .unwrap();
                if registration.state.closed.load(Ordering::Acquire) {
                    false
                } else {
                    shard.insert(registration.id.clone(), Entry::Ready(session.clone()));
                    true
                }
            };
            if !accepted {
                session.close().await;
                return Err(manager_closed());
            }
            drop(registration);
            Ok(session)
        })
        .await
        .map_err(io::Error::other)?
    }

    pub fn get(&self, id: &str) -> Option<Session> {
        let state = &self.0.0;
        let shard = state.shards[state.shard(id)].lock().unwrap();
        match shard.get(id) {
            Some(Entry::Ready(session)) => Some(session.clone()),
            _ => None,
        }
    }

    pub fn list(&self) -> Vec<(String, Session)> {
        let mut result = vec![];
        for shard in &self.0.0.shards {
            for (id, entry) in shard.lock().unwrap().iter() {
                if let Entry::Ready(session) = entry {
                    result.push((id.clone(), session.clone()));
                }
            }
        }
        result.sort_by(|a, b| a.0.cmp(&b.0));
        result
    }

    /// Transfers ownership of a fully created session to the caller. It does not
    /// kill the process. Pending IDs cannot be removed; shutdown handles those.
    pub fn remove(&self, id: &str) -> Option<Session> {
        let state = &self.0.0;
        let mut shard = state.shards[state.shard(id)].lock().unwrap();
        if !matches!(shard.get(id), Some(Entry::Ready(_))) {
            return None;
        }
        match shard.remove(id) {
            Some(Entry::Ready(session)) => Some(session),
            _ => unreachable!(),
        }
    }

    pub fn is_shutdown(&self) -> bool {
        self.0.0.closed.load(Ordering::Acquire)
    }

    /// Closes all processes concurrently, then waits for all registered and
    /// in-flight sessions to be cleaned up. Multiple callers may await shutdown.
    pub async fn shutdown(&self) {
        let (sessions, pending) = self.0.0.stop();
        for session in sessions {
            session.wait().await;
        }
        for mut done in pending {
            // Registration owns the only Sender; its drop marks completion.
            while done.changed().await.is_ok() {}
        }
    }
}

fn manager_closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "terminal manager is shut down")
}

struct Registration {
    state: Arc<State>,
    id: String,
    shard: usize,
    done: Option<watch::Sender<()>>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut shard = self.state.shards[self.shard].lock().unwrap();
        let owns_reservation = match shard.get(&self.id) {
            Some(Entry::Starting(receiver)) => self
                .done
                .as_ref()
                .is_some_and(|done| receiver.same_channel(&done.subscribe())),
            _ => false,
        };
        if owns_reservation {
            shard.remove(&self.id);
        }
        self.done.take();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shutdown_waits_for_registration_drop_even_across_notifications() {
        let manager = TerminalManager::new();
        let state = manager.0.0.clone();
        let id = "pending".to_owned();
        let shard = state.shard(&id);
        let (done, receiver) = watch::channel(());
        state.shards[shard]
            .lock()
            .unwrap()
            .insert(id.clone(), Entry::Starting(receiver));
        let registration = Registration {
            state,
            id,
            shard,
            done: Some(done),
        };
        let mut shutdown = std::pin::pin!(manager.shutdown());
        for notified in [false, true] {
            if notified {
                registration.done.as_ref().unwrap().send(()).unwrap();
            }
            std::future::poll_fn(|cx| {
                assert!(shutdown.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            assert!(manager.is_shutdown());
            assert!(manager.remove("pending").is_none());
            assert_eq!(registration.done.as_ref().unwrap().receiver_count(), 2);
        }
        drop(registration);
        tokio::time::timeout(std::time::Duration::from_secs(2), shutdown)
            .await
            .unwrap();
        assert!(manager.0.0.shards[shard].lock().unwrap().is_empty());
    }

    #[test]
    fn stale_registration_cannot_remove_a_new_reservation_for_the_same_id() {
        let manager = TerminalManager::new();
        let state = manager.0.0.clone();
        let id = "reused".to_string();
        let index = state.shard(&id);
        let (old_done, old_rx) = watch::channel(());
        state.shards[index]
            .lock()
            .unwrap()
            .insert(id.clone(), Entry::Starting(old_rx));
        let old = Registration {
            state: state.clone(),
            id: id.clone(),
            shard: index,
            done: Some(old_done),
        };
        // Equivalent to removal/reuse after the old create published Ready, but
        // before its Registration guard got a chance to drop on another thread.
        let (_new_done, new_rx) = watch::channel(());
        state.shards[index]
            .lock()
            .unwrap()
            .insert(id.clone(), Entry::Starting(new_rx.clone()));
        drop(old);
        assert!(matches!(state.shards[index].lock().unwrap().get(&id),
            Some(Entry::Starting(receiver)) if receiver.same_channel(&new_rx)));
    }
}

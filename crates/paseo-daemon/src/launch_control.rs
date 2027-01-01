//! Only race cancel-safe provider waits. A durable write, an admitted stop
//! or a process join must keep its owner and agent lock through completion.
use super::*;
use tokio::{sync::OwnedMutexGuard, time::timeout_at};

pub(super) const START_CANCELED: &str = "START_CANCELED";
const SEND_LOCK_WAIT: Duration = Duration::from_secs(5);
// Share one budget across process admission, startup and native acceptance.
// Reserve the last ten seconds of the caller's 30s for cleanup and persistence.
const SEND_LAUNCH_BUDGET: Duration = Duration::from_secs(20);

#[derive(Default)]
pub(super) struct LaunchState {
    stops: usize,
    deadline: Option<Instant>,
    receipt_owned: bool,
}

impl LaunchState {
    pub(super) fn check(&self) -> Result<()> {
        // A negotiated receipt has its own response deadline. After admission,
        // its owner must finish even if the caller disconnects or stop waits.
        if self.receipt_owned {
            return Ok(());
        }
        if self.stops != 0 {
            return Err(DispatchError::coded(
                START_CANCELED,
                "Agent stop interrupted provider startup",
            ));
        }
        if self.deadline.is_some_and(|at| Instant::now() >= at) {
            return Err(DispatchError::coded(
                "SEND_TIMEOUT",
                "Send deadline expired during provider startup; check the timeline before retrying",
            ));
        }
        Ok(())
    }
}

// timeout_at polls the acquisition first. If the runtime resumes with both
// ready, drop the late guard before the request can have any side effects.
async fn acquire_before<T>(deadline: Instant, acquire: impl Future<Output = T>) -> Option<T> {
    timeout_at(deadline, acquire)
        .await
        .ok()
        .filter(|_| Instant::now() < deadline)
}

// Stop intent must survive a late subscriber, but never a dropped waiter.
// A send owns its deadline exclusively under the per-agent request lock.
enum Registration {
    Stop(Arc<watch::Sender<LaunchState>>),
    Send(Arc<watch::Sender<LaunchState>>),
}

impl Drop for Registration {
    fn drop(&mut self) {
        match self {
            Self::Stop(state) => state.send_modify(|s| s.stops -= 1),
            Self::Send(state) => state.send_modify(|s| {
                s.deadline = None;
                s.receipt_owned = false;
            }),
        }
    }
}

impl ProviderRuns {
    pub(crate) async fn lock_for_stop(
        &self,
        id: &str,
        deadline: Instant,
    ) -> Option<OwnedMutexGuard<()>> {
        let state = acquire_before(deadline, self.inner.launches.get(id.to_owned())).await?;
        state.send_modify(|s| s.stops += 1);
        let _registration = Registration::Stop(state);
        acquire_before(deadline, self.inner.agent_locks.lock(id.to_owned())).await
    }

    pub(crate) async fn send_request(
        &self,
        id: &str,
        request: &Value,
        active_turn_behaviors: bool,
        ack: Option<&SendAck>,
    ) -> Result<(SendOutcome, String)> {
        let started = Instant::now();
        let guard = acquire_before(
            ack.map_or(started + SEND_LOCK_WAIT, SendAck::deadline),
            self.inner.agent_locks.lock(id.to_owned()),
        )
        .await;
        let Some(_guard) = guard else {
            SendAck::before(ack, SendPhase::Waiting("agent_lock"))?;
            return Err(DispatchError::conflict(
                "Send timed out waiting for agent_lock; message was not admitted; retry",
            ));
        };
        SendAck::before(ack, SendPhase::Waiting("agent_lock"))?;
        let state = self.inner.launches.get(id.to_owned()).await;
        state.send_modify(|s| {
            s.receipt_owned = ack.is_some();
            s.deadline = ack.is_none().then_some(started + SEND_LAUNCH_BUDGET);
        });
        let _registration = Registration::Send(state);
        self.send_with_receipt(request, active_turn_behaviors, ack)
            .await
    }

    pub(super) async fn launch_interrupted(&self, id: &str) -> DispatchError {
        let state = self.inner.launches.get(id.to_owned()).await;
        let mut events = state.subscribe();
        loop {
            let deadline = {
                let current = events.borrow_and_update();
                if let Err(error) = current.check() {
                    return error;
                }
                current.deadline
            };
            // Keep the sender alive and recheck the current state after either
            // a stop notification or the shared send deadline.
            if let Some(deadline) = deadline {
                let _ = timeout_at(deadline, events.changed()).await;
            } else {
                let _ = events.changed().await;
            }
        }
    }

    pub(super) async fn wait_for_launch<T>(
        &self,
        id: &str,
        waiting: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::select! {
            biased;
            error = self.launch_interrupted(id) => Err(error),
            result = waiting => result,
        }
    }
}

//! Request admission never awaits a destination: each job owns its queue slot.
use std::num::NonZeroUsize;

use serde_json::Value;
use tokio::sync::mpsc;

use super::{PriorityReceiver, PrioritySender, RequestPriority, priority_channel};

pub(crate) struct AdmittedRequest {
    slot: mpsc::OwnedPermit<Value>,
    message: Value,
}

#[derive(Clone)]
pub(crate) struct RequestIngress {
    sender: PrioritySender<AdmittedRequest>,
    priority: RequestPriority,
}

impl RequestIngress {
    pub(crate) fn channel(capacity: NonZeroUsize) -> (Self, PriorityReceiver<AdmittedRequest>) {
        let (sender, receiver) =
            priority_channel(capacity, capacity, NonZeroUsize::new(8).unwrap());
        (
            Self {
                sender,
                priority: RequestPriority::Local,
            },
            receiver,
        )
    }

    pub(crate) fn remote(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            priority: RequestPriority::RemoteInteractive,
        }
    }

    pub(crate) fn deliver(&self, destination: &mpsc::Sender<Value>, message: Value) -> bool {
        let Ok(slot) = destination.clone().try_reserve_owned() else {
            return false;
        };
        self.sender
            .try_send(self.priority, AdmittedRequest { slot, message })
            .is_ok()
    }
}

pub(crate) async fn schedule(mut receiver: PriorityReceiver<AdmittedRequest>) {
    while let Some((_, request)) = receiver.recv().await {
        request.slot.send(request.message);
    }
}

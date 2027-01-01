//! One response deadline covers both admission and startup. A timeout may
//! withdraw a waiter, but never drop a write, provider owner or cleanup.
use super::{DispatchError, Result, SessionDispatcher, reply, rpc_error};
use crate::{
    lifecycle::log::{ControlLogRecord, LifecycleEvent},
    session_context::SessionContext,
};
use serde_json::{Value, json};
use std::sync::Mutex;
use tokio::time::{Duration, Instant, timeout_at};

const MAX_ACK_WAIT: Duration = Duration::from_secs(20);
// Sample outstanding work once at the caller's usual watchdog threshold.
// This is measured from daemon dispatch and never cancels the mutation.
const SLOW_SEND_REPORT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(crate) enum Phase {
    // Only passive waits can be dropped at expiry.
    Waiting(&'static str),
    // Finish earlier work under the agent lock, then refuse new admission.
    Preparing(&'static str),
    // The durable writer may have committed without replying yet.
    Writing(&'static str),
    Queued(&'static str),
    Admitted(&'static str),
    // A failed startup can still be joining the process or writing final events.
    Failed(std::borrow::Cow<'static, str>),
}

impl Phase {
    fn name(&self) -> &'static str {
        match self {
            Self::Waiting(name)
            | Self::Preparing(name)
            | Self::Writing(name)
            | Self::Admitted(name) => name,
            Self::Queued(_) => "queue_dispatch",
            Self::Failed(_) => "failure_cleanup",
        }
    }

    fn expired(&self) -> DispatchError {
        DispatchError::coded(
            "SEND_ADMISSION_TIMEOUT",
            format!("Send timed out at {} before message admission", self.name()),
        )
    }

    fn response(self, request: &Value) -> Result<Value> {
        match self {
            Self::Waiting(_) | Self::Preparing(_) => return Err(self.expired()),
            Self::Writing(_) => {
                return Err(DispatchError::coded(
                    "SEND_ACK_TIMEOUT",
                    format!(
                        "Send acknowledgement timed out at {}. Delivery outcome unknown.",
                        self.name()
                    ),
                ));
            }
            Self::Failed(error) => {
                return Ok(reply(
                    "send_agent_message_response",
                    json!({
                        "requestId": request["requestId"], "agentId": request["agentId"],
                        "accepted": false, "error": error,
                    }),
                ));
            }
            Self::Queued(_) | Self::Admitted(_) => {}
        }
        let mut payload = json!({
            "requestId": request["requestId"], "agentId": request["agentId"],
            "messageId": request["messageId"], "accepted": true, "error": null,
            "startupPending": true,
            "guidance": "Message admitted. Check the queue and timeline for the execution outcome."
        });
        if let Self::Queued(behavior) = self {
            payload["activeTurnBehavior"] = json!(behavior);
            payload["deliveryStatus"] = json!("queued");
        }
        Ok(reply("send_agent_message_response", payload))
    }
}

// The phase at the response deadline need not be the one that kept a
// subsequent stop waiting. Retain just the longest interval, never its data.
struct Progress {
    phase: Phase,
    since: Instant,
    longest: (&'static str, Duration),
}

impl Progress {
    fn longest_at(&self, now: Instant) -> (&'static str, Duration) {
        let elapsed = now.duration_since(self.since);
        if elapsed > self.longest.1 {
            (self.phase.name(), elapsed)
        } else {
            self.longest
        }
    }

    fn enter(&mut self, phase: Phase, now: Instant) {
        // The provider exit report can refine a failure while cleanup is
        // still in progress. Keep the original start time for that work.
        if self.phase.name() != phase.name() {
            self.longest = self.longest_at(now);
            self.since = now;
        }
        self.phase = phase;
    }
}

pub(crate) struct SendAck {
    started: Instant,
    deadline: Instant,
    // The deadline and send future run in the same task. A snapshot never
    // spans an await and is private to this request.
    progress: Mutex<Progress>,
}

impl SendAck {
    pub(crate) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(super) fn new(request: &Value) -> Option<Self> {
        if request["type"] != "send_agent_message_request" || !request["messageId"].is_string() {
            return None;
        }
        let wait = Duration::from_millis(request["sendAckTimeoutMs"].as_u64()?);
        let started = Instant::now();
        Some(Self {
            started,
            deadline: started + wait.min(MAX_ACK_WAIT),
            progress: Mutex::new(Progress {
                phase: Phase::Waiting("agent_lock"),
                since: started,
                longest: ("agent_lock", Duration::ZERO),
            }),
        })
    }

    /// Check again at every admission boundary, including after a ready
    /// permit wins the race with the timer. Never start a late write.
    pub(crate) fn before(ack: Option<&Self>, phase: Phase) -> Result<()> {
        if let Some(ack) = ack {
            let now = Instant::now();
            let mut progress = ack.progress.lock().unwrap();
            if now >= ack.deadline {
                return Err(progress.phase.expired());
            }
            progress.enter(phase, now);
        }
        Ok(())
    }

    pub(crate) fn committed(ack: Option<&Self>, phase: Phase) {
        if let Some(ack) = ack {
            ack.progress.lock().unwrap().enter(phase, Instant::now());
        }
    }

    /// The provider's final diagnostic needs its exit report. Until the join
    /// finishes, a known rejection must still take precedence over admission.
    pub(crate) fn startup_failed(ack: Option<&Self>) {
        Self::committed(ack, Phase::Failed("Provider startup failed".into()));
    }

    fn record_deadline(&self, dispatcher: &SessionDispatcher, request: &Value) -> Phase {
        let (phase, since) = {
            let progress = self.progress.lock().unwrap();
            (progress.phase.clone(), progress.since)
        };
        self.record(
            dispatcher,
            request,
            LifecycleEvent::AgentSendAck,
            (phase.name(), since.elapsed()),
            match phase {
                Phase::Waiting(_) | Phase::Preparing(_) => "admission_timeout",
                Phase::Writing(_) => "outcome_unknown",
                Phase::Queued(_) => "queued",
                Phase::Admitted(_) => "admitted",
                Phase::Failed(_) => "startup_failed",
            },
        );
        phase
    }

    fn record_finished(
        &self,
        dispatcher: &SessionDispatcher,
        request: &Value,
        result: &Result<Value>,
    ) {
        let longest = self.progress.lock().unwrap().longest_at(Instant::now());
        self.record(
            dispatcher,
            request,
            LifecycleEvent::AgentSendFinished,
            longest,
            match result {
                Ok(reply) if reply["payload"]["accepted"] == true => "accepted",
                Err(error) if error.code == "SEND_ADMISSION_TIMEOUT" => "admission_timeout",
                _ => "failed",
            },
        );
    }

    fn record_pending(&self, dispatcher: &SessionDispatcher, request: &Value) {
        let current = {
            let progress = self.progress.lock().unwrap();
            (progress.phase.name(), progress.since.elapsed())
        };
        self.record(
            dispatcher,
            request,
            LifecycleEvent::AgentSendPending,
            current,
            "pending",
        );
    }

    fn record(
        &self,
        dispatcher: &SessionDispatcher,
        request: &Value,
        event: LifecycleEvent,
        (phase, duration): (&'static str, Duration),
        outcome: &'static str,
    ) {
        if let Some(log) = dispatcher.control_log.get() {
            // Only correlate CLI-generated IDs and canonical agent UUIDs.
            // Arbitrary wire fields, prompt text and paths stay out of logs.
            let request_id = request["requestId"].as_str().unwrap_or_default();
            let cli_id = request_id
                .strip_prefix("cli-")
                .and_then(|s| s.split_once('-'))
                .is_some_and(|(pid, n)| pid.parse::<u32>().is_ok() && n.parse::<u64>().is_ok());
            let agent_id = request["agentId"]
                .as_str()
                .and_then(|s| uuid::Uuid::parse_str(s).ok());
            let _ = log.try_control(
                event,
                ControlLogRecord {
                    request_id: if cli_id && request_id.len() <= 40 {
                        request_id.into()
                    } else {
                        "<redacted>".into()
                    },
                    agent_id: agent_id.map_or_else(|| "<redacted>".into(), |id| id.to_string()),
                    phase,
                    elapsed_ms: self.started.elapsed().as_millis() as u64,
                    phase_ms: duration.as_millis() as u64,
                    outcome,
                },
            );
        }
    }
}

impl SessionDispatcher {
    pub(super) async fn send_with_deadline(
        &self,
        request: &Value,
        session: &SessionContext,
        ack: SendAck,
    ) -> Option<Result<Value>> {
        let send = self.send_message(request, true, Some(&ack));
        tokio::pin!(send);
        if let Ok(result) = timeout_at(ack.deadline, &mut send).await {
            if matches!(&result, Err(error) if error.code == "SEND_ADMISSION_TIMEOUT") {
                ack.record_deadline(self, request);
            }
            return Some(result);
        }
        let phase = ack.record_deadline(self, request);
        if matches!(phase, Phase::Waiting(_)) {
            return Some(Err(phase.expired()));
        }
        let response = phase.response(request).unwrap_or_else(|error| {
            rpc_error(
                request["requestId"].as_str().unwrap(),
                "send_agent_message_request",
                error,
            )
        });
        if session.outbound.try_send(response).is_err() {
            session.stopping.send_replace(true);
        }
        // Keep polling the same send under its agent lock after disconnect.
        // If both branches are ready, completion wins over a stale sample.
        let result = tokio::select! {
            biased;
            result = &mut send => result,
            _ = tokio::time::sleep_until(ack.started + SLOW_SEND_REPORT),
                if self.control_log.get().is_some() => {
                ack.record_pending(self, request);
                send.await
            }
        };
        ack.record_finished(self, request, &result);
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn updated_failure_details_keep_the_full_cleanup_duration() {
        let start = Instant::now();
        let mut progress = Progress {
            phase: Phase::Admitted("first_turn"),
            since: start,
            longest: ("agent_lock", Duration::ZERO),
        };
        let at = |seconds| start + Duration::from_secs(seconds);
        progress.enter(Phase::Failed("Provider startup failed".into()), at(12));
        progress.enter(Phase::Failed("Provider exited".into()), at(20));
        assert_eq!(
            progress.longest_at(at(20)),
            ("first_turn", Duration::from_secs(12))
        );
        assert_eq!(
            progress.longest_at(at(27)),
            ("failure_cleanup", Duration::from_secs(15))
        );
        let reply = progress.phase.response(&json!({})).unwrap();
        assert_eq!(reply["payload"]["error"], "Provider exited");
    }

    #[test]
    fn deadline_during_failure_cleanup_preserves_the_rejection() {
        let phase = Phase::Failed("Provider startup failed".into());
        let request = json!({"requestId":"request", "agentId":"agent", "messageId":"once"});
        let response = phase.response(&request).unwrap();
        assert_eq!(response["type"], "send_agent_message_response");
        let payload = &response["payload"];
        assert_eq!(payload["requestId"], "request");
        assert_eq!(payload["agentId"], "agent");
        assert_eq!(payload["accepted"], false);
        assert_eq!(payload["error"], "Provider startup failed");
        assert!(payload.get("startupPending").is_none());
    }
}

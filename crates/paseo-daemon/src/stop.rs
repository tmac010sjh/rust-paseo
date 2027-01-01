//! A stop has one response deadline; accepted cleanup keeps its agent lock until joined.
use std::sync::{
    Arc,
    atomic::{AtomicU8, AtomicU64, Ordering},
};
use tokio::time::{Duration, Instant, timeout_at};

use super::{DispatchError, Result, SessionDispatcher, reply, text};
use crate::lifecycle::{
    log::{ControlLogRecord, LifecycleEvent},
    log_worker::LogHandle,
};
use serde_json::{Value, json};

const STOP_BUDGET: Duration = Duration::from_secs(8);
const PHASES: [&str; 6] = [
    "agent_lock",
    "queue_hold",
    "timeline_cancel",
    "provider_join",
    "snapshot",
    "complete",
];

#[derive(Clone)]
pub(crate) struct StopTrace(Arc<TraceInner>);
struct TraceInner {
    request_id: String,
    agent_id: String,
    started: Instant,
    phase: AtomicU8,
    phase_started_ms: AtomicU64,
    log: Option<LogHandle>,
}
impl StopTrace {
    fn new(request_id: &str, agent_id: &str, log: Option<LogHandle>) -> Self {
        Self(Arc::new(TraceInner {
            request_id: request_id.chars().take(128).collect(),
            agent_id: agent_id.chars().take(128).collect(),
            started: Instant::now(),
            phase: AtomicU8::new(0),
            phase_started_ms: AtomicU64::new(0),
            log,
        }))
    }
    fn elapsed_ms(&self) -> u64 {
        self.0.started.elapsed().as_millis() as u64
    }
    pub(crate) fn enter(&self, phase: u8) {
        self.record("phase_complete");
        self.0
            .phase_started_ms
            .store(self.elapsed_ms(), Ordering::Relaxed);
        self.0.phase.store(phase, Ordering::Relaxed);
        self.record("started");
    }
    fn record(&self, outcome: &'static str) {
        if let Some(log) = &self.0.log {
            let elapsed_ms = self.elapsed_ms();
            let _ = log.try_control(
                LifecycleEvent::AgentStop,
                ControlLogRecord {
                    request_id: self.0.request_id.clone(),
                    agent_id: self.0.agent_id.clone(),
                    phase: PHASES[self.0.phase.load(Ordering::Relaxed) as usize],
                    phase_ms: elapsed_ms
                        .saturating_sub(self.0.phase_started_ms.load(Ordering::Relaxed)),
                    elapsed_ms,
                    outcome,
                },
            );
        }
    }
    fn timeout(&self) -> DispatchError {
        self.record("timeout");
        DispatchError::coded(
            "STOP_TIMEOUT",
            match self.0.phase.load(Ordering::Relaxed) {
                0 => {
                    "Stop timed out after 8s waiting for agent_lock; stop was not admitted; retry after the in-flight agent operation completes"
                }
                1 => {
                    "Stop timed out after 8s at queue_hold; cleanup remains owned; termination is not confirmed"
                }
                2 => {
                    "Stop timed out after 8s at timeline_cancel; cleanup remains owned; termination is not confirmed"
                }
                3 => {
                    "Stop timed out after 8s at provider_join; cleanup remains owned; termination is not confirmed"
                }
                _ => "Stop timed out after 8s at snapshot; termination response is not confirmed",
            },
        )
    }
}

impl SessionDispatcher {
    /// Reuses the lifecycle logger's bounded queue and rotating, private daemon.log.
    pub fn bind_control_log(&self, log: LogHandle) {
        let _ = self.control_log.set(log);
    }

    pub(super) async fn stop_agent(&self, request: &Value) -> Result<Value> {
        let id = text(request, "agentId")?;
        let trace = StopTrace::new(
            text(request, "requestId")?,
            id,
            self.control_log.get().cloned(),
        );
        trace.record("started");
        let result = self.stop_agent_inner(request, &trace).await;
        trace.record(if result.is_ok() { "success" } else { "failed" });
        result
    }

    async fn stop_agent_inner(&self, request: &Value, trace: &StopTrace) -> Result<Value> {
        let id = text(request, "agentId")?;
        let deadline = trace.0.started + STOP_BUDGET;
        // Wake a pending first turn before waiting for its lock. Only the
        // admitted owner below can mutate the queue or stop a registered run.
        let guard = self
            .providers
            .lock_for_stop(id, deadline)
            .await
            .ok_or_else(|| trace.timeout())?;
        // Reject late guards before admitting cleanup, including after runtime stalls.
        if Instant::now() >= deadline {
            return Err(trace.timeout());
        }
        // Mark admission before spawning: even if scheduling/signal delivery is
        // delayed, a timeout must not claim that this accepted stop was withdrawn.
        trace.enter(1);
        let providers = self.providers.clone();
        let agent_id = id.to_owned();
        let owner_trace = trace.clone();
        // Never drop stop_active halfway through removing/joining its process owner.
        // A caller timeout or disconnect detaches this join, retaining the agent lock.
        let mut owner = tokio::spawn(async move {
            let result = providers.cancel_traced(&agent_id, &owner_trace).await;
            owner_trace.record(if result.is_ok() {
                "cleanup_complete"
            } else {
                "cleanup_failed"
            });
            (guard, result)
        });
        let (_guard, stopped) = timeout_at(deadline, &mut owner)
            .await
            .map_err(|_| trace.timeout())?
            .map_err(|_| {
                DispatchError::coded(
                    "STOP_FAILED",
                    "Stop cleanup owner failed; termination is not confirmed",
                )
            })?;
        stopped?;
        // Keep admission serialized through the response snapshot. Otherwise a new
        // send could start after cleanup and this stop would acknowledge that run.
        trace.enter(4);
        let record = self
            .storage()
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        let agent = timeout_at(deadline, self.agent_snapshot(&record))
            .await
            .map_err(|_| trace.timeout())??;
        trace.enter(5);
        Ok(reply(
            "cancel_agent_response",
            json!({"requestId":request["requestId"],"agentId":id,"agent":agent,"error":null}),
        ))
    }
}

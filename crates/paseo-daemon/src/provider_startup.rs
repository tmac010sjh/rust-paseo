//! Safe correlation between legacy client errors and daemon startup evidence.
use crate::{dispatch::DispatchError, provider_runs::ProviderRuns};
use paseo_providers::startup::{StartupCategory, StartupFailure, StartupStage};
use serde::Serialize;

pub(crate) const FD_LIMIT_HINT: &str = ": local file descriptor limit exhausted (EMFILE/ENFILE)";

#[derive(Debug, Clone, Serialize)]
pub(crate) struct StartupDiagnostic {
    pub correlation_id: String,
    pub provider: &'static str,
    #[serde(flatten)]
    pub failure: StartupFailure,
}

impl StartupDiagnostic {
    pub(crate) fn journal_fallback(&self) {
        #[derive(Serialize)]
        struct Record<'a> {
            event: &'static str,
            #[serde(flatten)]
            diagnostic: &'a StartupDiagnostic,
        }
        // All fields were sanitized before log admission. Use the same flat
        // correlation fields in the journal as in daemon.log.
        if let Ok(line) = serde_json::to_string(&Record {
            event: "provider_startup_failed",
            diagnostic: self,
        }) {
            eprintln!("{line}");
        }
    }
}

pub(super) async fn codec_failure(
    handle: &mut paseo_providers::SessionHandle,
    mut fallback: StartupFailure,
    elapsed: std::time::Duration,
) -> StartupFailure {
    if let Ok(report) = handle.close().await {
        // An explicit first-turn rejection was observed before close. A later
        // EOF is cleanup evidence, not the reason admission failed. Handshake
        // errors can still be generic wrappers around a real spawn or exit.
        let rejected = fallback.stage == StartupStage::FirstTurn
            && fallback.category == StartupCategory::Protocol;
        if !rejected && let Some(failure) = report.startup_failure {
            return failure.with_elapsed(elapsed);
        }
        fallback = fallback.with_evidence(report.code, report.stderr);
    }
    fallback.with_elapsed(elapsed)
}

impl ProviderRuns {
    pub(super) fn startup_error(
        &self,
        provider: &str,
        mut failure: StartupFailure,
    ) -> DispatchError {
        // A death observed before shutdown already has its own category.
        // A later signal must not be mistaken for the cause of a timeout.
        let cleanup = match (failure.category, failure.exit_code) {
            (StartupCategory::Timeout, Some(137)) => "; exit_during_cleanup=SIGKILL",
            (StartupCategory::Timeout, Some(143)) => "; exit_during_cleanup=SIGTERM",
            _ => "",
        };
        failure.resource_context = Some(format!(
            "process_limit={}; startup_limit={}; startup_timeout_s={}{cleanup}",
            self.inner.config.max_processes,
            self.inner
                .config
                .max_starting_processes
                .min(self.inner.config.max_processes),
            self.inner.config.startup_timeout.as_secs()
        ));
        let diagnostic = StartupDiagnostic {
            correlation_id: uuid::Uuid::new_v4().to_string(),
            provider: match provider {
                "pi" => "pi",
                "claude" => "claude",
                "codex" => "codex",
                "antigravity" => "antigravity",
                _ => "unknown",
            },
            failure,
        };
        let mut message = format!(
            "Provider startup failed [{}; correlation_id={}]",
            diagnostic.failure.category.as_str(),
            diagnostic.correlation_id
        );
        if diagnostic.failure.category == StartupCategory::ResourceExhausted {
            message.push_str(FD_LIMIT_HINT);
        }
        if self
            .inner
            .startup_log
            .get()
            .is_none_or(|log| log.try_startup(diagnostic.clone()).is_err())
        {
            // Safe fallback reaches the journal for foreground daemons even if
            // the bounded disk queue is closed/full. Never print raw errors.
            diagnostic.journal_fallback();
        }
        let mut error = DispatchError::internal("Provider startup failed");
        error.message = message.into();
        error.startup = Some(Box::new(diagnostic));
        error
    }

    pub(super) fn ensure_startup_error(
        &self,
        provider: &str,
        error: DispatchError,
    ) -> DispatchError {
        if error.startup.is_some() || error.code != "INTERNAL_ERROR" {
            return error;
        }
        self.startup_error(
            provider,
            StartupFailure::new(
                StartupCategory::Preparation,
                StartupStage::Preparation,
                &error.message,
            ),
        )
    }
}

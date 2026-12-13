//! Isolated native Claude fork/query/recovery probe for compat PRD §§44–47.
use paseo_providers::{
    ProviderRegistry,
    claude_transcript::{ClaudeTranscriptStore, TranscriptLimits},
    contract::{Command, ProviderEvent, ProviderKind, ResumeHandle, SessionSpec, TurnOutcome},
};
use serde_json::json;
use std::{path::PathBuf, time::Duration};
use tokio::time::timeout;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if !matches!(args.len(), 4..=7) {
        return Err(
            "expected project folder, cwd, source UUID, target ID [query|resume-query binary [synthetic prompt] | inspect]"
                .into(),
        );
    }
    let cwd = PathBuf::from(&args[1]);
    let store = ClaudeTranscriptStore::open(
        PathBuf::from(&args[0]),
        cwd.clone(),
        TranscriptLimits::default(),
    )
    .await?;
    if args.len() == 5 && args[4] == "inspect" {
        let transcript = store.read(args[2].clone()).await?;
        println!(
            "{}",
            json!({"providerPromptIds":transcript.provider_prompt_ids()})
        );
        return Ok(());
    }
    if args.len() == 5 {
        return Err("unsupported probe mode".into());
    }
    let prompt = args
        .get(6)
        .map(String::as_str)
        .unwrap_or("RP3H_SYNTHETIC_NEXT_PROMPT");
    if !prompt.starts_with("RP3H_SYNTHETIC_") || prompt.len() > 128 {
        return Err("probe requires a bounded synthetic prompt".into());
    }
    let mut spec = SessionSpec::new(ProviderKind::Claude, "unused", &cwd);
    let mut cut = None;
    let fresh;
    let handle;
    if args.get(4).map(String::as_str) == Some("resume-query") {
        fresh = false;
        handle = ResumeHandle {
            provider: ProviderKind::Claude,
            native_id: args[2].clone(),
            cwd,
        };
        spec.resume = Some(handle.clone());
    } else {
        let (fork, resolved_cut) = store
            .read(args[2].clone())
            .await?
            .rewind(args[3].clone())
            .await?;
        fresh = fork.is_fresh();
        fork.bind(&mut spec)?;
        cut = Some(resolved_cut);
        handle = fork.commit();
    }
    let prepared_prompt_ids = if fresh {
        Vec::new()
    } else {
        store
            .read(handle.native_id.clone())
            .await?
            .provider_prompt_ids()
            .to_vec()
    };
    let mut completed = false;
    let mut runtime_history_checked = false;
    let mut submitted_prompt_id = None;
    let mut observed_identity = false;
    if args.len() >= 6 {
        if !matches!(args[4].as_str(), "query" | "resume-query") {
            return Err("unsupported probe mode".into());
        }
        // Deliberately require a local fake API and an entirely synthetic key.
        // Never inherit host credentials or contact an external model from this probe.
        let api = std::env::var("ANTHROPIC_BASE_URL").map_err(|_| "missing loopback API")?;
        if !api.starts_with("http://127.0.0.1:") || api.contains(['@', '?', '#']) {
            return Err("probe requires an explicit loopback API".into());
        }
        for key in [
            "PATH",
            "LANG",
            "HOME",
            "XDG_CONFIG_HOME",
            "XDG_CACHE_HOME",
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC",
            "DISABLE_TELEMETRY",
            "DISABLE_ERROR_REPORTING",
            "CLAUDE_CODE_DISABLE_AUTO_MEMORY",
            "DISABLE_AUTOUPDATER",
            "CLAUDE_CODE_REMOTE",
            "NO_PROXY",
            "no_proxy",
        ] {
            if let Ok(value) = std::env::var(key) {
                spec.env.insert(key.into(), value);
            }
        }
        if spec.env.get("HOME") != Some(&args[1])
            || spec.env.get("CLAUDE_CONFIG_DIR") != Some(&format!("{}/.claude", args[1]))
        {
            return Err("probe requires an isolated explicit config home".into());
        }
        spec.env.insert("ANTHROPIC_BASE_URL".into(), api);
        spec.env
            .insert("ANTHROPIC_API_KEY".into(), "offline-synthetic-only".into());
        spec.binary = PathBuf::from(&args[5]);
        spec.handshake_timeout = Duration::from_secs(15);
        spec.shutdown_timeout = Duration::from_secs(2);
        spec.model = Some("claude-sonnet-4-6".into());
        let mut session = ProviderRegistry::new()
            .spawn(spec)
            .await
            .map_err(|_| "probe launch failed")?;
        let run = timeout(Duration::from_secs(30), async {
            while let Some(event) = session.events.recv().await {
                match event {
                    ProviderEvent::Ready => {
                        if !fresh {
                            let history = session
                                .read_prompt_history()
                                .await
                                .map_err(|_| "probe prepared runtime history failed")?;
                            if !history.prompts.is_empty()
                                || history.replay_prompt_ids != prepared_prompt_ids
                            {
                                return Err("probe prepared runtime history mismatch");
                            }
                        }
                        session
                            .send(Command::Send {
                                turn_id: "offline-turn".into(),
                                text: prompt.into(),
                            })
                            .await
                            .map_err(|_| "probe send failed")?;
                    }
                    ProviderEvent::PersistenceUpdated(ref observed) if *observed == handle => {
                        observed_identity = true
                    }
                    ProviderEvent::PersistenceUpdated(_) => return Err("probe identity mismatch"),
                    ProviderEvent::TurnFinished {
                        outcome: TurnOutcome::Completed,
                        ..
                    } => return Ok(()),
                    ProviderEvent::TurnFinished { .. } | ProviderEvent::SessionFailed { .. } => {
                        return Err("probe turn failed");
                    }
                    _ => {}
                }
            }
            Err("probe stream closed")
        })
        .await;
        let checked = if matches!(run, Ok(Ok(()))) {
            let runtime_ids = session
                .read_prompt_history()
                .await
                .map_err(|_| "probe completed runtime history failed");
            submitted_prompt_id = session.submitted_prompt_id("offline-turn");
            match runtime_ids {
                Ok(history)
                    if history.prompts.is_empty()
                        && submitted_prompt_id
                            .as_ref()
                            .is_some_and(|id| history.replay_prompt_ids.last() == Some(id)) =>
                {
                    let disk = store.read(handle.native_id.clone()).await?;
                    if history.replay_prompt_ids == disk.provider_prompt_ids() {
                        runtime_history_checked = true;
                        Ok(())
                    } else {
                        Err("probe completed runtime history mismatch")
                    }
                }
                _ => Err("probe submitted UUID or runtime history mismatch"),
            }
        } else {
            Ok(())
        };
        let report = session.close().await.map_err(|_| "probe cleanup failed")?;
        run.map_err(|_| "probe query deadline")??;
        checked?;
        if report.pending_count != 0 || report.error.is_some() {
            return Err("probe runtime failed".into());
        }
        completed = true;
    }
    let provider_prompt_ids = if completed {
        store
            .read(handle.native_id.clone())
            .await?
            .provider_prompt_ids()
            .to_vec()
    } else {
        prepared_prompt_ids.clone()
    };
    println!(
        "{}",
        json!({"sessionId":handle.native_id,"fresh":fresh,"cut":cut,"completed":completed,"observedIdentity":observed_identity,"runtimeHistoryChecked":runtime_history_checked,"submittedPromptId":submitted_prompt_id,"preparedPromptIds":prepared_prompt_ids,"providerPromptIds":provider_prompt_ids})
    );
    Ok(())
}

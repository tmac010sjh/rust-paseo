//! No-model persistent Pi rewind probe for compat PRD §58.
use paseo_providers::{AgentProvider, PiProvider, ProviderError, ProviderLimits, SessionConfig};
use serde_json::json;
use std::{error::Error, path::PathBuf, time::Duration};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() < 5 {
        return Err("expected Pi binary, cwd, isolated home, session file, targets...".into());
    }
    let paths = args[..4].iter().map(PathBuf::from).collect::<Vec<_>>();
    if paths.iter().any(|p| !p.is_absolute())
        || std::env::var_os("HOME").as_deref() != Some(paths[2].as_os_str())
        || !paths[1].starts_with(paths[2].parent().ok_or("missing sandbox root")?)
        || !paths[3].starts_with(&paths[1])
    {
        return Err("probe requires explicit isolated paths".into());
    }
    let mut config = SessionConfig::new(&paths[1], &paths[2], "");
    config.session_file = Some(paths[3].clone());
    let provider = PiProvider::new(
        &paths[0],
        config.clone(),
        ProviderLimits {
            request_timeout: Duration::from_secs(8),
            shutdown_grace: Duration::from_millis(150),
            ..Default::default()
        },
    )?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let mut session = provider.open_session(config.clone()).await?;
        let handle = serde_json::to_value(session.describe_persistence()?)?;
        let before = std::fs::read(&paths[3])?;
        let mut outcomes = Vec::new();
        let mut unknown = false;
        for target in &args[4..] {
            match session.control().rewind_conversation(target).await {
                Ok(cut) => outcomes.push(json!({"cut":cut})),
                Err(ProviderError::Rpc(message)) if message.contains("RewindNotAppliedError") => {
                    outcomes.push(json!({"rejection":"not_applied"}));
                }
                Err(ProviderError::Protocol(_)) => {
                    unknown = true;
                    outcomes.push(json!({"rejection":"unknown"}));
                    break;
                }
                Err(_) => return Err("probe rewind failed".into()),
            }
        }
        if !unknown && serde_json::to_value(session.describe_persistence()?)? != handle {
            return Err("probe identity changed".into());
        }
        if unknown && session.inspect().await.is_ok() {
            return Err("probe reused an unconfirmed process".into());
        }
        session.close().await?;
        let persisted = std::fs::read(&paths[3])?;
        if !persisted.starts_with(&before) {
            return Err("probe rewrote original native history".into());
        }
        let mut reopened = provider.open_session(config).await?;
        if serde_json::to_value(reopened.describe_persistence()?)? != handle
            || !std::fs::read(&paths[3])?.starts_with(&persisted)
        {
            return Err("probe did not reopen the same file/identity".into());
        }
        let replay_prompt_ids = reopened
            .control()
            .read_prompt_history()
            .await?
            .replay_prompt_ids;
        reopened.close().await?;
        Ok::<_, Box<dyn Error>>(json!({"outcomes":outcomes,"appendOnly":true,
            "replayPromptIds":replay_prompt_ids,
            "stableIdentity":true,"reopened":true,"unknownProcessReclaimed":unknown}))
    })
    .await??;
    println!("{result}");
    Ok(())
}

//! Internal Pi identity/recovery probe (§59), isolated loopback model configuration only.
use paseo_providers::{
    AgentProvider, PiProvider, ProviderEvent, ProviderLimits, SessionConfig, TurnStatus,
};
use serde_json::json;
use std::{error::Error, path::PathBuf, time::Duration};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 5 {
        return Err("expected Pi, cwd, isolated home, file, history|plain|steer".into());
    }
    let paths = args[..4].iter().map(PathBuf::from).collect::<Vec<_>>();
    if paths.iter().any(|p| !p.is_absolute())
        || std::env::var_os("HOME").as_deref() != Some(paths[2].as_os_str())
        || !paths[1].starts_with(paths[2].parent().ok_or("missing sandbox")?)
        || !paths[3].starts_with(&paths[1])
    {
        return Err("requires isolated absolute paths".into());
    }
    let mut config = SessionConfig::new(&paths[1], &paths[2], "");
    config.session_file = Some(paths[3].clone());
    if args[4] != "history" {
        config.model = Some("offline/synthetic".into());
        config.thinking = Some("off".into());
    }
    let provider = PiProvider::new(
        &paths[0],
        config.clone(),
        ProviderLimits {
            request_timeout: Duration::from_secs(8),
            event_capacity: 2,
            shutdown_grace: Duration::from_millis(150),
            ..Default::default()
        },
    )?;
    let result=tokio::time::timeout(Duration::from_secs(40),async {
        let mut session=provider.open_session(config.clone()).await?;
        let handle=serde_json::to_value(session.describe_persistence()?)?;
        let before=std::fs::read(&paths[3])?;
        let initial=session.control().read_prompt_history().await;
        if args[4]=="history" {
            let history=initial.map(|h|h.replay_prompt_ids);
            session.close().await?;
            return Ok::<_,Box<dyn Error>>(match history {
                Ok(ids)=>json!({"ids":ids,"readOnly":std::fs::read(&paths[3])?==before}),
                Err(_)=>json!({"rejected":true,"readOnly":std::fs::read(&paths[3])?==before}),
            });
        }
        if !initial?.replay_prompt_ids.is_empty(){return Err("expected fresh history".into());}
        let mut identities=Vec::new();
        for n in 0..2 {
            let mut turn=session.send("repeat offline").await?;
            turn.wait_started().await?;
            let identity=turn.prompt_identity();
            let mut steered=false;
            let mut terminal=false;
            while let Some(event)=turn.recv().await {
                if n==0 && args[4]=="steer" && !steered && matches!(event,ProviderEvent::Text{..}) {
                    session.steer("offline steering").await?;steered=true;
                }
                if let ProviderEvent::TurnEnd{status}=event {if status!=TurnStatus::Completed{return Err("native generation failed".into());}terminal=true;}
            }
            if !terminal{return Err("native terminal missing".into());}
            let id=identity.borrow().clone().ok_or("missing exact identity")?;
            identities.push(id);
        }
        let full=session.control().read_prompt_history().await?.replay_prompt_ids;
        let cut=session.control().rewind_conversation(identities[1].clone()).await?;
        let retained=session.control().read_prompt_history().await?.replay_prompt_ids;
        session.close().await?;
        let persisted=std::fs::read(&paths[3])?;
        let mut reopened=provider.open_session(config).await?;
        let restarted=reopened.control().read_prompt_history().await?.replay_prompt_ids;
        let stable=serde_json::to_value(reopened.describe_persistence()?)?==handle;
        reopened.close().await?;
        if retained!=restarted || !stable || !persisted.starts_with(&before){return Err("unstable native recovery".into());}
        Ok(json!({"identities":identities,"full":full,"retained":retained,"cut":cut,"stableIdentity":stable,"reopened":true,"appendOnly":true}))
    }).await??;
    println!("{result}");
    Ok(())
}

//! Isolated real-Pi probe driven by tools/real_pi_smoke.py; never uses host homes.
use paseo_providers::{AgentProvider, PiProvider, PiSession, SessionConfig};
use serde_json::{Value, json};
use std::{error::Error, path::PathBuf, time::Duration};
use tokio::time::timeout;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

async fn turn(session: &PiSession, prompt: &str) -> Result<Value> {
    let mut turn = session.send(prompt).await?;
    let mut text = String::new();
    let mut terminal = None;
    while let Some(event) = turn.recv_protocol_event().await? {
        let value = serde_json::to_value(event)?;
        match value["type"].as_str() {
            Some("timeline") if value["item"]["type"] == "assistant_message" => {
                text.push_str(value["item"]["text"].as_str().unwrap_or_default());
            }
            Some("turn_completed" | "turn_failed" | "turn_canceled") => {
                terminal = value["type"].as_str().map(str::to_owned);
            }
            _ => {}
        }
    }
    if terminal.as_deref() != Some("turn_completed") {
        return Err(format!("local Pi probe turn failed: {terminal:?}").into());
    }
    Ok(json!({"prompt":prompt, "text":text, "terminal":terminal}))
}

async fn run() -> Result<Value> {
    let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    if args.len() != 3 || !args.iter().all(|path| path.is_absolute()) {
        return Err(
            "usage: pi_local_probe <absolute pi executable> <absolute cwd> <absolute home>".into(),
        );
    }
    let mut config = SessionConfig::new(&args[1], &args[2], "");
    config.model = Some("xc/gpt-6.1-sol".into());
    config.thinking = Some("max".into());
    config.session_file = Some(args[1].join("native-session.jsonl"));
    let provider = PiProvider::new(&args[0], config.clone(), Default::default())?;
    let mut session = provider.open_session(config.clone()).await?;
    let pid = session.pid();
    let inspect = serde_json::to_value(session.inspect().await?)?;
    let mut turns = vec![];
    for prompt in ["rp-first", "rp-second"] {
        turns.push(turn(&session, prompt).await?);
        assert_eq!(pid, session.pid());
    }
    let handle = session.describe_persistence()?;
    let resume = SessionConfig::from_resume(&handle, config.home)?;
    session.close().await?;
    let mut resumed = provider.open_session(resume).await?;
    let resumed_inspect = serde_json::to_value(resumed.inspect().await?)?;
    assert_eq!(inspect, resumed_inspect);
    turns.push(turn(&resumed, "rp-resume").await?);
    resumed.close().await?;
    Ok(
        json!({"implementation":"rust", "inspect":inspect, "turns":turns, "same_process_two_turns":true, "resumed_same_session":true}),
    )
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let result = timeout(Duration::from_secs(90), run()).await??;
    println!("{}", serde_json::to_string(&result)?);
    Ok(())
}

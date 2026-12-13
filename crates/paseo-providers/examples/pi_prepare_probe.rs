//! No-model real Pi preparation probe for scripts/rp-3h-pi-prepare-e2e.mjs.
use paseo_providers::{AgentProvider, PiProvider, SessionConfig};
use serde_json::{Value, json};
use std::{error::Error, path::PathBuf, time::Duration};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn Error>> {
    let result = tokio::time::timeout(Duration::from_secs(35), async {
        let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
        assert_eq!(args.len(), 3);
        assert!(args.iter().all(|path| path.is_absolute()));
        let file = args[1].join("prepared.jsonl");
        let reserved = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&file)?;
        drop(reserved);
        let mut config = SessionConfig::new(&args[1], &args[2], "");
        config.session_file = Some(file.clone());
        let provider = PiProvider::new(&args[0], config.clone(), Default::default())?;
        let mut session = provider.open_session(config).await?;
        let handle = session.describe_persistence()?;
        let handle = serde_json::to_value(handle)?;
        let contents = std::fs::read_to_string(&file)?;
        let rows = contents
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<Result<Vec<_>, _>>()?;
        assert!(rows.iter().all(|row| row["type"] != "message"));
        let header = &rows[0];
        assert_eq!(header["type"], "session");
        assert_eq!(header["id"], handle["sessionId"]);
        assert_eq!(header["cwd"], json!(args[1]));
        assert_eq!(handle["nativeHandle"], json!(file));
        session.close().await?;
        let formal = serde_json::from_value(handle.clone())?;
        let resume = SessionConfig::from_resume(&formal, &args[2])?;
        let mut resumed = provider.open_session(resume).await?;
        let identity = resumed.runtime_info().session_id;
        assert_eq!(identity.as_deref(), handle["sessionId"].as_str());
        resumed.close().await?;
        let after = std::fs::read_to_string(&file)?
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<Result<Vec<_>, _>>()?;
        assert!(after.iter().all(|row| row["type"] != "message"));
        assert_eq!(rows[0], after[0]);
        Ok::<_, Box<dyn Error>>(json!({"kind":"rust","prepared_without_prompt":true,
            "persisted_before_turn":true,"resumed_identity":true,"header_unchanged_on_resume":true,
            "no_conversation_rows":true,"external_models":false}))
    })
    .await??;
    println!("{result}");
    Ok(())
}

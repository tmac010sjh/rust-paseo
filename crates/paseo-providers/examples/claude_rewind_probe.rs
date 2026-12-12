//! Offline transcript probe for compat PRD §§44–45; never starts a model/query.
use paseo_providers::claude_transcript::{ClaudeTranscriptStore, TranscriptLimits};
use serde_json::json;
use std::path::PathBuf;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 4 {
        return Err(
            "expected explicit project transcript folder, cwd, source UUID and target ID".into(),
        );
    }
    let store = ClaudeTranscriptStore::open(
        PathBuf::from(&args[0]),
        PathBuf::from(&args[1]),
        TranscriptLimits::default(),
    )
    .await?;
    let transcript = store.read(args[2].clone()).await?;
    let (fork, cut) = transcript.rewind(args[3].clone()).await?;
    let fresh = fork.is_fresh();
    let handle = fork.commit();
    println!(
        "{}",
        json!({"sessionId":handle.native_id,"fresh":fresh,"cut":cut})
    );
    Ok(())
}

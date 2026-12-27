use super::*;
use serde_json::json;
use std::fs;

#[tokio::test]
async fn history_validates_all_roles_but_replays_only_active_user_ids() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let path = dir.join("session.jsonl");
    let header = json!({"type":"session","version":3,"cwd":dir,"id":"s"});
    let mut source = format!(" \n{header}\n");
    for row in [
        json!({"type":"model_change","id":"m"}),
        json!({"type":"session_info","id":"t","parentId":"m"}),
        json!({"type":"session_info","id":""}),
        json!({"type":"session_info","id":null}),
    ] {
        source.push_str(&format!("{row}\n"));
    }
    let mut parent = None;
    let messages = [
        json!({"role":"user","content":[{"type":"image","data":"YQ==","mimeType":"image/webp"}]}),
        json!({"role":"assistant","content":[{"type":"thinking","thinking":"ok"},{"type":"toolCall","name":"x","id":"c","arguments":{}}]}),
        json!({"role":"toolResult","toolCallId":"c","toolName":"x","content":[]}),
        json!({"role":"system"}),
        json!({"role":"system","content":"notice"}),
        json!({"role":"bashExecution","command":"offline","timestamp":1}),
        json!({"role":"compactionSummary","summary":"summarized"}),
        json!({"role":"user","content":"final"}),
    ];
    for (i, message) in messages.into_iter().enumerate() {
        let id = i.to_string();
        let mut row = json!({"type":"message","id":id,"message":message});
        if let Some(previous) = parent {
            row["parentId"] = Value::String(previous);
        }
        source.push_str(&format!("{row}\n"));
        parent = Some(id);
    }
    fs::write(&path, &source).unwrap();
    let history = read(path.clone(), "s".into(), dir.to_owned())
        .await
        .unwrap();
    assert_eq!(history.replay_prompt_ids, ["0", "7"]);
    assert!(history.prompts.is_empty());
    assert_eq!(fs::read_to_string(&path).unwrap(), source);
    let reject = |bytes: &str| {
        fs::write(&path, bytes).unwrap();
        assert!(
            matches!(read_file(path.clone(),"s",dir),Err(ProviderError::Protocol(msg)) if msg=="Pi history is not complete recovery evidence")
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), bytes);
    };
    for message in [
        json!({"role":"user","content":[{"type":"image"}]}),
        json!({"role":"assistant","content":[{"type":"toolCall"}]}),
        json!({"role":"assistant","content":[{"type":"toolCall","id":"c"}]}),
        json!({"role":"toolResult"}),
        json!({"role":"toolResult","toolCallId":"c"}),
        json!({"role":"bashExecution"}),
    ] {
        let row = json!({"type":"message","id":"bad","parentId":"7","message":message});
        reject(&format!("{source}{row}\n"));
    }
    reject("{}\n");
    reject(&format!("{source}{{}}\n"));
    reject(&format!("{source}{header}\n"));
    reject(&" ".repeat(LINE_BYTES as usize + 1));
    let titles = "{\"type\":\"session_info\"}\n".repeat(ENTRIES + 1);
    reject(&format!("{header}\n{titles}"));
}

//! Complete released Claude replay IDs, distinct from fork anchors (PRD §47).
use paseo_providers::claude_transcript::{
    ClaudeTranscriptStore, TranscriptError, TranscriptLimits,
};
use serde_json::{Value, json};

const SOURCE: &str = "00000000-0000-4000-8000-000000000100";
async fn read(
    entries: &[Value],
) -> Result<paseo_providers::claude_transcript::ClaudeTranscript, TranscriptError> {
    let temp = tempfile::tempdir().unwrap();
    let mut bytes = Vec::new();
    for entry in entries {
        bytes.extend(serde_json::to_vec(entry).unwrap());
        bytes.push(b'\n');
    }
    std::fs::write(temp.path().join(format!("{SOURCE}.jsonl")), bytes).unwrap();
    ClaudeTranscriptStore::open(
        temp.path().into(),
        temp.path().into(),
        TranscriptLimits::default(),
    )
    .await?
    .read(SOURCE.into())
    .await
}
fn steer(id: String) -> Value {
    json!({"type":"attachment","sessionId":SOURCE,"attachment":{"type":"queued_command","commandMode":"prompt","source_uuid":id,"prompt":"offline synthetic"}})
}

#[tokio::test]
async fn all_published_session_replay_ids_match_in_file_order() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/claude-history-oracle.json"
    ))
    .unwrap();
    let mut checked = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let transcript = read(case["input"]["entries"].as_array().unwrap())
            .await
            .unwrap();
        assert_eq!(
            json!(transcript.provider_prompt_ids()),
            case["ids"],
            "{}",
            case["input"]["name"]
        );
        checked += 1;
    }
    assert_eq!(checked, 140);
}

#[tokio::test]
async fn recovery_ids_do_not_reuse_fork_anchors_or_globally_deduplicate() {
    let transcript = read(&[
        json!({"type":"user","uuid":"u1","sessionId":SOURCE,"message":{"content":"offline"}}),
        steer("u1".into()),
        steer("u2".into()),
        steer("u1".into()),
        json!({"type":"user","uuid":"tool-result","sessionId":SOURCE,"toolUseResult":{},"message":{"content":[{"type":"text","text":"mixed user text"},{"type":"tool_result"}]}}),
    ]).await.unwrap();
    assert_eq!(transcript.anchors().len(), 1);
    assert_eq!(
        transcript.provider_prompt_ids(),
        ["u1", "u2", "u1", "tool-result"]
    );
}

#[tokio::test]
async fn recovery_index_bounds_include_rows_without_native_uuids() {
    let entries: Vec<_> = (0..8193)
        .map(|index| steer(format!("steer-{index}")))
        .collect();
    assert_eq!(read(&entries).await.unwrap_err(), TranscriptError::Budget);
    let entries: Vec<_> = (0..4097)
        .map(|index| steer(format!("{index:01024}")))
        .collect();
    assert_eq!(read(&entries).await.unwrap_err(), TranscriptError::Budget);
    let repeated: Vec<_> = (0..8192).map(|_| steer("same-id".into())).collect();
    assert_eq!(
        read(&repeated).await.unwrap().provider_prompt_ids(),
        ["same-id"]
    );
    // PRD §48 also bounds raw typed rows, independently of folded replay IDs.
    let mut over_limit = repeated;
    over_limit.push(steer("same-id".into()));
    assert_eq!(
        read(&over_limit).await.unwrap_err(),
        TranscriptError::Budget
    );
    // Supported metadata does not invalidate the complete replay index.
    assert_eq!(
        read(&[
            steer("u1".into()),
            json!({"type":"data-flow-incomplete","sessionId":SOURCE})
        ])
        .await
        .unwrap()
        .provider_prompt_ids(),
        ["u1"]
    );
    // Ordinary compact boundaries are now supported (PRD §49).
    assert_eq!(
        read(&[
            steer("u1".into()),
            json!({"type":"system","uuid":"boundary","subtype":"compact_boundary","sessionId":SOURCE})
        ])
        .await
        .unwrap()
        .provider_prompt_ids(),
        ["u1"]
    );
    // Unimplemented fold topology encountered late still rejects all IDs.
    assert_eq!(
        read(&[
            steer("u1".into()),
            json!({"type":"user","uuid":"fold","fold":{"command":{"source_uuid":"u1"}},"sessionId":SOURCE})
        ])
        .await
        .unwrap_err(),
        TranscriptError::Unsupported
    );
}

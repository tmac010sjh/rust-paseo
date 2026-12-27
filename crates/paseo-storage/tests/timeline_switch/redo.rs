use super::*;
use std::fs;

#[tokio::test]
async fn same_length_prefix_at_the_wrong_sequence_cannot_authorize_marker_replay() {
    let home = tempfile::tempdir().unwrap();
    let (_, before, _) = committed(home.path()).await;
    let path = home.path().join(format!("{AGENT}.jsonl"));
    let control = path.with_extension("control.json");
    let published = fs::read(&control).unwrap();
    let complete = fs::read(&path).unwrap();
    let mut row: TimelineRow = serde_json::from_slice(&before).unwrap();
    assert_eq!(row.seq, 1);
    row.seq = 3;
    let mut conflict = serde_json::to_vec(&row).unwrap();
    conflict.push(b'\n');
    assert_eq!(conflict.len(), before.len());
    fs::write(&path, &conflict).unwrap();
    for _ in 0..2 {
        assert!(matches!(
            TimelineStore::new(home.path()).control(AGENT).await,
            Err(StorageError::Invalid(
                "timeline marker conflicts with history"
            ))
        ));
        assert_eq!(fs::read(&path).unwrap(), conflict);
        assert_eq!(fs::read(&control).unwrap(), published);
    }
    fs::write(&path, &before).unwrap();
    for _ in 0..2 {
        let store = TimelineStore::new(home.path());
        assert_eq!(
            store.control(AGENT).await.unwrap().active_segment_start_seq,
            2
        );
        assert_eq!(fs::read(&path).unwrap(), complete);
        assert_eq!(fs::read(&control).unwrap(), published);
    }
}

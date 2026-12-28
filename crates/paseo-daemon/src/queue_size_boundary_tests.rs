use super::*;
use crate::provider_runs::MAX_MESSAGE_TEXT_BYTES;
use tokio::sync::broadcast::error::TryRecvError;

#[tokio::test]
async fn one_byte_over_the_reopen_limit_is_never_published_or_acknowledged() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let id = "queue-size";
    let queue = DurableQueue::new(root.into());
    let path = queue.path(id);
    // Three legal messages and one variable-size message. The last byte
    // of the on-disk representation is the newline added by write_json_atomic.
    for key in ["one", "two", "three"] {
        let mut message = turn(key);
        message.text = "x".repeat(MAX_MESSAGE_TEXT_BYTES);
        queue.enqueue(id, message).await.unwrap();
    }
    let original = std::fs::read(&path).unwrap();
    let mut expected: Saved = serde_json::from_slice(&original).unwrap();
    let mut last = turn("four");
    last.seq = expected.next_seq;
    last.text.clear();
    expected.next_seq += 1;
    expected.items.push_back(last.clone());
    let overhead = serde_json::to_vec_pretty(&expected).unwrap().len() + 1;
    let remaining = MAX_FILE_BYTES as usize - overhead;
    assert!(remaining < MAX_MESSAGE_TEXT_BYTES);
    last.text = "y".repeat(remaining + 1);
    let cursor = queue.sync(id, &Value::Null).await.unwrap()["sync"].clone();
    let mut subscriber = queue.subscribe(id).await.unwrap();
    let err = queue.enqueue(id, last.clone()).await.unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Queue file exceeds limit")
    );
    assert_eq!(subscriber.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(queue.sync(id, &Value::Null).await.unwrap()["sync"], cursor);
    assert_eq!(queue.list(id).await.unwrap().len(), 3);
    assert!(std::fs::read(&path).unwrap() == original);
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 1);

    last.text.pop();
    queue.enqueue(id, last.clone()).await.unwrap();
    let delta = subscriber.try_recv().unwrap();
    assert_eq!(delta["prevSeq"], cursor["headSeq"]);
    assert_eq!(delta["seq"], cursor["headSeq"].as_u64().unwrap() + 1);
    assert_eq!(delta["event"]["upserts"].as_array().unwrap().len(), 1);
    assert!(delta["event"]["upserts"][0]["value"] == last.payload());
    assert_eq!(subscriber.try_recv(), Err(TryRecvError::Empty));
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len() as u64, MAX_FILE_BYTES);
    assert_eq!(bytes.last(), Some(&b'\n'));
    let reopened = DurableQueue::new(root.into());
    let items = reopened.list(id).await.unwrap();
    assert_eq!(items.len(), 4);
    assert_eq!(items[3].seq, 4);
    assert!(items[3].text == last.text);
    let removed = reopened.withdraw(id, "one").await.unwrap();
    assert_eq!(removed["withdrawn"], true);
    assert_eq!(removed["item"]["id"], "one");
    assert_eq!(
        DurableQueue::new(root.into()).list(id).await.unwrap().len(),
        3
    );
}

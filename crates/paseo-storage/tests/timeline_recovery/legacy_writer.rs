//! A legacy writer coordinates on the JSONL flock but does not take txn.lock.
use super::*;
use fs2::FileExt;
use paseo_storage::StorageError;
use std::{os::unix::fs::MetadataExt, time::Duration};
use tokio::time::{sleep, timeout};

// Wait for the kernel to report the blocked second flock on this inode.
// Seeing txn.lock alone would still race the cached writer's first stat.
async fn wait_for_writer(file: &fs::File) {
    let inode = file.metadata().unwrap().ino().to_string();
    let pid = std::process::id().to_string();
    let waiting = ["->", "FLOCK", "ADVISORY", "WRITE", pid.as_str()];
    timeout(Duration::from_secs(10), async {
        loop {
            if fs::read_to_string("/proc/locks")
                .unwrap()
                .lines()
                .any(|line| {
                    let mut fields = line.split_whitespace().skip(1);
                    fields.by_ref().take(waiting.len()).eq(waiting)
                        && fields.next().and_then(|dev_ino| dev_ino.rsplit(':').next())
                            == Some(inode.as_str())
                })
            {
                return;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("writer never waited for this history");
}

#[tokio::test]
async fn legacy_append_during_cached_lock_acquisition_cannot_be_overwritten() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    let (_, pinned) = writer
        .append_batch_if_head(vec![entry("row-1")], 0)
        .await
        .unwrap();
    let path = home.path().join("agent.jsonl");
    let mut legacy = fs::OpenOptions::new().append(true).open(&path).unwrap();
    FileExt::lock_exclusive(&legacy).unwrap();
    let competing = writer.clone();
    let pending = tokio::spawn(async move {
        competing
            .append_batch_if_head(vec![entry("stale")], 1)
            .await
    });
    wait_for_writer(&legacy).await;
    // A blocked hot writer must not serialize unrelated agents.
    let other = timeout(Duration::from_secs(5), store.append("other", entry("ok")))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(other.seq, 1);
    legacy.write_all(&row(2)).unwrap();
    legacy.sync_data().unwrap();
    FileExt::unlock(&legacy).unwrap();
    assert!(matches!(
        pending.await.unwrap(),
        Err(StorageError::Invalid(
            "timeline source changed before append"
        ))
    ));
    assert_eq!(fs::read(&path).unwrap(), [row(1), row(2)].concat());
    assert_eq!(pinned.replay("pi".into()).unwrap().head(), 1);
    let (retry, after) = writer
        .append_batch_if_head(vec![entry("row-3")], 2)
        .await
        .unwrap();
    assert_eq!(retry[0].seq, 3);
    assert_eq!(after.replay("pi".into()).unwrap().head(), 3);
    for _ in 0..2 {
        let reopened = TimelineStore::new(home.path());
        let rows = reopened.read_range("agent", 1, 4).await.unwrap();
        assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [1, 2, 3]);
        assert_eq!(fs::read(&path).unwrap(), [row(1), row(2), row(3)].concat());
        assert!(quarantines(home.path()).is_empty());
    }
}

//! Unlike a crash, a failed rename must return EIO and clean up temporary files.
use super::*;
use std::os::unix::fs::MetadataExt;

fn segments(dir: &Path) -> BTreeMap<String, (u64, Vec<u8>)> {
    files(dir, "agent.archive-")
        .into_iter()
        .map(|(name, bytes)| {
            let inode = fs::metadata(dir.join(&name)).unwrap().ino();
            (name, (inode, bytes))
        })
        .collect()
}

async fn check_history(dir: &Path, rows: &[TimelineRow], cold: usize) {
    let store = TimelineStore::new(dir);
    assert_eq!(
        store.read_archive_range(ID, 1, rows.len()).await.unwrap(),
        &rows[..cold]
    );
    assert_eq!(store.read_range(ID, 1, rows.len() + 1).await.unwrap(), rows);
    let snapshot = store.snapshot(ID).await.unwrap();
    assert_eq!(snapshot.head, rows.last().unwrap().seq);
    let mut scanned = vec![];
    snapshot
        .scan(|row| {
            scanned.push(row.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(scanned, rows);
    assert_eq!(fs::read(dir.join("agent.jsonl")).unwrap(), encoded(rows));
    assert!(files(dir, ".").is_empty());
}

#[tokio::test]
async fn failed_segment_then_manifest_rename_reuses_only_verified_cold_files() {
    for op in ["pack", "extend"] {
        let (_root, dir, rows) = seed(132).await;
        TimelineStore::new(&dir)
            .compact_archive(ID, 1)
            .await
            .unwrap();
        let manifest = dir.join("agent.archive.json");
        let old = fs::read(&manifest).unwrap();
        let base = segments(&dir);
        assert_eq!(base.len(), 1);
        for site in ["segment.rename", "manifest.rename"] {
            let (status, events) = invoke_child(
                &dir,
                json!({
                    "op":op,"through":130,"fault":{"site":site,"mode":"error"}
                }),
            );
            assert!(status.success(), "{op}/{site}");
            assert_eq!(
                events,
                [
                    json!({"hit":site,"mode":"error","bytes":0}),
                    json!({"op":op,"ok":false,"errno":libc::EIO})
                ]
            );
            assert_eq!(fs::read(&manifest).unwrap(), old);
            assert!(files(&dir, ".").is_empty());
            if site == "segment.rename" {
                assert_eq!(segments(&dir), base);
            }
            check_history(&dir, &rows, 1).await;
        }
        // A failed root rename leaves an immutable segment and, for the
        // 129-row plain extension, its sparse index. Neither is visible yet.
        let staged = segments(&dir);
        assert_eq!(staged.len(), if op == "pack" { 2 } else { 3 });
        assert!(
            base.iter()
                .all(|(name, file)| staged.get(name) == Some(file))
        );
        let (status, events) = invoke_child(&dir, json!({"op":op,"through":130}));
        assert!(status.success());
        assert_eq!(events, [json!({"op":op,"ok":true,"value":130})]);
        let published = fs::read(&manifest).unwrap();
        assert_ne!(old, published);
        for _ in 0..2 {
            check_history(&dir, &rows, 130).await;
            assert_eq!(fs::read(&manifest).unwrap(), published);
            assert_eq!(segments(&dir), staged);
        }
    }
}

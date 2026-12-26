//! Hot JSONL commits at LF. The separate trim WAL is a single checksummed JSON
//! transition, whose retained byte count describes the hot suffix.
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
};

use paseo_storage::{Result, StorageError, TimelineEntry, TimelineRow, TimelineStore};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const ID: &str = "agent";

fn entry(text: &str) -> TimelineEntry {
    TimelineEntry {
        timestamp: "offline".into(),
        item: json!({"type": "assistant_message", "text": text}),
        extra: Default::default(),
    }
}

async fn seed(dir: &Path) -> Result<(TimelineStore, Vec<TimelineRow>)> {
    let store = TimelineStore::new(dir);
    let (rows, _) = store
        .writer(ID)?
        .append_batch_if_head(vec![entry("first"), entry("保留"), entry("third")], 0)
        .await?;
    assert_eq!(rows.len(), 3);
    Ok((store, rows))
}

fn append_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(bytes)?;
    file.sync_data()?;
    Ok(())
}

async fn check_append(dir: &Path, mut expected: Vec<TimelineRow>) -> Result<()> {
    let store = TimelineStore::new(dir);
    assert_eq!(store.read_range(ID, 1, 10).await?, expected);
    let hot = dir.join("agent.jsonl");
    let mut bytes = fs::read(&hot)?;
    let next = TimelineRow {
        seq: 4,
        entry: entry("after recovery"),
    };
    serde_json::to_writer(&mut bytes, &next)?;
    bytes.push(b'\n');
    assert_eq!(store.append_if_head(ID, next.entry.clone(), 3).await?, next);
    // Check the write before any subsequent read can perform another repair.
    assert_eq!(fs::read(&hot)?, bytes);
    expected.push(next);
    drop(store);
    let reopened = TimelineStore::new(dir);
    assert_eq!(reopened.read_range(ID, 1, 10).await?, expected);
    assert_eq!(reopened.tail(ID, 10).await?.rows, expected);
    Ok(())
}

#[tokio::test]
async fn jsonl_torn_header_and_payload_recover_only_the_acknowledged_prefix() -> Result<()> {
    let line = serde_json::to_string(&TimelineRow {
        seq: 4,
        entry: entry("uncommitted\n🚀"),
    })?;
    let header = line.find(r#""item":"#).unwrap();
    // Split an escape, a UTF-8 character, or the final object from its LF.
    let payload = [
        line.find(r"\n").unwrap() + 1,
        line.find('🚀').unwrap() + 1,
        line.len(),
    ];
    for cut in (1..=header).chain(payload) {
        let home = tempfile::tempdir()?;
        let dir = home.path();
        let path = dir.join("agent.jsonl");
        let (store, rows) = seed(dir).await?;
        let prefix = fs::read(&path)?;
        let torn = &line.as_bytes()[..cut];
        append_bytes(&path, torn)?;
        drop(store);

        let reopened = TimelineStore::new(dir);
        let tail = reopened.tail(ID, 10).await?;
        assert_eq!(tail.rows, rows, "cut={cut}");
        assert_eq!(tail.complete_len, prefix.len() as u64, "cut={cut}");
        assert_eq!(
            fs::read(&path)?,
            [prefix.as_slice(), torn].concat(),
            "cut={cut}"
        );
        assert_eq!(reopened.snapshot(ID).await?.head, 3, "cut={cut}");
        assert_eq!(fs::read(&path)?, prefix, "cut={cut}");
        drop(reopened);

        check_append(dir, rows).await?;
        let mut copies = Vec::new();
        for file in fs::read_dir(dir)? {
            let file = file?;
            if file
                .file_name()
                .to_string_lossy()
                .starts_with("agent.jsonl.corrupt.")
            {
                copies.push(fs::read(file.path())?);
            }
        }
        assert_eq!(copies, [torn], "cut={cut}");
    }
    Ok(())
}

// The journal encoder is private. Use both published receipts and the manifest
// from a real advance to reproduce the committed state just before WAL removal.
async fn committed_journal(store: &TimelineStore, hot: &Path) -> Result<String> {
    let history: [u8; 32] = Sha256::digest(fs::read(hot)?).into();
    let receipt = hot.with_extension("trim.json");
    store.compact_archive(ID, 1).await?;
    store.trim_archive_prefix(ID, 1).await?;
    let previous: Value = serde_json::from_slice(&fs::read(&receipt)?)?;
    store.advance_trimmed_archive(ID, 2).await?;
    let next: Value = serde_json::from_slice(&fs::read(&receipt)?)?;
    let transition = json!({
        "version": 1,
        "previous": previous,
        "next": next,
        "manifest": fs::read_to_string(hot.with_extension("archive.json"))?,
        "temporary": ".trim-committed",
        "generation": store.control(ID).await?.generation,
        "history": history,
    });
    let checksum: [u8; 32] = Sha256::digest(serde_json::to_vec(&transition)?).into();
    Ok(serde_json::to_string(
        &json!({"transition": transition, "checksum": checksum}),
    )?)
}

async fn check_wal_cuts(cuts: impl FnOnce(&str) -> Vec<usize>) -> Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path();
    let hot = dir.join("agent.jsonl");
    let wal = hot.with_extension("trim.wal");
    let (mut store, rows) = seed(dir).await?;
    let journal = committed_journal(&store, &hot).await?;
    let evidence = || -> Result<_> {
        Ok((
            fs::read(&hot)?,
            fs::read(hot.with_extension("archive.json"))?,
            fs::read(hot.with_extension("trim.json"))?,
        ))
    };
    let before = evidence()?;
    let bytes = journal.as_bytes();
    let mut written = 0;
    let cuts = cuts(&journal);
    assert!(!cuts.is_empty());
    for cut in cuts {
        assert!(written < cut && cut < bytes.len());
        append_bytes(&wal, &bytes[written..cut])?;
        written = cut;
        drop(store);
        store = TimelineStore::new(dir);
        for error in [
            store.snapshot(ID).await.unwrap_err(),
            store
                .append(ID, entry("must not commit"))
                .await
                .unwrap_err(),
        ] {
            assert!(
                matches!(
                    error,
                    StorageError::Invalid("invalid timeline trim transition")
                ),
                "cut={cut}: {error}"
            );
        }
        assert_eq!(fs::read(&wal)?, &bytes[..cut], "cut={cut}");
        assert_eq!(evidence()?, before, "cut={cut}");
    }
    // Supplying the missing bytes must make this very same journal replayable.
    append_bytes(&wal, &bytes[written..])?;
    drop(store);
    check_append(dir, rows).await?;
    assert!(!wal.try_exists()?);
    Ok(())
}

#[tokio::test]
async fn torn_wal_header_blocks_recovery_and_append() -> Result<()> {
    check_wal_cuts(|wal| (1..=wal.find(r#""previous":"#).unwrap()).collect()).await
}

#[tokio::test]
async fn torn_wal_retained_length_blocks_recovery_and_append() -> Result<()> {
    check_wal_cuts(|wal| {
        let key = r#""retained":"#;
        let mut cuts = Vec::new();
        // Both the previous and next receipts bind a hot-file byte length.
        for (offset, _) in wal.match_indices(key) {
            let start = offset + key.len();
            let digits = wal[start..].bytes().take_while(u8::is_ascii_digit).count();
            assert!(digits > 1);
            cuts.extend(start..=start + digits);
        }
        cuts
    })
    .await
}

#[tokio::test]
async fn torn_wal_manifest_payload_blocks_recovery_and_append() -> Result<()> {
    check_wal_cuts(|wal| {
        let key = r#""manifest":""#;
        let start = wal.find(key).unwrap() + key.len();
        let end = wal.find(r#"","temporary":"#).unwrap();
        vec![start + 1, (start + end) / 2, end - 1, wal.len() - 1]
    })
    .await
}

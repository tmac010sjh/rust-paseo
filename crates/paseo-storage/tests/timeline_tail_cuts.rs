//! Reopen a real JSONL batch cut at every byte of its last record, including inside UTF-8.
use std::{
    fs,
    path::{Path, PathBuf},
};

use paseo_storage::{Result, TimelineEntry, TimelineRow, TimelineStore};
use serde_json::json;

fn row(seq: u64, text: &str) -> TimelineRow {
    TimelineRow {
        seq,
        entry: TimelineEntry {
            timestamp: "offline".into(),
            item: json!({"type": "assistant_message", "text": text}),
            extra: Default::default(),
        },
    }
}

fn line(row: &TimelineRow) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(row).unwrap();
    bytes.push(b'\n');
    bytes
}

fn quarantines(home: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for file in fs::read_dir(home)? {
        let file = file?;
        if file
            .file_name()
            .to_string_lossy()
            .starts_with("agent.jsonl.corrupt.")
        {
            paths.push(file.path());
        }
    }
    Ok(paths)
}

#[tokio::test]
async fn every_multibyte_tail_cut_recovers_once_across_two_appends() {
    let text = "中文🚀末行🙂";
    let last = row(3, text);
    let bytes = line(&last);
    assert!(std::str::from_utf8(&bytes).unwrap().contains(text));
    // Include the empty tail, a valid JSON object missing only LF, and the intact line.
    for cut in 0..=bytes.len() {
        check_cut(&last, &bytes, cut).await.unwrap_or_else(|error| {
            panic!("cut={cut}/{}: {error}", bytes.len());
        });
    }
}

async fn check_cut(last: &TimelineRow, bytes: &[u8], cut: usize) -> Result<()> {
    let home = tempfile::tempdir()?;
    let path = home.path().join("agent.jsonl");
    let mut expected = vec![row(1, "first"), row(2, "保留🌱")];
    let mut history: Vec<u8> = expected.iter().flat_map(line).collect();
    let mut batch: Vec<_> = expected.iter().map(|row| row.entry.clone()).collect();
    batch.push(last.entry.clone());
    TimelineStore::new(home.path())
        .writer("agent")?
        .append_batch_if_head(batch, 0)
        .await?;

    let suffix = if cut == bytes.len() {
        expected.push(last.clone());
        history.extend_from_slice(bytes);
        &[][..]
    } else {
        // Keep the original index and integrity stamp across the truncation.
        fs::OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_len((history.len() + cut) as u64)?;
        &bytes[..cut]
    };
    let mut first_copies = Vec::new();
    for (text, pending) in [("after-crash", suffix), ("after-reopen", &[][..])] {
        let store = TimelineStore::new(home.path());
        let context = format!("cut={cut}/{}, append={text}", bytes.len());
        let tail = store.tail("agent", 10).await?;
        assert_eq!(tail.rows, expected, "{context}");
        assert_eq!(tail.complete_len, history.len() as u64, "{context}");
        assert_eq!(
            fs::read(&path)?,
            [history.as_slice(), pending].concat(),
            "{context}"
        );
        assert_eq!(quarantines(home.path())?, first_copies, "{context}");

        let next = row(expected.len() as u64 + 1, text);
        let written = store.append("agent", next.entry.clone()).await?;
        assert_eq!(written, next, "{context}");
        history.extend(line(&next));
        expected.push(next);
        assert_eq!(fs::read(&path)?, history, "{context}");
        // Check the append itself before read_range can run recovery.
        let copies = quarantines(home.path())?;
        assert_eq!(copies.len(), usize::from(!suffix.is_empty()), "{context}");
        if let Some(copy) = copies.first() {
            assert_eq!(fs::read(copy)?, suffix, "{context}");
        }
        if pending.is_empty() {
            assert_eq!(copies, first_copies, "{context}");
        } else {
            first_copies = copies;
        }
        assert_eq!(
            store.read_range("agent", 1, 10).await?,
            expected,
            "{context}"
        );
    }
    Ok(())
}

//! One real storage operation per invocation; expected outcomes live only in Python.
use std::{env, io, path::Path, time::Duration};

use serde::Deserialize;
use serde_json::{Value, json};

use super::{FAULT, Fault, emit, operation};
use crate::{
    ArchiveTtlPolicy, Result, Storage, StorageError, TIMELINE_BATCH_ROWS, TimelineEntry,
    TimelineStore, write_json_atomic,
};

const ID: &str = "agent";

#[derive(Deserialize)]
struct Request {
    op: String,
    fault: Option<Fault>,
    #[serde(default)]
    entries: Vec<TimelineEntry>,
    #[serde(default)]
    head: u64,
    #[serde(default)]
    through: u64,
    state: Option<Value>,
}

async fn run(home: &Path, store: &TimelineStore, request: Request) -> Result<Value> {
    let through = request.through;
    let value = match request.op.as_str() {
        "atomic" => {
            write_json_atomic(&home.join("state.json"), &request.state.unwrap())?;
            Value::Null
        }
        "append" => {
            let writer = store.writer(ID)?;
            let mut head = request.head;
            let mut rows = Vec::new();
            for batch in request.entries.chunks(TIMELINE_BATCH_ROWS) {
                let (added, view) = writer.append_batch_if_head(batch.to_vec(), head).await?;
                rows.extend(added);
                head = view.head;
            }
            json!({"head":head,"rows":rows})
        }
        "compact" => json!(store.compact_archive(ID, through).await?.last_seq),
        "pack" => json!(
            store
                .compact_compressed_archive(ID, through)
                .await?
                .last_seq
        ),
        "extend" => json!(store.extend_archive(ID, through).await?.last_seq),
        "trim" => json!(store.trim_archive_prefix(ID, through).await?),
        "advance" => json!(store.advance_trimmed_archive(ID, through).await?.last_seq),
        "index" => json!(store.index_stats(ID).await?.indexed_rows),
        "cleanup" => {
            let report = store
                .cleanup_archives(ArchiveTtlPolicy {
                    ttl: Duration::ZERO,
                    ..Default::default()
                })
                .await?;
            json!({"removed":report.removed_segments,"indexes":report.removed_indexes,
                "errors":report.errors,"busy":report.skipped_active,"complete":report.cycle_complete})
        }
        "inspect" => {
            let stats = store.index_stats(ID).await?;
            let view = store.snapshot(ID).await?;
            let mut scan = Vec::new();
            view.scan(|row| {
                scan.push(row.clone());
                Ok(())
            })?;
            let range = store.read_range(ID, 1, 1024).await?;
            let cold = store.read_archive_range(ID, 1, 1024).await?;
            json!({"head":view.head,"scan":scan,"range":range,"cold":cold,
                "indexed":stats.indexed_rows,"bytes":stats.indexed_bytes,
                "rebuilt":stats.rebuilt,"incremental":stats.incremental})
        }
        _ => panic!("unknown storage operation"),
    };
    Ok(value)
}

#[tokio::test]
#[ignore = "subprocess entry point for scripts/io_recovery/verify.py"]
async fn child() {
    if env::var_os("RP12C_CHILD").is_none() {
        return;
    }
    let home = env::current_dir().unwrap();
    assert_eq!(home.file_name().unwrap(), "home");
    assert!(
        home.parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("io-recovery-")
    );
    let mut request: Request = serde_json::from_reader(io::stdin().lock()).unwrap();
    let storage = Storage::open(&home).await.unwrap();
    if let Some(fault) = request.fault.take() {
        assert!(FAULT.set(fault).is_ok());
    }
    let op = request.op.clone();
    match run(&home, &storage.timelines, request).await {
        Ok(value) => {
            emit(json!({"op":op,"ok":true,"value":value}));
            operation("ack", || Ok(())).unwrap();
        }
        Err(StorageError::Io(error)) => {
            emit(json!({"op":op,"ok":false,"errno":error.raw_os_error()}))
        }
        Err(error) => panic!("unexpected storage failure: {error}"),
    }
}

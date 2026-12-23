//! Reopen real Pi JSONL at deterministic pauses in a separate local writer.
use paseo_providers::{ProviderError, read_pi_prompt_history};
use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::Path,
    process::Stdio,
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::timeout,
};

fn snapshot(path: &Path) -> (u64, SystemTime, Vec<u8>) {
    let meta = fs::symlink_metadata(path).unwrap();
    assert!(meta.is_file());
    (
        meta.ino(),
        meta.modified().unwrap(),
        fs::read(path).unwrap(),
    )
}

#[tokio::test]
async fn incomplete_fork_recovers_at_json_eof_and_reopens_after_replacement() {
    let home = tempfile::tempdir().unwrap();
    let cwd = home.path().canonicalize().unwrap();
    timeout(Duration::from_secs(10), check_history(&cwd))
        .await
        .expect("Pi tail writer/reader handshake timed out");
}

async fn check_history(cwd: &Path) {
    let path = cwd.join("session.jsonl");
    let mut writer = Command::new("/usr/bin/python3")
        .args(["-I", "-B", "-c", include_str!("pi_tail/writer.py")])
        .env_clear()
        .env("HOME", cwd)
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut ready = BufReader::new(writer.stdout.take().unwrap()).lines();
    let mut ack = writer.stdin.take().unwrap();
    let mut original = None;
    let mut previous = Vec::new();
    for (stage, expected) in [
        ("base", Some(["root", "lost"])),
        ("utf8", None),
        ("json", None),
        ("bare", Some(["root", "fork"])),
        ("lf", Some(["root", "fork"])),
        ("replace", Some(["seed", "leaf"])),
    ] {
        assert_eq!(ready.next_line().await.unwrap().as_deref(), Some(stage));
        let before = snapshot(&path);
        let (inode, _, bytes) = &before;
        if stage == "replace" {
            assert_ne!(Some(*inode), original);
            assert_eq!(bytes.len(), previous.len());
        } else {
            assert_eq!(*inode, *original.get_or_insert(*inode));
            let added = bytes
                .strip_prefix(previous.as_slice())
                .expect("append only");
            match stage {
                "utf8" => assert!(added.ends_with(&"🌱".as_bytes()[..2])),
                "json" => assert!(std::str::from_utf8(bytes).is_ok()),
                "bare" => assert_eq!(added, b"}"),
                "lf" => assert_eq!(added, b"\n"),
                _ => {}
            }
        }

        // The writer cannot advance between either read and its source check.
        for attempt in 1..=2 {
            let result = read_pi_prompt_history(path.clone(), "tail-test".into(), cwd.into()).await;
            assert_eq!(
                snapshot(&path),
                before,
                "{stage} read {attempt} changed the file"
            );
            if let Some(ids) = expected {
                let history = result.unwrap_or_else(|err| panic!("{stage} read {attempt}: {err}"));
                assert!(history.prompts.is_empty(), "{stage} read {attempt}");
                assert_eq!(history.replay_prompt_ids, ids, "{stage} read {attempt}");
            } else {
                assert!(
                    matches!(result, Err(ProviderError::Protocol(_))),
                    "{stage} read {attempt}: {result:?}"
                );
            }
        }
        previous = before.2;
        ack.write_all(b"next\n").await.unwrap();
    }
    drop(ack);
    assert!(writer.wait().await.unwrap().success());
}

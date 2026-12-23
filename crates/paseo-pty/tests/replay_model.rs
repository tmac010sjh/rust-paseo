//! Byte-for-byte replay and reconnect tests on real Linux PTYs.
#![cfg(target_os = "linux")]

#[path = "replay_model/model.rs"]
mod model;

use std::{fmt::Write, time::Duration};

use model::{History, Viewer};
use paseo_pty::{Session, SessionOptions};
use tempfile::TempDir;
use tokio::time::timeout;

const LIVE: usize = 8;
const LIMIT: Duration = Duration::from_secs(10);

// The single ready byte is emitted only after disabling echo and translations.
// Each command releases exactly one payload. No prompts or test-harness banners.
const WRITER: &str = r#"
    stty raw -echo || exit 90
    printf '!'
    while read -r mode payload; do
        printf '%b' "$payload" || exit 91
        if [ "$mode" = last ]; then exit 23; fi
    done
    exit 92
"#;

async fn release(session: &Session, bytes: &[u8], last: bool) {
    // POSIX printf %b accepts \0ddd, including NUL. The shell never evaluates
    // payloads as code, and the original unencoded bytes feed the oracle.
    let mut command = String::from(if last { "last " } else { "more " });
    for byte in bytes {
        write!(command, "\\0{byte:03o}").unwrap();
    }
    command.push('\n');
    session.write(command.as_bytes()).await.unwrap();
}

#[derive(Clone, Copy)]
enum Link {
    Keep,
    Disconnect,
    AttachDuringWrite,
    AttachAfterDrain,
}

fn schedule(mut seed: u64) -> Vec<(Link, Vec<u8>)> {
    use Link::*;
    // Nine one-byte barriers overflow the live queue by exactly one chunk.
    let mut steps: Vec<_> = b"123456789"
        .iter()
        .map(|&b| (Disconnect, vec![b]))
        .collect();
    steps.extend([
        (AttachAfterDrain, b"\x1b[38;".to_vec()),
        (Keep, b"5;203m".to_vec()),
        (AttachAfterDrain, vec![0xe7]),
        (Keep, vec![0x95, 0x8c]), // 界 across the replay/live seam
        (AttachAfterDrain, b"\x1b[0m\0".to_vec()), // capacity 7 now starts inside 界
        (AttachDuringWrite, b"\xff\r\n\x00\xf0\x9f".to_vec()),
        (Keep, vec![0xa6, 0x80]), // 🦀
    ]);

    // Keep each release <= LIVE bytes: even a one-byte-per-read PTY cannot
    // overrun a viewer draining at every barrier. The seed alone drives the LCG.
    let mut draw = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        seed.to_be_bytes()
    };
    for _ in 0..48 {
        let [action, size, ..] = draw();
        let link = match action % 4 {
            0 => Keep,
            1 => Disconnect,
            2 => AttachDuringWrite,
            _ => AttachAfterDrain,
        };
        steps.push((link, draw()[..=usize::from(size) % LIVE].to_vec()));
    }

    // The slow viewer must drain the last eight single-byte chunks even after
    // the child exits. Race a reconnect against the very last byte.
    steps.extend(b"\x1b[0m\0\xff\xe7\x95".iter().map(|&b| (Keep, vec![b])));
    steps.push((AttachDuringWrite, vec![0x8c]));
    steps
}

async fn exercise(session: &Session, seed: u64, capacity: usize) {
    let mut history = History::new(capacity);
    history.append(b"!");
    let mut fast = Viewer::default();
    fast.attach(session, &history, 0);
    fast.drain(&history, false).await;
    history.barrier(session);

    let mut roaming = Viewer::default();
    let mut slow = Viewer::default();
    roaming.attach(session, &history, history.end());
    slow.attach(session, &history, history.end());
    let mut published = 0;
    let steps = schedule(seed);
    for (index, (link, bytes)) in steps.iter().enumerate() {
        let last = index + 1 == steps.len();
        if !matches!(link, Link::Keep) {
            roaming.detach();
        }
        let before = history.end();
        history.append(bytes);
        release(session, bytes, last).await;
        if matches!(link, Link::AttachDuringWrite) {
            roaming.attach(session, &history, before);
        }
        if last {
            // Deliberately wait for exit before reading queued output.
            let exit = session.wait().await;
            assert_eq!(exit.code, Some(23), "{exit:?}");
            assert_eq!(exit.signal, None);
            assert_eq!(exit.error, None);
            assert_eq!(session.exit_status(), Some(exit));
        }
        published += fast.drain(&history, last).await;
        history.barrier(session);
        if matches!(link, Link::AttachAfterDrain) {
            roaming.attach(session, &history, history.end());
        }
        if roaming.connected() {
            roaming.drain(&history, last).await;
        }
        if index == LIVE || last {
            slow.recover_lag(session, &history, published).await;
            assert_eq!(slow.drain(&history, last).await, LIVE);
            published = 0;
        } else if index == LIVE + 1 {
            // Check the first live continuation after recovery, then reconnect
            // at the same byte position: the entire new snapshot is overlap.
            assert_eq!(slow.drain(&history, false).await, published);
            slow.detach();
            slow.attach(session, &history, history.end());
            published = 0;
        }
    }

    let mut late = Viewer::default();
    late.attach(session, &history, history.end());
    assert_eq!(late.drain(&history, true).await, 0);
}

async fn run_case(seed: u64, capacity: usize) {
    eprintln!("PASEO_PTY_REPLAY_SEED={seed} replay_capacity={capacity}");
    let home = TempDir::new().unwrap();
    let mut options = SessionOptions::new(home.path());
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert("PATH".into(), "/bin:/usr/bin".into());
    options.command = "/bin/sh".into();
    options.args = vec!["-c".into(), WRITER.into()];
    options.replay_capacity = capacity;
    options.broadcast_capacity = LIVE;
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup")
        .unwrap();

    // Record the supervisor while the shell is still gated. Defer checking
    // procfs results so a failed assertion cannot bypass the bounded close.
    let shell = session.pid();
    let status = std::fs::read_to_string(format!("/proc/{shell}/status"));
    let child = session.clone();
    let result =
        tokio::spawn(async move { timeout(LIMIT, exercise(&child, seed, capacity)).await }).await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    assert_eq!(exit.error, None);
    let supervisor: u32 = status
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .expect("PTY supervisor")
        .trim()
        .parse()
        .unwrap();
    for pid in [shell, supervisor] {
        assert!(
            !std::path::Path::new(&format!("/proc/{pid}"))
                .try_exists()
                .unwrap(),
            "unreaped PID {pid}"
        );
    }
    result
        .expect("PTY model failed")
        .expect("PTY model timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_replay_matches_byte_history() {
    let seeds = match std::env::var("PASEO_PTY_REPLAY_SEED") {
        Ok(value) => vec![value.parse::<u64>().expect("decimal replay seed")],
        Err(_) => vec![0, 20261222, 0x5eed_cafe],
    };
    for seed in seeds {
        for capacity in [0, 1, 7, 9, 31, 512] {
            run_case(seed, capacity).await;
        }
    }
}

//! Recover a stalled viewer while a fast viewer keeps a real PTY moving.
#![cfg(target_os = "linux")]

use std::{ffi::OsStr, os::unix::ffi::OsStrExt, time::Duration};

use paseo_pty::{OutputChunk, Replay, Session, SessionOptions, Subscription};
use tempfile::TempDir;
use tokio::{
    sync::broadcast::error::{RecvError, TryRecvError},
    time::timeout,
};

const LIVE: usize = 4;
const LIMIT: Duration = Duration::from_secs(10);

// Raw argv preserves even the individual, invalid UTF-8 fragments. The first
// byte signals that input is safe. Each subsequent newline releases one part.
const WRITER: &str = r#"
    stty raw -echo || exit 90
    printf '!'
    for part; do
        IFS= read -r ack || exit 91
        printf '%s' "$part" || exit 92
    done
    exit 17
"#;

const PREFIX: &[u8] = b"A\xf0\x9f";
const FIRST: &[&[u8]] = &[b"\xa6\x80", b"\x1b[", b"38;", b"5;", b"203", b"m\xe7"];
const RESUME: &[u8] = b"\x95\x8c";
const SECOND: &[&[u8]] = &[
    b"\xf0\x9f",
    b"\x8c\x8d",
    b"\x1b]",
    b"0;",
    b"pty",
    b"\x1b",
    b"\\",
    b"\x1b[",
    b"0",
];
const BRIDGE: &[u8] = b"m\xe2";
const TAIL: &[u8] = b"\x98\x83\r\n";

fn check_cut(cut: &Replay, stream: &[u8], start: usize) {
    assert_eq!(cut.start_offset, start as u64);
    assert_eq!(cut.end_offset, stream.len() as u64);
    assert_eq!(cut.data, stream[start..]);
}

// A write may fragment into multiple PTY reads. Check *every* live boundary
// and keep the real chunks for accounting, not just the number of barriers.
async fn read_part(
    sub: &mut Subscription,
    received: &mut Vec<u8>,
    base: usize,
    part: &[u8],
) -> Vec<OutputChunk> {
    let before = received.len();
    let mut chunks = Vec::new();
    while received.len() < before + part.len() {
        let chunk = sub.recv().await.expect("live continuation");
        assert!(!chunk.data.is_empty());
        assert_eq!(chunk.offset, (base + received.len()) as u64);
        received.extend_from_slice(&chunk.data);
        assert_eq!(chunk.end_offset(), (base + received.len()) as u64);
        chunks.push(chunk);
    }
    assert_eq!(&received[before..], part);
    chunks
}

async fn advance(
    session: &Session,
    fast: &mut Subscription,
    stream: &mut Vec<u8>,
    parts: &[&[u8]],
) -> Vec<OutputChunk> {
    let mut published = Vec::new();
    for part in parts {
        // Even one byte per read cannot lag the fast viewer at this barrier.
        assert!(part.len() <= LIVE);
        session.write(b"\n").await.unwrap();
        published.extend(read_part(fast, stream, 0, part).await);
    }
    published
}

async fn lag<'a>(slow: &mut Subscription, published: &'a [OutputChunk]) -> &'a [OutputChunk] {
    assert!(published.len() > LIVE);
    let skipped = published.len() - LIVE;
    assert_eq!(slow.recv().await, Err(RecvError::Lagged(skipped as u64)));
    &published[skipped..]
}

async fn exercise(session: Session, capacity: usize, missing: usize) {
    let mut fast = session.attach();
    let mut stream = fast.replay.data.clone();
    check_cut(&fast.replay, &stream, 0);
    if stream.is_empty() {
        read_part(&mut fast, &mut stream, 0, b"!").await;
    }
    assert_eq!(stream, b"!");
    let mut slow = session.attach();
    check_cut(&slow.replay, &stream, 0);
    let mut caught = slow.replay.data.clone();
    advance(&session, &mut fast, &mut stream, &[PREFIX]).await;
    read_part(&mut slow, &mut caught, 0, PREFIX).await;

    // Lag inside 🦀. Take the *whole* replay, then verify and discard the
    // already accounted-for suffix still queued on the original receiver.
    let first = advance(&session, &mut fast, &mut stream, FIRST).await;
    let queued = lag(&mut slow, &first).await;
    let replay = session.replay_from(caught.len() as u64).unwrap();
    check_cut(&replay, &stream, caught.len());
    caught.extend_from_slice(&replay.data);
    for expected in queued {
        let duplicate = slow.recv().await.unwrap();
        assert_eq!(&duplicate, expected);
        assert_eq!(
            &*duplicate.data,
            &caught[duplicate.offset as usize..duplicate.end_offset() as usize]
        );
    }
    assert_eq!(slow.try_recv(), Err(TryRecvError::Empty));
    advance(&session, &mut fast, &mut stream, &[RESUME]).await;
    read_part(&mut slow, &mut caught, 0, RESUME).await;
    assert_eq!(caught, stream);

    // Lag again. Exactly fitting the burst vs. one byte too little puts the
    // retained boundary at the start of 🌍 vs. inside it. Even the oldest
    // queued chunk starts later, so a missing byte really is unrecoverable.
    let requested = caught.len();
    let second = advance(&session, &mut fast, &mut stream, SECOND).await;
    let queued = lag(&mut slow, &second).await;
    let replay = session.replay_from(requested as u64).unwrap();
    let oldest = requested + missing;
    check_cut(&replay, &stream, oldest);
    assert!(queued[0].offset > replay.start_offset);
    assert_eq!(slow.recv().await.unwrap(), queued[0]);
    drop(slow);
    let base = if missing == 0 {
        0
    } else {
        assert!(replay.start_offset > requested as u64);
        caught.clear(); // Never concatenate across the hole.
        oldest
    };
    caught.extend_from_slice(&replay.data);

    // The ring moves while disconnected. The saved replay ends inside CSI;
    // attach overlaps it but also contains new bytes ending inside ☃.
    advance(&session, &mut fast, &mut stream, &[BRIDGE]).await;
    let mut slow = session.attach();
    check_cut(&slow.replay, &stream, stream.len() - capacity);
    assert_eq!(session.replay_from(requested as u64).unwrap(), slow.replay);
    let overlap = (replay.end_offset - slow.replay.start_offset) as usize;
    assert!(overlap > 0 && overlap < slow.replay.data.len());
    caught.extend_from_slice(&slow.replay.data[overlap..]);
    assert_eq!(caught, stream[base..]);

    // Wait for natural exit *before* reading the final live bytes. Both
    // receivers must still drain the tail, and a late one gets only replay.
    let tail_start = stream.len();
    session.write(b"\n").await.unwrap();
    let exit = session.wait().await;
    assert_eq!(exit.code, Some(17), "{exit:?}");
    assert_eq!(exit.signal, None);
    assert_eq!(exit.error, None);
    read_part(&mut fast, &mut stream, 0, TAIL).await;
    read_part(&mut slow, &mut caught, base, TAIL).await;
    assert_eq!(caught, stream[base..]);
    assert_eq!(fast.recv().await, Err(RecvError::Closed));
    assert_eq!(slow.recv().await, Err(RecvError::Closed));
    check_cut(
        &session.replay_from(tail_start as u64).unwrap(),
        &stream,
        tail_start,
    );
    let mut late = session.attach();
    check_cut(&late.replay, &stream, stream.len() - capacity);
    assert_eq!(late.recv().await, Err(RecvError::Closed));
}

async fn run(missing: usize) {
    let home = TempDir::new().unwrap();
    let mut options = SessionOptions::new(home.path());
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert("PATH".into(), "/bin:/usr/bin".into());
    options.args = vec!["-c".into(), WRITER.into(), "lag-writer".into()];
    for parts in [&[PREFIX][..], FIRST, &[RESUME], SECOND, &[BRIDGE, TAIL]] {
        for part in parts {
            options.args.push(OsStr::from_bytes(part).to_owned());
        }
    }
    let capacity = SECOND.iter().map(|part| part.len()).sum::<usize>() - missing;
    options.replay_capacity = capacity;
    options.broadcast_capacity = LIVE;
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup")
        .unwrap();

    // Retain a handle outside the task so even a panic or stalled barrier
    // goes through a bounded close before the temporary HOME is removed.
    let child = session.clone();
    let result =
        tokio::spawn(async move { timeout(LIMIT, exercise(child, capacity, missing)).await }).await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    assert_eq!(exit.error, None);
    assert!(
        !std::path::Path::new(&format!("/proc/{}", session.pid()))
            .try_exists()
            .unwrap()
    );
    result
        .expect("catch-up failed")
        .expect("catch-up timed out");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_and_reattach_preserve_every_byte_at_capacity() {
    run(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_exposes_one_missing_byte_then_reattach_preserves_the_suffix() {
    run(1).await;
}

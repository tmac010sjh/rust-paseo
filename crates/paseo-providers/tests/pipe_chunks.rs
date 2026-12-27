//! Compare the public event streams, not just the codecs, across actual pipe writes.
#[path = "pipe_chunks/native.rs"]
mod native;
#[path = "pipe_chunks/pi.rs"]
mod pi;
#[path = "support/mod.rs"]
mod support;

use std::{
    collections::BTreeMap,
    fmt::Debug,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Tail {
    Live,
    Lf,
    Bare,
    Truncated,
}

const EOF_CASES: [Tail; 3] = [Tail::Lf, Tail::Bare, Tail::Truncated];

fn install_writer(
    home: &Path,
    peer: &Path,
    env: &mut BTreeMap<String, String>,
    plan: &str,
    tail: Tail,
) -> PathBuf {
    let writer = home.join("pipe-writer");
    fs::write(&writer, include_bytes!("pipe_chunks/writer.py")).unwrap();
    fs::set_permissions(&writer, fs::Permissions::from_mode(0o700)).unwrap();
    env.insert("PIPE_PEER".into(), peer.to_str().unwrap().into());
    env.insert("PIPE_PLAN".into(), plan.into());
    let ending = match tail {
        Tail::Live => "live",
        Tail::Lf => "lf",
        Tail::Bare => "bare",
        Tail::Truncated => "truncated",
    };
    env.insert("PIPE_TAIL".into(), ending.into());
    writer
}

async fn compare<T: Debug + PartialEq, F: Future<Output = T>>(
    case: &str,
    run: impl Fn(&'static str) -> F,
) {
    let mut reference = None;
    for plan in ["whole", "split", "batch"] {
        eprintln!("{case}: {plan}");
        let events = timeout(Duration::from_secs(10), run(plan))
            .await
            .unwrap_or_else(|_| panic!("{case}: {plan} timed out"));
        if let Some(expected) = &reference {
            assert_eq!(
                &events, expected,
                "{case}: {plan} differs from whole frames"
            );
        } else {
            reference = Some(events);
        }
    }
}

#[path = "pipe_chunks/antigravity.rs"]
mod antigravity;

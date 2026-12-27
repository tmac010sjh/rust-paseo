//! Hold the peer between two bytes of a Unicode scalar until a new read is possible.
use super::*;
use serde_json::json;
use std::fs;

const PEER: &str = r#"
import os, signal, sys
from pathlib import Path

signal.alarm(12)
assert Path.cwd() == Path.home() and os.environ['PI_OFFLINE'] == '1'
os.write(1, b'\r\n\t \n"\xe7')
release = sys.stdin.buffer.readline()
Path("received").write_bytes(release)
assert release == b'"release"\n'
os.write(1, b'\x8c\xab"\r\n' + sys.argv[1].encode())
sys.exit(23)
"#;

#[tokio::test]
async fn canceled_read_retains_a_split_scalar_and_charges_crlf_before_draining_exit() {
    for (limit, tail) in [(7, "{}"), (7, "{"), (6, "{}")] {
        let home = tempfile::tempdir().unwrap();
        let root = home.path();
        let launch = PiLaunch {
            executable: "/usr/bin/python3".into(),
            args: vec!["-I".into(), "-c".into(), PEER.into(), tail.into()],
            cwd: root.into(),
            env: [
                ("HOME".into(), root.to_string_lossy().into_owned()),
                ("PI_OFFLINE".into(), "1".into()),
            ]
            .into(),
            supervisor: None,
        };
        let mut process = PiProcess::spawn(
            &launch,
            &ProviderLimits {
                max_frame_bytes: limit,
                ..Default::default()
            },
        )
        .unwrap();
        let pid = process.pid().unwrap();
        timeout(Duration::from_secs(8), async {
            // Poll the real reader before yielding. Drop the pending future and
            // inspect the retained bytes, not the timing of the child's writes.
            loop {
                tokio::select! {
                    biased;
                    result = process.next() => panic!("read finished before release: {result:?}"),
                    _ = tokio::task::yield_now() => {}
                }
                if process.stdout.partial == b"\"\xe7" {
                    break;
                }
            }
            assert!(!root.join("received").try_exists().unwrap());
            assert_eq!(
                process.check_open(Instant::now(), || false),
                Err(ProviderError::Timeout)
            );
            process.send(&json!("release")).await.unwrap();
            // Let the leader exit with both the rest of the row and the EOF
            // fragment still in the pipe. The observed exit wins the deadline.
            while process.before_shutdown(ProviderError::Timeout) == ProviderError::Timeout {
                tokio::task::yield_now().await;
            }
            assert_eq!(process.pid(), Err(ProviderError::EarlyExit(Some(23))));
            assert_eq!(process.exit_code(), Some(23));
            assert_eq!(fs::read(root.join("received")).unwrap(), b"\"release\"\n");
            if limit == 6 {
                assert_eq!(process.next().await, Err(ProviderError::FrameTooLarge));
            } else {
                assert_eq!(process.next().await, Ok(Some(json!("猫"))));
                if tail == "{}" {
                    assert_eq!(process.next().await, Ok(Some(json!({}))));
                } else {
                    assert_eq!(process.next().await, Err(ProviderError::InvalidFrame));
                }
                assert_eq!(process.next().await, Ok(None));
            }
            assert_eq!(
                process.shutdown(true, Duration::from_secs(1)).await,
                Some(23)
            );
            assert!(process.group.pgid.is_none());
            assert!(
                !std::path::Path::new(&format!("/proc/{pid}"))
                    .try_exists()
                    .unwrap()
            );
        })
        .await
        .unwrap();
    }
}

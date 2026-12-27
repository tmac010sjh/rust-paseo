use super::{ProviderError, ProviderKind, SessionSpec};
use paseo_providers::{ProviderLimits, discover_native_catalog};
use std::{fs, path::Path, time::Duration};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};

#[tokio::test]
async fn missing_catalog_executable_returns_a_sanitized_startup_error() {
    let dir = tempfile::tempdir().unwrap();
    let spec = SessionSpec::new(
        ProviderKind::Codex,
        dir.path().join("absent peer"),
        dir.path(),
    );
    let (_tx, rx) = watch::channel(false);
    let error = discover_native_catalog(spec, ProviderLimits::default(), rx)
        .await
        .unwrap_err();
    assert_eq!(
        error,
        ProviderError::Protocol("Native catalog startup failed".into())
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn stopped_catalog_joins_the_peer_even_with_an_unfinished_reply() {
    for provider in [ProviderKind::Claude, ProviderKind::Codex] {
        for notify in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let mut spec = SessionSpec::new(
                provider,
                concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/fixtures/catalog_stop.py"
                ),
                root,
            );
            spec.env
                .insert("HOME".into(), root.to_str().unwrap().into());
            let limits = ProviderLimits {
                request_timeout: Duration::from_secs(15),
                ..Default::default()
            };
            let (tx, rx) = watch::channel(false);
            // Keep the notified channel open until discovery returns.
            let _live_sender = notify.then(|| tx.clone());
            let stop = async move {
                let ready = root.join("ready");
                while !ready.try_exists().unwrap() {
                    sleep(Duration::from_millis(5)).await;
                }
                let pid = fs::read_to_string(ready).unwrap().parse::<u32>().unwrap();
                let process = format!("/proc/{pid}");
                assert!(Path::new(&process).is_dir());
                assert!(!root.join("stopped").exists());
                if notify {
                    tx.send(true).unwrap();
                }
                drop(tx);
                process
            };
            let (result, process) = timeout(Duration::from_secs(20), async {
                tokio::join!(discover_native_catalog(spec, limits, rx), stop)
            })
            .await
            .unwrap();
            assert_eq!(result.unwrap_err(), ProviderError::TaskStopped);
            assert!(!Path::new(&process).try_exists().unwrap());
            let request = match provider {
                ProviderKind::Claude => "control_request catalog-init",
                ProviderKind::Codex => "initialize 1",
                _ => unreachable!(),
            };
            assert_eq!(
                fs::read_to_string(root.join("stopped")).unwrap(),
                format!("{request}\nTERM\n")
            );
        }
    }
}

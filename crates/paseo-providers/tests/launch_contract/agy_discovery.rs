use super::{ProviderError, ProviderKind, SessionSpec};
use paseo_providers::{AntigravityCatalog, ProviderLimits};
use std::{fs, path::Path, sync::Arc, time::Duration};

fn catalog(home: &Path, scenario: &str) -> AntigravityCatalog {
    let mut spec = SessionSpec::new(
        ProviderKind::Antigravity,
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/agy_discovery.py"
        ),
        home,
    );
    spec.env
        .insert("HOME".into(), home.to_str().unwrap().into());
    spec.env.insert("DISCOVERY_CASE".into(), scenario.into());
    AntigravityCatalog::new(
        spec,
        ProviderLimits {
            max_frame_bytes: 64,
            request_timeout: Duration::from_secs(2),
            shutdown_grace: Duration::from_millis(200),
            ..Default::default()
        },
    )
    .unwrap()
}

fn reaped(pid: &str) {
    let pid: u32 = pid.parse().unwrap();
    assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
}

fn check_probes(home: &Path) {
    let calls = fs::read_to_string(home.join("calls")).unwrap();
    let mut probes = vec![];
    for row in calls.lines() {
        let (arg, pid) = row.split_once(' ').unwrap();
        reaped(pid);
        probes.push(arg);
    }
    probes.sort_unstable();
    assert_eq!(probes, ["--help", "models"]);
}

#[tokio::test]
async fn diagnostics_are_drained_but_only_help_combines_both_streams() {
    let home = tempfile::tempdir().unwrap();
    let discovery = catalog(home.path(), "verbose");
    let (available, first, second) = tokio::join!(
        discovery.available(),
        discovery.models(),
        discovery.models()
    );
    assert_eq!(available, Ok(true));
    let models = first.unwrap();
    assert!(Arc::ptr_eq(&models, &second.unwrap()));
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "offline-model");
    assert_eq!(models[0].metadata.len(), 1);
    assert_eq!(models[0].metadata["name"], "Example");
    check_probes(home.path());
}

#[tokio::test]
async fn model_failure_is_cached_separately_after_invalid_output_or_group_timeout() {
    for (scenario, expected) in [
        (
            "invalid",
            ProviderError::Protocol("Antigravity catalog: models are not UTF-8".into()),
        ),
        ("timeout", ProviderError::Timeout),
    ] {
        let home = tempfile::tempdir().unwrap();
        let discovery = catalog(home.path(), scenario);
        let (a, b) = tokio::join!(discovery.models(), discovery.models());
        for result in [a, b, discovery.models().await] {
            assert_eq!(result.unwrap_err(), expected);
        }
        if scenario == "timeout" {
            assert!(home.path().join("term").is_file());
            reaped(&fs::read_to_string(home.path().join("helper")).unwrap());
        }
        assert_eq!(discovery.available().await, Ok(true));
        check_probes(home.path());
    }
}

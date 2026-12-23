use super::*;

#[test]
fn daemon_version_is_only_rendered_when_it_is_a_plain_numeric_semver() {
    assert!(safe_version("0.18.2"));
    assert!(!safe_version("version-secret-token"));
    assert!(!safe_version("1.2.3+metadata"));
}

#[test]
fn report_only_fails_for_error_findings() {
    assert!(Report::new(vec![Check::new("home", Status::Ok, "ready")]).ok);
    assert!(Report::new(vec![Check::new("daemon", Status::Warning, "stopped")]).ok);
    assert!(!Report::new(vec![Check::new("home", Status::Error, "not a directory")]).ok);
}

#[test]
fn home_check_reports_missing_and_usable_directories_without_mutating_them() {
    let missing = tempfile::tempdir().unwrap().path().join("missing-home");
    assert_eq!(check_home(&missing).status, Status::Error);

    let home = tempfile::tempdir().unwrap();
    assert!(matches!(
        check_home(home.path()).status,
        Status::Ok | Status::Warning
    ));
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn provider_search_is_isolated_and_reports_only_executable_candidates() {
    let temp = tempfile::tempdir().unwrap();
    for name in ["pi", "claude", "codex"] {
        std::fs::write(temp.path().join(name), "not executed").unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for name in ["pi", "claude"] {
            std::fs::set_permissions(
                temp.path().join(name),
                std::fs::Permissions::from_mode(0o700),
            )
            .unwrap();
        }
        std::fs::set_permissions(
            temp.path().join("codex"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    let (found, missing) = providers_on_paths(&[temp.path().to_path_buf()]);
    #[cfg(unix)]
    assert_eq!(found, ["pi", "claude"]);
    #[cfg(unix)]
    assert_eq!(missing, ["codex"]);
    #[cfg(not(unix))]
    assert_eq!(found, ["pi", "claude", "codex"]);
}

#[test]
fn provider_search_requires_an_executable_file_on_path() {
    let temp = tempfile::tempdir().unwrap();
    let pi = temp.path().join("pi");
    std::fs::write(&pi, "not executed").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(executable_accessible(&pi));
        std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(!executable_accessible(&pi));
    }
}

#[test]
fn a_regular_file_is_not_accepted_as_the_paseo_home_directory() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("not-a-home");
    std::fs::write(&file, "do not read").unwrap();
    assert_eq!(check_home(&file).status, Status::Error);
}

#[cfg(unix)]
#[test]
fn disk_bytes_widens_before_multiplying_and_saturates() {
    assert_eq!(disk_bytes(1_048_576_u32, 4096_u32), 1_u64 << 32);
    assert_eq!(disk_bytes(u64::MAX, 4096_u64), u64::MAX);
    assert_eq!(disk_bytes(-1_i64, 4096_u32), 0);
}

#[test]
fn missing_home_disk_probe_uses_existing_ancestor_or_skips() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("does-not-exist").join("nested");
    let check = check_disk(&path);
    assert!(matches!(
        check.status,
        Status::Ok | Status::Warning | Status::Skipped
    ));
    assert!(existing_parent(&path).is_some());
}

#[test]
fn malformed_core_file_is_reported_without_exposing_its_contents() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("config.json"),
        r#"{"apiToken":"do-not-print""#,
    )
    .unwrap();
    let check = check_home(home.path());
    assert_eq!(check.status, Status::Error);
    assert!(!check.message.contains("do-not-print"));
    assert!(!format!("{:?}", check.details).contains("do-not-print"));
}

#[test]
fn core_configuration_files_must_be_json_objects() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("daemon-keypair.json"), "[]").unwrap();
    assert_eq!(check_home(home.path()).status, Status::Error);
}

#[test]
fn process_check_requires_a_verifiable_identity_before_reporting_a_live_process() {
    let home = tempfile::tempdir().unwrap();
    assert_eq!(check_process(home.path()).status, Status::Ok);

    std::fs::write(
        home.path().join("paseo.pid"),
        serde_json::json!({"pid":std::process::id()}).to_string(),
    )
    .unwrap();
    let incomplete = check_process(home.path());
    assert_eq!(incomplete.status, Status::Warning);
    assert!(incomplete.message.contains("identity cannot be verified"));

    let identity = paseo_daemon::lifecycle::pid::process_identity(std::process::id()).unwrap();
    std::fs::write(
        home.path().join("paseo.pid"),
        serde_json::json!({
            "pid":identity.pid,
            "uid":identity.uid,
            "bootId":identity.boot_id,
            "processStartTicks":identity.start_ticks,
        })
        .to_string(),
    )
    .unwrap();
    assert_eq!(check_process(home.path()).status, Status::Ok);
}

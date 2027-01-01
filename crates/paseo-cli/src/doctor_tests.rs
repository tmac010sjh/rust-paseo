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
    for name in ["pi", "claude", "codex", "opencode"] {
        std::fs::write(temp.path().join(name), "not executed").unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for name in ["pi", "claude", "opencode"] {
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
    assert_eq!(found, ["pi", "claude", "opencode"]);
    #[cfg(unix)]
    assert_eq!(missing, ["codex"]);
    #[cfg(not(unix))]
    assert_eq!(found, ["pi", "claude", "codex", "opencode"]);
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

#[test]
fn reject_empty_too_long_or_incomplete_versions_and_skip_unknown_disk() {
    for invalid in ["", "1..3", "1.2", "1.2.3.4", "1.2.1234567890"] {
        assert!(!safe_version(invalid));
    }
    let check = check_disk(Path::new(""));
    assert_eq!(check.status, Status::Skipped);
    assert!(check.message.contains("no existing home ancestor"));
    // procfs reports zero allocatable bytes. Read stats only, never write to it.
    #[cfg(target_os = "linux")]
    {
        let low = check_disk(Path::new("/proc/self"));
        assert_eq!(low.status, Status::Warning);
        assert_eq!(low.details.unwrap()["availableBytes"], 0);
    }
}

#[cfg(unix)]
#[test]
fn home_access_and_core_file_errors_take_priority_over_mode_warning() {
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
    };
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("isolated");
    fs::create_dir(&home).unwrap();
    let mode = |bits| fs::set_permissions(&home, fs::Permissions::from_mode(bits)).unwrap();
    if unsafe { libc::geteuid() } != 0 {
        for (bits, readable, writable) in [(0o300, false, true), (0o500, true, false)] {
            mode(bits);
            let check = check_home(&home);
            mode(0o700);
            assert_eq!(check.status, Status::Error);
            assert_eq!(
                check.details.unwrap(),
                json!({"path":home,"readable":readable,"writable":writable})
            );
        }
    }
    mode(0o770);
    let file = home.join("config.json");
    fs::write(&file, b"{}").unwrap();
    assert_eq!(check_home(&home).status, Status::Warning);
    let large = fs::File::create(&file).unwrap();
    large.set_len(1024 * 1024 + 1).unwrap();
    let check = check_home(&home);
    assert_eq!(check.status, Status::Error);
    assert!(check.message.contains("1 MiB"));
    assert_eq!(large.metadata().unwrap().len(), 1024 * 1024 + 1);
    let target = root.path().join("original");
    fs::write(&target, b"{}").unwrap();
    fs::remove_file(&file).unwrap();
    symlink(&target, &file).unwrap();
    assert_eq!(check_home(&home).status, Status::Error);
    assert_eq!(fs::read_link(&file).unwrap(), target);
    fs::remove_file(&file).unwrap();
    symlink(&file, &file).unwrap();
    let check = check_home(&file);
    assert_eq!(check.status, Status::Error);
    assert_eq!(check.message, "Paseo home directory cannot be inspected.");
}

#[test]
fn diagnostic_distinguishes_incomplete_and_stale_legacy_owners() {
    let home = tempfile::tempdir().unwrap();
    let file = home.path().join("paseo.pid");
    let id = paseo_daemon::lifecycle::pid::process_identity(std::process::id()).unwrap();
    let record = json!({"pid":id.pid,"uid":id.uid,"bootId":"old-boot","startTicks":id.start_ticks});
    for (key, bad) in [
        ("pid", json!(1)),
        ("pid", json!(2147483648_u64)),
        ("uid", Value::Null),
        ("bootId", json!("")),
        ("startTicks", json!("")),
    ] {
        let mut incomplete = record.clone();
        incomplete[key] = bad;
        std::fs::write(&file, incomplete.to_string()).unwrap();
        let check = check_process(home.path());
        assert_eq!(check.status, Status::Warning);
        assert!(check.message.contains("incomplete"));
    }
    std::fs::write(&file, record.to_string()).unwrap();
    let check = check_process(home.path());
    assert_eq!(check.status, Status::Warning);
    assert!(check.message.contains("stale"));
    assert_eq!(std::fs::read_to_string(file).unwrap(), record.to_string());
}

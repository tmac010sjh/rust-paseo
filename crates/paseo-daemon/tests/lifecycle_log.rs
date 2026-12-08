#![cfg(target_os = "linux")]

use paseo_daemon::lifecycle::log::{
    DEFAULT_LOG_MAX_BYTES, JsonLogWriter, LifecycleEvent, LogLevel, LogRecord, RotationPolicy,
};
use std::{
    fs, io,
    os::unix::fs::{MetadataExt, symlink},
};

fn record(time: u64) -> LogRecord<'static> {
    LogRecord::new(
        time,
        LogLevel::Info,
        "fixture-host",
        LifecycleEvent::Started,
    )
}

#[test]
fn logs_are_pino_compatible_json_lines_with_static_messages() {
    let home = tempfile::tempdir().unwrap();
    let mut writer = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
    let record = LogRecord::new(
        1000,
        LogLevel::Warn,
        "host\n\"escaped",
        LifecycleEvent::ShutdownRequested,
    );
    writer.write_record(&record).unwrap();
    writer.sync_all().unwrap();
    let line = fs::read_to_string(home.path().join("daemon.log")).unwrap();
    assert_eq!(line.lines().count(), 1);
    let value: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(value["time"], 1000);
    assert_eq!(value["level"], 40);
    assert_eq!(value["event"], "shutdown_requested");
    assert_eq!(value["msg"], "Daemon shutdown requested");
    assert_eq!(value["pid"], std::process::id());
    assert_eq!(
        fs::metadata(home.path().join("daemon.log")).unwrap().mode() & 0o777,
        0o600
    );
    assert!(
        matches!(JsonLogWriter::open(home.path(), RotationPolicy::default()), Err(e) if e.kind() == io::ErrorKind::AlreadyExists)
    );
}

#[test]
fn logs_rotate_at_real_ten_mib_record_boundary() {
    let home = tempfile::tempdir().unwrap();
    let base = LogRecord::new(1000, LogLevel::Info, "", LifecycleEvent::Started)
        .json_line()
        .unwrap()
        .len();
    let hostname = "h".repeat(DEFAULT_LOG_MAX_BYTES as usize - base);
    let exact = LogRecord::new(1000, LogLevel::Info, &hostname, LifecycleEvent::Started);
    let mut writer = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
    writer.write_record(&exact).unwrap();
    assert_eq!(
        fs::metadata(home.path().join("daemon.log")).unwrap().len(),
        DEFAULT_LOG_MAX_BYTES
    );
    assert!(!home.path().join("daemon.log.1").exists());
    writer.write_record(&record(1001)).unwrap();
    writer.sync_all().unwrap();
    assert_eq!(
        fs::metadata(home.path().join("daemon.log.1"))
            .unwrap()
            .len(),
        DEFAULT_LOG_MAX_BYTES
    );
    let value: serde_json::Value =
        serde_json::from_slice(&fs::read(home.path().join("daemon.log")).unwrap()).unwrap();
    assert_eq!(value["time"], 1001);
}

#[test]
fn logs_reopen_append_and_keep_only_three_archives() {
    let home = tempfile::tempdir().unwrap();
    let max = record(1000).json_line().unwrap().len() as u64;
    let policy = RotationPolicy {
        max_bytes: max * 2,
        archives: 3,
    };
    {
        let mut writer = JsonLogWriter::open(home.path(), policy).unwrap();
        writer.write_record(&record(1000)).unwrap();
        writer.write_record(&record(1001)).unwrap();
        writer.sync_all().unwrap();
    }
    let mut writer = JsonLogWriter::open(home.path(), policy).unwrap();
    for time in 1002..1010 {
        writer.write_record(&record(time)).unwrap();
    }
    writer.sync_all().unwrap();
    for (name, expected) in [
        ("daemon.log", [1008, 1009]),
        ("daemon.log.1", [1006, 1007]),
        ("daemon.log.2", [1004, 1005]),
        ("daemon.log.3", [1002, 1003]),
    ] {
        let text = fs::read_to_string(home.path().join(name)).unwrap();
        let times: Vec<u64> = text
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).unwrap()["time"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(times, expected);
        assert!(fs::metadata(home.path().join(name)).unwrap().len() <= policy.max_bytes);
    }
    assert!(!home.path().join("daemon.log.4").exists());
}

#[test]
fn logs_reject_oversized_records_and_invalid_policy_without_rotation() {
    let home = tempfile::tempdir().unwrap();
    let size = record(1000).json_line().unwrap().len() as u64;
    let policy = RotationPolicy {
        max_bytes: size - 1,
        archives: 3,
    };
    let mut writer = JsonLogWriter::open(home.path(), policy).unwrap();
    assert_eq!(
        writer.write_record(&record(1000)).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        fs::metadata(home.path().join("daemon.log")).unwrap().len(),
        0
    );
    assert!(!home.path().join("daemon.log.1").exists());
    drop(writer);
    for policy in [
        RotationPolicy {
            max_bytes: 0,
            archives: 3,
        },
        RotationPolicy {
            max_bytes: size,
            archives: 0,
        },
    ] {
        assert!(JsonLogWriter::open(home.path(), policy).is_err());
    }
}

#[test]
fn torn_tail_repair_preserves_complete_prefix_and_discards_uncommitted_bytes() {
    // Include invalid UTF-8 and even valid JSON without its committing newline.
    for tail in [
        b"{\"time\":".as_slice(),
        b"{\"hostname\":\"\xe4\xb8".as_slice(),
        b"{\"time\":1001}".as_slice(),
        b"\r".as_slice(),
    ] {
        let home = tempfile::tempdir().unwrap();
        let prefix = record(1000).json_line().unwrap();
        let mut interrupted = prefix.clone();
        interrupted.extend_from_slice(tail);
        fs::write(home.path().join("daemon.log"), interrupted).unwrap();
        fs::write(home.path().join("daemon.log.1"), b"archive-sentinel").unwrap();
        let mut writer = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
        assert_eq!(writer.repaired_tail_bytes(), tail.len() as u64);
        assert_eq!(fs::read(home.path().join("daemon.log")).unwrap(), prefix);
        writer.write_record(&record(1002)).unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        let mut expected = prefix;
        expected.extend_from_slice(&record(1002).json_line().unwrap());
        assert_eq!(fs::read(home.path().join("daemon.log")).unwrap(), expected);
        assert_eq!(
            fs::read(home.path().join("daemon.log.1")).unwrap(),
            b"archive-sentinel"
        );
        let writer = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
        assert_eq!(writer.repaired_tail_bytes(), 0, "repair is idempotent");
    }
}

#[test]
fn torn_tail_repair_searches_across_blocks_and_handles_no_complete_record() {
    for prefix in [Vec::new(), record(1000).json_line().unwrap()] {
        for tail_size in [8191, 8192, 8193, 24_577] {
            let home = tempfile::tempdir().unwrap();
            let mut bytes = prefix.clone();
            bytes.resize(bytes.len() + tail_size, b'x');
            fs::write(home.path().join("daemon.log"), bytes).unwrap();
            let mut writer = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
            assert_eq!(writer.repaired_tail_bytes(), tail_size as u64);
            assert_eq!(fs::read(home.path().join("daemon.log")).unwrap(), prefix);
            writer.write_record(&record(1001)).unwrap();
            writer.sync_all().unwrap();
            let mut expected = prefix.clone();
            expected.extend_from_slice(&record(1001).json_line().unwrap());
            assert_eq!(fs::read(home.path().join("daemon.log")).unwrap(), expected);
        }
    }
}

#[test]
fn complete_log_bytes_are_unchanged_and_repair_precedes_rotation_accounting() {
    let home = tempfile::tempdir().unwrap();
    let complete = record(1000).json_line().unwrap();
    let max_bytes = (complete.len() * 2) as u64;
    fs::write(home.path().join("daemon.log"), &complete).unwrap();
    let policy = RotationPolicy {
        max_bytes,
        archives: 3,
    };
    let writer = JsonLogWriter::open(home.path(), policy).unwrap();
    assert_eq!(writer.repaired_tail_bytes(), 0);
    assert_eq!(fs::read(home.path().join("daemon.log")).unwrap(), complete);
    drop(writer);
    let mut torn = complete.clone();
    torn.resize(max_bytes as usize + 19, b'x');
    fs::write(home.path().join("daemon.log"), torn).unwrap();
    let mut writer = JsonLogWriter::open(home.path(), policy).unwrap();
    writer.write_record(&record(1001)).unwrap();
    writer.sync_all().unwrap();
    assert!(!home.path().join("daemon.log.1").exists());
    assert_eq!(
        fs::metadata(home.path().join("daemon.log")).unwrap().len(),
        max_bytes
    );
    writer.write_record(&record(1002)).unwrap();
    writer.sync_all().unwrap();
    let mut expected_archive = complete;
    expected_archive.extend_from_slice(&record(1001).json_line().unwrap());
    assert_eq!(
        fs::read(home.path().join("daemon.log.1")).unwrap(),
        expected_archive
    );
}

#[test]
fn logs_refuse_symlink_active_guard_and_archive_paths() {
    for name in ["daemon.log", "daemon.log.lock"] {
        let home = tempfile::tempdir().unwrap();
        let outside = tempfile::NamedTempFile::new().unwrap();
        fs::write(outside.path(), "sentinel").unwrap();
        symlink(outside.path(), home.path().join(name)).unwrap();
        assert!(JsonLogWriter::open(home.path(), RotationPolicy::default()).is_err());
        assert_eq!(fs::read_to_string(outside.path()).unwrap(), "sentinel");
    }
    let home = tempfile::tempdir().unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    fs::write(outside.path(), "sentinel").unwrap();
    symlink(outside.path(), home.path().join("daemon.log.1")).unwrap();
    let size = record(1000).json_line().unwrap().len() as u64;
    let mut writer = JsonLogWriter::open(
        home.path(),
        RotationPolicy {
            max_bytes: size,
            archives: 3,
        },
    )
    .unwrap();
    writer.write_record(&record(1000)).unwrap();
    assert!(writer.write_record(&record(1001)).is_err());
    assert_eq!(fs::read_to_string(outside.path()).unwrap(), "sentinel");
}

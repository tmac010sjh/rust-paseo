use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};

#[tokio::test]
async fn invalid_local_metadata_never_replaces_a_persisted_identity() {
    let dir = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(dir.path());
    home.write_server_id(" stable ".into()).await.unwrap();
    for value in ["  ", "a\nb", "a\rb", "a\0b"] {
        invalid(
            home.write_server_id(value.into()).await,
            "server ID must be a nonempty line",
        );
        assert_eq!(
            home.read_server_id().await.unwrap().as_deref(),
            Some("stable")
        );
    }
    let path = dir.path().join("server-id");
    fs::write(&path, [255]).unwrap();
    invalid(
        home.get_or_create_server_id().await,
        "expected UTF-8 identity file",
    );
    assert_eq!(fs::read(&path).unwrap(), [255]);
    let pair = DaemonKeyPair {
        v: 2,
        public_key_b64: STANDARD.encode([1; 32]),
        secret_key_b64: STANDARD.encode([2; 32]),
        extra: Default::default(),
    };
    let expected = pair.clone();
    let first = home
        .get_or_create_daemon_keypair(move || Ok(pair))
        .await
        .unwrap();
    assert!(first == expected);
    for bad in [
        DaemonKeyPair {
            v: 1,
            ..expected.clone()
        },
        DaemonKeyPair {
            public_key_b64: "?".into(),
            ..expected.clone()
        },
        DaemonKeyPair {
            secret_key_b64: STANDARD.encode([0; 31]),
            ..expected.clone()
        },
    ] {
        invalid(
            home.write_daemon_keypair(bad).await,
            "expected v2 base64-encoded 32-byte daemon keys",
        );
        let current = HomeStorage::new(dir.path())
            .get_or_create_daemon_keypair(|| panic!("existing identity must be reused"))
            .await
            .unwrap();
        assert!(current == expected);
    }
    let path = dir.path().join("daemon-keypair.json");
    fs::write(&path, b"{").unwrap();
    assert!(matches!(
        home.get_or_create_daemon_keypair(|| panic!("do not regenerate"))
            .await,
        Err(StorageError::Json(_))
    ));
    assert!(fs::read(&path).unwrap() == b"{");
}

#[tokio::test]
async fn url_safe_alphabet_round_trips_without_accepting_padding_or_standard_base64() {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let dir = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(dir.path());
    // Deterministically exercise both non-alphanumeric characters on this temporary disk.
    let mut bytes = [0; 32];
    bytes[..3].copy_from_slice(&[0xfb, 0xff, 0xff]);
    let sample = URL_SAFE_NO_PAD.encode(bytes);
    assert!(sample.contains('-') && sample.contains('_'));
    home.write_local_credential(sample.clone()).await.unwrap();
    let file = dir.path().join("local-credential");
    let original = fs::read(&file).unwrap();
    assert!(original == format!("{sample}\n").as_bytes());
    for bad in [
        sample.replace('-', "+"),
        sample.replace('_', "/"),
        format!("{sample}="),
    ] {
        invalid(
            home.write_local_credential(bad).await,
            "invalid local credential",
        );
        let reopened = HomeStorage::new(dir.path());
        assert!(reopened.read_local_credential().await.unwrap().as_ref() == Some(&sample));
        assert!(fs::read(&file).unwrap() == original);
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn unreadable_metadata_is_not_absence_and_delete_only_removes_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local-credential");
    fs::create_dir(&path).unwrap();
    let marker = path.join("retained");
    fs::write(&marker, b"original").unwrap();
    let home = HomeStorage::new(dir.path());
    for err in [
        home.read_local_credential().await.unwrap_err(),
        home.delete_local_credential().await.unwrap_err(),
    ] {
        assert!(matches!(err, StorageError::Io(e) if e.kind() == std::io::ErrorKind::IsADirectory));
        assert_eq!(fs::read(&marker).unwrap(), b"original");
    }
    fs::rename(&path, dir.path().join("backup")).unwrap();
    assert!(home.read_local_credential().await.unwrap().is_none());
    home.delete_local_credential().await.unwrap();
    assert_eq!(
        fs::read(dir.path().join("backup/retained")).unwrap(),
        b"original"
    );
}

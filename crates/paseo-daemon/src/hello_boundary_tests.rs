use super::*;
use crate::daemon_password::PasswordEpoch;
use futures_util::FutureExt;
use serde_json::json;

#[test]
fn malformed_configuration_and_invalid_hello_fields_are_rejected() {
    assert!(LocalCredential::from_token("").is_err());
    let format = format!("$2b$10${}", ".".repeat(53));
    assert!(node_bcrypt_format(&format));
    for index in [0, 3, 4, 5, 6] {
        let mut malformed = format.clone();
        malformed.replace_range(index..=index, "_");
        assert!(!node_bcrypt_format(&malformed));
    }
    let hello =
        json!({"type":"hello","clientId":"observer","clientType":"cli","protocolVersion":1});
    assert!(HelloRequest::parse(hello.clone()).is_ok());
    for (field, value) in [
        ("clientId", json!("  ")),
        ("protocolVersion", json!(1.5)),
        ("protocolVersion", json!(1_u64 << 53)),
    ] {
        let mut bad = hello.clone();
        bad[field] = value;
        assert!(HelloRequest::parse(bad).is_err());
    }
}

#[tokio::test]
async fn rotation_ignores_unconfigured_and_initial_epochs_and_never_synthesizes_a_close() {
    let epoch = |version, configured| PasswordEpoch {
        version,
        configured,
        close_reason: "changed",
    };
    let (tx, rx) = tokio::sync::watch::channel(epoch(0, false));
    let mut changes = Some(rx);
    {
        let mut wait = std::pin::pin!(wait_for_password_rotation(&mut changes));
        for update in [epoch(0, true), epoch(1, false)] {
            tx.send(update).unwrap();
            assert!(wait.as_mut().now_or_never().is_none());
        }
        tx.send(epoch(2, true)).unwrap();
        assert_eq!(wait.now_or_never(), Some("changed"));
    }
    drop(tx);
    assert!(
        wait_for_password_rotation(&mut changes)
            .now_or_never()
            .is_none()
    );
}

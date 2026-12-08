use paseo_daemon::auth::{HelloRejection, HelloRequest, LocalCredential};
use serde_json::{Value, json};

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

#[tokio::test]
async fn credential_is_loaded_from_explicit_temporary_home_and_debug_is_redacted() {
    let home = tempfile::tempdir().unwrap();
    tokio::fs::write(home.path().join("local-credential"), format!("{TOKEN}\n"))
        .await
        .unwrap();
    let credential = LocalCredential::load(home.path()).await.unwrap();
    assert!(credential.matches(TOKEN));
    assert!(!credential.matches("BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"));
    assert!(!credential.matches("short"));
    assert!(!format!("{credential:?}").contains(TOKEN));
    assert!(LocalCredential::from_token(&"!".repeat(43)).is_err());
    tokio::fs::write(
        home.path().join("local-credential"),
        format!("{TOKEN}{}invalid", " ".repeat(200)),
    )
    .await
    .unwrap();
    assert!(LocalCredential::load(home.path()).await.is_err());
}

#[test]
fn hello_gate_rejects_missing_password_wrong_token_and_wrong_version() {
    let credential = LocalCredential::from_token(TOKEN).unwrap();
    let base = json!({"type":"hello","clientId":"fixture","clientType":"cli","protocolVersion":1});
    let check = |value| {
        HelloRequest::parse(value)
            .unwrap()
            .authenticate(&credential, 1)
            .map(|_| ())
    };
    assert_eq!(check(base.clone()), Err(HelloRejection::Required));
    let mut value = base.clone();
    value["auth"] = json!({"kind":"password","password":TOKEN});
    assert_eq!(check(value), Err(HelloRejection::Incorrect));
    let mut value = base.clone();
    value["auth"] = json!({"kind":"localCredential","token":"wrong"});
    assert_eq!(check(value), Err(HelloRejection::Incorrect));
    let mut value = base.clone();
    value["auth"] = json!({"kind":"localCredential","token":TOKEN});
    assert!(check(value.clone()).is_ok());
    value["protocolVersion"] = json!(2);
    assert_eq!(check(value), Err(HelloRejection::Protocol));
    for (key, invalid) in [
        ("auth", Value::Null),
        ("clientId", json!("")),
        ("clientType", json!("unknown")),
        ("protocolVersion", json!(1.5)),
    ] {
        let mut value = base.clone();
        value[key] = invalid;
        assert!(
            HelloRequest::parse(value).is_err(),
            "accepted invalid {key}"
        );
    }
}

use super::*;
use paseo_daemon::{auth_admission::AdmissionPolicy, daemon_password::DaemonPasswordStore};
use paseo_storage::HomeStorage;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn password_rpc_revokes_both_cipher_modes_and_pending_encrypted_hello_without_stopping_control()
 {
    let password_home = TempDir::new().unwrap();
    let storage = HomeStorage::new(password_home.path());
    storage
        .write_config(json!({"daemon":{"auth":{"mode":"nodeCompatible"}}}))
        .await
        .unwrap();
    let store = DaemonPasswordStore::new(None, false, Some(storage));
    let admission = SessionAdmission::NodeCompatible(AdmissionPolicy::with_password_store(
        store,
        Some(LocalCredential::from_token(TOKEN).unwrap()),
    ));
    let fixture = Fixture::with_policy(
        false,
        SessionServerConfig::default(),
        RelayLimits::default(),
        Some(admission),
    )
    .await;
    let mut control = fixture.socket().await;
    let mut protected = fixture
        .channel(&mut control, "password-protected", false)
        .await;
    let mut protected_hello = hello(None);
    protected_hello["clientId"] = json!("protected-password-client");
    protected
        .send(&Frame::text(protected_hello.to_string()))
        .await
        .unwrap();
    assert_eq!(
        recv(&mut protected).await["message"]["payload"]["status"],
        "server_info"
    );
    let mut legacy = fixture.channel(&mut control, "password-legacy", true).await;
    let mut legacy_hello = hello(None);
    legacy_hello["clientId"] = json!("legacy-password-client");
    legacy
        .send(&Frame::text(legacy_hello.to_string()))
        .await
        .unwrap();
    assert_eq!(
        recv(&mut legacy).await["message"]["payload"]["status"],
        "server_info"
    );
    let mut pending = fixture
        .channel(&mut control, "password-pending", false)
        .await;
    let (mut trusted, initial) = local_hello(&fixture, &hello(Some(TOKEN))).await;
    assert_eq!(
        initial.unwrap()["message"]["payload"]["localCredentialAuth"],
        true
    );
    trusted.send(Message::text(json!({"type":"session","message":{"type":"daemon.auth.password.set.request","requestId":"rotate-relay","password":"synthetic-relay-rotation"}}).to_string())).await.unwrap();
    let response = timeout(WAIT, async {
        loop {
            let Some(Ok(Message::Text(text))) = trusted.next().await else {
                panic!("missing local response");
            };
            let frame: Value = serde_json::from_str(&text).unwrap();
            if frame["message"]["payload"]["requestId"] == "rotate-relay" {
                break frame["message"].clone();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(response["type"], "daemon.auth.password.set.response");
    assert_eq!(response["payload"]["disconnectedSessionCount"], 2);
    for channel in [&mut protected, &mut legacy, &mut pending] {
        assert!(matches!(
            timeout(WAIT, channel.receive()).await.unwrap(),
            Ok(None) | Err(_)
        ));
    }
    pong(&mut control).await;
    let mut renewed = fixture
        .channel(&mut control, "password-renewed", false)
        .await;
    let mut password_hello = hello(None);
    password_hello["auth"] = json!({"kind":"password","password":"synthetic-relay-rotation"});
    renewed
        .send(&Frame::text(password_hello.to_string()))
        .await
        .unwrap();
    assert_eq!(
        recv(&mut renewed).await["message"]["payload"]["status"],
        "server_info"
    );
    healthy_rpc(&mut renewed).await;
    drop((trusted, renewed, protected, legacy, pending));
    fixture.server.shutdown().await.unwrap();
}

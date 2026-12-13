//! Shared password state is exercised without exposing an incomplete management
//! RPC. Listener revocation remains a separate feature-release gate.
use paseo_daemon::{
    auth::{LocalCredential, SessionAdmission},
    auth_admission::{AdmissionCredential, AdmissionPolicy, AdmissionRejection},
    daemon_password::DaemonPasswordStore,
    dispatch::SessionDispatcher,
};
use paseo_storage::HomeStorage;

#[tokio::test]
async fn environment_override_is_trimmed_never_persisted_and_does_not_enable_strict_mode() {
    let temporary = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(temporary.path());
    home.write_config(serde_json::json!({"daemon":{"auth":{"mode":"nodeCompatible"}}}))
        .await
        .unwrap();
    let original = tokio::fs::read(temporary.path().join("config.json"))
        .await
        .unwrap();
    let credential =
        LocalCredential::from_token("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").unwrap();
    let node = SessionAdmission::load(&home, credential.clone())
        .await
        .unwrap();
    let strict = SessionAdmission::LocalCredential(credential);
    assert!(
        strict
            .with_environment_password(Some("synthetic-ignored".into()))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        node.with_environment_password(Some("\u{feff}\t ".into()))
            .await
            .unwrap()
            .is_none()
    );
    let environment = node
        .with_environment_password(Some("\u{feff}  synthetic-environment \n".into()))
        .await
        .unwrap()
        .unwrap();
    let SessionAdmission::NodeCompatible(policy) = environment else {
        panic!("expected Node mode");
    };
    assert!(policy.password_store().status().managed_by_env);
    assert!(
        policy
            .authenticate(Some(AdmissionCredential::Password("synthetic-environment")))
            .await
            .is_ok()
    );
    assert!(
        policy
            .authenticate(Some(AdmissionCredential::LocalCredential(
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            )))
            .await
            .is_ok()
    );
    assert_eq!(
        policy
            .password_store()
            .set_password(None, None, true)
            .await
            .unwrap_err(),
        paseo_daemon::daemon_password::PasswordError::ManagedByEnv
    );
    assert!(
        original
            == tokio::fs::read(temporary.path().join("config.json"))
                .await
                .unwrap()
    );
}

#[tokio::test]
async fn shared_ingress_policies_observe_committed_password_changes_and_restart() {
    let temporary = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(temporary.path());
    home.write_config(
        serde_json::json!({"daemon":{"auth":{"mode":"nodeCompatible"}},"future":"preserved"}),
    )
    .await
    .unwrap();
    let credential =
        LocalCredential::from_token("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").unwrap();
    let store = DaemonPasswordStore::new(None, false, Some(home.clone()));
    let local = AdmissionPolicy::with_password_store(store.clone(), Some(credential.clone()));
    let relay = AdmissionPolicy::with_password_store(store.clone(), Some(credential));
    assert!(local.authenticate(None).await.is_ok());
    assert!(relay.authenticate(None).await.is_ok());
    store
        .set_password(Some("synthetic-first".into()), None, true)
        .await
        .unwrap();
    assert_eq!(
        local.authenticate(None).await,
        Err(AdmissionRejection::PasswordRequired)
    );
    assert_eq!(
        relay.authenticate(None).await,
        Err(AdmissionRejection::PasswordRequired)
    );
    assert!(
        relay
            .authenticate(Some(AdmissionCredential::Password("synthetic-first")))
            .await
            .is_ok()
    );
    store
        .set_password(
            Some("synthetic-second".into()),
            Some("synthetic-first".into()),
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        local
            .authenticate(Some(AdmissionCredential::Password("synthetic-first")))
            .await,
        Err(AdmissionRejection::IncorrectPassword)
    );
    assert_eq!(
        relay
            .authenticate(Some(AdmissionCredential::Password("synthetic-first")))
            .await,
        Err(AdmissionRejection::IncorrectPassword)
    );
    assert!(
        local
            .authenticate(Some(AdmissionCredential::LocalCredential(
                "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            )))
            .await
            .is_ok()
    );
    assert!(
        relay
            .authenticate(Some(AdmissionCredential::Password("synthetic-second")))
            .await
            .is_ok()
    );
    let document = home.read_config().await.unwrap().unwrap();
    let persisted_hash = document["daemon"]["auth"]["password"]
        .as_str()
        .unwrap()
        .to_owned();
    let reopened = DaemonPasswordStore::new(Some(persisted_hash), false, Some(home.clone()));
    assert!(reopened.verify("synthetic-second").await.ok);
    assert!(!reopened.verify("synthetic-first").await.ok);
    let reloaded = SessionAdmission::load(
        &home,
        LocalCredential::from_token("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA").unwrap(),
    )
    .await
    .unwrap();
    let SessionAdmission::NodeCompatible(reloaded) = reloaded else {
        panic!("expected explicitly configured Node admission");
    };
    assert!(
        reloaded
            .authenticate(Some(AdmissionCredential::Password("synthetic-second")))
            .await
            .is_ok()
    );
    assert_eq!(document["future"], "preserved");
    // The admission loaded from an explicit home also persists through its shared
    // store; callers constructing a memory-only policy keep their old behavior.
    reloaded
        .password_store()
        .set_password(None, None, true)
        .await
        .unwrap();
    assert!(
        home.read_config().await.unwrap().unwrap()["daemon"]["auth"]
            .get("password")
            .is_none()
    );
    store.set_password(None, None, true).await.unwrap();
    assert!(local.authenticate(None).await.is_ok());
    assert!(relay.authenticate(None).await.is_ok());
    assert!(
        home.read_config().await.unwrap().unwrap()["daemon"]["auth"]
            .get("password")
            .is_none()
    );
    // State-only support must never advertise an RPC without session eviction.
    let dispatcher = SessionDispatcher::open(temporary.path()).await.unwrap();
    assert_ne!(
        dispatcher.initial_state()["payload"]["features"]["daemonPasswordManagement"],
        true
    );
}

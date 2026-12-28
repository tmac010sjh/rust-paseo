use super::*;

#[tokio::test]
async fn pi_get_state_must_match_the_durable_header_before_any_prompt() {
    use paseo_providers::startup::{StartupCategory, StartupStage};
    let f = Fixture::with_limit(1, "").await;
    let before = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    let mut target = (*before).clone();
    target.provider = "pi".into();
    let file = crate::pi_sessions::default_file(f.home.path(), &f.agent);
    crate::pi_sessions::prepare_file(file.clone(), true, false)
        .await
        .unwrap();
    let identity = uuid::Uuid::new_v4().to_string();
    let header = format!(
        "{}\n",
        json!({"type":"session","version":3,"cwd":target.cwd,"id":identity})
    );
    tokio::fs::write(&file, &header).await.unwrap();
    target.extra.insert(
        "providerResume".into(),
        json!({"provider":"pi","nativeHandle":file,
        "native_id":identity,"cwd":target.cwd}),
    );
    let path = f.home.path().join("pi-peer");
    let peer = tokio::fs::read_to_string(&path).await.unwrap();
    let changed = peer.replace("\"sessionId\": native", "\"sessionId\": str(uuid.uuid4())");
    assert_ne!(peer, changed);
    tokio::fs::write(&path, changed).await.unwrap();
    let error = f
        .runs
        .prepare_pi(&target, false)
        .await
        .err()
        .expect("accepted a different Pi session");
    assert_startup_error(
        &error,
        "pi",
        StartupCategory::Preparation,
        StartupStage::Preparation,
    );
    assert_eq!(f.logs("spawn").await.len(), 1);
    f.reaped().await;
    f.assert_source_unchanged(&before).await;
    assert_eq!(tokio::fs::read_to_string(file).await.unwrap(), header);
    assert_eq!(f.runs.inner.startup_processes.available_permits(), 1);
    assert_eq!(f.runs.inner.processes.available_permits(), 1);
    f.dispatcher.shutdown().await;
}

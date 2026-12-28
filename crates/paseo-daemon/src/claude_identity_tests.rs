//! A reserved Claude identity must agree across disk, launch spec and acknowledgement.
use super::*;
use crate::durable_timeline::claude_rewinds::{
    FRESH_SESSION, configure_claude_fresh, persist_resume,
};
use paseo_providers::{ProviderKind, SessionSpec};

#[tokio::test]
async fn inconsistent_launch_identity_never_consumes_the_reserved_session() {
    let f = Fixture::new();
    f.seed(true).await;
    let storage = Storage::open(f.home.path()).await.unwrap();
    let mut record = storage.agents.get(AGENT).unwrap().as_ref().clone();
    record.extra.insert(FRESH_SESSION.into(), json!(SOURCE));
    let mut spec = SessionSpec::new(ProviderKind::Claude, &f.config.claude, &record.cwd);
    spec.resume = Some(serde_json::from_value(record.extra["providerResume"].clone()).unwrap());
    spec.env.insert(
        "CLAUDE_CONFIG_DIR".into(),
        f.home
            .path()
            .join("provider-home/.claude")
            .to_string_lossy()
            .into_owned(),
    );
    for case in 0..13 {
        let mut r = record.clone();
        let mut s = spec.clone();
        match case {
            0 => r.provider = "codex".into(),
            1 => r.extra.get_mut("providerResume").unwrap()["provider"] = json!("codex"),
            2 => {
                r.extra.get_mut("providerResume").unwrap()["cwd"] =
                    json!(f.home.path().join("other"))
            }
            3 => {
                r.extra.insert(FRESH_SESSION.into(), json!(OTHER));
            }
            4 => {
                r.extra.get_mut("providerResume").unwrap()["native_id"] = json!("bad-id");
                r.extra.insert(FRESH_SESSION.into(), json!("bad-id"));
            }
            5 => s.provider = ProviderKind::Codex,
            6 => s.cwd.push("different"),
            7 => s.resume = None,
            8 => s.resume.as_mut().unwrap().native_id = OTHER.into(),
            9 => s.resume.as_mut().unwrap().cwd.push("different"),
            10 => s.resume.as_mut().unwrap().provider = ProviderKind::Codex,
            11 => {
                s.env.remove("CLAUDE_CONFIG_DIR");
            }
            _ => {
                r.extra.remove("providerResume");
            }
        }
        let old = s.resume.clone();
        let error = configure_claude_fresh(&r, &mut s).await.unwrap_err();
        assert_eq!(error.code, "INTERNAL_ERROR");
        assert_eq!(
            error.message.as_ref(),
            if case < 3 || case == 12 {
                "Invalid Claude rewind persistence"
            } else {
                "Invalid fresh provider state"
            }
        );
        assert_eq!(s.resume, old);
        assert!(s.fresh_session_id.is_none());
    }
    configure_claude_fresh(&record, &mut spec).await.unwrap();
    assert!(spec.resume.is_none());
    assert_eq!(spec.fresh_session_id.as_deref(), Some(SOURCE));
    assert!(!f.file().exists());
}

#[tokio::test]
async fn mismatched_resume_ack_preserves_the_reservation_across_reopen() {
    let f = Fixture::new();
    f.seed(true).await;
    let storage = Storage::open(f.home.path()).await.unwrap();
    storage
        .agents
        .update(AGENT, |record| {
            record.extra.insert(FRESH_SESSION.into(), json!(SOURCE));
            Ok(())
        })
        .await
        .unwrap();
    let before = storage.agents.get(AGENT).unwrap();
    let mut changed = before.extra["providerResume"].clone();
    changed["native_id"] = json!(OTHER);
    for (handle, code, message) in [
        (
            Value::Null,
            "INTERNAL_ERROR",
            "Invalid fresh provider persistence",
        ),
        (changed, "CONFLICT", "Fresh provider identity changed"),
    ] {
        let error = persist_resume(&storage, AGENT, handle).await.unwrap_err();
        assert_eq!((error.code, error.message.as_ref()), (code, message));
        assert_eq!(storage.agents.get(AGENT).unwrap(), before);
    }
    drop(storage);
    let reopened = Storage::open(f.home.path()).await.unwrap();
    assert_eq!(reopened.agents.get(AGENT).unwrap(), before);
    assert!(!f.file().exists());
}

use paseo_providers::{AgentProvider, PiProvider, ProviderLimits, SessionConfig};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    time::Duration,
};

struct Fixture {
    _dir: tempfile::TempDir,
    config: SessionConfig,
    provider: PiProvider,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let executable = dir.path().join("pi-peer");
        fs::write(&executable, include_bytes!("fixtures/fake_pi.py")).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let mut config = SessionConfig::new(dir.path(), dir.path().join("home"), "");
        fs::create_dir(&config.home).unwrap();
        config.session_file = Some(dir.path().join("session.jsonl"));
        config.env.insert("FAKE_PI_CASE".into(), "multi".into());
        let provider = PiProvider::new(
            executable,
            config.clone(),
            ProviderLimits {
                request_timeout: Duration::from_secs(3),
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            config,
            provider,
        }
    }
    fn write(&self, rows: &[Value]) -> Vec<u8> {
        let mut all =
            vec![json!({"type":"session","version":3,"id":"fake-session","cwd":self.config.cwd})];
        all.extend_from_slice(rows);
        let data = all
            .iter()
            .map(|v| format!("{v}\n"))
            .collect::<String>()
            .into_bytes();
        fs::write(self.config.session_file.as_ref().unwrap(), &data).unwrap();
        data
    }
}
fn user(id: &str, parent: Option<&str>) -> Value {
    json!({"type":"message","id":id,"parentId":parent,"message":{"role":"user","content":"same text"}})
}

#[tokio::test]
async fn full_branch_evidence_follows_native_links_and_never_writes_the_source() {
    let f = Fixture::new();
    let mut session = f.provider.open_session(f.config.clone()).await.unwrap();
    let mut rows = vec![
        user("u1", None),
        user("u2", Some("u1")),
        user("u3", Some("u2")),
        json!({"type":"compaction","id":"compact","parentId":"u3"}),
        user("abandoned", Some("compact")),
        json!({"type":"custom","customType":"paseo_rewind","id":"rewind","parentId":"u2"}),
    ];
    let original = f.write(&rows);
    let history = session.control().read_prompt_history().await.unwrap();
    assert_eq!(history.replay_prompt_ids, ["u1", "u2"]);
    assert!(history.prompts.is_empty());
    assert_eq!(
        fs::read(f.config.session_file.as_ref().unwrap()).unwrap(),
        original
    );
    rows.push(json!({"type":"session_info","name":"automatic title"}));
    rows.push(json!({"type":"model_change","id":"model"}));
    rows.push(user("new-root", Some("model")));
    f.write(&rows);
    assert_eq!(
        session
            .control()
            .read_prompt_history()
            .await
            .unwrap()
            .replay_prompt_ids,
        ["new-root"]
    );
    // All 4,000 identities must be returned, including prompts before compaction.
    let mut rows = vec![user("0", None)];
    for n in 1..4000 {
        rows.push(user(&n.to_string(), Some(&(n - 1).to_string())));
    }
    f.write(&rows);
    let ids = session
        .control()
        .read_prompt_history()
        .await
        .unwrap()
        .replay_prompt_ids;
    assert_eq!(ids.len(), 4000);
    assert_eq!(ids.first().unwrap(), "0");
    assert_eq!(ids.last().unwrap(), "3999");
    session.close().await.unwrap();
}

#[tokio::test]
async fn recovery_refuses_incomplete_ambiguous_foreign_and_over_budget_evidence() {
    let f = Fixture::new();
    let mut session = f.provider.open_session(f.config.clone()).await.unwrap();
    let file = f.config.session_file.as_ref().unwrap();
    for rows in [
        vec![user("u1", Some("missing"))],
        vec![user("u1", Some("u2")), user("u2", Some("u1"))],
        vec![user("u1", None), user("u1", None)],
        vec![user("", None)],
        vec![
            json!({"type":"message","id":"u1","parentId":null,"message":{"role":"user","content":42}}),
        ],
        vec![json!({"type":"message","id":"u1","message":{"role":"user","content":"text"}})],
        vec![user(&"x".repeat(1025), None)],
    ] {
        let bytes = f.write(&rows);
        assert!(
            session.control().read_prompt_history().await.is_err(),
            "{rows:?}"
        );
        assert_eq!(fs::read(file).unwrap(), bytes);
    }
    for fault in [
        "identity",
        "cwd",
        "legacy",
        "legacy-v2",
        "json",
        "empty",
        "row-budget",
        "line-budget",
        "file-budget",
    ] {
        f.write(&[user("u1", None)]);
        let mut bytes = fs::read_to_string(file).unwrap();
        match fault {
            "identity" => bytes = bytes.replace("fake-session", "foreign"),
            "cwd" => bytes = bytes.replace(&f.config.cwd.to_string_lossy().to_string(), "/foreign"),
            "legacy" => bytes = bytes.replace("\"version\":3", "\"version\":1"),
            "legacy-v2" => bytes = bytes.replace("\"version\":3", "\"version\":2"),
            "json" => bytes.push_str("{broken\n"),
            "empty" => bytes.clear(),
            "row-budget" => {
                for n in 0..8192 {
                    bytes.push_str(&format!("{}\n", user(&format!("extra-{n}"), None)));
                }
            }
            "line-budget" => bytes.push_str(&" ".repeat(1024 * 1024 + 1)),
            "file-budget" => bytes.push_str(&"\n".repeat(16 * 1024 * 1024 + 1)),
            _ => unreachable!(),
        }
        fs::write(file, &bytes).unwrap();
        assert!(
            session.control().read_prompt_history().await.is_err(),
            "{fault}"
        );
        assert_eq!(fs::read(file).unwrap(), bytes.as_bytes());
    }
    fs::remove_file(file).unwrap();
    assert!(session.control().read_prompt_history().await.is_err());
    let target = f.config.cwd.join("target.jsonl");
    fs::write(&target, "private diagnostic").unwrap();
    symlink(&target, file).unwrap();
    assert!(session.control().read_prompt_history().await.is_err());
    fs::remove_file(file).unwrap();
    let c = std::ffi::CString::new(file.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
    assert!(session.control().read_prompt_history().await.is_err());
    session.close().await.unwrap();
}

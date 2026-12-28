//! Exercise home expansion without modifying the parent test process.
use super::*;
use crate::{session_context::SessionContext, transport::SessionOutput};

#[test]
fn project_lookup_and_browse_expand_only_the_isolated_home() {
    const NAME: &str =
        "isolated_home_tests::project_lookup_and_browse_expand_only_the_isolated_home";
    if std::env::var_os("PASEO_TEST_HOME_EXPANSION").is_none() {
        let home = tempfile::tempdir().unwrap();
        std::fs::create_dir(home.path().join("nested")).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg(NAME)
            .arg("--test-threads=1")
            .env("PASEO_TEST_HOME_EXPANSION", "1")
            .env("HOME", home.path())
            .env("PASEO_HOME", home.path().join(".state"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .current_dir(home.path())
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"));
        return;
    }
    let root = std::env::current_dir().unwrap();
    assert_eq!(std::env::home_dir().unwrap(), root);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let d = SessionDispatcher::open(root.join(".state")).await.unwrap();
            let (out, _rx) = SessionOutput::channel(1);
            let ctx = SessionContext::new(out, false);
            ctx.project_folders.set(true).unwrap();
            let found = project_folders::route(
                &d,
                Some(&ctx),
                &json!({"type":"directory_suggestions_request",
            "requestId":"home","query":"~","cwd":root}),
            )
            .await
            .unwrap();
            assert_eq!(found["payload"]["error"], Value::Null);
            assert_eq!(found["payload"]["directories"], json!(["nested"]));
            for (alias, path) in [("~", root.clone()), ("~/nested", root.join("nested"))] {
                let first = d.directory.open_project(alias).await.unwrap();
                let again = d
                    .directory
                    .open_project(path.to_str().unwrap())
                    .await
                    .unwrap();
                assert_eq!(first["id"], again["id"]);
                assert!(first["id"].is_string());
                assert_eq!(first["workspaceDirectory"], json!(path));
            }
            assert_eq!(d.storage().workspaces.list_active().len(), 2);
            ctx.shutdown();
            d.shutdown().await;
        });
}

#![cfg(target_os = "linux")]
//! The default inheritance path is exercised only inside a sanitized harness.
use paseo_pty::{Session, SessionOptions};
use std::{fs, path::Path, process::Command, time::Duration};

#[tokio::test]
async fn environment_override_and_path_search_use_only_the_isolated_parent() {
    const FIXTURE: &str = "PTY_ISOLATED_PARENT";
    if std::env::var_os(FIXTURE).is_none() {
        let temp = tempfile::tempdir().unwrap();
        let out = Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env(FIXTURE, "parent")
            .env("PATH", "/bin")
            .env("TERM", "inherited")
            .env("HOME", temp.path())
            .current_dir(temp.path())
            .args([
                "--exact",
                "environment_override_and_path_search_use_only_the_isolated_parent",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "isolated environment test failed: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert!(String::from_utf8(out.stdout).unwrap().contains("1 passed"));
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);
        return;
    }
    let cwd = std::env::current_dir().unwrap();
    assert_eq!(std::env::var_os("HOME").unwrap(), cwd.as_os_str());
    let fds = || fs::read_dir("/proc/self/fd").unwrap().count();
    let before = fds();
    for inherit in [true, false] {
        let mut options = SessionOptions::new(&cwd);
        options.inherit_env = inherit;
        options.env.insert("TERM".into(), "override".into());
        options.command = "sh".into();
        options.args = vec![
            "-c".into(),
            r#"printf '%s|%s|%s' "$PTY_ISOLATED_PARENT" "$TERM" "$HOME""#.into(),
        ];
        let session = Session::spawn(options).await.unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), session.wait())
            .await
            .unwrap();
        assert!(result.success(), "{result:?}");
        let expected = if inherit {
            format!("parent|override|{}", cwd.display())
        } else {
            "|override|".to_string()
        };
        assert_eq!(session.replay().data, expected.as_bytes());
        assert!(
            !Path::new(&format!("/proc/{}", session.pid()))
                .try_exists()
                .unwrap()
        );
        assert_eq!(fds(), before);
    }
}

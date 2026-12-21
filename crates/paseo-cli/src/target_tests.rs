use super::*;
use std::path::Path;

fn env<'a>() -> TargetEnvironment<'a> {
    TargetEnvironment {
        user_home: Path::new("/home/user"),
        cwd: Path::new("/work/repo"),
        paseo_home: None,
        paseo_host: None,
    }
}

#[test]
fn debug_redacts_endpoint_credentials() {
    let endpoint = DaemonTarget::Endpoint {
        address: "ws://user:secret@example.invalid/ws".into(),
    };
    assert_eq!(format!("{endpoint:?}"), "Endpoint { address: [redacted] }");
    assert_eq!(
        format!(
            "{:?}",
            DaemonTarget::Local {
                home: "/tmp/home".into()
            }
        ),
        "Local { home: \"/tmp/home\" }"
    );
}

#[test]
fn resolution_precedence_and_home_normalization_are_deterministic() {
    assert_eq!(
        absolute_home(Path::new("~"), &env()),
        Path::new("/home/user")
    );
    assert_eq!(
        absolute_home(Path::new("~/a/../b"), &env()),
        Path::new("/home/user/b")
    );
    assert_eq!(
        absolute_home(Path::new("../other/./home"), &env()),
        Path::new("/work/other/home")
    );
    assert_eq!(absolute_home(Path::new("/a/../b"), &env()), Path::new("/b"));

    assert_eq!(
        resolve(&GlobalArgs::default(), &env(), false).unwrap(),
        DaemonTarget::Local {
            home: "/home/user/.paseo".into()
        }
    );
    let mut with_home = env();
    with_home.paseo_home = Some("~/custom");
    assert_eq!(
        resolve(&GlobalArgs::default(), &with_home, false).unwrap(),
        DaemonTarget::Local {
            home: "/home/user/custom".into()
        }
    );
    // PASEO_HOME is passed as a path by the environment and supports the same ~ expansion.
    let mut with_host = env();
    with_host.paseo_host = Some("tcp://127.0.0.1:9000");
    assert_eq!(
        resolve(&GlobalArgs::default(), &with_host, false).unwrap(),
        DaemonTarget::Endpoint {
            address: "tcp://127.0.0.1:9000".into()
        }
    );
    assert_eq!(
        resolve(&GlobalArgs::default(), &with_host, true).unwrap(),
        DaemonTarget::Local {
            home: "/home/user/.paseo".into()
        }
    );

    let args = GlobalArgs {
        home: vec!["~/explicit/../home".into()],
        host: vec![],
        ..Default::default()
    };
    assert_eq!(
        resolve(&args, &env(), false).unwrap(),
        DaemonTarget::Local {
            home: "/home/user/home".into()
        }
    );
    let args = GlobalArgs {
        home: vec![],
        host: vec!["unix:///tmp/paseo.sock".into()],
        ..Default::default()
    };
    assert_eq!(
        resolve(&args, &env(), false).unwrap(),
        DaemonTarget::Endpoint {
            address: "unix:///tmp/paseo.sock".into()
        }
    );
}

#[test]
fn resolution_rejects_ambiguous_invalid_and_local_remote_combinations() {
    let e = env();
    for args in [
        GlobalArgs {
            home: vec!["/a".into(), "/b".into()],
            ..Default::default()
        },
        GlobalArgs {
            host: vec!["a".into(), "b".into()],
            ..Default::default()
        },
        GlobalArgs {
            home: vec!["/a".into()],
            host: vec!["b".into()],
            ..Default::default()
        },
        GlobalArgs {
            home: vec!["".into()],
            ..Default::default()
        },
        GlobalArgs {
            host: vec!["  ".into()],
            ..Default::default()
        },
    ] {
        assert!(
            matches!(resolve(&args, &e, false), Err(CliError { code, .. }) if code == "TARGET_AMBIGUOUS" || code == "TARGET_INVALID")
        );
    }
    let remote = GlobalArgs {
        host: vec!["ws://remote".into()],
        ..Default::default()
    };
    assert_eq!(
        resolve(&remote, &e, true).unwrap_err().code,
        "LOCAL_OPERATION"
    );
    let mut both = env();
    both.paseo_home = Some("/tmp/home");
    both.paseo_host = Some("remote");
    assert_eq!(
        resolve(&GlobalArgs::default(), &both, false)
            .unwrap_err()
            .code,
        "TARGET_AMBIGUOUS"
    );
    assert_eq!(unique(&[1, 1], "x").unwrap(), Some(&1));
    assert_eq!(unique::<i32>(&[], "x").unwrap(), None);
    assert_eq!(unique(&[1, 2], "x").unwrap_err().code, "TARGET_AMBIGUOUS");
    assert_eq!(ambiguous("reason").message, "reason");
}

#[test]
fn relative_cwd_curdir_components_are_normalized() {
    let environment = TargetEnvironment {
        user_home: Path::new("/home/user"),
        cwd: Path::new("."),
        paseo_home: None,
        paseo_host: None,
    };
    let args = GlobalArgs {
        home: vec!["project".into()],
        ..Default::default()
    };
    assert_eq!(
        resolve(&args, &environment, false).unwrap(),
        DaemonTarget::Local {
            home: "project".into()
        }
    );
}

//! Real Git histories and the production file-diff request over loopback WS.
use futures_util::{SinkExt, StreamExt};
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use std::{fs, path::Path, process::Stdio, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

fn git(root: &Path, args: &[&str]) -> Vec<u8> {
    let out = std::process::Command::new("/usr/bin/git")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .current_dir(root)
        .args([
            "--no-optional-locks",
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=test@example.invalid",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

fn repo() -> TempDir {
    let repo = tempfile::tempdir().unwrap();
    git(repo.path(), &["init", "-q", "-b", "main"]);
    git(repo.path(), &["config", "diff.renames", "false"]);
    repo
}

fn write(root: &Path, name: &str, text: &str) {
    let path = root.join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn commit(root: &Path) -> String {
    git(root, &["add", "-A", "--", "."]);
    git(root, &["commit", "-qm", "fixture"]);
    String::from_utf8(git(root, &["rev-parse", "HEAD"]))
        .unwrap()
        .trim()
        .into()
}

fn snapshot(root: &Path) -> [Vec<u8>; 4] {
    [
        git(root, &["rev-parse", "HEAD"]),
        fs::read(root.join(".git/index")).unwrap(),
        git(root, &["status", "--porcelain=v2", "-z"]),
        git(root, &["diff", "--binary", "HEAD"]),
    ]
}

struct Client {
    socket: WebSocketStream<TcpStream>,
    daemon: Child,
    _home: TempDir,
}

impl Client {
    async fn start() -> Self {
        let home = tempfile::tempdir().unwrap();
        let mut daemon = Command::new(env!("CARGO_BIN_EXE_paseo-daemon"))
            .env_clear()
            .env("HOME", home.path())
            .env("PATH", "/usr/bin:/bin")
            .arg("--home")
            .arg(home.path())
            .args(["--listen", "127.0.0.1:0", "--worker-threads", "2"])
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut output = BufReader::new(daemon.stdout.take().unwrap()).lines();
        let ready = timeout(Duration::from_secs(15), output.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ready: Value = serde_json::from_str(&ready).unwrap();
        assert_eq!(ready["event"], "listening");
        let address = ready["address"].as_str().unwrap();
        let stream = TcpStream::connect(address).await.unwrap();
        let (mut socket, _) = client_async(format!("ws://{address}"), stream)
            .await
            .unwrap();
        let token = fs::read_to_string(home.path().join("local-credential")).unwrap();
        let hello = json!({"type":"hello", "clientId":"commit-rename", "clientType":"cli",
            "protocolVersion":1, "auth":{"kind":"localCredential", "token":token.trim()}});
        socket.send(Message::text(hello.to_string())).await.unwrap();
        timeout(Duration::from_secs(5), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        Self {
            socket,
            daemon,
            _home: home,
        }
    }

    async fn request(&mut self, cwd: &Path, sha: &str, path: &str) -> Value {
        let id = uuid::Uuid::new_v4().to_string();
        let frame = json!({"type":"session", "message":{"type":"checkout.commits.file_diff.request",
            "requestId":id, "cwd":cwd, "sha":sha, "path":path}});
        self.socket
            .send(Message::text(frame.to_string()))
            .await
            .unwrap();
        timeout(Duration::from_secs(15), async {
            loop {
                let msg = self.socket.next().await.unwrap().unwrap();
                let Message::Text(text) = msg else { continue };
                let frame: Value = serde_json::from_str(&text).unwrap();
                let message = &frame["message"];
                let payload = &message["payload"];
                if payload["requestId"] != id {
                    continue;
                }
                serde_json::from_value::<DaemonSessionMessage>(message.clone()).unwrap();
                assert_eq!(message["type"], "checkout.commits.file_diff.response");
                assert_eq!(payload["cwd"], json!(cwd));
                assert_eq!(payload["sha"], sha);
                assert_eq!(payload["path"], path);
                return payload.clone();
            }
        })
        .await
        .unwrap()
    }

    async fn file(&mut self, cwd: &Path, sha: &str, path: &str) -> Value {
        let response = self.request(cwd, sha, path).await;
        assert!(response["error"].is_null(), "{response}");
        let file = &response["file"];
        if !file.is_null() {
            assert_eq!(file["path"], path);
        }
        file.clone()
    }

    async fn stop(mut self) {
        self.socket.close(None).await.unwrap();
        self.daemon.kill().await.unwrap();
    }
}

fn check_file(file: &Value, new: bool, deleted: bool, added: u64, removed: u64) {
    assert_eq!(file["isNew"], new, "{file}");
    assert_eq!(file["isDeleted"], deleted, "{file}");
    assert_eq!(file["additions"].as_f64(), Some(added as f64));
    assert_eq!(file["deletions"].as_f64(), Some(removed as f64));
}

#[tokio::test]
async fn pure_renames_match_literal_destination_and_old_path_on_dirty_tree() {
    let repo = repo();
    let root = repo.path();
    let old = "before\n[1].txt";
    let new = ":(glob)*\t雪.txt";
    write(root, old, "first\n");
    write(root, "a", "second\n");
    commit(root);
    fs::rename(root.join(old), root.join(new)).unwrap();
    fs::rename(root.join("a"), root.join("z moved name")).unwrap();
    // The literal source path also selects this child, before the requested patch.
    write(root, "a/child", "not the target\n");
    let sha = commit(root);
    write(root, new, "staged\n");
    git(root, &["add", "-A"]);
    write(root, new, "dirty\n");
    write(root, old, "untracked\n");
    let before = snapshot(root);
    let mut client = Client::start().await;
    for destination in [new, "z moved name"] {
        let file = client.file(&root.join("a"), &sha, destination).await;
        check_file(&file, false, false, 0, 0);
        assert_eq!(file["hunks"], json!([]));
    }
    let source = client.file(root, &sha, old).await;
    check_file(&source, false, true, 0, 1);
    assert_eq!(source["hunks"][0]["lines"][1]["content"], "first");
    assert!(client.file(root, &sha, ":(glob)*").await.is_null());
    client.stop().await;
    assert_eq!(before, snapshot(root));
    assert_eq!(fs::read_to_string(root.join(old)).unwrap(), "untracked\n");
}

#[tokio::test]
async fn same_basename_edits_use_the_correct_source_and_only_count_changed_lines() {
    let repo = repo();
    let root = repo.path();
    for label in ["left", "right"] {
        write(
            root,
            &format!("{label}/same.txt"),
            &format!("{label} first line\nold {label}\n{label} last line\n"),
        );
    }
    commit(root);
    for label in ["left", "right"] {
        fs::remove_file(root.join(label).join("same.txt")).unwrap();
        write(
            root,
            &format!("moved/{label}/same.txt"),
            &format!("{label} first line\nnew {label}\n{label} last line\n"),
        );
    }
    let sha = commit(root);
    write(root, "moved/left/same.txt", "later commit\n");
    commit(root);
    let mut client = Client::start().await;
    for label in ["right", "left"] {
        let file = client
            .file(root, &sha, &format!("moved/{label}/same.txt"))
            .await;
        check_file(&file, false, false, 1, 1);
        let lines = &file["hunks"][0]["lines"];
        assert_eq!(lines[2]["content"], format!("old {label}"));
        assert_eq!(lines[3]["content"], format!("new {label}"));
        let old = client.file(root, &sha, &format!("{label}/same.txt")).await;
        check_file(&old, false, true, 0, 3);
    }
    assert!(client.file(root, &sha, "moved").await.is_null());
    client.stop().await;
}

#[tokio::test]
async fn below_threshold_and_copy_stay_additions_binary_and_missing_are_null() {
    let repo = repo();
    let root = repo.path();
    write(root, "old", "old body\n");
    write(root, "retained", "copy source\n");
    let seed = commit(root);
    fs::remove_file(root.join("old")).unwrap();
    write(root, "new", "completely different\n");
    write(root, "copy", "copy source\n");
    write(root, "binary", "\0payload");
    let sha = commit(root);
    let mut client = Client::start().await;
    check_file(&client.file(root, &seed, "old").await, true, false, 1, 0);
    for name in ["new", "copy"] {
        check_file(&client.file(root, &sha, name).await, true, false, 1, 0);
    }
    check_file(&client.file(root, &sha, "old").await, false, true, 0, 1);
    for name in ["binary", "missing", "retained"] {
        assert!(client.file(root, &sha, name).await.is_null(), "{name}");
    }
    client.stop().await;
}

#[tokio::test]
async fn moving_ref_immediately_rechecks_the_rename_destination() {
    let repo = repo();
    let root = repo.path();
    write(root, "original", "content\n");
    commit(root);
    git(root, &["branch", "preview"]);
    fs::rename(root.join("original"), root.join("destination")).unwrap();
    commit(root);
    let mut client = Client::start().await;
    assert!(client.file(root, "preview", "destination").await.is_null());
    git(root, &["branch", "-f", "preview", "HEAD"]);
    let renamed = client.file(root, "preview", "destination").await;
    check_file(&renamed, false, false, 0, 0);
    client.stop().await;
}

#[tokio::test]
async fn merge_uses_first_parent_for_both_rename_detection_and_patch() {
    let repo = repo();
    let root = repo.path();
    write(root, "before", "preserved start\nfirst\npreserved end\n");
    commit(root);
    git(root, &["switch", "-qc", "topic"]);
    fs::remove_file(root.join("before")).unwrap();
    write(root, "after", "preserved start\ntopic\npreserved end\n");
    commit(root);
    git(root, &["switch", "-q", "main"]);
    write(root, "main-only", "main\n");
    commit(root);
    git(root, &["merge", "-q", "--no-ff", "-m", "merge", "topic"]);
    let mut client = Client::start().await;
    let file = client.file(root, "HEAD", "after").await;
    check_file(&file, false, false, 1, 1);
    assert_eq!(file["hunks"][0]["lines"][2]["content"], "first");
    check_file(
        &client.file(root, "HEAD", "before").await,
        false,
        true,
        0,
        3,
    );
    assert!(client.file(root, "HEAD", "main-only").await.is_null());
    client.stop().await;
}

#[tokio::test]
async fn oversized_scan_and_patch_fail_without_partial_or_fabricated_files() {
    let repo = repo();
    let root = repo.path();
    let prefix = format!("{}/", "d".repeat(200)).repeat(11);
    for i in 0..250 {
        write(root, &format!("old/{prefix}{i}"), &format!("line {i}\n"));
    }
    write(root, "large", &"x".repeat(60_000));
    let seed = commit(root);
    fs::rename(root.join("old"), root.join("new")).unwrap();
    write(root, "tiny", "small\n");
    let sha = commit(root);
    let scan = git(
        root,
        &[
            "show",
            "--format=",
            "--name-status",
            "-z",
            "-M",
            "--diff-filter=R",
            &sha,
        ],
    );
    assert!(scan.len() > 1024 * 1024);
    let mut client = Client::start().await;
    for (rev, path) in [(&seed, "large"), (&sha, "tiny")] {
        let payload = client.request(root, rev, path).await;
        assert!(payload["file"].is_null());
        assert_eq!(payload["error"]["message"], "Diff too large to display");
    }
    client.stop().await;
}

//! Authenticated session RPCs against disposable, offline Git worktrees.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{fs, path::Path, process::Command, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

struct Client(WebSocketStream<TcpStream>);

impl Client {
    async fn start(home: &Path) -> (SessionServer, Self) {
        let dispatch = SessionDispatcher::open(home).await.unwrap();
        let token = dispatch
            .storage()
            .home
            .rotate_local_credential()
            .await
            .unwrap();
        let server = SessionServer::bind(
            SessionServerConfig::default(),
            dispatch,
            LocalCredential::load(home).await.unwrap(),
        )
        .await
        .unwrap();
        let addr = server.local_addr();
        assert!(addr.ip().is_loopback() && !matches!(addr.port(), 0 | 6767));
        let stream = TcpStream::connect(addr).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (socket, _) = client_async(format!("ws://{addr}"), stream).await.unwrap();
        let mut client = Self(socket);
        let status = client.exchange(json!({"type":"hello","clientId":"stash-test",
            "clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":token}})).await;
        assert_eq!(status["type"], "status");
        (server, client)
    }

    async fn exchange(&mut self, frame: Value) -> Value {
        self.0.send(Message::text(frame.to_string())).await.unwrap();
        let frame = timeout(Duration::from_secs(10), self.0.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let mut envelope: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(envelope["type"], "session");
        envelope["message"].take()
    }

    async fn call(&mut self, request: Value) -> Value {
        let mut response = self
            .exchange(json!({"type":"session","message":request}))
            .await;
        let expected = request["type"]
            .as_str()
            .unwrap()
            .replace("request", "response");
        assert_eq!(response["type"], expected);
        let payload = response["payload"].take();
        assert_eq!(payload["requestId"], request["requestId"]);
        assert_eq!(payload["cwd"], request["cwd"]);
        assert!(payload.get("error").is_some());
        payload
    }

    async fn save(&mut self, cwd: &Path, id: &str, label: Option<&str>) {
        let mut request = json!({"type":"stash_save_request","cwd":cwd,"requestId":id});
        if let Some(label) = label {
            request["branch"] = label.into();
        }
        let payload = self.call(request).await;
        assert_eq!(
            payload,
            json!({"cwd":cwd,"requestId":id,"success":true,"error":null})
        );
    }

    async fn list(&mut self, cwd: &Path, id: &str, only: Option<bool>) -> Value {
        let mut request = json!({"type":"stash_list_request","cwd":cwd,"requestId":id});
        if let Some(only) = only {
            request["paseoOnly"] = only.into();
        }
        let mut payload = self.call(request).await;
        assert_eq!(payload["error"], Value::Null);
        payload["entries"].take()
    }

    async fn check_dirty(&mut self, cwd: &Path, dirty: bool) {
        let status = self
            .call(json!({"type":"checkout_status_request","cwd":cwd,
            "requestId":format!("status-{dirty}")}))
            .await;
        assert_eq!(status["error"], Value::Null);
        assert_eq!(status["isDirty"], dirty);
        let diff = self
            .call(json!({"type":"checkout.diff.get.request","cwd":cwd,
            "compare":{"mode":"uncommitted"},"requestId":format!("diff-{dirty}")}))
            .await;
        assert_eq!(diff["error"], Value::Null);
        assert_eq!(!diff["files"].as_array().unwrap().is_empty(), dirty);
    }
}

fn git(cwd: &Path, args: &[&str]) -> String {
    let output = Command::new("/usr/bin/git")
        .current_dir(cwd)
        .env_clear()
        .env("HOME", cwd.parent().unwrap())
        .env("PATH", "/usr/bin:/bin")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_ALLOW_PROTOCOL", "file")
        .arg("--no-optional-locks")
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {}: {}",
        args[0],
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .trim_end()
        .to_owned()
}

fn init(cwd: &Path) {
    fs::create_dir(cwd).unwrap();
    git(cwd, &["init", "-q", "-b", "main"]);
    git(cwd, &["config", "user.name", "Fixture"]);
    git(cwd, &["config", "user.email", "stash@example.invalid"]);
    fs::write(cwd.join("tracked"), "base").unwrap();
    git(cwd, &["add", "tracked"]);
    git(cwd, &["commit", "-qm", "base"]);
}

fn dirty(cwd: &Path, name: &str) {
    fs::write(cwd.join("tracked"), format!("{name}-index")).unwrap();
    git(cwd, &["add", "tracked"]);
    fs::write(cwd.join("tracked"), format!("{name}-work")).unwrap();
    fs::write(cwd.join("new"), format!("{name}-new")).unwrap();
}

fn check_tree(cwd: &Path, head: &str, name: Option<&str>) {
    assert_eq!(git(cwd, &["rev-parse", "HEAD"]), head);
    let status = git(cwd, &["status", "--porcelain"]);
    let index = git(cwd, &["show", ":tracked"]);
    let work = fs::read_to_string(cwd.join("tracked")).unwrap();
    if let Some(name) = name {
        assert_eq!(status, "MM tracked\n?? new");
        assert_eq!(index, format!("{name}-index"));
        assert_eq!(work, format!("{name}-work"));
        assert_eq!(
            fs::read_to_string(cwd.join("new")).unwrap(),
            format!("{name}-new")
        );
    } else {
        assert!(status.is_empty());
        assert_eq!(index, "base");
        assert_eq!(work, "base");
        assert!(!cwd.join("new").exists());
    }
}

fn check_stash(cwd: &Path, selector: &str, name: &str) {
    for (object, content) in [
        (":tracked", "work"),
        ("^2:tracked", "index"),
        ("^3:new", "new"),
    ] {
        assert_eq!(
            git(cwd, &["show", &format!("{selector}{object}")]),
            format!("{name}-{content}")
        );
    }
}

fn stack(cwd: &Path) -> String {
    git(cwd, &["stash", "list", "--format=%gd %H %s"])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staggered_saves_keep_native_objects_and_indices_across_linked_trees() {
    let tmp = tempfile::tempdir().unwrap();
    let main = tmp.path().join("main");
    let side = tmp.path().join("topic");
    init(&main);
    git(
        &main,
        &["worktree", "add", "-qb", "topic", side.to_str().unwrap()],
    );
    let head = git(&main, &["rev-parse", "HEAD"]);
    dirty(&main, "main");
    dirty(&side, "side");
    let (server, mut client) = Client::start(&tmp.path().join("home")).await;
    assert_eq!(client.list(&side, "empty", None).await, json!([]));
    client.check_dirty(&main, true).await;
    client
        .save(&main, "save-主树", Some("  Release/一  "))
        .await;
    client.check_dirty(&main, false).await;
    check_tree(&main, &head, None);
    check_tree(&side, &head, Some("side"));
    check_stash(&side, "stash@{0}", "main");
    let first = git(&side, &["rev-parse", "refs/stash"]);
    let label = "On main: paseo-auto-stash: Release/一";
    let mut older = json!({"index":0,"message":label,"branch":"Release/一","isPaseo":true});
    assert_eq!(client.list(&side, "first", None).await, json!([older]));

    fs::write(main.join("tracked"), "manual").unwrap();
    git(&main, &["stash", "push", "-m", "ordinary"]);
    let middle = git(&main, &["rev-parse", "refs/stash"]);
    older["index"] = 1.into();
    assert_eq!(client.list(&side, "shifted", None).await, json!([older]));
    let subdir = side.join("sub");
    fs::create_dir(&subdir).unwrap();
    client.save(&subdir, "save-side", None).await;
    let last = git(&main, &["rev-parse", "refs/stash"]);
    let top = "On topic: paseo-auto-stash: unnamed";
    let expected = format!(
        "stash@{{0}} {last} {top}\nstash@{{1}} {middle} On main: ordinary\nstash@{{2}} {first} {label}"
    );
    assert_eq!(stack(&side), expected);
    client.save(&side, "clean", Some("not-added")).await;
    older["index"] = 2.into();
    let newer = json!({"index":0,"message":top,"branch":"unnamed","isPaseo":true});
    let ordinary = json!({"index":1,"message":"On main: ordinary","branch":null,"isPaseo":false});
    for (name, cwd) in [("main", &main), ("topic", &side)] {
        for only in [None, Some(true)] {
            assert_eq!(
                client.list(cwd, &format!("{name}-{only:?}"), only).await,
                json!([newer, older])
            );
        }
        assert_eq!(
            client.list(cwd, &format!("all-{name}"), Some(false)).await,
            json!([newer, ordinary, older])
        );
        assert_eq!(stack(cwd), expected);
        assert_eq!(git(cwd, &["branch", "--show-current"]), name);
        check_tree(cwd, &head, None);
    }
    check_stash(&main, "stash@{0}", "side");
    assert_eq!(git(&side, &["show", "stash@{1}:tracked"]), "manual");
    check_stash(&side, "stash@{2}", "main");
    drop(client);
    server.shutdown().await.unwrap();
}

fn check_error(payload: &Value) {
    assert_eq!(payload["error"]["code"], "UNKNOWN");
    let message = payload["error"]["message"].as_str().unwrap();
    assert!(!message.is_empty());
    assert!(!message.contains(payload["cwd"].as_str().unwrap()));
    assert!(!message.contains("fatal:"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn untracked_only_and_failed_save_are_isolated_by_repository() {
    let tmp = tempfile::tempdir().unwrap();
    let left = tmp.path().join("left");
    let right = tmp.path().join("right");
    init(&left);
    init(&right);
    let head = git(&left, &["rev-parse", "HEAD"]);
    dirty(&left, "left");
    fs::write(right.join("new"), "right-only").unwrap();
    fs::write(right.join(".git/info/exclude"), "ignored\n").unwrap();
    fs::write(right.join("ignored"), "keep").unwrap();
    let (server, mut client) = Client::start(&tmp.path().join("home")).await;
    client.save(&right, "only-new", Some(" \t ")).await;
    assert!(git(&right, &["status", "--porcelain"]).is_empty());
    assert!(!right.join("new").exists());
    assert_eq!(fs::read(right.join("ignored")).unwrap(), b"keep");
    assert_eq!(git(&right, &["show", "stash@{0}^3:new"]), "right-only");
    let right_stack = stack(&right);
    let right_list = json!([{"index":0,"message":"On main: paseo-auto-stash: unnamed",
        "branch":"unnamed","isPaseo":true}]);
    assert_eq!(client.list(&right, "right-1", None).await, right_list);
    assert_eq!(client.list(&left, "left-1", Some(false)).await, json!([]));
    check_tree(&left, &head, Some("left"));

    let lock = left.join(".git/refs/stash.lock");
    fs::write(&lock, "held").unwrap();
    let failure = client
        .call(json!({"type":"stash_save_request", "cwd":left,
        "branch":"busy", "requestId":"ref-busy"}))
        .await;
    assert_eq!(failure["success"], false);
    check_error(&failure);
    assert_eq!(fs::read(&lock).unwrap(), b"held");
    assert!(stack(&left).is_empty());
    check_tree(&left, &head, Some("left"));
    fs::remove_file(lock).unwrap();
    client.save(&left, "retry", Some("left")).await;
    check_tree(&left, &head, None);
    check_stash(&left, "stash@{0}", "left");
    assert_eq!(
        client.list(&left, "left-2", None).await,
        json!([{
        "index":0,"message":"On main: paseo-auto-stash: left","branch":"left","isPaseo":true}])
    );
    assert_eq!(
        client.list(&right, "right-2", Some(false)).await,
        right_list
    );
    assert_eq!(stack(&right), right_stack);
    drop(client);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_repository_and_oversized_list_return_correlated_errors() {
    // Never run a mutating non-repository test under a checkout (e.g. TMPDIR).
    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    let cwd = tmp.path();
    assert!(cwd.ancestors().all(|dir| !dir.join(".git").exists()));
    let (server, mut client) = Client::start(&cwd.join("home")).await;
    let save = client
        .call(json!({"type":"stash_save_request","cwd":cwd,"requestId":"outside-save"}))
        .await;
    assert_eq!(save["success"], false);
    check_error(&save);
    let list = client
        .call(json!({"type":"stash_list_request","cwd":cwd,"requestId":"outside-list"}))
        .await;
    assert_eq!(list["entries"], json!([]));
    check_error(&list);

    // Six subjects fit in the Git output limit but exceed the session's 2 MiB
    // control reserve once escaped and duplicated as branch labels.
    let repo = cwd.join("large");
    init(&repo);
    let subject = format!("paseo-auto-stash: {}", "\"".repeat(96 * 1024));
    for n in 0..6 {
        fs::write(repo.join("tracked"), n.to_string()).unwrap();
        git(&repo, &["stash", "push", "-qm", &subject]);
    }
    let before = stack(&repo);
    assert_eq!(before.lines().count(), 6);
    let large = client
        .call(json!({"type":"stash_list_request","cwd":repo,"requestId":"too-large"}))
        .await;
    check_error(&large);
    assert_eq!(large["entries"], json!([]));
    assert!(stack(&repo) == before);
    let empty = cwd.join("empty");
    init(&empty);
    assert_eq!(client.list(&empty, "after-error", None).await, json!([]));
    drop(client);
    server.shutdown().await.unwrap();
}

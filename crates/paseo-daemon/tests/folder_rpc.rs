//! v0.21 DaemonClient.listDirectory over a real loopback session.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::{LocalCredential, SessionAdmission},
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::file;
use serde_json::{Value, json};
use std::{fs, path::Path, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

#[path = "folder_rpc/project_folders.rs"]
mod project_folders;

struct Client {
    server: SessionServer,
    socket: WebSocketStream<TcpStream>,
}

impl Client {
    async fn start(home: &Path, authenticated: bool) -> Self {
        let dispatcher = SessionDispatcher::open(home).await.unwrap();
        let token = dispatcher
            .storage()
            .home
            .rotate_local_credential()
            .await
            .unwrap();
        let credential = LocalCredential::load(home).await.unwrap();
        let mut hello = json!({"type":"hello", "protocolVersion":1, "clientId":"folder-test",
            "clientType":"cli", "capabilities":{"owned_subscriptions":true}});
        let admission = if authenticated {
            hello["auth"] = json!({"kind":"localCredential", "token":token});
            SessionAdmission::LocalCredential(credential)
        } else {
            // Exercise a real, admitted but unprotected Node-compatible session.
            let config = json!({"daemon":{"auth":{"mode":"nodeCompatible"}}});
            SessionAdmission::from_config(Some(&config), credential).unwrap()
        };
        let mut config = SessionServerConfig::default();
        config.transport.listen = "127.0.0.1:0".parse().unwrap();
        let server = SessionServer::bind_with_admission(config, dispatcher, admission.into(), None)
            .await
            .unwrap();
        let addr = server.local_addr();
        assert!(addr.ip().is_loopback());
        assert_ne!(addr.port(), 6767);
        let stream = TcpStream::connect(addr).await.unwrap();
        let (socket, _) = client_async(format!("ws://{addr}/"), stream).await.unwrap();
        let mut client = Self { server, socket };
        client
            .socket
            .send(Message::text(hello.to_string()))
            .await
            .unwrap();
        let info = client.next().await;
        assert_eq!(info["payload"]["status"], "server_info");
        assert_eq!(
            info["payload"]["features"]["projectCreateDirectory"] == true,
            authenticated
        );
        assert_eq!(info["payload"]["localCredentialAuth"], authenticated);
        client
    }

    async fn stop(mut self) {
        self.socket.close(None).await.unwrap();
        self.server.shutdown().await.unwrap();
    }

    async fn send(&mut self, request: &Value) {
        let frame = json!({"type":"session", "message":request});
        self.socket
            .send(Message::text(frame.to_string()))
            .await
            .unwrap();
    }

    async fn next(&mut self) -> Value {
        let frame = timeout(Duration::from_secs(8), self.socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Message::Text(text) = frame else {
            panic!("expected JSON, not a file transfer")
        };
        let mut envelope: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(envelope["type"], "session");
        let message = envelope["message"].take();
        if matches!(
            message["type"].as_str(),
            Some("file_explorer_response" | "rpc_error")
        ) {
            file::decode_daemon(text.as_bytes()).unwrap();
        } else if message["type"] != "status" {
            serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(message.clone())
                .unwrap();
        }
        message
    }

    async fn call(&mut self, request: Value, expected: &str) -> Value {
        self.send(&request).await;
        let mut message = self.next().await;
        assert_eq!(message["type"], expected, "{message}");
        let payload = message["payload"].take();
        assert_eq!(payload["requestId"], request["requestId"]);
        payload
    }

    async fn list(&mut self, cwd: &Path, path: &str, id: &str) -> Value {
        let payload = self
            .call(request(cwd, path, id), "file_explorer_response")
            .await;
        assert_eq!(payload["cwd"], json!(cwd));
        assert_eq!(payload["mode"], "list");
        assert_eq!(payload["file"], Value::Null);
        if payload["error"].is_null() {
            assert_eq!(payload["path"], payload["directory"]["path"]);
        } else {
            assert_eq!(payload["path"], path);
            assert_eq!(payload["directory"], Value::Null);
        }
        payload
    }
}

fn request(cwd: &Path, path: &str, id: &str) -> Value {
    json!({"type":"file_explorer_request", "cwd":cwd, "path":path, "mode":"list", "requestId":id})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pipelined_listings_are_correlated_and_refresh_after_rename_and_rebuild() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("文件 树");
    let old = root.join("旧目录");
    fs::create_dir_all(old.join(".空")).unwrap();
    fs::write(old.join(".隐藏"), "字").unwrap();
    let mut client = Client::start(&tmp.path().join("daemon"), true).await;

    let mut top = request(&root, ".", "top");
    top.as_object_mut().unwrap().remove("path");
    top["cwd"] = json!(format!(" \u{feff}{} ", root.display()));
    client.send(&top).await;
    client.send(&request(&root, "./旧目录/.空/", "empty")).await;
    let mut responses = [client.next().await, client.next().await];
    responses.sort_by_key(|m| m["payload"]["requestId"] == "top");
    for message in &responses {
        assert_eq!(message["type"], "file_explorer_response", "{message}");
        let payload = &message["payload"];
        assert_eq!(payload["cwd"], json!(root));
        assert_eq!(payload["path"], payload["directory"]["path"]);
        assert_eq!(payload["mode"], "list");
        assert!(payload["file"].is_null() && payload["error"].is_null());
    }
    let empty = &responses[0]["payload"];
    assert_eq!(empty["requestId"], "empty");
    assert_eq!(
        empty["directory"],
        json!({"path":"旧目录/.空", "entries":[]})
    );
    let top = &responses[1]["payload"];
    assert_eq!(top["requestId"], "top");
    assert_eq!(top["path"], ".");
    let children = top["directory"]["entries"].as_array().unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0]["path"], "旧目录");
    assert_eq!(children[0]["kind"], "directory");

    fs::rename(&old, root.join("移动 后")).unwrap();
    let missing = client.list(&root, "旧目录", "missing").await;
    assert!(missing["error"].as_str().unwrap().starts_with("ENOENT:"));
    assert!(
        !missing["error"]
            .as_str()
            .unwrap()
            .contains(root.to_str().unwrap())
    );
    let moved = client.list(&root, "移动 后", "moved").await;
    let entries = moved["directory"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    let file = entries.iter().find(|e| e["name"] == ".隐藏").unwrap();
    assert_eq!(file["path"], "移动 后/.隐藏");
    assert_eq!(file["kind"], "file");
    assert_eq!(file["size"], 3);
    assert!(file["modifiedAt"].as_str().unwrap().ends_with('Z'));
    assert!(file.get("content").is_none());
    fs::create_dir(&old).unwrap();
    let rebuilt = client.list(&root, "旧目录", "rebuilt").await;
    assert_eq!(rebuilt["directory"]["entries"], json!([]));
    fs::write(old.join("新"), []).unwrap();
    let updated = client.list(&root, "旧目录", "updated").await;
    assert_eq!(updated["directory"]["entries"][0]["path"], "旧目录/新");
    client.stop().await;
}

#[tokio::test]
async fn list_preserves_enumerator_metadata_and_order_at_millisecond_boundaries() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("workspace");
    let home = tmp.path().join("daemon");
    let base = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    // Nanoseconds within one second. Rounding can split a tie, create a tie,
    // change at consecutive nanoseconds in Node's f64 mtimeMs, or carry a second.
    let cases = [
        ("whole", [0, 125_000_000]),
        ("split", [250_000, 750_000]),
        ("tie", [750_000, 1_250_000]),
        ("adjacent", [499_877, 499_878]),
        ("carry", [999_250_000, 999_750_000]),
    ];
    let mut client = Client::start(&home, true).await;
    let mut listings = Vec::with_capacity(cases.len());
    for (path, offsets) in cases {
        let dir = root.join(path);
        fs::create_dir_all(&dir).unwrap();
        for (name, nanos) in ["a", "b"].into_iter().zip(offsets) {
            let file = fs::File::create(dir.join(name)).unwrap();
            let stamp = base + Duration::from_nanos(nanos);
            file.set_modified(stamp).unwrap();
            assert_eq!(file.metadata().unwrap().modified().unwrap(), stamp);
        }
        let expected =
            paseo_daemon::folder_list::list_directory(root.to_str().unwrap(), Some(path), |p| {
                p.starts_with(&home)
            })
            .await
            .unwrap();
        let mut response = client.list(&root, path, path).await;
        assert_eq!(response["error"], Value::Null);
        assert_eq!(response["directory"], json!(expected), "{path}");
        listings.push(response["directory"].take());
    }
    assert_eq!(
        listings[0]["entries"],
        json!([
            {"name":"b", "path":"whole/b", "kind":"file", "size":0, "modifiedAt":"2023-11-14T22:13:20.125Z"},
            {"name":"a", "path":"whole/a", "kind":"file", "size":0, "modifiedAt":"2023-11-14T22:13:20.000Z"}
        ])
    );

    // Use the very same server and tree for the SDK and the raw WS. Only the
    // opt-in check needs Node and the matching upstream client/server packages.
    let Some(service) = std::env::var_os("PASEO_FOLDER_LIST_ORACLE") else {
        client.stop().await;
        return;
    };
    let output = tokio::process::Command::new("node")
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("HOME", tmp.path())
        .env("PASEO_HOME", &home)
        .current_dir(&root)
        .kill_on_drop(true)
        .args([
            "--input-type=module",
            "-e",
            r#"
            import { readFileSync } from 'node:fs';
            import { createRequire } from 'node:module';
            import { join } from 'node:path';
            const [service, endpoint, ...paths] = process.argv.slice(1);
            const { listDirectoryEntries } = await import(service);
            const { createHostClient } = await import(createRequire(service).resolve('@getpaseo/client/node'));
            const client = createHostClient(endpoint, {
                clientId: 'folder-sdk-test', clientType: 'cli',
                localCredential: () => readFileSync(join(process.env.PASEO_HOME, 'local-credential'), 'utf8').trim(),
                reconnect: { enabled: false }, livenessHeartbeat: false,
                logger: { debug() {}, info() {}, warn() {}, error() {} },
            });
            const root = process.cwd();
            const results = [];
            try {
                await client.connect();
                for (const relativePath of paths) {
                    const sdk = await client.listDirectory(root, relativePath, `sdk-${relativePath}`);
                    const upstream = await listDirectoryEntries({root, relativePath});
                    results.push([sdk, upstream]);
                }
            } finally {
                await client.close();
            }
            console.log(JSON.stringify(results));
        "#,
            "--",
        ])
        .arg(service)
        .arg(client.server.local_addr().to_string())
        .args(cases.map(|(path, _)| path))
        .output();
    let result = timeout(Duration::from_secs(15), output).await;
    client.stop().await;
    let output = result.unwrap().unwrap();
    assert!(output.status.success(), "Node SDK directory oracle failed");
    let pairs: Vec<(Value, Value)> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(pairs.len(), cases.len());
    let mut matched = true;
    for (((path, _), ws), (sdk, upstream)) in cases.into_iter().zip(listings).zip(pairs) {
        let forwarded = sdk == ws;
        let compatible = sdk == upstream;
        eprintln!("{path}: SDK == WS: {forwarded}; SDK == upstream: {compatible}");
        matched &= forwarded && compatible;
    }
    assert!(matched, "directory results differ on the same tree");
}

#[cfg(unix)]
#[tokio::test]
async fn outside_links_and_daemon_state_are_hidden_and_not_listable() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("workspace");
    let home = root.join(".daemon");
    let outside = tmp.path().join("workspace-other");
    fs::create_dir_all(home.join("private")).unwrap();
    fs::create_dir_all(root.join(".daemon-other")).unwrap();
    fs::create_dir_all(outside.join("other-only")).unwrap();
    symlink(&outside, root.join("escape")).unwrap();
    symlink(home.join("private"), root.join("alias")).unwrap();
    let configured = tmp.path().join("configured-home");
    symlink(&home, &configured).unwrap();
    let mut client = Client::start(&configured, true).await;
    let listing = client.list(&root, ".", "root").await;
    let entries = listing["directory"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["name"], ".daemon-other");
    for path in ["escape", "../workspace-other", outside.to_str().unwrap()] {
        let error = client.list(&root, path, "outside").await;
        assert_eq!(error["error"], "Access outside of workspace is not allowed");
    }
    for (cwd, path) in [
        (&root, ".daemon"),
        (&root, "alias"),
        (&home, "private"),
        (&configured, "."),
    ] {
        let error = client.list(cwd, path, "state").await;
        assert_eq!(
            error["error"],
            "Access to Paseo daemon state is not allowed"
        );
    }
    client.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn retargeted_link_is_rechecked_for_both_parent_and_child_requests() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("workspace");
    // Keep state inside the workspace so the second denial must come from
    // the daemon-state policy, not just the workspace boundary.
    let home = root.join(".daemon");
    let visible = root.join("visible");
    let outside = tmp.path().join("outside");
    for target in [&visible, &outside, &home] {
        fs::create_dir_all(target.join("item")).unwrap();
    }
    fs::create_dir(root.join("links")).unwrap();
    let link = root.join("links/current");
    let mut client = Client::start(&home, true).await;
    for target in [&visible, &outside, &home, &visible] {
        std::os::unix::fs::symlink(target, &link).unwrap();
        let parent = client.list(&root, "links", "parent").await;
        let child = client.list(&root, "links/current", "child").await;
        let entries = parent["directory"]["entries"].as_array().unwrap();
        if target == &visible {
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0]["path"], "links/current");
            assert_eq!(
                child["directory"]["entries"][0]["path"],
                "links/current/item"
            );
        } else {
            assert!(entries.is_empty());
            let expected = if target == &outside {
                "Access outside of workspace is not allowed"
            } else {
                "Access to Paseo daemon state is not allowed"
            };
            assert_eq!(child["error"], expected);
            assert!(child["directory"].is_null());
        }
        fs::remove_file(&link).unwrap();
    }
    client.stop().await;
}

#[tokio::test]
async fn errors_distinguish_valid_list_failures_from_rejected_requests() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("plain"), b"not for transfer").unwrap();
    let mut client = Client::start(home.path(), true).await;
    let error = client.list(root.path(), "plain", "not-dir").await;
    assert_eq!(error["error"], "Requested path is not a directory");
    let blank = client.list(Path::new("  "), ".", "blank").await;
    assert_eq!(blank["error"], "cwd is required");
    for (field, value, code) in [
        ("path", Value::Null, "INVALID_REQUEST"),
        ("maxBytes", json!(0), "INVALID_REQUEST"),
        ("mode", json!("unknown"), "INVALID_REQUEST"),
    ] {
        let mut invalid = request(root.path(), "plain", field);
        invalid["acceptBinary"] = json!(true);
        invalid[field] = value;
        let error = client.call(invalid, "rpc_error").await;
        assert_eq!(error["requestType"], "file_explorer_request");
        assert_eq!(error["code"], code);
    }
    let ok = client.list(root.path(), ".", "recovered").await;
    assert_eq!(ok["directory"]["entries"][0]["name"], "plain");
    client.stop().await;
}

#[tokio::test]
async fn unprotected_session_cannot_enumerate() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut client = Client::start(home.path(), false).await;
    let error = client
        .call(request(root.path(), ".", "denied"), "rpc_error")
        .await;
    assert_eq!(error["requestType"], "file_explorer_request");
    assert_eq!(error["code"], "access_denied");
    client.stop().await;
}

#[tokio::test]
async fn file_reads_enforce_owner_size_link_and_private_home_boundaries() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let home = root.join("private");
    fs::create_dir(&home).unwrap();
    fs::write(root.join("plain"), b"abc").unwrap();
    fs::write(root.join("bin"), b"a\0b").unwrap();
    fs::write(home.join("hidden"), b"hidden").unwrap();
    symlink(home.join("hidden"), root.join("alias")).unwrap();
    symlink(&home, root.join("link")).unwrap();
    fs::hard_link(home.join("hidden"), root.join("hard")).unwrap();
    let input = |path: &str, limit: u64| {
        json!({"type":"file_explorer_request","cwd":root,"path":path,
        "mode":"file","requestId":"read","acceptBinary":true,"maxBytes":limit})
    };
    let mut client = Client::start(&home, true).await;
    for path in [
        "private/hidden",
        "link/hidden",
        "alias",
        "hard",
        "../plain",
        "/etc/hosts",
        "bin",
        "missing",
    ] {
        let payload = client.call(input(path, 12), "file_explorer_response").await;
        assert!(payload["error"].is_string() && payload["file"].is_null());
    }
    let small = client
        .call(input("plain", 2), "file_explorer_response")
        .await;
    assert!(small["file"].is_null());
    assert_eq!(small["error"], "File is too large to display");
    let payload = client
        .call(input("plain", 3), "file_explorer_response")
        .await;
    assert_eq!(payload["file"]["content"], "abc");
    assert_eq!(payload["file"]["size"], 3);
    assert!(payload["error"].is_null());
    client.stop().await;
    let mut guest = Client::start(&home, false).await;
    for request in [
        input("plain", 3),
        json!({"type":"fs.file.subscribe.request","cwd":root,"path":"plain","requestId":"watch"}),
    ] {
        let error = guest.call(request, "rpc_error").await;
        assert_eq!(error["code"], "access_denied");
    }
    guest.stop().await;
}

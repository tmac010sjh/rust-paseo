//! @getpaseo/{client,protocol} 0.21.0, offline (see docs/prd/rp-9l-file-wire.md).
//! Requests captured from DaemonClient.readFile / subscribeFile / unsubscribe on
//! an in-memory transport. Responses are synthetic WSSessionOutboundSchema
//! examples consumed by that SDK; IDs normalized across each conversation.
//! Binary fixtures are the exact bytes from encodeFileTransferFrame.

use paseo_protocol::file::{
    self, FileRequest, FileResponse, FileTransfer, FileTransferFrame, FileVersion,
};
use paseo_protocol::{Nullable, Optional};
use serde_json::{Value, json};

fn parse(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn request(frame: &str) -> FileRequest {
    let req = file::decode_client(frame.as_bytes()).unwrap();
    let wire = file::encode_client(&req).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&wire).unwrap(),
        parse(frame)
    );
    assert_eq!(file::decode_client(&wire).unwrap(), req);
    req
}

fn response(frame: &str) -> FileResponse {
    let resp = file::decode_daemon(frame.as_bytes()).unwrap();
    let wire = file::encode_daemon(&resp).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&wire).unwrap(),
        parse(frame)
    );
    assert_eq!(file::decode_daemon(&wire).unwrap(), resp);
    resp
}

#[test]
fn read_file_inline_and_error_keep_request_ids_and_required_nulls() {
    let req = request(READ);
    let resp = response(INLINE);
    assert_eq!(resp.request_id(), Some(req.request_id()));
    let FileRequest::Explorer(req) = req else {
        panic!()
    };
    assert_eq!(req.accept_binary, Optional::Present(true));
    assert_eq!(req.max_bytes.as_ref().unwrap().get(), 512);
    let FileResponse::Explorer(resp) = resp else {
        panic!()
    };
    let file = resp.file.as_ref().unwrap();
    assert_eq!(file.content.as_ref().unwrap(), "ok\n");
    assert_eq!(file.revision.as_ref().unwrap(), "r1");
    assert_eq!(resp.error, Nullable::Null);
    assert_eq!(resp.directory, Nullable::Null);

    let missing = request(READ_MISSING);
    let failure = response(READ_ERROR);
    assert_eq!(failure.request_id(), Some(missing.request_id()));
    assert_ne!(failure.request_id(), Some(req.request_id.as_str()));
    let FileResponse::Explorer(failure) = failure else {
        panic!()
    };
    assert_eq!(failure.file, Nullable::Null);
    assert_eq!(failure.error.as_ref().unwrap(), "File not found");
}

#[test]
fn subscribe_update_and_both_unsubscribe_paths() {
    for (start, snapshot, stop, ack, id) in [
        (SUBSCRIBE, SNAPSHOT, RELEASE, RELEASED, "s1"),
        (
            LEGACY_SUBSCRIBE,
            LEGACY_SNAPSHOT,
            UNSUBSCRIBE,
            UNSUBSCRIBED,
            "legacy:s1",
        ),
    ] {
        let start = request(start);
        let snapshot = response(snapshot);
        assert_eq!(snapshot.request_id(), Some(start.request_id()));
        assert_eq!(snapshot.subscription_id(), Some(id));
        let FileRequest::Subscribe(query) = start else {
            panic!()
        };
        assert_eq!(
            query.subscription_id.as_ref().map(String::as_str),
            id.starts_with("legacy:").then_some(id)
        );
        let FileResponse::Subscribe(snapshot) = snapshot else {
            panic!()
        };
        let FileVersion::Ready { size, revision, .. } = snapshot.initial else {
            panic!()
        };
        assert_eq!(size.get(), 3);
        assert_eq!(revision.as_ref().unwrap(), "r1");
        for update in [MISSING, UPDATE_ERROR] {
            let update = response(&update.replace("s1", id));
            assert_eq!(update.subscription_id(), Some(id));
            assert_eq!(update.request_id(), None);
        }
        let stop = request(stop);
        let ack = response(ack);
        assert_eq!(ack.request_id(), Some(stop.request_id()));
        assert_ne!(ack.request_id(), Some(query.request_id.as_str()));
        assert_eq!(ack.subscription_id(), Some(id));
        let ids = match (&stop, &ack) {
            (FileRequest::Release(ids), FileResponse::Release(_))
            | (FileRequest::Unsubscribe(ids), FileResponse::Unsubscribe(_)) => ids,
            _ => panic!("wrong unsubscribe response"),
        };
        assert_eq!(ids.subscription_id, id);
    }
}

#[test]
fn binary_read_frames_match_sdk_bytes_and_request() {
    let req = request(READ_BINARY);
    for bytes in [BEGIN, CHUNK, END] {
        let frame = FileTransferFrame::decode(bytes).unwrap();
        assert_eq!(frame.request_id, req.request_id());
        assert_eq!(frame.encode().unwrap(), bytes);
        match frame.body {
            FileTransfer::Begin(meta) => {
                assert_eq!(meta.size.get(), 3);
                assert_eq!(meta.revision.as_ref().unwrap(), "r1");
            }
            FileTransfer::Chunk(chunk) => assert_eq!(chunk, b"ok\n"),
            FileTransfer::End => assert_eq!(bytes, END),
        }
    }
}

#[test]
fn core_profile_still_excludes_file_rpcs_and_has_owned_release() {
    assert_eq!(paseo_protocol::PROTOCOL_BASELINE_VERSION, "0.21.0");
    for raw in [READ, SUBSCRIBE, UNSUBSCRIBE] {
        assert!(paseo_protocol::decode_client(raw.as_bytes()).is_err());
        assert!(file::decode_daemon(raw.as_bytes()).is_err());
    }
    for raw in [INLINE, SNAPSHOT, MISSING, UNSUBSCRIBED] {
        assert!(paseo_protocol::decode_daemon(raw.as_bytes()).is_err());
        assert!(file::decode_client(raw.as_bytes()).is_err());
    }
    let release = paseo_protocol::decode_client(RELEASE.as_bytes()).unwrap();
    let ack = paseo_protocol::decode_daemon(RELEASED.as_bytes()).unwrap();
    assert_eq!(json!(release), parse(RELEASE));
    assert_eq!(json!(ack), parse(RELEASED));
}

fn reject_client(frame: &Value) {
    assert!(
        file::decode_client(frame.to_string().as_bytes()).is_err(),
        "{frame}"
    );
}

fn reject_daemon(frame: &Value) {
    assert!(
        file::decode_daemon(frame.to_string().as_bytes()).is_err(),
        "{frame}"
    );
}

#[test]
fn response_correlation_checks_type_and_id_but_updates_only_route_by_subscription() {
    let read = request(READ);
    let sub = request(SUBSCRIBE);
    let rpc = response(
        r#"{"type":"session","message":{"type":"rpc_error","payload":{
        "requestId":"sub","requestType":"fs.file.subscribe.request","error":"read denied","code":"DENIED"
    }}}"#,
    );
    assert!(rpc.is_response_to(&sub));
    assert!(!rpc.is_response_to(&read));
    assert!(response(READ_ERROR).is_response_to(&request(READ_MISSING)));
    assert!(!response(READ_ERROR).is_response_to(&read));
    assert!(!response(RELEASED).is_response_to(&request(UNSUBSCRIBE)));
    assert!(!response(UNSUBSCRIBED).is_response_to(&request(RELEASE)));
    let mut update = parse(MISSING);
    update["message"]["payload"]["requestId"] = json!(sub.request_id());
    let parsed = file::decode_daemon(update.to_string().as_bytes()).unwrap();
    assert_eq!(parsed, response(MISSING)); // Zod strips unknown fields
    assert!(!parsed.is_response_to(&sub));
    for raw in [READ, SUBSCRIBE, LEGACY_SUBSCRIBE, UNSUBSCRIBE, RELEASE] {
        let mut f = parse(raw);
        f["message"].as_object_mut().unwrap().remove("requestId");
        reject_client(&f);
        f["message"]["requestId"] = Value::Null;
        reject_client(&f);
    }
    for raw in [INLINE, SNAPSHOT, UNSUBSCRIBED, RELEASED] {
        let mut f = parse(raw);
        f["message"]["payload"]
            .as_object_mut()
            .unwrap()
            .remove("requestId");
        reject_daemon(&f);
        f["message"]["payload"]["requestId"] = Value::Null;
        reject_daemon(&f);
    }
}

#[test]
fn omission_is_not_explicit_null() {
    for key in ["directory", "file", "error"] {
        let mut f = parse(INLINE);
        f["message"]["payload"][key] = Value::Null;
        response(&f.to_string());
        f["message"]["payload"].as_object_mut().unwrap().remove(key);
        reject_daemon(&f);
    }
    for (raw, key) in [
        (READ, "path"),
        (READ, "maxBytes"),
        (READ, "acceptBinary"),
        (LEGACY_SUBSCRIBE, "subscriptionId"),
    ] {
        let mut f = parse(raw);
        f["message"].as_object_mut().unwrap().remove(key);
        request(&f.to_string());
        f["message"][key] = Value::Null;
        reject_client(&f);
    }
    for (raw, obj, fields) in [
        (INLINE, "file", ["content", "mimeType", "revision"]),
        (SNAPSHOT, "initial", ["kind", "mimeType", "revision"]),
    ] {
        let mut f = parse(raw);
        for key in fields {
            f["message"]["payload"][obj][key] = Value::Null;
            reject_daemon(&f);
            f["message"]["payload"][obj]
                .as_object_mut()
                .unwrap()
                .remove(key);
            response(&f.to_string());
        }
    }
}

#[test]
fn snapshots_and_updates_share_the_three_version_shapes() {
    let mut start = parse(SNAPSHOT);
    let mut update = parse(MISSING);
    for v in [
        parse(SNAPSHOT)["message"]["payload"]["initial"].take(),
        parse(MISSING)["message"]["payload"]["version"].take(),
        parse(UPDATE_ERROR)["message"]["payload"]["version"].take(),
    ] {
        start["message"]["payload"]["initial"] = v.clone();
        update["message"]["payload"]["version"] = v;
        let FileResponse::Subscribe(s) = response(&start.to_string()) else {
            panic!()
        };
        let FileResponse::Update(u) = response(&update.to_string()) else {
            panic!()
        };
        assert_eq!(s.initial, u.version);
    }
    for (raw, pointer, key) in [
        (UNSUBSCRIBED, "/message/payload", "subscriptionId"),
        (SNAPSHOT, "/message/payload", "initial"),
        (SNAPSHOT, "/message/payload/initial", "status"),
        (SNAPSHOT, "/message/payload/initial", "cwd"),
        (SNAPSHOT, "/message/payload/initial", "size"),
        (SNAPSHOT, "/message/payload/initial", "modifiedAt"),
        (MISSING, "/message/payload", "subscriptionId"),
        (MISSING, "/message/payload", "version"),
        (MISSING, "/message/payload/version", "path"),
        (UPDATE_ERROR, "/message/payload/version", "error"),
    ] {
        let mut f = parse(raw);
        f.pointer_mut(pointer)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove(key);
        reject_daemon(&f);
        f.pointer_mut(pointer).unwrap()[key] = Value::Null;
        reject_daemon(&f);
    }
}

#[test]
fn byte_limits_and_versions_follow_zod_integer_boundaries() {
    for n in [
        0.0_f64,
        1.,
        0.25,
        -1.,
        9_007_199_254_740_991.,
        9_007_199_254_740_992.,
    ] {
        let safe = n.fract() == 0. && (0.0..=9_007_199_254_740_991.).contains(&n);
        let mut q = parse(READ);
        q["message"]["maxBytes"] = json!(n);
        assert_eq!(
            file::decode_client(q.to_string().as_bytes()).is_ok(),
            safe && n > 0.
        );
        let mut s = parse(SNAPSHOT);
        s["message"]["payload"]["initial"]["size"] = json!(n);
        assert_eq!(file::decode_daemon(s.to_string().as_bytes()).is_ok(), safe);
        let mut inline = parse(INLINE);
        inline["message"]["payload"]["file"]["size"] = json!(n);
        response(&inline.to_string());
    }
}

#[test]
fn reject_unrelated_or_malformed_messages() {
    for (raw, pointer, bad) in [
        (READ, "/type", json!("hello")),
        (READ, "/message/type", json!("fs.file.read.request")),
        (READ, "/message/mode", json!("open")),
        (READ, "/message/acceptBinary", json!(1)),
        (SUBSCRIBE, "/message/type", json!("fs.file.write.request")),
        (UNSUBSCRIBE, "/message/subscriptionId", Value::Null),
    ] {
        let mut f = parse(raw);
        *f.pointer_mut(pointer).unwrap() = bad;
        reject_client(&f);
    }
    for (raw, pointer, bad) in [
        (INLINE, "/message/payload/file/encoding", json!("binary")),
        (SNAPSHOT, "/message/payload/initial/kind", json!("video")),
        (MISSING, "/message/payload/version/status", json!("deleted")),
        (
            UNSUBSCRIBED,
            "/message/payload",
            json!(["legacy:s1", "unsub"]),
        ),
    ] {
        let mut f = parse(raw);
        *f.pointer_mut(pointer).unwrap() = bad;
        reject_daemon(&f);
    }
}

// Serde structs can accept positional sequences and enum indices. The Zod
// schemas require actual JSON objects and string discriminators instead.
#[test]
fn object_and_string_fields_do_not_take_positional_shorthands() {
    let response = parse(INLINE);
    let file = &response["message"]["payload"]["file"];
    let version = &parse(MISSING)["message"]["payload"]["version"];
    for (raw, pointer, bad) in [
        (READ, "/message/mode", json!({"file":null})),
        (READ, "/message/mode", json!(1)),
        (READ, "/message/type", json!(0)),
        (READ, "/type", json!(0)),
    ] {
        let mut frame = parse(raw);
        *frame.pointer_mut(pointer).unwrap() = bad;
        reject_client(&frame);
    }
    for (raw, pointer, bad) in [
        (SNAPSHOT, "/message/payload/initial/status", json!(0)),
        (
            SNAPSHOT,
            "/message/payload/initial/kind",
            json!({"text":null}),
        ),
        (
            INLINE,
            "/message/payload/file/encoding",
            json!({"utf-8":null}),
        ),
        (
            INLINE,
            "/message/payload/file",
            json!([
                "note.txt",
                "text",
                "utf-8",
                "ok",
                "text/plain",
                2,
                "now",
                "r1"
            ]),
        ),
        (INLINE, "/message/payload/directory", json!([".", []])),
        (
            INLINE,
            "/message/payload",
            json!(["/workspace", "note.txt", "file", null, file, null, "inline"]),
        ),
        (
            INLINE,
            "/message",
            json!(["file_explorer_response", response["message"]["payload"]]),
        ),
        (MISSING, "/message/payload", json!(["s1", version])),
        (MISSING, "/message/type", json!(2)),
        (SNAPSHOT, "/message/payload", json!(["s1", version, "sub"])),
    ] {
        let mut frame = parse(raw);
        *frame.pointer_mut(pointer).unwrap() = bad;
        reject_daemon(&frame);
    }
}

#[test]
fn explorer_handles_other_content_encodings_and_the_shared_directory_shape() {
    let mut frame = parse(INLINE);
    for (kind, encoding, content) in [("image", "base64", Some("AA==")), ("binary", "none", None)] {
        let file = &mut frame["message"]["payload"]["file"];
        file["kind"] = json!(kind);
        file["encoding"] = json!(encoding);
        if let Some(content) = content {
            file["content"] = json!(content);
        } else {
            file.as_object_mut().unwrap().remove("content");
        }
        response(&frame.to_string());
    }
    let payload = &mut frame["message"]["payload"];
    payload["mode"] = json!("list");
    payload["path"] = json!(".");
    payload["file"] = Value::Null;
    payload["directory"] = json!({"path":".","entries":[{"name":"note.txt","path":"note.txt","kind":"file","size":3,"modifiedAt":"now"}]});
    response(&frame.to_string());
    frame["message"]["payload"]["directory"]["entries"][0] =
        json!(["note.txt", "note.txt", "file", 3, "now"]);
    reject_daemon(&frame);
}

#[test]
fn transfer_checks_id_metadata_lengths_and_end_payload() {
    for bytes in [
        b"".as_slice(),
        b"\x11\x00",
        b"\x11\x02x",
        b"\x13\x01x",
        b"\x12\x01xx",
        &BEGIN[..BEGIN.len() - 1],
    ] {
        assert!(FileTransferFrame::decode(bytes).is_none());
    }
    for len in [0, 255, 256] {
        let id = "x".repeat(len);
        let frame = FileTransferFrame {
            request_id: &id,
            body: FileTransfer::End,
        };
        assert_eq!(frame.encode().is_ok(), len == 255);
    }
    let mut frame = FileTransferFrame::decode(BEGIN).unwrap();
    frame.request_id = "读";
    let FileTransfer::Begin(meta) = &mut frame.body else {
        panic!()
    };
    meta.file_name = Optional::Present("图.png".into());
    meta.encoding = file::FileTransferEncoding::Binary;
    let bytes = frame.encode().unwrap();
    assert_eq!(bytes[1], 3);
    assert_eq!(FileTransferFrame::decode(&bytes).unwrap(), frame);
    let FileTransfer::Begin(meta) = &mut frame.body else {
        panic!()
    };
    meta.mime.clear();
    assert!(frame.encode().is_err());
}

const READ: &str = r#"{"type":"session","message":{
  "type": "file_explorer_request",
  "cwd": "/workspace",
  "path": "note.txt",
  "mode": "file",
  "requestId": "inline",
  "acceptBinary": true,
  "maxBytes": 512
}}"#;
const INLINE: &str = r#"{"type":"session","message":{
  "type": "file_explorer_response",
  "payload": {
    "cwd": "/workspace",
    "path": "note.txt",
    "mode": "file",
    "directory": null,
    "file": {
      "path": "note.txt",
      "kind": "text",
      "encoding": "utf-8",
      "content": "ok\n",
      "mimeType": "text/plain",
      "size": 3,
      "modifiedAt": "2026-01-01T00:00:00.000Z",
      "revision": "r1"
    },
    "error": null,
    "requestId": "inline"
  }
}}"#;
const READ_BINARY: &str = r#"{"type":"session","message":{
  "type": "file_explorer_request",
  "cwd": "/workspace",
  "path": "note.txt",
  "mode": "file",
  "requestId": "bin",
  "acceptBinary": true,
  "maxBytes": 512
}}"#;
const BEGIN: &[u8] = b"\x10\x03bin\x00i{\"mime\":\"text/plain\",\"size\":3,\"encoding\":\"utf-8\",\"modifiedAt\":\"2026-01-01T00:00:00.000Z\",\"revision\":\"r1\"}";
const CHUNK: &[u8] = b"\x11\x03binok\n";
const END: &[u8] = b"\x12\x03bin";
const READ_MISSING: &str = r#"{"type":"session","message":{
  "type": "file_explorer_request",
  "cwd": "/workspace",
  "path": "gone",
  "mode": "file",
  "requestId": "err",
  "acceptBinary": true
}}"#;
const READ_ERROR: &str = r#"{"type":"session","message":{
  "type": "file_explorer_response",
  "payload": {
    "cwd": "/workspace",
    "path": "gone",
    "mode": "file",
    "directory": null,
    "file": null,
    "error": "File not found",
    "requestId": "err"
  }
}}"#;
const SUBSCRIBE: &str = r#"{"type":"session","message":{
  "type": "fs.file.subscribe.request",
  "cwd": "/workspace",
  "path": "note.txt",
  "requestId": "sub"
}}"#;
const SNAPSHOT: &str = r#"{"type":"session","message":{
  "type": "fs.file.subscribe.response",
  "payload": {
    "subscriptionId": "s1",
    "initial": {
      "status": "ready",
      "cwd": "/workspace",
      "path": "note.txt",
      "size": 3,
      "modifiedAt": "2026-01-01T00:00:00.000Z",
      "revision": "r1",
      "kind": "text",
      "mimeType": "text/plain"
    },
    "requestId": "sub"
  }
}}"#;
const MISSING: &str = r#"{"type":"session","message":{
  "type": "fs.file.update",
  "payload": {
    "subscriptionId": "s1",
    "version": {
      "status": "missing",
      "cwd": "/workspace",
      "path": "note.txt"
    }
  }
}}"#;
const UPDATE_ERROR: &str = r#"{"type":"session","message":{
  "type": "fs.file.update",
  "payload": {
    "subscriptionId": "s1",
    "version": {
      "status": "error",
      "cwd": "/workspace",
      "path": "note.txt",
      "error": "Not readable"
    }
  }
}}"#;
const RELEASE: &str = r#"{"type":"session","message":{
  "type": "subscription.release.request",
  "requestId": "unsub",
  "subscriptionId": "s1"
}}"#;
const RELEASED: &str = r#"{"type":"session","message":{
  "type": "subscription.release.response",
  "payload": {
    "requestId": "unsub",
    "subscriptionId": "s1"
  }
}}"#;
const LEGACY_SUBSCRIBE: &str = r#"{"type":"session","message":{
  "type": "fs.file.subscribe.request",
  "cwd": "/workspace",
  "path": "note.txt",
  "subscriptionId": "legacy:s1",
  "requestId": "sub"
}}"#;
const LEGACY_SNAPSHOT: &str = r#"{"type":"session","message":{
  "type": "fs.file.subscribe.response",
  "payload": {
    "subscriptionId": "legacy:s1",
    "initial": {
      "status": "ready",
      "cwd": "/workspace",
      "path": "note.txt",
      "size": 3,
      "modifiedAt": "2026-01-01T00:00:00.000Z",
      "revision": "r1",
      "kind": "text",
      "mimeType": "text/plain"
    },
    "requestId": "sub"
  }
}}"#;
const UNSUBSCRIBE: &str = r#"{"type":"session","message":{
  "type": "fs.file.unsubscribe.request",
  "subscriptionId": "legacy:s1",
  "requestId": "unsub"
}}"#;
const UNSUBSCRIBED: &str = r#"{"type":"session","message":{
  "type": "fs.file.unsubscribe.response",
  "payload": {
    "subscriptionId": "legacy:s1",
    "requestId": "unsub"
  }
}}"#;

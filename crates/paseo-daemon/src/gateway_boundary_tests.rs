//! Registration must reject invalid contracts before running a handler.
use super::*;
use std::sync::atomic::AtomicUsize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DEADLINE: Duration = Duration::from_secs(300);

fn register(name: &str, description: &str, input: Value) -> Result<(), &'static str> {
    let tool = Tool::new(name, description, input, |_| async {
        panic!("registration executed a handler")
    });
    McpGateway::new([tool], 1, DEADLINE).map(drop)
}

#[test]
fn limits_apply_to_server_identity_catalog_and_encoded_schema() {
    let server = |limit, deadline, name: &str, version: &str| {
        McpGateway::with_server_info([], limit, deadline, name, version).map(drop)
    };
    let max = "é".repeat(MAX_SERVER_INFO_BYTES / 2);
    let long = format!("{max}x");
    assert_eq!(server(256, DEADLINE, &max, &max), Ok(()));
    for limit in [0, 257] {
        assert_eq!(
            server(limit, DEADLINE, "local", "1"),
            Err("MCP in-flight limit must be in 1..=256")
        );
    }
    for deadline in [Duration::ZERO, DEADLINE + Duration::from_millis(1)] {
        assert_eq!(
            server(1, deadline, "local", "1"),
            Err("MCP request deadline must be in 1ms..=300s")
        );
    }
    for (name, version) in [
        ("", "1"),
        ("local", ""),
        (long.as_str(), "1"),
        ("local", long.as_str()),
    ] {
        assert_eq!(
            server(1, DEADLINE, name, version),
            Err("MCP server name and version must be 1..=128 UTF-8 bytes")
        );
    }
    let schema = json!({"type":"object","properties":{}});
    let description = "d".repeat(MAX_DESCRIPTION_BYTES);
    assert_eq!(
        register(
            &"a".repeat(MAX_TOOL_NAME_BYTES),
            &description,
            schema.clone()
        ),
        Ok(())
    );
    for name in ["", "tool?", &"a".repeat(MAX_TOOL_NAME_BYTES + 1)] {
        assert_eq!(
            register(name, "local", schema.clone()),
            Err("Tool name must be 1..128 ASCII letters, digits, '.', '_' or '-'")
        );
    }
    assert_eq!(
        register("ok", &format!("{description}x"), schema),
        Err("Tool description is too large")
    );
    for bad in [
        Value::Null,
        json!({"type":"array"}),
        json!({"type":"object","properties":{},"title":"x".repeat(MAX_SCHEMA_BYTES)}),
    ] {
        assert_eq!(
            register("ok", "", bad),
            Err("Tool input schema must be a bounded JSON Schema object")
        );
    }
}

#[test]
fn invalid_schema_constraints_are_rejected_at_registration() {
    let property = |v: Value| json!({"type":"object","properties":{"x":v}});
    let nested = json!({"type":"object","oneOf":[{"type":"object","properties":{}}]});
    for (input, reason) in [
        (
            json!({"additionalProperties":1}),
            "Tool schema additionalProperties must be a boolean",
        ),
        (
            json!({"required":["x","x"]}),
            "Tool schema required fields must be unique declared properties",
        ),
        (
            json!({"required":[1]}),
            "Tool schema contains an invalid required field",
        ),
        (
            json!({"anyOf":[]}),
            "Tool anyOf requires 1 to 8 top-level field alternatives",
        ),
        (
            json!({"oneOf":[]}),
            "Tool schema uses an unsupported validation keyword",
        ),
    ] {
        let mut schema = property(json!({"type":"number"}));
        schema
            .as_object_mut()
            .unwrap()
            .extend(input.as_object().unwrap().clone());
        assert_eq!(register("validate", "", schema), Err(reason));
    }
    for (input, reason) in [
        (
            json!({"oneOf":[]}),
            "Tool oneOf requires a top-level object property",
        ),
        (
            json!({"type":"object","oneOf":[property(nested)]}),
            "Tool oneOf requires a top-level object property",
        ),
        (
            json!({"type":[]}),
            "Tool property schema has an unsupported type",
        ),
        (
            json!({"type":["string","unsupported"]}),
            "Tool property schema has an unsupported type",
        ),
        (
            json!({"enum":[]}),
            "Tool property enum must be a non-empty array",
        ),
        (
            json!({"type":"integer","enum":[1,1.5]}),
            "Tool property enum contains a value of the wrong type",
        ),
        (
            json!({"type":"string","maximum":2}),
            "Tool numeric bounds require a number or integer type",
        ),
        (
            json!({"type":"number","minimum":"x"}),
            "Tool numeric bounds must be finite numbers",
        ),
        (
            json!({"type":"integer","minimum":2,"maximum":1}),
            "Tool schema minimum must not exceed maximum",
        ),
        (
            json!({"extra":true}),
            "Tool property schema uses an unsupported validation keyword",
        ),
    ] {
        assert_eq!(register("validate", "", property(input)), Err(reason));
    }
    for key in [
        "minLength",
        "maxLength",
        "x-maxUtf8Bytes",
        "minimum",
        "maximum",
    ] {
        assert_eq!(
            register("validate", "", property(json!({(key):1}))),
            Err("Tool bounded properties must declare a type")
        );
    }
    let schema = property(json!({"type":"integer","enum":[u64::MAX]}));
    assert_eq!(register("validate", "", schema.clone()), Ok(()));
    assert_eq!(validate_arguments(&schema, &json!({"x":u64::MAX})), Ok(()));
}

#[tokio::test]
async fn invalid_requests_leave_the_connection_ready_and_do_not_consume_ids() {
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let tool = Tool::new(
        "local",
        "",
        json!({"type":"object","properties":{}}),
        move |args| {
            calls.fetch_add(1, Ordering::Relaxed);
            async move { Ok(args) }
        },
    );
    let g = McpGateway::new([tool], 1, DEADLINE).unwrap();
    let permits = g.state.replies.available_permits();
    for (request, id, code, message) in [
        (
            json!({"jsonrpc":"2.0","id":1}),
            json!(1),
            -32600,
            "Invalid Request",
        ),
        (
            json!({"jsonrpc":"2.0","id":"a".repeat(257),"method":"ping"}),
            Value::Null,
            -32600,
            "Request id is too large",
        ),
        (
            json!({"jsonrpc":"2.0","id":1,"method":"initialize"}),
            json!(1),
            -32602,
            "initialize requires a string protocolVersion",
        ),
        (
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":PROTOCOL_VERSION,"clientInfo":{},"capabilities":{}}}),
            json!(1),
            -32602,
            "initialize requires object capabilities and clientInfo name/version",
        ),
    ] {
        assert_eq!(
            g.handle(request).await,
            Some(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}}))
        );
        assert_eq!(g.state.phase.load(Ordering::Acquire), 0);
    }
    let init = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":PROTOCOL_VERSION,"clientInfo":{"name":"offline","version":"1"},"capabilities":{}}});
    assert_eq!(
        g.handle(init).await.unwrap()["result"]["protocolVersion"],
        PROTOCOL_VERSION
    );
    assert_eq!(
        g.handle(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .await,
        None
    );
    for id in [Value::Null, json!("missing"), json!(2)] {
        assert_eq!(g.handle(json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":id}})).await,None);
    }
    let call =
        |params: Value| json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":params});
    for (params, error) in [
        (json!({}), "tools/call requires a string name"),
        (
            json!({"name":"local","arguments":[]}),
            "Tool arguments must be a JSON object",
        ),
    ] {
        assert_eq!(
            g.handle(call(params)).await,
            Some(json!({"jsonrpc":"2.0","id":2,"error":{"code":-32602,"message":error}}))
        );
        assert_eq!(count.load(Ordering::Relaxed), 0);
    }
    let answer = g.handle(call(json!({"name":"local"}))).await.unwrap();
    assert_eq!(answer["id"], 2);
    assert_eq!(answer["result"]["structuredContent"], json!({}));
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(g.state.replies.available_permits(), permits);
    assert!(g.state.inflight.lock().unwrap().is_empty());
}

#[test]
fn error_codes_and_unicode_text_are_bounded_in_both_result_fields() {
    let prefix = "x".repeat(MAX_DESCRIPTION_BYTES - 1);
    for (code, expected) in [
        ("", "TOOL_ERROR"),
        (&"A".repeat(65), "TOOL_ERROR"),
        ("E_42", "E_42"),
    ] {
        let response = tool_error_result(ToolError::new(code, format!("{prefix}é")));
        assert_eq!(
            response,
            json!({"content":[{"type":"text","text":prefix}],"structuredContent":{"error":{"code":expected,"message":prefix}},"isError":true})
        );
    }
}

#[tokio::test]
async fn incomplete_or_oversize_frames_close_without_reply_or_processing_the_next_line() {
    let ping = br#"{"jsonrpc":"2.0","id":1,"method":"ping"}"#;
    let mut oversized = vec![b' '; MAX_FRAME_BYTES];
    oversized.push(b'\n');
    oversized.extend_from_slice(ping);
    oversized.push(b'\n');
    for frame in [ping.to_vec(), oversized] {
        let g = McpGateway::new([], 1, DEADLINE).unwrap();
        let (mut client, server) = tokio::io::duplex(frame.len());
        client.write_all(&frame).await.unwrap();
        client.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), g.serve_connection(server))
            .await
            .unwrap()
            .unwrap();
        let mut bytes = Vec::new();
        assert_eq!(client.read_to_end(&mut bytes).await.unwrap(), 0);
        assert!(g.state.inflight.lock().unwrap().is_empty());
    }
}

use super::*;

#[test]
fn malformed_arguments_and_results_retain_unknown_details() {
    for (name, input, output) in [
        ("Read", json!({"path":"x","limit":"1"}), json!("body")),
        ("Read", json!({"path":" "}), json!("body")),
        ("Write", json!(false), json!("ok")),
        ("Write", json!({"content":"data"}), json!("ok")),
        ("Write", json!({"path":"x"}), json!({"newContent":0})),
        ("Write", Value::Null, json!({"path":""})),
        ("Edit", Value::Null, json!({"files":[]})),
        ("Edit", Value::Null, json!({"files":[{"path":"a"},{}]})),
        (
            "Edit",
            Value::Null,
            json!({"files":[{"path":"a","diff":false}]}),
        ),
        ("Bash", json!({"cwd":0,"command":"ok"}), json!("ok")),
        ("Bash", json!({"cmd":[1,"x"]}), json!("ok")),
        ("Bash", json!({"command":"ok"}), json!([])),
        ("Bash", Value::Null, json!({})),
    ] {
        let card = map(name, "id", &input, &output, Some(&json!("rejected"))).unwrap();
        assert_eq!(
            card["detail"],
            json!({"type":"unknown","input":input,"output":output}),
            "{name}"
        );
        assert_eq!(card["status"], "failed");
        assert_eq!(card["error"], "rejected");
    }
    for name in ["mcp__server", "mcp____tool", "mcp__server__"] {
        let card = map(name, "id", &Value::Null, &Value::Null, None).unwrap();
        assert!(card.get("mcp").is_none());
        assert_eq!(card["status"], "running");
    }
}

#[test]
fn sparse_gutters_and_output_only_writes_preserve_user_content() {
    let read = |body: &str| read_detail(&json!({"path":"x"}), &json!(body)).unwrap();
    for body in ["\tbody", "1\tfirst\nplain\ntext", "1\ta\n3\tb"] {
        assert_eq!(
            read(body),
            json!({"type":"read","filePath":"x","content":body})
        );
    }
    assert_eq!(
        read("1\ta\n\n2\tb"),
        json!({"type":"read","filePath":"x","content":"a\n\nb","offset":1})
    );
    assert_eq!(
        read("5\t"),
        json!({"type":"read","filePath":"x","offset":5})
    );
    for (input, output, path) in [
        (Value::Null, Value::Null, ""),
        (json!({"path":"a"}), json!("done"), "a"),
        (Value::Null, json!({"file_path":" b "}), "b"),
    ] {
        assert_eq!(
            write_detail(&input, &output),
            Some(json!({"type":"write","filePath":path}))
        );
    }
    assert_eq!(
        map("Edit", "i", &Value::Null, &Value::Null, None).unwrap()["detail"],
        json!({"type":"edit","filePath":""})
    );
    assert_eq!(
        shell_detail(&Value::Null, &Value::Null),
        Some(json!({"type":"shell","command":""}))
    );
}

#[test]
fn strip_only_complete_shell_envelopes() {
    let header = "Chunk ID: a\r\nWall time: 1\r\nProcess exited with code 0";
    for plain in ["Chunk ID: a", "Chunk ID: a\nWall time: 12", "text"] {
        assert_eq!(shell_output(plain).as_deref(), Some(plain));
    }
    for empty in ["", header, &format!("{header}\nOutput:")] {
        assert_eq!(shell_output(empty), None);
    }
    for label in ["Output:", "Original token count: 4"] {
        let result = json!({"result":{"command":"ls","output":format!("{header}\n{label}\r\na\r\nb")},"metadata":{"exit_code":0}});
        assert_eq!(
            shell_detail(&Value::Null, &result),
            Some(json!({"type":"shell","command":"ls","output":"a\nb","exitCode":0}))
        );
    }
}

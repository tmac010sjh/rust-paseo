use super::*;
use serde_json::json;

#[test]
fn schema_loads_inline_and_file_documents_and_builds_prompt() {
    let schema = Schema::load(
        r#" {"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}} "#,
    )
    .unwrap();
    assert_eq!(schema.value["type"], "object");
    assert!(
        schema
            .prompt("  task \n")
            .starts_with("task\n\nYou must respond with JSON only")
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("schema.json");
    std::fs::write(&path, r#"{"type":"string"}"#).unwrap();
    assert_eq!(
        Schema::load(path.to_str().unwrap()).unwrap().value,
        json!({"type":"string"})
    );
}

#[test]
fn schema_load_reports_empty_io_json_shape_and_compilation_errors() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        Schema::load("  ").err().unwrap().code,
        "INVALID_OUTPUT_SCHEMA"
    );
    let missing = dir.path().join("missing");
    assert_eq!(
        Schema::load(missing.to_str().unwrap()).err().unwrap().code,
        "ENOENT"
    );
    let folder = dir.path().join("folder");
    std::fs::create_dir(&folder).unwrap();
    assert_eq!(
        Schema::load(folder.to_str().unwrap()).err().unwrap().code,
        "EISDIR"
    );
    let invalid = dir.path().join("invalid");
    std::fs::write(&invalid, "not json").unwrap();
    assert_eq!(
        Schema::load(invalid.to_str().unwrap()).err().unwrap().code,
        "INVALID_OUTPUT_SCHEMA"
    );
    for source in [
        r#"{"type":1}"#,
        r#"{"$ref":"https://example.invalid/schema"}"#,
    ] {
        let error = Schema::load(source).err().unwrap();
        assert_eq!(error.code, "INVALID_OUTPUT_SCHEMA", "{source}");
    }
    for (name, body) in [
        ("null.json", "null"),
        ("array.json", "[]"),
        ("num.json", "1"),
    ] {
        let path = dir.path().join(name);
        std::fs::write(&path, body).unwrap();
        let error = Schema::load(path.to_str().unwrap()).err().unwrap();
        assert_eq!(error.code, "INVALID_OUTPUT_SCHEMA", "{body}");
    }
}

#[test]
fn schema_validation_extracts_fences_prose_and_nested_json() {
    let schema = Schema::load(
        r#"{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}"#,
    )
    .unwrap();
    for response in [
        r#"{"ok":true}"#,
        "before {\"ok\":true} after",
        "```text\nnot json\n``` after {\"ok\":true}",
        "```json\n{\"ok\":true} trailing prose",
        "```json\n{\"ok\":true}\n```",
        "```\n{\"ok\":true}\n```",
    ] {
        assert_eq!(
            schema.validate_response(response).unwrap(),
            json!({"ok":true})
        );
    }
    let array_schema = Schema::load(r#"{"type":"array","items":{"type":"integer"}}"#).unwrap();
    assert_eq!(
        array_schema
            .validate_response("prefix [1, 2] suffix")
            .unwrap(),
        json!([1, 2])
    );
    let errors = schema.validate_response(r#"{"ok":"yes"}"#).err().unwrap();
    assert!(errors.iter().any(|error| error.contains("/ok")));
    assert!(schema.validate_response("not json").err().unwrap()[0].starts_with("Invalid JSON:"));
    // A malformed fenced block wins over a valid object in surrounding prose.
    assert!(
        schema
            .validate_response("before ```json\nnot json\n``` after {\"ok\":true}")
            .is_err()
    );
    assert!(schema.validate_response("```").is_err());
}

#[test]
fn retry_and_terminal_error_messages_are_stable() {
    assert_eq!(
        retry_prompt("base", &[]),
        "base\n\nPrevious response was invalid with validation errors:\n\n\nRespond again with JSON only that matches the schema."
    );
    assert_eq!(
        retry_prompt(
            "base",
            &["/ok: expected boolean".into(), "(root): bad".into()]
        ),
        "base\n\nPrevious response was invalid with validation errors:\n- /ok: expected boolean\n- (root): bad\n\nRespond again with JSON only that matches the schema."
    );
    let error = failed(vec!["first".into(), "second".into()]);
    assert_eq!(error.code, "OUTPUT_SCHEMA_FAILED");
    assert_eq!(error.details.as_deref(), Some("first\nsecond"));
}

#[test]
fn extraction_fallbacks_to_raw_values_and_reports_invalid_json() {
    assert_eq!(
        extract_json("  [true, null]  ").unwrap(),
        json!([true, null])
    );
    assert_eq!(
        extract_json("prose {\"nested\":{\"x\":\"} braces\"}} tail").unwrap(),
        json!({"nested":{"x":"} braces"}})
    );
    assert_eq!(extract_json("  \"scalar\"  ").unwrap(), json!("scalar"));
    assert!(extract_json("{invalid").is_err());
}

#[test]
fn schema_io_error_kinds_map_to_public_codes() {
    let dir = tempfile::tempdir().unwrap();
    let denied = dir.path().join("denied.json");
    std::fs::write(&denied, "{}").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o0)).unwrap();
    let expected = if unsafe { libc::geteuid() } == 0 {
        "INVALID_OUTPUT_SCHEMA"
    } else {
        "EACCES"
    };
    let error = Schema::load(denied.to_str().unwrap()).err().unwrap();
    assert_eq!(error.code, expected);
    std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o644)).unwrap();

    let too_long = "x".repeat(5000);
    assert_eq!(
        Schema::load(&too_long).err().unwrap().code,
        "INVALID_OUTPUT_SCHEMA"
    );
}

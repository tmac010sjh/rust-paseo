#[path = "support/structured_contract_support.rs"]
mod support;
use paseo_cli::structured::Schema;
use serde_json::{Value, json};

#[test]
fn structured_extraction_validation_and_bounded_retries_match_golden_vectors() {
    let cases: Value =
        serde_json::from_str(include_str!("fixtures/structured_vectors.json")).unwrap();
    let expected = json!(
        cases
            .as_array()
            .unwrap()
            .iter()
            .map(|case| {
                let mut result = json!({"name":case["name"], "attempts":case["attempts"]});
                if case["failed"] == true {
                    result["failed"] = json!(true);
                } else {
                    result["value"] = case["value"].clone();
                }
                result
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(support::structured_cases(&cases), expected);
}

#[test]
fn workspace_modes_match_official_sources_and_reject_conflicting_options() {
    let cases: Value =
        serde_json::from_str(include_str!("fixtures/worktree_vectors.json")).unwrap();
    let expected = json!(
        cases
            .as_array()
            .unwrap()
            .iter()
            .map(|case| {
                let mut result = json!({"name":case["name"]});
                let key = if case.get("code").is_some() {
                    "code"
                } else {
                    "source"
                };
                result[key] = case[key].clone();
                result
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(support::worktree_cases(&cases), expected);
}

#[test]
fn schema_files_require_objects_and_do_not_retrieve_external_refs() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("schema.json");
    for value in [json!(false), json!([]), json!(3)] {
        std::fs::write(&path, value.to_string()).unwrap();
        let error = Schema::load(path.to_str().unwrap()).err().unwrap();
        assert_eq!(error.code, "INVALID_OUTPUT_SCHEMA");
        assert_eq!(error.message, "Output schema must be a JSON object");
    }
    for schema in [
        r#"{"$ref":"file:///nonexistent.json"}"#,
        r#"{"$ref":"https://example.invalid/schema"}"#,
    ] {
        assert_eq!(
            Schema::load(schema).err().unwrap().code,
            "INVALID_OUTPUT_SCHEMA"
        );
    }
    assert_eq!(
        Schema::load(home.path().join("missing").to_str().unwrap())
            .err()
            .unwrap()
            .code,
        "ENOENT"
    );
    let schema = Schema::load(r#"{"type":"integer"}"#).unwrap();
    assert_eq!(
        schema.prompt("  question \n"),
        "question\n\nYou must respond with JSON only that matches this JSON Schema:\n{\n  \"type\": \"integer\"\n}"
    );
}

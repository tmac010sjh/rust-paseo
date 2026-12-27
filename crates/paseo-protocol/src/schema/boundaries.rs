use super::*;
use serde_json::json;

#[test]
fn parser_limits_preserve_the_property_path() {
    let err = normalize_named("NotInSchema", Value::Null).unwrap_err();
    assert_eq!(err, error("$", "unknown schema name"));
    let nodes = &table().nodes;
    // Isolate the recursion guard without constructing a different schema.
    let string = nodes
        .iter()
        .position(|n| n.kind == Kind::String && n.checks.is_empty())
        .unwrap();
    assert_eq!(
        parse(string, Some(json!("")), "$.name", 128),
        Ok(Some(json!("")))
    );
    assert_eq!(
        parse(string, Some(json!("")), "$.name", 129),
        Err(error("$.name", "schema nesting limit exceeded"))
    );
    assert!(literal_tag(string, "type").is_none());
}

#[test]
fn omitted_undefined_and_capabilities_remain_absent() {
    let nodes = &table().nodes;
    let undefined = nodes
        .iter()
        .position(|n| n.kind == Kind::Undefined)
        .unwrap();
    assert_eq!(parse(undefined, None, "$.provider", 0), Ok(None));
    assert_eq!(
        parse(undefined, Some(Value::Null), "$.provider", 0),
        Err(error("$.provider", "value is not permitted"))
    );
    let caps = nodes
        .iter()
        .position(|n| n.transform == "capabilities")
        .unwrap();
    assert_eq!(parse(caps, None, "$.capabilities", 0), Ok(None));
}

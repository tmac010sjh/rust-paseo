use super::*;
use crate::{
    CliError,
    args::{Format, GlobalArgs},
};
use serde_json::json;

fn args(format: Format) -> GlobalArgs {
    GlobalArgs {
        format,
        ..Default::default()
    }
}

#[test]
fn render_prioritizes_quiet_and_supports_json_yaml_and_table() {
    let output = CommandOutput {
        data: json!([{"id":"a","name":"中文\nvalue"},{"id":"b"}]),
        quiet_ids: vec!["a".into(), "b".into()],
        columns: vec![
            Column {
                header: "ID",
                field: "id",
            },
            Column {
                header: "NAME",
                field: "name",
            },
        ],
    };
    let quiet = GlobalArgs {
        quiet: true,
        format: Format::Json,
        ..Default::default()
    };
    assert_eq!(output.render(&quiet), "a\nb");
    let json_text = output.render(&args(Format::Json));
    assert_eq!(
        serde_json::from_str::<Value>(&json_text).unwrap(),
        output.data
    );
    let yaml_text = output.render(&args(Format::Yaml));
    assert!(yaml_text.contains("\"name\": \"中文\\nvalue\""));
    let table = output.render(&args(Format::Table));
    assert!(table.starts_with("ID"));
    assert!(table.contains("\\n"));
    assert!(table.contains("-"));
    let no_headers = GlobalArgs {
        no_headers: true,
        ..args(Format::Table)
    };
    assert!(!output.render(&no_headers).starts_with("ID"));
}

#[test]
fn render_error_escapes_control_text_and_serializes_details() {
    let error = CliError::new("BAD", "line\n\u{1b}[31m");
    assert_eq!(
        render_error(&error, Format::Table),
        "Error: line\\n\\u{1b}[31m"
    );
    let mut detailed = error.clone();
    detailed.details = Some("detail\ttext".into());
    assert_eq!(
        render_error(&detailed, Format::Table),
        "Error: line\\n\\u{1b}[31m\ndetail\\ttext"
    );
    let json_value: Value = serde_json::from_str(&render_error(&detailed, Format::Json)).unwrap();
    assert_eq!(json_value["error"]["code"], "BAD");
    let yaml_error = render_error(&detailed, Format::Yaml);
    assert!(yaml_error.contains("\"code\": \"BAD\""));
    assert!(yaml_error.contains("\"details\": \"detail\\ttext\""));
}

#[test]
fn yaml_emits_scalars_empty_containers_and_nested_block_values() {
    assert_eq!(yaml(&Value::Null), "null");
    assert_eq!(yaml(&json!(true)), "true");
    assert_eq!(yaml(&json!({})), "{}");
    assert_eq!(yaml(&json!([])), "[]");
    assert_eq!(
        yaml(
            &json!({"ambiguous":"true","empty":[],"nested":{"bool":true,"items":[1,{"x":"y"}],"nil":null}})
        ),
        "\"ambiguous\": \"true\"\n\"empty\": []\n\"nested\":\n  \"bool\": true\n  \"items\":\n    - 1\n    -\n      \"x\": \"y\"\n  \"nil\": null"
    );
}

#[test]
fn table_handles_object_array_scalar_missing_fields_and_unicode_widths() {
    assert_eq!(
        table(&json!({"b":"two\nlines","a":1}), &[], false),
        "b: two\\nlines\na: 1"
    );
    assert_eq!(table(&json!(["x", 2, null]), &[], false), "x\n2\nnull");
    assert_eq!(table(&json!("value\n"), &[], false), "value\\n");
    let columns = [
        Column {
            header: "H",
            field: "field",
        },
        Column {
            header: "中文",
            field: "other",
        },
    ];
    assert_eq!(table(&json!({"field":"x"}), &columns, true), "x  -");
    assert_eq!(table(&json!([]), &columns, false), "H  中文");
    assert_eq!(cell(&json!("\t")), "\\t");
    assert_eq!(cell(&json!(false)), "false");
    assert_eq!(printable("a\r\n\u{7}"), "a\\r\\n\\u{7}");
}

#[test]
fn nested_empty_containers_stay_inline_and_strings_keep_their_type() {
    assert_eq!(
        yaml(&json!({"items":[{},[],{"nested":{}},"null",null]})),
        "\"items\":\n  - {}\n  - []\n  -\n    \"nested\": {}\n  - \"null\"\n  - null"
    );
}

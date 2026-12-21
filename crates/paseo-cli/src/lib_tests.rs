use super::*;
use crate::args::PromptArgs;

fn prompt(
    argument: Option<&str>,
    option: Option<&str>,
    file: Option<std::path::PathBuf>,
) -> PromptArgs {
    PromptArgs {
        prompt_argument: argument.map(str::to_owned),
        prompt: option.map(str::to_owned),
        prompt_file: file,
    }
}

#[test]
fn cli_error_has_stable_display_and_json_shape() {
    let plain = CliError::new("E_TEST", "message");
    assert_eq!(plain.to_string(), "E_TEST: message");
    assert_eq!(
        serde_json::to_value(&plain).unwrap(),
        serde_json::json!({"code":"E_TEST","message":"message"})
    );
    let mut detailed = CliError::new("E_TEST", "message");
    detailed.details = Some("details".into());
    assert!(detailed.to_string().contains("message"));
    assert_eq!(
        serde_json::to_value(&detailed).unwrap()["details"],
        "details"
    );
}

#[test]
fn prompt_sources_choose_argument_then_option_and_read_utf8_files() {
    assert_eq!(
        read_prompt(&prompt(Some("argument"), Some("option"), None)).unwrap(),
        "argument"
    );
    assert_eq!(
        read_prompt(&prompt(None, Some(" option "), None)).unwrap(),
        " option "
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("prompt.txt");
    std::fs::write(&path, "中文\n  ").unwrap();
    assert_eq!(
        read_prompt(&prompt(None, None, Some(path))).unwrap(),
        "中文\n  "
    );
}

#[test]
fn prompt_sources_report_missing_empty_and_invalid_files() {
    assert_eq!(
        read_prompt(&prompt(None, None, None)).unwrap_err().code,
        "MISSING_PROMPT"
    );
    assert_eq!(
        read_prompt(&prompt(Some(" \n"), None, None))
            .unwrap_err()
            .code,
        "MISSING_PROMPT"
    );
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing");
    assert_eq!(
        read_prompt(&prompt(None, None, Some(missing)))
            .unwrap_err()
            .code,
        "PROMPT_FILE_READ_ERROR"
    );
    let invalid = dir.path().join("invalid");
    std::fs::write(&invalid, [0xff, 0xfe]).unwrap();
    let error = read_prompt(&prompt(None, None, Some(invalid))).unwrap_err();
    assert_eq!(error.code, "PROMPT_FILE_READ_ERROR");
}

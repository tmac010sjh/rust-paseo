//! Presentation specific to the terminal and workspace script schemas.
use super::{CliError, Format, GlobalArgs, Result, data_output};
use serde_json::Value;
use std::io::{IsTerminal, Write};

type Column = (&'static str, &'static str, usize);

pub(super) const TERMINALS: &[Column] = &[
    ("ID", "id", 8),
    ("NAME", "name", 24),
    ("CWD", "cwd", 48),
    ("WORKSPACE", "workspaceId", 24),
];
pub(super) const KILL: &[Column] = &[("ID", "terminalId", 8), ("SUCCESS", "success", 8)];
pub(super) const SCRIPTS: &[Column] = &[
    ("NAME", "scriptName", 20),
    ("TYPE", "type", 9),
    ("LIFECYCLE", "lifecycle", 10),
    ("HEALTH", "health", 10),
    ("PORT", "port", 7),
    ("LOCAL URL", "local", 24),
    ("TUNNEL", "url", 42),
    ("TERMINAL", "terminalId", 12),
];
pub(super) const LEGACY_SCRIPTS: &[Column] = &[
    ("NAME", "scriptName", 20),
    ("TYPE", "type", 9),
    ("LIFECYCLE", "lifecycle", 10),
    ("HEALTH", "health", 10),
    ("PORT", "port", 7),
    ("PROXY URL", "proxyUrl", 42),
    ("TERMINAL", "terminalId", 12),
];

fn table(data: &Value, columns: &[Column], headers: bool, bold: bool) -> String {
    let rows = match data {
        Value::Array(items) => items.as_slice(),
        row => std::slice::from_ref(row),
    };
    if rows.is_empty() {
        return String::new();
    }
    let mut cells = Vec::with_capacity(rows.len() + usize::from(headers));
    if headers {
        cells.push(columns.iter().map(|c| c.0.to_owned()).collect::<Vec<_>>());
    }
    for row in rows {
        cells.push(
            columns
                .iter()
                .map(|c| crate::output::cell(&row[c.1]))
                .collect(),
        );
    }
    // JS pads to the longest UTF-16 string or the column minimum, even
    // for the last field. Preserve the shared renderer's control escaping.
    let mut widths: Vec<_> = columns.iter().map(|c| c.2).collect();
    for row in &cells {
        for (width, value) in widths.iter_mut().zip(row) {
            *width = (*width).max(value.encode_utf16().count());
        }
    }
    let mut out = String::new();
    for (i, row) in cells.iter().enumerate() {
        let style = i == 0 && headers && bold;
        if style {
            out.push_str("\x1b[1m");
        }
        for (j, (width, value)) in widths.iter().zip(row).enumerate() {
            if j != 0 {
                out.push_str("  ");
            }
            out.push_str(value);
            out.extend(std::iter::repeat_n(
                ' ',
                width - value.encode_utf16().count(),
            ));
        }
        if style {
            out.push_str("\x1b[22m");
        }
        out.push('\n');
    }
    out
}

fn scalar(value: &Value) -> String {
    let Some(s) = value.as_str() else {
        return value.to_string();
    };
    let number = s.trim_start_matches(['-', '+']);
    let quote = s.is_empty()
        || s.trim() != s
        || s.chars().any(char::is_control)
        || s.starts_with([
            '#', '[', ']', '{', '}', ',', '&', '*', '!', '|', '>', '\'', '"', '%', '@', '`',
        ])
        || s.ends_with(':')
        || s.contains(": ")
        || s.contains(" #")
        || matches!(s, "-" | "?" | "~" | "---" | "...")
        || s.starts_with("- ")
        || s.starts_with("? ")
        || matches!(
            number.to_ascii_lowercase().as_str(),
            "true" | "false" | "null" | ".nan" | ".inf"
        )
        || number.parse::<f64>().is_ok()
        || number.starts_with("0x")
        || number.starts_with("0o");
    if !quote {
        return s.to_owned();
    }
    if s.contains('"') && !s.contains('\'') && !s.chars().any(char::is_control) {
        return format!("'{s}'");
    }
    value.to_string()
}

// Terminal rows have schema-defined keys. Sequences of objects put their
// first field on the dash line, including script rows with nested tunnels.
fn yaml(value: &Value, depth: usize, out: &mut String) {
    let pad = " ".repeat(depth);
    match value {
        Value::Object(map) if !map.is_empty() => {
            for (i, (key, child)) in map.iter().enumerate() {
                if i > 0 {
                    out.push_str(&pad);
                }
                out.push_str(&scalar(&Value::String(key.clone())));
                out.push(':');
                if matches!(child, Value::Array(v) if !v.is_empty())
                    || matches!(child, Value::Object(v) if !v.is_empty())
                {
                    out.push('\n');
                    out.push_str(&pad);
                    out.push_str("  ");
                } else {
                    out.push(' ');
                }
                yaml(child, depth + 2, out);
            }
        }
        Value::Array(rows) if !rows.is_empty() => {
            for (i, row) in rows.iter().enumerate() {
                if i > 0 {
                    out.push_str(&pad);
                }
                out.push_str("- ");
                yaml(row, depth + 2, out);
            }
        }
        _ => {
            out.push_str(&scalar(value));
            out.push('\n');
        }
    }
}

pub(super) fn emit(
    data: Value,
    ids: Vec<String>,
    columns: &[Column],
    args: &GlobalArgs,
) -> Result<()> {
    let mut text = String::new();
    if args.quiet || args.effective_format() == Format::Json {
        return data_output(data, ids, &[], args);
    }
    if args.effective_format() == Format::Yaml {
        yaml(&data, 0, &mut text);
        text.push('\n');
    } else {
        let bold = !args.no_color
            && std::io::stdout().is_terminal()
            && std::env::var_os("NO_COLOR").is_none()
            && std::env::var("TERM").as_deref() != Ok("dumb");
        text = table(&data, columns, !args.no_headers, bold);
    }
    std::io::stdout()
        .lock()
        .write_all(text.as_bytes())
        .map_err(|_| CliError::new("OUTPUT_FAILED", "Cannot write output"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn table_preserves_padding_and_escapes_controls() {
        let columns = &[("ID", "id", 4), ("NAME", "name", 4)];
        let data = json!([{"id":"hello","name":"中文"},{"id":"b","name":"🚩"}]);
        assert_eq!(
            table(&data, columns, true, false),
            "ID     NAME\nhello  中文  \nb      🚩  \n"
        );
        assert_eq!(table(&json!([]), columns, true, true), "");
        assert!(!table(&json!({"id":"x","name":"\x1b"}), columns, false, false).contains('\x1b'));
    }

    #[test]
    fn yaml_preserves_string_types_and_nested_status() {
        let mut text = String::new();
        yaml(
            &json!([{"name":"中文","tunnel":{"url":"http://localhost:80"},"port":null},{"name":"false","lines":["", "42", "a: b"]}]),
            0,
            &mut text,
        );
        assert_eq!(
            text,
            "- name: 中文\n  tunnel:\n    url: http://localhost:80\n  port: null\n- name: \"false\"\n  lines:\n    - \"\"\n    - \"42\"\n    - \"a: b\"\n"
        );
    }
}

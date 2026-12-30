//! Rendering is separate from command execution and never decorates JSON output.
use crate::{
    CliError,
    args::{Format, GlobalArgs},
};
use serde_json::{Value, json};
use std::fmt::Write;

#[derive(Clone, Copy)]
pub struct Column<'a> {
    pub header: &'a str,
    pub field: &'a str,
}

pub struct CommandOutput<'a> {
    pub data: Value,
    pub quiet_ids: Vec<String>,
    pub columns: Vec<Column<'a>>,
}

impl CommandOutput<'_> {
    pub fn render(&self, args: &GlobalArgs) -> String {
        if args.quiet {
            return self.quiet_ids.join("\n");
        }
        match args.effective_format() {
            Format::Json => {
                serde_json::to_string_pretty(&self.data).expect("JSON Value serializes")
            }
            Format::Yaml => yaml(&self.data),
            Format::Table => table(&self.data, &self.columns, args.no_headers),
        }
    }
}

pub fn render_error(error: &CliError, format: Format) -> String {
    match format {
        Format::Json => {
            serde_json::to_string_pretty(&json!({"error": error})).expect("error serializes")
        }
        Format::Yaml => yaml(&json!({"error": error})),
        Format::Table => {
            let mut message = format!("Error: {}", printable(&error.message));
            if let Some(details) = &error.details {
                write!(message, "\n{}", printable(details)).unwrap();
            }
            message
        }
    }
}

/// Quoted JSON scalars are valid YAML 1.2 scalars, including ambiguous strings.
/// Containers use block notation so this remains readable as a YAML document.
pub fn yaml(value: &Value) -> String {
    fn container(v: &Value) -> bool {
        matches!(v, Value::Array(a) if !a.is_empty())
            || matches!(v, Value::Object(o) if !o.is_empty())
    }
    fn emit(value: &Value, indent: usize, out: &mut String) {
        let pad = " ".repeat(indent);
        match value {
            Value::Object(map) if !map.is_empty() => {
                for (key, value) in map {
                    write!(out, "{pad}{}:", serde_json::to_string(key).unwrap()).unwrap();
                    if container(value) {
                        out.push('\n');
                        emit(value, indent + 2, out);
                    } else {
                        writeln!(out, " {value}").unwrap();
                    }
                }
            }
            Value::Array(items) if !items.is_empty() => {
                for value in items {
                    write!(out, "{pad}-").unwrap();
                    if container(value) {
                        out.push('\n');
                        emit(value, indent + 2, out);
                    } else {
                        writeln!(out, " {value}").unwrap();
                    }
                }
            }
            _ => {
                writeln!(out, "{pad}{value}").unwrap();
            }
        }
    }
    let mut out = String::new();
    emit(value, 0, &mut out);
    out.pop(); // exactly one terminal newline is added by the caller
    out
}

fn printable(value: &str) -> String {
    value
        .chars()
        .flat_map(|c| {
            if c.is_control() {
                c.escape_default().collect::<Vec<_>>()
            } else {
                vec![c]
            }
        })
        .collect()
}

pub(crate) fn cell(value: &Value) -> String {
    match value {
        Value::String(s) => printable(s),
        _ => value.to_string(),
    }
}

fn table(data: &Value, columns: &[Column<'_>], no_headers: bool) -> String {
    if columns.is_empty() {
        return match data {
            Value::Object(map) => map
                .iter()
                .map(|(k, v)| format!("{}: {}", printable(k), cell(v)))
                .collect::<Vec<_>>()
                .join("\n"),
            Value::Array(items) => items.iter().map(cell).collect::<Vec<_>>().join("\n"),
            _ => cell(data),
        };
    }
    let rows: Vec<&Value> = match data {
        Value::Array(items) => items.iter().collect(),
        other => vec![other],
    };
    let mut cells: Vec<Vec<String>> = Vec::new();
    if !no_headers {
        cells.push(columns.iter().map(|c| c.header.to_owned()).collect());
    }
    for row in rows {
        cells.push(
            columns
                .iter()
                .map(|c| row.get(c.field).map(cell).unwrap_or_else(|| "-".into()))
                .collect(),
        );
    }
    let mut widths = vec![0; columns.len()];
    for row in &cells {
        for (i, text) in row.iter().enumerate() {
            widths[i] = widths[i].max(text.chars().count());
        }
    }
    cells
        .into_iter()
        .map(|row| {
            let mut line = String::new();
            for (i, text) in row.iter().enumerate() {
                line.push_str(text);
                if i + 1 < row.len() {
                    line.push_str(&" ".repeat(widths[i] - text.chars().count() + 2));
                }
            }
            line
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
#[path = "output_tests.rs"]
mod output_tests;

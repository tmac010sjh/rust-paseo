//! Released Claude Search/Fetch child card schemas and mapping (compat PRD §66).
//! Pure timeline presentation; no search, fetch or other tool execution.
use crate::{
    claude_children::is_space,
    contract::{ProviderError, Result},
};
use serde_json::{Value, json};

fn strings(value: &Value) -> bool {
    value
        .as_array()
        .is_some_and(|values| values.iter().all(Value::is_string))
}
fn number(value: &Value) -> bool {
    value.is_number()
}
fn integer(value: &Value, nonnegative: bool) -> bool {
    value.as_f64().is_some_and(|n| {
        n.fract() == 0.0 && n.abs() <= 9_007_199_254_740_991.0 && (!nonnegative || n >= 0.0)
    })
}
fn optional(value: &Value, fields: &[&str], predicate: fn(&Value) -> bool) -> bool {
    fields
        .iter()
        .all(|field| value.get(field).is_none_or(predicate))
}
fn grep_output(output: &Value) -> Option<Value> {
    let valid = output.is_object()
        && integer(&output["numFiles"], true)
        && strings(&output["filenames"])
        && optional(output, &["content"], Value::is_string)
        && optional(
            output,
            &["numLines", "numMatches", "appliedLimit", "appliedOffset"],
            |v| integer(v, true),
        )
        && output
            .get("mode")
            .is_none_or(|v| matches!(v.as_str(), Some("content" | "files_with_matches" | "count")));
    if valid {
        Some(output.clone())
    } else {
        output["output"]
            .as_str()
            .map(|s| json!({"numFiles":0,"filenames":[],"content":s}))
    }
}
fn glob_output(output: &Value) -> bool {
    output.is_object()
        && number(&output["durationMs"])
        && integer(&output["numFiles"], true)
        && strings(&output["filenames"])
        && output["truncated"].is_boolean()
}
fn web_output(output: &Value) -> bool {
    output.is_object()
        && output["query"].is_string()
        && number(&output["durationSeconds"])
        && output["results"].as_array().is_some_and(|entries| {
            entries.iter().all(|entry| {
                entry.is_string()
                    || (entry.is_object()
                        && entry["tool_use_id"].is_string()
                        && entry["content"].as_array().is_some_and(|hits| {
                            hits.iter().all(|hit| {
                                hit.is_object()
                                    && hit["title"].is_string()
                                    && hit["url"].is_string()
                            })
                        }))
            })
        })
}
fn copy(detail: &mut Value, output: &Value, fields: &[&str]) {
    for field in fields {
        if let Some(value) = output.get(field) {
            detail[*field] = value.clone();
        }
    }
}
fn nonempty(value: &Value) -> bool {
    value.as_str().is_some_and(|s| !s.is_empty())
}
fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(v) => *v,
        Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}
fn coercion_error() -> ProviderError {
    ProviderError::Protocol("Claude child search length cannot become a primitive".into())
}
fn array_string(value: &Value) -> Result<String> {
    // Array numeric coercion uses join, including null/undefined empty elements.
    Ok(match value {
        Value::Null => String::new(),
        Value::String(value) => value.clone(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => ryu_js::Buffer::new()
            .format(value.as_f64().expect("finite JSON number"))
            .into(),
        Value::Array(values) => values
            .iter()
            .map(array_string)
            .collect::<Result<Vec<_>>>()?
            .join(","),
        Value::Object(fields) => {
            if fields.contains_key("toString") {
                return Err(coercion_error());
            }
            "[object Object]".into()
        }
    })
}
fn positive_string(value: &str) -> bool {
    let value = value.trim_matches(is_space);
    if matches!(value, "Infinity" | "+Infinity") {
        return true;
    }
    for (prefix, radix) in [("0x", 16), ("0o", 8), ("0b", 2)] {
        if value
            .get(..2)
            .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
        {
            let digits = &value[2..];
            return !digits.is_empty()
                && digits.chars().all(|c| c.is_digit(radix))
                && digits.chars().any(|c| c != '0');
        }
    }
    // Rust accepts inf and other spellings that Number() rejects. Validate the
    // ECMAScript decimal grammar before parsing (including overflow/underflow).
    let bytes = value.as_bytes();
    let mut i = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    let start = i;
    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
        i += 1;
    }
    let mut digits = i - start;
    if bytes.get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        digits += i - start;
    }
    if digits == 0 {
        return false;
    }
    if matches!(bytes.get(i), Some(b'e' | b'E')) {
        i += 1;
        i += usize::from(matches!(bytes.get(i), Some(b'+' | b'-')));
        let start = i;
        while bytes.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        if i == start {
            return false;
        }
    }
    i == bytes.len() && value.parse::<f64>().is_ok_and(|n| n > 0.0)
}
fn positive_length(value: &Value) -> Result<bool> {
    Ok(match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64().is_some_and(|n| n > 0.0),
        Value::String(value) => positive_string(value),
        Value::Array(_) | Value::Object(_) => positive_string(&array_string(value)?),
    })
}
fn search_fields(detail: &mut Value, output: &Value) -> Result<()> {
    // Published classification tests passthrough field presence, not the selected
    // schema branch. Preserve that priority rather than reclassifying by tool name.
    if output.get("truncated").is_some() || output.get("filenames").is_some() {
        let filenames = &output["filenames"];
        if filenames.is_null() {
            // The released mapper throws on filenames.length. Refuse the frame
            // transactionally instead of inventing a success or poisoning dedup.
            return Err(ProviderError::Protocol(
                "Claude child search output has no filenames".into(),
            ));
        }
        let has_files = match filenames {
            Value::Array(values) => !values.is_empty(),
            Value::String(value) => !value.is_empty(),
            _ => positive_length(&filenames["length"])?,
        };
        if has_files {
            detail["filePaths"] = filenames.clone();
        }
        copy(detail, output, &["numFiles"]);
        if output.get("truncated").is_some() {
            copy(detail, output, &["durationMs", "truncated"]);
        } else {
            if truthy(&output["content"]) {
                detail["content"] = output["content"].clone();
            }
            copy(detail, output, &["numMatches"]);
            if truthy(&output["mode"]) {
                detail["mode"] = output["mode"].clone();
            }
        }
    } else if let Some(entries) = output["results"].as_array() {
        let mut hits = Vec::new();
        let mut annotations = Vec::new();
        for entry in entries {
            if entry.is_string() {
                annotations.push(entry.clone());
            } else if let Some(content) = entry["content"].as_array() {
                hits.extend(content.iter().cloned());
            }
        }
        if !hits.is_empty() {
            detail["webResults"] = json!(hits);
        }
        if !annotations.is_empty() {
            detail["annotations"] = json!(annotations);
        }
        copy(detail, output, &["durationSeconds"]);
    }
    Ok(())
}
fn search(name: &str, input: &Value, output: &Value) -> Result<Option<Value>> {
    let query = ["query", "q", "pattern"]
        .iter()
        .find_map(|field| input[field].as_str());
    if !input.is_null() && query.is_none() {
        return Ok(None);
    }
    let (tool_name, parsed) = match name {
        "search" => ("search", Value::Null), // Released generic search ignores output entirely.
        "Grep" | "grep" => (
            "grep",
            if output.is_null() {
                Value::Null
            } else if let Some(v) = grep_output(output) {
                v
            } else {
                return Ok(None);
            },
        ),
        "Glob" | "glob" => (
            "glob",
            if output.is_null() || glob_output(output) {
                output.clone()
            } else {
                return Ok(None);
            },
        ),
        _ => (
            "web_search",
            if output.is_null() || web_output(output) {
                output.clone()
            } else {
                return Ok(None);
            },
        ),
    };
    if !query.is_some_and(|s| !s.is_empty()) {
        return Ok((input.is_null() && parsed.is_null())
            .then(|| json!({"type":"search","query":"","toolName":tool_name})));
    }
    let mut detail = json!({"type":"search","query":query,"toolName":tool_name});
    search_fields(&mut detail, &parsed)?;
    Ok(Some(detail))
}
fn fetch(input: &Value, output: &Value) -> Option<Value> {
    if !input.is_null()
        && (!input.is_object()
            || !input["url"].is_string()
            || !optional(input, &["prompt"], Value::is_string))
    {
        return None;
    }
    if !output.is_null()
        && (!output.is_object()
            || !integer(&output["bytes"], true)
            || !integer(&output["code"], false)
            || !output["codeText"].is_string()
            || !output["result"].is_string()
            || !number(&output["durationMs"])
            || !output["url"].is_string())
    {
        return None;
    }
    let url = input["url"].as_str().or_else(|| output["url"].as_str());
    if !url.is_some_and(|s| !s.is_empty()) {
        return (input.is_null() && output.is_null()).then(|| json!({"type":"fetch","url":""}));
    }
    let mut detail = json!({"type":"fetch","url":url});
    if nonempty(&input["prompt"]) {
        detail["prompt"] = input["prompt"].clone();
    }
    for field in ["result", "codeText"] {
        if nonempty(&output[field]) {
            detail[field] = output[field].clone();
        }
    }
    copy(&mut detail, output, &["code", "bytes", "durationMs"]);
    Some(detail)
}

pub(super) fn supports(name: &str) -> bool {
    matches!(
        name,
        "WebSearch"
            | "web_search"
            | "search"
            | "Grep"
            | "grep"
            | "Glob"
            | "glob"
            | "WebFetch"
            | "web_fetch"
            | "WebFetchTool"
            | "web_fetch_tool"
            | "webfetch"
    )
}

pub(super) fn map(name: &str, input: &Value, output: &Value) -> Result<Option<Value>> {
    match name {
        "WebSearch" | "web_search" | "search" | "Grep" | "grep" | "Glob" | "glob" => {
            search(name, input, output)
        }
        "WebFetch" | "web_fetch" | "WebFetchTool" | "web_fetch_tool" | "webfetch" => {
            Ok(fetch(input, output))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
#[path = "claude_child_search_tests.rs"]
mod boundary_tests;

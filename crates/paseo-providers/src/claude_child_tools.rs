//! Child tool cards. Read/write/shell and lossless unknown/MCP mapping (compat PRD §64).
//! Other specialized detail branches remain gated with the full subagent capability.
use crate::claude_children::{is_space, text, trim};
use serde_json::{Value, json};

fn nonempty(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| !s.is_empty())
}
fn optional_fields(value: &Value, strings: &[&str], numbers: &[&str]) -> bool {
    value.is_object()
        && strings
            .iter()
            .all(|key| value.get(key).is_none_or(Value::is_string))
        && numbers
            .iter()
            .all(|key| value.get(key).is_none_or(Value::is_number))
}
fn unknown(input: &Value, output: &Value) -> Value {
    json!({"type":"unknown","input":input,"output":output})
}
fn flatten(value: &Value) -> Option<String> {
    if let Some(value) = nonempty(value) {
        return Some(value.into());
    }
    if let Some(parts) = value.as_array() {
        let parts: Vec<_> = parts
            .iter()
            .filter_map(|part| {
                ["text", "content", "output"]
                    .iter()
                    .find_map(|key| nonempty(&part[key]).map(str::to_owned))
            })
            .collect();
        return (!parts.is_empty()).then(|| parts.join("\n"));
    }
    ["text", "content", "output"]
        .iter()
        .find_map(|key| nonempty(&value[key]).map(str::to_owned))
}
fn gutter(content: &str) -> Option<(String, u64)> {
    let normalized = content.replace("\r\n", "\n");
    let mut stripped = Vec::new();
    let (mut start, mut previous, mut nonempty, mut matched) = (None, None, 0, 0);
    for line in normalized.split('\n') {
        if line.is_empty() {
            stripped.push(line);
            continue;
        }
        nonempty += 1;
        let parsed = line.split_once('\t').and_then(|(number, body)| {
            let number = number.trim_start_matches(is_space);
            (!number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
                .then(|| number.parse::<u64>().ok().map(|n| (n, body)))
                .flatten()
        });
        if let Some((number, body)) = parsed {
            if previous.is_some_and(|n: u64| n.checked_add(1) != Some(number)) {
                return None;
            }
            start.get_or_insert(number);
            previous = Some(number);
            matched += 1;
            stripped.push(body);
        } else {
            start?;
            stripped.push(line);
        }
    }
    if matched * 2 >= nonempty {
        Some((stripped.join("\n"), start?))
    } else {
        None
    }
}
fn read_detail(input: &Value, output: &Value) -> Option<Value> {
    let valid_input = input.is_null() || optional_fields(input, &[], &["offset", "limit"]);
    if !valid_input {
        return None;
    }
    let path = ["path", "file_path", "filePath"]
        .iter()
        .find_map(|key| input[key].as_str());
    if !input.is_null() && path.is_none() {
        return None;
    }
    let Some(path) = path.map(trim).filter(|s| !s.is_empty()) else {
        return (input.is_null() && output.is_null()).then(|| json!({"type":"read","filePath":""}));
    };
    let content = flatten(output).or_else(|| {
        ["data", "structuredContent", "structured_content"]
            .iter()
            .find_map(|key| flatten(&output[key]))
    });
    let stripped = content.as_deref().and_then(gutter);
    let mut detail = json!({"type":"read","filePath":path});
    if let Some(content) = stripped
        .as_ref()
        .map(|(content, _)| content)
        .or(content.as_ref())
        && !content.is_empty()
    {
        detail["content"] = json!(content);
    }
    if let Some(offset) = input
        .get("offset")
        .cloned()
        .or_else(|| stripped.map(|(_, n)| json!(n)))
    {
        detail["offset"] = offset;
    }
    if let Some(limit) = input.get("limit") {
        detail["limit"] = limit.clone();
    }
    Some(detail)
}
fn write_detail(input: &Value, output: &Value) -> Option<Value> {
    let content_keys = ["content", "new_content", "newContent"];
    let path_keys = ["path", "file_path", "filePath"];
    let input_path = path_keys.iter().find_map(|key| input[key].as_str());
    if !input.is_null() && (!optional_fields(input, &content_keys, &[]) || input_path.is_none()) {
        return None;
    }
    if !output.is_null() && !output.is_string() && !optional_fields(output, &content_keys, &[]) {
        return None;
    }
    let path = input_path
        .or_else(|| path_keys.iter().find_map(|key| output[key].as_str()))
        .map(trim)
        .filter(|s| !s.is_empty());
    let Some(path) = path else {
        return (input.is_null() && output.is_null())
            .then(|| json!({"type":"write","filePath":""}));
    };
    let mut detail = json!({"type":"write","filePath":path});
    if let Some(content) = [input, output]
        .into_iter()
        .find_map(|value| content_keys.iter().find_map(|key| nonempty(&value[key])))
    {
        detail["content"] = json!(content);
    }
    Some(detail)
}
fn shell_output(value: &str) -> Option<String> {
    if value.is_empty() {
        return None;
    }
    let normalized = value.replace("\r\n", "\n");
    let lines: Vec<_> = normalized.split('\n').collect();
    let headers: Vec<_> = lines
        .iter()
        .take(8)
        .map(|s| s.trim().to_lowercase())
        .collect();
    if !headers.first().is_some_and(|s| s.starts_with("chunk id:"))
        || !headers.iter().any(|s| s.starts_with("wall time:"))
        || !headers
            .iter()
            .any(|s| s.starts_with("process exited with code"))
    {
        return Some(value.into());
    }
    let body = if let Some(index) = lines.iter().position(|s| s.trim() == "Output:") {
        lines[index + 1..].join("\n")
    } else {
        let index = lines.iter().enumerate().skip(1).find_map(|(i, s)| {
            let s = s.trim().to_lowercase();
            (![
                "chunk id:",
                "wall time:",
                "process exited with code",
                "original token count:",
            ]
            .iter()
            .any(|prefix| s.starts_with(prefix)))
            .then_some(i)
        })?;
        lines[index..].join("\n")
    };
    (!body.is_empty()).then_some(body)
}
fn shell_detail(input: &Value, output: &Value) -> Option<Value> {
    if !input.is_null() && !optional_fields(input, &["cwd", "directory"], &[]) {
        return None;
    }
    if !output.is_null() && !output.is_string() && !output.is_object() {
        return None;
    }
    let command_value = input.get("command").or_else(|| input.get("cmd"));
    let command = command_value.and_then(|v| {
        if let Some(s) = nonempty(v) {
            Some(s.to_owned())
        } else {
            let tokens = v.as_array()?;
            if tokens.iter().any(|v| !v.is_string()) {
                return None;
            }
            let command = tokens.iter().filter_map(text).collect::<Vec<_>>().join(" ");
            (!command.is_empty()).then_some(command)
        }
    });
    if !input.is_null()
        && !command_value.is_some_and(|v| {
            v.is_string() || v.as_array().is_some_and(|a| a.iter().all(Value::is_string))
        })
    {
        return None;
    }
    let command = command.or_else(|| {
        nonempty(&output["command"])
            .or_else(|| nonempty(&output["result"]["command"]))
            .map(str::to_owned)
    });
    let Some(command) = command else {
        return (input.is_null() && output.is_null()).then(|| json!({"type":"shell","command":""}));
    };
    let mut detail = json!({"type":"shell","command":command});
    if let Some(cwd) = nonempty(&input["cwd"]).or_else(|| nonempty(&input["directory"])) {
        detail["cwd"] = json!(cwd);
    }
    let raw = nonempty(output).or_else(|| {
        [
            output,
            &output["structuredContent"],
            &output["structured_content"],
            &output["result"],
        ]
        .into_iter()
        .find_map(|v| {
            [
                "output",
                "text",
                "content",
                "aggregated_output",
                "aggregatedOutput",
            ]
            .iter()
            .find_map(|k| nonempty(&v[k]))
        })
    });
    if let Some(output) = raw.and_then(shell_output) {
        detail["output"] = json!(output);
    }
    if let Some(code) = [
        &output["exitCode"],
        &output["exit_code"],
        &output["metadata"]["exitCode"],
        &output["metadata"]["exit_code"],
    ]
    .into_iter()
    .find(|v| v.is_number())
    {
        detail["exitCode"] = code.clone();
    }
    Some(detail)
}

pub(super) fn map(
    name: &str,
    id: &str,
    input: &Value,
    output: &Value,
    error: Option<&Value>,
) -> Value {
    let name = trim(name);
    let mapper = match name {
        "Read" | "read" | "read_file" | "view_file" => {
            Some(read_detail as fn(&Value, &Value) -> Option<Value>)
        }
        "Write" | "write" | "write_file" | "create_file" => {
            Some(write_detail as fn(&Value, &Value) -> Option<Value>)
        }
        "Bash" | "bash" | "shell" | "exec_command" => {
            Some(shell_detail as fn(&Value, &Value) -> Option<Value>)
        }
        _ => None,
    };
    let detail = mapper
        .and_then(|f| {
            f(input, output).or_else(|| {
                (!input.is_null() && output.is_null())
                    .then(|| f(&Value::Null, output))
                    .flatten()
            })
        })
        .unwrap_or_else(|| unknown(input, output));
    let mut item = json!({"type":"tool_call","callId":id,"name":name,"detail":detail,
        "status":if error.is_some() {"failed"} else if output.is_null() {"running"} else {"completed"},"error":error});
    // Null tool_result output is still completed; the caller sets the final lifecycle explicitly.
    if let Some(qualified) = name.strip_prefix("mcp__")
        && let Some((server, tool)) = qualified.split_once("__")
        && !server.is_empty()
        && !tool.is_empty()
    {
        item["mcp"] = json!({"server":server,"tool":tool});
    }
    item
}

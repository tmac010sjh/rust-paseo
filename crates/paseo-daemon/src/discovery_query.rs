//! Released v0.21 discovery matching primitives. No filesystem reads or fuzzy ranking.
use serde_json::Value;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum MatchClass {
    Word,
    InsideWord,
    Scattered,
}
impl MatchClass {
    #[cfg(test)]
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Word => "word",
            Self::InsideWord => "inside-word",
            Self::Scattered => "scattered",
        }
    }
}

// ECMAScript WhiteSpace + LineTerminator, including BOM and excluding U+0085.
fn whitespace(ch: char) -> bool {
    matches!(ch, '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}
pub(crate) fn trim(value: &str) -> &str {
    value.trim_matches(whitespace)
}
fn word_char(unit: u16) -> bool {
    matches!(unit, 0x61..=0x7a | 0x30..=0x39)
}
fn token_class(token: &[u16], field: &str) -> Option<MatchClass> {
    let units: Vec<_> = field.encode_utf16().collect();
    let mut best = None;
    for (offset, found) in units.windows(token.len()).enumerate() {
        if found == token {
            if offset == 0 || !word_char(units[offset - 1]) {
                return Some(MatchClass::Word);
            }
            best = Some(MatchClass::InsideWord);
        }
    }
    if best.is_some() {
        return best;
    }
    let mut index = 0;
    for ch in field.chars() {
        if whitespace(ch) {
            index = 0;
            continue;
        }
        for unit in ch.encode_utf16(&mut [0; 2]).iter() {
            if token.get(index) == Some(unit) {
                index += 1;
                if index == token.len() {
                    return Some(MatchClass::Scattered);
                }
            }
        }
    }
    None
}

/// Each token chooses its best field; the loosest token determines the class.
/// Word matches include prefix/word-start, independently of offset or spread.
pub(crate) fn match_class(query: &str, fields: &[&str]) -> Option<MatchClass> {
    let fields: Vec<_> = fields.iter().map(|field| field.to_lowercase()).collect();
    let query = query.to_lowercase();
    let mut result = MatchClass::Word;
    for token in query.split(whitespace).filter(|token| !token.is_empty()) {
        let token: Vec<_> = token.encode_utf16().collect();
        let best = fields
            .iter()
            .filter_map(|field| token_class(&token, field))
            .min()?;
        result = result.max(best);
    }
    Some(result)
}

pub(crate) fn metadata_fields(metadata: &Value) -> Vec<String> {
    fn collect(value: &Value, depth: usize, fields: &mut Vec<String>) {
        if fields.len() == 64 || value.is_null() {
            return;
        }
        let text = match value {
            Value::String(value) => Some(trim(value).to_owned()),
            Value::Number(number) => Some({
                let number = number.as_f64().expect("finite JSON number");
                ryu_js::Buffer::new().format(number).to_owned()
            }),
            Value::Bool(_) => Some(value.to_string()),
            _ => None,
        };
        if let Some(text) = text {
            if !text.is_empty() {
                fields.push(text);
            }
            return;
        }
        if depth >= 2 {
            return;
        }
        match value {
            Value::Array(values) => {
                for value in values {
                    collect(value, depth + 1, fields);
                    if fields.len() == 64 {
                        break;
                    }
                }
            }
            Value::Object(values) => {
                for value in values.values() {
                    collect(value, depth + 1, fields);
                    if fields.len() == 64 {
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    let mut fields = Vec::new();
    if let Some(object) = metadata.as_object() {
        if let Some(issues) = object.get("issues") {
            collect(issues, 0, &mut fields);
        }
        for (key, value) in object {
            if key != "issues" {
                collect(value, 0, &mut fields);
            }
            if fields.len() == 64 {
                break;
            }
        }
    }
    fields
}

fn expanded_path(value: &str) -> PathBuf {
    let value = trim(value);
    let path = if value == "~" || value.starts_with("~/") {
        PathBuf::from(std::env::var_os("HOME").unwrap_or_default())
            .join(value.strip_prefix("~/").unwrap_or(""))
    } else {
        PathBuf::from(value)
    };
    let path = if path.is_absolute() {
        path
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };
    let mut result = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                result.pop();
            }
            Component::CurDir => {}
            _ => result.push(part.as_os_str()),
        }
    }
    result
}

pub(crate) fn cwd_matches(filter: Option<&str>, candidate: &str) -> bool {
    filter
        .filter(|value| !trim(value).is_empty())
        .is_none_or(|base| {
            let base = expanded_path(base);
            let candidate = expanded_path(candidate);
            Path::new(&candidate).starts_with(base)
        })
}

pub(crate) fn workspace_filter(
    id: &str,
    project_id: &str,
    cwd: &str,
    background: bool,
    fields: &[&str],
    filter: &Value,
) -> (bool, Option<MatchClass>) {
    let query = trim(filter["query"].as_str().unwrap_or(""));
    if background && filter["includeBackground"] != true && query != id {
        return (false, None);
    }
    if filter["projectId"].as_str().is_some_and(|value| {
        let value = trim(value);
        !value.is_empty() && value != project_id
    }) || !cwd_matches(filter["cwd"].as_str(), cwd)
    {
        return (false, None);
    }
    if query.is_empty() {
        (true, None)
    } else {
        let class = match_class(query, fields);
        (class.is_some(), class)
    }
}

pub(crate) fn workspace_record_match(
    ws: &Value,
    project: &Value,
    filter: &Value,
) -> (bool, Option<MatchClass>) {
    let text = |key| ws[key].as_str().unwrap_or("");
    let mut fields = vec![
        ws["title"]
            .as_str()
            .unwrap_or_else(|| text("displayName"))
            .to_owned(),
        text("title").to_owned(),
        text("branch").to_owned(),
        crate::directory_v021::display_name(project, "customName").to_owned(),
        text("projectId").to_owned(),
        text("cwd").to_owned(),
        text("workspaceId").to_owned(),
    ];
    if let Some(labels) = ws["labels"].as_array() {
        fields.extend(labels.iter().filter_map(Value::as_str).map(str::to_owned));
    }
    fields.extend(metadata_fields(&ws["metadata"]));
    let fields: Vec<_> = fields.iter().map(String::as_str).collect();
    workspace_filter(
        text("workspaceId"),
        text("projectId"),
        text("cwd"),
        ws["background"] == true,
        &fields,
        filter,
    )
}

pub(crate) fn agent_match_class(
    query: &str,
    agent: &Value,
    project: &Value,
    workspace: &Value,
) -> Option<MatchClass> {
    let model = agent["runtimeInfo"]["model"]
        .as_str()
        .or_else(|| agent["model"].as_str())
        .unwrap_or("");
    let provider = agent["provider"].as_str().unwrap_or("");
    let provider_model = if model.is_empty() {
        String::new()
    } else {
        format!("{provider}/{model}")
    };
    match_class(
        query,
        &[
            agent["title"].as_str().unwrap_or(""),
            agent["id"].as_str().unwrap_or(""),
            agent["cwd"].as_str().unwrap_or(""),
            project["workspaceName"]
                .as_str()
                .or_else(|| workspace["title"].as_str())
                .or_else(|| workspace["displayName"].as_str())
                .unwrap_or(""),
            project["checkout"]["currentBranch"]
                .as_str()
                .or_else(|| workspace["branch"].as_str())
                .unwrap_or(""),
            project["projectName"].as_str().unwrap_or(""),
            provider,
            model,
            &provider_model,
        ],
    )
}

pub(crate) fn effective_thinking(agent: &Value) -> Option<&str> {
    let value = agent["runtimeInfo"]
        .get("thinkingOptionId")
        .unwrap_or(&agent["thinkingOptionId"]);
    value.as_str().map(trim).filter(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn released_node_text_metadata_and_workspace_filters_match() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/rp-3h-v021/discovery-oracle.json"
        ))
        .unwrap();
        for case in fixture["classifications"].as_array().unwrap() {
            let fields: Vec<_> = case["fields"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(
                json!(match_class(case["query"].as_str().unwrap(), &fields).map(MatchClass::name)),
                case["output"],
                "{case}"
            );
        }
        for case in fixture["metadata"].as_array().unwrap() {
            assert_eq!(
                json!(metadata_fields(&case["input"])),
                case["output"],
                "{case}"
            );
        }
        for case in fixture["workspaceFilters"].as_array().unwrap() {
            let input = &case["input"];
            let fields: Vec<_> = input["fields"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            let (matched, class) = workspace_filter(
                input["id"].as_str().unwrap(),
                input["projectId"].as_str().unwrap(),
                input["cwd"].as_str().unwrap(),
                input["background"] == true,
                &fields,
                &input["filter"],
            );
            assert_eq!(
                json!({"matched":matched,"matchClass":class.map(MatchClass::name)}),
                case["output"],
                "{case}"
            );
        }
    }
}

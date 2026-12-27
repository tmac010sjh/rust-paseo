//! Small, immutable schema table extracted from the upstream Zod graph.
//! No Node process, global mutex, network access or user configuration is used.
use regex::{Regex, RegexBuilder};
use serde::Deserialize;
use serde_json::{Map, Number, Value};
use std::{collections::BTreeMap, fmt, sync::OnceLock};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationError {
    pub path: String,
    pub message: String,
}
impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.message)
    }
}
impl std::error::Error for ValidationError {}
fn error(path: &str, message: &str) -> ValidationError {
    ValidationError {
        path: path.to_owned(),
        message: message.to_owned(),
    }
}

#[derive(Deserialize)]
struct Table {
    string_length_unit: StringLengthUnit,
    roots: BTreeMap<String, usize>,
    nodes: Vec<Node>,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum StringLengthUnit {
    UnicodeCodePoints,
    Utf16,
}
#[derive(Deserialize)]
struct Node {
    kind: Kind,
    #[serde(default)]
    missing: bool,
    #[serde(default)]
    inner: usize,
    #[serde(default)]
    fields: Vec<(String, usize)>,
    #[serde(default)]
    catchall: Option<usize>,
    #[serde(default)]
    options: Vec<usize>,
    #[serde(default)]
    discriminator: Option<String>,
    #[serde(default)]
    element: usize,
    #[serde(default)]
    key: usize,
    #[serde(default)]
    value: Value,
    #[serde(default)]
    values: Vec<Value>,
    #[serde(default)]
    checks: Vec<Check>,
    #[serde(default)]
    integer: bool,
    #[serde(default)]
    left: usize,
    #[serde(default)]
    right: usize,
    #[serde(default)]
    transform: String,
    #[serde(default)]
    item: usize,
    #[serde(default)]
    output: usize,
    #[serde(default)]
    commands: Vec<String>,
}
#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Object,
    Union,
    Array,
    Record,
    Optional,
    Nullable,
    Default,
    Catch,
    Prefault,
    Literal,
    Enum,
    Intersection,
    Alias,
    Pipe,
    String,
    Number,
    Boolean,
    Null,
    Unknown,
    Undefined,
    Never,
}
#[derive(Deserialize)]
struct Check {
    kind: String,
    #[serde(default)]
    value: f64,
    #[serde(default)]
    inclusive: bool,
    #[serde(default)]
    pattern: String,
    #[serde(default)]
    flags: String,
    #[serde(skip)]
    regex: Option<Regex>,
}

fn table() -> &'static Table {
    static TABLE: OnceLock<Table> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut table: Table = serde_json::from_str(include_str!("schema.json"))
            .expect("checked-in oracle schema table");
        for node in &mut table.nodes {
            for check in &mut node.checks {
                if check.kind == "pattern" {
                    check.regex = Some(
                        RegexBuilder::new(&check.pattern)
                            .unicode(false)
                            .case_insensitive(check.flags.contains('i'))
                            .multi_line(check.flags.contains('m'))
                            .dot_matches_new_line(check.flags.contains('s'))
                            .build()
                            .expect("oracle regular expression"),
                    );
                }
            }
        }
        table
    })
}

#[cfg(test)]
thread_local! {
    static NORMALIZATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn normalization_count() -> usize {
    NORMALIZATIONS.get()
}

pub(crate) fn normalize(id: usize, value: Value) -> Result<Value, ValidationError> {
    #[cfg(test)]
    NORMALIZATIONS.set(NORMALIZATIONS.get() + 1);
    parse(id, Some(value), "$", 0)?.ok_or_else(|| error("$", "expected a JSON value"))
}
pub(crate) fn normalize_named(name: &str, value: Value) -> Result<Value, ValidationError> {
    let id = table()
        .roots
        .get(name)
        .ok_or_else(|| error("$", "unknown schema name"))?;
    normalize(*id, value)
}

fn parse(
    id: usize,
    value: Option<Value>,
    path: &str,
    depth: usize,
) -> Result<Option<Value>, ValidationError> {
    if depth > 128 {
        return Err(error(path, "schema nesting limit exceeded"));
    }
    let n = &table().nodes[id];
    let next = depth + 1;
    match n.kind {
        Kind::Optional if value.is_none() && n.missing => return Ok(None),
        Kind::Nullable if value.as_ref().is_some_and(Value::is_null) => return Ok(value),
        Kind::Default if value.is_none() => return Ok(Some(n.value.clone())),
        Kind::Prefault if value.is_none() => {
            return parse(n.inner, Some(n.value.clone()), path, next);
        }
        Kind::Optional | Kind::Nullable | Kind::Default | Kind::Prefault | Kind::Alias => {
            return parse(n.inner, value, path, next);
        }
        Kind::Catch => {
            return Ok(parse(n.inner, value, path, next).unwrap_or_else(|_| Some(n.value.clone())));
        }
        Kind::Pipe => return transform(n, value, path, next),
        Kind::Unknown => {
            return value
                .map(Some)
                .ok_or_else(|| error(path, "missing required property"));
        }
        Kind::Undefined if value.is_none() => return Ok(None),
        _ => {}
    }
    let mut value = value.ok_or_else(|| error(path, "missing required property"))?;
    match n.kind {
        Kind::Object => {
            let Value::Object(mut input) = value else {
                return Err(error(path, "expected object"));
            };
            let mut output = Map::new();
            for (field, child) in &n.fields {
                if field == "__proto__" {
                    continue;
                }
                if let Some(value) = parse(
                    *child,
                    input.remove(field),
                    &format!("{path}.{field}"),
                    next,
                )? {
                    output.insert(field.clone(), value);
                }
            }
            if let Some(catchall) = n.catchall {
                for (key, value) in input {
                    // Zod drops this key even on passthrough objects, before
                    // checking its value. Strict objects still reject it.
                    if key == "__proto__" && table().nodes[catchall].kind != Kind::Never {
                        continue;
                    }
                    if let Some(value) =
                        parse(catchall, Some(value), &format!("{path}.{key}"), next)?
                    {
                        output.insert(key, value);
                    }
                }
            }
            value = Value::Object(output);
        }
        Kind::Union => {
            if let Some(discriminator) = &n.discriminator {
                if let Some(tag) = value.get(discriminator) {
                    for &option in &n.options {
                        if literal_tag(option, discriminator)
                            .is_some_and(|values| values.contains(tag))
                        {
                            return parse(option, Some(value), path, next);
                        }
                    }
                }
                return Err(error(
                    &format!("{path}.{discriminator}"),
                    "unknown or missing discriminator",
                ));
            }
            for &option in &n.options {
                if let Ok(value) = parse(option, Some(value.clone()), path, next) {
                    return Ok(value);
                }
            }
            return Err(error(
                path,
                "value does not match any supported union variant",
            ));
        }
        Kind::Intersection => {
            let left = parse(n.left, Some(value.clone()), path, next)?;
            let right = parse(n.right, Some(value), path, next)?;
            value = match (left, right) {
                (Some(Value::Object(mut left)), Some(Value::Object(right))) => {
                    for (key, right) in right {
                        if left.get(&key).is_some_and(|left| left != &right) {
                            return Err(error(path, "incompatible intersection values"));
                        }
                        left.insert(key, right);
                    }
                    Value::Object(left)
                }
                (Some(left), Some(right)) if left == right => left,
                _ => return Err(error(path, "incompatible intersection values")),
            };
        }
        Kind::Array => {
            let Value::Array(input) = value else {
                return Err(error(path, "expected array"));
            };
            let mut output = Vec::with_capacity(input.len());
            for (index, item) in input.into_iter().enumerate() {
                output.push(
                    parse(n.element, Some(item), &format!("{path}[{index}]"), next)?
                        .unwrap_or(Value::Null),
                );
            }
            value = Value::Array(output);
        }
        Kind::Record => {
            let Value::Object(input) = value else {
                return Err(error(path, "expected object record"));
            };
            let mut output = Map::new();
            for (key, item) in input {
                if key == "__proto__" {
                    continue;
                }
                let item_path = format!("{path}.{key}");
                // Record key schemas may constrain or transform string keys.
                let parsed_key =
                    parse(n.key, Some(Value::String(key)), &item_path, next)?.expect("record key");
                let key = parsed_key.as_str().expect("string record key").to_owned();
                if key == "__proto__" {
                    continue;
                }
                if let Some(item) = parse(
                    n.value.as_u64().expect("record schema id") as usize,
                    Some(item),
                    &item_path,
                    next,
                )? {
                    output.insert(key, item);
                }
            }
            value = Value::Object(output);
        }
        Kind::Literal | Kind::Enum => {
            if !n.values.contains(&value) {
                return Err(error(path, "unknown enum value or wrong literal"));
            }
        }
        Kind::String => {
            if !value.is_string() {
                return Err(error(path, "expected string"));
            }
        }
        Kind::Number => {
            let number = value
                .as_f64()
                .filter(|v| v.is_finite())
                .ok_or_else(|| error(path, "expected finite number"))?;
            if n.integer {
                if number.fract() != 0.0 || number.abs() > 9_007_199_254_740_991.0 {
                    return Err(error(path, "expected JavaScript safe integer"));
                }
                // Zod accepts 1.0 and 1e0 as integers. Canonicalize before serde i64 decoding.
                value = Value::Number(Number::from(number as i64));
            }
        }
        Kind::Boolean => {
            if !value.is_boolean() {
                return Err(error(path, "expected boolean"));
            }
        }
        Kind::Null => {
            if !value.is_null() {
                return Err(error(path, "expected null"));
            }
        }
        Kind::Never | Kind::Undefined => return Err(error(path, "value is not permitted")),
        _ => unreachable!("wrappers handled before required values"),
    }
    for check in &n.checks {
        let valid = match check.kind.as_str() {
            "trim" => {
                let text = value.as_str().expect("string trim");
                value = Value::String(js_trim(text).to_owned());
                true
            }
            "min_length" | "max_length" => {
                let length = if let Some(text) = value.as_str() {
                    match table().string_length_unit {
                        StringLengthUnit::UnicodeCodePoints => text.chars().count(),
                        StringLengthUnit::Utf16 => text.encode_utf16().count(),
                    }
                } else {
                    value.as_array().expect("array length").len()
                };
                if check.kind == "min_length" {
                    length as f64 >= check.value
                } else {
                    length as f64 <= check.value
                }
            }
            "greater_than" => value.as_f64().is_some_and(|v| {
                if check.inclusive {
                    v >= check.value
                } else {
                    v > check.value
                }
            }),
            "less_than" => value.as_f64().is_some_and(|v| {
                if check.inclusive {
                    v <= check.value
                } else {
                    v < check.value
                }
            }),
            "safeint" => true, // Canonicalized and bounded above.
            "pattern" => check
                .regex
                .as_ref()
                .expect("compiled regex")
                .is_match(value.as_str().expect("string pattern")),
            _ => unreachable!("exporter rejects unsupported checks"),
        };
        if !valid {
            return Err(error(path, &format!("failed {} constraint", check.kind)));
        }
    }
    Ok(Some(value))
}

fn literal_tag(mut id: usize, discriminator: &str) -> Option<&'static [Value]> {
    let nodes = &table().nodes;
    loop {
        match nodes[id].kind {
            Kind::Pipe | Kind::Alias => id = nodes[id].inner,
            Kind::Object => {
                let (_, child) = nodes[id]
                    .fields
                    .iter()
                    .find(|(key, _)| key == discriminator)?;
                return Some(&nodes[*child].values);
            }
            _ => return None,
        }
    }
}

fn transform(
    n: &Node,
    value: Option<Value>,
    path: &str,
    depth: usize,
) -> Result<Option<Value>, ValidationError> {
    if n.transform == "attachments" {
        let mut items = Vec::new();
        if let Some(Value::Array(input)) = value {
            for item in input {
                if let Ok(Some(item)) = parse(n.item, Some(item), path, depth) {
                    items.push(item);
                }
            }
        }
        return Ok(Some(Value::Array(items)));
    }
    if n.transform == "trim_or_null" {
        return Ok(Some(
            value
                .and_then(|v| {
                    v.as_str()
                        .map(js_trim)
                        .filter(|s| !s.is_empty())
                        .map(|s| Value::String(s.to_owned()))
                })
                .unwrap_or(Value::Null),
        ));
    }
    if n.transform == "capabilities" {
        return Ok(match value {
            None => None,
            Some(value) => parse(n.output, Some(value), path, depth).ok().flatten(),
        });
    }
    let value = parse(n.inner, value, path, depth)?;
    if n.transform == "nullish" {
        return Ok(Some(value.unwrap_or(Value::Null)));
    }
    let mut value = value.ok_or_else(|| error(path, "missing transform input"))?;
    match n.transform.as_str() {
        "browser_commands" => {
            let input = value.as_array().expect("browser command array");
            let mut output = Vec::new();
            for command in input {
                if n.commands
                    .iter()
                    .any(|known| command.as_str() == Some(known.as_str()))
                    && !output.contains(command)
                {
                    output.push(command.clone());
                }
            }
            if output.is_empty() {
                return Err(error(path, "no known browser capability commands"));
            }
            value = Value::Array(output);
        }
        "text_attachment" => {
            let object = value.as_object_mut().expect("text attachment object");
            if object.get("contextKind").and_then(Value::as_str) != Some("chat_history") {
                object.remove("contextKind");
            }
        }
        "checkout_null" => {
            value
                .as_object_mut()
                .expect("checkout object")
                .insert("worktreeRoot".into(), Value::Null);
        }
        "checkout_root" => fill_from(&mut value, "worktreeRoot", "cwd"),
        "workspace_directory" => fill_from(&mut value, "workspaceDirectory", "projectRootPath"),
        "server_info" => {
            let object = value.as_object_mut().expect("server info object");
            object.entry("hostname").or_insert(Value::Null);
            object.entry("version").or_insert(Value::Null);
        }
        _ => unreachable!("exporter rejects unsupported transforms"),
    }
    Ok(Some(value))
}
fn fill_from(value: &mut Value, target: &str, source: &str) {
    let object = value.as_object_mut().expect("compatibility object");
    if object.get(target).is_none_or(Value::is_null) {
        let source = object
            .get(source)
            .expect("required compatibility source")
            .clone();
        object.insert(target.to_owned(), source);
    }
}
fn js_trim(value: &str) -> &str {
    // ECMAScript WhiteSpace + LineTerminator differs from Rust's Unicode trim.
    value.trim_matches(|c| matches!(c, '\u{0009}'..='\u{000d}' | '\u{0020}' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}'))
}

#[cfg(test)]
mod boundaries;

//! Session-wide Claude fork metadata (compat PRD §48).
//!
//! This is transcript provenance, not tool execution. Never expose its bodies or
//! Debug it. Every input array consumes the same bounded metadata item budget.
use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

use crate::claude_transcript::{TranscriptError, TranscriptLimits};

type Result<T> = std::result::Result<T, TranscriptError>;

#[derive(Default)]
pub(crate) struct Metadata {
    suppressed: bool,
    atis: Option<String>,
    tools: Option<Vec<Value>>,
    replacements: Vec<Value>,
    relocated: Option<String>,
    flow: Option<DataFlow>,
    boundary_uncovered: bool,
    lineage: Option<Vec<Value>>,
    ancestors: Vec<String>,
    ancestor_ids: HashSet<String>,
    items: usize,
}
impl Metadata {
    pub(crate) fn observe(
        &mut self,
        entry: &Value,
        session: &str,
        limits: TranscriptLimits,
    ) -> Result<()> {
        let kind = entry["type"].as_str().unwrap_or("");
        if matches!(
            kind,
            "user" | "assistant" | "attachment" | "system" | "progress"
        ) && entry["uuid"].is_string()
        {
            if kind == "system"
                && entry["subtype"] == "compact_boundary"
                && entry["isSidechain"] != true
                && entry["sessionId"] == session
            {
                self.boundary_uncovered = true;
            }
            if let Some(id) = entry["forkedFrom"]["sessionId"]
                .as_str()
                .filter(|s| valid_id(s))
                && self.ancestor_ids.insert(id.to_owned())
            {
                self.ancestors.push(id.to_owned());
            }
            return Ok(());
        }
        if kind == "history-suppression" {
            self.suppressed = true;
            return Ok(());
        }
        if entry["sessionId"] != session {
            return Ok(());
        }
        match kind {
            "atis-latch" => {
                if let Some(value) = entry["atis"]
                    .as_str()
                    .filter(|s| s.bytes().all(|b| (0x21..=0x7e).contains(&b)))
                {
                    self.atis = Some(value.to_owned());
                }
            }
            "tools-used" => {
                if let Some(values) = entry["tools"].as_array() {
                    self.consume(values.len(), limits)?;
                    self.tools = Some(
                        values
                            .iter()
                            .filter(|v| v.as_str().is_some_and(|s| !s.is_empty()))
                            .cloned()
                            .collect(),
                    );
                }
            }
            "content-replacement" => {
                if let Some(values) = entry["replacements"].as_array() {
                    self.consume(values.len(), limits)?;
                    self.replacements
                        .extend(values.iter().filter(|v| v.is_object()).cloned());
                }
            }
            "relocated" => {
                if let Some(value) = entry["relocatedCwd"].as_str().filter(|s| !s.is_empty()) {
                    self.relocated = Some(value.to_owned());
                }
            }
            "data-flow-records" | "data-flow-incomplete" if entry.get("agentId").is_none() => {
                if let Some(values) = entry["records"].as_array() {
                    self.consume(values.len(), limits)?;
                    // listed is also independently bounded before any cloning.
                    for value in values {
                        if let Some(listed) = value["listed"].as_array() {
                            self.consume(listed.len(), limits)?;
                        }
                    }
                }
                self.flow.get_or_insert_default().observe(entry);
                if kind == "data-flow-records" && entry["snapshot"] == true {
                    self.boundary_uncovered = false;
                }
            }
            "derived-from" => {
                let mut lost = entry["v"].as_f64() != Some(1.0);
                let mut sessions = Vec::new();
                if let Some(values) = entry["sessions"].as_array().filter(|_| !lost) {
                    self.consume(values.len(), limits)?;
                    for value in values {
                        if let Some(value) = lineage(value) {
                            sessions.push(value);
                        } else {
                            lost = true;
                        }
                    }
                } else {
                    lost = true;
                }
                if lost {
                    let values = self.lineage.get_or_insert_default();
                    values.extend(sessions);
                    dedup_lineage(values);
                    self.flow.get_or_insert_default().incomplete = true;
                } else {
                    dedup_lineage(&mut sessions);
                    self.lineage = Some(sessions);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn consume(&mut self, count: usize, limits: TranscriptLimits) -> Result<()> {
        self.items = self
            .items
            .checked_add(count)
            .ok_or(TranscriptError::Budget)?;
        if self.items > limits.entries {
            return Err(TranscriptError::Budget);
        }
        Ok(())
    }

    pub(crate) fn suppression(&self, session: &str, now: &str) -> Option<Value> {
        self.suppressed.then(|| json!({"type":"history-suppression","sessionId":session,"cause":"fork_inherit","ts":now}))
    }

    pub(crate) fn append(self, output: &mut Vec<Value>, session: &str, source: &str, now: &str) {
        if !self.replacements.is_empty() {
            output.push(json!({"type":"content-replacement","sessionId":session,"replacements":self.replacements,"uuid":uuid::Uuid::new_v4().to_string(),"timestamp":now}));
        }
        if let Some(atis) = self.atis {
            output.push(json!({"type":"atis-latch","sessionId":session,"atis":atis}));
        }
        if let Some(tools) = self.tools {
            output.push(json!({"type":"tools-used","sessionId":session,"tools":tools}));
        }
        let derived = self.flow.is_some() || self.lineage.is_some();
        if let Some(flow) = self.flow {
            output.push(json!({"type":"data-flow-records","v":1,"sessionId":session,"records":flow.records,"snapshot":true}));
            if flow.incomplete || self.boundary_uncovered {
                output.push(json!({"type":"data-flow-incomplete","v":1,"sessionId":session}));
            }
        }
        if derived {
            let mut values = self.lineage.unwrap_or_default();
            let mut ids: HashSet<_> = values
                .iter()
                .map(|v| v["id"].as_str().map(str::to_owned))
                .collect();
            for id in self.ancestors {
                if ids.insert(Some(id.clone())) {
                    values.push(json!({"type":"claude_code_session","id":id,"via":"fork"}));
                }
            }
            values.push(json!({"type":"claude_code_session","id":source,"via":"fork"}));
            dedup_lineage(&mut values);
            output.push(json!({"type":"derived-from","v":1,"sessionId":session,"sessions":values}));
        }
        if let Some(cwd) = self.relocated {
            output.push(json!({"type":"relocated","sessionId":session,"relocatedCwd":cwd}));
        }
    }
}

#[derive(Default)]
struct DataFlow {
    records: Vec<Value>,
    incomplete: bool,
}
impl DataFlow {
    fn observe(&mut self, entry: &Value) {
        if entry["type"] == "data-flow-incomplete" || entry["v"].as_f64() != Some(1.0) {
            self.incomplete = true;
            return;
        }
        let Some(raw) = entry["records"].as_array() else {
            self.incomplete = true;
            return;
        };
        let mut cleaned = Vec::new();
        for value in raw {
            if let Some(value) = record(value) {
                cleaned.push(value);
            } else {
                self.incomplete = true;
            }
        }
        let snapshot = entry["snapshot"] == true;
        let tail = self
            .records
            .iter()
            .rposition(|v| v.get("response_id").is_none())
            .map_or(0, |i| i + 1);
        let previous_responses = self.records.split_off(tail);
        // Ordered map: deletions remove the slot; overwrites retain its position.
        let mut responses: Vec<Option<Value>> = Vec::new();
        let mut by_response = HashMap::new();
        if !snapshot {
            for value in previous_responses {
                by_response.insert(
                    value["response_id"].as_str().expect("cleaned").to_owned(),
                    responses.len(),
                );
                responses.push(Some(value));
            }
        }
        let mut calls = Vec::new();
        for mut value in cleaned {
            if value.get("response_id").is_none() {
                calls.push(value);
                continue;
            }
            for id in value["listed"].as_array().expect("cleaned") {
                if let Some(index) = by_response.remove(id.as_str().expect("cleaned")) {
                    responses[index] = None;
                }
            }
            value.as_object_mut().expect("cleaned").remove("listed");
            let id = value["response_id"].as_str().expect("cleaned").to_owned();
            if let Some(index) = by_response.get(&id) {
                responses[*index] = Some(value);
            } else {
                by_response.insert(id, responses.len());
                responses.push(Some(value));
            }
        }
        if snapshot {
            let mut seen = HashSet::new();
            calls.retain(|value| seen.insert(identity(value)));
            self.records = calls;
        } else {
            let mut by_call: HashMap<_, _> = self
                .records
                .iter()
                .enumerate()
                .map(|(i, v)| (identity(v), i))
                .collect();
            for value in calls {
                let key = identity(&value);
                if let Some(index) = by_call.get(&key) {
                    let previous = &mut self.records[*index];
                    if previous["carried"] == true && value["carried"] != true {
                        *previous = value;
                    } else if value["no_message"] == true && previous["no_message"] != true {
                        previous["no_message"] = json!(true);
                    }
                } else {
                    by_call.insert(key, self.records.len());
                    self.records.push(value);
                }
            }
        }
        self.records.extend(responses.into_iter().flatten());
    }
}

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.encode_utf16().count() <= 256
        && !value.chars().any(|c| c <= '\u{1f}' || c == '\u{7f}')
}
fn id(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| valid_id(s))
}
fn response_id(value: &Value) -> bool {
    let Some(value) = value.as_str().and_then(|s| s.strip_prefix("msg_")) else {
        return false;
    };
    let value = value
        .strip_prefix("staging_")
        .or_else(|| value.strip_prefix("local_"))
        .unwrap_or(value);
    !value.is_empty() && value.len() <= 64 && value.bytes().all(|b| b.is_ascii_alphanumeric())
}
fn record(value: &Value) -> Option<Value> {
    value.as_object()?;
    if let Some(response) = value.get("response_id") {
        if !response_id(response) {
            return None;
        }
        let mut output = json!({"response_id":response,"listed":value["listed"].as_array().map(|values|values.iter().filter(|v|response_id(v)).cloned().collect::<Vec<_>>()).unwrap_or_default()});
        if let Some(by) = id(&value["mark_sent_by"]) {
            output["mark_sent_by"] = json!(by);
        }
        return Some(output);
    }
    let mut output = json!({});
    if value["tool_name"].is_string() {
        output["tool_name"] = value["tool_name"].clone();
    }
    for field in ["tool_use_id", "event_id"] {
        if let Some(id) = id(&value[field]) {
            output[field] = json!(id);
        }
    }
    if output.get("tool_use_id").is_none() && output.get("event_id").is_none() {
        return None;
    }
    if output.get("tool_use_id").is_some() && output.get("tool_name").is_none() {
        output["tool_name"] = json!("");
    }
    if let Some(index) = value.get("inner_call_index") {
        let n = index.as_f64()?;
        if n.fract() != 0.0 || !(0.0..2147483648.0).contains(&n) {
            return None;
        }
        output["inner_call_index"] = json!(n as u32);
    }
    for field in ["no_message", "implicit", "carried"] {
        if value[field] == true {
            output[field] = json!(true);
        }
    }
    if let Some(raw) = value.get("server") {
        output["server"] = server(raw).unwrap_or_else(|| json!({"type":"unknown"}));
    }
    if let Some(name) = id(&value["mcp_tool_name"]) {
        output["mcp_tool_name"] = json!(name);
    }
    if let Some(source) = value.get("source") {
        source.as_object()?;
        id(&source["type"])?;
        if !source["id"].is_null() || source.get("id").is_none() {
            id(&source["id"])?;
        }
        output["source"] = json!({"type":source["type"],"id":source["id"]});
    }
    if let Some(touched) = value.get("touched") {
        touched.as_object()?;
        if !matches!(touched["kind"].as_str()?, "artifact" | "memory" | "session")
            || !matches!(touched["action"].as_str()?, "read" | "write" | "copy")
        {
            return None;
        }
        if !touched["id"].is_null() || touched.get("id").is_none() {
            id(&touched["id"])?;
        }
        output["touched"] =
            json!({"kind":touched["kind"],"id":touched["id"],"action":touched["action"]});
        if let Some(to) = touched.get("to") {
            id(to)?;
            output["touched"]["to"] = to.clone();
        }
    }
    Some(output)
}
fn server(value: &Value) -> Option<Value> {
    value.as_object()?;
    match value["type"].as_str()? {
        "anthropic" => Some(json!({"type":"anthropic","id":id(&value["id"])?})),
        "claude_ai_connector" => {
            let raw = id(&value["id"])?;
            if !value["directory_id"].is_null() || value.get("directory_id").is_none() {
                id(&value["directory_id"])?;
            }
            Some(
                json!({"type":"claude_ai_connector","id":connector_uuid(raw).unwrap_or_else(||raw.to_owned()),"directory_id":value["directory_id"]}),
            )
        }
        "client_configured" => {
            if !matches!(
                value["transport"].as_str()?,
                "stdio" | "http" | "in_process"
            ) {
                return None;
            }
            let mut output = json!({"type":"client_configured","transport":value["transport"]});
            if let Some(hash) = value.get("plugin_id_hash") {
                id(hash)?;
                output["plugin_id_hash"] = hash.clone();
            }
            Some(output)
        }
        _ => None,
    }
}
fn connector_uuid(value: &str) -> Option<String> {
    let encoded = value.rsplit_once('_')?.1.strip_prefix("01")?;
    if encoded.len() != 22 {
        return None;
    }
    let mut number = 0u128;
    for byte in encoded.bytes() {
        let digit = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
            .iter()
            .position(|b| *b == byte)?;
        number = number.checked_mul(58)?.checked_add(digit as u128)?;
    }
    Some(uuid::Uuid::from_u128(number).to_string())
}
fn lineage(value: &Value) -> Option<Value> {
    value.as_object()?;
    let kind = value["type"].as_str()?;
    match kind {
        "claude_code_session" => {
            id(&value["id"])?;
        }
        "unknown" if value.get("id") == Some(&Value::Null) => {}
        _ => return None,
    }
    if !matches!(
        value["via"].as_str()?,
        "clear"
            | "fork"
            | "branch"
            | "background"
            | "cloud"
            | "teleport"
            | "teammate"
            | "launch"
            | "subprocess"
            | "resume"
            | "import"
            | "compact"
    ) {
        return None;
    }
    let mut output = json!({"type":kind,"id":value["id"],"via":value["via"]});
    if let Some(started) = id(&value["started"]) {
        output["started"] = json!(started);
    }
    Some(output)
}
fn dedup_lineage(values: &mut Vec<Value>) {
    let mut seen = HashSet::new();
    values.retain(|v| {
        seen.insert(format!(
            "{}\n{}\n{}\n{}",
            text(&v["type"]),
            text(&v["id"]),
            text(&v["via"]),
            text(&v["started"])
        ))
    });
}
fn text(value: &Value) -> &str {
    value.as_str().unwrap_or("")
}
fn identity(value: &Value) -> String {
    let index = value
        .get("inner_call_index")
        .map(Value::to_string)
        .unwrap_or_default();
    let prefix = if let Some(id) = value.get("tool_use_id") {
        if value.get("inner_call_index").is_some() {
            format!("call\n{}\n{index}\n{}", text(id), text(&value["tool_name"]))
        } else {
            format!("call\n{}\n", text(id))
        }
    } else {
        format!(
            "event\n{}\n{}\n{index}",
            text(&value["event_id"]),
            text(&value["tool_name"])
        )
    };
    [
        prefix.as_str(),
        text(&value["source"]["type"]),
        text(&value["source"]["id"]),
        text(&value["touched"]["kind"]),
        text(&value["touched"]["id"]),
        text(&value["touched"]["action"]),
        text(&value["touched"]["to"]),
    ]
    .join("\n")
}

#[cfg(test)]
#[path = "claude_metadata_tests.rs"]
mod boundary_tests;

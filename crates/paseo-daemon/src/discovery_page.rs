//! v0.21 discovery ordering and value cursors. The selected row need not survive
//! between pages: comparisons use the cursor's immutable sort values.
use crate::{
    discovery_query::{MatchClass, trim},
    dispatch::{DispatchError, Result},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
};
use serde_json::{Value, json};
use std::cmp::Ordering;

pub(crate) const AGENT_HISTORY_REQUEST: &str = "fetch_agent_history_request";

pub(crate) struct Candidate {
    pub entry: Value,
    pub class: Option<MatchClass>,
    pub recency: i64,
}

#[derive(Clone, Copy)]
pub(crate) enum Family {
    Agent,
    Workspace,
}
impl Family {
    fn keys(self) -> &'static [&'static str] {
        match self {
            Self::Agent => &[
                "status_priority",
                "created_at",
                "updated_at",
                "title",
                "archived_at",
            ],
            Self::Workspace => &["status_priority", "activity_at", "name", "project_id"],
        }
    }
    fn record(self, entry: &Value) -> &Value {
        match self {
            Self::Agent => &entry["agent"],
            Self::Workspace => entry,
        }
    }
    fn invalid(self) -> DispatchError {
        DispatchError::coded(
            "invalid_cursor",
            match self {
                Self::Agent => "Invalid fetch_agents cursor",
                Self::Workspace => "Invalid fetch_workspaces cursor",
            },
        )
    }
    fn mismatch(self, query: bool) -> DispatchError {
        DispatchError::coded(
            "invalid_cursor",
            match (self, query) {
                (Self::Agent, true) => "fetch_agents cursor does not match current query",
                (Self::Agent, false) => "fetch_agents cursor does not match current sort",
                (Self::Workspace, _) => "fetch_workspaces cursor does not match current sort",
            },
        )
    }
}

pub(crate) fn timestamp(value: &Value) -> i64 {
    value
        .as_str()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .map_or(0, |date| date.timestamp_millis())
}
pub(crate) fn agent_recency(agent: &Value) -> i64 {
    [
        "updatedAt",
        "lastUserMessageAt",
        "attentionTimestamp",
        "archivedAt",
        "createdAt",
    ]
    .iter()
    .map(|key| timestamp(&agent[key]))
    .max()
    .unwrap_or(0)
}
fn status_rank(agent: &Value) -> i64 {
    match agent["status"].as_str().unwrap_or("") {
        "running" => 0,
        "initializing" => 1,
        "idle" => 2,
        "error" => 3,
        "closed" => 4,
        _ => 999,
    }
}
fn agent_priority(agent: &Value) -> i64 {
    if agent["pendingPermissions"]
        .as_array()
        .is_some_and(|items| !items.is_empty())
        || agent["attentionReason"] == "permission"
    {
        return 0;
    }
    if agent["requiresAttention"] == true && agent["attentionReason"] == "error" {
        return 1;
    }
    let waiting = agent["waitingOn"]
        .as_i64()
        .or_else(|| agent["backgroundWork"]["runningCount"].as_i64())
        .or_else(|| agent["backgroundWork"]["count"].as_i64())
        .unwrap_or(0);
    if agent["status"] == "running" || waiting > 0 {
        return 2;
    }
    if agent["status"] == "initializing" {
        3
    } else {
        4
    }
}
fn sort_value(candidate: &Candidate, family: Family, key: &str) -> Value {
    let record = family.record(&candidate.entry);
    match (family, key) {
        (Family::Agent, "status_priority") => json!(agent_priority(record)),
        (Family::Agent, "created_at") => json!(timestamp(&record["createdAt"])),
        (Family::Agent, "updated_at") => json!(timestamp(&record["updatedAt"])),
        (Family::Agent, "archived_at") => json!(timestamp(&record["archivedAt"])),
        (Family::Agent, "title") => json!(record["title"].as_str().unwrap_or("").to_lowercase()),
        (Family::Workspace, "status_priority") => {
            json!(match record["status"].as_str().unwrap_or("") {
                "needs_input" => 0,
                "failed" => 1,
                "running" => 2,
                "waiting" => 3,
                "attention" => 4,
                _ => 5,
            })
        }
        (Family::Workspace, "activity_at") => {
            if candidate.recency > 0 {
                json!(candidate.recency)
            } else {
                Value::Null
            }
        }
        (Family::Workspace, "name") => json!(record["name"].as_str().unwrap_or("").to_lowercase()),
        (Family::Workspace, "project_id") => {
            json!(record["projectId"].as_str().unwrap_or("").to_lowercase())
        }
        _ => Value::Null,
    }
}

#[derive(Clone)]
enum Mode {
    Sort(Vec<Value>),
    AgentQuery(String),
    Attention,
    Workspace(bool),
}
impl Mode {
    fn resolve(request: &Value, family: Family) -> Self {
        let history = request["type"] == AGENT_HISTORY_REQUEST;
        let query = trim(request["filter"]["query"].as_str().unwrap_or(""));
        let mut sort = Vec::new();
        if let Some(specs) = request["sort"].as_array() {
            for spec in specs {
                if !sort.iter().any(|value: &Value| value["key"] == spec["key"]) {
                    sort.push(spec.clone());
                }
            }
        }
        if !sort.is_empty() {
            return Self::Sort(sort);
        }
        match family {
            Family::Workspace => Self::Workspace(!query.is_empty()),
            // History uses filter.query for membership only and always pages by sort values.
            Family::Agent if !history && !query.is_empty() => Self::AgentQuery(query.to_owned()),
            Family::Agent if request["order"] == "attention" => Self::Attention,
            Family::Agent => Self::Sort(vec![json!({"key":"updated_at","direction":"desc"})]),
        }
    }
    fn cursor(&self, candidate: &Candidate, family: Family) -> Value {
        let agent = family.record(&candidate.entry);
        let id = &agent["id"];
        match self {
            Self::Sort(sort) => {
                let mut values = serde_json::Map::new();
                for spec in sort {
                    let key = spec["key"].as_str().unwrap();
                    values.insert(key.to_owned(), sort_value(candidate, family, key));
                }
                json!({"sort":sort,"values":values,"id":id})
            }
            Self::AgentQuery(query) => {
                json!({"mode":"agent_query","query":query,"matchClassRank":candidate.class.map(|c| c as i64),"recencyMs":candidate.recency,"id":id})
            }
            Self::Attention => {
                json!({"mode":"agent_attention","requiresAttention":agent["requiresAttention"].as_bool().unwrap_or(false),"statusRank":status_rank(agent),"recencyMs":candidate.recency,"id":id})
            }
            Self::Workspace(has_query) => {
                json!({"mode":"workspace_discovery","hasQuery":has_query,"matchClassRank":candidate.class.map(|c| c as i64),"recencyMs":candidate.recency,"id":id})
            }
        }
    }
    fn decode(&self, token: &str, family: Family) -> Result<Value> {
        let bytes = URL_SAFE_NO_PAD
            .decode(token)
            .or_else(|_| URL_SAFE.decode(token))
            .or_else(|_| STANDARD.decode(token))
            .or_else(|_| STANDARD_NO_PAD.decode(token))
            .map_err(|_| family.invalid())?;
        let cursor: Value = serde_json::from_slice(&bytes).map_err(|_| family.invalid())?;
        if !cursor["id"].is_string() {
            return Err(family.invalid());
        }
        match self {
            Self::Sort(sort) => {
                let Some(specs) = cursor["sort"].as_array() else {
                    return Err(family.invalid());
                };
                if !cursor["values"].is_object()
                    || specs.iter().any(|spec| {
                        !spec["key"]
                            .as_str()
                            .is_some_and(|key| family.keys().contains(&key))
                            || !matches!(spec["direction"].as_str(), Some("asc" | "desc"))
                    })
                {
                    return Err(family.invalid());
                }
                // The SDK compares the ordered key/direction pairs and ignores
                // any other fields carried by a cursor's sort entries.
                if specs.len() != sort.len()
                    || specs.iter().zip(sort).any(|(actual, expected)| {
                        actual["key"] != expected["key"]
                            || actual["direction"] != expected["direction"]
                    })
                {
                    return Err(family.mismatch(false));
                }
            }
            Self::AgentQuery(query) => {
                if cursor["mode"] != "agent_query"
                    || !cursor["query"].is_string()
                    || !cursor["matchClassRank"].is_number()
                    || !cursor["recencyMs"].is_number()
                {
                    return Err(family.invalid());
                }
                if cursor["query"] != *query {
                    return Err(family.mismatch(true));
                }
            }
            Self::Attention => {
                if cursor["mode"] != "agent_attention"
                    || !cursor["requiresAttention"].is_boolean()
                    || !cursor["statusRank"].is_number()
                    || !cursor["recencyMs"].is_number()
                {
                    return Err(family.invalid());
                }
            }
            Self::Workspace(has_query) => {
                if cursor["mode"] != "workspace_discovery"
                    || !cursor["hasQuery"].is_boolean()
                    || !cursor["recencyMs"].is_number()
                    || !cursor
                        .get("matchClassRank")
                        .is_some_and(|value| value.is_null() || value.is_number())
                {
                    return Err(family.invalid());
                }
                if cursor["hasQuery"] != *has_query {
                    return Err(family.mismatch(false));
                }
            }
        }
        Ok(cursor)
    }
    fn compare(
        &self,
        left: &Value,
        right: &Value,
        collator: &icu_collator::CollatorBorrowed<'_>,
    ) -> Ordering {
        let num = |value: &Value| value.as_f64().unwrap_or(0.0);
        let cmp_num = |a: &Value, b: &Value| num(a).partial_cmp(&num(b)).unwrap_or(Ordering::Equal);
        let rank = |cursor: &Value| {
            cursor["matchClassRank"]
                .as_f64()
                .unwrap_or(9_007_199_254_740_991.0)
        };
        let order = match self {
            Self::Sort(sort) => {
                let mut result = Ordering::Equal;
                for spec in sort {
                    let key = spec["key"].as_str().unwrap();
                    let (a, b) = (&left["values"][key], &right["values"][key]);
                    let cmp = if a == b {
                        Ordering::Equal
                    } else if a.is_null() {
                        Ordering::Less
                    } else if b.is_null() {
                        Ordering::Greater
                    } else if a.is_number() && b.is_number() {
                        cmp_num(a, b)
                    } else {
                        let text = |value: &Value| {
                            value
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| value.to_string())
                        };
                        collator.compare(&text(a), &text(b))
                    };
                    result = if spec["direction"] == "asc" {
                        cmp
                    } else {
                        cmp.reverse()
                    };
                    if !result.is_eq() {
                        break;
                    }
                }
                result
            }
            Self::AgentQuery(_) | Self::Workspace(true) => rank(left)
                .partial_cmp(&rank(right))
                .unwrap_or(Ordering::Equal)
                .then_with(|| cmp_num(&right["recencyMs"], &left["recencyMs"])),
            Self::Attention => right["requiresAttention"]
                .as_bool()
                .cmp(&left["requiresAttention"].as_bool())
                .then_with(|| cmp_num(&left["statusRank"], &right["statusRank"]))
                .then_with(|| cmp_num(&right["recencyMs"], &left["recencyMs"])),
            Self::Workspace(false) => cmp_num(&right["recencyMs"], &left["recencyMs"]),
        };
        order.then_with(|| {
            collator.compare(
                left["id"].as_str().unwrap_or(""),
                right["id"].as_str().unwrap_or(""),
            )
        })
    }
}

pub(crate) fn page(
    candidates: Vec<Candidate>,
    request: &Value,
    family: Family,
) -> Result<(Vec<Value>, Value)> {
    let mode = Mode::resolve(request, family);
    let cursor = request["page"]["cursor"]
        .as_str()
        .map(|token| mode.decode(token, family))
        .transpose()?;
    let collator = icu_collator::Collator::try_new(Default::default(), Default::default())
        .expect("compiled ICU collation data");
    let total_count = candidates.len();
    let mut rows: Vec<_> = candidates
        .into_iter()
        .map(|candidate| (mode.cursor(&candidate, family), candidate.entry))
        .collect();
    rows.sort_by(|(a, _), (b, _)| mode.compare(a, b, &collator));
    if let Some(cursor) = cursor {
        rows.retain(|(item, _)| mode.compare(item, &cursor, &collator).is_gt());
    }
    let limit = request["page"]["limit"].as_u64().unwrap_or(200) as usize;
    let has_more = rows.len() > limit;
    rows.truncate(limit);
    let next = if has_more {
        rows.last().map(|(cursor, _)| {
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(cursor).expect("cursor serializes"))
        })
    } else {
        None
    };
    let mut info =
        json!({"nextCursor":next,"prevCursor":request["page"]["cursor"],"hasMore":has_more});
    if request["type"] != AGENT_HISTORY_REQUEST {
        info["totalCount"] = json!(total_count);
    }
    Ok((rows.into_iter().map(|(_, entry)| entry).collect(), info))
}

#[cfg(test)]
#[path = "discovery_boundary_tests.rs"]
mod discovery_boundary_tests;

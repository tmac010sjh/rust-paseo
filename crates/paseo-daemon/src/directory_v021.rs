//! v0.21 directory additions. Pure matching and in-memory indexed archive reads.
use paseo_storage::Storage;
use serde_json::{Value, json};

pub(crate) fn display_name<'a>(record: &'a Value, custom: &str) -> &'a str {
    record[custom]
        .as_str()
        .or_else(|| record["displayName"].as_str())
        .unwrap_or("")
}

pub(crate) fn list_archived(storage: &Storage, request: &Value) -> Value {
    let projects: std::collections::HashMap<_, _> = storage
        .projects
        .list_all()
        .into_iter()
        .filter_map(|p| Some((p["projectId"].as_str()?.to_owned(), p)))
        .collect();
    let mut candidates: Vec<_> = storage
        .workspaces
        .list_all()
        .into_iter()
        .filter(|ws| {
            ws["archivedAt"].is_string()
                && projects.contains_key(ws["projectId"].as_str().unwrap_or(""))
                && (request["includeBackground"] == true || ws["background"] != true)
                && request["workspaceId"]
                    .as_str()
                    .is_none_or(|id| ws["workspaceId"] == id)
        })
        .collect();
    candidates.sort_by(|a, b| {
        b["archivedAt"]
            .as_str()
            .cmp(&a["archivedAt"].as_str())
            .then_with(|| a["workspaceId"].as_str().cmp(&b["workspaceId"].as_str()))
    });
    let query = request["query"].as_str().unwrap_or("").trim();
    let limit = request["limit"].as_u64().unwrap_or(50) as usize;
    let mut rows = Vec::new();
    for ws in candidates {
        if query.is_empty() && rows.len() == limit {
            return json!({"workspaces":rows,"hasMore":true});
        }
        let id = ws["workspaceId"].as_str().unwrap_or("");
        let mut agents = storage.agents.list_by_workspaces(&[id], true);
        agents.retain(|a| {
            a.extra.get("internal") != Some(&Value::Bool(true))
                && (ws["background"] == true
                    || a.extra.get("background") != Some(&Value::Bool(true)))
        });
        // A stable sort preserves the underlying storage order for exact recency ties.
        agents.sort_by(|a, b| {
            let used = |a: &paseo_storage::AgentRecord| {
                a.extra
                    .get("lastUserMessageAt")
                    .and_then(Value::as_str)
                    .unwrap_or(&a.created_at)
                    .to_owned()
            };
            used(b).cmp(&used(a))
        });
        let project = &projects[ws["projectId"].as_str().unwrap_or("")];
        let project_name = display_name(project, "customName");
        let name = display_name(&ws, "title");
        let names = [name, project_name, ws["branch"].as_str().unwrap_or("")];
        let names_match = text_matches(query, &names, true);
        let matches: Vec<_> = if names_match {
            Vec::new()
        } else {
            agents
                .iter()
                .filter(|a| {
                    text_matches(
                        query,
                        &[
                            names[0],
                            names[1],
                            names[2],
                            a.extra.get("title").and_then(Value::as_str).unwrap_or(""),
                        ],
                        true,
                    )
                })
                .collect()
        };
        if !names_match && matches.is_empty() {
            continue;
        }
        if rows.len() == limit {
            return json!({"workspaces":rows,"hasMore":true});
        }
        let selected = agents.first().into_iter().chain(
            matches
                .into_iter()
                .filter(|a| agents.first().is_none_or(|latest| latest.id != a.id))
                .take(4),
        );
        let summaries: Vec<_> = selected
            .map(|a| {
                json!({"id":a.id,
            "title":a.extra.get("title").unwrap_or(&Value::Null),"provider":a.provider})
            })
            .collect();
        rows.push(
            json!({"workspaceId":id,"projectId":ws["projectId"],"projectName":project_name,
            "name":name,"branch":ws["branch"],"archivedAt":ws["archivedAt"],"agents":summaries}),
        );
    }
    json!({"workspaces":rows,"hasMore":false})
}

pub(crate) fn matches_agent_history(
    search: &str,
    agent: &Value,
    project: &Value,
    one_workspace: bool,
) -> bool {
    let title = agent["title"].as_str().unwrap_or("");
    if one_workspace {
        return text_matches(search, &[title], true);
    }
    let fields = [
        title,
        project["workspaceName"].as_str().unwrap_or(""),
        project["checkout"]["currentBranch"].as_str().unwrap_or(""),
        project["projectName"].as_str().unwrap_or(""),
    ];
    text_matches(search, &fields, true)
}

/// Boolean projection of protocol/search/text-match: all query tokens must match
/// one field, via substring, a within-word subsequence, or opt-in bounded typo matching.
pub(crate) fn text_matches(query: &str, fields: &[&str], typo_tolerant: bool) -> bool {
    let fields: Vec<_> = fields.iter().map(|f| f.to_lowercase()).collect();
    query.to_lowercase().split_whitespace().all(|token| {
        fields
            .iter()
            .any(|field| token_matches(token, field, typo_tolerant))
    })
}

fn token_matches(token: &str, field: &str, fuzzy: bool) -> bool {
    if field.contains(token) {
        return true;
    }
    let query: Vec<_> = token.encode_utf16().collect();
    let mut index = 0;
    for ch in field.chars() {
        if ch.is_whitespace() {
            index = 0;
            continue;
        }
        for unit in ch.encode_utf16(&mut [0; 2]).iter() {
            if query.get(index) == Some(unit) {
                index += 1;
            }
            if index == query.len() {
                return true;
            }
        }
    }
    let budget = match query.len() {
        0..=3 => return false,
        4..=7 => 1,
        _ => 2,
    };
    if !fuzzy {
        return false;
    }
    field
        .split(|c: char| !c.is_ascii_lowercase() && !c.is_ascii_digit())
        .any(|word| {
            let word: Vec<_> = word.encode_utf16().collect();
            [
                word.len(),
                query.len().min(word.len()),
                (query.len() + budget).min(word.len()),
            ]
            .into_iter()
            .any(|len| {
                let candidate = &word[..len];
                if query.len() == 4 {
                    if candidate.len() != query.len() {
                        return false;
                    }
                    let differing: Vec<_> = query
                        .iter()
                        .zip(candidate)
                        .enumerate()
                        .filter_map(|(i, (a, b))| (a != b).then_some(i))
                        .collect();
                    return differing.len() == 2
                        && differing[1] == differing[0] + 1
                        && query[differing[0]] == candidate[differing[1]]
                        && query[differing[1]] == candidate[differing[0]];
                }
                edit_distance(&query, candidate, budget)
            })
        })
}

fn edit_distance(a: &[u16], b: &[u16], budget: usize) -> bool {
    if a.len().abs_diff(b.len()) > budget {
        return false;
    }
    let mut two_back = Vec::new();
    let mut prev: Vec<_> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut row = vec![i];
        for j in 1..=b.len() {
            let mut cost = (row[j - 1] + 1)
                .min(prev[j] + 1)
                .min(prev[j - 1] + usize::from(a[i - 1] != b[j - 1]));
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                cost = cost.min(two_back[j - 2] + 1);
            }
            row.push(cost);
        }
        if row.iter().copied().min().unwrap_or(0) > budget {
            return false;
        }
        two_back = prev;
        prev = row;
    }
    prev[b.len()] <= budget
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn real_node_archive_vectors_match() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/rp-3h-v021/directory-oracle.json"
        ))
        .unwrap();
        let home = tempfile::tempdir().unwrap();
        let storage = Storage::open(home.path()).await.unwrap();
        for row in fixture["projects"].as_array().unwrap() {
            storage.projects.upsert(row.clone()).await.unwrap();
        }
        for row in fixture["workspaces"].as_array().unwrap() {
            storage.workspaces.upsert(row.clone()).await.unwrap();
        }
        for row in fixture["agents"].as_array().unwrap() {
            storage
                .agents
                .upsert(serde_json::from_value(row.clone()).unwrap())
                .await
                .unwrap();
        }
        for case in fixture["archives"].as_array().unwrap() {
            assert_eq!(
                list_archived(&storage, &case["request"]),
                case["output"],
                "{}",
                case["name"]
            );
        }
        for case in fixture["search"].as_array().unwrap() {
            let fields: Vec<_> = case["fields"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap())
                .collect();
            assert_eq!(
                text_matches(
                    case["query"].as_str().unwrap(),
                    &fields,
                    case["typoTolerant"] == true
                ),
                case["matched"] == true,
                "{case}"
            );
        }
    }
}

//! Codex server calls carry typed RPC ids. Paseo answers refer to a permission
//! id and use the visible question header, while Codex expects the native id.
use super::*;

#[derive(Debug)]
pub(super) enum Request {
    Approval,
    Questions(Vec<Value>),
    Elicitation,
}
impl Request {
    pub(super) fn result(&self, decision: &PermissionDecision) -> Result<Value> {
        let action = match decision {
            PermissionDecision::Allow { .. } => "accept",
            PermissionDecision::Deny { .. } => "decline",
            PermissionDecision::Cancel => "cancel",
        };
        let input = match decision {
            PermissionDecision::Allow { updated_input } => updated_input.as_ref(),
            _ => None,
        };
        match self {
            Self::Questions(questions) => {
                let answers = if action == "accept" {
                    map_answers(questions, input)?
                } else {
                    json!({})
                };
                Ok(json!({"answers":answers}))
            }
            _ if input.is_some() => Err(ProviderError::Protocol(
                "Codex approvals cannot rewrite tool input".into(),
            )),
            Self::Approval => Ok(json!({"decision":action})),
            Self::Elicitation => Ok(
                json!({"action":action,"content":(action=="accept").then(||json!({})),"_meta":null}),
            ),
        }
    }
}

fn map_answers(questions: &[Value], input: Option<&Value>) -> Result<Value> {
    let invalid = || ProviderError::Protocol("Missing question answer".into());
    let values = input.and_then(|v| v["answers"].as_object());
    // The Web client writes both header and question, overwriting shared
    // keys. Never reuse such a key for two questions (one may be secret).
    let mut owners = HashMap::new();
    for q in questions {
        let id = q["id"].as_str().ok_or_else(invalid)?;
        for field in ["header", "question"] {
            let key = q[field].as_str().ok_or_else(invalid)?;
            owners
                .entry(key)
                .and_modify(|owner| {
                    if *owner != Some(id) {
                        *owner = None;
                    }
                })
                .or_insert(Some(id));
        }
    }
    let mut answers = json!({});
    for q in questions {
        let id = q["id"].as_str().ok_or_else(invalid)?;
        let selected = values.and_then(|v| {
            [q["header"].as_str()?, q["question"].as_str()?, id]
                .into_iter()
                .filter(|key| owners.get(key).is_none_or(|owner| *owner == Some(id)))
                .find_map(|key| v.get(key))
        });
        let items: Vec<_> = match selected {
            Some(Value::String(s)) if q["multiSelect"] == true => s
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect(),
            Some(Value::String(s)) if !s.trim().is_empty() => vec![s.trim()],
            Some(Value::Array(a)) if q["multiSelect"] == true => a
                .iter()
                .map(|item| text(item).ok_or_else(invalid))
                .collect::<Result<_>>()?,
            // Older clients may only be able to approve the default choice.
            None if input.is_none() => text(&q["options"][0]["label"]).into_iter().collect(),
            _ => return Err(invalid()),
        };
        if items.is_empty() {
            return Err(invalid());
        }
        answers[id] = json!({"answers":items});
    }
    Ok(answers)
}

/// Mirror the app-server question in history without persisting secret replies.
pub fn question_timeline_item(request: &Value, response: Option<&Value>) -> Option<Value> {
    let questions = request["input"]["questions"].as_array()?;
    let mut item = json!({"type":"tool_call","callId":request["metadata"]["itemId"].as_str()?,
        "name":"request_user_input","status":"running","error":null,
        "detail":request["detail"],"metadata":{"questions":questions}});
    if let Some(response) = response {
        if response["behavior"] == "allow" {
            item["status"] = json!("completed");
            let mapped = map_answers(questions, response.get("updatedInput")).ok()?;
            let mut lines = Vec::new();
            for q in questions.iter().filter(|q| q["isSecret"] != true) {
                let id = q["id"].as_str()?;
                let answers = &mapped[id]["answers"];
                let values: Vec<_> = answers
                    .as_array()?
                    .iter()
                    .filter_map(Value::as_str)
                    .collect();
                lines.push(format!("{id}: {}", values.join(", ")));
                item["metadata"]["answers"][id] = answers.clone();
            }
            if !lines.is_empty() {
                item["detail"]["text"] = json!(format!(
                    "{}\n\nAnswers:\n\n{}",
                    request["detail"]["text"].as_str()?,
                    lines.join("\n")
                ));
            }
        } else if response["interrupt"] == true {
            item["status"] = json!("canceled");
        } else {
            item["status"] = json!("failed");
            item["error"] = json!({"message":"Question dismissed"});
        }
    }
    Some(item)
}

fn text(value: &Value) -> Option<&str> {
    value.as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn normalize(q: &Value) -> Option<Value> {
    let options: Vec<_> = q["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|o| {
            let mut option = json!({"label":text(&o["label"])?});
            if text(&o["description"]).is_some() {
                option["description"] = o["description"].clone();
            }
            Some(option)
        })
        .collect();
    let mut question = json!({
        "id":text(&q["id"])?, "header":text(&q["header"])?,
        "question":text(&q["question"])?, "options":options,
    });
    for key in ["multiSelect", "isOther", "isSecret"] {
        if q[key] == true {
            question[key] = json!(true);
        }
    }
    Some(question)
}

pub(super) fn question_request(params: &Value) -> Option<(Request, Value)> {
    let item = nonempty(params.get("itemId"))?;
    let questions: Vec<_> = params["questions"]
        .as_array()?
        .iter()
        .filter_map(normalize)
        .collect();
    let mut ids = HashSet::new();
    if questions.is_empty()
        || questions
            .iter()
            .any(|q| !ids.insert(q["id"].as_str().unwrap()))
    {
        return None;
    }
    let detail = questions
        .iter()
        .map(|q| {
            let mut line = format!(
                "{}: {}",
                q["header"].as_str().unwrap(),
                q["question"].as_str().unwrap()
            );
            let labels: Vec<_> = q["options"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|o| o["label"].as_str())
                .collect();
            if !labels.is_empty() {
                line.push_str(&format!("\nOptions: {}", labels.join(", ")));
            }
            line
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    let request = json!({"id":format!("permission-{item}"),"provider":"codex","name":"request_user_input","kind":"question","title":"Question",
        "detail":{"type":"plain_text","icon":"brain","text":detail},"input":{"questions":questions},
        "metadata":{"itemId":item,"threadId":params["threadId"],"turnId":params["turnId"],"questions":questions}});
    Some((Request::Questions(questions), request))
}

pub(super) fn elicitation(params: &Value) -> Option<(Request, Value)> {
    // Node exposes only approval forms, never URL navigation or a form whose
    // required fields would be silently omitted by an empty acceptance.
    if !matches!(params["mode"].as_str(), Some("form" | "openai/form"))
        || params["requestedSchema"]["required"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    {
        return None;
    }
    let server = text(&params["serverName"])?;
    let mut request = json!({"id":format!("permission-{}",uuid::Uuid::new_v4()),"provider":"codex","kind":"tool","name":"CodexMcpElicitation",
        "title":format!("MCP approval: {server}"),"description":params["message"].as_str()?,
        "input":{"mode":params["mode"],"requestedSchema":params["requestedSchema"],"url":params["url"]},
        "metadata":{"threadId":params["threadId"],"turnId":params["turnId"],"serverName":server,"elicitationId":params["elicitationId"]}});
    if params["_meta"]["codex_approval_kind"] == "mcp_tool_call"
        && let Some(tool) = text(&params["_meta"]["tool_name"])
    {
        request["name"] = json!(format!("{server}.{tool}"));
        request["mcp"] = json!({"server":server,"tool":tool});
    }
    Some((Request::Elicitation, request))
}

pub(super) fn async_request(item: &Value) -> Option<Value> {
    let id = nonempty(item.get("id"))?;
    let mut questions = vec![];
    for (i, q) in item["questions"].as_array()?.iter().enumerate() {
        let mut options = vec![];
        if !q["options"].is_null() {
            for label in q["options"].as_array()? {
                options.push(json!({"label":text(label)?}));
            }
        }
        questions.push(json!({
            "id":i.to_string(), "header":format!("Question {}", i+1),
            "question":text(&q["title"])?, "options":options, "isOther":true,
        }));
    }
    (!questions.is_empty()).then(|| {
        json!({
            "id":format!("permission-{id}"), "provider":"codex", "name":"request_user_input_async",
            "kind":"question", "title":"Question", "input":{"questions":questions},
        })
    })
}

#[cfg(test)]
#[path = "codex_question_history_tests.rs"]
mod boundary_tests;

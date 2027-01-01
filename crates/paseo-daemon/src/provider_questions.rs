//! Question delivery and answer translation at the Paseo permission boundary.
use super::*;

const ASYNC_QUESTIONS: &str = "codexAsyncQuestions";
const ASYNC_NAME: &str = "request_user_input_async";

fn native_thread(record: &AgentRecord) -> Option<&str> {
    (record.provider == "codex" && record.archived_at.is_none())
        .then(|| record.extra.get("providerResume")?["native_id"].as_str())
        .flatten()
}

impl ProviderRuns {
    pub(super) fn async_questions(&self, id: &str) -> Vec<Value> {
        let Some(record) = self.inner.storage.agents.get(id) else {
            return vec![];
        };
        let Some(thread) = native_thread(&record) else {
            return vec![];
        };
        record
            .extra
            .get(ASYNC_QUESTIONS)
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter(|(_, request)| request["metadata"]["threadId"] == thread)
            .map(|(_, request)| request.clone())
            .collect()
    }

    pub(super) async fn remember_async_question(
        &self,
        id: &str,
        mut request: Value,
    ) -> Result<Option<Value>> {
        let key = request["id"]
            .as_str()
            .expect("provider question id")
            .to_owned();
        let record = self
            .inner
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        let thread = native_thread(&record)
            .ok_or_else(|| DispatchError::conflict("Codex thread is unavailable"))?
            .to_owned();
        let pending = self.async_questions(id);
        if pending.iter().any(|r| r["id"] == key) {
            return Ok(None);
        }
        if pending.len() >= MAX_PENDING_PERMISSIONS {
            return Err(DispatchError::conflict("Too many pending Codex questions"));
        }
        request["metadata"]["threadId"] = json!(thread);
        let saved = request.clone();
        self.inner
            .storage
            .agents
            .update(id, move |r| {
                if native_thread(r) != Some(&thread) {
                    return Err(paseo_storage::StorageError::ResourceConflict);
                }
                let questions = r
                    .extra
                    .entry(ASYNC_QUESTIONS.into())
                    .or_insert_with(|| json!({}));
                let questions =
                    questions
                        .as_object_mut()
                        .ok_or(paseo_storage::StorageError::Invalid(
                            "Invalid stored Codex questions",
                        ))?;
                questions.retain(|_, q| q["metadata"]["threadId"] == thread);
                questions.insert(key, saved);
                Ok(())
            })
            .await?;
        Ok(Some(request))
    }

    pub(super) async fn dismiss_async_questions(&self, id: &str) -> Result<()> {
        let pending = self.async_questions(id);
        if pending.is_empty() {
            return Ok(());
        }
        self.inner
            .storage
            .agents
            .update(id, |r| {
                r.extra.remove(ASYNC_QUESTIONS);
                Ok(())
            })
            .await?;
        let resolution = json!({"behavior":"deny","interrupt":true});
        for request in pending {
            self.publish_async_resolution(id, &request, &resolution)
                .await?;
        }
        Ok(())
    }

    async fn publish_async_resolution(
        &self,
        id: &str,
        request: &Value,
        response: &Value,
    ) -> Result<Value> {
        let request_id = request["id"].as_str().ok_or_else(invalid_question)?;
        let resolution = question_resolution(response);
        self.inner
            .timeline
            .publish(id, resolution_event("codex", request_id, &resolution))
            .await?;
        if let Some(event) = question_history(request, Some(response)) {
            self.inner
                .timeline
                .publish_question_history(id, event)
                .await?;
        }
        Ok(resolution)
    }

    pub(super) async fn reply_async_question(
        &self,
        id: &str,
        request_id: &str,
        request: &Value,
        response: &Value,
    ) -> Result<Value> {
        if response["behavior"] == "allow" {
            let prompt = async_answer(request, &response["updatedInput"])?;
            validate_message_text(&prompt)?;
            let active = self
                .inner
                .active
                .read(&id.to_owned(), |run| {
                    run.filter(|r| !r.steer_tx.is_closed() && r.provider_name == "codex")
                        .map(|r| r.steer_tx.clone())
                })
                .await;
            if let Some(active) = active {
                let (ack, result) = oneshot::channel();
                let retry = || {
                    DispatchError::conflict(
                        "The active Codex turn changed. Retry sending your answer.",
                    )
                };
                active
                    .try_send(SteerCmd::Question { text: prompt, ack })
                    .map_err(|_| retry())?;
                timeout(Duration::from_secs(5), result)
                    .await
                    .map_err(|_| retry())?
                    .map_err(|_| retry())??;
            } else {
                let message_id = paseo_storage::request_fingerprint(&json!([
                    request_id,
                    request["metadata"]["threadId"]
                ]));
                self.send_with_receipt(
                    &json!({"agentId":id,"text":prompt,"messageId":message_id,"activeTurnBehavior":"queue"}),
                    true,
                    None,
                )
                .await?;
            }
        }
        let key = request_id.to_owned();
        self.inner
            .storage
            .agents
            .update(id, move |r| {
                if let Some(questions) = r
                    .extra
                    .get_mut(ASYNC_QUESTIONS)
                    .and_then(Value::as_object_mut)
                {
                    questions.remove(&key);
                }
                Ok(())
            })
            .await?;
        self.publish_async_resolution(id, request, response).await
    }
}

pub(super) fn is_async(request: &Value) -> bool {
    request["provider"] == "codex" && request["name"] == ASYNC_NAME
}

fn invalid_question() -> DispatchError {
    DispatchError::invalid("Invalid stored Codex question")
}

fn answer_text<'a>(question: &Value, input: &'a Value) -> Option<&'a str> {
    let answers = input["answers"].as_object()?;
    answers
        .get(question["id"].as_str()?)
        .or_else(|| answers.get(question["header"].as_str()?))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn async_answer(request: &Value, input: &Value) -> Result<String> {
    let mut answers = Vec::new();
    let questions = request["input"]["questions"]
        .as_array()
        .filter(|q| !q.is_empty())
        .ok_or_else(invalid_question)?;
    for question in questions {
        let title = question["question"].as_str().ok_or_else(invalid_question)?;
        let answer = answer_text(question, input)
            .ok_or_else(|| DispatchError::invalid("Missing question answer"))?;
        answers.push(format!("{title}\n{answer}"));
    }
    Ok(format!(
        "Answers to your questions:\n\n{}",
        answers.join("\n\n")
    ))
}

fn async_history(request: &Value, response: Option<&Value>) -> Option<Value> {
    let call_id = request["id"].as_str()?.strip_prefix("permission-")?;
    let mut lines = Vec::new();
    for question in request["input"]["questions"].as_array()? {
        let title = question["question"].as_str()?;
        let detail = match response.and_then(|r| answer_text(question, &r["updatedInput"])) {
            Some(answer) => answer.to_owned(),
            None => question["options"]
                .as_array()?
                .iter()
                .filter_map(|o| o["label"].as_str())
                .collect::<Vec<_>>()
                .join(", "),
        };
        lines.push(if detail.is_empty() {
            title.to_owned()
        } else {
            format!("{title}\n{detail}")
        });
    }
    if response.is_some_and(|r| r["behavior"] == "deny") {
        lines.push("Dismissed".into());
    }
    Some(
        json!({"type":"tool_call","callId":call_id,"name":ASYNC_NAME,"status":"completed","error":null,
        "detail":{"type":"plain_text","icon":"brain","text":lines.join("\n\n")}}),
    )
}

pub(super) fn question_history(request: &Value, response: Option<&Value>) -> Option<Value> {
    if request["provider"] != "codex" || request["kind"] != "question" {
        return None;
    }
    let item = match request["name"].as_str()? {
        ASYNC_NAME => async_history(request, response)?,
        "request_user_input" => paseo_providers::codex::question_timeline_item(request, response)?,
        _ => return None,
    };
    Some(json!({"type":"timeline","provider":"codex","item":item}))
}

pub(super) fn question_resolution(response: &Value) -> Value {
    // Do not echo raw answers (including isSecret values) on the session bus.
    if response["interrupt"] == true {
        json!({"behavior":"deny","interrupt":true})
    } else {
        json!({"behavior":response["behavior"]})
    }
}

pub(super) fn resolution_event(provider: &str, request_id: &str, resolution: &Value) -> Value {
    json!({"type":"permission_resolved","provider":provider,"requestId":request_id,"resolution":resolution})
}

pub(super) fn request_event(provider: &str, request: Value) -> Value {
    json!({"type":"permission_requested","provider":provider,"request":request})
}

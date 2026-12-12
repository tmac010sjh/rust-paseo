//! Codex chat rewind: immutable source, bounded native history, fork then rebind.
//! Published helper: @getpaseo/server v0.21.0 providers/codex/rewind.js.
use super::*;
use crate::contract::{ConversationRewindCut as Cut, RewindFailure, RewindResult};

const MAX_PROMPTS: usize = 8192;
const MAX_ROWS: usize = 65536;
const MAX_PAGES: usize = 256;
const MAX_INDEX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub(super) struct Rewind {
    request_id: u64,
    target: String,
    stage: Stage,
    prompts: Vec<(String, Option<String>)>,
    ids: HashSet<String>,
    cursors: HashSet<String>,
    rows: usize,
    bytes: usize,
    pages: usize,
}
#[derive(Debug)]
enum Stage {
    Metadata,
    Legacy,
    Items,
    Fork {
        cut: Cut,
        num_turns: usize,
        rollback: bool,
    },
    Rollback {
        cut: Cut,
        fork_id: String,
    },
}

/// The published helper counts submitted user messages, while native rollback
/// removes whole turns. Shared-turn targets can therefore retire an earlier row.
pub(super) fn plan(
    prompts: &[(String, Option<String>)],
    target: &str,
    rollback: bool,
) -> Option<(Cut, usize, Option<String>)> {
    let index = prompts.iter().position(|(id, _)| id == target)?;
    let num_turns = prompts.len() - index;
    let turn_start = |mut end: usize| {
        if let Some(turn) = &prompts[end].1 {
            while end > 0 && prompts[end - 1].1.as_ref() == Some(turn) {
                end -= 1;
            }
        }
        end
    };
    let start = if rollback {
        let mut start = prompts.len();
        for _ in 0..num_turns {
            if start == 0 {
                break;
            }
            start = turn_start(start - 1);
        }
        start
    } else {
        prompts[index].1.as_ref()?;
        turn_start(index)
    };
    let cut = if start == index {
        Cut::AtTarget {}
    } else {
        Cut::After {
            retained_message_id: start.checked_sub(1).map(|i| prompts[i].0.clone()),
        }
    };
    Some((cut, num_turns, prompts[index].1.clone()))
}

pub(super) fn rollback_available(agent: Option<&str>) -> bool {
    // Same version triplet test as the published helper; an unparseable agent is legacy.
    let Some(agent) = agent else {
        return true;
    };
    for (offset, ch) in agent.char_indices() {
        if !ch.is_ascii_digit() {
            continue;
        }
        let mut rest = &agent[offset..];
        let mut version = [0u64; 3];
        let mut valid = true;
        for (index, part) in version.iter_mut().enumerate() {
            let n = rest.bytes().take_while(u8::is_ascii_digit).count();
            let Some(value) = rest.get(..n).and_then(|s| s.parse().ok()) else {
                valid = false;
                break;
            };
            *part = value;
            rest = &rest[n..];
            if index < 2 {
                if let Some(next) = rest.strip_prefix('.') {
                    rest = next;
                } else {
                    valid = false;
                    break;
                }
            }
        }
        if valid {
            return version < [0, 156, 0];
        }
    }
    true
}

impl Rewind {
    fn collect(&mut self, item: &Value, turn: Option<&str>) -> Result<()> {
        self.rows += 1;
        if self.rows > MAX_ROWS {
            return Err(ProviderError::Protocol(
                "Codex rewind history row budget exceeded".into(),
            ));
        }
        if item["type"] != "userMessage" {
            return Ok(());
        }
        let id = nonempty(item.get("id"))
            .filter(|id| id.len() <= 1024)
            .ok_or_else(|| ProviderError::Protocol("Invalid Codex rewind prompt ID".into()))?;
        if turn.is_some_and(|id| id.is_empty() || id.len() > 1024) {
            return Err(ProviderError::Protocol(
                "Invalid Codex rewind turn ID".into(),
            ));
        }
        if !self.ids.insert(id.to_owned()) {
            if let Some(turn) = turn
                && let Some((_, native)) = self.prompts.iter_mut().find(|(found, _)| found == id)
            {
                *native = Some(turn.to_owned());
            }
            return Ok(());
        }
        self.bytes = self
            .bytes
            .saturating_add(id.len() + turn.map_or(0, str::len));
        if self.prompts.len() >= MAX_PROMPTS || self.bytes > MAX_INDEX_BYTES {
            return Err(ProviderError::Protocol(
                "Codex rewind prompt index exceeds budget".into(),
            ));
        }
        self.prompts.push((id.to_owned(), turn.map(str::to_owned)));
        Ok(())
    }
}

impl CodexCodec {
    pub(super) fn begin_rewind(&mut self, request_id: u64, target: String) -> Vec<Action> {
        if self.state != CodexState::Ready
            || self.turn.is_some()
            || self.rewind.is_some()
            || self.thread.is_none()
            || target.is_empty()
            || target.len() > 1024
        {
            return vec![Action::RewindComplete {
                request_id,
                result: Err(RewindFailure::NotApplied),
            }];
        }
        self.rewind = Some(Rewind {
            request_id,
            target,
            stage: Stage::Metadata,
            prompts: vec![],
            ids: HashSet::new(),
            cursors: HashSet::new(),
            rows: 0,
            bytes: 0,
            pages: 0,
        });
        vec![self.rpc(
            "thread/read",
            json!({"threadId":self.thread,"includeTurns":false}),
            Pending::Rewind,
        )]
    }
    fn rewind_done(
        &mut self,
        request_id: u64,
        result: std::result::Result<RewindResult, RewindFailure>,
    ) -> Vec<Action> {
        self.rewind = None;
        vec![Action::RewindComplete { request_id, result }]
    }
    pub(super) fn rewind_failed(&mut self) -> Vec<Action> {
        let Some(rewind) = self.rewind.take() else {
            return vec![];
        };
        self.rewind_done(rewind.request_id, Err(RewindFailure::NotApplied))
    }
    pub(super) fn rewind_response(&mut self, result: &Value) -> Result<Vec<Action>> {
        let Some(mut rewind) = self.rewind.take() else {
            return Ok(vec![]);
        };
        let id = rewind.request_id;
        let next = self.advance_rewind(&mut rewind, result);
        match next {
            Ok(Some(action)) => {
                if !matches!(action, Action::RewindComplete { .. }) {
                    self.rewind = Some(rewind);
                }
                Ok(vec![action])
            }
            Ok(None) => Ok(vec![]),
            Err(_) => Ok(self.rewind_done(id, Err(RewindFailure::NotApplied))),
        }
    }
    fn advance_rewind(&mut self, rewind: &mut Rewind, result: &Value) -> Result<Option<Action>> {
        let invalid = || ProviderError::Protocol("Invalid Codex rewind response".into());
        match &rewind.stage {
            Stage::Metadata => {
                let thread = result["thread"].as_object().ok_or_else(invalid)?;
                match thread.get("historyMode").and_then(Value::as_str) {
                    Some("paginated") => {
                        rewind.stage = Stage::Items;
                        return Ok(Some(self.rpc(
                            "thread/items/list",
                            json!({"threadId":self.thread,"limit":100,"sortDirection":"asc"}),
                            Pending::Rewind,
                        )));
                    }
                    None if thread.contains_key("historyMode") => return Err(invalid()),
                    Some(mode) if mode != "legacy" => return Err(invalid()),
                    _ => {}
                }
                rewind.stage = Stage::Legacy;
                return Ok(Some(self.rpc(
                    "thread/read",
                    json!({"threadId":self.thread,"includeTurns":true}),
                    Pending::Rewind,
                )));
            }
            Stage::Legacy => {
                let turns = result["thread"]["turns"].as_array().ok_or_else(invalid)?;
                for turn in turns {
                    let native = match turn.get("id") {
                        Some(Value::String(id)) => Some(id.as_str()),
                        None => None,
                        _ => return Err(invalid()),
                    };
                    if let Some(items) = turn.get("items") {
                        for item in items.as_array().ok_or_else(invalid)? {
                            rewind.collect(item, native)?;
                        }
                    }
                }
            }
            Stage::Items => {
                rewind.pages += 1;
                if rewind.pages > MAX_PAGES {
                    return Err(invalid());
                }
                for row in result["data"].as_array().ok_or_else(invalid)? {
                    let turn = row["turnId"].as_str().ok_or_else(invalid)?;
                    rewind.collect(row.get("item").ok_or_else(invalid)?, Some(turn))?;
                }
                match result.get("nextCursor") {
                    Some(Value::String(cursor))
                        if !cursor.is_empty()
                            && cursor.len() <= 4096
                            && rewind.cursors.insert(cursor.clone()) =>
                    {
                        return Ok(Some(self.rpc("thread/items/list", json!({"threadId":self.thread,"limit":100,"sortDirection":"asc","cursor":cursor}), Pending::Rewind)));
                    }
                    None | Some(Value::Null) => {}
                    _ => return Err(invalid()),
                }
            }
            Stage::Fork {
                cut,
                num_turns,
                rollback,
            } => {
                let fork = valid_fork(result, self.spec.as_ref().unwrap())?;
                if Some(fork.as_str()) == self.thread.as_deref() {
                    return Err(invalid());
                }
                if *rollback {
                    let num_turns = *num_turns;
                    rewind.stage = Stage::Rollback {
                        cut: cut.clone(),
                        fork_id: fork.clone(),
                    };
                    return Ok(Some(self.rpc(
                        "thread/rollback",
                        json!({"threadId":fork,"numTurns":num_turns}),
                        Pending::Rewind,
                    )));
                }
                let cut = cut.clone();
                return Ok(Some(self.bind_rewind(rewind.request_id, fork, cut)));
            }
            Stage::Rollback { cut, fork_id } => {
                if result["thread"]["id"].as_str() != Some(fork_id) {
                    return Err(invalid());
                }
                return Ok(Some(self.bind_rewind(
                    rewind.request_id,
                    fork_id.clone(),
                    cut.clone(),
                )));
            }
        }
        let rollback = self.rollback_available && !matches!(rewind.stage, Stage::Items);
        let (cut, num_turns, turn_id) =
            plan(&rewind.prompts, &rewind.target, rollback).ok_or_else(invalid)?;
        let spec = self.spec.as_ref().unwrap();
        let (approval, sandbox, _) = self.policy();
        let mut params = json!({"threadId":self.thread,"cwd":spec.cwd,"model":spec.model,"serviceTier":null,
            "config":{"approval_policy":approval,"sandbox_mode":sandbox},"excludeTurns":true,"persistExtendedHistory":true});
        if !rollback {
            params["beforeTurnId"] = json!(turn_id);
        }
        rewind.stage = Stage::Fork {
            cut,
            num_turns,
            rollback,
        };
        Ok(Some(self.rpc("thread/fork", params, Pending::Rewind)))
    }
    fn bind_rewind(&mut self, request_id: u64, fork: String, cut: Cut) -> Action {
        self.thread = Some(fork.clone());
        Action::RewindComplete {
            request_id,
            result: Ok(RewindResult {
                cut,
                persistence: ResumeHandle {
                    provider: ProviderKind::Codex,
                    native_id: fork,
                    cwd: self.spec.as_ref().unwrap().cwd.clone(),
                },
            }),
        }
    }
}
fn valid_fork(result: &Value, spec: &SessionSpec) -> Result<String> {
    let valid = result["thread"]["id"]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 1024)
        .filter(|_| {
            result["model"].is_string()
                && result["modelProvider"].is_string()
                && result
                    .get("serviceTier")
                    .is_some_and(|s| s.is_null() || s.is_string())
                && ["approvalPolicy", "approvalsReviewer", "sandbox"]
                    .iter()
                    .all(|key| result.get(key).is_some())
                && result
                    .get("reasoningEffort")
                    .is_none_or(|value| value.is_null() || value.is_string())
                && ["sessionId", "forkedFromId"].iter().all(|key| {
                    result["thread"].get(key).is_none_or(|value| {
                        value.is_string() || (*key == "forkedFromId" && value.is_null())
                    })
                })
                && ["runtimeWorkspaceRoots", "instructionSources"]
                    .iter()
                    .all(|key| {
                        result.get(key).is_none_or(|value| {
                            value
                                .as_array()
                                .is_some_and(|values| values.iter().all(Value::is_string))
                        })
                    })
                && result["cwd"]
                    .as_str()
                    .is_some_and(|cwd| std::path::Path::new(cwd) == spec.cwd)
        });
    valid
        .map(str::to_owned)
        .ok_or_else(|| ProviderError::Protocol("Invalid Codex fork response".into()))
}

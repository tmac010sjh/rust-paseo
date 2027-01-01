//! Offline W2.2 probe used by validation/run_w22.py. No credentials or API access.
use paseo_providers::{ProviderRegistry, contract::*};
use serde_json::json;
use std::{collections::BTreeMap, time::Duration};
use tokio::time::{Instant, timeout};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let provider = ProviderKind::try_from(args[1].as_str())?;
    let turns: usize = args[4].parse()?;
    if turns == 0 {
        return Err("turn count must be positive".into());
    }
    let mut spec = SessionSpec::new(provider, &args[2], &args[3]);
    spec.env = BTreeMap::from([
        ("HOME".into(), args[3].clone()),
        ("CODEX_HOME".into(), args[3].clone()),
        ("TMPDIR".into(), args[3].clone()),
        ("MOCK_PROVIDER".into(), args[1].clone()),
        (
            "MOCK_SCENARIO".into(),
            if provider == ProviderKind::Codex {
                "mixed_context"
            } else {
                "normal"
            }
            .into(),
        ),
        ("PYTHONDONTWRITEBYTECODE".into(), "1".into()),
    ]);
    spec.handshake_timeout = Duration::from_secs(10);
    let started = Instant::now();
    let mut session = ProviderRegistry::new().spawn(spec).await?;
    // Always reap the peer before propagating unexpected events and timeouts.
    let observed = observe(&mut session, provider, turns, started).await;
    let closed = session.close().await;
    let Observation {
        ready_ms,
        mut latencies,
        summaries,
    } = observed?;
    let report = closed?;
    if report.pending_count != 0 || report.error.is_some() {
        return Err(format!("exit: {report:?}").into());
    }
    if session.events.recv().await.is_some() {
        return Err("unexpected trailing event".into());
    }
    latencies.sort_by(f64::total_cmp);
    let hwm_kib = std::fs::read_to_string("/proc/self/status")?
        .lines()
        .find_map(|line| {
            line.strip_prefix("VmHWM:")
                .and_then(|value| value.split_whitespace().next()?.parse::<u64>().ok())
        })
        .ok_or("missing RSS")?;
    println!(
        "{}",
        json!({"provider":args[1],"turns":turns,"summaries":summaries,
        "ready_ms":ready_ms,"elapsed_ms":started.elapsed().as_secs_f64()*1000.0,
        "p99_turn_ms":latencies[((turns*99).div_ceil(100)-1).min(turns-1)],
        "max_turn_ms":latencies[turns-1], "latencies_ms":latencies,
        "hwm_kib":hwm_kib,"pending_count":report.pending_count})
    );
    Ok(())
}

struct Observation {
    ready_ms: f64,
    latencies: Vec<f64>,
    summaries: Vec<serde_json::Value>,
}

async fn observe(
    session: &mut paseo_providers::SessionHandle,
    provider: ProviderKind,
    turns: usize,
    started: Instant,
) -> std::result::Result<Observation, Box<dyn std::error::Error>> {
    loop {
        match timeout(Duration::from_secs(10), session.events.recv())
            .await?
            .ok_or("closed before ready")?
        {
            ProviderEvent::Ready => break,
            ProviderEvent::PersistenceUpdated(_) => {}
            e => return Err(format!("initialization: {e:?}").into()),
        }
    }
    let ready_ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut latencies = Vec::new();
    let mut summaries = Vec::new();
    for ordinal in 0..turns {
        let sent = Instant::now();
        let id = format!("local-{ordinal}");
        session
            .send(Command::Send {
                turn_id: id.clone(),
                text: "offline prompt".into(),
            })
            .await?;
        let (mut text, mut thinking, mut tools, mut permissions) =
            (String::new(), String::new(), 0, 0);
        let mut declared_child = false;
        loop {
            match timeout(Duration::from_secs(10), session.events.recv())
                .await?
                .ok_or("closed during turn")?
            {
                ProviderEvent::PersistenceUpdated(_) => {}
                ProviderEvent::ProviderSubagent { turn_id, event }
                    if provider == ProviderKind::Claude
                        && turn_id == id
                        && !declared_child
                        && event
                            == json!({"type":"upsert","id":"child-tool","title":"Claude subagent",
                        "description":null,"status":"running","toolCallId":"child-tool"}) =>
                {
                    declared_child = true;
                }
                ProviderEvent::TextDelta {
                    turn_id,
                    text: delta,
                    ..
                } if turn_id == id => text.push_str(&delta),
                ProviderEvent::ThinkingDelta { turn_id, text, .. } if turn_id == id => {
                    thinking.push_str(&text)
                }
                ProviderEvent::ToolCall { turn_id, .. } if turn_id == id => tools += 1,
                ProviderEvent::PermissionRequest {
                    turn_id,
                    request_id,
                    ..
                } if turn_id.as_ref() == Some(&id) => {
                    permissions += 1;
                    session
                        .send(Command::ReplyPermission {
                            request_id,
                            decision: PermissionDecision::Allow {
                                updated_input: if provider == ProviderKind::Claude {
                                    Some(json!({"command":"echo allowed"}))
                                } else {
                                    None
                                },
                            },
                        })
                        .await?;
                }
                ProviderEvent::TurnFinished {
                    outcome: TurnOutcome::Completed,
                    turn_id,
                } if turn_id == id => break,
                e => return Err(format!("turn: {e:?}").into()),
            }
        }
        if provider == ProviderKind::Claude && ordinal == 0 && !declared_child {
            return Err("missing Claude child declaration".into());
        }
        latencies.push(sent.elapsed().as_secs_f64() * 1000.0);
        summaries.push(json!({"text":text,"thinking":thinking,"tools":tools,"permissions":permissions,"outcome":"completed"}));
    }
    Ok(Observation {
        ready_ms,
        latencies,
        summaries,
    })
}

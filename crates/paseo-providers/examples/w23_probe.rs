//! Synthetic W2.3 protocol probe. See core PRD §5.2 for the evidence boundary.
use paseo_providers::{ProviderRegistry, contract::*};
use serde_json::json;
use std::time::Duration;
use tokio::time::{Instant, timeout};

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 5 {
        return Err(
            "usage: w23_probe <fake_agy> <temporary-home> <turns> <stream|done_only>".into(),
        );
    }
    let turns: usize = args[3].parse()?;
    if turns == 0 {
        return Err("turn count must be positive".into());
    }
    let mut spec = SessionSpec::new(ProviderKind::Antigravity, &args[1], &args[2]);
    for key in [
        "HOME",
        "TMPDIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_CACHE_HOME",
    ] {
        spec.env.insert(key.into(), args[2].clone());
    }
    spec.env.insert("FAKE_AGY_SHAPE".into(), args[4].clone());
    spec.env
        .insert("PYTHONDONTWRITEBYTECODE".into(), "1".into());
    let started = Instant::now();
    let mut session = ProviderRegistry::new().spawn(spec).await?;
    let (mut ready, mut native) = (false, false);
    while !ready || !native {
        match timeout(Duration::from_secs(10), session.events.recv())
            .await?
            .ok_or("closed before ready")?
        {
            ProviderEvent::Ready => ready = true,
            ProviderEvent::PersistenceUpdated(handle) => {
                if handle.native_id != "agy-native" {
                    return Err("wrong handle".into());
                }
                native = true;
            }
            event => return Err(format!("initialization: {event:?}").into()),
        }
    }
    let ready_ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut summaries = vec![];
    let mut latencies = vec![];
    for ordinal in 0..turns {
        let sent = Instant::now();
        let id = format!("local-{ordinal}");
        session
            .send(Command::Send {
                turn_id: id.clone(),
                text: "offline prompt".into(),
            })
            .await?;
        let (mut text, mut thinking, mut tools, mut results) = (String::new(), String::new(), 0, 0);
        loop {
            match timeout(Duration::from_secs(10), session.events.recv())
                .await?
                .ok_or("closed during turn")?
            {
                ProviderEvent::TextDelta {
                    turn_id,
                    text: delta,
                    ..
                } => {
                    assert_eq!(turn_id, id);
                    text.push_str(&delta);
                }
                ProviderEvent::ThinkingDelta { turn_id, text, .. } => {
                    assert_eq!(turn_id, id);
                    thinking.push_str(&text);
                }
                ProviderEvent::ToolCall { turn_id, .. } => {
                    assert_eq!(turn_id, id);
                    tools += 1;
                }
                ProviderEvent::ToolResult {
                    turn_id,
                    result,
                    is_error,
                    ..
                } => {
                    assert_eq!(turn_id, id);
                    assert!(!is_error);
                    assert_eq!(result, "ok");
                    results += 1;
                }
                ProviderEvent::TurnFinished {
                    turn_id,
                    outcome: TurnOutcome::Completed,
                } => {
                    assert_eq!(turn_id, id);
                    break;
                }
                event => return Err(format!("turn: {event:?}").into()),
            }
        }
        latencies.push(sent.elapsed().as_secs_f64() * 1000.0);
        summaries.push(json!({"text":text,"thinking":thinking,"tools":tools,"tool_results":results,"permissions":0,"outcome":"completed"}));
    }
    let report = session.close().await?;
    if report.pending_count != 0 || report.error.is_some() {
        return Err(format!("exit: {report:?}").into());
    }
    if session.events.recv().await.is_some() {
        return Err("trailing event".into());
    }
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut sorted = latencies.clone();
    sorted.sort_by(f64::total_cmp);
    let hwm_kib = std::fs::read_to_string("/proc/self/status")?
        .lines()
        .find_map(|line| {
            line.strip_prefix("VmHWM:")
                .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
        })
        .ok_or("missing RSS")?;
    println!(
        "{}",
        json!({"implementation":"rust","shape":args[4],"turns":turns,"summaries":summaries,
        "ready_ms":ready_ms,"elapsed_ms":elapsed_ms,"p99_turn_ms":sorted[(turns*99).div_ceil(100)-1],
        "latencies_ms":latencies,"hwm_kib":hwm_kib,"pending_count":report.pending_count})
    );
    Ok(())
}

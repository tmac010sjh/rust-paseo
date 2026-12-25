//! One end-to-end budget, including target resolution and batch stops.
use super::*;

const STOP_BUDGET: Duration = Duration::from_secs(12);

pub(super) async fn execute(
    args: StopArgs,
    global: &GlobalArgs,
    target: &DaemonTarget,
    auth_home: &Path,
) -> Result<(), CliError> {
    let mut phase = "connect";
    let mut current = None;
    let mut completed = Vec::new();
    let result = tokio::time::timeout(STOP_BUDGET, async {
        let mut client = Client::connect(target, auth_home).await?;
        phase = "resolve_agents";
        let mut ids = Vec::new();
        if let Some(id) = args.id {
            current = Some(id.clone());
            ids.push(agent(&mut client, &id).await?.id);
        } else {
            let cwd = args.cwd.as_deref().map(user_path).transpose()?;
            for entry in directory(
                &mut client,
                json!({"type":"fetch_agents_request","filter":{"includeBackground":true}}),
            )
            .await?
            {
                let snapshot = decode_agent(entry["agent"].clone())?;
                if snapshot.status == "running"
                    && (args.all
                        || cwd
                            .as_deref()
                            .is_some_and(|cwd| Path::new(&snapshot.cwd) == cwd))
                {
                    ids.push(snapshot.id);
                }
            }
        }
        phase = "cancel_agent";
        for id in ids {
            current = Some(id.clone());
            client
                .request(
                    json!({"type":"cancel_agent_request","agentId":id}),
                    RPC_TIMEOUT,
                )
                .await?;
            completed.push(id);
        }
        Ok::<_, CliError>(())
    })
    .await
    .unwrap_or_else(|_| {
        Err(CliError::new(
            "STOP_TIMEOUT",
            "Stop exceeded its 12s total deadline; unacknowledged targets have an unknown outcome",
        ))
    });
    if let Err(mut error) = result {
        error.details = Some(format!(
            "phase={phase}; currentAgent={}; confirmedStopped={}; requestPrefix=cli-{}-; inspect the target and retry stop to confirm termination",
            current.as_deref().unwrap_or("none"),
            serde_json::to_string(&completed).expect("IDs"),
            std::process::id(),
        ));
        return Err(error);
    }
    data_output(
        json!({"stoppedCount":completed.len(),"agentIds":completed}),
        completed,
        &[],
        global,
    )
}

//! Offline harness for the independent Oracle. Not a product CLI transport.
//! Input is one synthetic corpus document on stdin; stdout is one JSON document.
use paseo_cli::{
    args::{Cli, Command, GlobalArgs},
    model::*,
    output::CommandOutput,
    timeline::*,
};
use serde_json::{Value, json};
use std::io::Read;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let corpus: Value = serde_json::from_str(&input)?;
    let agents: Vec<AgentSnapshot> = serde_json::from_value(corpus["agents"].clone())?;
    let now = corpus["nowMs"].as_i64().ok_or("missing nowMs")?;
    let home = corpus["home"].as_str().ok_or("missing synthetic home")?;
    let mut list_cases = Vec::new();
    for case in corpus["listCases"].as_array().ok_or("missing listCases")? {
        let mut argv = vec!["rust-paseo".to_owned(), "ls".to_owned()];
        for arg in case.as_array().ok_or("invalid argv")? {
            argv.push(arg.as_str().ok_or("invalid arg")?.into());
        }
        let cli = Cli::try_parse_from(argv)?;
        let Command::Ls(args) = cli.command else {
            unreachable!()
        };
        list_cases.push(json!({"fetchOptions": list_fetch_options(&args)?, "data": list_summary(&agents, &args, now, home)}));
    }
    let mut logs = Vec::new();
    let timeline = corpus["timeline"].as_array().ok_or("missing timeline")?;
    for filter in [
        None,
        Some("text"),
        Some("tools"),
        Some("errors"),
        Some("permissions"),
        Some("MESSAGE"),
    ] {
        for tail in [None, Some(0), Some(1), Some(3), Some(100)] {
            logs.push(json!({
                "snapshot": logs_snapshot("agent-fixture", timeline, filter, tail),
                "follow": timeline.iter().filter_map(|item| follow_json_item(item, filter)).collect::<String>(),
            }));
        }
    }
    let mut histories = Vec::new();
    for case in corpus
        .get("historyCases")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let mut reader = HistoryReader::new(
            case["tail"].as_u64().map(|n| n as usize),
            case["sinceMs"].as_i64(),
        );
        let mut requests = Vec::new();
        for page in case["pages"].as_array().ok_or("invalid history pages")? {
            let request = reader.request().ok_or("unexpected extra page")?;
            requests.push(json!({"direction": if request.before.is_some() { "before" } else { "tail" }, "cursor": request.before, "limit": request.limit, "projection": "projected"}));
            if page.get("messageTooLarge").and_then(Value::as_bool) == Some(true) {
                reader.message_too_large()?;
            } else {
                reader.accept_page(serde_json::from_value(page.clone())?)?;
            }
        }
        histories.push(json!({"requests": requests, "items": reader.finish()?}));
    }
    let json_args = GlobalArgs {
        json: true,
        ..GlobalArgs::default()
    };
    let inspect = agents
        .iter()
        .map(|agent| {
            let output = CommandOutput {
                data: inspect_summary(agent),
                quiet_ids: vec![agent.id.clone()],
                columns: vec![],
            };
            serde_json::from_str::<Value>(&output.render(&json_args)).unwrap()
        })
        .collect::<Vec<_>>();
    let output = json!({
        "inspect": inspect,
        "run": agents.iter().map(run_summary).collect::<Vec<_>>(),
        "list": list_cases,
        "send": corpus["receipts"].as_array().ok_or("missing receipts")?.iter().map(|r| send_no_wait_summary("agent-fixture", r)).collect::<Vec<_>>(),
        "workspaces": corpus["workspaces"].as_array().ok_or("missing workspaces")?.iter().map(workspace_summary).collect::<Vec<_>>(),
        "projects": corpus["projects"].as_array().ok_or("missing projects")?.iter().map(project_summary).collect::<Vec<_>>(),
        "logs": logs,
        "histories": histories,
    });
    println!("{}", serde_json::to_string(&output)?);
    Ok(())
}

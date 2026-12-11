//! Shared by the offline golden test and the differential-oracle example.
use paseo_cli::{
    args::{Cli, Command},
    model::{self, AgentSnapshot},
    timeline,
};
use serde_json::{Value, json};

pub fn projections(fixture: &Value) -> Vec<Value> {
    let agents: Vec<AgentSnapshot> = serde_json::from_value(fixture["agents"].clone()).unwrap();
    let now = model::timestamp_ms(fixture["now"].as_str().unwrap()).unwrap();
    let user_home = fixture["userHome"].as_str().unwrap();
    fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|test| {
            let input = &test["input"];
            let agent = || &agents[input["agentIndex"].as_u64().unwrap() as usize];
            let actual = match test["kind"].as_str().unwrap() {
                "inspect" => model::inspect_summary(agent()),
                "run" | "import" => model::run_summary(agent()),
                "list" | "list_options" => {
                    let argv: Vec<_> = ["rust-paseo", "ls"]
                        .into_iter()
                        .chain(
                            input["args"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .map(|arg| arg.as_str().unwrap()),
                        )
                        .collect();
                    let Command::Ls(args) = Cli::try_parse_from(argv).unwrap().command else {
                        unreachable!()
                    };
                    if test["kind"] == "list_options" {
                        model::list_fetch_options(&args).unwrap()
                    } else {
                        model::list_summary(&agents, &args, now, user_home)
                    }
                }
                "send" => model::send_no_wait_summary(
                    input["agentId"].as_str().unwrap(),
                    &input["receipt"],
                ),
                "workspace" => model::workspace_summary(input),
                "project" => model::project_summary(input),
                "logs" => timeline::logs_snapshot(
                    input["agentId"].as_str().unwrap(),
                    input["items"].as_array().unwrap(),
                    input["filter"].as_str(),
                    input["tail"].as_u64().map(|n| n as usize),
                ),
                kind => panic!("Unknown fixture kind: {kind}"),
            };
            json!({"name": test["name"], "actual": actual})
        })
        .collect()
}

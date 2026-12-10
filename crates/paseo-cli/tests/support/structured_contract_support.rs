use paseo_cli::{
    args::{Cli, Command},
    execute::{validate, workspace_source},
    structured::{self, Schema},
};
use serde_json::{Value, json};
use std::path::Path;

pub fn structured_cases(cases: &Value) -> Value {
    json!(
        cases
            .as_array()
            .unwrap()
            .iter()
            .map(|case| {
                let schema = Schema::load(&case["schema"].to_string()).unwrap();
                let base = schema.prompt("  fixture prompt  ");
                let mut attempts = 0;
                for response in case["responses"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .take(structured::MAX_RETRIES + 1)
                {
                    attempts += 1;
                    match schema.validate_response(response.as_str().unwrap()) {
                        Ok(value) => {
                            return json!({"name":case["name"], "value":value, "attempts":attempts});
                        }
                        Err(errors) => {
                            let retry = structured::retry_prompt(&base, &errors);
                            assert!(retry.starts_with(&base));
                            assert!(retry.ends_with(
                                "Respond again with JSON only that matches the schema."
                            ));
                        }
                    }
                }
                json!({"name":case["name"], "failed":true, "attempts":attempts})
            })
            .collect::<Vec<_>>()
    )
}

pub fn worktree_cases(cases: &Value) -> Value {
    json!(
        cases
            .as_array()
            .unwrap()
            .iter()
            .map(|case| {
                let argv = ["rust-paseo", "run", "fixture prompt", "--provider", "pi"]
                    .into_iter()
                    .chain(
                        case["args"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|s| s.as_str().unwrap()),
                    );
                let cli = Cli::try_parse_from(argv).unwrap();
                let Command::Run(args) = &cli.command else {
                    unreachable!()
                };
                match validate(&cli.command)
                    .and_then(|_| workspace_source(args, Path::new("/fixture/repo")))
                {
                    Ok(source) => json!({"name":case["name"], "source":source}),
                    Err(error) => json!({"name":case["name"], "code":error.code}),
                }
            })
            .collect::<Vec<_>>()
    )
}

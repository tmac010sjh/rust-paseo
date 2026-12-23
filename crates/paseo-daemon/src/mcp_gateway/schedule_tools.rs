//! Advertise the upstream management surface without claiming that a Rust
//! scheduler exists. All nine handlers share the same fail-closed result.
use serde_json::{Value, json};

use super::{Tool, ToolError};

pub(super) fn register(tools: &mut Vec<Tool>) {
    let mut add = |name: &str, description: &str, schema: Value| {
        tools.push(Tool::new(
            name,
            format!("{description} (unavailable in this Rust daemon)."),
            schema,
            |_| async {
                Err(ToolError::new(
                    "SCHEDULE_UNAVAILABLE",
                    "Schedule management is not implemented by this Rust daemon",
                ))
            },
        ));
    };
    let empty = json!({"type":"object","properties":{},"additionalProperties":false});
    add("list_schedules", "List configured schedules", empty.clone());
    let mut by_id = empty.clone();
    by_id["properties"]["id"] = json!({"type":"string","minLength":1,"maxLength":200});
    by_id["required"] = json!(["id"]);
    for (name, description) in [
        ("inspect_schedule", "Inspect a schedule"),
        ("pause_schedule", "Pause a schedule"),
        ("resume_schedule", "Resume a schedule"),
        ("delete_schedule", "Delete a schedule"),
        ("schedule_logs", "List past schedule runs"),
        ("run_schedule_once", "Run a schedule immediately"),
    ] {
        add(name, description, by_id.clone());
    }
    let mut create = empty;
    create["properties"] = json!({
        "prompt":{"type":"string","minLength":1,"maxLength":1048576},
        "cron":{"type":"string","minLength":1,"maxLength":256},
        "timezone":{"type":"string","minLength":1,"maxLength":128},
        "name":{"type":"string","maxLength":256},
        "provider":{"type":"string","minLength":1,"maxLength":256},
        "cwd":{"type":"string","minLength":1,"maxLength":4096},
        "archiveOnFinish":{"type":"boolean"},
        "maxRuns":{"type":"integer","minimum":1,"maximum":9007199254740991_u64},
        "expiresIn":{"type":"string","minLength":1,"maxLength":128}
    });
    for key in ["prompt", "cron", "timezone", "provider", "cwd", "expiresIn"] {
        create["properties"][key]["pattern"] = json!(r"\S");
    }
    let mut update = by_id;
    let fields = &mut update["properties"];
    fields
        .as_object_mut()
        .unwrap()
        .extend(create["properties"].as_object().unwrap().clone());
    fields["name"]["type"] = json!(["string", "null"]);
    fields["maxRuns"]["type"] = json!(["integer", "null"]);
    fields["clearExpires"] = json!({"type":"boolean"});
    for field in ["model", "mode"] {
        fields[field] =
            json!({"type":["string","null"],"minLength":1,"maxLength":256,"pattern":r"\S"});
    }
    update["dependentSchemas"] = json!({
        "timezone":{"type":"object","properties":{"cron":{}},"required":["cron"]},
        "expiresIn":{"type":"object","properties":{"clearExpires":{"type":"boolean","enum":[false]}}}
    });
    // Only an agent-scoped caller could supply a provider by inheritance.
    create["required"] = json!(["prompt", "cron", "provider"]);
    create["properties"]["isolation"] = json!({"type":"string","enum":["local","worktree"]});
    add("create_schedule", "Create a recurring schedule", create);
    add("update_schedule", "Update an existing schedule", update);
}

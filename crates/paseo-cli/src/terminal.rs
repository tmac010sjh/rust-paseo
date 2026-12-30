//! Terminal and trusted workspace service commands over the session transport.
#[path = "terminal_output.rs"]
mod presentation;
use super::{data_output, directory, user_path};
use crate::{
    CliError,
    args::*,
    client::{Client, RPC_TIMEOUT},
    target::resolve_path,
};
use serde_json::{Value, json};
use std::path::Path;

type Result<T> = std::result::Result<T, CliError>;

fn invalid() -> CliError {
    CliError::new("PROTOCOL_ERROR", "Malformed terminal response")
}
fn field<'a>(row: &'a Value, key: &str) -> Result<&'a str> {
    row[key].as_str().ok_or_else(invalid)
}
fn entry(row: &Value) -> Result<Value> {
    Ok(
        json!({"id":field(row,"id")?, "workspaceId":field(row,"workspaceId")?, "cwd":field(row,"cwd")?, "name":field(row,"name")?}),
    )
}

async fn list(client: &mut Client, scope: Option<TerminalScope>) -> Result<Vec<Value>> {
    let mut request = json!({"type":"list_terminals_request"});
    if let Some(scope) = scope {
        if let Some(id) = scope.workspace {
            request["workspaceId"] = json!(id);
        } else {
            // Explicit relative filters are interpreted by the daemon.
            request["cwd"] = match scope.cwd {
                Some(path) => json!(path),
                None => json!(user_path(Path::new("."))?),
            };
        }
    }
    let reply = client.request(request, RPC_TIMEOUT).await?;
    reply["terminals"]
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(entry)
        .collect()
}

fn resolve(rows: &[Value], selector: &str) -> Option<String> {
    if selector.is_empty() {
        return None;
    }
    if rows.iter().any(|row| row["id"] == selector) {
        return Some(selector.into());
    }
    let query = selector.to_lowercase();
    for field in ["id", "name", "substring"] {
        let mut matches = rows.iter().filter(|row| {
            let key = if field == "id" { "id" } else { "name" };
            let value = row[key].as_str().unwrap_or_default().to_lowercase();
            match field {
                "id" => value.starts_with(&query),
                "name" => value == query,
                _ => value.contains(&query),
            }
        });
        if let Some(row) = matches.next() {
            if matches.next().is_some() {
                return None;
            }
            return row["id"].as_str().map(str::to_owned);
        }
    }
    None
}

async fn select(client: &mut Client, selector: &str) -> Result<String> {
    resolve(&list(client, None).await?, selector).ok_or_else(|| CliError {
        code: "TERMINAL_NOT_FOUND".into(),
        message: format!("No terminal found matching: {selector}"),
        details: Some("Use \x60paseo terminal ls --all\x60 to list available terminals.".into()),
    })
}

fn key(token: &str) -> &str {
    match token {
        "Enter" => "\r",
        "Tab" => "\t",
        "Escape" => "\x1b",
        "Space" => " ",
        "BSpace" => "\x7f",
        "C-c" => "\x03",
        "C-d" => "\x04",
        "C-z" => "\x1a",
        "C-l" => "\x0c",
        "C-a" => "\x01",
        "C-e" => "\x05",
        _ => token,
    }
}

fn line(flag: &str, value: &str) -> Result<i64> {
    let text = value.trim_start();
    let n = text
        .strip_prefix(['+', '-'])
        .unwrap_or(text)
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count();
    text[..n + usize::from(text.starts_with(['+', '-']))]
        .parse()
        .map_err(|_| CliError {
            code: "INVALID_LINE_NUMBER".into(),
            message: format!("Invalid {flag} value: {value}"),
            details: Some("Use an integer line number.".into()),
        })
}

fn render(data: Value, global: &GlobalArgs) -> Result<()> {
    let mut data = data;
    let rows = match &mut data {
        Value::Array(rows) => rows.as_mut_slice(),
        row => std::slice::from_mut(row),
    };
    let mut ids = Vec::new();
    for row in rows {
        let id = field(row, "id")?.to_owned();
        if global.effective_format() == Format::Table {
            row["id"] = json!(id.chars().take(8).collect::<String>());
        }
        ids.push(id);
    }
    presentation::emit(data, ids, presentation::TERMINALS, global)
}

pub(super) async fn execute(
    client: &mut Client,
    command: TerminalCommand,
    global: &GlobalArgs,
) -> Result<()> {
    use TerminalCommand::*;
    if client.info["features"]["workspaceTerminals"] != true {
        return Err(CliError::new(
            "DAEMON_UPDATE_REQUIRED",
            "Update the host to use workspace terminals through the SDK.",
        ));
    }
    match command {
        Ls { scope, all } => render(
            Value::Array(list(client, (!all).then_some(scope)).await?),
            global,
        ),
        Create { scope, name } => {
            let (id, cwd) = match (scope.workspace, scope.cwd) {
                (Some(id), Some(path)) => (id, user_path(&path)?),
                (Some(id), None) => {
                    let rows = directory(
                        client,
                        json!({"type":"fetch_workspaces_request","filter":{"includeBackground":true,"idPrefix":id}}),
                    ).await?;
                    let row = rows.iter().find(|r| r["id"] == id).ok_or_else(|| {
                        CliError::new(
                            "WORKSPACE_NOT_FOUND",
                            format!("Workspace {id} is not active or has no available directory"),
                        )
                    })?;
                    (id, field(row, "workspaceDirectory")?.into())
                }
                (None, path) => {
                    let cwd = user_path(path.as_deref().unwrap_or(Path::new(".")))?;
                    let reply = client
                        .request(
                            json!({"type":"open_project_request","cwd":cwd}),
                            RPC_TIMEOUT,
                        )
                        .await?;
                    (field(&reply["workspace"], "id")?.to_owned(), cwd)
                }
            };
            let mut request = json!({"type":"create_terminal_request","workspaceId":id,"cwd":cwd});
            if let Some(name) = name {
                request["name"] = json!(name);
            }
            let reply = client.request(request, RPC_TIMEOUT).await?;
            render(entry(&reply["terminal"])?, global)
        }
        Kill { terminal_id } => {
            let id = select(client, &terminal_id).await?;
            let result = client
                .request(
                    json!({"type":"kill_terminal_request","terminalId":id}),
                    RPC_TIMEOUT,
                )
                .await?;
            if result["terminalId"] != id || result["success"] != true {
                return Err(CliError::new(
                    "TERMINAL_KILL_FAILED",
                    format!("Failed to kill terminal {id}"),
                ));
            }
            let display = if global.effective_format() == Format::Table {
                id.chars().take(8).collect()
            } else {
                id.clone()
            };
            presentation::emit(
                json!({"terminalId":display,"success":true}),
                vec![id],
                presentation::KILL,
                global,
            )
        }
        Capture {
            terminal_id,
            start,
            end,
            scrollback,
            ansi,
        } => {
            let id = select(client, &terminal_id).await?;
            let mut request =
                json!({"type":"capture_terminal_request","terminalId":id,"stripAnsi":!ansi});
            if scrollback {
                request["start"] = json!(0);
            } else if let Some(s) = start {
                request["start"] = json!(line("--start", &s)?);
            }
            if let Some(s) = end {
                request["end"] = json!(line("--end", &s)?);
            }
            let result = client.request(request, RPC_TIMEOUT).await?;
            let lines = result["lines"].as_array().ok_or_else(invalid)?;
            if result["terminalId"] != id
                || !result["totalLines"].is_u64()
                || !lines.iter().all(Value::is_string)
            {
                return Err(invalid());
            }
            if global.effective_format() == Format::Table {
                for line in lines {
                    println!("{}", line.as_str().unwrap());
                }
                return Ok(());
            }
            presentation::emit(
                json!({"terminalId":id,"lines":lines,"totalLines":result["totalLines"]}),
                vec![],
                &[],
                global,
            )
        }
        SendKeys {
            terminal_id,
            keys,
            literal,
        } => {
            let id = select(client, &terminal_id).await?;
            let data: String = keys
                .iter()
                .map(|s| if literal { s.as_str() } else { key(s) })
                .collect();
            client.terminal_input(&id, &data).await?;
            if global.effective_format() == Format::Table {
                return Ok(());
            }
            presentation::emit(
                json!({"terminalId":id,"keysSent":data.encode_utf16().count()}),
                vec![],
                &[],
                global,
            )
        }
    }
}

async fn script_workspace(client: &mut Client, scope: TerminalScope) -> Result<String> {
    if let Some(id) = scope.workspace.filter(|id| !id.is_empty()) {
        return Ok(id);
    }
    // A directory identifies a workspace on the host. Following local symlinks
    // here could select a different workspace for start or stop.
    let base = std::env::current_dir()
        .map_err(|_| CliError::new("INVALID_CWD", "Cannot resolve current directory"))?;
    let cwd = resolve_path(&base, scope.cwd.as_deref().unwrap_or(Path::new(".")));
    let rows = directory(
        client,
        json!({"type":"fetch_workspaces_request","sort":[{"key":"project_id","direction":"asc"}]}),
    )
    .await?;
    let mut found = rows.iter().filter(|r| {
        r["workspaceDirectory"]
            .as_str()
            .is_some_and(|p| resolve_path(&base, Path::new(p)) == cwd)
    });
    let row = found.next().ok_or_else(|| CliError {
        code: "WORKSPACE_NOT_FOUND".into(),
        message: format!("No Paseo workspace found for {}", cwd.display()),
        details: Some(
            "Open the directory in Paseo first, or pass --workspace <workspace-id>.".into(),
        ),
    })?;
    if found.next().is_some() {
        return Err(CliError {
            code: "WORKSPACE_AMBIGUOUS".into(),
            message: format!("Multiple workspaces use {}", cwd.display()),
            details: Some("Pass --workspace <workspace-id> to select one.".into()),
        });
    }
    Ok(field(row, "id")?.into())
}

pub(super) async fn script(
    client: &mut Client,
    command: ScriptCommand,
    global: &GlobalArgs,
) -> Result<()> {
    // Older Rust peers expose the narrower approved service capability.
    let features = &client.info["features"];
    if !matches!(&command, ScriptCommand::Ls(_))
        && features["workspaceScriptManagement"] != true
        && features["workspaceScriptTunnels"] != true
    {
        return Err(CliError::new(
            "DAEMON_UPDATE_REQUIRED",
            "Update the host to use workspace script management.",
        ));
    }
    let (scope, name, action, code) = match command {
        ScriptCommand::Ls(scope) => (scope, None, "list", "WORKSPACE_SCRIPT_LIST_FAILED"),
        ScriptCommand::Start { scope, name } => {
            (scope, Some(name), "start", "WORKSPACE_SCRIPT_START_FAILED")
        }
        ScriptCommand::Stop { scope, name } => {
            (scope, Some(name), "stop", "WORKSPACE_SCRIPT_STOP_FAILED")
        }
    };
    let id = script_workspace(client, scope).await?;
    let mut request = json!({"type":format!("workspace.script.{action}.request"),"workspaceId":id});
    if let Some(name) = &name {
        request["scriptName"] = json!(name);
    }
    let reply = client
        .request(request, RPC_TIMEOUT)
        .await
        .map_err(|error| {
            if error.code != "DAEMON_REQUEST_FAILED" {
                return error;
            }
            if name.is_none() {
                CliError::new(
                    code,
                    format!("Failed to list workspace scripts: {}", error.message),
                )
            } else {
                CliError::new(code, error.message)
            }
        })?;
    let mut data = if let Some(name) = name {
        if reply["script"]["scriptName"] != name {
            return Err(CliError::new(
                code,
                format!("Script '{name}' did not return status metadata"),
            ));
        }
        reply["script"].clone()
    } else {
        reply["scripts"].clone()
    };
    let rows = match &mut data {
        Value::Array(rows) => rows.as_mut_slice(),
        row => std::slice::from_mut(row),
    };
    let mut ids = vec![];
    for row in rows {
        ids.push(field(row, "scriptName")?.to_owned());
        // The wire schema models exitCode as a JS number. JSON.stringify
        // renders integral process exit codes without a fractional suffix.
        if let Some(code) = row["exitCode"].as_f64() {
            let integer = code as i32;
            if f64::from(integer) != code {
                return Err(invalid());
            }
            row["exitCode"] = json!(integer);
        }
        if global.effective_format() == Format::Table {
            row["local"] = if row["type"] == "service"
                && row["lifecycle"] == "running"
                && row["port"].is_number()
            {
                json!(format!("http://localhost:{}", row["port"]))
            } else {
                json!("-")
            };
            row["url"] = json!(
                row["tunnel"]["url"]
                    .as_str()
                    .or_else(|| row["tunnel"]["state"].as_str())
                    .or_else(|| row["publicProxyUrl"].as_str())
                    .unwrap_or("-")
            );
            for key in ["health", "port", "terminalId", "proxyUrl"] {
                if row[key].is_null() {
                    row[key] = json!("-");
                }
            }
        }
    }
    // Only the legacy host advertises a service proxy even for stopped scripts.
    let columns = if client.info["version"] == paseo_protocol::PROTOCOL_LEGACY_VERSION {
        presentation::LEGACY_SCRIPTS
    } else {
        presentation::SCRIPTS
    };
    presentation::emit(data, ids, columns, global)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ambiguous_selection_never_guesses() {
        let rows = [
            json!({"id":"aaa1","name":"同名"}),
            json!({"id":"aaa2","name":"同名"}),
            json!({"id":"aaa3","name":"Task"}),
        ];
        assert_eq!(resolve(&rows, "同名"), None);
        assert_eq!(resolve(&rows, "aa"), None);
        assert_eq!(resolve(&rows, "ASK").as_deref(), Some("aaa3"));
        assert_eq!(resolve(&rows, "AAA2").as_deref(), Some("aaa2"));
    }
    #[test]
    fn sdk_tokens_and_signed_line_numbers() {
        assert_eq!(
            ["中", "C-c", "Enter", "Space", "Up"]
                .into_iter()
                .map(key)
                .collect::<String>(),
            "中\x03\r Up"
        );
        assert_eq!(line("--start", " -3tail").unwrap(), -3);
        assert!(line("--end", "+").is_err());
    }
}

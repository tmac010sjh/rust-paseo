//! CLI-owned structured response loop, matching upstream agent-response semantics.
//! Schema compilation never retrieves remote URLs or additional local files.
use crate::CliError;
use serde_json::Value;

pub const MAX_RETRIES: usize = 2;

pub struct Schema {
    pub value: Value,
    validator: jsonschema::Validator,
}

impl Schema {
    pub fn load(input: &str) -> Result<Self, CliError> {
        let input = input.trim();
        if input.is_empty() {
            return Err(CliError::new(
                "INVALID_OUTPUT_SCHEMA",
                "--output-schema cannot be empty",
            ));
        }
        let text = if input.starts_with('{') {
            input.to_owned()
        } else {
            std::fs::read_to_string(input).map_err(|error| {
                let code = match error.kind() {
                    std::io::ErrorKind::NotFound => "ENOENT",
                    std::io::ErrorKind::PermissionDenied => "EACCES",
                    std::io::ErrorKind::IsADirectory => "EISDIR",
                    _ => "INVALID_OUTPUT_SCHEMA",
                };
                CliError::new(code, "Failed to read output schema file")
            })?
        };
        let value: Value = serde_json::from_str(&text).map_err(|_| {
            CliError::new(
                "INVALID_OUTPUT_SCHEMA",
                "Failed to parse output schema JSON",
            )
        })?;
        if !value.is_object() {
            return Err(CliError::new(
                "INVALID_OUTPUT_SCHEMA",
                "Output schema must be a JSON object",
            ));
        }
        // AJV's default is draft-07, without format extensions or coercion.
        let validator = jsonschema::draft7::options()
            .should_validate_formats(false)
            .with_retriever(InlineOnly)
            .build(&value)
            .map_err(|_| {
                CliError::new(
                    "INVALID_OUTPUT_SCHEMA",
                    "Invalid or unresolved output schema",
                )
            })?;
        Ok(Self { value, validator })
    }

    pub fn prompt(&self, prompt: &str) -> String {
        format!(
            "{}\n\nYou must respond with JSON only that matches this JSON Schema:\n{}",
            prompt.trim(),
            serde_json::to_string_pretty(&self.value).expect("JSON schema serializes")
        )
    }

    pub fn validate_response(&self, response: &str) -> Result<Value, Vec<String>> {
        let value =
            extract_json(response).map_err(|error| vec![format!("Invalid JSON: {error}")])?;
        let errors: Vec<_> = self
            .validator
            .iter_errors(&value)
            .map(|error| {
                let path = error.instance_path().to_string();
                format!(
                    "{}: {error}",
                    if path.is_empty() { "(root)" } else { &path }
                )
            })
            .collect();
        if errors.is_empty() {
            Ok(value)
        } else {
            Err(errors)
        }
    }
}

struct InlineOnly;
impl jsonschema::Retrieve for InlineOnly {
    fn retrieve(
        &self,
        _: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        Err("Output schema references must resolve within the supplied document".into())
    }
}

pub fn retry_prompt(base: &str, errors: &[String]) -> String {
    let errors = errors
        .iter()
        .map(|e| format!("- {e}"))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "{base}\n\nPrevious response was invalid with validation errors:\n{errors}\n\nRespond again with JSON only that matches the schema."
    )
}

pub fn failed(errors: Vec<String>) -> CliError {
    let mut error = CliError::new(
        "OUTPUT_SCHEMA_FAILED",
        "Agent response did not match the required output schema",
    );
    error.details = Some(errors.join("\n"));
    error
}

fn extract_json(text: &str) -> Result<Value, serde_json::Error> {
    // A fenced block takes precedence even when its contents are invalid JSON.
    for (start, _) in text.match_indices("```") {
        let rest = &text[start + 3..];
        let rest = rest.strip_prefix("json").unwrap_or(rest);
        if let Some((prefix, rest)) = rest.split_once('\n')
            && prefix.trim().is_empty()
            && let Some((body, _)) = rest.split_once("\n```")
        {
            return serde_json::from_str(body.trim());
        }
    }
    // Like upstream, accept the first valid object/array surrounded by prose.
    // The streaming deserializer handles nested delimiters and escaped strings.
    for (start, ch) in text.char_indices() {
        if matches!(ch, '{' | '[')
            && let Some(Ok(value)) = serde_json::Deserializer::from_str(&text[start..])
                .into_iter::<Value>()
                .next()
        {
            return Ok(value);
        }
    }
    serde_json::from_str(text.trim())
}

#[cfg(test)]
#[path = "structured_tests.rs"]
mod structured_tests;

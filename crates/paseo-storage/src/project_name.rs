use std::sync::Arc;

use serde_json::Value;

use crate::{Result, Storage};

impl Storage {
    /// Set or clear a project's display-name override. Pass the operation's UTC
    /// ISO timestamp as `updated_at`. Returns the committed row, or `None` for
    /// an unknown ID (distinct from a row with a cleared `customName`).
    pub async fn rename_project(
        &self,
        project_id: &str,
        custom_name: Option<&str>,
        updated_at: &str,
    ) -> Result<Option<Arc<Value>>> {
        // ECMAScript trim includes BOM but excludes NEXT LINE. Keep interior whitespace.
        let name = custom_name
            .map(|s| {
                s.trim_matches(|c: char| c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}'))
            })
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let updated_at = updated_at.to_owned();
        self.projects
            .update(project_id, move |project| {
                project["customName"] = name.into();
                project["updatedAt"] = updated_at.into();
                Ok(())
            })
            .await
    }
}

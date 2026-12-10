//! In-memory project/workspace transaction prototype; no filesystem side effects.

use crate::sharded::ShardedIndex;
use std::collections::{BTreeMap, hash_map::Entry};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectSnapshot {
    pub id: String,
    pub root: String,
    pub title: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceSnapshot {
    pub id: String,
    pub project_id: String,
    pub cwd: String,
    pub title: String,
    pub archived: bool,
}

struct ProjectEntry {
    snapshot: ProjectSnapshot,
    workspaces: BTreeMap<String, WorkspaceSnapshot>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum DirectoryError {
    #[error("project not found")]
    ProjectNotFound,
    #[error("workspace not found")]
    WorkspaceNotFound,
    #[error("record already exists")]
    AlreadyExists,
    #[error("project still has active workspaces")]
    ProjectNotEmpty,
    #[error("id and path must be nonempty")]
    InvalidRecord,
}

pub struct Directory {
    projects: ShardedIndex<String, ProjectEntry>,
}

impl Default for Directory {
    fn default() -> Self {
        Self::new(32)
    }
}

impl Directory {
    pub fn new(shards: usize) -> Self {
        Self {
            projects: ShardedIndex::new(shards),
        }
    }

    pub async fn add_project(&self, project: ProjectSnapshot) -> Result<(), DirectoryError> {
        if project.id.is_empty() || project.root.is_empty() {
            return Err(DirectoryError::InvalidRecord);
        }
        let key = project.id.clone();
        self.projects
            .write(&key, |shard| match shard.entry(key.clone()) {
                Entry::Occupied(_) => Err(DirectoryError::AlreadyExists),
                Entry::Vacant(entry) => {
                    entry.insert(ProjectEntry {
                        snapshot: project,
                        workspaces: BTreeMap::new(),
                    });
                    Ok(())
                }
            })
            .await
    }

    pub async fn projects(&self) -> Vec<ProjectSnapshot> {
        let mut projects = self.projects.collect(|p| p.snapshot.clone()).await;
        projects.sort_by(|a, b| a.id.cmp(&b.id));
        projects
    }

    pub async fn remove_project(
        &self,
        project_id: &str,
    ) -> Result<ProjectSnapshot, DirectoryError> {
        let key = project_id.to_owned();
        self.projects
            .write(&key, |shard| {
                let project = shard.get(&key).ok_or(DirectoryError::ProjectNotFound)?;
                if project.workspaces.values().any(|w| !w.archived) {
                    return Err(DirectoryError::ProjectNotEmpty);
                }
                Ok(shard
                    .remove(&key)
                    .expect("project checked under same shard lock")
                    .snapshot)
            })
            .await
    }

    pub async fn create_workspace(
        &self,
        workspace: WorkspaceSnapshot,
    ) -> Result<(), DirectoryError> {
        if workspace.id.is_empty() || workspace.cwd.is_empty() {
            return Err(DirectoryError::InvalidRecord);
        }
        self.projects
            .write(&workspace.project_id, |shard| {
                let project = shard
                    .get_mut(&workspace.project_id)
                    .ok_or(DirectoryError::ProjectNotFound)?;
                match project.workspaces.entry(workspace.id.clone()) {
                    std::collections::btree_map::Entry::Occupied(_) => {
                        Err(DirectoryError::AlreadyExists)
                    }
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(workspace.clone());
                        Ok(())
                    }
                }
            })
            .await
    }

    pub async fn workspaces(
        &self,
        project_id: &str,
        include_archived: bool,
    ) -> Result<Vec<WorkspaceSnapshot>, DirectoryError> {
        self.projects
            .read(&project_id.to_owned(), |entry| {
                let project = entry.ok_or(DirectoryError::ProjectNotFound)?;
                Ok(project
                    .workspaces
                    .values()
                    .filter(|w| include_archived || !w.archived)
                    .cloned()
                    .collect())
            })
            .await
    }

    pub async fn archive_workspace(
        &self,
        project_id: &str,
        workspace_id: &str,
    ) -> Result<WorkspaceSnapshot, DirectoryError> {
        self.projects
            .write(&project_id.to_owned(), |shard| {
                let project = shard
                    .get_mut(project_id)
                    .ok_or(DirectoryError::ProjectNotFound)?;
                let workspace = project
                    .workspaces
                    .get_mut(workspace_id)
                    .ok_or(DirectoryError::WorkspaceNotFound)?;
                workspace.archived = true;
                Ok(workspace.clone())
            })
            .await
    }
}

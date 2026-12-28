use crate::{
    directory::{Directory, DirectoryError, ProjectSnapshot, WorkspaceSnapshot},
    discovery_query::{cwd_matches, metadata_fields},
    workspace_activity::{History, WorkspaceActivity},
};
use serde_json::{json, Value};

#[tokio::test]
async fn rejected_paths_never_reserve_the_project_or_workspace_id() {
    let directory = Directory::default();
    let project = |id: &str, root: &str| ProjectSnapshot {
        id: id.into(),
        root: root.into(),
        title: "test".into(),
    };
    let workspace = |id: &str, cwd: &str| WorkspaceSnapshot {
        id: id.into(),
        cwd: cwd.into(),
        title: "test".into(),
        project_id: "p".into(),
        archived: false,
    };
    for bad in [project("", "/p"), project("p", "")] {
        assert_eq!(
            directory.add_project(bad).await,
            Err(DirectoryError::InvalidRecord)
        );
        assert!(directory.projects().await.is_empty());
    }
    let p = project("p", "/p");
    directory.add_project(p.clone()).await.unwrap();
    for bad in [workspace("", "/p/w"), workspace("w", "")] {
        assert_eq!(
            directory.create_workspace(bad).await,
            Err(DirectoryError::InvalidRecord)
        );
        assert!(directory.workspaces("p", true).await.unwrap().is_empty());
    }
    let w = workspace("w", "/p/w");
    directory.create_workspace(w.clone()).await.unwrap();
    assert_eq!(directory.projects().await, [p]);
    assert_eq!(directory.workspaces("p", false).await.unwrap(), [w]);
}

#[test]
fn metadata_budget_prioritizes_issues_and_paths_compare_by_component() {
    let issues: serde_json::Map<String, Value> = (0..66)
        .map(|i| (format!("key{i:02}"), json!(format!("issue-{i}"))))
        .collect();
    let fields = metadata_fields(&json!({"aaa":"overflow","issues":issues}));
    assert_eq!(
        fields,
        (0..64).map(|i| format!("issue-{i}")).collect::<Vec<_>>()
    );
    assert!(cwd_matches(Some("~"), "~/a/b"));
    assert!(!cwd_matches(Some("~/a"), "~/ab"));
    let cwd = std::env::current_dir().unwrap();
    assert!(cwd_matches(
        Some("dir/child/.."),
        cwd.join("dir/repo").to_str().unwrap()
    ));
    assert!(!cwd_matches(Some("./dir"), "dir/../outside"));
}

#[tokio::test]
async fn older_prompts_and_out_of_order_child_events_cannot_regress_workspace_activity() {
    let newest = "2026-12-21T02:00:00Z";
    let older = "2026-12-21T01:00:00Z";
    let mut activity = WorkspaceActivity::new(vec![
        json!({"id":"first","workspaceId":"w","lastUserMessageAt":newest}),
        json!({"id":"second","workspaceId":"w","lastUserMessageAt":older}),
        json!({"id":"detached","status":"running","waitingOn":3}),
    ]);
    activity.apply_children(vec![
        json!({"parentAgentId":"first","status":"running","updatedAt":newest}),
        json!({"parentAgentId":"first","status":"running","updatedAt":older}),
        json!({"parentAgentId":"second","status":"running"}),
        json!({"parentAgentId":"detached","status":"running","updatedAt":"2026-12-25T02:00:00Z"}),
    ]);
    let mut view = json!({});
    activity
        .apply(
            &json!({"workspaceId":"w"}),
            &mut view,
            &History::new(2),
            older,
        )
        .await;
    assert_eq!(
        view,
        json!({"status":"running","statusEnteredAt":newest,"lastUserMessageAt":newest,
                           "activityAt":null,"waitingOn":0,"heartbeatCount":0})
    );
}

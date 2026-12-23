use crate::manager::{AgentManager, AgentPhase, NewAgent};
use crate::timeline::TimelineLimits;

const AGENT: &str = "00000000-0000-4000-8000-000000007768";

async fn manager_with_agent() -> AgentManager {
    let manager = AgentManager::new(2, TimelineLimits::default());
    manager
        .create(NewAgent {
            id: AGENT.into(),
            provider: "pi".into(),
            cwd: "/tmp".into(),
            workspace_id: None,
            title: None,
        })
        .await
        .unwrap();
    manager
}

#[tokio::test]
async fn concurrent_cancel_has_one_winner_and_returns_the_pre_cancel_snapshot() {
    let manager = manager_with_agent().await;
    let run = manager.begin_run(AGENT).await.unwrap();

    let (left, right) = tokio::join!(
        manager.cancel_if_running(AGENT),
        manager.cancel_if_running(AGENT),
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_ne!(
        left.is_some(),
        right.is_some(),
        "exactly one cancel must win"
    );
    let prior = left.or(right).unwrap();
    assert_eq!(prior.phase, AgentPhase::Running);
    assert_eq!(prior.revision, 1);
    assert_eq!(manager.get(AGENT).await.unwrap().phase, AgentPhase::Idle);
    assert_eq!(manager.cancel_if_running(AGENT).await.unwrap(), None);
    assert_eq!(
        manager.validate_run(AGENT, run).await.unwrap_err(),
        crate::manager::ManagerError::StaleRun
    );
}

#[tokio::test]
async fn settled_and_archived_agents_do_not_report_a_canceled_run() {
    let manager = manager_with_agent().await;
    assert_eq!(manager.cancel_if_running(AGENT).await.unwrap(), None);

    manager.begin_run(AGENT).await.unwrap();
    manager.archive(AGENT).await.unwrap();
    assert_eq!(manager.cancel_if_running(AGENT).await.unwrap(), None);
    let state = manager.get(AGENT).await.unwrap();
    assert!(state.archived);
    assert_eq!(state.phase, AgentPhase::Idle);
}

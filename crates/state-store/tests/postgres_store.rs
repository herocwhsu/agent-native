use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use agent_core::{
    AgentError, AgentResponse, ExecutionId, FinishReason, RecordedToolCall, TokenUsage,
};
use chrono::{Duration as ChronoDuration, SubsecRound, Utc};
use serde_json::json;
use state_store::{
    AttemptSummary, NodeExecutionRecord, NodeId, NodeStatus, PostgresStateStore, StateError,
    StateStore, WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};

async fn connect_and_migrate() -> Option<PostgresStateStore> {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        return None;
    };
    let store = PostgresStateStore::connect(&database_url)
        .await
        .expect("connect PostgresStateStore");
    store.migrate().await.expect("run migrations");
    Some(store)
}

fn sample_run(run_id: WorkflowRunId, status: WorkflowStatus) -> WorkflowRunRecord {
    let now = Utc::now();
    WorkflowRunRecord {
        run_id,
        workflow_name: "pg-workflow".to_owned(),
        graph_json: json!({
            "name": "pg-workflow",
            "nodes": ["a", "b"],
            "edges": [["a", "b"]]
        }),
        status,
        lease_owner: None,
        lease_expires_at: None,
        created_at: now,
        updated_at: now,
        error: None,
    }
}

fn sample_node(
    run_id: &WorkflowRunId,
    node_id: &str,
    attempt: u32,
    status: NodeStatus,
) -> NodeExecutionRecord {
    NodeExecutionRecord {
        run_id: run_id.clone(),
        node_id: NodeId::new(node_id),
        execution_id: ExecutionId::new(),
        attempt,
        status,
        idempotency_key: format!("{run_id}:{node_id}"),
        output: None,
        error: None,
        started_at: None,
        finished_at: None,
        rendered_prompt: None,
        attempt_history: Vec::new(),
        attempt_history_dropped: 0,
    }
}

fn sample_response(execution_id: ExecutionId, text: &str) -> AgentResponse {
    AgentResponse {
        execution_id,
        output: text.to_owned(),
        finish_reason: FinishReason::Completed,
        usage: Some(TokenUsage {
            input_tokens: 15,
            output_tokens: 25,
        }),
        tool_calls: vec![RecordedToolCall {
            name: "fetch".to_owned(),
            arguments: json!({"id": 42}),
        }],
        metadata: BTreeMap::from([("provider".to_owned(), json!("pg-test"))]),
    }
}

#[tokio::test]
async fn postgres_migrations_and_persistence_across_instances() {
    let Some(store_a) = connect_and_migrate().await else {
        return;
    };
    let database_url = std::env::var("DATABASE_URL").unwrap();
    let store_b = PostgresStateStore::connect(&database_url)
        .await
        .expect("second PostgresStateStore");
    let store_c = PostgresStateStore::new(store_a.pool().clone());

    let mig_table: Option<String> =
        sqlx::query_scalar("SELECT to_regclass('_state_store_migrations')::text")
            .fetch_one(store_c.pool())
            .await
            .unwrap();
    assert_eq!(mig_table.as_deref(), Some("_state_store_migrations"));

    let run_id = WorkflowRunId::new();
    let run = sample_run(run_id.clone(), WorkflowStatus::Pending);
    let n1 = sample_node(&run_id, "n1", 0, NodeStatus::Pending);
    let n2 = sample_node(&run_id, "n2", 0, NodeStatus::Pending);

    store_a
        .create_run(
            run.clone(),
            vec![n1.clone(), n2.clone()],
            json!({"seed": 1}),
        )
        .await
        .unwrap();

    // Duplicate create_run fails with AlreadyExists.
    assert!(matches!(
        store_b.create_run(run, vec![n1, n2], json!({})).await,
        Err(StateError::AlreadyExists(_))
    ));

    // Separate instance reads persisted run, nodes, and context.
    let loaded = store_b.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(loaded.run.run_id, run_id);
    assert_eq!(loaded.run.workflow_name, "pg-workflow");
    assert_eq!(loaded.nodes.len(), 2);
    assert_eq!(loaded.context_snapshot, json!({"seed": 1}));

    // Update status and clear error.
    let err = AgentError::Adapter {
        message: "rate limited".to_owned(),
        retryable: true,
    };
    store_a
        .update_run_status(&run_id, WorkflowStatus::Failed, Some(err.clone()))
        .await
        .unwrap();
    assert_eq!(store_b.get_run(&run_id).await.unwrap().error, Some(err));

    store_b
        .update_run_status(&run_id, WorkflowStatus::Running, None)
        .await
        .unwrap();
    let resumed = store_a.get_run(&run_id).await.unwrap();
    assert_eq!(resumed.status, WorkflowStatus::Running);
    assert_eq!(resumed.error, None);
}

#[tokio::test]
async fn postgres_create_run_rolls_back_on_invalid_initial_nodes() {
    let Some(store) = connect_and_migrate().await else {
        return;
    };
    let run_id = WorkflowRunId::new();
    let run = sample_run(run_id.clone(), WorkflowStatus::Pending);
    let duplicate_nodes = vec![
        sample_node(&run_id, "dup", 0, NodeStatus::Pending),
        sample_node(&run_id, "dup", 0, NodeStatus::Pending),
    ];

    assert!(store
        .create_run(run, duplicate_nodes, json!({}))
        .await
        .is_err());

    // Transaction rollback means workflow_runs row was not persisted.
    assert!(matches!(
        store.get_run(&run_id).await,
        Err(StateError::NotFound(_))
    ));
}

#[tokio::test]
async fn postgres_lease_contention_expiry_and_release() {
    let Some(store) = connect_and_migrate().await else {
        return;
    };
    let run_id = WorkflowRunId::new();
    let mut run = sample_run(run_id.clone(), WorkflowStatus::Running);
    run.lease_owner = Some("crashed-worker".to_owned());
    run.lease_expires_at = Some(Utc::now() - ChronoDuration::seconds(10));

    store.create_run(run, vec![], json!({})).await.unwrap();

    assert!(matches!(
        store
            .acquire_run_lease(&WorkflowRunId::new(), "worker-a", Duration::from_secs(30))
            .await,
        Err(StateError::NotFound(_))
    ));

    // Expired lease takeover succeeds.
    store
        .acquire_run_lease(&run_id, "worker-a", Duration::from_secs(30))
        .await
        .unwrap();

    // Another worker is blocked with Conflict.
    assert!(matches!(
        store
            .acquire_run_lease(&run_id, "worker-b", Duration::from_secs(30))
            .await,
        Err(StateError::Conflict(_))
    ));

    // Wrong worker release is idempotent Ok(()) and keeps worker-a's lease.
    store.release_run_lease(&run_id, "worker-b").await.unwrap();
    assert_eq!(
        store.get_run(&run_id).await.unwrap().lease_owner.as_deref(),
        Some("worker-a")
    );

    // Owner release clears lease.
    store.release_run_lease(&run_id, "worker-a").await.unwrap();
    let released = store.get_run(&run_id).await.unwrap();
    assert_eq!(released.lease_owner, None);
    assert_eq!(released.lease_expires_at, None);

    // Idempotent second release succeeds.
    store.release_run_lease(&run_id, "worker-a").await.unwrap();
}

#[tokio::test]
async fn postgres_upsert_fencing_orphans_and_context_snapshot() {
    let Some(store) = connect_and_migrate().await else {
        return;
    };
    let run_id = WorkflowRunId::new();
    let run = sample_run(run_id.clone(), WorkflowStatus::Running);
    let n1 = sample_node(&run_id, "n1", 0, NodeStatus::Pending);
    let n2 = sample_node(&run_id, "n2", 1, NodeStatus::Running);
    store
        .create_run(run, vec![n1, n2.clone()], json!({}))
        .await
        .unwrap();

    // Missing run FK maps to NotFound.
    let missing_node = sample_node(&WorkflowRunId::new(), "n1", 1, NodeStatus::Running);
    assert!(matches!(
        store.upsert_node_execution(missing_node).await,
        Err(StateError::NotFound(_))
    ));

    // Attempt 1 with exec_1a.
    let exec_1a = ExecutionId::new();
    let mut rec_1a = sample_node(&run_id, "n1", 1, NodeStatus::Running);
    rec_1a.execution_id = exec_1a.clone();
    rec_1a.started_at = Some(Utc::now());
    store.upsert_node_execution(rec_1a.clone()).await.unwrap();

    // Same attempt with different execution_id -> Conflict.
    let mut rec_1b = sample_node(&run_id, "n1", 1, NodeStatus::Completed);
    rec_1b.execution_id = ExecutionId::new();
    assert!(matches!(
        store.upsert_node_execution(rec_1b).await,
        Err(StateError::Conflict(_))
    ));

    // Advance to attempt 2.
    let exec_2 = ExecutionId::new();
    let ts = Utc::now().trunc_subsecs(6);
    let mut rec_2 = sample_node(&run_id, "n1", 2, NodeStatus::Completed);
    rec_2.execution_id = exec_2.clone();
    rec_2.output = Some(sample_response(exec_2, "result"));
    rec_2.started_at = Some(ts);
    rec_2.finished_at = Some(ts);
    store.upsert_node_execution(rec_2.clone()).await.unwrap();

    // Stale attempt 1 -> Conflict.
    assert!(matches!(
        store.upsert_node_execution(rec_1a).await,
        Err(StateError::Conflict(_))
    ));

    store
        .save_context_snapshot(&run_id, json!({"n1": "result"}))
        .await
        .unwrap();

    let orphans = store.list_orphaned_running_nodes(&run_id).await.unwrap();
    assert_eq!(orphans, vec![n2]);

    let checkpoint = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(checkpoint.nodes.get(&NodeId::new("n1")), Some(&rec_2));
    assert_eq!(checkpoint.context_snapshot, json!({"n1": "result"}));

    let missing_id = WorkflowRunId::new();
    assert!(matches!(
        store.list_node_executions(&missing_id).await,
        Err(StateError::NotFound(_))
    ));
    assert!(matches!(
        store.list_orphaned_running_nodes(&missing_id).await,
        Err(StateError::NotFound(_))
    ));
    assert!(matches!(
        store.save_context_snapshot(&missing_id, json!({})).await,
        Err(StateError::NotFound(_))
    ));
    assert!(matches!(
        store.load_checkpoint(&missing_id).await,
        Err(StateError::NotFound(_))
    ));
}

#[tokio::test]
async fn postgres_stale_runs_and_concurrent_node_updates() {
    let Some(store) = connect_and_migrate().await else {
        return;
    };
    let store = Arc::new(store);
    let now = Utc::now();
    let old = now - ChronoDuration::minutes(20);
    let cutoff = now - ChronoDuration::minutes(10);

    let stale_unleased = WorkflowRunId::new();
    let mut r1 = sample_run(stale_unleased.clone(), WorkflowStatus::Pending);
    r1.created_at = old;
    r1.updated_at = old;

    let stale_expired = WorkflowRunId::new();
    let mut r2 = sample_run(stale_expired.clone(), WorkflowStatus::Running);
    r2.created_at = old;
    r2.updated_at = old;
    r2.lease_owner = Some("dead".to_owned());
    r2.lease_expires_at = Some(now - ChronoDuration::seconds(5));

    let active_leased = WorkflowRunId::new();
    let mut r3 = sample_run(active_leased.clone(), WorkflowStatus::Running);
    r3.created_at = old;
    r3.updated_at = old;
    r3.lease_owner = Some("alive".to_owned());
    r3.lease_expires_at = Some(now + ChronoDuration::minutes(10));

    let completed_old = WorkflowRunId::new();
    let mut r4 = sample_run(completed_old.clone(), WorkflowStatus::Completed);
    r4.created_at = old;
    r4.updated_at = old;

    for r in [r1, r2, r3, r4] {
        store.create_run(r, vec![], json!({})).await.unwrap();
    }

    let stale_ids: Vec<_> = store
        .list_stale_runs(cutoff)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.run_id)
        .collect();
    assert!(stale_ids.contains(&stale_unleased));
    assert!(stale_ids.contains(&stale_expired));
    assert!(!stale_ids.contains(&active_leased));
    assert!(!stale_ids.contains(&completed_old));

    // Concurrent node updates on a single run.
    let concurrent_run = WorkflowRunId::new();
    let init_nodes: Vec<_> = (0..6)
        .map(|i| sample_node(&concurrent_run, &format!("c-{i}"), 0, NodeStatus::Pending))
        .collect();
    store
        .create_run(
            sample_run(concurrent_run.clone(), WorkflowStatus::Running),
            init_nodes,
            json!({}),
        )
        .await
        .unwrap();

    let mut handles = Vec::new();
    for i in 0..6 {
        let store = Arc::clone(&store);
        let run_id = concurrent_run.clone();
        handles.push(tokio::spawn(async move {
            let exec_id = ExecutionId::new();
            let mut rec = sample_node(&run_id, &format!("c-{i}"), 1, NodeStatus::Running);
            rec.execution_id = exec_id.clone();
            store.upsert_node_execution(rec.clone()).await.unwrap();
            rec.status = NodeStatus::Completed;
            rec.output = Some(sample_response(exec_id, "ok"));
            store.upsert_node_execution(rec).await.unwrap();
        }));
    }
    for handle in handles {
        handle.await.unwrap();
    }

    let checkpoint = store.load_checkpoint(&concurrent_run).await.unwrap();
    assert_eq!(checkpoint.nodes.len(), 6);
    assert!(checkpoint
        .nodes
        .values()
        .all(|n| n.status == NodeStatus::Completed && n.attempt == 1));
}

#[tokio::test]
async fn postgres_roundtrips_rendered_prompt_and_attempt_history() {
    let Some(store) = connect_and_migrate().await else {
        return;
    };

    let run_id = WorkflowRunId::new();
    let now = Utc::now().trunc_subsecs(6);
    let mut initial = sample_node(&run_id, "step-1", 0, NodeStatus::Pending);
    initial.rendered_prompt = Some("initial prompt".to_owned());
    initial.push_attempt(AttemptSummary {
        attempt: 1,
        execution_id: ExecutionId::from("pg-exec-1"),
        status: NodeStatus::Failed,
        error: Some(AgentError::Process("first failure".to_owned())),
        started_at: Some(now),
        finished_at: Some(now + ChronoDuration::seconds(1)),
        usage: Some(TokenUsage {
            input_tokens: 11,
            output_tokens: 22,
        }),
        metadata: BTreeMap::from([("cost_usd".to_owned(), json!(0.005))]),
    });

    store
        .create_run(
            sample_run(run_id.clone(), WorkflowStatus::Running),
            vec![initial.clone()],
            json!({}),
        )
        .await
        .unwrap();

    let listed = store.list_node_executions(&run_id).await.unwrap();
    assert_eq!(listed, vec![initial.clone()]);
    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.nodes.get(&NodeId::new("step-1")), Some(&initial));

    let mut running = initial;
    running.attempt = 2;
    running.execution_id = ExecutionId::from("pg-exec-2");
    running.status = NodeStatus::Running;
    running.rendered_prompt = Some("retried prompt".to_owned());
    for i in 2..=18u32 {
        running.push_attempt(AttemptSummary {
            attempt: i,
            execution_id: ExecutionId::from(format!("pg-exec-{i}")),
            status: NodeStatus::Failed,
            error: None,
            started_at: Some(now),
            finished_at: Some(now),
            usage: None,
            metadata: BTreeMap::new(),
        });
    }
    assert_eq!(running.attempt_history.len(), 16);
    assert_eq!(running.attempt_history_dropped, 2);

    store.upsert_node_execution(running.clone()).await.unwrap();

    let listed_after = store.list_node_executions(&run_id).await.unwrap();
    assert_eq!(listed_after, vec![running.clone()]);
    let cp_after = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp_after.nodes.get(&NodeId::new("step-1")), Some(&running));
    let orphaned = store.list_orphaned_running_nodes(&run_id).await.unwrap();
    assert_eq!(orphaned, vec![running]);
}

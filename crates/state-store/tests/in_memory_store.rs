use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use agent_core::{
    AgentError, AgentResponse, ExecutionId, FinishReason, RecordedToolCall, TokenUsage,
};
use chrono::{Duration as ChronoDuration, Utc};
use serde_json::json;
use state_store::{
    AttemptSummary, InMemoryStateStore, NodeExecutionRecord, NodeId, NodeStatus, StateError,
    StateStore, WorkflowCheckpoint, WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};

fn sample_run(run_id: WorkflowRunId, status: WorkflowStatus) -> WorkflowRunRecord {
    let now = Utc::now();
    WorkflowRunRecord {
        run_id,
        workflow_name: "sample-workflow".to_owned(),
        graph_json: json!({
            "name": "sample-workflow",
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
            input_tokens: 10,
            output_tokens: 20,
        }),
        tool_calls: vec![RecordedToolCall {
            name: "search".to_owned(),
            arguments: json!({"q": "rust"}),
        }],
        metadata: BTreeMap::from([("model".to_owned(), json!("test"))]),
    }
}

#[test]
fn ids_and_status_enums_roundtrip() {
    let run_id = WorkflowRunId::new();
    assert!(!run_id.as_str().is_empty());
    assert_eq!(run_id.to_string(), run_id.as_str());
    assert_eq!(
        WorkflowRunId::from("abc"),
        WorkflowRunId::from("abc".to_owned())
    );

    let node_id = NodeId::new("step-1");
    assert_eq!(node_id.as_str(), "step-1");
    assert_eq!(node_id.to_string(), "step-1");
    assert_eq!(NodeId::from("step-1"), NodeId::from("step-1".to_owned()));

    let wf_cases = [
        (WorkflowStatus::Pending, "pending"),
        (WorkflowStatus::Running, "running"),
        (WorkflowStatus::Completed, "completed"),
        (WorkflowStatus::Failed, "failed"),
        (WorkflowStatus::Cancelled, "cancelled"),
    ];
    for (status, expected) in wf_cases {
        assert_eq!(status.as_str(), expected);
        assert_eq!(status.to_string(), expected);
        assert_eq!(WorkflowStatus::from_str(expected).unwrap(), status);
        assert_eq!(serde_json::to_value(status).unwrap(), json!(expected));
    }
    assert!(WorkflowStatus::from_str("unknown").is_err());

    let node_cases = [
        (NodeStatus::Pending, "pending"),
        (NodeStatus::Running, "running"),
        (NodeStatus::Completed, "completed"),
        (NodeStatus::Failed, "failed"),
        (NodeStatus::Cancelled, "cancelled"),
        (NodeStatus::Skipped, "skipped"),
    ];
    for (status, expected) in node_cases {
        assert_eq!(status.as_str(), expected);
        assert_eq!(status.to_string(), expected);
        assert_eq!(NodeStatus::from_str(expected).unwrap(), status);
        assert_eq!(serde_json::to_value(status).unwrap(), json!(expected));
    }
    assert!(NodeStatus::from_str("unknown").is_err());
}

#[tokio::test]
async fn create_get_and_duplicate_run() {
    let store = InMemoryStateStore::new();
    let run_id = WorkflowRunId::new();
    let run = sample_run(run_id.clone(), WorkflowStatus::Pending);
    let nodes = vec![
        sample_node(&run_id, "b", 0, NodeStatus::Pending),
        sample_node(&run_id, "a", 0, NodeStatus::Pending),
    ];
    let ctx = json!({"topic": "testing"});

    store
        .create_run(run.clone(), nodes.clone(), ctx.clone())
        .await
        .unwrap();

    let fetched = store.get_run(&run_id).await.unwrap();
    assert_eq!(fetched, run);

    let err = store
        .create_run(run, nodes, ctx)
        .await
        .expect_err("duplicate run_id must return AlreadyExists");
    assert!(matches!(err, StateError::AlreadyExists(_)));

    let missing = store
        .get_run(&WorkflowRunId::new())
        .await
        .expect_err("missing run_id must return NotFound");
    assert!(matches!(missing, StateError::NotFound(_)));
}

#[tokio::test]
async fn create_run_is_atomic_on_invalid_initial_nodes() {
    let store = InMemoryStateStore::new();
    let run_id = WorkflowRunId::new();
    let other_run_id = WorkflowRunId::new();
    let run = sample_run(run_id.clone(), WorkflowStatus::Pending);
    let bad_nodes = vec![
        sample_node(&run_id, "a", 0, NodeStatus::Pending),
        sample_node(&other_run_id, "b", 0, NodeStatus::Pending),
    ];

    let err = store
        .create_run(run, bad_nodes, json!({}))
        .await
        .expect_err("mismatched node run_id must fail atomically");
    assert!(matches!(err, StateError::Conflict(_)));

    let missing = store.get_run(&run_id).await.unwrap_err();
    assert!(matches!(missing, StateError::NotFound(_)));
}

#[tokio::test]
async fn lease_acquisition_contention_expiry_and_release() {
    let store = InMemoryStateStore::new();
    let run_id = WorkflowRunId::new();
    let mut run = sample_run(run_id.clone(), WorkflowStatus::Running);
    run.lease_owner = Some("worker-0".to_owned());
    run.lease_expires_at = Some(Utc::now() - ChronoDuration::seconds(5));

    store.create_run(run, vec![], json!({})).await.unwrap();

    assert!(matches!(
        store
            .acquire_run_lease(&WorkflowRunId::new(), "worker-1", Duration::from_secs(30))
            .await,
        Err(StateError::NotFound(_))
    ));

    // Expired lease can be taken over by worker-1.
    store
        .acquire_run_lease(&run_id, "worker-1", Duration::from_secs(30))
        .await
        .unwrap();
    let leased = store.get_run(&run_id).await.unwrap();
    assert_eq!(leased.lease_owner.as_deref(), Some("worker-1"));
    assert!(leased.lease_expires_at.unwrap() > Utc::now());

    // Same worker can renew its active lease.
    store
        .acquire_run_lease(&run_id, "worker-1", Duration::from_secs(60))
        .await
        .unwrap();

    // Another worker receives Conflict while lease is active.
    let err = store
        .acquire_run_lease(&run_id, "worker-2", Duration::from_secs(30))
        .await
        .expect_err("active lease held by worker-1 must conflict with worker-2");
    assert!(matches!(err, StateError::Conflict(_)));

    // Releasing as a different worker is idempotent Ok(()) and does NOT clear worker-1's lease.
    store.release_run_lease(&run_id, "worker-2").await.unwrap();
    let still_leased = store.get_run(&run_id).await.unwrap();
    assert_eq!(still_leased.lease_owner.as_deref(), Some("worker-1"));

    // Releasing as owner clears lease_owner and lease_expires_at.
    store.release_run_lease(&run_id, "worker-1").await.unwrap();
    let released = store.get_run(&run_id).await.unwrap();
    assert_eq!(released.lease_owner, None);
    assert_eq!(released.lease_expires_at, None);

    // Releasing again when unowned is idempotent Ok(()).
    store.release_run_lease(&run_id, "worker-1").await.unwrap();

    // Another worker can now acquire after release.
    store
        .acquire_run_lease(&run_id, "worker-2", Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(
        store.get_run(&run_id).await.unwrap().lease_owner.as_deref(),
        Some("worker-2")
    );

    assert!(matches!(
        store
            .release_run_lease(&WorkflowRunId::new(), "worker-1")
            .await,
        Err(StateError::NotFound(_))
    ));
}

#[tokio::test]
async fn update_run_status_sets_and_clears_error() {
    let store = InMemoryStateStore::new();
    let run_id = WorkflowRunId::new();
    let run = sample_run(run_id.clone(), WorkflowStatus::Pending);
    store.create_run(run, vec![], json!({})).await.unwrap();

    let err_val = AgentError::Internal("boom".to_owned());
    store
        .update_run_status(&run_id, WorkflowStatus::Failed, Some(err_val.clone()))
        .await
        .unwrap();
    let failed = store.get_run(&run_id).await.unwrap();
    assert_eq!(failed.status, WorkflowStatus::Failed);
    assert_eq!(failed.error, Some(err_val));

    store
        .update_run_status(&run_id, WorkflowStatus::Running, None)
        .await
        .unwrap();
    let resumed = store.get_run(&run_id).await.unwrap();
    assert_eq!(resumed.status, WorkflowStatus::Running);
    assert_eq!(resumed.error, None);

    let missing = store
        .update_run_status(&WorkflowRunId::new(), WorkflowStatus::Completed, None)
        .await
        .unwrap_err();
    assert!(matches!(missing, StateError::NotFound(_)));
}

#[tokio::test]
async fn upsert_node_execution_enforces_attempt_and_execution_fencing() {
    let store = InMemoryStateStore::new();
    let run_id = WorkflowRunId::new();
    let run = sample_run(run_id.clone(), WorkflowStatus::Running);
    let init_node = sample_node(&run_id, "node-1", 0, NodeStatus::Pending);
    store
        .create_run(run, vec![init_node], json!({}))
        .await
        .unwrap();

    // Missing run_id returns NotFound.
    let missing_run_node = sample_node(&WorkflowRunId::new(), "node-1", 1, NodeStatus::Running);
    assert!(matches!(
        store.upsert_node_execution(missing_run_node).await,
        Err(StateError::NotFound(_))
    ));

    // Attempt 0 with different execution_id can still update attempt 0 before attempt 1 starts.
    let mut attempt0_again = sample_node(&run_id, "node-1", 0, NodeStatus::Skipped);
    attempt0_again.execution_id = ExecutionId::new();
    store.upsert_node_execution(attempt0_again).await.unwrap();

    // Attempt 1 starts with exec_1a.
    let exec_1a = ExecutionId::new();
    let mut rec_1a = sample_node(&run_id, "node-1", 1, NodeStatus::Running);
    rec_1a.execution_id = exec_1a.clone();
    rec_1a.started_at = Some(Utc::now());
    store.upsert_node_execution(rec_1a.clone()).await.unwrap();

    // Same attempt=1 with a DIFFERENT execution_id must be rejected with Conflict.
    let mut rec_1b = sample_node(&run_id, "node-1", 1, NodeStatus::Failed);
    rec_1b.execution_id = ExecutionId::new();
    assert!(matches!(
        store.upsert_node_execution(rec_1b).await,
        Err(StateError::Conflict(_))
    ));

    // Same attempt=1 with the SAME execution_id succeeds (Running -> Failed).
    let mut rec_1a_failed = rec_1a.clone();
    rec_1a_failed.status = NodeStatus::Failed;
    rec_1a_failed.error = Some(AgentError::Transport("timeout".to_owned()));
    rec_1a_failed.finished_at = Some(Utc::now());
    store.upsert_node_execution(rec_1a_failed).await.unwrap();

    // Attempt 2 starts with exec_2.
    let exec_2 = ExecutionId::new();
    let mut rec_2 = sample_node(&run_id, "node-1", 2, NodeStatus::Running);
    rec_2.execution_id = exec_2.clone();
    rec_2.started_at = Some(Utc::now());
    store.upsert_node_execution(rec_2).await.unwrap();

    // Stale worker from attempt 1 (even with exec_1a) is rejected with Conflict.
    let mut stale_1a = rec_1a;
    stale_1a.status = NodeStatus::Completed;
    assert!(matches!(
        store.upsert_node_execution(stale_1a).await,
        Err(StateError::Conflict(_))
    ));

    // Stale attempt 0 is also rejected with Conflict.
    let stale_0 = sample_node(&run_id, "node-1", 0, NodeStatus::Pending);
    assert!(matches!(
        store.upsert_node_execution(stale_0).await,
        Err(StateError::Conflict(_))
    ));

    // Attempt 2 completes with exec_2.
    let mut rec_2_done = sample_node(&run_id, "node-1", 2, NodeStatus::Completed);
    rec_2_done.execution_id = exec_2.clone();
    rec_2_done.output = Some(sample_response(exec_2.clone(), "ok"));
    rec_2_done.finished_at = Some(Utc::now());
    store
        .upsert_node_execution(rec_2_done.clone())
        .await
        .unwrap();

    let listed = store.list_node_executions(&run_id).await.unwrap();
    assert_eq!(listed, vec![rec_2_done]);
}

#[tokio::test]
async fn context_checkpoint_orphaned_nodes_and_list_missing_checks() {
    let store = InMemoryStateStore::new();
    let run_id = WorkflowRunId::new();
    let run = sample_run(run_id.clone(), WorkflowStatus::Running);
    let n1 = sample_node(&run_id, "n1", 1, NodeStatus::Running);
    let n2 = sample_node(&run_id, "n2", 1, NodeStatus::Completed);
    let n3 = sample_node(&run_id, "n3", 0, NodeStatus::Pending);
    let n4 = sample_node(&run_id, "n4", 1, NodeStatus::Running);

    store
        .create_run(
            run.clone(),
            vec![n1.clone(), n2.clone(), n3.clone(), n4.clone()],
            json!({"initial": true}),
        )
        .await
        .unwrap();

    store
        .save_context_snapshot(
            &run_id,
            json!({"initial": true, "nodes.n2": {"output": "done"}}),
        )
        .await
        .unwrap();

    let checkpoint: WorkflowCheckpoint = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(checkpoint.run, run);
    assert_eq!(checkpoint.nodes.len(), 4);
    assert_eq!(checkpoint.nodes.get(&NodeId::new("n1")), Some(&n1));
    assert_eq!(checkpoint.nodes.get(&NodeId::new("n2")), Some(&n2));
    assert_eq!(checkpoint.nodes.get(&NodeId::new("n3")), Some(&n3));
    assert_eq!(checkpoint.nodes.get(&NodeId::new("n4")), Some(&n4));
    assert_eq!(
        checkpoint.context_snapshot,
        json!({"initial": true, "nodes.n2": {"output": "done"}})
    );

    let orphaned = store.list_orphaned_running_nodes(&run_id).await.unwrap();
    assert_eq!(orphaned, vec![n1, n4]);

    let clean_run_id = WorkflowRunId::new();
    store
        .create_run(
            sample_run(clean_run_id.clone(), WorkflowStatus::Completed),
            vec![sample_node(&clean_run_id, "done", 1, NodeStatus::Completed)],
            json!({}),
        )
        .await
        .unwrap();
    assert!(store
        .list_orphaned_running_nodes(&clean_run_id)
        .await
        .unwrap()
        .is_empty());

    let missing_id = WorkflowRunId::new();
    assert!(matches!(
        store.list_node_executions(&missing_id).await,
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
    assert!(matches!(
        store.list_orphaned_running_nodes(&missing_id).await,
        Err(StateError::NotFound(_))
    ));
}

#[tokio::test]
async fn list_stale_runs_filters_status_age_and_lease() {
    let store = InMemoryStateStore::new();
    let now = Utc::now();
    let old = now - ChronoDuration::minutes(10);
    let cutoff = now - ChronoDuration::minutes(5);

    // 1. Stale pending run without lease -> included.
    let r_pending_no_lease = WorkflowRunId::new();
    let mut rec1 = sample_run(r_pending_no_lease.clone(), WorkflowStatus::Pending);
    rec1.created_at = old;
    rec1.updated_at = old;

    // 2. Stale running run with expired lease -> included.
    let r_running_expired = WorkflowRunId::new();
    let mut rec2 = sample_run(r_running_expired.clone(), WorkflowStatus::Running);
    rec2.created_at = old;
    rec2.updated_at = old;
    rec2.lease_owner = Some("dead-worker".to_owned());
    rec2.lease_expires_at = Some(now - ChronoDuration::seconds(1));

    // 3. Old running run with active lease -> excluded.
    let r_active_lease = WorkflowRunId::new();
    let mut rec3 = sample_run(r_active_lease.clone(), WorkflowStatus::Running);
    rec3.created_at = old;
    rec3.updated_at = old;
    rec3.lease_owner = Some("live-worker".to_owned());
    rec3.lease_expires_at = Some(now + ChronoDuration::minutes(5));

    // 4. Old completed run without lease -> excluded.
    let r_completed = WorkflowRunId::new();
    let mut rec4 = sample_run(r_completed.clone(), WorkflowStatus::Completed);
    rec4.created_at = old;
    rec4.updated_at = old;

    // 5. Recent running run without lease -> excluded.
    let r_recent = WorkflowRunId::new();
    let mut rec5 = sample_run(r_recent.clone(), WorkflowStatus::Running);
    rec5.created_at = now;
    rec5.updated_at = now;

    // 6. Run with updated_at == cutoff -> excluded (strict <).
    let r_exact_cutoff = WorkflowRunId::new();
    let mut rec6 = sample_run(r_exact_cutoff.clone(), WorkflowStatus::Running);
    rec6.created_at = cutoff;
    rec6.updated_at = cutoff;

    for rec in [rec1, rec2, rec3, rec4, rec5, rec6] {
        store.create_run(rec, vec![], json!({})).await.unwrap();
    }

    let stale = store.list_stale_runs(cutoff).await.unwrap();
    let stale_ids: Vec<_> = stale.into_iter().map(|r| r.run_id).collect();
    assert_eq!(stale_ids.len(), 2);
    assert!(stale_ids.contains(&r_pending_no_lease));
    assert!(stale_ids.contains(&r_running_expired));
}

#[tokio::test]
async fn concurrent_updates_and_poison_recovery() {
    let store = Arc::new(InMemoryStateStore::new());
    let run_id = WorkflowRunId::new();
    let mut nodes = Vec::new();
    for i in 0..8 {
        nodes.push(sample_node(
            &run_id,
            &format!("node-{i}"),
            0,
            NodeStatus::Pending,
        ));
    }
    store
        .create_run(
            sample_run(run_id.clone(), WorkflowStatus::Running),
            nodes,
            json!({}),
        )
        .await
        .unwrap();

    let mut handles = Vec::new();
    for i in 0..8 {
        let store = Arc::clone(&store);
        let run_id = run_id.clone();
        handles.push(tokio::spawn(async move {
            let exec_id = ExecutionId::new();
            let mut rec = sample_node(&run_id, &format!("node-{i}"), 1, NodeStatus::Running);
            rec.execution_id = exec_id.clone();
            store.upsert_node_execution(rec.clone()).await.unwrap();
            rec.status = NodeStatus::Completed;
            rec.output = Some(sample_response(exec_id, "done"));
            store.upsert_node_execution(rec).await.unwrap();
        }));
    }
    for handle in handles {
        handle.await.unwrap();
    }

    let checkpoint = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(checkpoint.nodes.len(), 8);
    assert!(checkpoint
        .nodes
        .values()
        .all(|n| n.status == NodeStatus::Completed && n.attempt == 1));
}

#[test]
fn attempt_summary_json_roundtrip() {
    let now = Utc::now();
    let summary = AttemptSummary {
        attempt: 2,
        execution_id: ExecutionId::new(),
        status: NodeStatus::Failed,
        error: Some(AgentError::Process("boom".to_owned())),
        started_at: Some(now),
        finished_at: Some(now + ChronoDuration::seconds(3)),
        usage: Some(TokenUsage {
            input_tokens: 120,
            output_tokens: 45,
        }),
        metadata: BTreeMap::from([
            ("cost_usd".to_owned(), json!(0.012)),
            ("model".to_owned(), json!("claude-sonnet")),
        ]),
    };

    let json_val = serde_json::to_value(&summary).unwrap();
    let roundtrip: AttemptSummary = serde_json::from_value(json_val).unwrap();
    assert_eq!(roundtrip, summary);
}

#[test]
fn node_execution_record_serde_defaults() {
    let run_id = WorkflowRunId::new();
    let exec_id = ExecutionId::new();
    let legacy_json = json!({
        "run_id": run_id,
        "node_id": "step-a",
        "execution_id": exec_id,
        "attempt": 1,
        "status": "completed",
        "idempotency_key": "k1",
        "output": null,
        "error": null,
        "started_at": null,
        "finished_at": null
    });

    let record: NodeExecutionRecord = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(record.rendered_prompt, None);
    assert!(record.attempt_history.is_empty());
    assert_eq!(record.attempt_history_dropped, 0);
}

#[test]
fn push_attempt_caps_at_16_and_counts_dropped() {
    let run_id = WorkflowRunId::new();
    let mut node = sample_node(&run_id, "capped", 0, NodeStatus::Running);

    for i in 1..=17u32 {
        node.push_attempt(AttemptSummary {
            attempt: i,
            execution_id: ExecutionId::from(format!("exec-{i}")),
            status: NodeStatus::Failed,
            error: Some(AgentError::Process(format!("err-{i}"))),
            started_at: None,
            finished_at: None,
            usage: None,
            metadata: BTreeMap::new(),
        });
    }

    assert_eq!(node.attempt_history.len(), 16);
    assert_eq!(node.attempt_history_dropped, 1);
    let attempts: Vec<u32> = node.attempt_history.iter().map(|a| a.attempt).collect();
    assert_eq!(attempts, (2..=17).collect::<Vec<u32>>());
}

#[tokio::test]
async fn in_memory_roundtrips_prompt_and_attempt_history() {
    let store = InMemoryStateStore::new();
    let run_id = WorkflowRunId::new();
    let mut n1 = sample_node(&run_id, "n1", 0, NodeStatus::Pending);
    n1.rendered_prompt = Some("initial prompt".to_owned());
    n1.push_attempt(AttemptSummary {
        attempt: 1,
        execution_id: ExecutionId::from("exec-1"),
        status: NodeStatus::Failed,
        error: Some(AgentError::Process("first failure".to_owned())),
        started_at: Some(Utc::now()),
        finished_at: Some(Utc::now()),
        usage: Some(TokenUsage {
            input_tokens: 5,
            output_tokens: 2,
        }),
        metadata: BTreeMap::from([("k".to_owned(), json!("v"))]),
    });

    store
        .create_run(
            sample_run(run_id.clone(), WorkflowStatus::Running),
            vec![n1.clone()],
            json!({}),
        )
        .await
        .unwrap();

    let listed = store.list_node_executions(&run_id).await.unwrap();
    assert_eq!(listed, vec![n1.clone()]);
    let cp = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp.nodes.get(&NodeId::new("n1")), Some(&n1));

    let mut updated = n1;
    updated.attempt = 2;
    updated.execution_id = ExecutionId::from("exec-2");
    updated.status = NodeStatus::Completed;
    updated.rendered_prompt = Some("retried prompt".to_owned());
    for i in 2..=18u32 {
        updated.push_attempt(AttemptSummary {
            attempt: i,
            execution_id: ExecutionId::from(format!("exec-{i}")),
            status: NodeStatus::Failed,
            error: None,
            started_at: None,
            finished_at: None,
            usage: None,
            metadata: BTreeMap::new(),
        });
    }
    assert_eq!(updated.attempt_history.len(), 16);
    assert_eq!(updated.attempt_history_dropped, 2);

    store.upsert_node_execution(updated.clone()).await.unwrap();

    let listed_after = store.list_node_executions(&run_id).await.unwrap();
    assert_eq!(listed_after, vec![updated.clone()]);
    let cp_after = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp_after.nodes.get(&NodeId::new("n1")), Some(&updated));
}

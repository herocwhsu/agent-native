use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use agent_core::mock::MockAgentAdapter;
use agent_core::{
    AgentError, AgentId, ExecutionId, ReconcileContext, ReconcileOutcome, Reconciler,
};
use agent_runtime::AgentRuntime;
use chrono::Utc;
use context_manager::ContextConfig;
use sqlx::postgres::PgPoolOptions;
use state_store::{
    NodeExecutionRecord, NodeId, NodeStatus, PostgresStateStore, StateStore, WorkflowRunId,
    WorkflowStatus,
};
use workflow_engine::{
    build_postgres_worker, enqueue_postgres, postgres_storage, setup_postgres_queue,
    submit_workflow, WorkflowEdge, WorkflowError, WorkflowExecutor, WorkflowExecutorConfig,
    WorkflowGraph, WorkflowJob, WorkflowJobKind, WorkflowNodeSpec,
};

fn node(id: &str, agent: &str, prompt: &str) -> WorkflowNodeSpec {
    WorkflowNodeSpec {
        node_id: NodeId::new(id),
        agent_id: AgentId::new(agent),
        prompt_template: prompt.to_owned(),
        system_prompt: None,
        input_keys: Vec::new(),
        output_key: None,
        retry_policy: None,
        timeout: None,
        metadata: BTreeMap::new(),
    }
}

struct ConfirmedStoppedReconciler;

#[async_trait::async_trait]
impl Reconciler for ConfirmedStoppedReconciler {
    async fn reconcile(&self, _ctx: ReconcileContext) -> Result<ReconcileOutcome, AgentError> {
        Ok(ReconcileOutcome::ConfirmedStopped)
    }
}

async fn connect_pg() -> Option<sqlx::PgPool> {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        return None;
    };
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await
        .expect("connect to DATABASE_URL");
    Some(pool)
}

#[tokio::test]
async fn postgres_migrations_coexist_with_apalis_and_execute_crash_resume() {
    let Some(pool) = connect_pg().await else {
        return;
    };

    let pg_store = PostgresStateStore::new(pool.clone());
    pg_store.migrate().await.unwrap();
    setup_postgres_queue(&pool).await.unwrap();
    // Idempotent second run
    pg_store.migrate().await.unwrap();
    setup_postgres_queue(&pool).await.unwrap();

    let runtime = Arc::new(AgentRuntime::default());
    runtime
        .register_adapter(Arc::new(
            MockAgentAdapter::new("pg-ag").with_response_fn(|req| format!("pg:{}", req.prompt)),
        ))
        .unwrap();

    let store: Arc<dyn StateStore> = Arc::new(pg_store.clone());

    let mut na = node("a", "pg-ag", "hello {{topic}}");
    na.input_keys = vec!["topic".into()];
    na.output_key = Some("a_out".into());
    let mut nb = node("b", "pg-ag", "next {{a_out}}");
    nb.input_keys = vec!["a_out".into()];
    nb.output_key = Some("b_out".into());

    let graph = WorkflowGraph {
        name: "pg-dag".into(),
        nodes: vec![na, nb],
        edges: vec![WorkflowEdge {
            from: NodeId::new("a"),
            to: NodeId::new("b"),
        }],
    };

    let exec1 = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store),
        WorkflowExecutorConfig {
            worker_id: "pg-w1".into(),
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap();

    let mut init = BTreeMap::new();
    init.insert("topic".into(), serde_json::json!("world"));
    let res = exec1.start(graph.clone(), init, None).await.unwrap();
    assert_eq!(res.status, WorkflowStatus::Completed);
    assert_eq!(
        res.node_outputs[&NodeId::new("b")].output,
        "pg:next pg:hello world"
    );

    // Simulate crash on node `b`: mark `b` Running and release lease, then resume on a new WorkflowExecutor
    let run_id = res.run_id.clone();
    store
        .update_run_status(&run_id, WorkflowStatus::Running, None)
        .await
        .unwrap();
    let cp_before = store.load_checkpoint(&run_id).await.unwrap();
    let b_rec = &cp_before.nodes[&NodeId::new("b")];
    store
        .upsert_node_execution(NodeExecutionRecord {
            run_id: run_id.clone(),
            node_id: NodeId::new("b"),
            execution_id: ExecutionId::from("crashed-exec-b"),
            attempt: b_rec.attempt + 1,
            status: NodeStatus::Running,
            idempotency_key: b_rec.idempotency_key.clone(),
            output: None,
            error: None,
            started_at: Some(Utc::now()),
            finished_at: None,
            rendered_prompt: None,
            attempt_history: Vec::new(),
            attempt_history_dropped: 0,
        })
        .await
        .unwrap();

    let exec2 = WorkflowExecutor::new(
        Arc::clone(&runtime),
        Arc::clone(&store),
        WorkflowExecutorConfig {
            worker_id: "pg-w2".into(),
            ..WorkflowExecutorConfig::default()
        },
    )
    .unwrap()
    .with_reconciler(Arc::new(ConfirmedStoppedReconciler));

    let resumed = exec2.resume(&run_id, None).await.unwrap();
    assert_eq!(resumed.status, WorkflowStatus::Completed);
    let cp_after = store.load_checkpoint(&run_id).await.unwrap();
    assert_eq!(cp_after.run.status, WorkflowStatus::Completed);
    assert!(cp_after.run.lease_owner.is_none());
    assert_eq!(cp_after.nodes[&NodeId::new("b")].attempt, 3);
}

#[tokio::test]
async fn apalis_postgres_worker_executes_and_kills_terminal_jobs() {
    let Some(pool) = connect_pg().await else {
        return;
    };

    let pg_store = PostgresStateStore::new(pool.clone());
    pg_store.migrate().await.unwrap();
    setup_postgres_queue(&pool).await.unwrap();

    let runtime = Arc::new(AgentRuntime::default());
    runtime
        .register_adapter(Arc::new(
            MockAgentAdapter::new("pg-ok").with_output("done-via-apalis"),
        ))
        .unwrap();
    runtime
        .register_adapter(Arc::new(
            MockAgentAdapter::new("pg-fail").with_error(AgentError::InvalidRequest("fatal".into())),
        ))
        .unwrap();

    let store: Arc<dyn StateStore> = Arc::new(pg_store);
    let exec = Arc::new(
        WorkflowExecutor::new(
            runtime,
            Arc::clone(&store),
            WorkflowExecutorConfig {
                worker_id: format!("apalis-pg-{}", WorkflowRunId::new()),
                ..WorkflowExecutorConfig::default()
            },
        )
        .unwrap(),
    );

    let queue_name = format!("wf-test-{}", WorkflowRunId::new());
    let mut storage = postgres_storage(&pool, &queue_name);

    let ok_id = submit_workflow(
        store.as_ref(),
        &mut storage,
        WorkflowGraph {
            name: "apalis-ok".into(),
            nodes: vec![node("a", "pg-ok", "run")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let fail_id = submit_workflow(
        store.as_ref(),
        &mut storage,
        WorkflowGraph {
            name: "apalis-fail".into(),
            nodes: vec![node("a", "pg-fail", "run")],
            edges: vec![],
        },
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();

    let worker = build_postgres_worker(
        format!("pg-worker-{}", WorkflowRunId::new()),
        storage,
        Arc::clone(&exec),
    );
    let store_poll = Arc::clone(&store);
    let ok_watch = ok_id.clone();
    let fail_watch = fail_id.clone();
    let pool_watch = pool.clone();

    worker
        .run_with_ctx(move |ctx| {
            let store_poll = Arc::clone(&store_poll);
            let ok_watch = ok_watch.clone();
            let fail_watch = fail_watch.clone();
            let pool_watch = pool_watch.clone();
            async move {
                for _ in 0..100 {
                    let ok_run = store_poll.get_run(&ok_watch).await.unwrap();
                    let fail_run = store_poll.get_run(&fail_watch).await.unwrap();
                    if ok_run.status == WorkflowStatus::Completed
                        && fail_run.status == WorkflowStatus::Failed
                    {
                        let fail_job_status: Option<String> = sqlx::query_scalar(
                            "SELECT status FROM apalis.jobs WHERE idempotency_key = $1",
                        )
                        .bind(fail_watch.as_str())
                        .fetch_optional(&pool_watch)
                        .await
                        .unwrap();
                        if fail_job_status.as_deref() == Some("Killed") {
                            ctx.stop()?;
                            return Ok(());
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                ctx.stop()?;
                Ok(())
            }
        })
        .await
        .unwrap();

    assert_eq!(
        store.get_run(&ok_id).await.unwrap().status,
        WorkflowStatus::Completed
    );
    assert_eq!(
        store.get_run(&fail_id).await.unwrap().status,
        WorkflowStatus::Failed
    );

    let ok_status: String =
        sqlx::query_scalar("SELECT status FROM apalis.jobs WHERE idempotency_key = $1")
            .bind(ok_id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(ok_status, "Done");

    let (fail_status, fail_attempts): (String, i32) =
        sqlx::query_as("SELECT status, attempts FROM apalis.jobs WHERE idempotency_key = $1")
            .bind(fail_id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(fail_status, "Killed");
    assert_eq!(fail_attempts, 1);

    // Ensure resuming failed run is still terminal without hitting adapter
    assert!(matches!(
        exec.resume(&fail_id, None).await,
        Err(WorkflowError::NodeFailed { .. })
    ));

    // Also test enqueue_postgres directly on a Pending run with WorkflowJobKind::Resume
    let mut storage2 = postgres_storage(&pool, &format!("wf-enq-{}", WorkflowRunId::new()));
    let enq_id = WorkflowRunId::new();
    let now = Utc::now();
    let enq_graph = WorkflowGraph {
        name: "apalis-enq".into(),
        nodes: vec![node("a", "pg-ok", "run")],
        edges: vec![],
    };
    store
        .create_run(
            state_store::WorkflowRunRecord {
                run_id: enq_id.clone(),
                workflow_name: enq_graph.name.clone(),
                graph_json: serde_json::to_value(&enq_graph).unwrap(),
                status: WorkflowStatus::Pending,
                lease_owner: None,
                lease_expires_at: None,
                created_at: now,
                updated_at: now,
                error: None,
            },
            vec![NodeExecutionRecord {
                run_id: enq_id.clone(),
                node_id: NodeId::new("a"),
                execution_id: ExecutionId::new(),
                attempt: 0,
                status: NodeStatus::Pending,
                idempotency_key: format!("{enq_id}:a"),
                output: None,
                error: None,
                started_at: None,
                finished_at: None,
                rendered_prompt: None,
                attempt_history: Vec::new(),
                attempt_history_dropped: 0,
            }],
            serde_json::json!({}),
        )
        .await
        .unwrap();
    enqueue_postgres(
        &mut storage2,
        WorkflowJob {
            run_id: enq_id.clone(),
            kind: WorkflowJobKind::Resume,
        },
    )
    .await
    .unwrap();
    let w2 = build_postgres_worker(
        format!("pg-worker-2-{}", WorkflowRunId::new()),
        storage2,
        exec,
    );
    let store2 = Arc::clone(&store);
    let enq_watch = enq_id.clone();
    w2.run_with_ctx(move |ctx| {
        let store2 = Arc::clone(&store2);
        let enq_watch = enq_watch.clone();
        async move {
            for _ in 0..100 {
                if store2.get_run(&enq_watch).await.unwrap().status == WorkflowStatus::Completed {
                    ctx.stop()?;
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ctx.stop()?;
            Ok(())
        }
    })
    .await
    .unwrap();
    assert_eq!(
        store.get_run(&enq_id).await.unwrap().status,
        WorkflowStatus::Completed
    );
}

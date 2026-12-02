use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use agent_core::mock::MockAgentAdapter;
use agent_native_worker::{
    handle_managed_workflow_job, run_postgres_worker, PostgresJobEnqueuer, ShutdownController,
    StaleRunSweeper, WorkerConfig, WorkerShutdownConfig, WorkerShutdownMode,
};
use agent_runtime::AgentRuntime;
use apalis::prelude::WorkerContext;
use chrono::{Duration as ChronoDuration, Utc};
use context_manager::ContextConfig;
use sqlx::postgres::PgPoolOptions;
use state_store::{NodeId, PostgresStateStore, StateStore, WorkflowStatus};
use workflow_engine::{
    postgres_storage, setup_postgres_queue, submit_workflow, WorkflowExecutor,
    WorkflowExecutorConfig, WorkflowGraph, WorkflowJob, WorkflowJobKind, WorkflowNodeSpec,
};

static PG_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn setup() -> Option<(
    tokio::sync::MutexGuard<'static, ()>,
    sqlx::PgPool,
    Arc<dyn StateStore>,
)> {
    let Ok(url) = std::env::var("DATABASE_URL") else {
        return None;
    };
    let guard = PG_TEST_LOCK.lock().await;
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await
        .unwrap();
    let state = PostgresStateStore::new(pool.clone());
    state.migrate().await.unwrap();
    setup_postgres_queue(&pool).await.unwrap();
    Some((guard, pool, Arc::new(state)))
}

fn graph(delay_agent: &str) -> WorkflowGraph {
    WorkflowGraph {
        name: format!("worker-pg-{}", state_store::WorkflowRunId::new()),
        nodes: vec![WorkflowNodeSpec {
            node_id: NodeId::new("a"),
            agent_id: delay_agent.into(),
            prompt_template: "run".into(),
            system_prompt: None,
            input_keys: vec![],
            output_key: None,
            retry_policy: None,
            timeout: None,
            metadata: BTreeMap::new(),
        }],
        edges: vec![],
    }
}

fn executor(store: Arc<dyn StateStore>, delay: Duration, worker_id: &str) -> Arc<WorkflowExecutor> {
    let runtime = Arc::new(AgentRuntime::default());
    runtime
        .register_adapter(Arc::new(
            MockAgentAdapter::new("pg-agent").with_delay(delay),
        ))
        .unwrap();
    Arc::new(
        WorkflowExecutor::new(
            runtime,
            store,
            WorkflowExecutorConfig {
                worker_id: worker_id.into(),
                lease_ttl: Duration::from_secs(2),
                ..WorkflowExecutorConfig::default()
            },
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn postgres_queue_executes_workflow() {
    let Some((_guard, pool, store)) = setup().await else {
        return;
    };
    let queue_name = format!("worker-pg-execution-{}", state_store::WorkflowRunId::new());
    let mut queue = postgres_storage(&pool, &queue_name);
    let run_id = submit_workflow(
        store.as_ref(),
        &mut queue,
        graph("pg-agent"),
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();
    let controller = ShutdownController::new();
    let runner = tokio::spawn({
        let pool = pool.clone();
        let store = Arc::clone(&store);
        let shutdown = controller.token();
        async move {
            run_postgres_worker(
                WorkerConfig {
                    worker_id: "pg-executor".into(),
                    queue_name,
                    stale_sweep_interval: Duration::from_secs(60),
                    ..WorkerConfig::default()
                },
                executor(Arc::clone(&store), Duration::ZERO, "pg-executor"),
                store,
                &pool,
                shutdown,
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if store.get_run(&run_id).await.unwrap().status == WorkflowStatus::Completed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    controller.shutdown();
    runner.await.unwrap().unwrap();
}

#[tokio::test]
async fn postgres_sweeper_recovers_submit_workflow_row_with_fresh_key() {
    let Some((_guard, pool, store)) = setup().await else {
        return;
    };
    let queue_name = format!("worker-pg-recovery-{}", state_store::WorkflowRunId::new());
    let mut queue = postgres_storage(&pool, &queue_name);
    let run_id = submit_workflow(
        store.as_ref(),
        &mut queue,
        graph("pg-agent"),
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();
    sqlx::query("UPDATE workflow_runs SET updated_at = $1 WHERE run_id = $2")
        .bind(Utc::now() - ChronoDuration::minutes(5))
        .bind(run_id.as_str())
        .execute(&pool)
        .await
        .unwrap();
    let enqueuer = PostgresJobEnqueuer::new(postgres_storage(&pool, &queue_name));
    let mut sweeper = StaleRunSweeper::new(
        Arc::clone(&store),
        enqueuer,
        Duration::from_secs(60),
        Duration::from_secs(30),
        32,
    );
    let report = sweeper.sweep_once().await.unwrap();
    assert_eq!(report.enqueued, 1);
    let original: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM apalis.jobs WHERE idempotency_key = $1")
            .bind(run_id.as_str())
            .fetch_one(&pool)
            .await
            .unwrap();
    let recovery: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM apalis.jobs WHERE idempotency_key LIKE $1")
            .bind(format!("{}:recover:%", run_id))
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(original, 1);
    assert_eq!(recovery, 1);
}

#[tokio::test]
async fn postgres_drain_timeout_releases_lease_and_preserves_running() {
    let Some((_guard, _pool, store)) = setup().await else {
        return;
    };
    let run_id = workflow_engine::prepare_pending_run(
        store.as_ref(),
        &graph("pg-agent"),
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();
    let mut context = WorkerContext::new("pg-drain");
    context.start().unwrap();
    let job_context = context.clone();
    let job_store = Arc::clone(&store);
    let job_run_id = run_id.clone();
    let job_task = tokio::spawn(async move {
        handle_managed_workflow_job(
            WorkflowJob {
                run_id: job_run_id,
                kind: WorkflowJobKind::Resume,
            },
            executor(Arc::clone(&job_store), Duration::from_secs(5), "pg-drain"),
            job_store,
            WorkerShutdownConfig {
                mode: WorkerShutdownMode::DrainAndRelease,
                drain_timeout: Duration::from_millis(100),
                worker_id: "pg-drain".into(),
            },
            job_context,
        )
        .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let run = store.get_run(&run_id).await.unwrap();
        if run.status == WorkflowStatus::Running && run.lease_owner.as_deref() == Some("pg-drain") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for pg-drain to acquire lease and start running: {run:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    context.stop().unwrap();
    let result = job_task.await.unwrap();
    assert!(result.is_err());
    let run = store.get_run(&run_id).await.unwrap();
    assert_eq!(run.status, WorkflowStatus::Running);
    assert!(run.lease_owner.is_none());
}

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use apalis::prelude::{
    Data, FromRequest, Identity, MemoryStorage, Service, Stack, Task, TaskBuilder, TaskSink,
    Worker, WorkerBuilder, WorkerContext,
};
use apalis_core::backend::ext::poll_strategy::{PollWith, StreamStrategy};
use apalis_core::backend::finalize::DurableBackend;
use apalis_core::error::{AbortError, BoxDynError};
use apalis_postgres::{PgPool, PostgresStorage, Pubsub};
use chrono::Utc;
use context_manager::{ContextConfig, ContextManager};
use serde::{Deserialize, Serialize};
use state_store::{StateError, StateStore, WorkflowRunId, WorkflowRunRecord, WorkflowStatus};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::error::WorkflowError;
use crate::executor::{initial_node_records, validate_initial_inputs, WorkflowExecutor};
use crate::graph::WorkflowGraph;

pub const DEFAULT_JOB_MAX_ATTEMPTS: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkflowJobKind {
    Start,
    Resume,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowJob {
    pub run_id: WorkflowRunId,
    pub kind: WorkflowJobKind,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct WorkflowJobService;

impl Service<Task<WorkflowJob>> for WorkflowJobService {
    type Response = ();
    type Error = BoxDynError;
    type Future = Pin<Box<dyn Future<Output = Result<(), BoxDynError>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, task: Task<WorkflowJob>) -> Self::Future {
        Box::pin(async move {
            let executor = Data::<Arc<WorkflowExecutor>>::from_request(&task)
                .await
                .map_err(|e| Box::new(AbortError::new(e)) as BoxDynError)?;
            let wrk = WorkerContext::from_request(&task)
                .await
                .map_err(|e| Box::new(AbortError::new(e)) as BoxDynError)?;
            handle_workflow_job(task.args, executor, wrk).await
        })
    }
}

pub async fn handle_workflow_job(
    job: WorkflowJob,
    executor: Data<Arc<WorkflowExecutor>>,
    wrk: WorkerContext,
) -> Result<(), BoxDynError> {
    let worker_cancel = CancellationToken::new();
    if wrk.is_shutting_down() {
        worker_cancel.cancel();
    }

    let bridge_cancel = worker_cancel.clone();
    let bridge_wrk = wrk.clone();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let bridge_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(25));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = &mut stop_rx => break,
                _ = interval.tick() => {
                    if bridge_wrk.is_shutting_down() {
                        bridge_cancel.cancel();
                        break;
                    }
                }
            }
        }
    });

    let result = executor.resume(&job.run_id, Some(worker_cancel)).await;
    let _ = stop_tx.send(());
    let _ = bridge_handle.await;

    match result {
        Ok(_) => Ok(()),
        Err(err) if err.is_terminal() => Err(Box::new(AbortError::new(err))),
        Err(err) => Err(Box::new(err)),
    }
}

pub fn build_task(job: WorkflowJob, max_attempts: usize) -> Task<WorkflowJob> {
    TaskBuilder::new(job.clone())
        .idempotency_key(job.run_id.as_str())
        .max_attempts(max_attempts)
        .build()
}

pub async fn enqueue_memory(
    storage: &mut MemoryStorage<WorkflowJob>,
    job: WorkflowJob,
) -> Result<(), WorkflowError> {
    storage
        .push_task(build_task(job, DEFAULT_JOB_MAX_ATTEMPTS))
        .await
        .map_err(|e| WorkflowError::State(StateError::Storage(e.to_string())))
}

pub type ExecutorMiddleware = Stack<Data<Arc<WorkflowExecutor>>, Identity>;
pub type MemoryWorkflowWorker =
    Worker<WorkflowJob, MemoryStorage<WorkflowJob>, WorkflowJobService, ExecutorMiddleware>;
pub type PostgresPubsubBackend =
    DurableBackend<PollWith<PostgresStorage<WorkflowJob>, StreamStrategy<Pubsub>>, WorkflowJob>;
pub type PostgresWorkflowWorker =
    Worker<WorkflowJob, PostgresPubsubBackend, WorkflowJobService, ExecutorMiddleware>;

pub fn build_memory_worker(
    worker_name: impl Into<WorkerContext>,
    storage: MemoryStorage<WorkflowJob>,
    executor: Arc<WorkflowExecutor>,
) -> MemoryWorkflowWorker {
    WorkerBuilder::new(worker_name)
        .backend(storage)
        .data(executor)
        .build(WorkflowJobService)
}

pub async fn setup_postgres_queue(pool: &PgPool) -> Result<(), WorkflowError> {
    PostgresStorage::setup(pool)
        .await
        .map_err(|e| WorkflowError::State(StateError::Storage(e.to_string())))
}

pub fn postgres_storage(pool: &PgPool, queue_name: &str) -> PostgresStorage<WorkflowJob> {
    PostgresStorage::<WorkflowJob>::new(pool).with_config(
        apalis_postgres::Config::default()
            .queue(queue_name)
            .heartbeat_interval(Duration::from_secs(1))
            .missed_heartbeats(30),
    )
}

pub async fn enqueue_postgres(
    storage: &mut PostgresStorage<WorkflowJob>,
    job: WorkflowJob,
) -> Result<(), WorkflowError> {
    storage
        .push_task(build_task(job, DEFAULT_JOB_MAX_ATTEMPTS))
        .await
        .map_err(|e| WorkflowError::State(StateError::Storage(e.to_string())))
}

pub fn build_postgres_worker(
    worker_name: impl Into<WorkerContext>,
    storage: PostgresStorage<WorkflowJob>,
    executor: Arc<WorkflowExecutor>,
) -> PostgresWorkflowWorker {
    WorkerBuilder::new(worker_name)
        .backend(storage.with_pubsub())
        .data(executor)
        .build(WorkflowJobService)
}

/// Validates `graph` and `initial_context`, then persists a `Pending` run without enqueueing it.
pub async fn prepare_pending_run(
    store: &dyn StateStore,
    graph: &WorkflowGraph,
    initial_context: BTreeMap<String, serde_json::Value>,
    context_config: &ContextConfig,
) -> Result<WorkflowRunId, WorkflowError> {
    graph.validate()?;
    let context = ContextManager::from_initial(context_config.clone(), initial_context)?;
    validate_initial_inputs(graph, &context)?;

    let run_id = WorkflowRunId::new();
    let graph_json = serde_json::to_value(graph)
        .map_err(|e| WorkflowError::State(StateError::Serialization(e.to_string())))?;
    let now = Utc::now();
    let run = WorkflowRunRecord {
        run_id: run_id.clone(),
        workflow_name: graph.name.clone(),
        graph_json,
        status: WorkflowStatus::Pending,
        lease_owner: None,
        lease_expires_at: None,
        created_at: now,
        updated_at: now,
        error: None,
    };
    let initial_nodes = initial_node_records(&run_id, graph);
    store
        .create_run(run, initial_nodes, context.snapshot())
        .await?;
    Ok(run_id)
}

/// Persists a `Pending` run and enqueues a `WorkflowJobKind::Start` job onto an Apalis sink.
///
/// If the process crashes between `StateStore::create_run` and pushing onto the Apalis sink,
/// `StateStore::list_stale_runs` can sweep stranded `Pending` runs for recovery.
pub async fn submit_workflow<S, Kind>(
    store: &dyn StateStore,
    sink: &mut S,
    graph: WorkflowGraph,
    initial_context: BTreeMap<String, serde_json::Value>,
    context_config: &ContextConfig,
) -> Result<WorkflowRunId, WorkflowError>
where
    S: TaskSink<WorkflowJob, Kind> + Send,
    S::Error: std::fmt::Display + Send,
{
    let run_id = prepare_pending_run(store, &graph, initial_context, context_config).await?;

    let task = build_task(
        WorkflowJob {
            run_id: run_id.clone(),
            kind: WorkflowJobKind::Start,
        },
        DEFAULT_JOB_MAX_ATTEMPTS,
    );
    sink.push_task(task)
        .await
        .map_err(|e| WorkflowError::State(StateError::Storage(e.to_string())))?;

    Ok(run_id)
}

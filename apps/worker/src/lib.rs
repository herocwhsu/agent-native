//! Distributed workflow execution and stale-run recovery worker daemon.

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use apalis::prelude::{
    FromRequest, MemoryStorage, Monitor, ParallelizeExt, Service, Task, TaskSink, WorkerBuilder,
    WorkerContext,
};
use apalis_core::backend::memory::{MemorySink, MemoryStorageError};
use apalis_core::error::{AbortError, BoxDynError};
use apalis_core::task::builder::TaskBuilder;
use apalis_postgres::PostgresStorage;
use async_trait::async_trait;
use chrono::Utc;
use futures::channel::mpsc::unbounded;
use futures::lock::Mutex as FuturesMutex;
use futures::{Sink, SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use state_store::{StateStore, WorkflowRunId};
use thiserror::Error;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::{CancellationToken, PollSemaphore};
use workflow_engine::{
    WorkflowExecutor, WorkflowExecutorConfig, WorkflowJob, WorkflowJobKind,
    DEFAULT_JOB_MAX_ATTEMPTS,
};

use agent_adapter_a2a::{A2aAdapter, A2aAdapterConfig, SsrfPolicy};
use agent_adapter_http::{HttpAdapter, HttpAdapterConfig};
use agent_adapter_subprocess::{SubprocessAdapter, SubprocessConfig};
use agent_core::{AgentAdapter, AgentId};
use agent_runtime::AgentRuntime;

const DEFAULT_QUEUE_NAME: &str = "agent_native_workflows";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerShutdownMode {
    CancelInFlight,
    #[default]
    DrainAndRelease,
}

#[derive(Clone, Debug)]
pub struct WorkerShutdownConfig {
    pub mode: WorkerShutdownMode,
    pub drain_timeout: Duration,
    pub worker_id: String,
}

pub fn monitor_shutdown_timeout(drain_timeout: Duration) -> Duration {
    drain_timeout.saturating_add(Duration::from_secs(6))
}

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub worker_id: String,
    pub queue_name: String,
    pub concurrency: usize,
    pub shutdown_mode: WorkerShutdownMode,
    pub drain_timeout: Duration,
    pub stale_sweep_interval: Duration,
    pub stale_after: Duration,
    pub sweep_cooldown: Duration,
    pub max_seen_stale: usize,
    pub executor_config: WorkflowExecutorConfig,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        let executor_config = WorkflowExecutorConfig::default();
        Self {
            worker_id: executor_config.worker_id.clone(),
            queue_name: DEFAULT_QUEUE_NAME.to_owned(),
            concurrency: 4,
            shutdown_mode: WorkerShutdownMode::default(),
            drain_timeout: Duration::from_secs(30),
            stale_sweep_interval: Duration::from_secs(15),
            stale_after: Duration::from_secs(60),
            sweep_cooldown: Duration::from_secs(30),
            max_seen_stale: 4096,
            executor_config,
        }
    }
}

impl WorkerConfig {
    pub fn validate(&mut self) -> Result<(), WorkerError> {
        if self.worker_id.trim().is_empty() {
            return Err(WorkerError::InvalidConfig(
                "worker_id must not be empty".into(),
            ));
        }
        if self.queue_name.trim().is_empty() {
            return Err(WorkerError::InvalidConfig(
                "queue_name must not be empty".into(),
            ));
        }
        if self.concurrency == 0 {
            return Err(WorkerError::InvalidConfig(
                "concurrency must be at least 1".into(),
            ));
        }
        if self.drain_timeout.is_zero() {
            return Err(WorkerError::InvalidConfig(
                "drain_timeout must be non-zero".into(),
            ));
        }
        if self.stale_sweep_interval.is_zero() {
            return Err(WorkerError::InvalidConfig(
                "stale_sweep_interval must be non-zero".into(),
            ));
        }
        if self.stale_after.is_zero() {
            return Err(WorkerError::InvalidConfig(
                "stale_after must be non-zero".into(),
            ));
        }
        if self.max_seen_stale == 0 {
            return Err(WorkerError::InvalidConfig(
                "max_seen_stale must be at least 1".into(),
            ));
        }
        self.executor_config.worker_id.clone_from(&self.worker_id);
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum WorkerError {
    #[error("invalid worker config: {0}")]
    InvalidConfig(String),
    #[error("state store error: {0}")]
    State(#[from] state_store::StateError),
    #[error("queue error: {0}")]
    Queue(String),
    #[error("worker error: {0}")]
    Worker(String),
    #[error("agent config error: {0}")]
    AgentConfig(String),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentsConfigDocument {
    pub agents: Vec<AgentDefinition>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentDefinition {
    Subprocess(SubprocessAgentDefinition),
    Http(HttpAgentDefinition),
    A2a(A2aAgentDefinition),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubprocessAgentDefinition {
    pub agent_id: String,
    pub name: Option<String>,
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub pass_prompt_via_stdin: bool,
    #[serde(default)]
    pub output_format: agent_adapter_subprocess::OutputFormat,
    #[serde(default)]
    pub fail_on_permission_denial: bool,
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpAgentDefinition {
    pub agent_id: String,
    pub name: String,
    pub endpoint: String,
    pub cancel_path: Option<String>,
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub streaming: bool,
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct A2aAgentDefinition {
    pub agent_id: String,
    pub name: String,
    pub base_url: String,
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub streaming: bool,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub allow_insecure_dev: bool,
}

impl A2aAgentDefinition {
    pub fn ssrf_policy(&self) -> SsrfPolicy {
        if self.allow_insecure_dev {
            SsrfPolicy::default()
        } else {
            SsrfPolicy::strict()
        }
    }
}

pub fn parse_agents_config(source: &str) -> Result<AgentsConfigDocument, WorkerError> {
    serde_json::from_str(source).map_err(|error| WorkerError::AgentConfig(error.to_string()))
}

pub async fn register_configured_agents(
    runtime: &AgentRuntime,
    document: AgentsConfigDocument,
) -> Result<(), WorkerError> {
    for definition in document.agents {
        let adapter: Arc<dyn AgentAdapter> = match definition {
            AgentDefinition::Subprocess(definition) => {
                let mut config =
                    SubprocessConfig::new(AgentId::new(definition.agent_id), definition.program);
                if let Some(name) = definition.name {
                    config.name = name;
                }
                config.base_args = definition.args;
                config.env = definition.env;
                config.pass_prompt_via_stdin = definition.pass_prompt_via_stdin;
                config.output_format = definition.output_format;
                config.fail_on_permission_denial = definition.fail_on_permission_denial;
                config.tags = definition.tags;
                Arc::new(SubprocessAdapter::new(config))
            }
            AgentDefinition::Http(definition) => {
                let mut config = HttpAdapterConfig::new(
                    AgentId::new(definition.agent_id),
                    definition.name,
                    definition.endpoint,
                );
                config.cancel_path = definition.cancel_path;
                config.headers = definition.headers;
                config.streaming = definition.streaming;
                config.tags = definition.tags;
                Arc::new(
                    HttpAdapter::try_new(config)
                        .map_err(|error| WorkerError::AgentConfig(error.to_string()))?,
                )
            }
            AgentDefinition::A2a(definition) => {
                let ssrf_policy = definition.ssrf_policy();
                let mut config = A2aAdapterConfig::new(
                    AgentId::new(definition.agent_id),
                    definition.name,
                    definition.base_url,
                );
                config.headers = definition.headers;
                config.streaming = definition.streaming;
                config.tags = definition.tags;
                config.ssrf_policy = ssrf_policy;
                Arc::new(
                    A2aAdapter::discover_and_connect(config)
                        .await
                        .map_err(|error| WorkerError::AgentConfig(error.to_string()))?,
                )
            }
        };
        runtime
            .register_adapter(adapter)
            .map_err(|error| WorkerError::AgentConfig(error.to_string()))?;
    }
    Ok(())
}

#[derive(Debug, Error)]
#[error("drain timeout elapsed for workflow run {run_id}")]
pub struct TransientDrainError {
    run_id: WorkflowRunId,
}

pub struct ManagedWorkflowService {
    executor: Arc<WorkflowExecutor>,
    store: Arc<dyn StateStore>,
    shutdown: WorkerShutdownConfig,
    concurrency: PollSemaphore,
    pending_permit: Option<OwnedSemaphorePermit>,
}

impl Clone for ManagedWorkflowService {
    fn clone(&self) -> Self {
        Self {
            executor: Arc::clone(&self.executor),
            store: Arc::clone(&self.store),
            shutdown: self.shutdown.clone(),
            concurrency: self.concurrency.clone(),
            pending_permit: None,
        }
    }
}

impl ManagedWorkflowService {
    pub fn new(
        executor: Arc<WorkflowExecutor>,
        store: Arc<dyn StateStore>,
        shutdown: WorkerShutdownConfig,
    ) -> Self {
        Self {
            executor,
            store,
            shutdown,
            concurrency: PollSemaphore::new(Arc::new(Semaphore::new(Semaphore::MAX_PERMITS))),
            pending_permit: None,
        }
    }

    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = PollSemaphore::new(Arc::new(Semaphore::new(concurrency)));
        self.pending_permit = None;
        self
    }
}

impl Service<Task<WorkflowJob>> for ManagedWorkflowService {
    type Response = ();
    type Error = BoxDynError;
    type Future = Pin<Box<dyn Future<Output = Result<(), BoxDynError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.pending_permit.is_none() {
            match self.concurrency.poll_acquire(cx) {
                Poll::Ready(Some(permit)) => self.pending_permit = Some(permit),
                Poll::Ready(None) => {
                    return Poll::Ready(Err(Box::new(WorkerError::Worker(
                        "concurrency semaphore closed".into(),
                    ))))
                }
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, task: Task<WorkflowJob>) -> Self::Future {
        let executor = Arc::clone(&self.executor);
        let store = Arc::clone(&self.store);
        let shutdown = self.shutdown.clone();
        let permit = self.pending_permit.take();
        Box::pin(async move {
            let Some(_permit) = permit else {
                return Err(Box::new(WorkerError::Worker(
                    "call() invoked without a successful poll_ready()".into(),
                )) as BoxDynError);
            };
            let worker = WorkerContext::from_request(&task)
                .await
                .map_err(|error| Box::new(AbortError::new(error)) as BoxDynError)?;
            handle_managed_workflow_job(task.args, executor, store, shutdown, worker).await
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct ShutdownController {
    token: CancellationToken,
}

impl ShutdownController {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn token(&self) -> CancellationToken {
        self.token.clone()
    }

    pub fn shutdown(&self) {
        self.token.cancel();
    }
}

pub async fn run_memory_worker(
    mut config: WorkerConfig,
    executor: Arc<WorkflowExecutor>,
    store: Arc<dyn StateStore>,
    storage: MemoryStorage<WorkflowJob>,
    enqueuer: MemoryJobEnqueuer,
    shutdown: CancellationToken,
) -> Result<(), WorkerError> {
    config.validate()?;
    let shutdown_config = WorkerShutdownConfig {
        mode: config.shutdown_mode,
        drain_timeout: config.drain_timeout,
        worker_id: config.worker_id.clone(),
    };
    let service = ManagedWorkflowService::new(executor, Arc::clone(&store), shutdown_config)
        .with_concurrency(config.concurrency);
    let storage = Arc::new(std::sync::Mutex::new(Some(storage)));
    let worker_name = config.worker_id.clone();
    let worker_storage = Arc::clone(&storage);
    let monitor = Monitor::new()
        .shutdown_timeout(monitor_shutdown_timeout(config.drain_timeout))
        .should_restart(|_, _| false)
        .register(move |_| {
            let backend = worker_storage
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take()
                .expect("memory worker cannot be restarted");
            WorkerBuilder::new(worker_name.clone())
                .backend(backend)
                .parallelize(tokio::spawn)
                .build(service.clone())
        });
    run_with_sweeper(monitor, config, store, enqueuer, shutdown).await
}

pub async fn run_postgres_worker(
    mut config: WorkerConfig,
    executor: Arc<WorkflowExecutor>,
    store: Arc<dyn StateStore>,
    pool: &sqlx::PgPool,
    shutdown: CancellationToken,
) -> Result<(), WorkerError> {
    config.validate()?;
    let storage = workflow_engine::postgres_storage(pool, &config.queue_name);
    let enqueuer = PostgresJobEnqueuer::new(storage.clone());
    let shutdown_config = WorkerShutdownConfig {
        mode: config.shutdown_mode,
        drain_timeout: config.drain_timeout,
        worker_id: config.worker_id.clone(),
    };
    let service = ManagedWorkflowService::new(executor, Arc::clone(&store), shutdown_config)
        .with_concurrency(config.concurrency);
    let worker_name = config.worker_id.clone();
    let monitor = Monitor::new()
        .shutdown_timeout(monitor_shutdown_timeout(config.drain_timeout))
        .should_restart(|_, _| false)
        .register(move |_| {
            WorkerBuilder::new(worker_name.clone())
                .backend(storage.clone().with_pubsub())
                .parallelize(tokio::spawn)
                .build(service.clone())
        });
    run_with_sweeper(monitor, config, store, enqueuer, shutdown).await
}

async fn run_with_sweeper<E: JobEnqueuer>(
    monitor: Monitor,
    config: WorkerConfig,
    store: Arc<dyn StateStore>,
    enqueuer: E,
    shutdown: CancellationToken,
) -> Result<(), WorkerError> {
    let sweeper_cancel = CancellationToken::new();
    let sweeper = StaleRunSweeper::new(
        store,
        enqueuer,
        config.stale_after,
        config.sweep_cooldown,
        config.max_seen_stale,
    );
    let interval = config.stale_sweep_interval;
    let sweeper_token = sweeper_cancel.clone();
    let sweeper_handle = tokio::spawn(sweeper.run_until_cancelled(interval, sweeper_token));
    let signal = async move {
        shutdown.cancelled().await;
        sweeper_cancel.cancel();
        match sweeper_handle.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(std::io::Error::other(error.to_string())),
            Err(error) => Err(std::io::Error::other(error.to_string())),
        }
    };
    monitor
        .run_with_signal(signal)
        .await
        .map_err(|error| WorkerError::Worker(error.to_string()))
}

pub async fn handle_managed_workflow_job(
    job: WorkflowJob,
    executor: Arc<WorkflowExecutor>,
    store: Arc<dyn StateStore>,
    shutdown: WorkerShutdownConfig,
    worker: WorkerContext,
) -> Result<(), BoxDynError> {
    match shutdown.mode {
        WorkerShutdownMode::CancelInFlight => {
            let job_cancel = CancellationToken::new();
            let bridge_cancel = job_cancel.clone();
            let bridge_worker = worker.clone();
            let bridge = tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(25));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    if bridge_worker.is_shutting_down() {
                        bridge_cancel.cancel();
                        break;
                    }
                    ticker.tick().await;
                }
            });
            let result = executor.resume(&job.run_id, Some(job_cancel)).await;
            bridge.abort();
            let _ = bridge.await;
            map_workflow_result(result)
        }
        WorkerShutdownMode::DrainAndRelease => {
            if worker.is_shutting_down() {
                return Err(Box::new(TransientDrainError { run_id: job.run_id }));
            }
            let mut resume = Box::pin(executor.resume(&job.run_id, None));
            let mut ticker = tokio::time::interval(Duration::from_millis(25));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    result = &mut resume => return map_workflow_result(result),
                    _ = ticker.tick() => {
                        if worker.is_shutting_down() {
                            break;
                        }
                    }
                }
            }
            match tokio::time::timeout(shutdown.drain_timeout, &mut resume).await {
                Ok(result) => map_workflow_result(result),
                Err(_) => {
                    drop(resume);
                    store
                        .release_run_lease(&job.run_id, &shutdown.worker_id)
                        .await
                        .map_err(|error| Box::new(error) as BoxDynError)?;
                    Err(Box::new(TransientDrainError { run_id: job.run_id }))
                }
            }
        }
    }
}

fn map_workflow_result(
    result: Result<workflow_engine::WorkflowRunResult, workflow_engine::WorkflowError>,
) -> Result<(), BoxDynError> {
    match result {
        Ok(_) => Ok(()),
        Err(error) if error.is_terminal() => Err(Box::new(AbortError::new(error))),
        Err(error) => Err(Box::new(error)),
    }
}

#[async_trait]
pub trait JobEnqueuer: Clone + Send + Sync + 'static {
    async fn enqueue_recovery(
        &self,
        job: WorkflowJob,
        recovery_key: &str,
    ) -> Result<(), WorkerError>;
}

#[derive(Clone)]
pub struct MemoryJobEnqueuer {
    sink: Arc<Mutex<MemorySink<WorkflowJob>>>,
}

pub fn create_memory_queue() -> (MemoryStorage<WorkflowJob>, MemoryJobEnqueuer) {
    let (sender, receiver) = unbounded();
    let sender = Box::new(sender.sink_map_err(MemoryStorageError::from))
        as Box<
            dyn Sink<apalis_core::task::Task<WorkflowJob>, Error = MemoryStorageError>
                + Send
                + Sync
                + Unpin,
        >;
    let sink = MemorySink::new(Arc::new(FuturesMutex::new(sender)));
    let storage = MemoryStorage::new_with(sink.clone(), receiver.boxed());
    let enqueuer = MemoryJobEnqueuer {
        sink: Arc::new(Mutex::new(sink)),
    };
    (storage, enqueuer)
}

#[async_trait]
impl JobEnqueuer for MemoryJobEnqueuer {
    async fn enqueue_recovery(
        &self,
        job: WorkflowJob,
        recovery_key: &str,
    ) -> Result<(), WorkerError> {
        self.sink
            .lock()
            .await
            .send(recovery_task(job, recovery_key))
            .await
            .map_err(|error| WorkerError::Queue(error.to_string()))
    }
}

#[derive(Clone)]
pub struct PostgresJobEnqueuer {
    storage: Arc<Mutex<PostgresStorage<WorkflowJob>>>,
}

impl PostgresJobEnqueuer {
    pub fn new(storage: PostgresStorage<WorkflowJob>) -> Self {
        Self {
            storage: Arc::new(Mutex::new(storage)),
        }
    }
}

#[async_trait]
impl JobEnqueuer for PostgresJobEnqueuer {
    async fn enqueue_recovery(
        &self,
        job: WorkflowJob,
        recovery_key: &str,
    ) -> Result<(), WorkerError> {
        self.storage
            .lock()
            .await
            .push_task(recovery_task(job, recovery_key))
            .await
            .map_err(|error| WorkerError::Queue(error.to_string()))
    }
}

fn recovery_task(job: WorkflowJob, recovery_key: &str) -> apalis_core::task::Task<WorkflowJob> {
    TaskBuilder::new(job)
        .idempotency_key(recovery_key)
        .max_attempts(DEFAULT_JOB_MAX_ATTEMPTS)
        .build()
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    pub stale_found: usize,
    pub enqueued: usize,
    pub cooldown_skipped: usize,
}

pub struct StaleRunSweeper<E> {
    store: Arc<dyn StateStore>,
    enqueuer: E,
    stale_after: Duration,
    sweep_cooldown: Duration,
    max_seen_stale: usize,
    seen_stale: VecDeque<(WorkflowRunId, i64, tokio::time::Instant)>,
    sweep_seq: u64,
}

impl<E: JobEnqueuer> StaleRunSweeper<E> {
    pub fn new(
        store: Arc<dyn StateStore>,
        enqueuer: E,
        stale_after: Duration,
        sweep_cooldown: Duration,
        max_seen_stale: usize,
    ) -> Self {
        Self {
            store,
            enqueuer,
            stale_after,
            sweep_cooldown,
            max_seen_stale,
            seen_stale: VecDeque::new(),
            sweep_seq: 0,
        }
    }

    pub fn seen_stale_len(&self) -> usize {
        self.seen_stale.len()
    }

    pub async fn sweep_once(&mut self) -> Result<SweepReport, WorkerError> {
        let now = tokio::time::Instant::now();
        self.seen_stale
            .retain(|(_, _, seen_at)| now.duration_since(*seen_at) < self.sweep_cooldown);
        let cutoff = Utc::now()
            - chrono::Duration::from_std(self.stale_after)
                .map_err(|error| WorkerError::InvalidConfig(error.to_string()))?;
        let stale = self.store.list_stale_runs(cutoff).await?;
        let mut report = SweepReport {
            stale_found: stale.len(),
            ..SweepReport::default()
        };
        let previously_seen: HashSet<(WorkflowRunId, i64)> = self
            .seen_stale
            .iter()
            .map(|(run_id, epoch, _)| (run_id.clone(), *epoch))
            .collect();

        self.sweep_seq = self.sweep_seq.wrapping_add(1);
        for run in stale {
            let epoch = run.updated_at.timestamp_millis();
            let seen_key = (run.run_id.clone(), epoch);
            if previously_seen.contains(&seen_key) {
                report.cooldown_skipped += 1;
                continue;
            }
            let recovery_key = format!("{}:recover:{}:{}", run.run_id, epoch, self.sweep_seq);
            self.enqueuer
                .enqueue_recovery(
                    WorkflowJob {
                        run_id: run.run_id.clone(),
                        kind: WorkflowJobKind::Resume,
                    },
                    &recovery_key,
                )
                .await?;
            report.enqueued += 1;
            self.seen_stale.push_back((run.run_id, epoch, now));
            while self.seen_stale.len() > self.max_seen_stale {
                self.seen_stale.pop_front();
            }
        }
        Ok(report)
    }

    pub async fn run_until_cancelled(
        mut self,
        interval: Duration,
        cancel: CancellationToken,
    ) -> Result<(), WorkerError> {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                _ = ticker.tick() => {
                    if let Err(error) = self.sweep_once().await {
                        tracing::warn!(error = %error, "stale-run sweep failed; retrying next tick");
                    }
                }
            }
        }
    }
}

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_core::mock::MockAgentAdapter;
use agent_core::{AgentAdapter, AgentId};
use agent_native_worker::{
    create_memory_queue, handle_managed_workflow_job, monitor_shutdown_timeout,
    parse_agents_config, run_memory_worker, AgentDefinition, JobEnqueuer, ManagedWorkflowService,
    ShutdownController, StaleRunSweeper, WorkerConfig, WorkerError, WorkerShutdownConfig,
    WorkerShutdownMode,
};
use agent_runtime::AgentRuntime;
use apalis::prelude::{Service, Task, WorkerContext};
use chrono::{Duration as ChronoDuration, Utc};
use context_manager::ContextConfig;
use state_store::NodeId;
use state_store::{
    InMemoryStateStore, StateStore, WorkflowRunId, WorkflowRunRecord, WorkflowStatus,
};
use workflow_engine::{
    prepare_pending_run, submit_workflow, WorkflowExecutor, WorkflowExecutorConfig, WorkflowGraph,
    WorkflowJob, WorkflowJobKind, WorkflowNodeSpec,
};

type ConfigMutation = (&'static str, fn(&mut WorkerConfig));

#[test]
fn worker_config_validates_boundaries_and_syncs_executor_worker_id() {
    let mut config = WorkerConfig {
        worker_id: "worker-a".into(),
        ..WorkerConfig::default()
    };
    config.executor_config.worker_id = "wrong".into();
    config.validate().unwrap();
    assert_eq!(config.executor_config.worker_id, "worker-a");
    assert_eq!(config.shutdown_mode, WorkerShutdownMode::DrainAndRelease);

    let cases: [ConfigMutation; 7] = [
        ("worker_id", |config| config.worker_id.clear()),
        ("queue_name", |config| config.queue_name.clear()),
        ("concurrency", |config| config.concurrency = 0),
        ("drain_timeout", |config| {
            config.drain_timeout = Duration::ZERO;
        }),
        ("stale_sweep_interval", |config| {
            config.stale_sweep_interval = Duration::ZERO;
        }),
        ("stale_after", |config| {
            config.stale_after = Duration::ZERO;
        }),
        ("max_seen_stale", |config| config.max_seen_stale = 0),
    ];
    for (field, mutate) in cases {
        let mut invalid = WorkerConfig::default();
        mutate(&mut invalid);
        let error = invalid.validate().unwrap_err().to_string();
        assert!(error.contains(field), "{field}: {error}");
    }
}

#[test]
fn agents_config_defaults_a2a_to_strict_ssrf_policy() {
    let document = parse_agents_config(
        r#"{
            "agents": [
                {"kind":"a2a","agent_id":"strict","name":"Strict","base_url":"https://example.com"},
                {"kind":"a2a","agent_id":"dev","name":"Dev","base_url":"http://127.0.0.1:3000","allow_insecure_dev":true}
            ]
        }"#,
    )
    .unwrap();
    let AgentDefinition::A2a(strict) = &document.agents[0] else {
        panic!("expected A2A config");
    };
    assert_eq!(
        strict.ssrf_policy(),
        agent_adapter_a2a::SsrfPolicy::strict()
    );
    let AgentDefinition::A2a(dev) = &document.agents[1] else {
        panic!("expected A2A config");
    };
    assert_eq!(dev.ssrf_policy(), agent_adapter_a2a::SsrfPolicy::default());

    assert!(parse_agents_config(r#"{"agents":[],"unexpected":true}"#).is_err());
}

#[test]
fn agents_config_parses_subprocess_output_format_and_defaults_to_plain() {
    let document = parse_agents_config(
        r#"{
            "agents": [
                {"kind":"subprocess","agent_id":"plain-agent","program":"echo"},
                {"kind":"subprocess","agent_id":"claude-agent","program":"claude","output_format":"claude_stream_json"}
            ]
        }"#,
    )
    .unwrap();
    let AgentDefinition::Subprocess(plain) = &document.agents[0] else {
        panic!("expected Subprocess config");
    };
    assert_eq!(
        plain.output_format,
        agent_adapter_subprocess::OutputFormat::Plain
    );
    let AgentDefinition::Subprocess(claude) = &document.agents[1] else {
        panic!("expected Subprocess config");
    };
    assert_eq!(
        claude.output_format,
        agent_adapter_subprocess::OutputFormat::ClaudeStreamJson
    );
}

#[test]
fn agents_config_parses_agy_json_and_fail_on_permission_denial() {
    let document = parse_agents_config(
        r#"{
            "agents": [
                {"kind":"subprocess","agent_id":"a","program":"agy","output_format":"agy_json","fail_on_permission_denial":true},
                {"kind":"subprocess","agent_id":"b","program":"echo"}
            ]
        }"#,
    )
    .unwrap();
    let AgentDefinition::Subprocess(a) = &document.agents[0] else {
        panic!("expected Subprocess config");
    };
    assert_eq!(
        a.output_format,
        agent_adapter_subprocess::OutputFormat::AgyJson
    );
    assert!(a.fail_on_permission_denial);
    let AgentDefinition::Subprocess(b) = &document.agents[1] else {
        panic!("expected Subprocess config");
    };
    assert!(!b.fail_on_permission_denial);
    assert!(parse_agents_config(
        r#"{"agents":[{"kind":"subprocess","agent_id":"x","program":"p","output_format":"nope"}]}"#
    )
    .is_err());
}

#[derive(Clone, Default)]
struct RecordingEnqueuer {
    items: Arc<Mutex<Vec<(WorkflowJob, String)>>>,
}

#[async_trait::async_trait]
impl JobEnqueuer for RecordingEnqueuer {
    async fn enqueue_recovery(
        &self,
        job: WorkflowJob,
        recovery_key: &str,
    ) -> Result<(), WorkerError> {
        self.items
            .lock()
            .unwrap()
            .push((job, recovery_key.to_owned()));
        Ok(())
    }
}

async fn stale_run(store: &InMemoryStateStore, id: &str, status: WorkflowStatus) {
    let old = Utc::now() - ChronoDuration::minutes(5);
    store
        .create_run(
            WorkflowRunRecord {
                run_id: WorkflowRunId::from(id),
                workflow_name: id.into(),
                graph_json: serde_json::json!({"name": id, "nodes": [], "edges": []}),
                status,
                lease_owner: None,
                lease_expires_at: None,
                created_at: old,
                updated_at: old,
                error: None,
            },
            vec![],
            serde_json::json!(BTreeMap::<String, serde_json::Value>::new()),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn stale_sweeper_uses_fresh_keys_cooldown_and_bounded_cache() {
    let store = Arc::new(InMemoryStateStore::new());
    stale_run(store.as_ref(), "submitted-run", WorkflowStatus::Pending).await;
    stale_run(store.as_ref(), "expired-running", WorkflowStatus::Running).await;
    stale_run(store.as_ref(), "evicted-run", WorkflowStatus::Pending).await;
    let enqueuer = RecordingEnqueuer::default();
    let mut sweeper = StaleRunSweeper::new(
        store,
        enqueuer.clone(),
        Duration::from_secs(1),
        Duration::from_secs(60),
        2,
    );

    let first = sweeper.sweep_once().await.unwrap();
    assert_eq!(first.stale_found, 3);
    assert_eq!(first.enqueued, 3);
    assert_eq!(sweeper.seen_stale_len(), 2);

    let items = enqueuer.items.lock().unwrap().clone();
    assert_eq!(items.len(), 3);
    for (job, key) in &items {
        assert_eq!(job.kind, WorkflowJobKind::Resume);
        assert_ne!(key, job.run_id.as_str());
        assert!(key.starts_with(&format!("{}:recover:", job.run_id)));
    }

    let second = sweeper.sweep_once().await.unwrap();
    assert_eq!(second.enqueued, 1);
    assert_eq!(second.cooldown_skipped, 2);
    assert_eq!(sweeper.seen_stale_len(), 2);
}

fn one_node_graph() -> WorkflowGraph {
    WorkflowGraph {
        name: "worker-test".into(),
        nodes: vec![WorkflowNodeSpec {
            node_id: NodeId::new("a"),
            agent_id: AgentId::new("agent"),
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

async fn execution_fixture(
    delay: Duration,
    worker_id: &str,
) -> (Arc<dyn StateStore>, Arc<WorkflowExecutor>, WorkflowRunId) {
    let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
    let runtime = Arc::new(AgentRuntime::default());
    runtime
        .register_adapter(
            Arc::new(MockAgentAdapter::new("agent").with_delay(delay)) as Arc<dyn AgentAdapter>
        )
        .unwrap();
    let executor = Arc::new(
        WorkflowExecutor::new(
            runtime,
            Arc::clone(&store),
            WorkflowExecutorConfig {
                worker_id: worker_id.into(),
                lease_ttl: Duration::from_secs(2),
                ..WorkflowExecutorConfig::default()
            },
        )
        .unwrap(),
    );
    let run_id = prepare_pending_run(
        store.as_ref(),
        &one_node_graph(),
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();
    (store, executor, run_id)
}

fn shutting_down_context() -> WorkerContext {
    let mut context = WorkerContext::new("test-worker");
    context.start().unwrap();
    context.stop().unwrap();
    context
}

#[tokio::test]
async fn cancel_in_flight_marks_run_cancelled() {
    let (store, executor, run_id) =
        execution_fixture(Duration::from_secs(5), "cancel-worker").await;
    let result = handle_managed_workflow_job(
        WorkflowJob {
            run_id: run_id.clone(),
            kind: WorkflowJobKind::Resume,
        },
        executor,
        Arc::clone(&store),
        WorkerShutdownConfig {
            mode: WorkerShutdownMode::CancelInFlight,
            drain_timeout: Duration::from_millis(25),
            worker_id: "cancel-worker".into(),
        },
        shutting_down_context(),
    )
    .await;
    assert!(result.is_err());
    assert_eq!(
        store.get_run(&run_id).await.unwrap().status,
        WorkflowStatus::Cancelled
    );
}

fn running_context() -> WorkerContext {
    let mut context = WorkerContext::new("test-worker");
    context.start().unwrap();
    context
}

fn drain_config(worker_id: &str, drain_timeout: Duration) -> WorkerShutdownConfig {
    WorkerShutdownConfig {
        mode: WorkerShutdownMode::DrainAndRelease,
        drain_timeout,
        worker_id: worker_id.into(),
    }
}

#[tokio::test]
async fn drain_rejects_job_claimed_after_shutdown_started_without_resuming() {
    let (store, executor, run_id) =
        execution_fixture(Duration::from_millis(5), "drain-entry").await;
    let error = handle_managed_workflow_job(
        WorkflowJob {
            run_id: run_id.clone(),
            kind: WorkflowJobKind::Resume,
        },
        executor,
        Arc::clone(&store),
        drain_config("drain-entry", Duration::from_secs(1)),
        shutting_down_context(),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("drain timeout"), "{error}");
    let run = store.get_run(&run_id).await.unwrap();
    assert_eq!(run.status, WorkflowStatus::Pending, "resume must not start");
    assert!(run.lease_owner.is_none());
}

#[tokio::test]
async fn drain_completes_fast_job_and_releases_timed_out_slow_job() {
    let (fast_store, fast_executor, fast_id) =
        execution_fixture(Duration::from_millis(150), "drain-fast").await;
    let context = running_context();
    let stopper = context.clone();
    let handle = tokio::spawn(handle_managed_workflow_job(
        WorkflowJob {
            run_id: fast_id.clone(),
            kind: WorkflowJobKind::Resume,
        },
        fast_executor,
        Arc::clone(&fast_store),
        drain_config("drain-fast", Duration::from_secs(2)),
        context,
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;
    stopper.stop().unwrap();
    handle.await.unwrap().unwrap();
    assert_eq!(
        fast_store.get_run(&fast_id).await.unwrap().status,
        WorkflowStatus::Completed
    );

    let (slow_store, slow_executor, slow_id) =
        execution_fixture(Duration::from_secs(5), "drain-slow").await;
    let context = running_context();
    let stopper = context.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        stopper.stop().unwrap();
    });
    let result = handle_managed_workflow_job(
        WorkflowJob {
            run_id: slow_id.clone(),
            kind: WorkflowJobKind::Resume,
        },
        slow_executor,
        Arc::clone(&slow_store),
        WorkerShutdownConfig {
            mode: WorkerShutdownMode::DrainAndRelease,
            drain_timeout: Duration::from_millis(25),
            worker_id: "drain-slow".into(),
        },
        context,
    )
    .await;
    assert!(result.unwrap_err().to_string().contains("drain timeout"));
    let run = slow_store.get_run(&slow_id).await.unwrap();
    assert_eq!(run.status, WorkflowStatus::Running);
    assert!(run.lease_owner.is_none());
    assert!(run.lease_expires_at.is_none());
}

#[test]
fn monitor_timeout_has_strict_shutdown_margin() {
    let drain = Duration::from_secs(30);
    assert!(monitor_shutdown_timeout(drain) > drain + Duration::from_secs(5));
}

#[tokio::test]
async fn memory_queue_executes_submitted_workflow_end_to_end() {
    let (store, executor, _) = execution_fixture(Duration::ZERO, "memory-worker").await;
    let (mut storage, enqueuer) = create_memory_queue();
    let run_id = submit_workflow(
        store.as_ref(),
        &mut storage,
        one_node_graph(),
        BTreeMap::new(),
        &ContextConfig::default(),
    )
    .await
    .unwrap();
    let controller = ShutdownController::new();
    let runner = tokio::spawn(run_memory_worker(
        WorkerConfig {
            worker_id: "memory-worker".into(),
            stale_sweep_interval: Duration::from_secs(60),
            stale_after: Duration::from_secs(60),
            ..WorkerConfig::default()
        },
        executor,
        Arc::clone(&store),
        storage,
        enqueuer,
        controller.token(),
    ));

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if store.get_run(&run_id).await.unwrap().status == WorkflowStatus::Completed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    controller.shutdown();
    runner.await.unwrap().unwrap();
}

fn poll_ready_now(service: &mut ManagedWorkflowService) -> bool {
    let waker = futures::task::noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    match Service::<Task<WorkflowJob>>::poll_ready(service, &mut cx) {
        std::task::Poll::Ready(result) => {
            result.unwrap();
            true
        }
        std::task::Poll::Pending => false,
    }
}

#[tokio::test]
async fn poll_ready_applies_concurrency_backpressure_before_claiming_jobs() {
    let (store, executor, run_id) = execution_fixture(Duration::ZERO, "bp-worker").await;
    let mut first = ManagedWorkflowService::new(
        executor,
        store,
        drain_config("bp-worker", Duration::from_secs(1)),
    )
    .with_concurrency(1);
    let mut second = first.clone();

    assert!(poll_ready_now(&mut first));
    assert!(
        !poll_ready_now(&mut second),
        "a second job must not be claimed while the only slot is reserved"
    );

    let job = first.call(Task::new(WorkflowJob {
        run_id,
        kind: WorkflowJobKind::Resume,
    }));
    assert!(!poll_ready_now(&mut second), "permit moves into the job");
    assert!(job.await.is_err(), "task without WorkerContext aborts");
    assert!(poll_ready_now(&mut second), "permit released when job ends");
}

#[derive(Clone, Default)]
struct FlakyEnqueuer {
    calls: Arc<Mutex<usize>>,
    items: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl JobEnqueuer for FlakyEnqueuer {
    async fn enqueue_recovery(
        &self,
        _job: WorkflowJob,
        recovery_key: &str,
    ) -> Result<(), WorkerError> {
        let call = {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            *calls
        };
        if call == 1 {
            return Err(WorkerError::Queue("transient queue outage".into()));
        }
        self.items.lock().unwrap().push(recovery_key.to_owned());
        Ok(())
    }
}

#[tokio::test]
async fn sweeper_survives_transient_sweep_errors() {
    let store = Arc::new(InMemoryStateStore::new());
    stale_run(store.as_ref(), "flaky-run", WorkflowStatus::Pending).await;
    let enqueuer = FlakyEnqueuer::default();
    let sweeper = StaleRunSweeper::new(
        store,
        enqueuer.clone(),
        Duration::from_secs(1),
        Duration::from_secs(60),
        16,
    );
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle =
        tokio::spawn(sweeper.run_until_cancelled(Duration::from_millis(20), cancel.clone()));

    tokio::time::timeout(Duration::from_secs(2), async {
        while enqueuer.items.lock().unwrap().is_empty() {
            assert!(
                !handle.is_finished(),
                "sweeper exited after a transient error"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("second sweep should enqueue the stale run");
    assert!(*enqueuer.calls.lock().unwrap() >= 2);

    cancel.cancel();
    handle.await.unwrap().unwrap();
}

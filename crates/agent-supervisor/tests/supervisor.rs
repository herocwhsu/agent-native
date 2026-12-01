use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_core::mock::{MockAgentAdapter, MockCancelMode};
use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentEvent, AgentId, AgentRequest, AgentResponse,
    CancelLevel, ExecutionContext, ExecutionId, FinishReason, OutputStream, ReconcileContext,
    ReconcileOutcome, ReconcileReason, Reconciler,
};
use agent_supervisor::{AgentSupervisor, ExecutionOptions, SupervisorConfig};
use tokio::sync::{mpsc, Notify};
use tokio_util::sync::CancellationToken;

struct RecordingReconciler {
    contexts: Mutex<Vec<ReconcileContext>>,
    outcome: Mutex<Result<ReconcileOutcome, AgentError>>,
    delay: Duration,
}

impl RecordingReconciler {
    fn confirmed() -> Self {
        Self {
            contexts: Mutex::new(Vec::new()),
            outcome: Mutex::new(Ok(ReconcileOutcome::ConfirmedStopped)),
            delay: Duration::ZERO,
        }
    }

    fn failing(err: AgentError) -> Self {
        Self {
            contexts: Mutex::new(Vec::new()),
            outcome: Mutex::new(Err(err)),
            delay: Duration::ZERO,
        }
    }

    fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    fn calls(&self) -> Vec<ReconcileContext> {
        self.contexts.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl Reconciler for RecordingReconciler {
    async fn reconcile(&self, ctx: ReconcileContext) -> Result<ReconcileOutcome, AgentError> {
        self.contexts.lock().unwrap().push(ctx);
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        self.outcome.lock().unwrap().clone()
    }
}

struct CountingAdapter {
    capabilities: AgentCapabilities,
    current_active: Arc<AtomicUsize>,
    peak_active: Arc<AtomicUsize>,
    delay: Duration,
    entered_tx: Option<mpsc::Sender<ExecutionId>>,
    gate: Option<Arc<Notify>>,
    cancel_error: Option<AgentError>,
    cancel_delay: Duration,
    cancel_calls: Arc<AtomicUsize>,
    finish_with_ok_on_cancel: bool,
    finish_delay_on_cancel: Duration,
    panic_on_execute: bool,
    ignore_cancel_and_abort: bool,
}

impl CountingAdapter {
    fn new(id: &str) -> Self {
        Self {
            capabilities: AgentCapabilities {
                agent_id: AgentId::new(id),
                name: format!("counting-{id}"),
                supports_streaming: false,
                supports_cancellation: true,
                confirms_remote_cancel: true,
                supports_tools: false,
                tags: Vec::new(),
                max_concurrency: None,
            },
            current_active: Arc::new(AtomicUsize::new(0)),
            peak_active: Arc::new(AtomicUsize::new(0)),
            delay: Duration::ZERO,
            entered_tx: None,
            gate: None,
            cancel_error: None,
            cancel_delay: Duration::ZERO,
            cancel_calls: Arc::new(AtomicUsize::new(0)),
            finish_with_ok_on_cancel: false,
            finish_delay_on_cancel: Duration::ZERO,
            panic_on_execute: false,
            ignore_cancel_and_abort: false,
        }
    }

    fn with_max_concurrency(mut self, max: Option<usize>) -> Self {
        self.capabilities.max_concurrency = max;
        self
    }

    fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    fn with_entered_tx(mut self, tx: mpsc::Sender<ExecutionId>) -> Self {
        self.entered_tx = Some(tx);
        self
    }

    fn with_gate(mut self, gate: Arc<Notify>) -> Self {
        self.gate = Some(gate);
        self
    }

    fn with_cancel_error(mut self, err: AgentError) -> Self {
        self.cancel_error = Some(err);
        self
    }

    fn with_cancel_delay(mut self, delay: Duration) -> Self {
        self.cancel_delay = delay;
        self
    }

    fn with_finish_ok_on_cancel(mut self, delay: Duration) -> Self {
        self.finish_with_ok_on_cancel = true;
        self.finish_delay_on_cancel = delay;
        self
    }

    fn with_panic(mut self) -> Self {
        self.panic_on_execute = true;
        self
    }

    fn with_ignore_cancel(mut self) -> Self {
        self.ignore_cancel_and_abort = true;
        self
    }

    fn peak_active(&self) -> usize {
        self.peak_active.load(Ordering::SeqCst)
    }

    fn cancel_call_count(&self) -> usize {
        self.cancel_calls.load(Ordering::SeqCst)
    }
}

struct DecrementOnDrop(Arc<AtomicUsize>);

impl Drop for DecrementOnDrop {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl AgentAdapter for CountingAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        self.capabilities.clone()
    }

    async fn execute(
        &self,
        _request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let now = self.current_active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_active.fetch_max(now, Ordering::SeqCst);
        let _dec = DecrementOnDrop(Arc::clone(&self.current_active));

        if self.panic_on_execute {
            panic!("boom inside adapter");
        }

        if let Some(tx) = &self.entered_tx {
            let _ = tx.send(ctx.execution_id.clone()).await;
        }

        if let Some(gate) = &self.gate {
            tokio::select! {
                biased;
                _ = ctx.cancel_token.cancelled() => {
                    if self.finish_with_ok_on_cancel {
                        if !self.finish_delay_on_cancel.is_zero() {
                            tokio::time::sleep(self.finish_delay_on_cancel).await;
                        }
                        return Ok(AgentResponse {
                            execution_id: ctx.execution_id,
                            output: "completed-during-grace".into(),
                            finish_reason: FinishReason::Completed,
                            usage: None,
                            tool_calls: Vec::new(),
                            metadata: BTreeMap::new(),
                        });
                    }
                    if !self.ignore_cancel_and_abort {
                        return Err(AgentError::Cancelled);
                    }
                    std::future::pending::<()>().await;
                }
                _ = gate.notified() => {}
            }
        } else if !self.delay.is_zero() {
            if self.ignore_cancel_and_abort {
                tokio::time::sleep(self.delay).await;
            } else {
                tokio::select! {
                    biased;
                    _ = ctx.cancel_token.cancelled() => {
                        if self.finish_with_ok_on_cancel {
                            if !self.finish_delay_on_cancel.is_zero() {
                                tokio::time::sleep(self.finish_delay_on_cancel).await;
                            }
                            return Ok(AgentResponse {
                                execution_id: ctx.execution_id,
                                output: "completed-during-grace".into(),
                                finish_reason: FinishReason::Completed,
                                usage: None,
                                tool_calls: Vec::new(),
                                metadata: BTreeMap::new(),
                            });
                        }
                        return Err(AgentError::Cancelled);
                    }
                    _ = tokio::time::sleep(self.delay) => {}
                }
            }
        }

        Ok(AgentResponse {
            execution_id: ctx.execution_id,
            output: "ok".into(),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls: Vec::new(),
            metadata: BTreeMap::new(),
        })
    }

    async fn cancel(&self, _execution_id: &ExecutionId) -> Result<(), AgentError> {
        self.cancel_calls.fetch_add(1, Ordering::SeqCst);
        if !self.cancel_delay.is_zero() {
            tokio::time::sleep(self.cancel_delay).await;
        }
        if let Some(err) = &self.cancel_error {
            return Err(err.clone());
        }
        Ok(())
    }
}

fn collect_events(rx: &mut mpsc::Receiver<AgentEvent>) -> Vec<AgentEvent> {
    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    events
}

fn terminal_events(events: &[AgentEvent]) -> Vec<&AgentEvent> {
    events
        .iter()
        .filter(|e| matches!(e, AgentEvent::Completed { .. } | AgentEvent::Failed { .. }))
        .collect()
}

#[test]
fn config_defaults_try_new_and_new_validation() {
    let cfg = SupervisorConfig::default();
    assert_eq!(cfg.max_concurrency, 8);
    assert_eq!(cfg.default_timeout, Duration::from_secs(300));
    assert_eq!(cfg.grace_period, Duration::from_secs(5));
    assert_eq!(cfg.reconcile_timeout, Duration::from_secs(5));
    assert_eq!(cfg.abort_drain_timeout, Duration::from_millis(250));

    let err = AgentSupervisor::try_new(SupervisorConfig {
        max_concurrency: 0,
        ..SupervisorConfig::default()
    })
    .unwrap_err();
    assert_eq!(
        err,
        AgentError::InvalidRequest("max_concurrency must be >= 1".into())
    );

    assert!(AgentSupervisor::try_new(SupervisorConfig::default()).is_ok());

    let panicked = std::panic::catch_unwind(|| {
        let _ = AgentSupervisor::new(SupervisorConfig {
            max_concurrency: 0,
            ..SupervisorConfig::default()
        });
    });
    assert!(panicked.is_err());
}

#[tokio::test]
async fn enforces_global_and_per_agent_concurrency_caps() {
    let supervisor = Arc::new(AgentSupervisor::new(SupervisorConfig {
        max_concurrency: 2,
        ..SupervisorConfig::default()
    }));
    let adapter =
        Arc::new(CountingAdapter::new("global-cap").with_delay(Duration::from_millis(40)));

    let mut handles = Vec::new();
    for _ in 0..4 {
        handles.push(
            supervisor
                .spawn(
                    Arc::clone(&adapter) as Arc<dyn AgentAdapter>,
                    AgentRequest::new("work"),
                    None,
                    None,
                )
                .unwrap(),
        );
    }
    for h in handles {
        h.wait().await.unwrap();
    }
    assert!(
        adapter.peak_active() <= 2,
        "peak active was {}",
        adapter.peak_active()
    );
    assert_eq!(adapter.peak_active(), 2);
    assert_eq!(supervisor.active_count(), 0);

    let wide_supervisor = Arc::new(AgentSupervisor::new(SupervisorConfig {
        max_concurrency: 8,
        ..SupervisorConfig::default()
    }));
    let capped_adapter = Arc::new(
        CountingAdapter::new("agent-cap")
            .with_max_concurrency(Some(1))
            .with_delay(Duration::from_millis(35)),
    );
    let mut agent_handles = Vec::new();
    for _ in 0..3 {
        agent_handles.push(
            wide_supervisor
                .spawn(
                    Arc::clone(&capped_adapter) as Arc<dyn AgentAdapter>,
                    AgentRequest::new("work"),
                    None,
                    None,
                )
                .unwrap(),
        );
    }
    for h in agent_handles {
        h.wait().await.unwrap();
    }
    assert_eq!(capped_adapter.peak_active(), 1);
    assert_eq!(wide_supervisor.active_count(), 0);
}

#[tokio::test]
async fn normal_completion_forwards_streaming_and_single_completed_event() {
    let supervisor = AgentSupervisor::new(SupervisorConfig::default());
    let adapter = Arc::new(
        MockAgentAdapter::new("stream-agent")
            .with_chunks(["hello ", "world"])
            .with_delay(Duration::from_millis(5)),
    );
    let req = AgentRequest::new("hi");
    let exec_id = req.execution_id.clone();
    let (tx, mut rx) = mpsc::channel(32);

    let resp = supervisor
        .execute(adapter, req, Some(tx), None)
        .await
        .unwrap();
    assert_eq!(resp.execution_id, exec_id);
    assert_eq!(resp.output, "hello world");
    assert_eq!(resp.finish_reason, FinishReason::Completed);

    let events = collect_events(&mut rx);
    assert_eq!(
        events,
        vec![
            AgentEvent::Started {
                execution_id: exec_id.clone(),
                agent_id: AgentId::new("stream-agent"),
            },
            AgentEvent::OutputChunk {
                execution_id: exec_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "hello ".into(),
            },
            AgentEvent::OutputChunk {
                execution_id: exec_id.clone(),
                stream: OutputStream::Assistant,
                chunk: "world".into(),
            },
            AgentEvent::Completed {
                execution_id: exec_id,
                finish_reason: FinishReason::Completed,
            },
        ]
    );
    assert_eq!(terminal_events(&events).len(), 1);
    assert_eq!(supervisor.active_count(), 0);
}

#[tokio::test]
async fn spawn_registers_synchronously_and_drop_semantics_match_contract() {
    let supervisor = AgentSupervisor::new(SupervisorConfig::default());
    let adapter = Arc::new(
        MockAgentAdapter::new("coop")
            .with_delay(Duration::from_secs(5))
            .with_output("done"),
    );

    // Immediate cancel after spawn never misses with NotFound.
    let req = AgentRequest::new("quick-cancel");
    let exec_id = req.execution_id.clone();
    let handle = supervisor
        .spawn(
            Arc::clone(&adapter) as Arc<dyn AgentAdapter>,
            req,
            None,
            None,
        )
        .unwrap();
    assert_eq!(handle.execution_id(), &exec_id);
    assert!(!handle.cancel_token().is_cancelled());
    assert_eq!(supervisor.active_count(), 1);

    supervisor
        .cancel(&exec_id, "immediate cancel")
        .await
        .unwrap();
    assert!(handle.cancel_token().is_cancelled());
    assert_eq!(handle.wait().await, Err(AgentError::Cancelled));
    assert_eq!(supervisor.active_count(), 0);

    // Dropping ExecutionHandle does NOT cancel execution.
    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let gated_adapter = Arc::new(
        CountingAdapter::new("keep-running")
            .with_entered_tx(entered_tx)
            .with_gate(Arc::clone(&gate)),
    );
    let req2 = AgentRequest::new("detached");
    let exec_id2 = req2.execution_id.clone();
    let handle2 = supervisor
        .spawn(
            Arc::clone(&gated_adapter) as Arc<dyn AgentAdapter>,
            req2,
            None,
            None,
        )
        .unwrap();
    drop(handle2);
    assert_eq!(entered_rx.recv().await, Some(exec_id2.clone()));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(supervisor.active_count(), 1);
    gate.notify_one();
    for _ in 0..50 {
        if supervisor.active_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(supervisor.active_count(), 0);
    assert_eq!(gated_adapter.cancel_call_count(), 0);

    // Dropping execute(...) future triggers cooperative cancellation.
    let (entered_tx2, mut entered_rx2) = mpsc::channel(4);
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let slow_adapter = Arc::new(
        CountingAdapter::new("drop-future")
            .with_entered_tx(entered_tx2)
            .with_delay(Duration::from_secs(5)),
    );
    let req3 = AgentRequest::new("dropped-future");
    let exec_id3 = req3.execution_id.clone();
    {
        let fut = supervisor.execute(
            Arc::clone(&slow_adapter) as Arc<dyn AgentAdapter>,
            req3,
            Some(ev_tx),
            None,
        );
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut fut => panic!("should not finish before entered"),
            id = entered_rx2.recv() => assert_eq!(id, Some(exec_id3.clone())),
        }
        // fut is dropped here!
    }
    for _ in 0..50 {
        if supervisor.active_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(supervisor.active_count(), 0);
    assert_eq!(slow_adapter.cancel_call_count(), 1);
    let events = collect_events(&mut ev_rx);
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::Completed {
            execution_id,
            finish_reason: FinishReason::Cancelled
        } if execution_id == &exec_id3
    )));
}

#[tokio::test]
async fn rejects_duplicate_active_execution_id_and_releases_permits_on_all_paths() {
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        max_concurrency: 1,
        ..SupervisorConfig::default()
    });
    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let gated = Arc::new(
        CountingAdapter::new("dup-check")
            .with_entered_tx(entered_tx)
            .with_gate(Arc::clone(&gate)),
    );

    let shared_id = ExecutionId::from("dup-exec-1");
    let req1 = AgentRequest {
        execution_id: shared_id.clone(),
        ..AgentRequest::new("first")
    };
    let handle1 = supervisor
        .spawn(
            Arc::clone(&gated) as Arc<dyn AgentAdapter>,
            req1,
            None,
            None,
        )
        .unwrap();
    assert_eq!(entered_rx.recv().await, Some(shared_id.clone()));
    assert_eq!(supervisor.active_count(), 1);

    let req2 = AgentRequest {
        execution_id: shared_id.clone(),
        ..AgentRequest::new("second")
    };
    let dup_err = supervisor
        .execute(
            Arc::clone(&gated) as Arc<dyn AgentAdapter>,
            req2,
            None,
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        dup_err,
        AgentError::InvalidRequest("duplicate active execution_id".into())
    );
    assert_eq!(supervisor.active_count(), 1);

    gate.notify_one();
    handle1.wait().await.unwrap();
    assert_eq!(supervisor.active_count(), 0);

    // Permit not leaked after adapter error.
    let err_adapter =
        Arc::new(MockAgentAdapter::new("err").with_error(AgentError::Process("fail".into())));
    assert!(supervisor
        .execute(err_adapter, AgentRequest::new("e"), None, None)
        .await
        .is_err());

    // Permit not leaked after cancel.
    let coop_adapter = Arc::new(MockAgentAdapter::new("c").with_delay(Duration::from_secs(5)));
    let cancel_req = AgentRequest::new("c");
    let cancel_id = cancel_req.execution_id.clone();
    let cancel_h = supervisor
        .spawn(coop_adapter, cancel_req, None, None)
        .unwrap();
    supervisor.cancel(&cancel_id, "stop").await.unwrap();
    assert_eq!(cancel_h.wait().await, Err(AgentError::Cancelled));

    // Permit not leaked after panic.
    let panic_adapter = Arc::new(CountingAdapter::new("p").with_panic());
    assert!(supervisor
        .execute(panic_adapter, AgentRequest::new("p"), None, None)
        .await
        .is_err());

    // Final execution succeeds with max_concurrency == 1, proving zero permit leaks.
    let ok_adapter = Arc::new(MockAgentAdapter::new("ok").with_output("clean"));
    let resp = supervisor
        .execute(ok_adapter, AgentRequest::new("final"), None, None)
        .await
        .unwrap();
    assert_eq!(resp.output, "clean");
    assert_eq!(supervisor.active_count(), 0);
}

#[tokio::test]
async fn queued_cancellation_skips_adapter_cancel_and_reconciler() {
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        max_concurrency: 1,
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let blocker = Arc::new(
        CountingAdapter::new("blocker")
            .with_entered_tx(entered_tx)
            .with_gate(Arc::clone(&gate)),
    );
    let queued_adapter =
        Arc::new(CountingAdapter::new("queued").with_delay(Duration::from_secs(5)));

    let h1 = supervisor
        .spawn(
            Arc::clone(&blocker) as Arc<dyn AgentAdapter>,
            AgentRequest::new("first"),
            None,
            None,
        )
        .unwrap();
    assert!(entered_rx.recv().await.is_some());

    let q_req = AgentRequest::new("queued");
    let q_id = q_req.execution_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let h2 = supervisor
        .spawn(
            Arc::clone(&queued_adapter) as Arc<dyn AgentAdapter>,
            q_req,
            Some(ev_tx),
            None,
        )
        .unwrap();
    assert_eq!(supervisor.active_count(), 2);

    supervisor
        .cancel(&q_id, "cancelled while queued")
        .await
        .unwrap();
    assert_eq!(h2.wait().await, Err(AgentError::Cancelled));

    let events = collect_events(&mut ev_rx);
    assert_eq!(
        events,
        vec![
            AgentEvent::Cancelling {
                execution_id: q_id.clone(),
                level: CancelLevel::Cooperative,
                reason: "cancelled while queued".into(),
            },
            AgentEvent::Completed {
                execution_id: q_id,
                finish_reason: FinishReason::Cancelled,
            },
        ]
    );
    assert_eq!(terminal_events(&events).len(), 1);
    assert_eq!(queued_adapter.cancel_call_count(), 0);
    assert!(reconciler.calls().is_empty());

    gate.notify_one();
    h1.wait().await.unwrap();
    assert_eq!(supervisor.active_count(), 0);
}

#[tokio::test]
async fn cooperative_cancel_within_grace_period_skips_l3_and_l4() {
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(200),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let gate = Arc::new(Notify::new());
    let adapter = Arc::new(
        CountingAdapter::new("coop-grace")
            .with_entered_tx(entered_tx)
            .with_gate(Arc::clone(&gate)),
    );

    let req = AgentRequest::new("run");
    let exec_id = req.execution_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let handle = supervisor
        .spawn(
            Arc::clone(&adapter) as Arc<dyn AgentAdapter>,
            req,
            Some(ev_tx),
            None,
        )
        .unwrap();
    assert_eq!(entered_rx.recv().await, Some(exec_id.clone()));

    supervisor.cancel(&exec_id, "user stop").await.unwrap();
    assert_eq!(handle.wait().await, Err(AgentError::Cancelled));

    let events = collect_events(&mut ev_rx);
    assert_eq!(
        events,
        vec![
            AgentEvent::Started {
                execution_id: exec_id.clone(),
                agent_id: AgentId::new("coop-grace"),
            },
            AgentEvent::Cancelling {
                execution_id: exec_id.clone(),
                level: CancelLevel::Cooperative,
                reason: "user stop".into(),
            },
            AgentEvent::Cancelling {
                execution_id: exec_id.clone(),
                level: CancelLevel::GracePeriod,
                reason: "user stop".into(),
            },
            AgentEvent::Completed {
                execution_id: exec_id,
                finish_reason: FinishReason::Cancelled,
            },
        ]
    );
    assert_eq!(adapter.cancel_call_count(), 1);
    assert!(reconciler.calls().is_empty());
}

#[tokio::test]
async fn grace_period_preserves_ok_response_after_timeout_or_cancel() {
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(200),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    let adapter = Arc::new(
        CountingAdapter::new("finish-in-grace")
            .with_delay(Duration::from_secs(5))
            .with_finish_ok_on_cancel(Duration::from_millis(15)),
    );

    let req = AgentRequest::new("almost done");
    let exec_id = req.execution_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let resp = supervisor
        .execute(
            Arc::clone(&adapter) as Arc<dyn AgentAdapter>,
            req,
            Some(ev_tx),
            Some(Duration::from_millis(25)),
        )
        .await
        .unwrap();

    assert_eq!(resp.execution_id, exec_id);
    assert_eq!(resp.output, "completed-during-grace");
    assert_eq!(resp.finish_reason, FinishReason::Completed);

    let events = collect_events(&mut ev_rx);
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::Cancelling {
            level: CancelLevel::GracePeriod,
            ..
        }
    )));
    assert_eq!(
        events.last(),
        Some(&AgentEvent::Completed {
            execution_id: exec_id,
            finish_reason: FinishReason::Completed,
        })
    );
    assert_eq!(terminal_events(&events).len(), 1);
    assert!(reconciler.calls().is_empty());
}

#[tokio::test]
async fn stubborn_adapter_escalates_through_l3_abort_and_l4_reconcile() {
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(30),
        reconcile_timeout: Duration::from_millis(200),
        abort_drain_timeout: Duration::from_millis(100),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    // Case A: MockCancelMode::IgnoreCancel (supports_cancellation = true)
    let stubborn = Arc::new(
        MockAgentAdapter::new("stubborn-agent")
            .with_cancel_mode(MockCancelMode::IgnoreCancel)
            .with_delay(Duration::from_secs(10)),
    );
    let mut req = AgentRequest::new("hang");
    req.idempotency_key = Some("idem-stubborn".into());
    req.metadata
        .insert("step".into(), serde_json::json!("plan"));
    let exec_id = req.execution_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(32);

    let handle = supervisor
        .spawn(
            Arc::clone(&stubborn) as Arc<dyn AgentAdapter>,
            req,
            Some(ev_tx),
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;
    supervisor.cancel(&exec_id, "force stop").await.unwrap();
    assert_eq!(handle.wait().await, Err(AgentError::Cancelled));

    let events = collect_events(&mut ev_rx);
    assert_eq!(
        events,
        vec![
            AgentEvent::Started {
                execution_id: exec_id.clone(),
                agent_id: AgentId::new("stubborn-agent"),
            },
            AgentEvent::Cancelling {
                execution_id: exec_id.clone(),
                level: CancelLevel::Cooperative,
                reason: "force stop".into(),
            },
            AgentEvent::Cancelling {
                execution_id: exec_id.clone(),
                level: CancelLevel::GracePeriod,
                reason: "force stop".into(),
            },
            AgentEvent::Cancelling {
                execution_id: exec_id.clone(),
                level: CancelLevel::ForceTerminate,
                reason: "force stop".into(),
            },
            AgentEvent::Cancelling {
                execution_id: exec_id.clone(),
                level: CancelLevel::Reconcile,
                reason: "force stop".into(),
            },
            AgentEvent::Reconciled {
                execution_id: exec_id.clone(),
                reason: ReconcileReason::ForceTerminated,
                outcome: ReconcileOutcome::ConfirmedStopped,
            },
            AgentEvent::Completed {
                execution_id: exec_id.clone(),
                finish_reason: FinishReason::Cancelled,
            },
        ]
    );
    assert_eq!(stubborn.active_count(), 0);

    let calls = reconciler.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].execution_id, exec_id);
    assert_eq!(calls[0].agent_id, AgentId::new("stubborn-agent"));
    assert_eq!(calls[0].idempotency_key.as_deref(), Some("idem-stubborn"));
    assert_eq!(
        calls[0].metadata.get("step"),
        Some(&serde_json::json!("plan"))
    );
    assert_eq!(calls[0].reason, ReconcileReason::ForceTerminated);

    // Case B: !supports_cancellation skips L2 GracePeriod and goes L1 -> L3 -> L4
    let no_cancel = Arc::new(
        MockAgentAdapter::new("no-cancel")
            .with_supports_cancellation(false)
            .with_cancel_mode(MockCancelMode::IgnoreCancel)
            .with_delay(Duration::from_secs(10)),
    );
    let req2 = AgentRequest::new("uncancellable");
    let exec_id2 = req2.execution_id.clone();
    let (ev_tx2, mut ev_rx2) = mpsc::channel(32);
    let handle2 = supervisor
        .spawn(
            Arc::clone(&no_cancel) as Arc<dyn AgentAdapter>,
            req2,
            Some(ev_tx2),
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;
    supervisor
        .cancel(&exec_id2, "abort immediately")
        .await
        .unwrap();
    assert_eq!(handle2.wait().await, Err(AgentError::Cancelled));

    let events2 = collect_events(&mut ev_rx2);
    assert!(!events2.iter().any(|e| matches!(
        e,
        AgentEvent::Cancelling {
            level: CancelLevel::GracePeriod,
            ..
        }
    )));
    assert!(events2.iter().any(|e| matches!(
        e,
        AgentEvent::Cancelling {
            level: CancelLevel::ForceTerminate,
            ..
        }
    )));
    assert!(events2.iter().any(|e| matches!(
        e,
        AgentEvent::Reconciled {
            reason: ReconcileReason::ForceTerminated,
            ..
        }
    )));
    assert!(no_cancel.recorded_cancels().is_empty());

    // Case C: Reconciler failure emits Failed terminal event
    let fail_reconciler = Arc::new(RecordingReconciler::failing(AgentError::Transport(
        "503".into(),
    )));
    let fail_supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(20),
        reconcile_timeout: Duration::from_millis(100),
        abort_drain_timeout: Duration::from_millis(50),
        ..SupervisorConfig::default()
    })
    .with_reconciler(fail_reconciler);
    let (ev_tx3, mut ev_rx3) = mpsc::channel(32);
    let req3 = AgentRequest::new("reconcile-err");
    let exec_id3 = req3.execution_id.clone();
    let handle3 = fail_supervisor
        .spawn(
            Arc::clone(&stubborn) as Arc<dyn AgentAdapter>,
            req3,
            Some(ev_tx3),
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    fail_supervisor.cancel(&exec_id3, "stop").await.unwrap();
    let _ = handle3.wait().await;
    let events3 = collect_events(&mut ev_rx3);
    assert_eq!(
        terminal_events(&events3),
        vec![&AgentEvent::Failed {
            execution_id: exec_id3,
            error: AgentError::Transport("503".into()),
        }]
    );

    // Case D: Reconciler timeout emits Failed terminal event
    let slow_reconciler =
        Arc::new(RecordingReconciler::confirmed().with_delay(Duration::from_millis(300)));
    let timeout_rec_supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(20),
        reconcile_timeout: Duration::from_millis(25),
        abort_drain_timeout: Duration::from_millis(50),
        ..SupervisorConfig::default()
    })
    .with_reconciler(slow_reconciler);
    let (ev_tx4, mut ev_rx4) = mpsc::channel(32);
    let req4 = AgentRequest::new("reconcile-timeout");
    let exec_id4 = req4.execution_id.clone();
    let handle4 = timeout_rec_supervisor
        .spawn(
            Arc::clone(&stubborn) as Arc<dyn AgentAdapter>,
            req4,
            Some(ev_tx4),
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    timeout_rec_supervisor
        .cancel(&exec_id4, "stop")
        .await
        .unwrap();
    let _ = handle4.wait().await;
    let events4 = collect_events(&mut ev_rx4);
    assert_eq!(
        terminal_events(&events4),
        vec![&AgentEvent::Failed {
            execution_id: exec_id4,
            error: AgentError::TimedOut(Duration::from_millis(25)),
        }]
    );
}

#[tokio::test]
async fn timeout_escalates_and_reconciles_unconfirmed_remote_cancel() {
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(25),
        reconcile_timeout: Duration::from_millis(200),
        abort_drain_timeout: Duration::from_millis(50),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    // Timeout on stubborn adapter triggers L1 -> L2 -> L3 -> L4 and returns TimedOut
    let stubborn = Arc::new(
        MockAgentAdapter::new("timeout-stubborn")
            .with_cancel_mode(MockCancelMode::IgnoreCancel)
            .with_delay(Duration::from_secs(10)),
    );
    let timeout = Duration::from_millis(25);
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let req1 = AgentRequest::new("t1");
    let id1 = req1.execution_id.clone();
    let err = supervisor
        .execute(stubborn, req1, Some(ev_tx), Some(timeout))
        .await
        .unwrap_err();
    assert_eq!(err, AgentError::TimedOut(timeout));
    let events1 = collect_events(&mut ev_rx);
    assert_eq!(
        events1.last(),
        Some(&AgentEvent::Completed {
            execution_id: id1,
            finish_reason: FinishReason::TimedOut,
        })
    );
    assert_eq!(reconciler.calls().len(), 1);

    // Timeout on !confirms_remote_cancel triggers L4 ReconcileReason::TimedOut even if local future stops cleanly in L2
    let unconfirmed_coop = Arc::new(
        MockAgentAdapter::new("http-no-cancel-path")
            .with_confirms_remote_cancel(false)
            .with_cancel_mode(MockCancelMode::Cooperative)
            .with_delay(Duration::from_secs(10)),
    );
    let (ev_tx2, mut ev_rx2) = mpsc::channel(32);
    let req2 = AgentRequest::new("t2");
    let id2 = req2.execution_id.clone();
    let err2 = supervisor
        .execute(unconfirmed_coop, req2, Some(ev_tx2), Some(timeout))
        .await
        .unwrap_err();
    assert_eq!(err2, AgentError::TimedOut(timeout));

    let events2 = collect_events(&mut ev_rx2);
    assert!(!events2.iter().any(|e| matches!(
        e,
        AgentEvent::Cancelling {
            level: CancelLevel::ForceTerminate,
            ..
        }
    )));
    assert!(events2.iter().any(|e| matches!(
        e,
        AgentEvent::Reconciled {
            execution_id,
            reason: ReconcileReason::TimedOut,
            outcome: ReconcileOutcome::ConfirmedStopped,
        } if execution_id == &id2
    )));
    assert_eq!(
        events2.last(),
        Some(&AgentEvent::Completed {
            execution_id: id2,
            finish_reason: FinishReason::TimedOut,
        })
    );
    assert_eq!(reconciler.calls().len(), 2);
    assert_eq!(reconciler.calls()[1].reason, ReconcileReason::TimedOut);
}

#[tokio::test]
async fn panic_in_adapter_maps_to_internal_error_emits_failed_and_releases_permit() {
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        max_concurrency: 1,
        ..SupervisorConfig::default()
    });
    let panic_adapter = Arc::new(CountingAdapter::new("panicker").with_panic());
    let req = AgentRequest::new("boom");
    let exec_id = req.execution_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(16);

    let err = supervisor
        .execute(panic_adapter, req, Some(ev_tx), None)
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::Internal(_)));

    let events = collect_events(&mut ev_rx);
    assert_eq!(
        terminal_events(&events),
        vec![&AgentEvent::Failed {
            execution_id: exec_id,
            error: err,
        }]
    );
    assert_eq!(supervisor.active_count(), 0);

    // Permit was released.
    let ok = Arc::new(MockAgentAdapter::new("ok").with_output("alive"));
    assert_eq!(
        supervisor
            .execute(ok, AgentRequest::new("next"), None, None)
            .await
            .unwrap()
            .output,
        "alive"
    );
}

#[tokio::test]
async fn shutdown_rejects_new_tasks_drains_cleanly_or_aborts_and_reconciles_on_timeout() {
    // Case A: Drains cooperative tasks cleanly within drain_timeout -> Ok(())
    let reconciler1 = Arc::new(RecordingReconciler::confirmed());
    let sup1 = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(200),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler1) as Arc<dyn Reconciler>);

    let coop = Arc::new(MockAgentAdapter::new("coop-sd").with_delay(Duration::from_secs(5)));
    let h1 = sup1
        .spawn(
            Arc::clone(&coop) as Arc<dyn AgentAdapter>,
            AgentRequest::new("a"),
            None,
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;

    sup1.shutdown(Duration::from_millis(500)).await.unwrap();
    assert_eq!(h1.wait().await, Err(AgentError::Cancelled));
    assert_eq!(sup1.active_count(), 0);
    assert!(reconciler1.calls().is_empty());

    // Subsequent execute/spawn rejected with Cancelled
    assert_eq!(
        sup1.spawn(
            Arc::clone(&coop) as Arc<dyn AgentAdapter>,
            AgentRequest::new("after"),
            None,
            None
        )
        .unwrap_err(),
        AgentError::Cancelled
    );
    assert_eq!(
        sup1.execute(coop, AgentRequest::new("after-exec"), None, None)
            .await
            .unwrap_err(),
        AgentError::Cancelled
    );

    // Case B: Drain timeout expires -> aborts remaining tasks, runs bounded Reconciler(Shutdown), returns Err(TimedOut)
    let reconciler2 = Arc::new(RecordingReconciler::confirmed());
    let sup2 = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_secs(5),
        reconcile_timeout: Duration::from_millis(200),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler2) as Arc<dyn Reconciler>);

    let stubborn = Arc::new(
        MockAgentAdapter::new("stubborn-sd")
            .with_cancel_mode(MockCancelMode::IgnoreCancel)
            .with_delay(Duration::from_secs(10)),
    );
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let req2 = AgentRequest::new("stuck");
    let id2 = req2.execution_id.clone();
    let h2 = sup2
        .spawn(
            Arc::clone(&stubborn) as Arc<dyn AgentAdapter>,
            req2,
            Some(ev_tx),
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    let drain_timeout = Duration::from_millis(40);
    let sd_err = sup2.shutdown(drain_timeout).await.unwrap_err();
    assert_eq!(sd_err, AgentError::TimedOut(drain_timeout));

    let calls = reconciler2.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].execution_id, id2);
    assert_eq!(calls[0].reason, ReconcileReason::Shutdown);

    assert_eq!(h2.wait().await, Err(AgentError::Cancelled));
    let events = collect_events(&mut ev_rx);
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::Reconciled {
            execution_id,
            reason: ReconcileReason::Shutdown,
            outcome: ReconcileOutcome::ConfirmedStopped,
        } if execution_id == &id2
    )));
    assert_eq!(terminal_events(&events).len(), 1);
    for _ in 0..50 {
        if stubborn.active_count() == 0 && sup2.active_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(stubborn.active_count(), 0);
    assert_eq!(sup2.active_count(), 0);
}

#[tokio::test]
async fn parent_cancel_token_and_unknown_cancel_and_cancel_error_reconcile() {
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(100),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    let unknown = ExecutionId::from("does-not-exist");
    assert!(matches!(
        supervisor.cancel(&unknown, "x").await,
        Err(AgentError::NotFound(_))
    ));

    // Parent cancel token cancels execution
    let parent = CancellationToken::new();
    let coop = Arc::new(MockAgentAdapter::new("parent-coop").with_delay(Duration::from_secs(5)));
    let h = supervisor
        .spawn_with_options(
            coop,
            AgentRequest::new("p"),
            None,
            ExecutionOptions {
                timeout_override: None,
                parent_cancel_token: Some(parent.clone()),
            },
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;
    parent.cancel();
    assert_eq!(h.wait().await, Err(AgentError::Cancelled));
    assert!(reconciler.calls().is_empty());

    // adapter.cancel returning Err triggers Level 4 CancelFailed even if local task stopped
    let cancel_err_adapter = Arc::new(
        CountingAdapter::new("cancel-err")
            .with_delay(Duration::from_secs(5))
            .with_cancel_error(AgentError::Transport("remote cancel 503".into())),
    );
    let req = AgentRequest::new("c-err");
    let exec_id = req.execution_id.clone();
    let h2 = supervisor
        .spawn(cancel_err_adapter, req, None, None)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;
    supervisor.cancel(&exec_id, "stop").await.unwrap();
    assert_eq!(h2.wait().await, Err(AgentError::Cancelled));

    let calls = reconciler.calls();
    assert_eq!(calls.len(), 1);
    assert!(matches!(calls[0].reason, ReconcileReason::CancelFailed(_)));
}

#[tokio::test]
async fn cancel_timeout_and_idempotent_double_cancel_and_zero_agent_concurrency() {
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(25),
        reconcile_timeout: Duration::from_millis(100),
        abort_drain_timeout: Duration::from_millis(50),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    // AgentCapabilities::max_concurrency == Some(0) rejected
    let zero_cap = Arc::new(CountingAdapter::new("zero-cap").with_max_concurrency(Some(0)));
    assert!(matches!(
        supervisor.spawn(zero_cap, AgentRequest::new("z"), None, None),
        Err(AgentError::InvalidRequest(_))
    ));

    // Hanging adapter.cancel times out at grace_period -> L3 -> L4 CancelFailed; double cancel is idempotent
    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let slow_cancel = Arc::new(
        CountingAdapter::new("slow-cancel")
            .with_entered_tx(entered_tx)
            .with_delay(Duration::from_secs(5))
            .with_ignore_cancel()
            .with_cancel_delay(Duration::from_millis(200)),
    );
    let req = AgentRequest::new("slow-c");
    let exec_id = req.execution_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let handle = supervisor
        .spawn(
            Arc::clone(&slow_cancel) as Arc<dyn AgentAdapter>,
            req,
            Some(ev_tx),
            None,
        )
        .unwrap();
    assert_eq!(entered_rx.recv().await, Some(exec_id.clone()));

    supervisor.cancel(&exec_id, "first reason").await.unwrap();
    supervisor.cancel(&exec_id, "second reason").await.unwrap();
    assert_eq!(handle.wait().await, Err(AgentError::Cancelled));
    assert_eq!(slow_cancel.cancel_call_count(), 1);

    let events = collect_events(&mut ev_rx);
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::Cancelling {
            level: CancelLevel::Cooperative,
            reason,
            ..
        } if reason == "first reason"
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::Reconciled {
            reason: ReconcileReason::CancelFailed(_),
            ..
        }
    )));
    assert_eq!(reconciler.calls().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_drain_timeout_bounds_blocking_adapter_task() {
    struct BlockingAdapter;

    #[async_trait::async_trait]
    impl AgentAdapter for BlockingAdapter {
        fn capabilities(&self) -> AgentCapabilities {
            AgentCapabilities {
                agent_id: AgentId::new("blocking"),
                name: "blocking".into(),
                supports_streaming: false,
                supports_cancellation: false,
                confirms_remote_cancel: true,
                supports_tools: false,
                tags: Vec::new(),
                max_concurrency: None,
            }
        }

        async fn execute(
            &self,
            _request: AgentRequest,
            ctx: ExecutionContext,
        ) -> Result<AgentResponse, AgentError> {
            std::thread::sleep(Duration::from_millis(120));
            Ok(AgentResponse {
                execution_id: ctx.execution_id,
                output: "too late".into(),
                finish_reason: FinishReason::Completed,
                usage: None,
                tool_calls: Vec::new(),
                metadata: BTreeMap::new(),
            })
        }

        async fn cancel(&self, _execution_id: &ExecutionId) -> Result<(), AgentError> {
            Ok(())
        }
    }

    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        abort_drain_timeout: Duration::from_millis(25),
        reconcile_timeout: Duration::from_millis(100),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    let start = tokio::time::Instant::now();
    let err = supervisor
        .execute(
            Arc::new(BlockingAdapter),
            AgentRequest::new("block"),
            None,
            Some(Duration::from_millis(15)),
        )
        .await
        .unwrap_err();
    let elapsed = start.elapsed();

    assert_eq!(err, AgentError::TimedOut(Duration::from_millis(15)));
    assert!(
        elapsed < Duration::from_millis(100),
        "supervisor hung for {elapsed:?} instead of respecting abort_drain_timeout"
    );
    assert_eq!(reconciler.calls().len(), 1);
    assert_eq!(
        reconciler.calls()[0].reason,
        ReconcileReason::ForceTerminated
    );
    tokio::time::sleep(Duration::from_millis(130)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawn_vs_shutdown_race_never_leaves_active_tasks_after_shutdown_ok() {
    for _ in 0..80 {
        let supervisor = Arc::new(AgentSupervisor::new(SupervisorConfig::default()));
        let adapter = Arc::new(
            MockAgentAdapter::new("race")
                .with_delay(Duration::from_millis(5))
                .with_output("ok"),
        );

        let sup_spawn = Arc::clone(&supervisor);
        let adp_spawn = Arc::clone(&adapter);
        let spawn_task = tokio::spawn(async move {
            let mut handles = Vec::new();
            for _ in 0..8 {
                if let Ok(h) = sup_spawn.spawn(
                    Arc::clone(&adp_spawn) as Arc<dyn AgentAdapter>,
                    AgentRequest::new("r"),
                    None,
                    None,
                ) {
                    handles.push(h);
                }
                tokio::task::yield_now().await;
            }
            handles
        });

        let sup_sd = Arc::clone(&supervisor);
        let sd_task = tokio::spawn(async move {
            tokio::task::yield_now().await;
            sup_sd.shutdown(Duration::from_millis(500)).await
        });

        let (handles, sd_res) = tokio::join!(spawn_task, sd_task);
        let handles = handles.unwrap();
        assert_eq!(sd_res.unwrap(), Ok(()));
        assert_eq!(
            supervisor.active_count(),
            0,
            "active_count must be 0 after shutdown returns Ok(())"
        );
        assert_eq!(
            adapter.active_count(),
            0,
            "adapter active_count must be 0 after shutdown returns Ok(())"
        );
        for h in handles {
            let _ = h.wait().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_drain_timeout_aborts_l1_cancel_drains_tasks_and_keeps_terminal_event_last() {
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_secs(5),
        reconcile_timeout: Duration::from_millis(200),
        abort_drain_timeout: Duration::from_millis(100),
        ..SupervisorConfig::default()
    })
    .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);

    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let adapter = Arc::new(
        CountingAdapter::new("l1-hang-on-sd")
            .with_entered_tx(entered_tx)
            .with_delay(Duration::from_secs(5))
            .with_ignore_cancel()
            .with_cancel_delay(Duration::from_millis(150)),
    );

    let req = AgentRequest::new("hang-in-l1");
    let exec_id = req.execution_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let handle = supervisor
        .spawn(
            Arc::clone(&adapter) as Arc<dyn AgentAdapter>,
            req,
            Some(ev_tx),
            None,
        )
        .unwrap();
    assert_eq!(entered_rx.recv().await, Some(exec_id.clone()));

    let drain_timeout = Duration::from_millis(30);
    let sd_err = supervisor.shutdown(drain_timeout).await.unwrap_err();
    assert_eq!(sd_err, AgentError::TimedOut(drain_timeout));

    assert_eq!(adapter.current_active.load(Ordering::SeqCst), 0);
    assert_eq!(supervisor.active_count(), 0);
    assert_eq!(reconciler.calls().len(), 1);
    assert_eq!(reconciler.calls()[0].reason, ReconcileReason::Shutdown);
    assert_eq!(handle.wait().await, Err(AgentError::Cancelled));

    tokio::time::sleep(Duration::from_millis(200)).await;

    let events = collect_events(&mut ev_rx);
    assert_eq!(terminal_events(&events).len(), 1);
    assert_eq!(
        events.last(),
        Some(&AgentEvent::Completed {
            execution_id: exec_id,
            finish_reason: FinishReason::Cancelled,
        })
    );
}

#[tokio::test]
async fn queued_parent_cancel_cancels_handle_token_and_l1_l2_share_grace_budget() {
    let supervisor = AgentSupervisor::new(SupervisorConfig {
        max_concurrency: 1,
        ..SupervisorConfig::default()
    });
    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let blocker = Arc::new(
        CountingAdapter::new("blocker-parent")
            .with_entered_tx(entered_tx)
            .with_gate(Arc::clone(&gate)),
    );
    let h1 = supervisor
        .spawn(blocker, AgentRequest::new("block"), None, None)
        .unwrap();
    assert!(entered_rx.recv().await.is_some());

    let parent = CancellationToken::new();
    let queued =
        Arc::new(MockAgentAdapter::new("queued-parent").with_delay(Duration::from_secs(5)));
    let h2 = supervisor
        .spawn_with_options(
            queued,
            AgentRequest::new("q"),
            None,
            ExecutionOptions {
                timeout_override: None,
                parent_cancel_token: Some(parent.clone()),
            },
        )
        .unwrap();
    parent.cancel();

    let token_copy = h2.cancel_token().clone();
    assert_eq!(h2.wait().await, Err(AgentError::Cancelled));
    assert!(token_copy.is_cancelled());

    gate.notify_one();
    h1.wait().await.unwrap();

    let sup_budget = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(100),
        abort_drain_timeout: Duration::from_millis(40),
        ..SupervisorConfig::default()
    });
    let (entered_tx2, mut entered_rx2) = mpsc::channel(4);
    let slow_cancel = Arc::new(
        CountingAdapter::new("budget-test")
            .with_entered_tx(entered_tx2)
            .with_delay(Duration::from_secs(5))
            .with_ignore_cancel()
            .with_cancel_delay(Duration::from_millis(75)),
    );
    let req = AgentRequest::new("budget");
    let exec_id = req.execution_id.clone();
    let h3 = sup_budget.spawn(slow_cancel, req, None, None).unwrap();
    assert_eq!(entered_rx2.recv().await, Some(exec_id.clone()));

    let start = tokio::time::Instant::now();
    sup_budget.cancel(&exec_id, "stop").await.unwrap();
    assert_eq!(h3.wait().await, Err(AgentError::Cancelled));
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(145),
        "L1 + L2 took {elapsed:?}, exceeding single grace_period budget (~100ms)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fast_cancel_exit_still_emits_l1_and_calls_adapter_cancel() {
    struct FastCancelAdapter {
        entered_tx: mpsc::Sender<ExecutionId>,
        cancel_calls: Arc<Mutex<Vec<ExecutionId>>>,
        cancel_error: Option<AgentError>,
    }

    #[async_trait::async_trait]
    impl AgentAdapter for FastCancelAdapter {
        fn capabilities(&self) -> AgentCapabilities {
            AgentCapabilities {
                agent_id: AgentId::new("fast-cancel"),
                name: "fast-cancel".into(),
                supports_streaming: false,
                supports_cancellation: true,
                confirms_remote_cancel: true,
                supports_tools: false,
                tags: Vec::new(),
                max_concurrency: None,
            }
        }

        async fn execute(
            &self,
            _request: AgentRequest,
            ctx: ExecutionContext,
        ) -> Result<AgentResponse, AgentError> {
            let _ = self.entered_tx.send(ctx.execution_id).await;
            ctx.cancel_token.cancelled().await;
            Err(AgentError::Cancelled)
        }

        async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
            self.cancel_calls.lock().unwrap().push(execution_id.clone());
            if let Some(err) = &self.cancel_error {
                return Err(err.clone());
            }
            Ok(())
        }
    }

    // Case 1: supervisor.cancel (invoked from a spawned task, matching server/worker execution)
    // with an adapter that immediately exits on ctx.cancel_token
    for iter in 0..20 {
        let supervisor = Arc::new(AgentSupervisor::new(SupervisorConfig::default()));
        let (entered_tx, mut entered_rx) = mpsc::channel(4);
        let cancel_calls = Arc::new(Mutex::new(Vec::new()));
        let adapter = Arc::new(FastCancelAdapter {
            entered_tx,
            cancel_calls: Arc::clone(&cancel_calls),
            cancel_error: None,
        });

        let req = AgentRequest::new(format!("fast-cancel-{iter}"));
        let exec_id = req.execution_id.clone();
        let (ev_tx, mut ev_rx) = mpsc::channel(16);
        let handle = supervisor.spawn(adapter, req, Some(ev_tx), None).unwrap();
        assert_eq!(entered_rx.recv().await, Some(exec_id.clone()));

        let sup_c = Arc::clone(&supervisor);
        let id_c = exec_id.clone();
        tokio::spawn(async move {
            sup_c.cancel(&id_c, "user stop").await.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(handle.wait().await, Err(AgentError::Cancelled));

        assert_eq!(
            *cancel_calls.lock().unwrap(),
            vec![exec_id.clone()],
            "adapter.cancel must be called on iteration {iter}"
        );
        let events = collect_events(&mut ev_rx);
        assert!(
            events.iter().any(|e| matches!(
                e,
                AgentEvent::Cancelling {
                    execution_id,
                    level: CancelLevel::Cooperative,
                    reason,
                } if execution_id == &exec_id && reason == "user stop"
            )),
            "Cancelling(Cooperative) must be emitted on iteration {iter}; events={events:?}"
        );
        assert_eq!(
            events.last(),
            Some(&AgentEvent::Completed {
                execution_id: exec_id,
                finish_reason: FinishReason::Cancelled,
            })
        );
    }

    // Case 2: CancelOnDrop with an adapter that immediately exits on ctx.cancel_token
    for iter in 0..20 {
        let supervisor = AgentSupervisor::new(SupervisorConfig::default());
        let (entered_tx, mut entered_rx) = mpsc::channel(4);
        let cancel_calls = Arc::new(Mutex::new(Vec::new()));
        let adapter = Arc::new(FastCancelAdapter {
            entered_tx,
            cancel_calls: Arc::clone(&cancel_calls),
            cancel_error: None,
        });

        let req = AgentRequest::new(format!("fast-drop-{iter}"));
        let exec_id = req.execution_id.clone();
        let (ev_tx, mut ev_rx) = mpsc::channel(16);
        {
            let mut fut = Box::pin(supervisor.execute(adapter, req, Some(ev_tx), None));
            tokio::select! {
                _ = &mut fut => panic!("should not finish before entered"),
                id = entered_rx.recv() => assert_eq!(id, Some(exec_id.clone())),
            }
        }

        for _ in 0..50 {
            if supervisor.active_count() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(supervisor.active_count(), 0);
        assert_eq!(
            *cancel_calls.lock().unwrap(),
            vec![exec_id.clone()],
            "adapter.cancel must be called on CancelOnDrop iteration {iter}"
        );
        let events = collect_events(&mut ev_rx);
        assert!(
            events.iter().any(|e| matches!(
                e,
                AgentEvent::Cancelling {
                    execution_id,
                    level: CancelLevel::Cooperative,
                    reason,
                } if execution_id == &exec_id && reason == "execution future dropped"
            )),
            "Cancelling(Cooperative) must be emitted on CancelOnDrop iteration {iter}; events={events:?}"
        );
    }

    // Case 3: adapter.cancel error during fast cancel exit still triggers CancelFailed reconcile
    let reconciler = Arc::new(RecordingReconciler::confirmed());
    let supervisor = AgentSupervisor::new(SupervisorConfig::default())
        .with_reconciler(Arc::clone(&reconciler) as Arc<dyn Reconciler>);
    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let cancel_calls = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(FastCancelAdapter {
        entered_tx,
        cancel_calls: Arc::clone(&cancel_calls),
        cancel_error: Some(AgentError::Transport("503".into())),
    });
    let req = AgentRequest::new("fast-cancel-err");
    let exec_id = req.execution_id.clone();
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let handle = supervisor.spawn(adapter, req, Some(ev_tx), None).unwrap();
    assert_eq!(entered_rx.recv().await, Some(exec_id.clone()));
    supervisor.cancel(&exec_id, "stop").await.unwrap();
    assert_eq!(handle.wait().await, Err(AgentError::Cancelled));
    assert_eq!(*cancel_calls.lock().unwrap(), vec![exec_id.clone()]);
    assert_eq!(reconciler.calls().len(), 1);
    assert!(matches!(
        reconciler.calls()[0].reason,
        ReconcileReason::CancelFailed(_)
    ));
    let events = collect_events(&mut ev_rx);
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::Cancelling {
            level: CancelLevel::Cooperative,
            ..
        }
    )));

    // Case 4: cancelling via handle.cancel_token().cancel() directly
    for iter in 0..20 {
        let supervisor = AgentSupervisor::new(SupervisorConfig::default());
        let (entered_tx, mut entered_rx) = mpsc::channel(4);
        let cancel_calls = Arc::new(Mutex::new(Vec::new()));
        let adapter = Arc::new(FastCancelAdapter {
            entered_tx,
            cancel_calls: Arc::clone(&cancel_calls),
            cancel_error: None,
        });
        let req = AgentRequest::new(format!("fast-token-{iter}"));
        let exec_id = req.execution_id.clone();
        let (ev_tx, mut ev_rx) = mpsc::channel(16);
        let handle = supervisor.spawn(adapter, req, Some(ev_tx), None).unwrap();
        assert_eq!(entered_rx.recv().await, Some(exec_id.clone()));

        let token = handle.cancel_token().clone();
        tokio::spawn(async move {
            token.cancel();
        })
        .await
        .unwrap();
        assert_eq!(handle.wait().await, Err(AgentError::Cancelled));
        assert_eq!(
            *cancel_calls.lock().unwrap(),
            vec![exec_id.clone()],
            "adapter.cancel must be called on token cancel iteration {iter}"
        );
        let events = collect_events(&mut ev_rx);
        assert!(
            events.iter().any(|e| matches!(
                e,
                AgentEvent::Cancelling {
                    execution_id,
                    level: CancelLevel::Cooperative,
                    ..
                } if execution_id == &exec_id
            )),
            "Cancelling(Cooperative) must be emitted on token cancel iteration {iter}; events={events:?}"
        );
    }

    // Case 5: spontaneous AgentError::Cancelled (no cancel signal active) does NOT emit L1 or call adapter.cancel
    struct SpontaneousCancelAdapter {
        cancel_calls: Arc<Mutex<Vec<ExecutionId>>>,
    }
    #[async_trait::async_trait]
    impl AgentAdapter for SpontaneousCancelAdapter {
        fn capabilities(&self) -> AgentCapabilities {
            AgentCapabilities {
                agent_id: AgentId::new("spontaneous-cancel"),
                name: "spontaneous-cancel".into(),
                supports_streaming: false,
                supports_cancellation: true,
                confirms_remote_cancel: true,
                supports_tools: false,
                tags: Vec::new(),
                max_concurrency: None,
            }
        }
        async fn execute(
            &self,
            _request: AgentRequest,
            _ctx: ExecutionContext,
        ) -> Result<AgentResponse, AgentError> {
            Err(AgentError::Cancelled)
        }
        async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
            self.cancel_calls.lock().unwrap().push(execution_id.clone());
            Ok(())
        }
    }
    let cancel_calls = Arc::new(Mutex::new(Vec::new()));
    let spontaneous_adapter = Arc::new(SpontaneousCancelAdapter {
        cancel_calls: Arc::clone(&cancel_calls),
    });
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let sup = AgentSupervisor::new(SupervisorConfig::default());
    let err = sup
        .execute(
            spontaneous_adapter,
            AgentRequest::new("spont"),
            Some(ev_tx),
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(err, AgentError::Cancelled);
    assert!(cancel_calls.lock().unwrap().is_empty());
    let events = collect_events(&mut ev_rx);
    assert!(!events
        .iter()
        .any(|e| matches!(e, AgentEvent::Cancelling { .. })));

    // Case 6: Ok(resp) on cancel signal still preserves completed response cleanly
    let ok_on_cancel = Arc::new(
        CountingAdapter::new("ok-on-cancel")
            .with_delay(Duration::from_secs(5))
            .with_finish_ok_on_cancel(Duration::ZERO),
    );
    let (ev_tx, mut ev_rx) = mpsc::channel(16);
    let req = AgentRequest::new("ok-c");
    let exec_id = req.execution_id.clone();
    let handle = sup
        .spawn(
            Arc::clone(&ok_on_cancel) as Arc<dyn AgentAdapter>,
            req,
            Some(ev_tx),
            None,
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    sup.cancel(&exec_id, "stop").await.unwrap();
    let resp = handle.wait().await.unwrap();
    assert_eq!(resp.output, "completed-during-grace");
    let events = collect_events(&mut ev_rx);
    assert_eq!(
        events.last(),
        Some(&AgentEvent::Completed {
            execution_id: exec_id,
            finish_reason: FinishReason::Completed,
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn active_count_zero_and_execution_id_reusable_immediately_after_wait() {
    let supervisor = AgentSupervisor::new(SupervisorConfig::default());
    let reused_id = ExecutionId::from("reusable-exec-id");

    // Repeated normal completion + immediate reuse of the exact same execution_id
    let ok_adapter = Arc::new(MockAgentAdapter::new("reuse-ok").with_output("ok"));
    for _ in 0..100 {
        let req = AgentRequest {
            execution_id: reused_id.clone(),
            ..AgentRequest::new("reuse")
        };
        let handle = supervisor
            .spawn(
                Arc::clone(&ok_adapter) as Arc<dyn AgentAdapter>,
                req,
                None,
                None,
            )
            .unwrap();
        assert_eq!(handle.wait().await.unwrap().output, "ok");
        assert_eq!(
            supervisor.active_count(),
            0,
            "active_count must be 0 immediately after wait()"
        );
    }

    // Immediate cleanup + reuse after error
    let err_adapter =
        Arc::new(MockAgentAdapter::new("reuse-err").with_error(AgentError::Process("boom".into())));
    for _ in 0..30 {
        let req = AgentRequest {
            execution_id: reused_id.clone(),
            ..AgentRequest::new("reuse-err")
        };
        let handle = supervisor
            .spawn(
                Arc::clone(&err_adapter) as Arc<dyn AgentAdapter>,
                req,
                None,
                None,
            )
            .unwrap();
        assert!(handle.wait().await.is_err());
        assert_eq!(supervisor.active_count(), 0);
    }

    // Immediate cleanup + reuse after cancellation
    let cancel_adapter =
        Arc::new(MockAgentAdapter::new("reuse-cancel").with_delay(Duration::from_secs(5)));
    for _ in 0..30 {
        let req = AgentRequest {
            execution_id: reused_id.clone(),
            ..AgentRequest::new("reuse-cancel")
        };
        let handle = supervisor
            .spawn(
                Arc::clone(&cancel_adapter) as Arc<dyn AgentAdapter>,
                req,
                None,
                None,
            )
            .unwrap();
        supervisor.cancel(&reused_id, "stop").await.unwrap();
        assert_eq!(handle.wait().await, Err(AgentError::Cancelled));
        assert_eq!(supervisor.active_count(), 0);
    }

    // Immediate cleanup + reuse after timeout
    let timeout_adapter = Arc::new(
        CountingAdapter::new("reuse-timeout")
            .with_delay(Duration::from_secs(5))
            .with_ignore_cancel(),
    );
    let fast_sup = AgentSupervisor::new(SupervisorConfig {
        grace_period: Duration::from_millis(5),
        abort_drain_timeout: Duration::from_millis(5),
        ..SupervisorConfig::default()
    });
    for _ in 0..10 {
        let req = AgentRequest {
            execution_id: reused_id.clone(),
            ..AgentRequest::new("reuse-timeout")
        };
        let handle = fast_sup
            .spawn(
                Arc::clone(&timeout_adapter) as Arc<dyn AgentAdapter>,
                req,
                None,
                Some(Duration::from_millis(5)),
            )
            .unwrap();
        assert!(matches!(handle.wait().await, Err(AgentError::TimedOut(_))));
        assert_eq!(fast_sup.active_count(), 0);
    }

    // Immediate cleanup + reuse after queued cancellation
    let gate = Arc::new(Notify::new());
    let (entered_tx, mut entered_rx) = mpsc::channel(4);
    let blocker = Arc::new(
        CountingAdapter::new("reuse-blocker")
            .with_entered_tx(entered_tx)
            .with_gate(Arc::clone(&gate)),
    );
    let max1_sup = AgentSupervisor::new(SupervisorConfig {
        max_concurrency: 1,
        ..SupervisorConfig::default()
    });
    let blocker_req = AgentRequest::new("blocker");
    let blocker_h = max1_sup.spawn(blocker, blocker_req, None, None).unwrap();
    assert!(entered_rx.recv().await.is_some());
    for _ in 0..10 {
        let req = AgentRequest {
            execution_id: reused_id.clone(),
            ..AgentRequest::new("reuse-queued")
        };
        let h = max1_sup
            .spawn(
                Arc::clone(&ok_adapter) as Arc<dyn AgentAdapter>,
                req,
                None,
                None,
            )
            .unwrap();
        max1_sup.cancel(&reused_id, "queued stop").await.unwrap();
        assert_eq!(h.wait().await, Err(AgentError::Cancelled));
        assert_eq!(max1_sup.active_count(), 1);
    }
    gate.notify_one();
    blocker_h.wait().await.unwrap();
    assert_eq!(max1_sup.active_count(), 0);

    // Final immediate spawn with the same execution_id succeeds
    let req = AgentRequest {
        execution_id: reused_id,
        ..AgentRequest::new("final")
    };
    let handle = supervisor.spawn(ok_adapter, req, None, None).unwrap();
    assert_eq!(handle.wait().await.unwrap().output, "ok");
    assert_eq!(supervisor.active_count(), 0);
}

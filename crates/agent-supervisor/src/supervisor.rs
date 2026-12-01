use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentEvent, AgentId, AgentRequest, AgentResponse,
    CancelLevel, ExecutionContext, ExecutionId, FinishReason, ReconcileContext, ReconcileReason,
    Reconciler,
};
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::AbortHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, warn};

use crate::config::{ExecutionOptions, SupervisorConfig};

type ResultSender = Arc<Mutex<Option<oneshot::Sender<Result<AgentResponse, AgentError>>>>>;
type AgentSemaphores = Arc<RwLock<HashMap<AgentId, (usize, Arc<Semaphore>)>>>;

#[derive(Clone, Debug)]
pub(crate) struct CancelSignal {
    reason: String,
    is_shutdown: bool,
}

struct ActiveExecution {
    agent_id: AgentId,
    request: AgentRequest,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    child_token: CancellationToken,
    cancel_tx: watch::Sender<Option<CancelSignal>>,
    driver_abort_handle: Option<AbortHandle>,
    driver_done_rx: watch::Receiver<bool>,
    abort_handle: Option<AbortHandle>,
    inner_done_rx: Option<watch::Receiver<bool>>,
    is_shutdown: Arc<AtomicBool>,
    finalize_claimed: Arc<AtomicBool>,
    l1_emitted: Arc<AtomicBool>,
    l3_emitted: Arc<AtomicBool>,
    result_tx: ResultSender,
}

struct ActiveGuard {
    active: Arc<RwLock<HashMap<ExecutionId, ActiveExecution>>>,
    execution_id: ExecutionId,
    armed: bool,
}

impl ActiveGuard {
    fn new(
        active: Arc<RwLock<HashMap<ExecutionId, ActiveExecution>>>,
        execution_id: ExecutionId,
    ) -> Self {
        Self {
            active,
            execution_id,
            armed: true,
        }
    }

    fn release(&mut self) {
        if self.armed {
            self.armed = false;
            write_lock(&self.active).remove(&self.execution_id);
        }
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.release();
    }
}

struct NotifyOnDrop(watch::Sender<bool>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(true);
    }
}

struct CancelOnDrop {
    child_token: CancellationToken,
    cancel_tx: watch::Sender<Option<CancelSignal>>,
    armed: bool,
}

impl CancelOnDrop {
    fn new(child_token: CancellationToken, cancel_tx: watch::Sender<Option<CancelSignal>>) -> Self {
        Self {
            child_token,
            cancel_tx,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.cancel_tx.send_if_modified(|current| {
                if current.is_none() {
                    *current = Some(CancelSignal {
                        reason: "execution future dropped".into(),
                        is_shutdown: false,
                    });
                    true
                } else {
                    false
                }
            });
            self.child_token.cancel();
        }
    }
}

pub struct ExecutionHandle {
    execution_id: ExecutionId,
    cancel_token: CancellationToken,
    cancel_tx: watch::Sender<Option<CancelSignal>>,
    result_rx: oneshot::Receiver<Result<AgentResponse, AgentError>>,
}

impl ExecutionHandle {
    pub fn execution_id(&self) -> &ExecutionId {
        &self.execution_id
    }

    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel_token
    }

    pub async fn wait(self) -> Result<AgentResponse, AgentError> {
        self.result_rx.await.unwrap_or_else(|_| {
            Err(AgentError::Internal(
                "supervisor driver task dropped".into(),
            ))
        })
    }
}

impl fmt::Debug for ExecutionHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExecutionHandle")
            .field("execution_id", &self.execution_id)
            .field("cancelled", &self.cancel_token.is_cancelled())
            .finish_non_exhaustive()
    }
}

pub struct AgentSupervisor {
    config: SupervisorConfig,
    semaphore: Arc<Semaphore>,
    per_agent_semaphores: AgentSemaphores,
    tracker: TaskTracker,
    root_token: CancellationToken,
    closing: Arc<AtomicBool>,
    active: Arc<RwLock<HashMap<ExecutionId, ActiveExecution>>>,
    reconciler: Option<Arc<dyn Reconciler>>,
}

impl fmt::Debug for AgentSupervisor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentSupervisor")
            .field("config", &self.config)
            .field("active_count", &self.active_count())
            .field("closing", &self.closing.load(Ordering::Acquire))
            .field("has_reconciler", &self.reconciler.is_some())
            .finish_non_exhaustive()
    }
}

enum InterruptTrigger {
    Timeout(Duration),
    Cancel { reason: String, is_shutdown: bool },
}

struct ShutdownSnapshot {
    agent_id: AgentId,
    request: AgentRequest,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    driver_abort_handle: Option<AbortHandle>,
    driver_done_rx: watch::Receiver<bool>,
    abort_handle: Option<AbortHandle>,
    inner_done_rx: Option<watch::Receiver<bool>>,
    claimed_by_shutdown: bool,
    l1_emitted: Arc<AtomicBool>,
    l3_emitted: Arc<AtomicBool>,
    result_tx: ResultSender,
}

impl AgentSupervisor {
    pub fn try_new(config: SupervisorConfig) -> Result<Self, AgentError> {
        if config.max_concurrency == 0 {
            return Err(AgentError::InvalidRequest(
                "max_concurrency must be >= 1".into(),
            ));
        }
        Ok(Self {
            semaphore: Arc::new(Semaphore::new(config.max_concurrency)),
            config,
            per_agent_semaphores: Arc::new(RwLock::new(HashMap::new())),
            tracker: TaskTracker::new(),
            root_token: CancellationToken::new(),
            closing: Arc::new(AtomicBool::new(false)),
            active: Arc::new(RwLock::new(HashMap::new())),
            reconciler: None,
        })
    }

    pub fn new(config: SupervisorConfig) -> Self {
        Self::try_new(config).expect("invalid supervisor config")
    }

    pub fn with_reconciler(mut self, reconciler: Arc<dyn Reconciler>) -> Self {
        self.reconciler = Some(reconciler);
        self
    }

    pub fn active_count(&self) -> usize {
        read_lock(&self.active).len()
    }

    pub async fn execute(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        request: AgentRequest,
        event_tx: Option<mpsc::Sender<AgentEvent>>,
        timeout_override: Option<Duration>,
    ) -> Result<AgentResponse, AgentError> {
        self.execute_with_options(
            adapter,
            request,
            event_tx,
            ExecutionOptions {
                timeout_override,
                parent_cancel_token: None,
            },
        )
        .await
    }

    pub async fn execute_with_options(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        request: AgentRequest,
        event_tx: Option<mpsc::Sender<AgentEvent>>,
        options: ExecutionOptions,
    ) -> Result<AgentResponse, AgentError> {
        let handle = self.spawn_with_options(adapter, request, event_tx, options)?;
        let mut cancel_guard =
            CancelOnDrop::new(handle.cancel_token().clone(), handle.cancel_tx.clone());
        let result = handle.wait().await;
        cancel_guard.disarm();
        result
    }

    pub fn spawn(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        request: AgentRequest,
        event_tx: Option<mpsc::Sender<AgentEvent>>,
        timeout_override: Option<Duration>,
    ) -> Result<ExecutionHandle, AgentError> {
        self.spawn_with_options(
            adapter,
            request,
            event_tx,
            ExecutionOptions {
                timeout_override,
                parent_cancel_token: None,
            },
        )
    }

    pub fn spawn_with_options(
        &self,
        adapter: Arc<dyn AgentAdapter>,
        request: AgentRequest,
        event_tx: Option<mpsc::Sender<AgentEvent>>,
        options: ExecutionOptions,
    ) -> Result<ExecutionHandle, AgentError> {
        let capabilities = adapter.capabilities();
        let per_agent_semaphore = match capabilities.max_concurrency {
            Some(0) => {
                return Err(AgentError::InvalidRequest(
                    "agent max_concurrency must be >= 1".into(),
                ));
            }
            Some(limit) => Some(self.get_or_create_agent_semaphore(&capabilities.agent_id, limit)),
            None => None,
        };

        let child_token = self.root_token.child_token();
        let (cancel_tx, cancel_rx) = watch::channel(None);
        let (result_tx, result_rx) = oneshot::channel();
        let result_tx = Arc::new(Mutex::new(Some(result_tx)));
        let is_shutdown = Arc::new(AtomicBool::new(false));
        let finalize_claimed = Arc::new(AtomicBool::new(false));
        let l1_emitted = Arc::new(AtomicBool::new(false));
        let l3_emitted = Arc::new(AtomicBool::new(false));

        let execution_id = request.execution_id.clone();

        {
            // Serialize closing check + tracker.spawn with shutdown() under active write lock.
            let mut active = write_lock(&self.active);
            if self.closing.load(Ordering::Acquire) || self.root_token.is_cancelled() {
                return Err(AgentError::Cancelled);
            }
            if active.contains_key(&execution_id) {
                return Err(AgentError::InvalidRequest(
                    "duplicate active execution_id".into(),
                ));
            }

            let (driver_done_tx, driver_done_rx) = watch::channel(false);
            active.insert(
                execution_id.clone(),
                ActiveExecution {
                    agent_id: capabilities.agent_id.clone(),
                    request: request.clone(),
                    event_tx: event_tx.clone(),
                    child_token: child_token.clone(),
                    cancel_tx: cancel_tx.clone(),
                    driver_abort_handle: None,
                    driver_done_rx,
                    abort_handle: None,
                    inner_done_rx: None,
                    is_shutdown: Arc::clone(&is_shutdown),
                    finalize_claimed: Arc::clone(&finalize_claimed),
                    l1_emitted: Arc::clone(&l1_emitted),
                    l3_emitted: Arc::clone(&l3_emitted),
                    result_tx: Arc::clone(&result_tx),
                },
            );

            let active_guard = ActiveGuard::new(Arc::clone(&self.active), execution_id.clone());

            let ctx = DriverParams {
                config: self.config.clone(),
                global_semaphore: Arc::clone(&self.semaphore),
                per_agent_semaphore,
                root_token: self.root_token.clone(),
                active: Arc::clone(&self.active),
                reconciler: self.reconciler.clone(),
                adapter,
                capabilities,
                request,
                event_tx,
                options,
                child_token: child_token.clone(),
                cancel_rx,
                is_shutdown,
                finalize_claimed,
                l1_emitted,
                l3_emitted,
                result_tx,
                per_agent_permit: None,
                global_permit: None,
                active_guard,
            };

            let driver_handle = self.tracker.spawn(async move {
                let _driver_done = NotifyOnDrop(driver_done_tx);
                run_execution_driver(ctx).await;
            });

            if let Some(entry) = active.get_mut(&execution_id) {
                entry.driver_abort_handle = Some(driver_handle.abort_handle());
            }
        }

        Ok(ExecutionHandle {
            execution_id,
            cancel_token: child_token,
            cancel_tx,
            result_rx,
        })
    }

    pub async fn cancel(
        &self,
        execution_id: &ExecutionId,
        reason: impl Into<String>,
    ) -> Result<(), AgentError> {
        let reason = reason.into();
        let (cancel_tx, child_token) = {
            let active = read_lock(&self.active);
            let Some(entry) = active.get(execution_id) else {
                return Err(AgentError::NotFound(format!(
                    "execution {execution_id} not found"
                )));
            };
            (entry.cancel_tx.clone(), entry.child_token.clone())
        };

        cancel_tx.send_if_modified(|current| {
            if current.is_none() {
                *current = Some(CancelSignal {
                    reason,
                    is_shutdown: false,
                });
                true
            } else {
                false
            }
        });
        child_token.cancel();
        Ok(())
    }

    pub async fn shutdown(&self, drain_timeout: Duration) -> Result<(), AgentError> {
        self.closing.store(true, Ordering::SeqCst);

        {
            let active = write_lock(&self.active);
            for entry in active.values() {
                entry.is_shutdown.store(true, Ordering::Release);
                entry.cancel_tx.send_if_modified(|current| {
                    if current.is_none() {
                        *current = Some(CancelSignal {
                            reason: "supervisor shutdown".into(),
                            is_shutdown: true,
                        });
                        true
                    } else {
                        false
                    }
                });
            }
            self.root_token.cancel();
            self.tracker.close();
        }

        if tokio::time::timeout(drain_timeout, self.tracker.wait())
            .await
            .is_ok()
        {
            return Ok(());
        }

        let mut snapshots: Vec<ShutdownSnapshot> = {
            let active = write_lock(&self.active);
            active
                .values()
                .filter_map(|entry| {
                    let claimed_by_shutdown = entry
                        .finalize_claimed
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok();
                    if !claimed_by_shutdown && entry.abort_handle.is_none() {
                        return None;
                    }
                    Some(ShutdownSnapshot {
                        agent_id: entry.agent_id.clone(),
                        request: entry.request.clone(),
                        event_tx: entry.event_tx.clone(),
                        driver_abort_handle: entry.driver_abort_handle.clone(),
                        driver_done_rx: entry.driver_done_rx.clone(),
                        abort_handle: entry.abort_handle.clone(),
                        inner_done_rx: entry.inner_done_rx.clone(),
                        claimed_by_shutdown,
                        l1_emitted: Arc::clone(&entry.l1_emitted),
                        l3_emitted: Arc::clone(&entry.l3_emitted),
                        result_tx: Arc::clone(&entry.result_tx),
                    })
                })
                .collect()
        };

        for item in &snapshots {
            if let Some(abort_handle) = &item.abort_handle {
                abort_handle.abort();
            }
            if item.claimed_by_shutdown {
                if let Some(driver_abort) = &item.driver_abort_handle {
                    driver_abort.abort();
                }
            }
        }

        let drain_deadline = tokio::time::Instant::now() + self.config.abort_drain_timeout;
        for item in &mut snapshots {
            if let Some(rx) = &mut item.inner_done_rx {
                let remaining =
                    drain_deadline.saturating_duration_since(tokio::time::Instant::now());
                let _ = tokio::time::timeout(remaining, wait_done(rx)).await;
            }
            if item.claimed_by_shutdown {
                let remaining =
                    drain_deadline.saturating_duration_since(tokio::time::Instant::now());
                let _ = tokio::time::timeout(remaining, wait_done(&mut item.driver_done_rx)).await;
            }
        }

        for item in snapshots {
            if !item.claimed_by_shutdown {
                continue;
            }

            let execution_id = item.request.execution_id.clone();

            if item.abort_handle.is_none() && !item.l1_emitted.swap(true, Ordering::AcqRel) {
                emit_event(
                    &item.event_tx,
                    AgentEvent::Cancelling {
                        execution_id: execution_id.clone(),
                        level: CancelLevel::Cooperative,
                        reason: "supervisor shutdown drain timeout".into(),
                    },
                )
                .await;
            }

            if item.abort_handle.is_some() && !item.l3_emitted.swap(true, Ordering::AcqRel) {
                emit_event(
                    &item.event_tx,
                    AgentEvent::Cancelling {
                        execution_id: execution_id.clone(),
                        level: CancelLevel::ForceTerminate,
                        reason: "supervisor shutdown drain timeout".into(),
                    },
                )
                .await;
            }

            let reconcile_res = if item.abort_handle.is_some() {
                run_reconcile(
                    &self.reconciler,
                    self.config.reconcile_timeout,
                    &item.event_tx,
                    ReconcileContext {
                        execution_id: execution_id.clone(),
                        agent_id: item.agent_id,
                        idempotency_key: item.request.idempotency_key,
                        metadata: item.request.metadata,
                        reason: ReconcileReason::Shutdown,
                    },
                    "supervisor shutdown drain timeout",
                )
                .await
            } else {
                None
            };

            let terminal_event = match reconcile_res {
                Some(Err(err)) => AgentEvent::Failed {
                    execution_id: execution_id.clone(),
                    error: err,
                },
                _ => AgentEvent::Completed {
                    execution_id: execution_id.clone(),
                    finish_reason: FinishReason::Cancelled,
                },
            };

            emit_event(&item.event_tx, terminal_event).await;
            write_lock(&self.active).remove(&execution_id);
            send_result(&item.result_tx, Err(AgentError::Cancelled));
        }

        Err(AgentError::TimedOut(drain_timeout))
    }

    fn get_or_create_agent_semaphore(&self, agent_id: &AgentId, limit: usize) -> Arc<Semaphore> {
        {
            let map = read_lock(&self.per_agent_semaphores);
            if let Some((cached_limit, sem)) = map.get(agent_id) {
                if *cached_limit == limit {
                    return Arc::clone(sem);
                }
            }
        }
        let mut map = write_lock(&self.per_agent_semaphores);
        if let Some((cached_limit, sem)) = map.get(agent_id) {
            if *cached_limit == limit {
                return Arc::clone(sem);
            }
        }
        let sem = Arc::new(Semaphore::new(limit));
        map.insert(agent_id.clone(), (limit, Arc::clone(&sem)));
        sem
    }
}

struct DriverParams {
    config: SupervisorConfig,
    global_semaphore: Arc<Semaphore>,
    per_agent_semaphore: Option<Arc<Semaphore>>,
    root_token: CancellationToken,
    active: Arc<RwLock<HashMap<ExecutionId, ActiveExecution>>>,
    reconciler: Option<Arc<dyn Reconciler>>,
    adapter: Arc<dyn AgentAdapter>,
    capabilities: AgentCapabilities,
    request: AgentRequest,
    event_tx: Option<mpsc::Sender<AgentEvent>>,
    options: ExecutionOptions,
    child_token: CancellationToken,
    cancel_rx: watch::Receiver<Option<CancelSignal>>,
    is_shutdown: Arc<AtomicBool>,
    finalize_claimed: Arc<AtomicBool>,
    l1_emitted: Arc<AtomicBool>,
    l3_emitted: Arc<AtomicBool>,
    result_tx: ResultSender,
    per_agent_permit: Option<OwnedSemaphorePermit>,
    global_permit: Option<OwnedSemaphorePermit>,
    active_guard: ActiveGuard,
}

async fn run_execution_driver(mut p: DriverParams) {
    let execution_id = p.request.execution_id.clone();

    // Acquire per-agent permit before global permit so a saturated agent never holds global capacity.
    p.per_agent_permit = match &p.per_agent_semaphore {
        Some(sem) => {
            match acquire_permit_or_cancel(
                sem,
                &p.child_token,
                &mut p.cancel_rx,
                &p.options.parent_cancel_token,
                &p.root_token,
                &p.is_shutdown,
            )
            .await
            {
                Ok(permit) => Some(permit),
                Err(reason) => {
                    handle_queued_cancel(&mut p, &execution_id, reason).await;
                    return;
                }
            }
        }
        None => None,
    };

    p.global_permit = match acquire_permit_or_cancel(
        &p.global_semaphore,
        &p.child_token,
        &mut p.cancel_rx,
        &p.options.parent_cancel_token,
        &p.root_token,
        &p.is_shutdown,
    )
    .await
    {
        Ok(permit) => Some(permit),
        Err(reason) => {
            handle_queued_cancel(&mut p, &execution_id, reason).await;
            return;
        }
    };

    let timeout = p
        .options
        .timeout_override
        .unwrap_or(p.config.default_timeout);

    if p.finalize_claimed.load(Ordering::Acquire) {
        return;
    }

    emit_event_if_unclaimed(
        &p.event_tx,
        &p.finalize_claimed,
        AgentEvent::Started {
            execution_id: execution_id.clone(),
            agent_id: p.capabilities.agent_id.clone(),
        },
    )
    .await;

    let mut ctx = ExecutionContext::new(execution_id.clone())
        .with_cancel_token(p.child_token.clone())
        .with_timeout(timeout);
    if let Some(tx) = &p.event_tx {
        ctx = ctx.with_event_tx(tx.clone());
    }

    let adapter_exec = Arc::clone(&p.adapter);
    let request_exec = p.request.clone();
    let (inner_done_tx, inner_done_rx) = watch::channel(false);

    let mut inner_handle = {
        let mut active = write_lock(&p.active);
        if p.finalize_claimed.load(Ordering::Acquire) {
            return;
        }
        let handle = tokio::spawn(async move {
            let _inner_done = NotifyOnDrop(inner_done_tx);
            adapter_exec.execute(request_exec, ctx).await
        });
        if let Some(entry) = active.get_mut(&execution_id) {
            entry.abort_handle = Some(handle.abort_handle());
            entry.inner_done_rx = Some(inner_done_rx);
        }
        handle
    };

    let timeout_sleep = tokio::time::sleep(timeout);
    tokio::pin!(timeout_sleep);

    let trigger = tokio::select! {
        biased;
        join_res = &mut inner_handle => {
            let cancel_err = if matches!(join_res, Ok(Err(AgentError::Cancelled)))
                && !p.finalize_claimed.load(Ordering::Acquire)
                && is_cancel_active(&p)
            {
                let (reason, _) = resolve_cancel_info(
                    &p.cancel_rx,
                    &p.root_token,
                    &p.is_shutdown,
                    &p.options.parent_cancel_token,
                );
                let (cancel_err, _) =
                    run_l1_cooperative_cancel(&p, &execution_id, &reason).await;
                cancel_err
            } else {
                None
            };
            finalize_inner_result(&mut p, &execution_id, join_res, None, cancel_err).await;
            return;
        }
        _ = &mut timeout_sleep => InterruptTrigger::Timeout(timeout),
        _ = p.child_token.cancelled() => {
            let (reason, is_shutdown) = resolve_cancel_info(
                &p.cancel_rx,
                &p.root_token,
                &p.is_shutdown,
                &p.options.parent_cancel_token,
            );
            InterruptTrigger::Cancel { reason, is_shutdown }
        }
        _ = wait_cancel_signal(&mut p.cancel_rx) => {
            let (reason, is_shutdown) = resolve_cancel_info(
                &p.cancel_rx,
                &p.root_token,
                &p.is_shutdown,
                &p.options.parent_cancel_token,
            );
            InterruptTrigger::Cancel { reason, is_shutdown }
        }
        _ = wait_parent_cancel(&p.options.parent_cancel_token) => {
            InterruptTrigger::Cancel {
                reason: "parent cancelled".into(),
                is_shutdown: false,
            }
        }
    };

    let (reason, mut is_shutdown, timed_out) = match trigger {
        InterruptTrigger::Timeout(d) => {
            (format!("execution timed out after {d:?}"), false, Some(d))
        }
        InterruptTrigger::Cancel {
            reason,
            is_shutdown,
        } => (reason, is_shutdown, None),
    };

    debug!(
        execution_id = %execution_id,
        agent_id = %p.capabilities.agent_id,
        reason = %reason,
        "starting 4-level cancellation escalation"
    );

    let (cancel_err, remaining_grace) = run_l1_cooperative_cancel(&p, &execution_id, &reason).await;

    if p.capabilities.supports_cancellation && !remaining_grace.is_zero() {
        emit_event_if_unclaimed(
            &p.event_tx,
            &p.finalize_claimed,
            AgentEvent::Cancelling {
                execution_id: execution_id.clone(),
                level: CancelLevel::GracePeriod,
                reason: reason.clone(),
            },
        )
        .await;

        let grace_sleep = tokio::time::sleep(remaining_grace);
        tokio::pin!(grace_sleep);

        tokio::select! {
            biased;
            join_res = &mut inner_handle => {
                finalize_inner_result(&mut p, &execution_id, join_res, timed_out, cancel_err).await;
                return;
            }
            _ = &mut grace_sleep => {}
        }
    } else {
        let mut finished = false;
        tokio::select! {
            biased;
            join_res = &mut inner_handle => {
                finalize_inner_result(&mut p, &execution_id, join_res, timed_out, cancel_err.clone()).await;
                finished = true;
            }
            _ = std::future::ready(()) => {}
        }
        if finished {
            return;
        }
    }

    if !claim_finalize(&p.finalize_claimed) {
        inner_handle.abort();
        return;
    }

    if !p.l3_emitted.swap(true, Ordering::AcqRel) {
        emit_event(
            &p.event_tx,
            AgentEvent::Cancelling {
                execution_id: execution_id.clone(),
                level: CancelLevel::ForceTerminate,
                reason: reason.clone(),
            },
        )
        .await;
    }
    inner_handle.abort();

    match tokio::time::timeout(p.config.abort_drain_timeout, &mut inner_handle).await {
        Ok(Ok(Ok(resp))) => {
            emit_event(
                &p.event_tx,
                AgentEvent::Completed {
                    execution_id: execution_id.clone(),
                    finish_reason: resp.finish_reason,
                },
            )
            .await;
            finish_execution(&mut p, Ok(resp));
            return;
        }
        Ok(Err(join_err)) if join_err.is_panic() => {
            warn!(execution_id = %execution_id, "adapter task panicked during abort drain");
        }
        Err(_) => {
            warn!(
                execution_id = %execution_id,
                drain_timeout = ?p.config.abort_drain_timeout,
                "aborted adapter task did not exit within abort_drain_timeout"
            );
        }
        Ok(_) => {}
    }

    is_shutdown = is_shutdown || p.is_shutdown.load(Ordering::Acquire);

    let reconcile_reason = if is_shutdown {
        ReconcileReason::Shutdown
    } else if timed_out.is_some() && !p.capabilities.confirms_remote_cancel {
        ReconcileReason::TimedOut
    } else if let Some(err_msg) = cancel_err {
        ReconcileReason::CancelFailed(err_msg)
    } else {
        ReconcileReason::ForceTerminated
    };

    let reconcile_res = run_reconcile(
        &p.reconciler,
        p.config.reconcile_timeout,
        &p.event_tx,
        ReconcileContext {
            execution_id: execution_id.clone(),
            agent_id: p.capabilities.agent_id.clone(),
            idempotency_key: p.request.idempotency_key.clone(),
            metadata: p.request.metadata.clone(),
            reason: reconcile_reason,
        },
        &reason,
    )
    .await;

    let (terminal_event, final_result) = match (reconcile_res, timed_out) {
        (Some(Err(rec_err)), Some(d)) => (
            AgentEvent::Failed {
                execution_id: execution_id.clone(),
                error: rec_err,
            },
            Err(AgentError::TimedOut(d)),
        ),
        (Some(Err(rec_err)), None) => (
            AgentEvent::Failed {
                execution_id: execution_id.clone(),
                error: rec_err,
            },
            Err(AgentError::Cancelled),
        ),
        (_, Some(d)) => (
            AgentEvent::Completed {
                execution_id: execution_id.clone(),
                finish_reason: FinishReason::TimedOut,
            },
            Err(AgentError::TimedOut(d)),
        ),
        (_, None) => (
            AgentEvent::Completed {
                execution_id: execution_id.clone(),
                finish_reason: FinishReason::Cancelled,
            },
            Err(AgentError::Cancelled),
        ),
    };

    emit_event(&p.event_tx, terminal_event).await;
    finish_execution(&mut p, final_result);
}

async fn finalize_inner_result(
    p: &mut DriverParams,
    execution_id: &ExecutionId,
    join_res: Result<Result<AgentResponse, AgentError>, tokio::task::JoinError>,
    timed_out: Option<Duration>,
    cancel_err: Option<String>,
) {
    if !claim_finalize(&p.finalize_claimed) {
        return;
    }

    if let Ok(Ok(resp)) = join_res {
        emit_event(
            &p.event_tx,
            AgentEvent::Completed {
                execution_id: execution_id.clone(),
                finish_reason: resp.finish_reason,
            },
        )
        .await;
        finish_execution(p, Ok(resp));
        return;
    }

    let reconcile_res = maybe_reconcile_on_stop(p, execution_id, timed_out, cancel_err).await;

    let (terminal_event, final_err) = match join_res {
        Ok(Err(AgentError::Cancelled)) => match (reconcile_res, timed_out) {
            (Some(Err(rec_err)), Some(d)) => (
                AgentEvent::Failed {
                    execution_id: execution_id.clone(),
                    error: rec_err,
                },
                AgentError::TimedOut(d),
            ),
            (Some(Err(rec_err)), None) => (
                AgentEvent::Failed {
                    execution_id: execution_id.clone(),
                    error: rec_err,
                },
                AgentError::Cancelled,
            ),
            (_, Some(d)) => (
                AgentEvent::Completed {
                    execution_id: execution_id.clone(),
                    finish_reason: FinishReason::TimedOut,
                },
                AgentError::TimedOut(d),
            ),
            (_, None) => (
                AgentEvent::Completed {
                    execution_id: execution_id.clone(),
                    finish_reason: FinishReason::Cancelled,
                },
                AgentError::Cancelled,
            ),
        },
        Ok(Err(err)) => {
            let final_err = match timed_out {
                Some(d) => AgentError::TimedOut(d),
                None => err.clone(),
            };
            let event_err = match reconcile_res {
                Some(Err(rec_err)) => rec_err,
                _ => err,
            };
            (
                AgentEvent::Failed {
                    execution_id: execution_id.clone(),
                    error: event_err,
                },
                final_err,
            )
        }
        Err(join_err) => {
            let err = if join_err.is_panic() {
                AgentError::Internal("adapter task panicked".into())
            } else {
                AgentError::Cancelled
            };
            let event_err = match reconcile_res {
                Some(Err(rec_err)) => rec_err,
                _ => err.clone(),
            };
            let final_err = match timed_out {
                Some(d) => AgentError::TimedOut(d),
                None => err,
            };
            (
                AgentEvent::Failed {
                    execution_id: execution_id.clone(),
                    error: event_err,
                },
                final_err,
            )
        }
        Ok(Ok(_)) => unreachable!(),
    };

    emit_event(&p.event_tx, terminal_event).await;
    finish_execution(p, Err(final_err));
}

async fn maybe_reconcile_on_stop(
    p: &DriverParams,
    execution_id: &ExecutionId,
    timed_out: Option<Duration>,
    cancel_err: Option<String>,
) -> Option<Result<(), AgentError>> {
    let reason = if timed_out.is_some() && !p.capabilities.confirms_remote_cancel {
        ReconcileReason::TimedOut
    } else {
        cancel_err.map(ReconcileReason::CancelFailed)?
    };

    run_reconcile(
        &p.reconciler,
        p.config.reconcile_timeout,
        &p.event_tx,
        ReconcileContext {
            execution_id: execution_id.clone(),
            agent_id: p.capabilities.agent_id.clone(),
            idempotency_key: p.request.idempotency_key.clone(),
            metadata: p.request.metadata.clone(),
            reason,
        },
        "reconciling after stop",
    )
    .await
}

async fn handle_queued_cancel(p: &mut DriverParams, execution_id: &ExecutionId, reason: String) {
    p.child_token.cancel();
    if !claim_finalize(&p.finalize_claimed) {
        return;
    }
    p.l1_emitted.store(true, Ordering::Release);
    emit_event(
        &p.event_tx,
        AgentEvent::Cancelling {
            execution_id: execution_id.clone(),
            level: CancelLevel::Cooperative,
            reason,
        },
    )
    .await;
    emit_event(
        &p.event_tx,
        AgentEvent::Completed {
            execution_id: execution_id.clone(),
            finish_reason: FinishReason::Cancelled,
        },
    )
    .await;
    finish_execution(p, Err(AgentError::Cancelled));
}

fn finish_execution(p: &mut DriverParams, result: Result<AgentResponse, AgentError>) {
    p.per_agent_permit.take();
    p.global_permit.take();
    p.active_guard.release();
    send_result(&p.result_tx, result);
}

fn is_cancel_active(p: &DriverParams) -> bool {
    p.child_token.is_cancelled()
        || p.cancel_rx.borrow().is_some()
        || p.root_token.is_cancelled()
        || p.is_shutdown.load(Ordering::Acquire)
        || p.options
            .parent_cancel_token
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
}

async fn run_l1_cooperative_cancel(
    p: &DriverParams,
    execution_id: &ExecutionId,
    reason: &str,
) -> (Option<String>, Duration) {
    if !p.finalize_claimed.load(Ordering::Acquire) && !p.l1_emitted.swap(true, Ordering::AcqRel) {
        emit_event_if_unclaimed(
            &p.event_tx,
            &p.finalize_claimed,
            AgentEvent::Cancelling {
                execution_id: execution_id.clone(),
                level: CancelLevel::Cooperative,
                reason: reason.to_owned(),
            },
        )
        .await;
    }
    p.child_token.cancel();

    let l1_start = tokio::time::Instant::now();
    let cancel_err = if p.capabilities.supports_cancellation {
        match tokio::time::timeout(p.config.grace_period, p.adapter.cancel(execution_id)).await {
            Ok(Ok(())) => None,
            Ok(Err(err)) => Some(err.to_string()),
            Err(_) => Some("adapter cancel timed out".into()),
        }
    } else {
        None
    };
    let remaining_grace = p.config.grace_period.saturating_sub(l1_start.elapsed());
    (cancel_err, remaining_grace)
}

async fn run_reconcile(
    reconciler: &Option<Arc<dyn Reconciler>>,
    reconcile_timeout: Duration,
    event_tx: &Option<mpsc::Sender<AgentEvent>>,
    ctx: ReconcileContext,
    cancel_reason: &str,
) -> Option<Result<(), AgentError>> {
    let rec = reconciler.as_ref()?;
    emit_event(
        event_tx,
        AgentEvent::Cancelling {
            execution_id: ctx.execution_id.clone(),
            level: CancelLevel::Reconcile,
            reason: cancel_reason.to_owned(),
        },
    )
    .await;

    match tokio::time::timeout(reconcile_timeout, rec.reconcile(ctx.clone())).await {
        Ok(Ok(outcome)) => {
            emit_event(
                event_tx,
                AgentEvent::Reconciled {
                    execution_id: ctx.execution_id,
                    reason: ctx.reason,
                    outcome,
                },
            )
            .await;
            Some(Ok(()))
        }
        Ok(Err(err)) => Some(Err(err)),
        Err(_) => Some(Err(AgentError::TimedOut(reconcile_timeout))),
    }
}

async fn acquire_permit_or_cancel(
    semaphore: &Arc<Semaphore>,
    child_token: &CancellationToken,
    cancel_rx: &mut watch::Receiver<Option<CancelSignal>>,
    parent_token: &Option<CancellationToken>,
    root_token: &CancellationToken,
    is_shutdown: &AtomicBool,
) -> Result<OwnedSemaphorePermit, String> {
    tokio::select! {
        biased;
        _ = child_token.cancelled() => {
            let (reason, _) = resolve_cancel_info(cancel_rx, root_token, is_shutdown, parent_token);
            Err(reason)
        }
        _ = wait_cancel_signal(cancel_rx) => {
            let (reason, _) = resolve_cancel_info(cancel_rx, root_token, is_shutdown, parent_token);
            Err(reason)
        }
        _ = wait_parent_cancel(parent_token) => {
            Err("parent cancelled".into())
        }
        permit = Arc::clone(semaphore).acquire_owned() => {
            permit.map_err(|_| "semaphore closed".into())
        }
    }
}

fn resolve_cancel_info(
    cancel_rx: &watch::Receiver<Option<CancelSignal>>,
    root_token: &CancellationToken,
    is_shutdown: &AtomicBool,
    parent_cancel_token: &Option<CancellationToken>,
) -> (String, bool) {
    if let Some(signal) = cancel_rx.borrow().as_ref() {
        return (
            signal.reason.clone(),
            signal.is_shutdown || is_shutdown.load(Ordering::Acquire),
        );
    }
    if is_shutdown.load(Ordering::Acquire) || root_token.is_cancelled() {
        return ("supervisor shutdown".into(), true);
    }
    if parent_cancel_token
        .as_ref()
        .is_some_and(CancellationToken::is_cancelled)
    {
        return ("parent cancelled".into(), false);
    }
    ("cancelled".into(), false)
}

async fn wait_cancel_signal(rx: &mut watch::Receiver<Option<CancelSignal>>) {
    if rx.borrow().is_some() {
        return;
    }
    loop {
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
        if rx.borrow().is_some() {
            return;
        }
    }
}

async fn wait_done(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    loop {
        if rx.changed().await.is_err() {
            return;
        }
        if *rx.borrow() {
            return;
        }
    }
}

async fn wait_parent_cancel(token: &Option<CancellationToken>) {
    match token {
        Some(t) => t.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}

fn claim_finalize(flag: &AtomicBool) -> bool {
    flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
}

async fn emit_event(event_tx: &Option<mpsc::Sender<AgentEvent>>, event: AgentEvent) {
    if let Some(tx) = event_tx {
        let _ = tx.send(event).await;
    }
}

async fn emit_event_if_unclaimed(
    event_tx: &Option<mpsc::Sender<AgentEvent>>,
    finalize_claimed: &AtomicBool,
    event: AgentEvent,
) {
    if !finalize_claimed.load(Ordering::Acquire) {
        emit_event(event_tx, event).await;
    }
}

fn send_result(result_tx: &ResultSender, result: Result<AgentResponse, AgentError>) {
    if let Some(tx) = mutex_lock(result_tx).take() {
        let _ = tx.send(result);
    }
}

fn read_lock<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}

fn write_lock<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|e| e.into_inner())
}

fn mutex_lock<T>(lock: &Mutex<T>) -> MutexGuard<'_, T> {
    lock.lock().unwrap_or_else(|e| e.into_inner())
}

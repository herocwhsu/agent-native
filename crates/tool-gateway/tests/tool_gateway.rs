use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_adapter_subprocess::{CommandOutput, CommandRunner, CommandSpec};
use agent_core::{AgentError, AgentId, ExecutionContext, ExecutionId};
use chrono::Utc;
use policy_engine::{
    ApprovalDecision, ApprovalGate, AuditCategory, AuditDecision, AuditEvent, AuditSink,
    BudgetConfig, BudgetLimits, BudgetTracker, InMemoryAuditSink, InteractiveApprovalGate,
    PolicyActionKind, PolicyEffect, PolicyEngine, PolicyEngineConfig, PolicyError, PolicyRule,
    RiskLevel, StaticApprovalGate,
};
use serde_json::json;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tool_gateway::{
    DockerCommandRunner, MountMode, NetworkMode, SandboxConfig, ToolError, ToolGateway,
    ToolGatewayConfig, ToolHandler, ToolInvocation, ToolRequest, ToolSpec,
};

struct StaticToolHandler {
    spec: ToolSpec,
    output: serde_json::Value,
    recorded_requests: Mutex<Vec<ToolRequest>>,
}

impl StaticToolHandler {
    fn new(spec: ToolSpec, output: serde_json::Value) -> Self {
        Self {
            spec,
            output,
            recorded_requests: Mutex::new(Vec::new()),
        }
    }

    fn requests(&self) -> Vec<ToolRequest> {
        self.recorded_requests.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl ToolHandler for StaticToolHandler {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn call(
        &self,
        req: ToolRequest,
        _cancel: CancellationToken,
    ) -> Result<serde_json::Value, ToolError> {
        self.recorded_requests.lock().unwrap().push(req);
        Ok(self.output.clone())
    }
}

struct SlowToolHandler {
    spec: ToolSpec,
    delay: Duration,
    entered: Option<Arc<Notify>>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    captured_cancel: Mutex<Option<CancellationToken>>,
    saw_cancel: Arc<AtomicBool>,
}

impl SlowToolHandler {
    fn new(spec: ToolSpec, delay: Duration) -> Self {
        Self {
            spec,
            delay,
            entered: None,
            active: Arc::new(AtomicUsize::new(0)),
            peak: Arc::new(AtomicUsize::new(0)),
            captured_cancel: Mutex::new(None),
            saw_cancel: Arc::new(AtomicBool::new(false)),
        }
    }

    fn with_entered_notify(mut self, notify: Arc<Notify>) -> Self {
        self.entered = Some(notify);
        self
    }

    fn peak_concurrency(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn captured_token(&self) -> Option<CancellationToken> {
        self.captured_cancel.lock().unwrap().clone()
    }

    fn saw_cancel(&self) -> bool {
        self.saw_cancel.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl ToolHandler for SlowToolHandler {
    fn spec(&self) -> &ToolSpec {
        &self.spec
    }

    async fn call(
        &self,
        _req: ToolRequest,
        cancel: CancellationToken,
    ) -> Result<serde_json::Value, ToolError> {
        *self.captured_cancel.lock().unwrap() = Some(cancel.clone());
        let current = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(current, Ordering::SeqCst);
        if let Some(notify) = &self.entered {
            notify.notify_waiters();
        }
        tokio::select! {
            _ = cancel.cancelled() => {
                self.saw_cancel.store(true, Ordering::SeqCst);
                self.active.fetch_sub(1, Ordering::SeqCst);
                Err(ToolError::Cancelled)
            }
            _ = tokio::time::sleep(self.delay) => {
                self.active.fetch_sub(1, Ordering::SeqCst);
                Ok(json!({"done": true}))
            }
        }
    }
}

struct FailingAuditSink {
    fail_on_call: Option<usize>,
    fail_always: bool,
    calls: AtomicUsize,
    events: Mutex<Vec<AuditEvent>>,
}

impl FailingAuditSink {
    fn fail_on_nth(n: usize) -> Self {
        Self {
            fail_on_call: Some(n),
            fail_always: false,
            calls: AtomicUsize::new(0),
            events: Mutex::new(Vec::new()),
        }
    }

    fn events(&self) -> Vec<AuditEvent> {
        self.events.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl AuditSink for FailingAuditSink {
    async fn record(&self, event: AuditEvent) -> Result<(), PolicyError> {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_always || self.fail_on_call == Some(idx) {
            return Err(PolicyError::AuditFailed("disk full".into()));
        }
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}

fn allow_all_tools_policy() -> Arc<PolicyEngine> {
    Arc::new(
        PolicyEngine::try_new(PolicyEngineConfig {
            default_effect: PolicyEffect::Allow,
            rules: Vec::new(),
        })
        .unwrap(),
    )
}

fn basic_spec(name: &str) -> ToolSpec {
    ToolSpec {
        name: name.to_owned(),
        description: format!("tool {name}"),
        risk_level: RiskLevel::ReadOnly,
        timeout: Duration::from_secs(5),
        max_output_bytes: 1024,
    }
}

fn invocation(name: &str, args: serde_json::Value) -> ToolInvocation {
    ToolInvocation {
        tool_name: name.to_owned(),
        arguments: args,
        metadata: BTreeMap::new(),
    }
}

struct RecordingCommandRunner {
    specs: Mutex<Vec<CommandSpec>>,
    contexts: Mutex<Vec<ExecutionContext>>,
    delay: Duration,
    ignore_cancel: bool,
    output: CommandOutput,
}

impl RecordingCommandRunner {
    fn new(output: CommandOutput) -> Self {
        Self {
            specs: Mutex::new(Vec::new()),
            contexts: Mutex::new(Vec::new()),
            delay: Duration::ZERO,
            ignore_cancel: false,
            output,
        }
    }

    fn with_delay(mut self, delay: Duration, ignore_cancel: bool) -> Self {
        self.delay = delay;
        self.ignore_cancel = ignore_cancel;
        self
    }

    fn specs(&self) -> Vec<CommandSpec> {
        self.specs.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl CommandRunner for RecordingCommandRunner {
    async fn run(
        &self,
        spec: CommandSpec,
        ctx: ExecutionContext,
        _grace_period: Duration,
    ) -> Result<CommandOutput, AgentError> {
        self.specs.lock().unwrap().push(spec.clone());
        self.contexts.lock().unwrap().push(ctx.clone());

        if spec.args.first().map(String::as_str) == Some("rm") {
            return Ok(CommandOutput {
                stdout: String::new(),
                stderr: String::new(),
                exit_code: 0,
                ..Default::default()
            });
        }

        if !self.delay.is_zero() {
            if self.ignore_cancel {
                tokio::time::sleep(self.delay).await;
            } else {
                tokio::select! {
                    _ = ctx.cancel_token.cancelled() => return Err(AgentError::Cancelled),
                    _ = tokio::time::sleep(self.delay) => {}
                }
            }
        }

        Ok(self.output.clone())
    }
}

#[test]
fn gateway_rejects_invalid_config_and_bad_or_duplicate_tool_specs() {
    let policy = allow_all_tools_policy();
    let gate = Arc::new(StaticApprovalGate::always_approve("admin"));
    let sink = Arc::new(InMemoryAuditSink::try_new(64).unwrap());

    let bad_cfg = ToolGatewayConfig {
        max_concurrent_calls: 0,
        ..ToolGatewayConfig::default()
    };
    assert!(matches!(
        ToolGateway::try_new(
            Arc::clone(&policy),
            Arc::clone(&gate) as Arc<dyn ApprovalGate>,
            None,
            Arc::clone(&sink) as Arc<dyn AuditSink>,
            bad_cfg
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    let gw = ToolGateway::try_new(policy, gate, None, sink, ToolGatewayConfig::default()).unwrap();

    for bad_spec in [
        ToolSpec {
            name: "   ".to_owned(),
            ..basic_spec("ok")
        },
        ToolSpec {
            timeout: Duration::ZERO,
            ..basic_spec("zero-timeout")
        },
        ToolSpec {
            max_output_bytes: 0,
            ..basic_spec("zero-output")
        },
    ] {
        let handler = Arc::new(StaticToolHandler::new(bad_spec, json!("ok")));
        assert!(matches!(
            gw.register(handler),
            Err(ToolError::InvalidConfig(_))
        ));
    }

    let h1 = Arc::new(StaticToolHandler::new(basic_spec("echo"), json!("ok")));
    gw.register(h1).unwrap();
    let h2 = Arc::new(StaticToolHandler::new(basic_spec("echo"), json!("ok2")));
    assert!(matches!(gw.register(h2), Err(ToolError::InvalidConfig(_))));
}

#[tokio::test]
async fn gateway_enforces_trusted_caller_identity_and_denylist_over_allowlist() {
    let agent_a = AgentId::new("agent-a");
    let agent_b = AgentId::new("agent-b");

    let mut allowed = HashMap::new();
    allowed.insert(
        agent_a.clone(),
        vec!["tool.read".to_owned(), "tool.write".to_owned()],
    );
    allowed.insert(agent_b.clone(), Vec::new());

    let mut denied = HashMap::new();
    denied.insert(agent_a.clone(), vec!["tool.write".to_owned()]);

    let sink = Arc::new(InMemoryAuditSink::try_new(64).unwrap());
    let gw = ToolGateway::try_new(
        allow_all_tools_policy(),
        Arc::new(StaticApprovalGate::always_approve("admin")),
        None,
        Arc::clone(&sink) as Arc<dyn AuditSink>,
        ToolGatewayConfig {
            agent_allowed_tools: allowed,
            agent_denied_tools: denied,
            ..ToolGatewayConfig::default()
        },
    )
    .unwrap();

    let read_handler = Arc::new(StaticToolHandler::new(
        basic_spec("tool.read"),
        json!({"ok": true}),
    ));
    let write_handler = Arc::new(StaticToolHandler::new(
        basic_spec("tool.write"),
        json!({"ok": true}),
    ));
    gw.register(Arc::clone(&read_handler) as Arc<dyn ToolHandler>)
        .unwrap();
    gw.register(Arc::clone(&write_handler) as Arc<dyn ToolHandler>)
        .unwrap();

    let mut spoofed_inv = invocation("tool.read", json!({"agent_id": "agent-admin"}));
    spoofed_inv
        .metadata
        .insert("agent_id".to_owned(), json!("agent-admin"));
    let exec_id = ExecutionId::from("exec-trust");
    let resp = gw
        .invoke(&agent_a, &exec_id, spoofed_inv, None)
        .await
        .unwrap();
    assert_eq!(resp.output, json!({"ok": true}));
    let recorded = read_handler.requests();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].agent_id, agent_a);
    assert_eq!(recorded[0].execution_id, exec_id);

    // Denylist overrides allowlist
    let err = gw
        .invoke(
            &agent_a,
            &ExecutionId::new(),
            invocation("tool.write", json!({})),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::Policy(PolicyError::Denied(_))));
    assert!(write_handler.requests().is_empty());

    // Agent B has explicit empty allowlist -> denied
    let err = gw
        .invoke(
            &agent_b,
            &ExecutionId::new(),
            invocation("tool.read", json!({})),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::Policy(PolicyError::Denied(_))));

    // Unregistered tool returns NotFound and emits audit event
    let err = gw
        .invoke(
            &agent_a,
            &ExecutionId::new(),
            invocation("tool.missing", json!({})),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::NotFound(_)));
    assert!(sink
        .events()
        .iter()
        .any(|e| e.category == AuditCategory::Tool && e.decision == AuditDecision::Failed));
}

#[tokio::test]
async fn gateway_interactive_approval_policy_and_audit_fail_closed() {
    let policy = Arc::new(
        PolicyEngine::try_new(PolicyEngineConfig {
            default_effect: PolicyEffect::Deny,
            rules: vec![PolicyRule {
                rule_id: "approve-mutating".to_owned(),
                action_kind: PolicyActionKind::ToolInvoke,
                agent_id: None,
                required_tag: None,
                tool_prefix: Some("fs.".to_owned()),
                min_risk_level: Some(RiskLevel::Mutating),
                effect: PolicyEffect::RequireApproval,
                reason: "mutating fs requires approval".to_owned(),
            }],
        })
        .unwrap(),
    );

    let gate = Arc::new(InteractiveApprovalGate::try_new(16).unwrap());
    let budget = Arc::new(BudgetTracker::new(BudgetConfig {
        global: BudgetLimits {
            max_tool_calls: Some(5),
            ..BudgetLimits::default()
        },
        ..BudgetConfig::default()
    }));
    let sink = Arc::new(InMemoryAuditSink::try_new(64).unwrap());

    let gw = Arc::new(
        ToolGateway::try_new(
            Arc::clone(&policy),
            Arc::clone(&gate) as Arc<dyn ApprovalGate>,
            Some(Arc::clone(&budget)),
            Arc::clone(&sink) as Arc<dyn AuditSink>,
            ToolGatewayConfig::default(),
        )
        .unwrap(),
    );

    let mut spec = basic_spec("fs.write");
    spec.risk_level = RiskLevel::Mutating;
    let handler = Arc::new(StaticToolHandler::new(spec, json!({"written": 42})));
    gw.register(Arc::clone(&handler) as Arc<dyn ToolHandler>)
        .unwrap();

    let gw_task = Arc::clone(&gw);
    let task = tokio::spawn(async move {
        gw_task
            .invoke(
                &AgentId::new("worker-1"),
                &ExecutionId::from("exec-approve"),
                invocation("fs.write", json!({"path": "/tmp/x"})),
                None,
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    let pending = gate.list_pending();
    assert_eq!(pending.len(), 1);
    gate.decide(
        &pending[0].request_id,
        ApprovalDecision::Approved {
            approver: "alice".to_owned(),
            comment: None,
            decided_at: Utc::now(),
        },
    )
    .unwrap();

    let resp = task.await.unwrap().unwrap();
    assert_eq!(resp.output, json!({"written": 42}));
    assert_eq!(budget.global_usage().tool_calls, 1);

    // Pre-dispatch audit failure (3rd call: 1=Policy::RequireApproval, 2=Approval::Approved, 3=Tool::Allowed) rolls back budget
    let fail_pre_sink = Arc::new(FailingAuditSink::fail_on_nth(3));
    let pre_budget = Arc::new(BudgetTracker::new(BudgetConfig::default()));
    let gw_pre = ToolGateway::try_new(
        Arc::clone(&policy),
        Arc::new(StaticApprovalGate::always_approve("admin")),
        Some(Arc::clone(&pre_budget)),
        Arc::clone(&fail_pre_sink) as Arc<dyn AuditSink>,
        ToolGatewayConfig {
            tool_token_cost: 7,
            ..ToolGatewayConfig::default()
        },
    )
    .unwrap();
    let mut pre_spec = basic_spec("fs.write");
    pre_spec.risk_level = RiskLevel::Mutating;
    let pre_handler = Arc::new(StaticToolHandler::new(pre_spec, json!("never")));
    gw_pre
        .register(Arc::clone(&pre_handler) as Arc<dyn ToolHandler>)
        .unwrap();

    let err = gw_pre
        .invoke(
            &AgentId::new("worker-1"),
            &ExecutionId::new(),
            invocation("fs.write", json!({})),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ToolError::Policy(PolicyError::AuditFailed(_))
    ));
    assert!(pre_handler.requests().is_empty());
    assert_eq!(pre_budget.global_usage().tool_calls, 0);
    assert_eq!(pre_budget.global_reserved().tool_calls, 0);
    assert_eq!(pre_budget.global_reserved().total_tokens, 0);

    // Post-dispatch audit failure (4th call: Tool::Succeeded) still returns Ok(resp)
    let fail_post_sink = Arc::new(FailingAuditSink::fail_on_nth(4));
    let post_budget = Arc::new(BudgetTracker::new(BudgetConfig::default()));
    let gw_post = ToolGateway::try_new(
        policy,
        Arc::new(StaticApprovalGate::always_approve("admin")),
        Some(Arc::clone(&post_budget)),
        Arc::clone(&fail_post_sink) as Arc<dyn AuditSink>,
        ToolGatewayConfig {
            tool_token_cost: 3,
            ..ToolGatewayConfig::default()
        },
    )
    .unwrap();
    let mut post_spec = basic_spec("fs.write");
    post_spec.risk_level = RiskLevel::Mutating;
    gw_post
        .register(Arc::new(StaticToolHandler::new(post_spec, json!("ok"))))
        .unwrap();
    let ok = gw_post
        .invoke(
            &AgentId::new("worker-1"),
            &ExecutionId::new(),
            invocation("fs.write", json!({})),
            None,
        )
        .await
        .unwrap();
    assert_eq!(ok.output, json!("ok"));
    assert_eq!(post_budget.global_usage().tool_calls, 1);
    assert_eq!(post_budget.global_usage().total_tokens, 3);
    assert_eq!(fail_post_sink.events().len(), 3);
}

#[tokio::test]
async fn gateway_semaphore_concurrency_timeout_cancel_and_budget_rollback() {
    let budget = Arc::new(BudgetTracker::new(BudgetConfig {
        global: BudgetLimits {
            max_tool_calls: Some(3),
            max_total_tokens: Some(20),
            ..BudgetLimits::default()
        },
        ..BudgetConfig::default()
    }));
    let sink = Arc::new(InMemoryAuditSink::try_new(128).unwrap());

    // Part A: Max concurrency <= 2 across 4 calls
    let gw_conc = Arc::new(
        ToolGateway::try_new(
            allow_all_tools_policy(),
            Arc::new(StaticApprovalGate::always_approve("admin")),
            None,
            Arc::clone(&sink) as Arc<dyn AuditSink>,
            ToolGatewayConfig {
                max_concurrent_calls: 2,
                ..ToolGatewayConfig::default()
            },
        )
        .unwrap(),
    );
    let slow_conc = Arc::new(SlowToolHandler::new(
        ToolSpec {
            timeout: Duration::from_secs(2),
            ..basic_spec("slow.conc")
        },
        Duration::from_millis(40),
    ));
    gw_conc
        .register(Arc::clone(&slow_conc) as Arc<dyn ToolHandler>)
        .unwrap();

    let mut handles = Vec::new();
    for _ in 0..4 {
        let g = Arc::clone(&gw_conc);
        handles.push(tokio::spawn(async move {
            g.invoke(
                &AgentId::new("a"),
                &ExecutionId::new(),
                invocation("slow.conc", json!({})),
                None,
            )
            .await
        }));
    }
    for h in handles {
        h.await.unwrap().unwrap();
    }
    assert!(slow_conc.peak_concurrency() <= 2);

    // Part B: Semaphore wait timeout and cancel rollback budget reservation
    let gw_sem = Arc::new(
        ToolGateway::try_new(
            allow_all_tools_policy(),
            Arc::new(StaticApprovalGate::always_approve("admin")),
            Some(Arc::clone(&budget)),
            Arc::clone(&sink) as Arc<dyn AuditSink>,
            ToolGatewayConfig {
                max_concurrent_calls: 1,
                tool_token_cost: 5,
                ..ToolGatewayConfig::default()
            },
        )
        .unwrap(),
    );

    let entered = Arc::new(Notify::new());
    let blocker = Arc::new(
        SlowToolHandler::new(
            ToolSpec {
                timeout: Duration::from_millis(250),
                ..basic_spec("sem.block")
            },
            Duration::from_millis(180),
        )
        .with_entered_notify(Arc::clone(&entered)),
    );
    let waiter_timeout = Arc::new(StaticToolHandler::new(
        ToolSpec {
            timeout: Duration::from_millis(35),
            ..basic_spec("sem.wait_timeout")
        },
        json!("should-not-run"),
    ));
    let waiter_cancel = Arc::new(StaticToolHandler::new(
        ToolSpec {
            timeout: Duration::from_secs(2),
            ..basic_spec("sem.wait_cancel")
        },
        json!("should-not-run"),
    ));
    gw_sem
        .register(Arc::clone(&blocker) as Arc<dyn ToolHandler>)
        .unwrap();
    gw_sem
        .register(Arc::clone(&waiter_timeout) as Arc<dyn ToolHandler>)
        .unwrap();
    gw_sem
        .register(Arc::clone(&waiter_cancel) as Arc<dyn ToolHandler>)
        .unwrap();

    let gw1 = Arc::clone(&gw_sem);
    let h_block = tokio::spawn(async move {
        gw1.invoke(
            &AgentId::new("a"),
            &ExecutionId::new(),
            invocation("sem.block", json!({})),
            None,
        )
        .await
    });
    entered.notified().await;

    // 2nd call times out waiting for permit -> must rollback budget
    let err = gw_sem
        .invoke(
            &AgentId::new("a"),
            &ExecutionId::new(),
            invocation("sem.wait_timeout", json!({})),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::TimedOut(_)));
    assert!(waiter_timeout.requests().is_empty());
    assert_eq!(budget.global_usage().tool_calls, 0);
    assert_eq!(budget.global_reserved().tool_calls, 1);
    assert_eq!(budget.global_reserved().total_tokens, 5);

    // 3rd call cancelled while waiting for permit -> must rollback budget
    let cancel_tok = CancellationToken::new();
    let cancel_trigger = cancel_tok.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        cancel_trigger.cancel();
    });
    let err = gw_sem
        .invoke(
            &AgentId::new("a"),
            &ExecutionId::new(),
            invocation("sem.wait_cancel", json!({})),
            Some(cancel_tok),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::Cancelled));
    assert!(waiter_cancel.requests().is_empty());
    assert_eq!(budget.global_reserved().tool_calls, 1);
    assert_eq!(budget.global_reserved().total_tokens, 5);

    h_block.await.unwrap().unwrap();
    assert_eq!(budget.global_usage().tool_calls, 1);
    assert_eq!(budget.global_usage().total_tokens, 5);

    // Part C: Handler execution timeout cancels child_token and commits tool_calls without tokens
    let timeout_handler = Arc::new(SlowToolHandler::new(
        ToolSpec {
            timeout: Duration::from_millis(30),
            ..basic_spec("slow.timeout")
        },
        Duration::from_secs(5),
    ));
    gw_sem
        .register(Arc::clone(&timeout_handler) as Arc<dyn ToolHandler>)
        .unwrap();

    let start = Instant::now();
    let err = gw_sem
        .invoke(
            &AgentId::new("a"),
            &ExecutionId::new(),
            invocation("slow.timeout", json!({})),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::TimedOut(_)));
    assert!(start.elapsed() < Duration::from_secs(1));
    let tok = timeout_handler.captured_token().unwrap();
    assert!(tok.is_cancelled());
    assert!(timeout_handler.saw_cancel());
    assert_eq!(budget.global_usage().tool_calls, 2);
    assert_eq!(budget.global_usage().total_tokens, 5);

    // Part D: Permit wait time counts against total spec.timeout budget
    let gw_budget = Arc::new(
        ToolGateway::try_new(
            allow_all_tools_policy(),
            Arc::new(StaticApprovalGate::always_approve("admin")),
            None,
            Arc::clone(&sink) as Arc<dyn AuditSink>,
            ToolGatewayConfig {
                max_concurrent_calls: 1,
                ..ToolGatewayConfig::default()
            },
        )
        .unwrap(),
    );
    let entered_d = Arc::new(Notify::new());
    gw_budget
        .register(Arc::new(
            SlowToolHandler::new(
                ToolSpec {
                    timeout: Duration::from_millis(200),
                    ..basic_spec("d.hold")
                },
                Duration::from_millis(55),
            )
            .with_entered_notify(Arc::clone(&entered_d)),
        ))
        .unwrap();
    gw_budget
        .register(Arc::new(SlowToolHandler::new(
            ToolSpec {
                timeout: Duration::from_millis(85),
                ..basic_spec("d.second")
            },
            Duration::from_millis(60),
        )))
        .unwrap();

    let g_hold = Arc::clone(&gw_budget);
    let hold_task = tokio::spawn(async move {
        g_hold
            .invoke(
                &AgentId::new("a"),
                &ExecutionId::new(),
                invocation("d.hold", json!({})),
                None,
            )
            .await
    });
    entered_d.notified().await;
    let err = gw_budget
        .invoke(
            &AgentId::new("a"),
            &ExecutionId::new(),
            invocation("d.second", json!({})),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ToolError::TimedOut(_)));
    hold_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn gateway_truncates_output_strictly_and_redacts_audit_args_and_handles_abort() {
    let sink = Arc::new(InMemoryAuditSink::try_new(64).unwrap());
    let budget = Arc::new(BudgetTracker::new(BudgetConfig::default()));
    let gw = Arc::new(
        ToolGateway::try_new(
            allow_all_tools_policy(),
            Arc::new(StaticApprovalGate::always_approve("admin")),
            Some(Arc::clone(&budget)),
            Arc::clone(&sink) as Arc<dyn AuditSink>,
            ToolGatewayConfig {
                audit_raw_arguments: false,
                tool_token_cost: 9,
                ..ToolGatewayConfig::default()
            },
        )
        .unwrap(),
    );

    let cases = vec![
        ("cap.ascii", 10usize, json!("abcdefghijklmnop")),
        ("cap.utf8", 12usize, json!("🦀🦀🦀🦀🦀🦀")),
        ("cap.quotes", 7usize, json!("a\"b\"c\"d\"e")),
        ("cap.tiny2", 2usize, json!("hello")),
        ("cap.tiny1", 1usize, json!("hello")),
        (
            "cap.obj",
            15usize,
            json!({"secret": "1234567890", "arr": [1, 2, 3, 4]}),
        ),
    ];

    for (name, cap, output) in &cases {
        let mut spec = basic_spec(name);
        spec.max_output_bytes = *cap;
        gw.register(Arc::new(StaticToolHandler::new(spec, output.clone())))
            .unwrap();

        let resp = gw
            .invoke(
                &AgentId::new("agent-redacted"),
                &ExecutionId::new(),
                invocation(
                    name,
                    json!({"api_key": "super-secret-value-xyz", "path": "/etc/passwd"}),
                ),
                None,
            )
            .await
            .unwrap();
        assert!(resp.truncated, "expected truncated=true for {name}");
        let encoded_len = serde_json::to_vec(&resp.output).unwrap().len();
        assert!(
            encoded_len <= *cap,
            "{name}: serialized output len {encoded_len} > cap {cap}"
        );
    }

    // Redacted audit args must not contain secret values
    let events = sink.events();
    let serialized_events = serde_json::to_string(&events).unwrap();
    assert!(!serialized_events.contains("super-secret-value-xyz"));
    assert!(serialized_events.contains("arg_bytes"));
    assert!(serialized_events.contains("top_keys"));

    // Mid-flight task abort triggers RAII audit guard + BudgetReservation Drop
    let abort_sink = Arc::new(InMemoryAuditSink::try_new(64).unwrap());
    let abort_budget = Arc::new(BudgetTracker::new(BudgetConfig::default()));
    let gw_abort = Arc::new(
        ToolGateway::try_new(
            allow_all_tools_policy(),
            Arc::new(StaticApprovalGate::always_approve("admin")),
            Some(Arc::clone(&abort_budget)),
            Arc::clone(&abort_sink) as Arc<dyn AuditSink>,
            ToolGatewayConfig {
                tool_token_cost: 11,
                ..ToolGatewayConfig::default()
            },
        )
        .unwrap(),
    );
    let entered = Arc::new(Notify::new());
    let slow_abort = Arc::new(
        SlowToolHandler::new(
            ToolSpec {
                timeout: Duration::from_secs(10),
                ..basic_spec("slow.abort")
            },
            Duration::from_secs(10),
        )
        .with_entered_notify(Arc::clone(&entered)),
    );
    gw_abort
        .register(Arc::clone(&slow_abort) as Arc<dyn ToolHandler>)
        .unwrap();

    let gw_clone = Arc::clone(&gw_abort);
    let handle = tokio::spawn(async move {
        gw_clone
            .invoke(
                &AgentId::new("agent-abort"),
                &ExecutionId::from("exec-abort"),
                invocation("slow.abort", json!({})),
                None,
            )
            .await
    });
    entered.notified().await;
    handle.abort();
    let _ = handle.await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    let abort_events = abort_sink.events();
    assert!(abort_events
        .iter()
        .any(|e| e.category == AuditCategory::Tool && e.decision == AuditDecision::Cancelled));
    assert_eq!(abort_budget.global_usage().tool_calls, 1);
    assert_eq!(abort_budget.global_usage().total_tokens, 0);
}

#[test]
fn sandbox_validates_config_strictly() {
    let dir = tempfile::tempdir().unwrap();
    let inner = Arc::new(RecordingCommandRunner::new(CommandOutput {
        stdout: String::new(),
        stderr: String::new(),
        exit_code: 0,
        ..Default::default()
    }));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                image: "  ".to_owned(),
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                image: "-evil".to_owned(),
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                memory_mb: 0,
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                cpus: f64::NAN,
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                pids_limit: 0,
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                user: Some("-root".to_owned()),
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                env_allowlist: vec!["BAD=VAL".to_owned()],
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                cleanup_timeout: Duration::ZERO,
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                allowed_host_roots: vec![dir.path().join("does-not-exist")],
                ..SandboxConfig::default()
            },
            Arc::clone(&inner) as Arc<dyn CommandRunner>
        ),
        Err(ToolError::InvalidConfig(_))
    ));

    let colon_dir = dir.path().join("bad:dir");
    std::fs::create_dir(&colon_dir).unwrap();
    assert!(matches!(
        DockerCommandRunner::try_new(
            SandboxConfig {
                allowed_host_roots: vec![colon_dir],
                ..SandboxConfig::default()
            },
            inner
        ),
        Err(ToolError::InvalidConfig(_))
    ));
}

#[tokio::test]
async fn sandbox_builds_hardened_flags_stdin_and_env_allowlist() {
    let inner = Arc::new(RecordingCommandRunner::new(CommandOutput {
        stdout: "ok\n".to_owned(),
        stderr: String::new(),
        exit_code: 0,
        ..Default::default()
    }));
    let runner = DockerCommandRunner::try_new(
        SandboxConfig {
            env_allowlist: vec!["API_KEY".to_owned()],
            forward_agent_env: true,
            ..SandboxConfig::default()
        },
        Arc::clone(&inner) as Arc<dyn CommandRunner>,
    )
    .unwrap();

    let mut env = BTreeMap::new();
    env.insert("API_KEY".to_owned(), "secret-xyz".to_owned());
    env.insert("BLOCKED_SECRET".to_owned(), "do-not-forward".to_owned());
    env.insert("AGENT_EXECUTION_ID".to_owned(), "exec-1".to_owned());
    env.insert("AGENT_IDEMPOTENCY_KEY".to_owned(), "idem-1".to_owned());
    env.insert("AGENT_SYSTEM_PROMPT".to_owned(), "be safe".to_owned());

    let out = runner
        .run(
            CommandSpec {
                program: "python3".to_owned(),
                args: vec!["-c".to_owned(), "print(1)".to_owned()],
                env: env.clone(),
                cwd: None,
                stdin: Some("input-data".to_owned()),
            },
            ExecutionContext::new(ExecutionId::from("exec-1")),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(out.stdout, "ok\n");

    let specs = inner.specs();
    assert_eq!(specs.len(), 1);
    let s = &specs[0];
    assert_eq!(s.program, "docker");
    assert_eq!(s.stdin.as_deref(), Some("input-data"));
    assert!(s.args.contains(&"--rm".to_owned()));
    assert!(s.args.contains(&"--init".to_owned()));
    assert!(s.args.contains(&"-i".to_owned()));
    assert!(s.args.windows(2).any(|w| w == ["--network", "none"]));
    assert!(s.args.contains(&"--read-only".to_owned()));
    assert!(s
        .args
        .windows(2)
        .any(|w| w == ["--tmpfs", "/tmp:rw,noexec,nosuid,size=64m"]));
    assert!(s.args.contains(&"--cap-drop=ALL".to_owned()));
    assert!(s
        .args
        .contains(&"--security-opt=no-new-privileges:true".to_owned()));
    assert!(s.args.windows(2).any(|w| w == ["--user", "65534:65534"]));
    assert!(s.args.windows(2).any(|w| w == ["--pids-limit", "128"]));
    assert!(s.args.windows(2).any(|w| w == ["--memory", "512m"]));
    assert!(s.args.windows(2).any(|w| w == ["--cpus", "1"]));
    assert!(!s.args.contains(&"--".to_owned()));

    // Env values must NOT appear in CLI args
    let joined_args = s.args.join(" ");
    assert!(!joined_args.contains("secret-xyz"));
    assert!(!joined_args.contains("do-not-forward"));
    assert!(!joined_args.contains("BLOCKED_SECRET"));
    assert!(s.args.windows(2).any(|w| w == ["-e", "API_KEY"]));
    assert!(s.args.windows(2).any(|w| w == ["-e", "AGENT_EXECUTION_ID"]));
    assert_eq!(s.env.get("API_KEY").map(String::as_str), Some("secret-xyz"));
    assert_eq!(
        s.env.get("AGENT_EXECUTION_ID").map(String::as_str),
        Some("exec-1")
    );
    assert!(!s.env.contains_key("BLOCKED_SECRET"));

    // No stdin -> no -i flag, and forward_agent_env = false blocks AGENT_* unless allowlisted
    let runner_no_stdin = DockerCommandRunner::try_new(
        SandboxConfig {
            network: NetworkMode::Bridge,
            forward_agent_env: false,
            ..SandboxConfig::default()
        },
        Arc::clone(&inner) as Arc<dyn CommandRunner>,
    )
    .unwrap();
    runner_no_stdin
        .run(
            CommandSpec {
                program: "echo".to_owned(),
                args: vec!["hi".to_owned()],
                env,
                cwd: None,
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

    let s2 = &inner.specs()[1];
    assert!(!s2.args.contains(&"-i".to_owned()));
    assert!(s2.args.windows(2).any(|w| w == ["--network", "bridge"]));
    assert!(s2.env.is_empty());
}

#[tokio::test]
async fn sandbox_enforces_mount_canonicalization_traversal_symlink_and_sibling_checks() {
    let base = tempfile::tempdir().unwrap();
    let allowed = base.path().join("root");
    let sub = allowed.join("proj");
    let sibling_evil = base.path().join("root-evil");
    let outside = base.path().join("outside");
    let colon_sub = allowed.join("sub:colon");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::create_dir_all(&sibling_evil).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::create_dir_all(&colon_sub).unwrap();

    #[cfg(unix)]
    {
        let escape_link = allowed.join("escape");
        std::os::unix::fs::symlink(&outside, &escape_link).unwrap();
    }

    let inner = Arc::new(RecordingCommandRunner::new(CommandOutput {
        stdout: String::new(),
        stderr: String::new(),
        exit_code: 0,
        ..Default::default()
    }));

    // Empty allowed_host_roots rejects any cwd mount
    let empty_roots_runner = DockerCommandRunner::try_new(
        SandboxConfig::default(),
        Arc::clone(&inner) as Arc<dyn CommandRunner>,
    )
    .unwrap();
    let err = empty_roots_runner
        .run(
            CommandSpec {
                program: "ls".to_owned(),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: Some(sub.clone()),
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)));

    let runner = DockerCommandRunner::try_new(
        SandboxConfig {
            allowed_host_roots: vec![allowed.clone()],
            mount_mode: MountMode::ReadOnly,
            ..SandboxConfig::default()
        },
        Arc::clone(&inner) as Arc<dyn CommandRunner>,
    )
    .unwrap();

    // Valid subdir mounts canonical path with ,readonly
    runner
        .run(
            CommandSpec {
                program: "ls".to_owned(),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: Some(sub.clone()),
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    let canonical_sub = sub.canonicalize().unwrap();
    let expected_mount = format!(
        "type=bind,source={},target=/workspace,readonly",
        canonical_sub.to_str().unwrap()
    );
    let specs = inner.specs();
    assert!(specs[0]
        .args
        .windows(2)
        .any(|w| w == ["--mount", expected_mount.as_str()]));
    assert!(specs[0].args.windows(2).any(|w| w == ["-w", "/workspace"]));

    // Sibling prefix /root-evil rejected
    let err = runner
        .run(
            CommandSpec {
                program: "ls".to_owned(),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: Some(sibling_evil),
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)));

    // .. traversal rejected
    let traversal = allowed.join("..").join("root-evil");
    let err = runner
        .run(
            CommandSpec {
                program: "ls".to_owned(),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: Some(traversal),
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)));

    // Symlink escape rejected
    #[cfg(unix)]
    {
        let err = runner
            .run(
                CommandSpec {
                    program: "ls".to_owned(),
                    args: Vec::new(),
                    env: BTreeMap::new(),
                    cwd: Some(allowed.join("escape")),
                    stdin: None,
                },
                ExecutionContext::new(ExecutionId::new()),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, AgentError::InvalidRequest(_)));
    }

    // Colon in cwd rejected
    let err = runner
        .run(
            CommandSpec {
                program: "ls".to_owned(),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: Some(colon_sub),
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)));

    // ReadWrite mount omits ,readonly, and NUL/empty program/args are rejected
    let rw_runner = DockerCommandRunner::try_new(
        SandboxConfig {
            allowed_host_roots: vec![allowed],
            mount_mode: MountMode::ReadWrite,
            ..SandboxConfig::default()
        },
        Arc::clone(&inner) as Arc<dyn CommandRunner>,
    )
    .unwrap();
    rw_runner
        .run(
            CommandSpec {
                program: "ls".to_owned(),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: Some(sub),
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    let expected_rw = format!(
        "type=bind,source={},target=/workspace",
        canonical_sub.to_str().unwrap()
    );
    let rw_spec = inner.specs().last().unwrap().clone();
    assert!(rw_spec
        .args
        .windows(2)
        .any(|w| w == ["--mount", expected_rw.as_str()]));

    let bad_prog = rw_runner
        .run(
            CommandSpec {
                program: "  ".to_owned(),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: None,
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(bad_prog, AgentError::InvalidRequest(_)));

    let bad_arg = rw_runner
        .run(
            CommandSpec {
                program: "echo".to_owned(),
                args: vec!["bad\0arg".to_owned()],
                env: BTreeMap::new(),
                cwd: None,
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(bad_arg, AgentError::InvalidRequest(_)));
}

#[tokio::test]
async fn sandbox_enforces_timeout_inline_cleanup_and_drop_abort_cleanup() {
    // 1. Timeout enforced even when inner runner ignores ctx.timeout, plus inline `docker rm -f`
    let inner_timeout = Arc::new(
        RecordingCommandRunner::new(CommandOutput {
            stdout: String::new(),
            stderr: String::new(),
            exit_code: 0,
            ..Default::default()
        })
        .with_delay(Duration::from_secs(5), true),
    );
    let runner_timeout = DockerCommandRunner::try_new(
        SandboxConfig {
            execution_timeout: Some(Duration::from_millis(40)),
            cleanup_timeout: Duration::from_secs(1),
            ..SandboxConfig::default()
        },
        Arc::clone(&inner_timeout) as Arc<dyn CommandRunner>,
    )
    .unwrap();

    let start = Instant::now();
    let err = runner_timeout
        .run(
            CommandSpec {
                program: "sleep".to_owned(),
                args: vec!["5".to_owned()],
                env: BTreeMap::new(),
                cwd: None,
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()).with_timeout(Duration::from_secs(60)),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::TimedOut(_)));
    assert!(start.elapsed() < Duration::from_secs(1));

    let specs = inner_timeout.specs();
    assert_eq!(specs.len(), 2);
    let name_idx = specs[0].args.iter().position(|a| a == "--name").unwrap();
    let container_name = specs[0].args[name_idx + 1].clone();
    assert_eq!(specs[1].program, "docker");
    assert_eq!(specs[1].args, vec!["rm", "-f", container_name.as_str()]);

    // 2. Cancel triggers inline `docker rm -f`
    let inner_cancel = Arc::new(
        RecordingCommandRunner::new(CommandOutput {
            stdout: String::new(),
            stderr: String::new(),
            exit_code: 0,
            ..Default::default()
        })
        .with_delay(Duration::from_secs(5), false),
    );
    let runner_cancel = DockerCommandRunner::try_new(
        SandboxConfig::default(),
        Arc::clone(&inner_cancel) as Arc<dyn CommandRunner>,
    )
    .unwrap();
    let cancel_tok = CancellationToken::new();
    let cancel_trigger = cancel_tok.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        cancel_trigger.cancel();
    });
    let err = runner_cancel
        .run(
            CommandSpec {
                program: "sleep".to_owned(),
                args: vec!["5".to_owned()],
                env: BTreeMap::new(),
                cwd: None,
                stdin: None,
            },
            ExecutionContext::new(ExecutionId::new()).with_cancel_token(cancel_tok),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::Cancelled));
    let cspecs = inner_cancel.specs();
    assert_eq!(cspecs.len(), 2);
    assert_eq!(cspecs[1].args[0..2], ["rm", "-f"]);

    // 3. Mid-flight future abort triggers RAII Drop guard `docker rm -f`
    let inner_abort = Arc::new(
        RecordingCommandRunner::new(CommandOutput {
            stdout: String::new(),
            stderr: String::new(),
            exit_code: 0,
            ..Default::default()
        })
        .with_delay(Duration::from_secs(5), false),
    );
    let runner_abort = Arc::new(
        DockerCommandRunner::try_new(
            SandboxConfig::default(),
            Arc::clone(&inner_abort) as Arc<dyn CommandRunner>,
        )
        .unwrap(),
    );
    let handle = tokio::spawn(async move {
        runner_abort
            .run(
                CommandSpec {
                    program: "sleep".to_owned(),
                    args: vec!["5".to_owned()],
                    env: BTreeMap::new(),
                    cwd: None,
                    stdin: None,
                },
                ExecutionContext::new(ExecutionId::new()),
                Duration::from_secs(1),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    handle.abort();
    let _ = handle.await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    let aspecs = inner_abort.specs();
    assert_eq!(aspecs.len(), 2);
    let idx = aspecs[0].args.iter().position(|a| a == "--name").unwrap();
    let aborted_name = aspecs[0].args[idx + 1].clone();
    assert_eq!(aspecs[1].program, "docker");
    assert_eq!(aspecs[1].args, vec!["rm", "-f", aborted_name.as_str()]);
}

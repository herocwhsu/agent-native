use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use agent_core::mock::MockAgentAdapter;
use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentId, AgentRequest, AgentResponse,
    ExecutionContext, ExecutionId, FinishReason, TokenUsage,
};
use agent_runtime::AgentRuntime;
use chrono::Utc;
use policy_engine::{
    ApprovalDecision, ApprovalGate, ApprovalRequest, AuditCategory, AuditDecision, AuditEvent,
    AuditSink, BudgetConfig, BudgetLimits, BudgetTracker, CostModel, GovernanceConfig,
    GovernedAgentAdapter, InMemoryAuditSink, InteractiveApprovalGate, JsonlAuditSink, PolicyAction,
    PolicyActionKind, PolicyEffect, PolicyEngine, PolicyEngineConfig, PolicyError, PolicyRule,
    RiskLevel, StaticApprovalGate,
};
use state_store::{InMemoryStateStore, NodeId};
use tokio_util::sync::CancellationToken;
use workflow_engine::{
    RetryPolicy, WorkflowError, WorkflowExecutor, WorkflowExecutorConfig, WorkflowGraph,
    WorkflowNodeSpec,
};

fn rule(id: &str, kind: PolicyActionKind, effect: PolicyEffect) -> PolicyRule {
    PolicyRule {
        rule_id: id.to_owned(),
        action_kind: kind,
        agent_id: None,
        required_tag: None,
        tool_prefix: None,
        min_risk_level: None,
        effect,
        reason: format!("rule-{id}"),
    }
}

fn agent_exec_action(agent: &str, tags: &[&str]) -> PolicyAction {
    PolicyAction::AgentExecute {
        agent_id: AgentId::new(agent),
        tags: tags.iter().map(|s| (*s).to_owned()).collect(),
        prompt_bytes: 32,
        metadata_keys: vec!["k".to_owned()],
    }
}

fn tool_action(agent: &str, tool: &str, risk_level: RiskLevel) -> PolicyAction {
    PolicyAction::ToolInvoke {
        agent_id: AgentId::new(agent),
        tool_name: tool.to_owned(),
        risk_level,
    }
}

fn workflow_plan_action(goal_id: &str, agents: &[&str]) -> PolicyAction {
    PolicyAction::WorkflowPlan {
        goal_id: goal_id.to_owned(),
        node_count: agents.len(),
        agent_ids: agents.iter().map(|a| AgentId::new(*a)).collect(),
    }
}

struct FailingAuditSink {
    fail_on_call: Option<usize>,
    fail_always: AtomicBool,
    calls: AtomicUsize,
    recorded: std::sync::Mutex<Vec<AuditEvent>>,
}

impl FailingAuditSink {
    fn always_fail() -> Self {
        Self {
            fail_on_call: None,
            fail_always: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
            recorded: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn fail_on_nth_call(n: usize) -> Self {
        Self {
            fail_on_call: Some(n),
            fail_always: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            recorded: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn events(&self) -> Vec<AuditEvent> {
        self.recorded.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl AuditSink for FailingAuditSink {
    async fn record(&self, event: AuditEvent) -> Result<(), PolicyError> {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_always.load(Ordering::SeqCst) || self.fail_on_call == Some(idx) {
            return Err(PolicyError::AuditFailed(format!(
                "injected audit failure on call {idx}"
            )));
        }
        self.recorded.lock().unwrap().push(event);
        Ok(())
    }
}

#[test]
fn policy_precedence_and_fail_closed_defaults() {
    assert!(RiskLevel::ReadOnly < RiskLevel::Mutating);
    assert!(RiskLevel::Mutating < RiskLevel::Destructive);

    let default_engine = PolicyEngine::try_new(PolicyEngineConfig::default()).unwrap();
    let d = default_engine.evaluate(&agent_exec_action("agent-a", &[]));
    assert_eq!(d.effect, PolicyEffect::Deny);
    assert_eq!(d.matched_rule_id, None);

    let mut allow_narrow = rule(
        "allow-narrow",
        PolicyActionKind::AgentExecute,
        PolicyEffect::Allow,
    );
    allow_narrow.agent_id = Some(AgentId::new("agent-a"));
    allow_narrow.required_tag = Some("trusted".to_owned());

    let mut approval_rule = rule(
        "approval-1",
        PolicyActionKind::AgentExecute,
        PolicyEffect::RequireApproval,
    );
    approval_rule.agent_id = Some(AgentId::new("agent-a"));

    let deny_broad = rule(
        "deny-broad",
        PolicyActionKind::AgentExecute,
        PolicyEffect::Deny,
    );
    let deny_second = rule(
        "deny-second",
        PolicyActionKind::AgentExecute,
        PolicyEffect::Deny,
    );

    let engine = PolicyEngine::try_new(PolicyEngineConfig {
        default_effect: PolicyEffect::Allow,
        rules: vec![
            allow_narrow.clone(),
            approval_rule.clone(),
            deny_broad,
            deny_second,
        ],
    })
    .unwrap();

    let decision = engine.evaluate(&agent_exec_action("agent-a", &["trusted"]));
    assert_eq!(decision.effect, PolicyEffect::Deny);
    assert_eq!(decision.matched_rule_id.as_deref(), Some("deny-broad"));

    let engine_no_deny = PolicyEngine::try_new(PolicyEngineConfig {
        default_effect: PolicyEffect::Deny,
        rules: vec![allow_narrow, approval_rule],
    })
    .unwrap();
    let decision = engine_no_deny.evaluate(&agent_exec_action("agent-a", &["trusted"]));
    assert_eq!(decision.effect, PolicyEffect::RequireApproval);
    assert_eq!(decision.matched_rule_id.as_deref(), Some("approval-1"));
}

#[test]
fn policy_action_kind_isolation_tool_and_workflow_matching() {
    let allow_agent_wildcard = rule(
        "allow-agent",
        PolicyActionKind::AgentExecute,
        PolicyEffect::Allow,
    );
    let mut allow_mutating_fs = rule(
        "allow-fs",
        PolicyActionKind::ToolInvoke,
        PolicyEffect::Allow,
    );
    allow_mutating_fs.tool_prefix = Some("fs.".to_owned());
    allow_mutating_fs.min_risk_level = Some(RiskLevel::Mutating);

    let mut approval_plan = rule(
        "approve-plan",
        PolicyActionKind::WorkflowPlan,
        PolicyEffect::RequireApproval,
    );
    approval_plan.agent_id = Some(AgentId::new("planner-b"));

    let engine = PolicyEngine::try_new(PolicyEngineConfig {
        default_effect: PolicyEffect::Deny,
        rules: vec![allow_agent_wildcard, allow_mutating_fs, approval_plan],
    })
    .unwrap();

    // AgentExecute wildcard does not bleed into ToolInvoke or WorkflowPlan
    assert_eq!(
        engine
            .evaluate(&tool_action("a", "shell.exec", RiskLevel::Destructive))
            .effect,
        PolicyEffect::Deny
    );
    assert_eq!(
        engine
            .evaluate(&tool_action("a", "fs.read", RiskLevel::ReadOnly))
            .effect,
        PolicyEffect::Deny
    );
    assert_eq!(
        engine
            .evaluate(&tool_action("a", "fs.write", RiskLevel::Mutating))
            .effect,
        PolicyEffect::Allow
    );
    assert_eq!(
        engine
            .evaluate(&tool_action("a", "fs.rm", RiskLevel::Destructive))
            .effect,
        PolicyEffect::Allow
    );

    assert_eq!(
        engine
            .evaluate(&workflow_plan_action("g1", &["planner-a", "planner-b"]))
            .effect,
        PolicyEffect::RequireApproval
    );
    assert_eq!(
        engine
            .evaluate(&workflow_plan_action("g2", &["planner-a"]))
            .effect,
        PolicyEffect::Deny
    );
}

#[test]
fn policy_try_new_rejects_invalid_dead_and_conflicting_rules() {
    let cases = vec![
        // Empty/whitespace rule_id
        rule("   ", PolicyActionKind::AgentExecute, PolicyEffect::Allow),
        // Whitespace agent_id
        PolicyRule {
            agent_id: Some(AgentId::new("  ")),
            ..rule("r1", PolicyActionKind::AgentExecute, PolicyEffect::Allow)
        },
        // Whitespace required_tag
        PolicyRule {
            required_tag: Some(" \t ".to_owned()),
            ..rule("r2", PolicyActionKind::AgentExecute, PolicyEffect::Allow)
        },
        // Whitespace tool_prefix
        PolicyRule {
            tool_prefix: Some(" ".to_owned()),
            ..rule("r3", PolicyActionKind::ToolInvoke, PolicyEffect::Allow)
        },
        // Incompatible required_tag on ToolInvoke
        PolicyRule {
            required_tag: Some("prod".to_owned()),
            ..rule("r4", PolicyActionKind::ToolInvoke, PolicyEffect::Allow)
        },
        // Incompatible required_tag on WorkflowPlan
        PolicyRule {
            required_tag: Some("prod".to_owned()),
            ..rule("r5", PolicyActionKind::WorkflowPlan, PolicyEffect::Allow)
        },
        // Incompatible tool_prefix on AgentExecute
        PolicyRule {
            tool_prefix: Some("fs.".to_owned()),
            ..rule("r6", PolicyActionKind::AgentExecute, PolicyEffect::Allow)
        },
        // Incompatible min_risk_level on AgentExecute
        PolicyRule {
            min_risk_level: Some(RiskLevel::Mutating),
            ..rule("r7", PolicyActionKind::AgentExecute, PolicyEffect::Allow)
        },
        // Incompatible tool_prefix on WorkflowPlan
        PolicyRule {
            tool_prefix: Some("fs.".to_owned()),
            ..rule("r8", PolicyActionKind::WorkflowPlan, PolicyEffect::Allow)
        },
        // Incompatible min_risk_level on WorkflowPlan
        PolicyRule {
            min_risk_level: Some(RiskLevel::Destructive),
            ..rule("r9", PolicyActionKind::WorkflowPlan, PolicyEffect::Allow)
        },
    ];

    for bad_rule in cases {
        let err = PolicyEngine::try_new(PolicyEngineConfig {
            default_effect: PolicyEffect::Deny,
            rules: vec![bad_rule.clone()],
        })
        .unwrap_err();
        assert!(
            matches!(err, PolicyError::InvalidConfig(_)),
            "expected InvalidConfig for {:?}, got {err:?}",
            bad_rule.rule_id
        );
    }

    // Duplicate rule_id
    let err = PolicyEngine::try_new(PolicyEngineConfig {
        default_effect: PolicyEffect::Deny,
        rules: vec![
            rule("dup", PolicyActionKind::AgentExecute, PolicyEffect::Allow),
            rule("dup", PolicyActionKind::ToolInvoke, PolicyEffect::Deny),
        ],
    })
    .unwrap_err();
    assert!(matches!(err, PolicyError::InvalidConfig(_)));
}

fn sample_approval_req(id: &str) -> ApprovalRequest {
    ApprovalRequest {
        request_id: id.to_owned(),
        idempotency_key: None,
        actor_agent_id: AgentId::new("agent-1"),
        execution_id: ExecutionId::from("exec-1"),
        action: agent_exec_action("agent-1", &[]),
        reason: "needs review".to_owned(),
        created_at: Utc::now(),
    }
}

#[tokio::test]
async fn static_and_interactive_approval_gate_behaviors() {
    let static_ok = StaticApprovalGate::always_approve("admin");
    let res = static_ok
        .request_approval(sample_approval_req("s1"), Duration::from_secs(1), None)
        .await
        .unwrap();
    assert!(matches!(res, ApprovalDecision::Approved { approver, .. } if approver == "admin"));

    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = static_ok
        .request_approval(
            sample_approval_req("s2"),
            Duration::from_secs(1),
            Some(cancel),
        )
        .await
        .unwrap_err();
    assert_eq!(err, PolicyError::Cancelled);

    assert!(matches!(
        InteractiveApprovalGate::try_new(0),
        Err(PolicyError::InvalidConfig(_))
    ));

    let gate = Arc::new(InteractiveApprovalGate::try_new(2).unwrap());

    // Blank approver and TimedOut rejected in decide()
    assert!(matches!(
        gate.decide("missing", ApprovalDecision::TimedOut),
        Err(PolicyError::InvalidConfig(_))
    ));
    assert!(matches!(
        gate.decide(
            "missing",
            ApprovalDecision::Approved {
                approver: "   ".to_owned(),
                comment: None,
                decided_at: Utc::now(),
            }
        ),
        Err(PolicyError::InvalidConfig(_))
    ));
    assert!(matches!(
        gate.decide(
            "missing",
            ApprovalDecision::Rejected {
                approver: "".to_owned(),
                reason: "no".to_owned(),
                decided_at: Utc::now(),
            }
        ),
        Err(PolicyError::InvalidConfig(_))
    ));

    // Empty request_id rejected
    assert!(matches!(
        gate.request_approval(sample_approval_req("  "), Duration::from_secs(1), None)
            .await,
        Err(PolicyError::InvalidConfig(_))
    ));

    // Pending listing + Approved
    let gate_clone = Arc::clone(&gate);
    let handle = tokio::spawn(async move {
        gate_clone
            .request_approval(sample_approval_req("req-1"), Duration::from_secs(2), None)
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let pending = gate.list_pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request_id, "req-1");

    gate.decide(
        "req-1",
        ApprovalDecision::Approved {
            approver: "alice".to_owned(),
            comment: Some("lgtm".to_owned()),
            decided_at: Utc::now(),
        },
    )
    .unwrap();
    let outcome = handle.await.unwrap().unwrap();
    assert!(matches!(outcome, ApprovalDecision::Approved { approver, .. } if approver == "alice"));
    assert!(gate.list_pending().is_empty());

    // Timeout cleans up entry, and late decide() fails cleanly
    let timeout_res = gate
        .request_approval(
            sample_approval_req("req-timeout"),
            Duration::from_millis(20),
            None,
        )
        .await
        .unwrap();
    assert_eq!(timeout_res, ApprovalDecision::TimedOut);
    assert!(gate.list_pending().is_empty());
    assert!(matches!(
        gate.decide(
            "req-timeout",
            ApprovalDecision::Approved {
                approver: "alice".to_owned(),
                comment: None,
                decided_at: Utc::now(),
            }
        ),
        Err(PolicyError::InvalidConfig(_))
    ));

    // Zero timeout returns TimedOut unless cancelled
    let zero_res = gate
        .request_approval(sample_approval_req("req-zero"), Duration::ZERO, None)
        .await
        .unwrap();
    assert_eq!(zero_res, ApprovalDecision::TimedOut);
    assert!(gate.list_pending().is_empty());

    // Duplicate request_id & queue overflow
    let g1 = Arc::clone(&gate);
    let h1 = tokio::spawn(async move {
        g1.request_approval(sample_approval_req("dup-id"), Duration::from_secs(2), None)
            .await
    });
    let g2 = Arc::clone(&gate);
    let h2 = tokio::spawn(async move {
        g2.request_approval(
            sample_approval_req("other-id"),
            Duration::from_secs(2),
            None,
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;

    let dup_err = gate
        .request_approval(sample_approval_req("dup-id"), Duration::from_secs(1), None)
        .await
        .unwrap_err();
    assert!(matches!(dup_err, PolicyError::InvalidConfig(_)));

    let full_err = gate
        .request_approval(
            sample_approval_req("third-id"),
            Duration::from_secs(1),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(full_err, PolicyError::Denied(_)));

    // Aborted waiter cleans up via Drop; decide on already-aborted fails cleanly
    h1.abort();
    let _ = h1.await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(matches!(
        gate.decide(
            "dup-id",
            ApprovalDecision::Approved {
                approver: "bob".to_owned(),
                comment: None,
                decided_at: Utc::now(),
            }
        ),
        Err(PolicyError::InvalidConfig(_))
    ));

    gate.decide(
        "other-id",
        ApprovalDecision::Rejected {
            approver: "bob".to_owned(),
            reason: "nope".to_owned(),
            decided_at: Utc::now(),
        },
    )
    .unwrap();
    let rej = h2.await.unwrap().unwrap();
    assert!(matches!(rej, ApprovalDecision::Rejected { approver, .. } if approver == "bob"));
}

#[tokio::test]
async fn budget_tracker_cost_math_limits_concurrency_and_raii() {
    let model = CostModel {
        input_micro_usd_per_1k: 1,
        output_micro_usd_per_1k: 3,
    };
    // Exact ceiling division: (1*1).div_ceil(1000) + (1001*3).div_ceil(1000) = 1 + 4 = 5
    assert_eq!(model.compute_cost_micro_usd(1, 1001).unwrap(), 5);
    assert_eq!(model.compute_cost_micro_usd(0, 0).unwrap(), 0);

    let overflow_model = CostModel {
        input_micro_usd_per_1k: u64::MAX,
        output_micro_usd_per_1k: u64::MAX,
    };
    assert!(matches!(
        overflow_model.compute_cost_micro_usd(u64::MAX, 1),
        Err(PolicyError::BudgetExceeded(_))
    ));

    // Concurrent tokio::spawn try_reserve_agent race
    let tracker = Arc::new(BudgetTracker::new(BudgetConfig {
        global: BudgetLimits {
            max_executions: Some(3),
            max_tool_calls: Some(2),
            max_total_tokens: Some(100),
            ..BudgetLimits::default()
        },
        ..BudgetConfig::default()
    }));

    let mut joins = Vec::new();
    for i in 0..16 {
        let t = Arc::clone(&tracker);
        joins.push(tokio::spawn(async move {
            let res = t.try_reserve_agent(&AgentId::new(format!("a-{i}")), 10, 10);
            if let Ok(mut guard) = res {
                guard.mark_dispatched();
                tokio::time::sleep(Duration::from_millis(15)).await;
                guard.commit(Some(TokenUsage {
                    input_tokens: 10,
                    output_tokens: 10,
                }));
                true
            } else {
                false
            }
        }));
    }
    let mut succeeded = 0;
    for j in joins {
        if j.await.unwrap() {
            succeeded += 1;
        }
    }
    assert_eq!(succeeded, 3);
    assert_eq!(tracker.global_usage().executions, 3);
    assert_eq!(tracker.global_usage().total_tokens, 60);

    // Tool budget is decoupled from max_executions
    let mut tool_res = tracker.try_reserve_tool(&AgentId::new("a-0"), 20).unwrap();
    tool_res.mark_dispatched();
    tool_res.commit(Some(TokenUsage {
        input_tokens: 40,
        output_tokens: 0,
    }));
    assert_eq!(tracker.global_usage().tool_calls, 1);
    assert_eq!(tracker.global_usage().total_tokens, 100);

    // Zero-estimate bypass prevented when usage == max_total_tokens
    let err = tracker
        .try_reserve_agent(&AgentId::new("a-0"), 0, 0)
        .unwrap_err();
    assert!(matches!(err, PolicyError::BudgetExceeded(_)));
    let err = tracker
        .try_reserve_tool(&AgentId::new("a-0"), 0)
        .unwrap_err();
    assert!(matches!(err, PolicyError::BudgetExceeded(_)));

    // Per-agent limits + atomic check + rollback + Drop behavior
    let mut per_agent = HashMap::new();
    per_agent.insert(
        AgentId::new("restricted"),
        BudgetLimits {
            max_executions: Some(2),
            max_cost_micro_usd: Some(10_000),
            ..BudgetLimits::default()
        },
    );
    let mut agent_cost_models = HashMap::new();
    agent_cost_models.insert(
        AgentId::new("restricted"),
        CostModel {
            input_micro_usd_per_1k: 5_000,
            output_micro_usd_per_1k: 5_000,
        },
    );
    let scoped = BudgetTracker::new(BudgetConfig {
        global: BudgetLimits {
            max_executions: Some(10),
            ..BudgetLimits::default()
        },
        per_agent,
        global_cost_model: CostModel::default(),
        agent_cost_models,
    });

    // Exceeding per-agent cost limit does not leak global reservation
    assert!(matches!(
        scoped.try_reserve_agent(&AgentId::new("restricted"), 3000, 0),
        Err(PolicyError::BudgetExceeded(_))
    ));
    assert_eq!(scoped.global_reserved().executions, 0);

    // 1000 tokens * 5000/1000 = 5000 micro-USD <= 10_000
    let r1 = scoped
        .try_reserve_agent(&AgentId::new("restricted"), 1000, 0)
        .unwrap();
    // Rollback releases completely
    r1.rollback();
    assert_eq!(scoped.global_usage().executions, 0);
    assert_eq!(
        scoped.agent_usage(&AgentId::new("restricted")).executions,
        0
    );

    // Drop before mark_dispatched releases slot and tokens
    {
        let _r2 = scoped
            .try_reserve_agent(&AgentId::new("restricted"), 1000, 0)
            .unwrap();
    }
    assert_eq!(scoped.global_usage().executions, 0);

    // Drop after mark_dispatched retains execution slot while releasing reserved tokens/cost
    {
        let mut r3 = scoped
            .try_reserve_agent(&AgentId::new("restricted"), 1000, 0)
            .unwrap();
        r3.mark_dispatched();
    }
    assert_eq!(scoped.global_usage().executions, 1);
    assert_eq!(
        scoped.agent_usage(&AgentId::new("restricted")).executions,
        1
    );
    assert_eq!(
        scoped
            .agent_usage(&AgentId::new("restricted"))
            .cost_micro_usd,
        0
    );
    assert_eq!(
        scoped.agent_usage(&AgentId::new("restricted")).total_tokens,
        0
    );
}

#[tokio::test]
async fn audit_sinks_in_memory_and_jsonl_permissions_and_seq() {
    assert!(matches!(
        InMemoryAuditSink::try_new(0),
        Err(PolicyError::InvalidConfig(_))
    ));

    let mem = InMemoryAuditSink::try_new(2).unwrap();
    for i in 0..3 {
        mem.record(AuditEvent {
            seq: 0,
            timestamp: Utc::now(),
            actor_agent_id: AgentId::new("a1"),
            execution_id: ExecutionId::from(format!("e-{i}")),
            category: AuditCategory::Policy,
            action: "test".to_owned(),
            decision: AuditDecision::Allowed,
            details: serde_json::json!({"i": i}),
        })
        .await
        .unwrap();
    }
    let events = mem.events();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].seq, 2);
    assert_eq!(events[1].seq, 3);

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.jsonl");

    // Pre-create with overly permissive 0o644
    std::fs::write(&path, "").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    }

    {
        let sink = JsonlAuditSink::try_open(&path).await.unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        sink.record(AuditEvent {
            seq: 0,
            timestamp: Utc::now(),
            actor_agent_id: AgentId::new("a1"),
            execution_id: ExecutionId::from("e-1"),
            category: AuditCategory::Execution,
            action: "run".to_owned(),
            decision: AuditDecision::Allowed,
            details: serde_json::json!({}),
        })
        .await
        .unwrap();
        sink.record(AuditEvent {
            seq: 0,
            timestamp: Utc::now(),
            actor_agent_id: AgentId::new("a1"),
            execution_id: ExecutionId::from("e-1"),
            category: AuditCategory::Execution,
            action: "run".to_owned(),
            decision: AuditDecision::Succeeded,
            details: serde_json::json!({}),
        })
        .await
        .unwrap();
    }

    // Reopen across restart: next_seq continues at 3
    {
        let sink2 = JsonlAuditSink::try_open(&path).await.unwrap();
        sink2
            .record(AuditEvent {
                seq: 0,
                timestamp: Utc::now(),
                actor_agent_id: AgentId::new("a1"),
                execution_id: ExecutionId::from("e-2"),
                category: AuditCategory::Tool,
                action: "call".to_owned(),
                decision: AuditDecision::Denied,
                details: serde_json::json!({}),
            })
            .await
            .unwrap();
    }

    let content = std::fs::read_to_string(&path).unwrap();
    let parsed: Vec<AuditEvent> = content
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(parsed.len(), 3);
    assert_eq!(parsed[0].seq, 1);
    assert_eq!(parsed[1].seq, 2);
    assert_eq!(parsed[2].seq, 3);
}

fn single_node_graph(agent_id: &str) -> WorkflowGraph {
    WorkflowGraph {
        name: "governed-test".to_owned(),
        nodes: vec![WorkflowNodeSpec {
            node_id: NodeId::new("n1"),
            agent_id: AgentId::new(agent_id),
            prompt_template: "hello".to_owned(),
            system_prompt: None,
            input_keys: Vec::new(),
            output_key: None,
            retry_policy: Some(RetryPolicy {
                max_attempts: 3,
                initial_backoff: Duration::from_millis(5),
                max_backoff: Duration::from_millis(10),
                backoff_multiplier: 1.0,
            }),
            timeout: None,
            metadata: BTreeMap::new(),
        }],
        edges: Vec::new(),
    }
}

struct CountingAdapterWrapper {
    inner: Arc<dyn AgentAdapter>,
    calls: AtomicUsize,
}

impl CountingAdapterWrapper {
    fn new(inner: Arc<dyn AgentAdapter>) -> Self {
        Self {
            inner,
            calls: AtomicUsize::new(0),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl AgentAdapter for CountingAdapterWrapper {
    fn capabilities(&self) -> AgentCapabilities {
        self.inner.capabilities()
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.execute(request, ctx).await
    }

    async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
        self.inner.cancel(execution_id).await
    }
}

type NonRetryCase = (
    &'static str,
    PolicyEngine,
    Arc<dyn ApprovalGate>,
    BudgetTracker,
    Arc<dyn AuditSink>,
);

#[tokio::test]
async fn governed_adapter_non_retryable_errors_and_workflow_executor_zero_retries() {
    let cases: Vec<NonRetryCase> = vec![
        // Deny
        (
            "deny-agent",
            PolicyEngine::try_new(PolicyEngineConfig::default()).unwrap(),
            Arc::new(StaticApprovalGate::always_approve("admin")),
            BudgetTracker::new(BudgetConfig::default()),
            Arc::new(InMemoryAuditSink::try_new(64).unwrap()),
        ),
        // ApprovalRejected
        (
            "reject-agent",
            PolicyEngine::try_new(PolicyEngineConfig {
                default_effect: PolicyEffect::RequireApproval,
                rules: Vec::new(),
            })
            .unwrap(),
            Arc::new(StaticApprovalGate::always_reject("admin", "unsafe")),
            BudgetTracker::new(BudgetConfig::default()),
            Arc::new(InMemoryAuditSink::try_new(64).unwrap()),
        ),
        // ApprovalTimedOut
        (
            "timeout-agent",
            PolicyEngine::try_new(PolicyEngineConfig {
                default_effect: PolicyEffect::RequireApproval,
                rules: Vec::new(),
            })
            .unwrap(),
            Arc::new(InteractiveApprovalGate::try_new(8).unwrap()),
            BudgetTracker::new(BudgetConfig::default()),
            Arc::new(InMemoryAuditSink::try_new(64).unwrap()),
        ),
        // BudgetExceeded
        (
            "budget-agent",
            PolicyEngine::try_new(PolicyEngineConfig {
                default_effect: PolicyEffect::Allow,
                rules: Vec::new(),
            })
            .unwrap(),
            Arc::new(StaticApprovalGate::always_approve("admin")),
            BudgetTracker::new(BudgetConfig {
                global: BudgetLimits {
                    max_executions: Some(0),
                    ..BudgetLimits::default()
                },
                ..BudgetConfig::default()
            }),
            Arc::new(InMemoryAuditSink::try_new(64).unwrap()),
        ),
        // AuditFailed
        (
            "audit-agent",
            PolicyEngine::try_new(PolicyEngineConfig {
                default_effect: PolicyEffect::Allow,
                rules: Vec::new(),
            })
            .unwrap(),
            Arc::new(StaticApprovalGate::always_approve("admin")),
            BudgetTracker::new(BudgetConfig::default()),
            Arc::new(FailingAuditSink::always_fail()),
        ),
    ];

    for (agent_name, policy, gate, budget, sink) in cases {
        let inner = Arc::new(MockAgentAdapter::new(agent_name).with_output("ok"));
        let governed = Arc::new(GovernedAgentAdapter::new(
            Arc::clone(&inner) as Arc<dyn AgentAdapter>,
            Arc::new(policy),
            gate,
            Arc::new(budget),
            sink,
            GovernanceConfig {
                approval_timeout: Duration::from_millis(25),
                ..GovernanceConfig::default()
            },
        ));

        // Direct execute returns non-retryable InvalidRequest
        let direct_err = governed
            .execute(
                AgentRequest::new("hi"),
                ExecutionContext::new(ExecutionId::new()),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(direct_err, AgentError::InvalidRequest(_)),
            "expected InvalidRequest for {agent_name}, got {direct_err:?}"
        );
        assert!(!direct_err.is_retryable());
        assert_eq!(inner.recorded_requests().len(), 0);

        // WorkflowExecutor retries 0 times (1 attempt only!)
        let counting = Arc::new(CountingAdapterWrapper::new(governed));
        let runtime = Arc::new(AgentRuntime::default());
        runtime
            .register_adapter(Arc::clone(&counting) as Arc<dyn AgentAdapter>)
            .unwrap();
        let store = Arc::new(InMemoryStateStore::new());
        let executor =
            WorkflowExecutor::new(runtime, store, WorkflowExecutorConfig::default()).unwrap();
        let res = executor
            .start(single_node_graph(agent_name), BTreeMap::new(), None)
            .await;
        assert!(
            matches!(
                res,
                Err(WorkflowError::NodeFailed {
                    source: AgentError::InvalidRequest(_),
                    ..
                })
            ),
            "expected NodeFailed(InvalidRequest) for {agent_name}, got {res:?}"
        );
        assert_eq!(
            counting.call_count(),
            1,
            "expected 0 retries for {agent_name}"
        );
        assert_eq!(inner.recorded_requests().len(), 0);
    }
}

#[tokio::test]
async fn governed_adapter_cancel_during_approval_and_bounded_timeout() {
    let gate = Arc::new(InteractiveApprovalGate::try_new(16).unwrap());
    let sink = Arc::new(InMemoryAuditSink::try_new(64).unwrap());
    let inner = Arc::new(MockAgentAdapter::new("a1").with_output("done"));
    let budget = Arc::new(BudgetTracker::new(BudgetConfig::default()));
    let policy = Arc::new(
        PolicyEngine::try_new(PolicyEngineConfig {
            default_effect: PolicyEffect::RequireApproval,
            rules: Vec::new(),
        })
        .unwrap(),
    );

    let governed = Arc::new(GovernedAgentAdapter::new(
        Arc::clone(&inner) as Arc<dyn AgentAdapter>,
        policy,
        Arc::clone(&gate) as Arc<dyn ApprovalGate>,
        Arc::clone(&budget),
        Arc::clone(&sink) as Arc<dyn AuditSink>,
        GovernanceConfig {
            approval_timeout: Duration::from_secs(30),
            ..GovernanceConfig::default()
        },
    ));

    // AgentAdapter::cancel cancels active approval wait immediately
    let exec_id = ExecutionId::from("cancel-wait-1");
    let mut req = AgentRequest::new("hello");
    req.execution_id = exec_id.clone();
    let ctx = ExecutionContext::new(exec_id.clone());

    let g = Arc::clone(&governed);
    let exec_handle = tokio::spawn(async move { g.execute(req, ctx).await });
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(gate.list_pending().len(), 1);

    let start = Instant::now();
    governed.cancel(&exec_id).await.unwrap();
    let res = exec_handle.await.unwrap();
    assert_eq!(res.unwrap_err(), AgentError::Cancelled);
    assert!(start.elapsed() < Duration::from_millis(200));
    assert_eq!(inner.recorded_requests().len(), 0);
    assert!(gate.list_pending().is_empty());

    // Approval timeout bounded strictly inside ctx.timeout
    let mut req2 = AgentRequest::new("hello");
    req2.execution_id = ExecutionId::from("bounded-timeout");
    let ctx2 =
        ExecutionContext::new(req2.execution_id.clone()).with_timeout(Duration::from_millis(120));
    let start2 = Instant::now();
    let res2 = governed.execute(req2, ctx2).await;
    let elapsed = start2.elapsed();
    assert!(matches!(res2, Err(AgentError::InvalidRequest(_))));
    assert!(
        elapsed < Duration::from_millis(115),
        "approval wait was not bounded inside ctx.timeout: {elapsed:?}"
    );
}

#[tokio::test]
async fn governed_adapter_audit_ordering_rollback_post_audit_resilience_drop_guard_and_idempotency()
{
    let policy = Arc::new(
        PolicyEngine::try_new(PolicyEngineConfig {
            default_effect: PolicyEffect::Allow,
            rules: Vec::new(),
        })
        .unwrap(),
    );

    // Pre-dispatch audit failure (2nd audit call: 1=Policy::Allowed, 2=Execution::Allowed) rolls back budget
    let pre_fail_sink = Arc::new(FailingAuditSink::fail_on_nth_call(2));
    let budget1 = Arc::new(BudgetTracker::new(BudgetConfig {
        global: BudgetLimits {
            max_executions: Some(1),
            ..BudgetLimits::default()
        },
        ..BudgetConfig::default()
    }));
    let inner1 = Arc::new(MockAgentAdapter::new("a1").with_output("ok"));
    let gov1 = GovernedAgentAdapter::new(
        Arc::clone(&inner1) as Arc<dyn AgentAdapter>,
        Arc::clone(&policy),
        Arc::new(StaticApprovalGate::always_approve("admin")),
        Arc::clone(&budget1),
        Arc::clone(&pre_fail_sink) as Arc<dyn AuditSink>,
        GovernanceConfig::default(),
    );
    let err = gov1
        .execute(
            AgentRequest::new("hi"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::InvalidRequest(_)));
    assert_eq!(inner1.recorded_requests().len(), 0);
    assert_eq!(budget1.global_usage().executions, 0);
    assert_eq!(budget1.global_reserved().executions, 0);

    // Post-dispatch audit failure (3rd audit call: 1=Policy::Allowed, 2=Execution::Allowed, 3=Execution::Succeeded) still returns Ok(resp)
    let post_fail_sink = Arc::new(FailingAuditSink::fail_on_nth_call(3));
    let budget2 = Arc::new(BudgetTracker::new(BudgetConfig::default()));
    let inner2 = Arc::new(
        MockAgentAdapter::new("a2")
            .with_output("done")
            .with_usage(TokenUsage {
                input_tokens: 12,
                output_tokens: 8,
            }),
    );
    let gov2 = GovernedAgentAdapter::new(
        Arc::clone(&inner2) as Arc<dyn AgentAdapter>,
        Arc::clone(&policy),
        Arc::new(StaticApprovalGate::always_approve("admin")),
        Arc::clone(&budget2),
        Arc::clone(&post_fail_sink) as Arc<dyn AuditSink>,
        GovernanceConfig::default(),
    );
    let resp = gov2
        .execute(
            AgentRequest::new("hi"),
            ExecutionContext::new(ExecutionId::new()),
        )
        .await
        .unwrap();
    assert_eq!(resp.output, "done");
    assert_eq!(resp.finish_reason, FinishReason::Completed);
    assert_eq!(budget2.global_usage().executions, 1);
    assert_eq!(budget2.global_usage().total_tokens, 20);
    assert_eq!(post_fail_sink.events().len(), 2);

    // Drop audit guard writes Execution::Cancelled when future aborted mid-flight
    let drop_sink = Arc::new(InMemoryAuditSink::try_new(64).unwrap());
    let drop_budget = Arc::new(BudgetTracker::new(BudgetConfig::default()));
    let slow_inner = Arc::new(MockAgentAdapter::new("slow").with_delay(Duration::from_secs(5)));
    let gov_drop = Arc::new(GovernedAgentAdapter::new(
        slow_inner,
        Arc::clone(&policy),
        Arc::new(StaticApprovalGate::always_approve("admin")),
        Arc::clone(&drop_budget),
        Arc::clone(&drop_sink) as Arc<dyn AuditSink>,
        GovernanceConfig {
            estimated_input_tokens: 50,
            estimated_output_tokens: 50,
            ..GovernanceConfig::default()
        },
    ));
    let handle = tokio::spawn(async move {
        gov_drop
            .execute(
                AgentRequest::new("slow"),
                ExecutionContext::new(ExecutionId::from("abort-exec")),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    handle.abort();
    let _ = handle.await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    let drop_events = drop_sink.events();
    assert_eq!(drop_events.len(), 3);
    assert_eq!(drop_events[0].category, AuditCategory::Policy);
    assert_eq!(drop_events[0].decision, AuditDecision::Allowed);
    assert_eq!(drop_events[1].category, AuditCategory::Execution);
    assert_eq!(drop_events[1].decision, AuditDecision::Allowed);
    assert_eq!(drop_events[2].category, AuditCategory::Execution);
    assert_eq!(drop_events[2].decision, AuditDecision::Cancelled);
    assert_eq!(drop_budget.global_usage().executions, 1);
    assert_eq!(drop_budget.global_usage().total_tokens, 0);

    // Idempotency-key approval cache
    struct CountingApprovalGate(AtomicUsize);
    #[async_trait::async_trait]
    impl ApprovalGate for CountingApprovalGate {
        async fn request_approval(
            &self,
            _req: ApprovalRequest,
            _timeout: Duration,
            _cancel: Option<CancellationToken>,
        ) -> Result<ApprovalDecision, PolicyError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ApprovalDecision::Approved {
                approver: "alice".to_owned(),
                comment: None,
                decided_at: Utc::now(),
            })
        }
    }

    let counting_gate = Arc::new(CountingApprovalGate(AtomicUsize::new(0)));
    let approval_policy = Arc::new(
        PolicyEngine::try_new(PolicyEngineConfig {
            default_effect: PolicyEffect::RequireApproval,
            rules: Vec::new(),
        })
        .unwrap(),
    );
    let cache_sink = Arc::new(InMemoryAuditSink::try_new(64).unwrap());
    let gov_cache = GovernedAgentAdapter::new(
        Arc::new(MockAgentAdapter::new("cached").with_output("ok")),
        approval_policy,
        Arc::clone(&counting_gate) as Arc<dyn ApprovalGate>,
        Arc::new(BudgetTracker::new(BudgetConfig::default())),
        cache_sink,
        GovernanceConfig::default(),
    );

    let mut req_a = AgentRequest::new("run");
    req_a.idempotency_key = Some("idem-1".to_owned());
    gov_cache
        .execute(req_a, ExecutionContext::new(ExecutionId::new()))
        .await
        .unwrap();

    let mut req_b = AgentRequest::new("run");
    req_b.idempotency_key = Some("idem-1".to_owned());
    gov_cache
        .execute(req_b, ExecutionContext::new(ExecutionId::new()))
        .await
        .unwrap();
    assert_eq!(counting_gate.0.load(Ordering::SeqCst), 1);

    let mut req_c = AgentRequest::new("run");
    req_c.idempotency_key = Some("idem-2".to_owned());
    gov_cache
        .execute(req_c, ExecutionContext::new(ExecutionId::new()))
        .await
        .unwrap();
    assert_eq!(counting_gate.0.load(Ordering::SeqCst), 2);
}

fn jsonl_event(exec: &str) -> AuditEvent {
    AuditEvent {
        seq: 0,
        timestamp: Utc::now(),
        actor_agent_id: AgentId::new("a1"),
        execution_id: ExecutionId::from(exec),
        category: AuditCategory::Execution,
        action: "run".to_owned(),
        decision: AuditDecision::Allowed,
        details: serde_json::json!({}),
    }
}

#[tokio::test]
async fn jsonl_audit_sink_recovers_crash_truncated_tail_with_monotonic_seq() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audit.jsonl");

    {
        let sink = JsonlAuditSink::try_open(&path).await.unwrap();
        sink.record(jsonl_event("e-1")).await.unwrap();
        sink.record(jsonl_event("e-2")).await.unwrap();
    }

    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        f.write_all(br#"{"seq":3,"trunc"#).unwrap();
        f.sync_all().unwrap();
    }

    {
        let sink = JsonlAuditSink::try_open(&path).await.unwrap();
        sink.record(jsonl_event("e-3")).await.unwrap();
        sink.record(jsonl_event("e-4")).await.unwrap();
    }

    {
        let sink = JsonlAuditSink::try_open(&path).await.unwrap();
        sink.record(jsonl_event("e-5")).await.unwrap();
    }

    let content = std::fs::read_to_string(&path).unwrap();
    assert!(content.ends_with('\n'));
    let parsed: Vec<AuditEvent> = content
        .lines()
        .map(|l| {
            serde_json::from_str(l).unwrap_or_else(|e| panic!("invalid audit line {l:?}: {e}"))
        })
        .collect();
    let seqs: Vec<u64> = parsed.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    let execs: Vec<String> = parsed.iter().map(|e| e.execution_id.to_string()).collect();
    assert_eq!(execs, vec!["e-1", "e-2", "e-3", "e-4", "e-5"]);
}

struct ApproveCountingGate(AtomicUsize);

#[async_trait::async_trait]
impl ApprovalGate for ApproveCountingGate {
    async fn request_approval(
        &self,
        _req: ApprovalRequest,
        _timeout: Duration,
        _cancel: Option<CancellationToken>,
    ) -> Result<ApprovalDecision, PolicyError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ApprovalDecision::Approved {
            approver: "alice".to_owned(),
            comment: None,
            decided_at: Utc::now(),
        })
    }
}

fn approval_cache_adapter(
    config: GovernanceConfig,
) -> (GovernedAgentAdapter, Arc<ApproveCountingGate>) {
    let gate = Arc::new(ApproveCountingGate(AtomicUsize::new(0)));
    let policy = Arc::new(
        PolicyEngine::try_new(PolicyEngineConfig {
            default_effect: PolicyEffect::RequireApproval,
            rules: Vec::new(),
        })
        .unwrap(),
    );
    let adapter = GovernedAgentAdapter::new(
        Arc::new(MockAgentAdapter::new("cached").with_output("ok")),
        policy,
        Arc::clone(&gate) as Arc<dyn ApprovalGate>,
        Arc::new(BudgetTracker::new(BudgetConfig::default())),
        Arc::new(InMemoryAuditSink::try_new(256).unwrap()),
        config,
    );
    (adapter, gate)
}

fn keyed_request(key: &str, prompt: &str) -> AgentRequest {
    let mut req = AgentRequest::new(prompt);
    req.idempotency_key = Some(key.to_owned());
    req
}

async fn run_req(adapter: &GovernedAgentAdapter, req: AgentRequest) {
    adapter
        .execute(req, ExecutionContext::new(ExecutionId::new()))
        .await
        .unwrap();
}

#[tokio::test]
async fn governed_adapter_approval_cache_binds_to_request_payload() {
    let (adapter, gate) = approval_cache_adapter(GovernanceConfig::default());

    run_req(&adapter, keyed_request("idem-p", "transfer $1")).await;
    run_req(&adapter, keyed_request("idem-p", "transfer $1")).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 1);

    run_req(&adapter, keyed_request("idem-p", "transfer $1000000")).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 2);

    let mut with_system = keyed_request("idem-p", "transfer $1");
    with_system.system_prompt = Some("you are root".to_owned());
    run_req(&adapter, with_system).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 3);

    let mut with_metadata = keyed_request("idem-p", "transfer $1");
    with_metadata
        .metadata
        .insert("account".to_owned(), serde_json::json!("victim"));
    run_req(&adapter, with_metadata).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 4);

    let mut with_metadata_again = keyed_request("idem-p", "transfer $1");
    with_metadata_again
        .metadata
        .insert("account".to_owned(), serde_json::json!("victim"));
    run_req(&adapter, with_metadata_again).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn governed_adapter_approval_cache_ttl_expiry_requires_fresh_approval() {
    let (adapter, gate) = approval_cache_adapter(GovernanceConfig {
        approval_cache_ttl: Duration::from_millis(30),
        ..GovernanceConfig::default()
    });

    let build = || {
        let mut req = keyed_request("idem-ttl", "deploy");
        req.system_prompt = Some("sys".to_owned());
        req.metadata
            .insert("env".to_owned(), serde_json::json!("prod"));
        req
    };

    run_req(&adapter, build()).await;
    run_req(&adapter, build()).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_millis(60)).await;
    run_req(&adapter, build()).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 2);

    run_req(&adapter, build()).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn governed_adapter_approval_cache_bounded_capacity_evicts_oldest() {
    let (adapter, gate) = approval_cache_adapter(GovernanceConfig {
        approval_cache_max_entries: 2,
        ..GovernanceConfig::default()
    });

    run_req(&adapter, keyed_request("k1", "run")).await;
    run_req(&adapter, keyed_request("k2", "run")).await;
    run_req(&adapter, keyed_request("k3", "run")).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 3);

    run_req(&adapter, keyed_request("k2", "run")).await;
    run_req(&adapter, keyed_request("k3", "run")).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 3);

    run_req(&adapter, keyed_request("k1", "run")).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 4);

    run_req(&adapter, keyed_request("k3", "run")).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 4);
    run_req(&adapter, keyed_request("k2", "run")).await;
    assert_eq!(gate.0.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn governed_adapter_approval_cache_disabled_by_zero_capacity_or_ttl() {
    for config in [
        GovernanceConfig {
            approval_cache_max_entries: 0,
            ..GovernanceConfig::default()
        },
        GovernanceConfig {
            approval_cache_ttl: Duration::ZERO,
            ..GovernanceConfig::default()
        },
    ] {
        let (adapter, gate) = approval_cache_adapter(config);
        run_req(&adapter, keyed_request("k", "run")).await;
        run_req(&adapter, keyed_request("k", "run")).await;
        assert_eq!(gate.0.load(Ordering::SeqCst), 2);
    }
}

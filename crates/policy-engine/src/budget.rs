use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use agent_core::{AgentId, TokenUsage};
use serde::{Deserialize, Serialize};

use crate::error::PolicyError;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetLimits {
    pub max_executions: Option<u64>,
    pub max_tool_calls: Option<u64>,
    pub max_input_tokens: Option<u64>,
    pub max_output_tokens: Option<u64>,
    pub max_total_tokens: Option<u64>,
    pub max_cost_micro_usd: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostModel {
    pub input_micro_usd_per_1k: u64,
    pub output_micro_usd_per_1k: u64,
}

impl CostModel {
    pub fn compute_cost_micro_usd(
        &self,
        input_tokens: u64,
        output_tokens: u64,
    ) -> Result<u64, PolicyError> {
        let input_cost =
            (u128::from(input_tokens) * u128::from(self.input_micro_usd_per_1k)).div_ceil(1000);
        let output_cost =
            (u128::from(output_tokens) * u128::from(self.output_micro_usd_per_1k)).div_ceil(1000);
        let total = input_cost
            .checked_add(output_cost)
            .ok_or_else(|| PolicyError::BudgetExceeded("cost overflow".into()))?;
        u64::try_from(total).map_err(|_| PolicyError::BudgetExceeded("cost overflow".into()))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BudgetConfig {
    pub global: BudgetLimits,
    pub per_agent: HashMap<AgentId, BudgetLimits>,
    pub global_cost_model: CostModel,
    pub agent_cost_models: HashMap<AgentId, CostModel>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetUsage {
    pub executions: u64,
    pub tool_calls: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub cost_micro_usd: u64,
}

#[derive(Clone, Debug, Default)]
struct ScopeAccounting {
    committed: BudgetUsage,
    reserved: BudgetUsage,
}

impl ScopeAccounting {
    fn add_reserved(&mut self, is_tool: bool, input: u64, output: u64, total: u64, cost: u64) {
        if is_tool {
            self.reserved.tool_calls = self.reserved.tool_calls.saturating_add(1);
        } else {
            self.reserved.executions = self.reserved.executions.saturating_add(1);
        }
        self.reserved.input_tokens = self.reserved.input_tokens.saturating_add(input);
        self.reserved.output_tokens = self.reserved.output_tokens.saturating_add(output);
        self.reserved.total_tokens = self.reserved.total_tokens.saturating_add(total);
        self.reserved.cost_micro_usd = self.reserved.cost_micro_usd.saturating_add(cost);
    }

    fn sub_reserved(&mut self, is_tool: bool, input: u64, output: u64, total: u64, cost: u64) {
        if is_tool {
            self.reserved.tool_calls = self.reserved.tool_calls.saturating_sub(1);
        } else {
            self.reserved.executions = self.reserved.executions.saturating_sub(1);
        }
        self.reserved.input_tokens = self.reserved.input_tokens.saturating_sub(input);
        self.reserved.output_tokens = self.reserved.output_tokens.saturating_sub(output);
        self.reserved.total_tokens = self.reserved.total_tokens.saturating_sub(total);
        self.reserved.cost_micro_usd = self.reserved.cost_micro_usd.saturating_sub(cost);
    }

    fn add_committed(&mut self, is_tool: bool, input: u64, output: u64, total: u64, cost: u64) {
        if is_tool {
            self.committed.tool_calls = self.committed.tool_calls.saturating_add(1);
        } else {
            self.committed.executions = self.committed.executions.saturating_add(1);
        }
        self.committed.input_tokens = self.committed.input_tokens.saturating_add(input);
        self.committed.output_tokens = self.committed.output_tokens.saturating_add(output);
        self.committed.total_tokens = self.committed.total_tokens.saturating_add(total);
        self.committed.cost_micro_usd = self.committed.cost_micro_usd.saturating_add(cost);
    }
}

struct BudgetState {
    config: BudgetConfig,
    global: ScopeAccounting,
    per_agent: HashMap<AgentId, ScopeAccounting>,
}

#[derive(Clone)]
pub struct BudgetTracker {
    state: Arc<Mutex<BudgetState>>,
}

impl std::fmt::Debug for BudgetTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = lock_mutex(&self.state);
        f.debug_struct("BudgetTracker")
            .field("global_committed", &state.global.committed)
            .field("global_reserved", &state.global.reserved)
            .finish()
    }
}

impl Default for BudgetTracker {
    fn default() -> Self {
        Self::new(BudgetConfig::default())
    }
}

impl BudgetTracker {
    pub fn new(config: BudgetConfig) -> Self {
        Self {
            state: Arc::new(Mutex::new(BudgetState {
                config,
                global: ScopeAccounting::default(),
                per_agent: HashMap::new(),
            })),
        }
    }

    pub fn try_reserve_agent(
        &self,
        agent_id: &AgentId,
        est_input: u64,
        est_output: u64,
    ) -> Result<BudgetReservation, PolicyError> {
        self.try_reserve_inner(agent_id, false, est_input, est_output)
    }

    pub fn try_reserve_tool(
        &self,
        agent_id: &AgentId,
        est_tool_tokens: u64,
    ) -> Result<BudgetReservation, PolicyError> {
        self.try_reserve_inner(agent_id, true, est_tool_tokens, 0)
    }

    pub fn global_usage(&self) -> BudgetUsage {
        lock_mutex(&self.state).global.committed
    }

    pub fn global_reserved(&self) -> BudgetUsage {
        lock_mutex(&self.state).global.reserved
    }

    pub fn agent_usage(&self, agent_id: &AgentId) -> BudgetUsage {
        lock_mutex(&self.state)
            .per_agent
            .get(agent_id)
            .map(|s| s.committed)
            .unwrap_or_default()
    }

    pub fn agent_reserved(&self, agent_id: &AgentId) -> BudgetUsage {
        lock_mutex(&self.state)
            .per_agent
            .get(agent_id)
            .map(|s| s.reserved)
            .unwrap_or_default()
    }

    fn try_reserve_inner(
        &self,
        agent_id: &AgentId,
        is_tool: bool,
        est_input: u64,
        est_output: u64,
    ) -> Result<BudgetReservation, PolicyError> {
        let est_total = est_input
            .checked_add(est_output)
            .ok_or_else(|| PolicyError::BudgetExceeded("estimated token overflow".into()))?;

        let mut state = lock_mutex(&self.state);
        let global_cost = state
            .config
            .global_cost_model
            .compute_cost_micro_usd(est_input, est_output)?;
        let agent_cost_model = state
            .config
            .agent_cost_models
            .get(agent_id)
            .copied()
            .unwrap_or(state.config.global_cost_model);
        let agent_cost = agent_cost_model.compute_cost_micro_usd(est_input, est_output)?;

        check_scope_limits(
            "global",
            &state.global,
            &state.config.global,
            is_tool,
            est_input,
            est_output,
            est_total,
            global_cost,
        )?;

        if let Some(agent_limits) = state.config.per_agent.get(agent_id) {
            let default_scope = ScopeAccounting::default();
            let agent_scope = state.per_agent.get(agent_id).unwrap_or(&default_scope);
            check_scope_limits(
                agent_id.as_str(),
                agent_scope,
                agent_limits,
                is_tool,
                est_input,
                est_output,
                est_total,
                agent_cost,
            )?;
        }

        state
            .global
            .add_reserved(is_tool, est_input, est_output, est_total, global_cost);
        state
            .per_agent
            .entry(agent_id.clone())
            .or_default()
            .add_reserved(is_tool, est_input, est_output, est_total, agent_cost);

        Ok(BudgetReservation {
            state: Arc::clone(&self.state),
            agent_id: agent_id.clone(),
            is_tool,
            reserved_input: est_input,
            reserved_output: est_output,
            reserved_total: est_total,
            global_reserved_cost: global_cost,
            agent_reserved_cost: agent_cost,
            dispatched: false,
            settled: false,
        })
    }
}

pub struct BudgetReservation {
    state: Arc<Mutex<BudgetState>>,
    agent_id: AgentId,
    is_tool: bool,
    reserved_input: u64,
    reserved_output: u64,
    reserved_total: u64,
    global_reserved_cost: u64,
    agent_reserved_cost: u64,
    dispatched: bool,
    settled: bool,
}

impl std::fmt::Debug for BudgetReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BudgetReservation")
            .field("agent_id", &self.agent_id)
            .field("is_tool", &self.is_tool)
            .field("reserved_total", &self.reserved_total)
            .field("dispatched", &self.dispatched)
            .field("settled", &self.settled)
            .finish()
    }
}

impl BudgetReservation {
    pub fn mark_dispatched(&mut self) {
        self.dispatched = true;
    }

    pub fn commit(mut self, actual: Option<TokenUsage>) {
        if self.settled {
            return;
        }
        self.settled = true;

        let (act_in, act_out) = match actual {
            Some(u) => (u.input_tokens, u.output_tokens),
            None => (0, 0),
        };
        let act_total = act_in.saturating_add(act_out);

        let mut state = lock_mutex(&self.state);
        let global_cost = state
            .config
            .global_cost_model
            .compute_cost_micro_usd(act_in, act_out)
            .unwrap_or(u64::MAX);
        let agent_cost_model = state
            .config
            .agent_cost_models
            .get(&self.agent_id)
            .copied()
            .unwrap_or(state.config.global_cost_model);
        let agent_cost = agent_cost_model
            .compute_cost_micro_usd(act_in, act_out)
            .unwrap_or(u64::MAX);

        state.global.sub_reserved(
            self.is_tool,
            self.reserved_input,
            self.reserved_output,
            self.reserved_total,
            self.global_reserved_cost,
        );
        state
            .global
            .add_committed(self.is_tool, act_in, act_out, act_total, global_cost);

        let agent_scope = state.per_agent.entry(self.agent_id.clone()).or_default();
        agent_scope.sub_reserved(
            self.is_tool,
            self.reserved_input,
            self.reserved_output,
            self.reserved_total,
            self.agent_reserved_cost,
        );
        agent_scope.add_committed(self.is_tool, act_in, act_out, act_total, agent_cost);
    }

    pub fn rollback(mut self) {
        if self.settled {
            return;
        }
        self.settled = true;

        let mut state = lock_mutex(&self.state);
        state.global.sub_reserved(
            self.is_tool,
            self.reserved_input,
            self.reserved_output,
            self.reserved_total,
            self.global_reserved_cost,
        );
        if let Some(agent_scope) = state.per_agent.get_mut(&self.agent_id) {
            agent_scope.sub_reserved(
                self.is_tool,
                self.reserved_input,
                self.reserved_output,
                self.reserved_total,
                self.agent_reserved_cost,
            );
        }
    }
}

impl Drop for BudgetReservation {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;

        let mut state = lock_mutex(&self.state);
        state.global.sub_reserved(
            self.is_tool,
            self.reserved_input,
            self.reserved_output,
            self.reserved_total,
            self.global_reserved_cost,
        );
        if self.dispatched {
            state.global.add_committed(self.is_tool, 0, 0, 0, 0);
        }

        let agent_scope = state.per_agent.entry(self.agent_id.clone()).or_default();
        agent_scope.sub_reserved(
            self.is_tool,
            self.reserved_input,
            self.reserved_output,
            self.reserved_total,
            self.agent_reserved_cost,
        );
        if self.dispatched {
            agent_scope.add_committed(self.is_tool, 0, 0, 0, 0);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn check_scope_limits(
    scope_name: &str,
    scope: &ScopeAccounting,
    limits: &BudgetLimits,
    is_tool: bool,
    est_in: u64,
    est_out: u64,
    est_total: u64,
    est_cost: u64,
) -> Result<(), PolicyError> {
    if is_tool {
        if let Some(max_calls) = limits.max_tool_calls {
            let next = scope
                .committed
                .tool_calls
                .checked_add(scope.reserved.tool_calls)
                .and_then(|v| v.checked_add(1))
                .ok_or_else(|| {
                    PolicyError::BudgetExceeded(format!("{scope_name}: tool call count overflow"))
                })?;
            if next > max_calls {
                return Err(PolicyError::BudgetExceeded(format!(
                    "{scope_name}: max_tool_calls ({max_calls}) exceeded"
                )));
            }
        }
    } else if let Some(max_exec) = limits.max_executions {
        let next = scope
            .committed
            .executions
            .checked_add(scope.reserved.executions)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(|| {
                PolicyError::BudgetExceeded(format!("{scope_name}: execution count overflow"))
            })?;
        if next > max_exec {
            return Err(PolicyError::BudgetExceeded(format!(
                "{scope_name}: max_executions ({max_exec}) exceeded"
            )));
        }
    }

    check_resource_cap(
        scope_name,
        "max_input_tokens",
        scope.committed.input_tokens,
        scope.reserved.input_tokens,
        est_in,
        limits.max_input_tokens,
    )?;
    check_resource_cap(
        scope_name,
        "max_output_tokens",
        scope.committed.output_tokens,
        scope.reserved.output_tokens,
        est_out,
        limits.max_output_tokens,
    )?;
    check_resource_cap(
        scope_name,
        "max_total_tokens",
        scope.committed.total_tokens,
        scope.reserved.total_tokens,
        est_total,
        limits.max_total_tokens,
    )?;
    check_resource_cap(
        scope_name,
        "max_cost_micro_usd",
        scope.committed.cost_micro_usd,
        scope.reserved.cost_micro_usd,
        est_cost,
        limits.max_cost_micro_usd,
    )?;

    Ok(())
}

fn check_resource_cap(
    scope_name: &str,
    field: &str,
    committed: u64,
    reserved: u64,
    est: u64,
    limit: Option<u64>,
) -> Result<(), PolicyError> {
    let Some(max) = limit else {
        return Ok(());
    };
    let current = committed
        .checked_add(reserved)
        .ok_or_else(|| PolicyError::BudgetExceeded(format!("{scope_name}: {field} overflow")))?;
    // Strictly below max prevents zero-estimate requests from bypassing an already-exhausted cap.
    if current >= max {
        return Err(PolicyError::BudgetExceeded(format!(
            "{scope_name}: {field} ({max}) reached or exceeded ({current})"
        )));
    }
    let projected = current
        .checked_add(est)
        .ok_or_else(|| PolicyError::BudgetExceeded(format!("{scope_name}: {field} overflow")))?;
    if projected > max {
        return Err(PolicyError::BudgetExceeded(format!(
            "{scope_name}: {field} ({max}) exceeded by estimate ({projected})"
        )));
    }
    Ok(())
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

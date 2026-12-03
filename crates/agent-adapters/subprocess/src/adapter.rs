use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentId, AgentRequest, AgentResponse,
    ExecutionContext, ExecutionId,
};
use tokio_util::sync::CancellationToken;

use crate::parser::UsageParser;
use crate::runner::{CommandRunner, CommandSpec, LocalCommandRunner, DEFAULT_MAX_OUTPUT_BYTES};

pub const DEFAULT_GRACE_PERIOD: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputFormat {
    #[default]
    Plain,
    ClaudeStreamJson,
    AgyJson,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubprocessConfig {
    pub agent_id: AgentId,
    pub name: String,
    pub program: String,
    pub base_args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<PathBuf>,
    pub grace_period: Duration,
    pub pass_prompt_via_stdin: bool,
    pub max_output_bytes: usize,
    pub output_format: OutputFormat,
    pub fail_on_permission_denial: bool,
    pub tags: Vec<String>,
}

impl Default for SubprocessConfig {
    fn default() -> Self {
        Self {
            agent_id: AgentId::new("subprocess"),
            name: "subprocess".to_owned(),
            program: String::new(),
            base_args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            grace_period: DEFAULT_GRACE_PERIOD,
            pass_prompt_via_stdin: false,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            output_format: OutputFormat::Plain,
            fail_on_permission_denial: false,
            tags: Vec::new(),
        }
    }
}

impl SubprocessConfig {
    pub fn new(agent_id: impl Into<AgentId>, program: impl Into<String>) -> Self {
        let agent_id = agent_id.into();
        let name = agent_id.as_str().to_owned();
        Self {
            agent_id,
            name,
            program: program.into(),
            ..Self::default()
        }
    }
}

struct ActiveExecutionGuard {
    active: Arc<Mutex<HashMap<ExecutionId, CancellationToken>>>,
    execution_id: ExecutionId,
}

impl Drop for ActiveExecutionGuard {
    fn drop(&mut self) {
        let mut guard = self.active.lock().unwrap_or_else(|e| e.into_inner());
        guard.remove(&self.execution_id);
    }
}

pub struct SubprocessAdapter {
    config: SubprocessConfig,
    runner: Arc<dyn CommandRunner>,
    parser: Arc<dyn UsageParser>,
    active: Arc<Mutex<HashMap<ExecutionId, CancellationToken>>>,
}

impl fmt::Debug for SubprocessAdapter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubprocessAdapter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl SubprocessAdapter {
    pub fn new(config: SubprocessConfig) -> Self {
        let runner = Arc::new(LocalCommandRunner::with_max_output_bytes(
            config.max_output_bytes,
        ));
        Self::with_runner(config, runner)
    }

    pub fn with_runner(config: SubprocessConfig, runner: Arc<dyn CommandRunner>) -> Self {
        let parser = config.output_format.parser();
        Self {
            config,
            runner,
            parser,
            active: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_parser(mut self, parser: Arc<dyn UsageParser>) -> Self {
        self.parser = parser;
        self
    }

    fn build_spec(&self, request: &AgentRequest, execution_id: &ExecutionId) -> CommandSpec {
        let mut args = self.config.base_args.clone();
        let stdin = if self.config.pass_prompt_via_stdin {
            Some(request.prompt.clone())
        } else {
            args.push(request.prompt.clone());
            None
        };

        let mut env = self.config.env.clone();
        env.insert(
            "AGENT_EXECUTION_ID".to_owned(),
            execution_id.as_str().to_owned(),
        );
        if let Some(idempotency_key) = &request.idempotency_key {
            env.insert("AGENT_IDEMPOTENCY_KEY".to_owned(), idempotency_key.clone());
        }
        if let Some(system_prompt) = &request.system_prompt {
            env.insert("AGENT_SYSTEM_PROMPT".to_owned(), system_prompt.clone());
        }

        CommandSpec {
            program: self.config.program.clone(),
            args,
            env,
            cwd: self.config.cwd.clone(),
            stdin,
        }
    }
}

#[async_trait::async_trait]
impl AgentAdapter for SubprocessAdapter {
    fn capabilities(&self) -> AgentCapabilities {
        AgentCapabilities {
            agent_id: self.config.agent_id.clone(),
            name: self.config.name.clone(),
            supports_streaming: true,
            supports_cancellation: true,
            confirms_remote_cancel: true,
            supports_tools: false,
            tags: self.config.tags.clone(),
            max_concurrency: None,
        }
    }

    async fn execute(
        &self,
        request: AgentRequest,
        ctx: ExecutionContext,
    ) -> Result<AgentResponse, AgentError> {
        let child_token = ctx.cancel_token.child_token();
        {
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            if active.contains_key(&ctx.execution_id) {
                return Err(AgentError::InvalidRequest(
                    "duplicate active execution_id".into(),
                ));
            }
            active.insert(ctx.execution_id.clone(), child_token.clone());
        }
        let _guard = ActiveExecutionGuard {
            active: Arc::clone(&self.active),
            execution_id: ctx.execution_id.clone(),
        };

        let spec = self.build_spec(&request, &ctx.execution_id);
        let runner_ctx = ExecutionContext {
            execution_id: ctx.execution_id.clone(),
            cancel_token: child_token,
            timeout: ctx.timeout,
            event_tx: ctx.event_tx,
        };

        let output = self
            .runner
            .run(spec, runner_ctx, self.config.grace_period)
            .await?;

        if output.exit_code != 0 {
            let reason = self.parser.failure_reason(&output);
            return Err(AgentError::Process(match reason {
                Some(reason) => format!(
                    "exit code {}: {} ({reason})",
                    output.exit_code, output.stderr
                ),
                None => format!("exit code {}: {}", output.exit_code, output.stderr),
            }));
        }

        let response = self.parser.parse(ctx.execution_id, &output)?;
        if self.config.fail_on_permission_denial {
            if let Some(reason) = response
                .metadata
                .get("parse_error")
                .and_then(serde_json::Value::as_str)
            {
                return Err(AgentError::Process(format!(
                    "cannot verify permission denials: {reason}"
                )));
            }
            let denied = response
                .metadata
                .get("permission_denied_count")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            if denied > 0 {
                let tools = response
                    .metadata
                    .get("permission_denied_tools")
                    .and_then(serde_json::Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(serde_json::Value::as_str)
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .unwrap_or_default();
                return Err(AgentError::Process(format!(
                    "agent was denied {denied} tool call(s): {tools}"
                )));
            }
        }
        Ok(response)
    }

    async fn cancel(&self, execution_id: &ExecutionId) -> Result<(), AgentError> {
        let token = {
            let active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            active.get(execution_id).cloned()
        };
        if let Some(token) = token {
            token.cancel();
        }
        Ok(())
    }
}

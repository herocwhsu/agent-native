use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_core::{
    AgentAdapter, AgentCapabilities, AgentError, AgentId, AgentRequest, AgentResponse,
    ExecutionContext, ExecutionId, FinishReason,
};
use tokio_util::sync::CancellationToken;

use crate::runner::{CommandRunner, CommandSpec, LocalCommandRunner, DEFAULT_MAX_OUTPUT_BYTES};
use crate::stream_json;

pub const DEFAULT_GRACE_PERIOD: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputFormat {
    #[default]
    Plain,
    ClaudeStreamJson,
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
        Self {
            config,
            runner,
            active: Arc::new(Mutex::new(HashMap::new())),
        }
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
            let reason = match self.config.output_format {
                OutputFormat::ClaudeStreamJson => {
                    match stream_json::parse_claude_stream_json(ctx.execution_id.clone(), &output) {
                        Err(AgentError::Process(msg)) => Some(msg),
                        _ => None,
                    }
                }
                OutputFormat::Plain => None,
            };
            return Err(AgentError::Process(match reason {
                Some(reason) => format!(
                    "exit code {}: {} ({reason})",
                    output.exit_code, output.stderr
                ),
                None => format!("exit code {}: {}", output.exit_code, output.stderr),
            }));
        }

        match self.config.output_format {
            OutputFormat::Plain => Ok(AgentResponse {
                execution_id: ctx.execution_id,
                output: output.stdout,
                finish_reason: FinishReason::Completed,
                usage: None,
                tool_calls: Vec::new(),
                metadata: BTreeMap::new(),
            }),
            OutputFormat::ClaudeStreamJson => {
                stream_json::parse_claude_stream_json(ctx.execution_id, &output)
            }
        }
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

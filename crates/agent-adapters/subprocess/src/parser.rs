use std::collections::BTreeMap;
use std::sync::Arc;

use agent_core::{AgentError, AgentResponse, ExecutionId, FinishReason};

use crate::agy_json;
use crate::runner::CommandOutput;
use crate::stream_json;

pub trait UsageParser: Send + Sync {
    fn parse(
        &self,
        execution_id: ExecutionId,
        out: &CommandOutput,
    ) -> Result<AgentResponse, AgentError>;

    fn failure_reason(&self, out: &CommandOutput) -> Option<String> {
        match self.parse(ExecutionId::new(), out) {
            Err(AgentError::Process(msg)) => Some(msg),
            _ => None,
        }
    }
}

pub struct PlainText;

impl UsageParser for PlainText {
    fn failure_reason(&self, _out: &CommandOutput) -> Option<String> {
        None
    }

    fn parse(
        &self,
        execution_id: ExecutionId,
        out: &CommandOutput,
    ) -> Result<AgentResponse, AgentError> {
        Ok(AgentResponse {
            execution_id,
            output: out.stdout.clone(),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls: Vec::new(),
            metadata: BTreeMap::new(),
        })
    }
}

pub struct ClaudeStreamJson;

impl UsageParser for ClaudeStreamJson {
    fn parse(
        &self,
        execution_id: ExecutionId,
        out: &CommandOutput,
    ) -> Result<AgentResponse, AgentError> {
        stream_json::parse_claude_stream_json(execution_id, out)
    }
}

pub struct AgyJson;

impl UsageParser for AgyJson {
    fn parse(
        &self,
        execution_id: ExecutionId,
        out: &CommandOutput,
    ) -> Result<AgentResponse, AgentError> {
        agy_json::parse_agy_json(execution_id, out)
    }
}

impl crate::adapter::OutputFormat {
    pub fn parser(self) -> Arc<dyn UsageParser> {
        match self {
            Self::Plain => Arc::new(PlainText),
            Self::ClaudeStreamJson => Arc::new(ClaudeStreamJson),
            Self::AgyJson => Arc::new(AgyJson),
        }
    }
}

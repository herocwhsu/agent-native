use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_adapter_subprocess::{
    CommandOutput, CommandRunner, CommandSpec, OutputFormat, SubprocessAdapter, SubprocessConfig,
    UsageParser,
};
use agent_core::{
    AgentAdapter, AgentError, AgentRequest, AgentResponse, ExecutionContext, ExecutionId,
    FinishReason,
};

struct FakeRunner {
    output: Mutex<Option<CommandOutput>>,
}

#[async_trait::async_trait]
impl CommandRunner for FakeRunner {
    async fn run(
        &self,
        _spec: CommandSpec,
        _ctx: ExecutionContext,
        _grace_period: Duration,
    ) -> Result<CommandOutput, AgentError> {
        Ok(self.output.lock().unwrap().take().unwrap())
    }
}

struct MarkerParser;

impl UsageParser for MarkerParser {
    fn parse(
        &self,
        execution_id: ExecutionId,
        out: &CommandOutput,
    ) -> Result<AgentResponse, AgentError> {
        if out.stdout.contains("boom") {
            return Err(AgentError::Process("marker failure reason".into()));
        }
        Ok(AgentResponse {
            execution_id,
            output: format!("marker:{}", out.stdout),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls: Vec::new(),
            metadata: Default::default(),
        })
    }
}

fn output(stdout: &str, exit_code: i32) -> CommandOutput {
    CommandOutput {
        stdout: stdout.to_owned(),
        stderr: "stderr text".to_owned(),
        exit_code,
        stdout_truncated: false,
        stdout_tail: stdout.to_owned(),
    }
}

fn adapter(out: CommandOutput) -> SubprocessAdapter {
    let config = SubprocessConfig::new("fake", "fake");
    assert_eq!(config.output_format, OutputFormat::Plain);
    SubprocessAdapter::with_runner(
        config,
        Arc::new(FakeRunner {
            output: Mutex::new(Some(out)),
        }),
    )
    .with_parser(Arc::new(MarkerParser))
}

#[tokio::test]
async fn injected_parser_is_used_on_success_not_the_config_enum() {
    let req = AgentRequest::new("p");
    let ctx = ExecutionContext::new(req.execution_id.clone());
    let resp = adapter(output("hello", 0)).execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, "marker:hello");
}

#[tokio::test]
async fn injected_parser_supplies_the_failure_reason_on_non_zero_exit() {
    let req = AgentRequest::new("p");
    let ctx = ExecutionContext::new(req.execution_id.clone());
    let err = adapter(output("boom", 3))
        .execute(req, ctx)
        .await
        .unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected Process error");
    };
    assert!(msg.contains("exit code 3"), "{msg}");
    assert!(msg.contains("marker failure reason"), "{msg}");
}

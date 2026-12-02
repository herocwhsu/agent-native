use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_adapter_subprocess::{
    CommandOutput, CommandRunner, CommandSpec, LocalCommandRunner, OutputFormat, SubprocessAdapter,
    SubprocessConfig,
};
use agent_core::{
    AgentAdapter, AgentError, AgentRequest, ExecutionContext, FinishReason, TokenUsage,
};

struct FakeRunner {
    output: Mutex<Option<CommandOutput>>,
}

impl FakeRunner {
    fn new(output: CommandOutput) -> Self {
        Self {
            output: Mutex::new(Some(output)),
        }
    }
}

#[async_trait::async_trait]
impl CommandRunner for FakeRunner {
    async fn run(
        &self,
        _spec: CommandSpec,
        _ctx: ExecutionContext,
        _grace_period: Duration,
    ) -> Result<CommandOutput, AgentError> {
        Ok(self
            .output
            .lock()
            .unwrap()
            .take()
            .expect("FakeRunner output already consumed"))
    }
}

fn claude_adapter(output: CommandOutput) -> SubprocessAdapter {
    let mut config = SubprocessConfig::new("claude-test", "claude");
    config.output_format = OutputFormat::ClaudeStreamJson;
    SubprocessAdapter::with_runner(config, Arc::new(FakeRunner::new(output)))
}

fn plain_adapter(output: CommandOutput) -> SubprocessAdapter {
    let config = SubprocessConfig::new("plain-test", "claude");
    assert_eq!(config.output_format, OutputFormat::Plain);
    SubprocessAdapter::with_runner(config, Arc::new(FakeRunner::new(output)))
}

fn make_output(stdout: &str) -> CommandOutput {
    CommandOutput {
        stdout: stdout.to_owned(),
        stderr: String::new(),
        exit_code: 0,
        stdout_truncated: false,
        stdout_tail: stdout.to_owned(),
    }
}

#[tokio::test]
async fn stream_json_success_fixture_extracts_output_usage_and_whitelisted_metadata() {
    let fixture = include_str!("fixtures/claude_success.ndjson");
    let adapter = claude_adapter(make_output(fixture));
    let req = AgentRequest::new("hello");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.finish_reason, FinishReason::Completed);
    assert_eq!(resp.output, "OK");
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 2,
            output_tokens: 4,
        })
    );
    assert!(resp.tool_calls.is_empty());

    assert_eq!(
        resp.metadata.get("usage_source").and_then(|v| v.as_str()),
        Some("agent_reported")
    );
    assert_eq!(
        resp.metadata.get("model").and_then(|v| v.as_str()),
        Some("claude-sonnet-5-5")
    );
    assert_eq!(
        resp.metadata.get("session_id").and_then(|v| v.as_str()),
        Some("00000000-0000-0000-0000-000000000001")
    );
    let cost = resp
        .metadata
        .get("cost_usd")
        .and_then(|v| v.as_f64())
        .expect("cost_usd should be present");
    assert!((cost - 0.0685277).abs() < 1e-9);
    assert_eq!(
        resp.metadata
            .get("cache_creation_input_tokens")
            .and_then(|v| v.as_u64()),
        Some(16882)
    );
    assert_eq!(
        resp.metadata
            .get("cache_read_input_tokens")
            .and_then(|v| v.as_u64()),
        Some(9557)
    );
    assert_eq!(
        resp.metadata.get("num_turns").and_then(|v| v.as_u64()),
        Some(1)
    );
    assert_eq!(
        resp.metadata.get("duration_ms").and_then(|v| v.as_u64()),
        Some(4762)
    );
    assert_eq!(
        resp.metadata
            .get("duration_api_ms")
            .and_then(|v| v.as_u64()),
        Some(1193)
    );
    assert_eq!(
        resp.metadata.get("is_error").and_then(|v| v.as_bool()),
        Some(false)
    );
    // Unknown keys from fixture like ttft_ms, stop_reason must be dropped
    assert!(!resp.metadata.contains_key("ttft_ms"));
    assert!(!resp.metadata.contains_key("stop_reason"));
}

#[tokio::test]
async fn stream_json_tool_use_fixture_extracts_tool_calls_and_num_turns() {
    let fixture = include_str!("fixtures/claude_tool_use.ndjson");
    let adapter = claude_adapter(make_output(fixture));
    let req = AgentRequest::new("read");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, "alpha");
    assert_eq!(resp.tool_calls.len(), 1);
    assert_eq!(resp.tool_calls[0].name, "Read");
    assert_eq!(
        resp.tool_calls[0].arguments,
        serde_json::json!({"file_path": "/work"})
    );
    assert_eq!(
        resp.metadata.get("num_turns").and_then(|v| v.as_u64()),
        Some(2)
    );
}

#[tokio::test]
async fn stream_json_error_fixture_with_zero_exit_returns_process_error() {
    let fixture = include_str!("fixtures/claude_error_max_turns.ndjson");
    let adapter = claude_adapter(make_output(fixture));
    let req = AgentRequest::new("fail");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let err = adapter.execute(req, ctx).await.unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected AgentError::Process, got {err:?}");
    };
    assert!(
        msg.contains("error_max_turns"),
        "error message should contain subtype: {msg}"
    );
    assert!(
        msg.contains("Reached maximum number of turns"),
        "error message should contain errors entry: {msg}"
    );
}

#[tokio::test]
async fn stream_json_no_result_line_returns_raw_stdout_and_parse_error_without_usage() {
    let raw = "{\"type\":\"system\",\"subtype\":\"init\",\"model\":\"claude-sonnet-5-5\"}\n";
    let adapter = claude_adapter(make_output(raw));
    let req = AgentRequest::new("no-result");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, raw);
    assert_eq!(resp.usage, None);
    assert!(resp
        .metadata
        .get("parse_error")
        .and_then(|v| v.as_str())
        .is_some());
    assert_eq!(
        resp.metadata.get("usage_source").and_then(|v| v.as_str()),
        Some("agent_reported")
    );
}

#[tokio::test]
async fn stream_json_multiple_result_lines_uses_last_and_sets_flag() {
    let stdout = concat!(
        "{\"type\":\"result\",\"is_error\":false,\"result\":\"first\",\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}\n",
        "{\"type\":\"result\",\"is_error\":false,\"result\":\"second\",\"usage\":{\"input_tokens\":10,\"output_tokens\":20}}\n",
    );
    let adapter = claude_adapter(make_output(stdout));
    let req = AgentRequest::new("multi");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, "second");
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 10,
            output_tokens: 20,
        })
    );
    assert_eq!(
        resp.metadata
            .get("multiple_result_lines")
            .and_then(|v| v.as_bool()),
        Some(true)
    );
}

#[tokio::test]
async fn stream_json_skips_garbage_and_oversized_lines_and_counts_them() {
    let oversized_payload = "x".repeat(1024 * 1024 + 100);
    let oversized_line = format!("{{\"type\":\"assistant\",\"blob\":\"{oversized_payload}\"}}");
    let stdout = format!(
        "not json at all\n{oversized_line}\n{{\"type\":\"result\",\"is_error\":false,\"result\":\"ok\",\"usage\":{{\"input_tokens\":3,\"output_tokens\":4}}}}\n"
    );
    let adapter = claude_adapter(make_output(&stdout));
    let req = AgentRequest::new("garbage");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, "ok");
    assert_eq!(
        resp.metadata.get("skipped_lines").and_then(|v| v.as_u64()),
        Some(2)
    );
}

#[tokio::test]
async fn stream_json_truncated_head_with_result_in_tail_still_parses() {
    let head = "{\"type\":\"system\",\"subtype\":\"init\",\"model\":\"claude-sonnet-5-5\"}\n";
    let tail = "...partial-cut-line\n{\"type\":\"result\",\"is_error\":false,\"result\":\"from-tail\",\"usage\":{\"input_tokens\":7,\"output_tokens\":8}}\n";
    let output = CommandOutput {
        stdout: head.to_owned(),
        stderr: String::new(),
        exit_code: 0,
        stdout_truncated: true,
        stdout_tail: tail.to_owned(),
    };
    let adapter = claude_adapter(output);
    let req = AgentRequest::new("tail");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, "from-tail");
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 7,
            output_tokens: 8,
        })
    );
    assert_eq!(
        resp.metadata
            .get("tool_calls_incomplete")
            .and_then(|v| v.as_bool()),
        Some(true)
    );
}

#[tokio::test]
async fn stream_json_truncates_giant_metadata_strings_drops_unknown_and_caps_tool_args() {
    let giant_session = "s".repeat(500);
    let big_arg = "a".repeat(20 * 1024);
    let stdout = format!(
        "{{\"type\":\"system\",\"subtype\":\"init\",\"model\":\"{}\"}}\n\
         {{\"type\":\"assistant\",\"message\":{{\"content\":[{{\"type\":\"tool_use\",\"name\":\"Bash\",\"input\":{{\"cmd\":\"{big_arg}\"}}}}]}}}}\n\
         {{\"type\":\"result\",\"is_error\":false,\"result\":\"done\",\"session_id\":\"{giant_session}\",\"total_cost_usd\":-5.0,\"evil_key\":\"drop-me\",\"usage\":{{\"input_tokens\":1,\"output_tokens\":1}}}}\n",
        "m".repeat(300),
    );
    let adapter = claude_adapter(make_output(&stdout));
    let req = AgentRequest::new("caps");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(
        resp.metadata
            .get("session_id")
            .and_then(|v| v.as_str())
            .map(str::len),
        Some(256)
    );
    assert_eq!(
        resp.metadata
            .get("model")
            .and_then(|v| v.as_str())
            .map(str::len),
        Some(256)
    );
    assert!(!resp.metadata.contains_key("evil_key"));
    // Negative numbers must be dropped
    assert!(!resp.metadata.contains_key("cost_usd"));

    assert_eq!(resp.tool_calls.len(), 1);
    assert_eq!(resp.tool_calls[0].name, "Bash");
    assert_eq!(
        resp.tool_calls[0]
            .arguments
            .get("truncated")
            .and_then(|v| v.as_bool()),
        Some(true)
    );
    assert!(
        resp.tool_calls[0]
            .arguments
            .get("bytes")
            .and_then(|v| v.as_u64())
            .unwrap()
            > 16 * 1024
    );
}

#[tokio::test]
async fn plain_mode_leaves_claude_fixture_stdout_unchanged() {
    let fixture = include_str!("fixtures/claude_success.ndjson");
    let adapter = plain_adapter(make_output(fixture));
    let req = AgentRequest::new("plain");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();
    assert_eq!(resp.output, fixture);
    assert_eq!(resp.usage, None);
    assert!(resp.tool_calls.is_empty());
    assert!(resp.metadata.is_empty());
}

#[tokio::test]
async fn local_command_runner_records_stdout_truncated_and_tail_when_exceeding_max_output_bytes() {
    let runner = LocalCommandRunner::with_max_output_bytes(64);
    let spec = CommandSpec {
        program: "sh".to_owned(),
        args: vec![
            "-c".to_owned(),
            "printf 'HEAD-'; i=0; while [ $i -lt 50 ]; do printf '0123456789'; i=$((i+1)); done; printf 'TAIL-END'".to_owned(),
        ],
        env: BTreeMap::new(),
        cwd: None,
        stdin: None,
    };
    let req = AgentRequest::new("tail-test");
    let ctx = ExecutionContext::new(req.execution_id);

    let out = runner.run(spec, ctx, Duration::from_secs(1)).await.unwrap();
    assert_eq!(out.exit_code, 0);
    assert!(out.stdout_truncated);
    assert_eq!(out.stdout.len(), 64);
    assert!(out.stdout.starts_with("HEAD-"));
    assert!(out.stdout_tail.ends_with("TAIL-END"));
    assert!(out.stdout_tail.len() > 64);
}

#[tokio::test]
async fn stream_json_error_fixture_with_nonzero_exit_keeps_exit_code_stderr_and_reason() {
    let fixture = include_str!("fixtures/claude_error_max_turns.ndjson");
    let mut output = make_output(fixture);
    output.exit_code = 1;
    output.stderr = "claude exited".to_owned();
    let adapter = claude_adapter(output);
    let req = AgentRequest::new("fail");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let err = adapter.execute(req, ctx).await.unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected AgentError::Process, got {err:?}");
    };
    assert!(msg.contains("exit code 1"), "{msg}");
    assert!(msg.contains("claude exited"), "{msg}");
    assert!(msg.contains("error_max_turns"), "{msg}");
}

#[tokio::test]
async fn plain_mode_nonzero_exit_message_is_unchanged() {
    let fixture = include_str!("fixtures/claude_error_max_turns.ndjson");
    let mut output = make_output(fixture);
    output.exit_code = 1;
    output.stderr = "claude exited".to_owned();
    let adapter = plain_adapter(output);
    let req = AgentRequest::new("fail");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let err = adapter.execute(req, ctx).await.unwrap_err();
    assert_eq!(
        err,
        AgentError::Process("exit code 1: claude exited".to_owned())
    );
}

fn result_line(text: &str, uuid: &str) -> String {
    format!(
        r#"{{"type":"result","subtype":"success","is_error":false,"result":"{text}","uuid":"{uuid}","usage":{{"input_tokens":1,"output_tokens":2}}}}"#
    )
}

#[tokio::test]
async fn truncated_stream_prefers_the_last_result_line_found_in_the_tail() {
    let early = result_line("early", "u-early");
    let last = result_line("final", "u-final");
    let mut output = make_output(&format!("{early}\n"));
    output.stdout_truncated = true;
    output.stdout_tail = format!("{early}\n{last}\n");
    let adapter = claude_adapter(output);
    let req = AgentRequest::new("go");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();

    assert_eq!(resp.output, "final");
    assert_eq!(
        resp.metadata.get("multiple_result_lines"),
        Some(&serde_json::Value::Bool(true))
    );
}

#[tokio::test]
async fn truncated_stream_with_the_same_result_in_head_and_tail_is_not_multiple() {
    let only = result_line("only", "u-only");
    let mut output = make_output(&format!("{only}\n"));
    output.stdout_truncated = true;
    output.stdout_tail = format!("{only}\n");
    let adapter = claude_adapter(output);
    let req = AgentRequest::new("go");
    let ctx = ExecutionContext::new(req.execution_id.clone());

    let resp = adapter.execute(req, ctx).await.unwrap();

    assert_eq!(resp.output, "only");
    assert!(!resp.metadata.contains_key("multiple_result_lines"));
}

#[tokio::test]
async fn oversized_tool_names_and_error_strings_are_bounded() {
    let big = "n".repeat(900_000);
    let assistant = format!(
        r#"{{"type":"assistant","message":{{"content":[{{"type":"tool_use","name":"{big}","input":{{}}}}]}}}}"#
    );
    let ok = format!("{assistant}\n{}\n", result_line("ok", "u1"));
    let resp = claude_adapter(make_output(&ok))
        .execute(
            AgentRequest::new("go"),
            ExecutionContext::new(AgentRequest::new("go").execution_id),
        )
        .await
        .unwrap();
    assert!(
        resp.tool_calls[0].name.len() <= 256,
        "{}",
        resp.tool_calls[0].name.len()
    );

    let big = "n".repeat(300_000);
    let err_big = "e".repeat(200_000);
    let err_line = format!(
        r#"{{"type":"result","subtype":"{big}","is_error":true,"errors":["{err_big}","{err_big}"]}}"#
    );
    let err = claude_adapter(make_output(&format!("{err_line}\n")))
        .execute(
            AgentRequest::new("go"),
            ExecutionContext::new(AgentRequest::new("go").execution_id),
        )
        .await
        .unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected Process");
    };
    assert!(
        msg.len() <= 8 * 1024,
        "error message too large: {}",
        msg.len()
    );
}

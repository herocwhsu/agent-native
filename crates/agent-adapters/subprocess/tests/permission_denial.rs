use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_adapter_subprocess::{
    CommandOutput, CommandRunner, CommandSpec, OutputFormat, SubprocessAdapter, SubprocessConfig,
};
use agent_core::{AgentAdapter, AgentError, AgentRequest, ExecutionContext};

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

fn adapter(stdout: &str, fail: bool) -> SubprocessAdapter {
    let mut config = SubprocessConfig::new("claude-test", "claude");
    config.output_format = OutputFormat::ClaudeStreamJson;
    config.fail_on_permission_denial = fail;
    SubprocessAdapter::with_runner(
        config,
        Arc::new(FakeRunner {
            output: Mutex::new(Some(CommandOutput {
                stdout: stdout.to_owned(),
                stderr: String::new(),
                exit_code: 0,
                stdout_truncated: false,
                stdout_tail: stdout.to_owned(),
            })),
        }),
    )
}

async fn run(a: SubprocessAdapter) -> Result<agent_core::AgentResponse, AgentError> {
    let req = AgentRequest::new("p");
    let ctx = ExecutionContext::new(req.execution_id.clone());
    a.execute(req, ctx).await
}

const DENIED: &str = include_str!("fixtures/claude_permission_denied.ndjson");

#[tokio::test]
async fn denied_tool_is_flagged_in_metadata_without_copying_tool_input() {
    let resp = run(adapter(DENIED, false)).await.unwrap();
    assert_eq!(resp.metadata["permission_denied_count"], 1);
    assert_eq!(
        resp.metadata["permission_denied_tools"],
        serde_json::json!(["Write"])
    );
    let dump = serde_json::to_string(&resp.metadata).unwrap();
    assert!(
        !dump.contains("hi"),
        "tool_input leaked into metadata: {dump}"
    );
    assert!(
        !dump.contains("x.txt"),
        "tool_input leaked into metadata: {dump}"
    );
}

#[tokio::test]
async fn fail_on_permission_denial_turns_a_denied_run_into_an_error() {
    let err = run(adapter(DENIED, true)).await.unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected Process");
    };
    assert!(msg.contains("denied 1 tool call"), "{msg}");
    assert!(msg.contains("Write"), "{msg}");
}

#[tokio::test]
async fn runs_without_denials_have_no_denial_keys_and_still_succeed_when_failing_is_on() {
    let ok = include_str!("fixtures/claude_success.ndjson");
    let resp = run(adapter(ok, true)).await.unwrap();
    assert!(!resp.metadata.contains_key("permission_denied_count"));
    assert!(!resp.metadata.contains_key("permission_denied_tools"));
}

#[tokio::test]
async fn hostile_denial_list_is_capped() {
    let entries: Vec<String> = (0..2000)
        .map(|i| {
            format!(
                r#"{{"tool_name":"T{}{}","tool_use_id":"x","tool_input":{{}}}}"#,
                i,
                "z".repeat(400)
            )
        })
        .collect();
    let line = format!(
        r#"{{"type":"result","subtype":"success","is_error":false,"result":"ok","permission_denials":[{}]}}"#,
        entries.join(",")
    );
    let resp = run(adapter(&line, false)).await.unwrap();
    assert_eq!(resp.metadata["permission_denied_count"], 1000);
    let tools = resp.metadata["permission_denied_tools"].as_array().unwrap();
    assert_eq!(tools.len(), 16);
    assert!(tools.iter().all(|t| t.as_str().unwrap().len() <= 256));
}

#[tokio::test]
async fn failing_on_denials_fails_closed_when_the_stream_cannot_be_verified() {
    for stdout in [
        "",
        "no result line here",
        r#"{"type":"result","subtype":"success","is_error":false}"#,
    ] {
        let err = run(adapter(stdout, true)).await.unwrap_err();
        let AgentError::Process(msg) = err else {
            panic!("expected Process");
        };
        assert!(
            msg.contains("cannot verify permission denials"),
            "{stdout}: {msg}"
        );
    }
    let resp = run(adapter("no result line here", false)).await.unwrap();
    assert!(resp.metadata.contains_key("parse_error"));
}

#[tokio::test]
async fn control_characters_in_tool_names_never_reach_error_text() {
    let line = r#"{"type":"result","subtype":"success","is_error":false,"result":"ok","permission_denials":[{"tool_name":"Bad\nINJECTED\u001b[31mred"}]}"#;
    let err = run(adapter(line, true)).await.unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected Process");
    };
    assert!(!msg.chars().any(char::is_control), "{msg:?}");
}

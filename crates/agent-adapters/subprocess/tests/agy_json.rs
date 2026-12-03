use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_adapter_subprocess::{
    CommandOutput, CommandRunner, CommandSpec, OutputFormat, SubprocessAdapter, SubprocessConfig,
};
use agent_core::{AgentAdapter, AgentError, AgentRequest, ExecutionContext, TokenUsage};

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

fn adapter(stdout: &str, truncated: bool) -> SubprocessAdapter {
    let mut config = SubprocessConfig::new("agy-test", "agy");
    config.output_format = OutputFormat::AgyJson;
    SubprocessAdapter::with_runner(
        config,
        Arc::new(FakeRunner {
            output: Mutex::new(Some(CommandOutput {
                stdout: stdout.to_owned(),
                stderr: String::new(),
                exit_code: 0,
                stdout_truncated: truncated,
                stdout_tail: stdout.to_owned(),
            })),
        }),
    )
}

async fn run(stdout: &str) -> Result<agent_core::AgentResponse, AgentError> {
    run_with(stdout, false).await
}

async fn run_with(stdout: &str, truncated: bool) -> Result<agent_core::AgentResponse, AgentError> {
    let req = AgentRequest::new("p");
    let ctx = ExecutionContext::new(req.execution_id.clone());
    adapter(stdout, truncated).execute(req, ctx).await
}

#[test]
fn agy_json_is_accepted_as_a_config_value() {
    let f: OutputFormat = serde_json::from_str("\"agy_json\"").unwrap();
    assert_eq!(f, OutputFormat::AgyJson);
    assert!(serde_json::from_str::<OutputFormat>("\"agy\"").is_err());
}

#[tokio::test]
async fn success_fixture_records_usage_and_whitelisted_metadata() {
    let resp = run(include_str!("fixtures/agy_cache_hit.json"))
        .await
        .unwrap();
    assert_eq!(resp.output, "3\n");
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 17693,
            output_tokens: 1900
        })
    );
    let m = &resp.metadata;
    assert_eq!(m["usage_source"], "agent_reported");
    assert_eq!(m["thinking_tokens"], 1855);
    assert_eq!(m["cache_read_input_tokens"], 14411);
    assert_eq!(m["total_tokens"], 19593);
    assert_eq!(m["num_turns"], 1);
    assert_eq!(m["duration_ms"], 32027);
    assert_eq!(m["session_id"], "00000000-0000-0000-0000-000000000002");
    assert!(!m.contains_key("parse_error"));
}

#[tokio::test]
async fn non_success_status_is_a_process_error() {
    let err = run(r#"{"status":"FAILED","response":"x"}"#)
        .await
        .unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected Process");
    };
    assert!(msg.contains("agy status FAILED"), "{msg}");
}

#[tokio::test]
async fn huge_status_string_is_capped_in_the_error() {
    let status = "S".repeat(10_000);
    let err = run(&format!(r#"{{"status":"{status}","response":"x"}}"#))
        .await
        .unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected Process");
    };
    assert!(msg.len() < 400, "{}", msg.len());
}

#[tokio::test]
async fn missing_usage_keeps_the_response_and_flags_it() {
    let resp = run(r#"{"status":"SUCCESS","response":"fine"}"#)
        .await
        .unwrap();
    assert_eq!(resp.output, "fine");
    assert!(resp.usage.is_none());
    assert_eq!(resp.metadata["usage_missing"], true);
    assert!(!resp.metadata.contains_key("parse_error"));
}

#[tokio::test]
async fn wrong_typed_optional_counter_is_dropped_but_valid_ones_stay() {
    let resp = run(
        r#"{"status":"SUCCESS","response":"r","usage":{"input_tokens":5,"output_tokens":6,"thinking_tokens":"many","cache_read_tokens":-3,"total_tokens":11}}"#,
    )
    .await
    .unwrap();
    assert_eq!(
        resp.usage,
        Some(TokenUsage {
            input_tokens: 5,
            output_tokens: 6
        })
    );
    assert!(!resp.metadata.contains_key("thinking_tokens"));
    assert!(!resp.metadata.contains_key("cache_read_input_tokens"));
    assert_eq!(resp.metadata["total_tokens"], 11);
}

#[tokio::test]
async fn non_json_missing_required_and_trailing_bytes_are_parse_errors_with_raw_output() {
    for bad in [
        "not json at all",
        r#"{"status":"SUCCESS"}"#,
        r#"{"status":"SUCCESS","response":7}"#,
        r#"{"response":"x"}"#,
        r#"[1,2]"#,
        r#"{"status":"SUCCESS","response":"x"} trailing"#,
        r#"warning line {"status":"SUCCESS","response":"x"}"#,
    ] {
        let resp = run(bad).await.unwrap();
        assert!(resp.metadata.contains_key("parse_error"), "{bad}");
        assert_eq!(resp.output, bad);
        assert!(resp.usage.is_none());
    }
}

#[tokio::test]
async fn truncated_stdout_is_never_trusted() {
    let resp = run_with(include_str!("fixtures/agy_success.json"), true)
        .await
        .unwrap();
    assert!(resp.metadata.contains_key("parse_error"));
    assert_eq!(resp.metadata["output_truncated"], true);
    assert!(resp.usage.is_none());
}

#[tokio::test]
async fn deeply_nested_input_is_a_parse_error_not_a_crash() {
    let nested = format!("{}1{}", "[".repeat(5000), "]".repeat(5000));
    let resp = run(&nested).await.unwrap();
    assert!(resp.metadata.contains_key("parse_error"));
}

#[tokio::test]
async fn large_single_line_object_over_one_mebibyte_still_parses() {
    let big = "x".repeat(2 * 1024 * 1024);
    let resp = run(&format!(
        r#"{{"status":"SUCCESS","response":"{big}","usage":{{"input_tokens":1,"output_tokens":2}}}}"#
    ))
    .await
    .unwrap();
    assert_eq!(resp.output.len(), big.len());
    assert!(!resp.metadata.contains_key("parse_error"));
}

#[tokio::test]
async fn hostile_duration_values_do_not_panic_or_overflow() {
    for d in ["1e308", "-5", "0.0004"] {
        let resp = run(&format!(
            r#"{{"status":"SUCCESS","response":"r","duration_seconds":{d}}}"#
        ))
        .await
        .unwrap();
        if let Some(v) = resp.metadata.get("duration_ms") {
            assert!(v.as_u64().is_some(), "{d}: {v}");
        }
    }
}

#[tokio::test]
async fn denied_actions_are_recorded_as_a_count_and_tool_names_only() {
    let resp = run(include_str!("fixtures/agy_denied.json")).await.unwrap();
    assert_eq!(resp.output, "");
    assert_eq!(resp.metadata["permission_denied_count"], 1);
    assert_eq!(
        resp.metadata["permission_denied_tools"],
        serde_json::json!(["Bash"])
    );
    assert!(resp.usage.is_some());
}

#[tokio::test]
async fn runs_without_denied_actions_have_no_denial_keys() {
    let resp = run(include_str!("fixtures/agy_success.json"))
        .await
        .unwrap();
    assert!(!resp.metadata.contains_key("permission_denied_count"));
    let resp = run(r#"{"status":"SUCCESS","response":"r","denied_actions":[]}"#)
        .await
        .unwrap();
    assert!(!resp.metadata.contains_key("permission_denied_count"));
}

#[tokio::test]
async fn hostile_denied_actions_are_capped_and_never_copy_other_fields() {
    let entries: Vec<String> = (0..3000)
        .map(|i| {
            format!(
                r#"{{"action":"command","display_name":"N{}{}","target":"SECRET-PATH"}}"#,
                i,
                "z".repeat(400)
            )
        })
        .collect();
    let json = format!(
        r#"{{"status":"SUCCESS","response":"r","denied_actions":[{}, 5, "x", {{"action":7}}]}}"#,
        entries.join(",")
    );
    let resp = run(&json).await.unwrap();
    assert_eq!(resp.metadata["permission_denied_count"], 1000);
    let tools = resp.metadata["permission_denied_tools"].as_array().unwrap();
    assert_eq!(tools.len(), 16);
    assert!(tools.iter().all(|t| t.as_str().unwrap().len() <= 256));
    assert!(!serde_json::to_string(&resp.metadata)
        .unwrap()
        .contains("SECRET-PATH"));
}

#[tokio::test]
async fn fail_on_permission_denial_applies_to_agy_too() {
    let mut config = SubprocessConfig::new("agy-test", "agy");
    config.output_format = OutputFormat::AgyJson;
    config.fail_on_permission_denial = true;
    let stdout = include_str!("fixtures/agy_denied.json");
    let a = SubprocessAdapter::with_runner(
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
    );
    let req = AgentRequest::new("p");
    let ctx = ExecutionContext::new(req.execution_id.clone());
    let AgentError::Process(msg) = a.execute(req, ctx).await.unwrap_err() else {
        panic!("expected Process");
    };
    assert!(msg.contains("denied 1 tool call"), "{msg}");
    assert!(msg.contains("Bash"), "{msg}");
}

fn agy_adapter_with(stdout: &str, truncated: bool, fail: bool) -> SubprocessAdapter {
    let mut config = SubprocessConfig::new("agy-test", "agy");
    config.output_format = OutputFormat::AgyJson;
    config.fail_on_permission_denial = fail;
    SubprocessAdapter::with_runner(
        config,
        Arc::new(FakeRunner {
            output: Mutex::new(Some(CommandOutput {
                stdout: stdout.to_owned(),
                stderr: String::new(),
                exit_code: 0,
                stdout_truncated: truncated,
                stdout_tail: stdout.to_owned(),
            })),
        }),
    )
}

#[tokio::test]
async fn failing_on_denials_fails_closed_for_truncated_or_unparsable_agy_output() {
    for (stdout, truncated) in [
        (include_str!("fixtures/agy_denied.json"), true),
        ("warning: something {\"status\":\"SUCCESS\"}", false),
        (r#"{"status":"SUCCESS"}"#, false),
    ] {
        let req = AgentRequest::new("p");
        let ctx = ExecutionContext::new(req.execution_id.clone());
        let err = agy_adapter_with(stdout, truncated, true)
            .execute(req, ctx)
            .await
            .unwrap_err();
        let AgentError::Process(msg) = err else {
            panic!("expected Process");
        };
        assert!(msg.contains("cannot verify permission denials"), "{msg}");
    }
}

#[tokio::test]
async fn control_characters_in_status_never_reach_the_error_text() {
    let err = run("{\"status\":\"BAD\\nFORGED\\u001b[31m\",\"response\":\"x\"}")
        .await
        .unwrap_err();
    let AgentError::Process(msg) = err else {
        panic!("expected Process");
    };
    assert!(!msg.chars().any(char::is_control), "{msg:?}");
}

#[tokio::test]
async fn a_leading_byte_order_mark_is_tolerated() {
    let bom_prefixed = "\u{feff}".to_owned() + include_str!("fixtures/agy_success.json");
    let resp = run(&bom_prefixed).await.unwrap();
    assert!(!resp.metadata.contains_key("parse_error"));
    assert!(resp.usage.is_some());
}

#[tokio::test]
async fn null_or_empty_display_name_falls_back_to_action() {
    let resp = run(
        r#"{"status":"SUCCESS","response":"","denied_actions":[{"action":"command","display_name":null},{"action":"write_file","display_name":""}]}"#,
    )
    .await
    .unwrap();
    assert_eq!(resp.metadata["permission_denied_count"], 2);
    assert_eq!(
        resp.metadata["permission_denied_tools"],
        serde_json::json!(["command", "write_file"])
    );
}

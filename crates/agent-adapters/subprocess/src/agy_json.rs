use std::collections::BTreeMap;

use agent_core::{AgentError, AgentResponse, ExecutionId, FinishReason, TokenUsage};
use serde_json::{json, Value};

use crate::bounds::{
    insert_permission_denials, insert_whitelisted_num, insert_whitelisted_str, seconds_to_millis,
    truncate_utf8, MAX_METADATA_STRING_BYTES, MAX_PERMISSION_DENIALS,
};
use crate::runner::CommandOutput;

fn raw_with_parse_error(
    execution_id: ExecutionId,
    out: &CommandOutput,
    reason: &str,
    mut metadata: BTreeMap<String, Value>,
) -> AgentResponse {
    metadata.insert("parse_error".to_owned(), Value::String(reason.to_owned()));
    AgentResponse {
        execution_id,
        output: out.stdout.clone(),
        finish_reason: FinishReason::Completed,
        usage: None,
        tool_calls: Vec::new(),
        metadata,
    }
}

pub(crate) fn parse_agy_json(
    execution_id: ExecutionId,
    out: &CommandOutput,
) -> Result<AgentResponse, AgentError> {
    let mut metadata = BTreeMap::new();
    metadata.insert(
        "usage_source".to_owned(),
        Value::String("agent_reported".to_owned()),
    );

    if out.stdout_truncated {
        metadata.insert("output_truncated".to_owned(), Value::Bool(true));
        return Ok(raw_with_parse_error(
            execution_id,
            out,
            "stdout truncated; agy json object cannot be trusted",
            metadata,
        ));
    }

    let Ok(Value::Object(obj)) =
        serde_json::from_str::<Value>(out.stdout.trim().trim_start_matches('\u{feff}'))
    else {
        return Ok(raw_with_parse_error(
            execution_id,
            out,
            "stdout is not a single agy json object",
            metadata,
        ));
    };

    let Some(status) = obj.get("status").and_then(Value::as_str) else {
        return Ok(raw_with_parse_error(
            execution_id,
            out,
            "missing string status field",
            metadata,
        ));
    };
    if status != "SUCCESS" {
        return Err(AgentError::Process(format!(
            "agy status {}",
            truncate_utf8(status, MAX_METADATA_STRING_BYTES)
        )));
    }
    let Some(response) = obj.get("response").and_then(Value::as_str) else {
        return Ok(raw_with_parse_error(
            execution_id,
            out,
            "missing string response field",
            metadata,
        ));
    };

    insert_whitelisted_str(&mut metadata, "session_id", obj.get("conversation_id"));
    insert_whitelisted_num(&mut metadata, "num_turns", obj.get("num_turns"));
    if let Some(ms) = seconds_to_millis(obj.get("duration_seconds")) {
        metadata.insert("duration_ms".to_owned(), json!(ms));
    }

    let usage_obj = obj.get("usage").and_then(Value::as_object);
    let usage = usage_obj.and_then(|u| {
        Some(TokenUsage {
            input_tokens: u.get("input_tokens").and_then(Value::as_u64)?,
            output_tokens: u.get("output_tokens").and_then(Value::as_u64)?,
        })
    });
    if let Some(u) = usage_obj {
        insert_whitelisted_num(&mut metadata, "thinking_tokens", u.get("thinking_tokens"));
        insert_whitelisted_num(
            &mut metadata,
            "cache_read_input_tokens",
            u.get("cache_read_tokens"),
        );
        insert_whitelisted_num(&mut metadata, "total_tokens", u.get("total_tokens"));
    }
    if usage.is_none() {
        metadata.insert("usage_missing".to_owned(), Value::Bool(true));
    }
    if let Some(denied) = obj.get("denied_actions").and_then(Value::as_array) {
        insert_permission_denials(
            &mut metadata,
            denied.len(),
            denied
                .iter()
                .take(MAX_PERMISSION_DENIALS)
                .filter_map(|entry| {
                    let text = |key: &str| {
                        entry
                            .get(key)
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    };
                    text("display_name").or_else(|| text("action"))
                }),
        );
    }

    Ok(AgentResponse {
        execution_id,
        output: response.to_owned(),
        finish_reason: FinishReason::Completed,
        usage,
        tool_calls: Vec::new(),
        metadata,
    })
}

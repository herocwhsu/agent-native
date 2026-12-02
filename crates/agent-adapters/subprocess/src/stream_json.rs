use std::collections::BTreeMap;

use agent_core::{
    AgentError, AgentResponse, ExecutionId, FinishReason, RecordedToolCall, TokenUsage,
};
use serde_json::{json, Map, Value};

use crate::runner::CommandOutput;

const MAX_LINE_BYTES: usize = 1024 * 1024;
const MAX_TOOL_CALLS: usize = 1000;
const MAX_TOOL_ARGS_BYTES: usize = 16 * 1024;
const MAX_METADATA_STRING_BYTES: usize = 256;
const MAX_ERROR_ENTRIES: usize = 5;
const MAX_ERROR_ENTRY_BYTES: usize = 1024;

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

fn insert_whitelisted_str(metadata: &mut BTreeMap<String, Value>, key: &str, val: Option<&Value>) {
    if let Some(s) = val.and_then(Value::as_str) {
        metadata.insert(
            key.to_owned(),
            Value::String(truncate_utf8(s, MAX_METADATA_STRING_BYTES)),
        );
    }
}

fn insert_whitelisted_num(metadata: &mut BTreeMap<String, Value>, key: &str, val: Option<&Value>) {
    let Some(Value::Number(n)) = val else {
        return;
    };
    let valid = if n.is_u64() {
        true
    } else if let Some(i) = n.as_i64() {
        i >= 0
    } else if let Some(f) = n.as_f64() {
        f.is_finite() && f >= 0.0
    } else {
        false
    };
    if valid {
        metadata.insert(key.to_owned(), Value::Number(n.clone()));
    }
}

fn insert_whitelisted_bool(metadata: &mut BTreeMap<String, Value>, key: &str, val: Option<&Value>) {
    if let Some(b) = val.and_then(Value::as_bool) {
        metadata.insert(key.to_owned(), Value::Bool(b));
    }
}

fn cap_tool_arguments(arguments: Value) -> Value {
    match serde_json::to_vec(&arguments) {
        Ok(bytes) if bytes.len() > MAX_TOOL_ARGS_BYTES => {
            json!({ "truncated": true, "bytes": bytes.len() })
        }
        Ok(_) => arguments,
        Err(_) => json!({ "truncated": true, "bytes": 0 }),
    }
}

fn extract_tool_calls(obj: &Map<String, Value>, tool_calls: &mut Vec<RecordedToolCall>) {
    if tool_calls.len() >= MAX_TOOL_CALLS {
        return;
    }
    let Some(content) = obj
        .get("message")
        .and_then(Value::as_object)
        .and_then(|m| m.get("content"))
        .and_then(Value::as_array)
    else {
        return;
    };

    for block in content {
        if tool_calls.len() >= MAX_TOOL_CALLS {
            break;
        }
        let Some(block_obj) = block.as_object() else {
            continue;
        };
        if block_obj.get("type").and_then(Value::as_str) != Some("tool_use") {
            continue;
        }
        let Some(name) = block_obj.get("name").and_then(Value::as_str) else {
            continue;
        };
        let arguments = block_obj.get("input").cloned().unwrap_or(Value::Null);
        tool_calls.push(RecordedToolCall {
            name: truncate_utf8(name, MAX_METADATA_STRING_BYTES),
            arguments: cap_tool_arguments(arguments),
        });
    }
}

fn format_result_error(result_obj: &Map<String, Value>) -> AgentError {
    let subtype = truncate_utf8(
        result_obj
            .get("subtype")
            .and_then(Value::as_str)
            .unwrap_or("error"),
        MAX_METADATA_STRING_BYTES,
    );
    let errors: Vec<String> = result_obj
        .get("errors")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .take(MAX_ERROR_ENTRIES)
                .map(|entry| match entry.as_str() {
                    Some(s) => truncate_utf8(s, MAX_ERROR_ENTRY_BYTES),
                    None => truncate_utf8(&entry.to_string(), MAX_ERROR_ENTRY_BYTES),
                })
                .collect()
        })
        .unwrap_or_default();

    if errors.is_empty() {
        AgentError::Process(format!("claude stream-json error ({subtype})"))
    } else {
        AgentError::Process(format!(
            "claude stream-json error ({subtype}): {}",
            errors.join("; ")
        ))
    }
}

pub(crate) fn parse_claude_stream_json(
    execution_id: ExecutionId,
    cmd_output: &CommandOutput,
) -> Result<AgentResponse, AgentError> {
    let mut skipped_lines: u64 = 0;
    let mut result_count: u64 = 0;
    let mut last_result: Option<Map<String, Value>> = None;
    let mut model: Option<Value> = None;
    let mut init_session_id: Option<Value> = None;
    let mut tool_calls: Vec<RecordedToolCall> = Vec::new();

    for line in cmd_output.stdout.lines() {
        if line.trim().is_empty() {
            continue;
        }
        if line.len() > MAX_LINE_BYTES {
            skipped_lines += 1;
            continue;
        }
        let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(line) else {
            skipped_lines += 1;
            continue;
        };

        match obj.get("type").and_then(Value::as_str) {
            Some("system") if obj.get("subtype").and_then(Value::as_str) == Some("init") => {
                if let Some(m) = obj.get("model") {
                    model = Some(m.clone());
                }
                if let Some(sid) = obj.get("session_id") {
                    init_session_id = Some(sid.clone());
                }
            }
            Some("assistant") => {
                extract_tool_calls(&obj, &mut tool_calls);
            }
            Some("result") => {
                result_count += 1;
                last_result = Some(obj);
            }
            _ => {}
        }
    }

    if cmd_output.stdout_truncated {
        let mut tail_last: Option<Map<String, Value>> = None;
        for (idx, line) in cmd_output.stdout_tail.lines().enumerate() {
            if line.trim().is_empty() || line.len() > MAX_LINE_BYTES {
                continue;
            }
            let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(line) else {
                // The 256 KiB tail slice can start mid-line; do not penalize idx == 0.
                if idx > 0 {
                    skipped_lines += 1;
                }
                continue;
            };
            if obj.get("type").and_then(Value::as_str) == Some("result") {
                tail_last = Some(obj);
            }
        }
        if let Some(tail_obj) = tail_last {
            match &last_result {
                None => result_count += 1,
                Some(head_obj) if *head_obj != tail_obj => result_count += 1,
                Some(_) => {}
            }
            last_result = Some(tail_obj);
        }
    }

    let mut metadata = BTreeMap::new();
    metadata.insert(
        "usage_source".to_owned(),
        Value::String("agent_reported".to_owned()),
    );
    if cmd_output.stdout_truncated {
        metadata.insert("tool_calls_incomplete".to_owned(), Value::Bool(true));
    }
    if skipped_lines > 0 {
        metadata.insert("skipped_lines".to_owned(), json!(skipped_lines));
    }
    if result_count > 1 {
        metadata.insert("multiple_result_lines".to_owned(), Value::Bool(true));
    }

    let Some(result_obj) = last_result else {
        let reason = if cmd_output.stdout_truncated {
            "stdout truncated and no result line found in tail"
        } else {
            "no result line found in stream-json output"
        };
        metadata.insert("parse_error".to_owned(), Value::String(reason.to_owned()));
        if cmd_output.stdout_truncated {
            metadata.insert("output_truncated".to_owned(), Value::Bool(true));
        }
        return Ok(AgentResponse {
            execution_id,
            output: cmd_output.stdout.clone(),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls,
            metadata,
        });
    };

    if result_obj.get("is_error").and_then(Value::as_bool) == Some(true) {
        return Err(format_result_error(&result_obj));
    }

    let Some(output_text) = result_obj.get("result").and_then(Value::as_str) else {
        metadata.insert(
            "parse_error".to_owned(),
            Value::String("result line missing string result field".to_owned()),
        );
        if cmd_output.stdout_truncated {
            metadata.insert("output_truncated".to_owned(), Value::Bool(true));
        }
        return Ok(AgentResponse {
            execution_id,
            output: cmd_output.stdout.clone(),
            finish_reason: FinishReason::Completed,
            usage: None,
            tool_calls,
            metadata,
        });
    };

    let usage_obj = result_obj.get("usage").and_then(Value::as_object);
    let usage = usage_obj.and_then(|u| {
        let input_tokens = u.get("input_tokens").and_then(Value::as_u64)?;
        let output_tokens = u.get("output_tokens").and_then(Value::as_u64)?;
        Some(TokenUsage {
            input_tokens,
            output_tokens,
        })
    });

    insert_whitelisted_num(&mut metadata, "cost_usd", result_obj.get("total_cost_usd"));
    insert_whitelisted_str(
        &mut metadata,
        "session_id",
        result_obj.get("session_id").or(init_session_id.as_ref()),
    );
    insert_whitelisted_num(&mut metadata, "num_turns", result_obj.get("num_turns"));
    insert_whitelisted_num(&mut metadata, "duration_ms", result_obj.get("duration_ms"));
    insert_whitelisted_num(
        &mut metadata,
        "duration_api_ms",
        result_obj.get("duration_api_ms"),
    );
    if let Some(u) = usage_obj {
        insert_whitelisted_num(
            &mut metadata,
            "cache_read_input_tokens",
            u.get("cache_read_input_tokens"),
        );
        insert_whitelisted_num(
            &mut metadata,
            "cache_creation_input_tokens",
            u.get("cache_creation_input_tokens"),
        );
    }
    insert_whitelisted_str(&mut metadata, "model", model.as_ref());
    insert_whitelisted_bool(&mut metadata, "is_error", result_obj.get("is_error"));

    Ok(AgentResponse {
        execution_id,
        output: output_text.to_owned(),
        finish_reason: FinishReason::Completed,
        usage,
        tool_calls,
        metadata,
    })
}

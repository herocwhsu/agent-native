use std::collections::BTreeMap;

use serde_json::{json, Value};

pub(crate) const MAX_LINE_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_TOOL_CALLS: usize = 1000;
pub(crate) const MAX_TOOL_ARGS_BYTES: usize = 16 * 1024;
pub(crate) const MAX_METADATA_STRING_BYTES: usize = 256;
pub(crate) const MAX_ERROR_ENTRIES: usize = 5;
pub(crate) const MAX_ERROR_ENTRY_BYTES: usize = 1024;

pub(crate) fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    let mut end = s.len().min(max_bytes);
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end]
        .chars()
        .map(|c| if c.is_control() { '?' } else { c })
        .collect()
}

pub(crate) fn insert_whitelisted_str(
    metadata: &mut BTreeMap<String, Value>,
    key: &str,
    val: Option<&Value>,
) {
    if let Some(s) = val.and_then(Value::as_str) {
        metadata.insert(
            key.to_owned(),
            Value::String(truncate_utf8(s, MAX_METADATA_STRING_BYTES)),
        );
    }
}

pub(crate) fn insert_whitelisted_num(
    metadata: &mut BTreeMap<String, Value>,
    key: &str,
    val: Option<&Value>,
) {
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

pub(crate) fn insert_whitelisted_bool(
    metadata: &mut BTreeMap<String, Value>,
    key: &str,
    val: Option<&Value>,
) {
    if let Some(b) = val.and_then(Value::as_bool) {
        metadata.insert(key.to_owned(), Value::Bool(b));
    }
}

pub(crate) fn cap_tool_arguments(arguments: Value) -> Value {
    match serde_json::to_vec(&arguments) {
        Ok(bytes) if bytes.len() > MAX_TOOL_ARGS_BYTES => {
            json!({ "truncated": true, "bytes": bytes.len() })
        }
        Ok(_) => arguments,
        Err(_) => json!({ "truncated": true, "bytes": 0 }),
    }
}

pub(crate) fn seconds_to_millis(value: Option<&Value>) -> Option<u64> {
    let secs = value?.as_f64()?;
    if !secs.is_finite() || secs < 0.0 {
        return None;
    }
    Some((secs * 1000.0).round().min(u64::MAX as f64) as u64)
}

pub(crate) const MAX_PERMISSION_DENIALS: usize = 1000;
const MAX_DENIED_TOOL_NAMES: usize = 16;

pub(crate) fn insert_permission_denials<'a>(
    metadata: &mut BTreeMap<String, Value>,
    total: usize,
    names: impl IntoIterator<Item = &'a str>,
) {
    if total == 0 {
        return;
    }
    let mut distinct: Vec<String> = Vec::new();
    for name in names {
        let name = truncate_utf8(name, MAX_METADATA_STRING_BYTES);
        if distinct.len() < MAX_DENIED_TOOL_NAMES && !distinct.contains(&name) {
            distinct.push(name);
        }
    }
    metadata.insert(
        "permission_denied_count".to_owned(),
        json!(total.min(MAX_PERMISSION_DENIALS)),
    );
    metadata.insert("permission_denied_tools".to_owned(), json!(distinct));
}

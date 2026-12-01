//! Scoped inter-node workflow context passing, templating, and snapshots.

mod template;

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use agent_core::{AgentResponse, FinishReason, RecordedToolCall, TokenUsage};
use serde::Serialize;
use thiserror::Error;

pub use template::{extract_placeholders, render_prompt};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContextConfig {
    pub max_entry_bytes: usize,
    pub max_total_bytes: usize,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            max_entry_bytes: 1024 * 1024,
            max_total_bytes: 16 * 1024 * 1024,
        }
    }
}

#[derive(Error, Clone, Debug, PartialEq, Eq)]
pub enum ContextError {
    #[error("invalid context key: {0}")]
    InvalidKey(String),
    #[error("missing context key: {0}")]
    MissingKey(String),
    #[error("invalid template: {0}")]
    InvalidTemplate(String),
    #[error("context size limit exceeded for key '{key}': {actual_bytes} bytes > limit {limit_bytes} bytes")]
    SizeLimitExceeded {
        key: String,
        actual_bytes: usize,
        limit_bytes: usize,
    },
    #[error("context serialization error: {0}")]
    Serialization(String),
}

impl From<serde_json::Error> for ContextError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serialization(err.to_string())
    }
}

#[derive(Debug, Default)]
struct ContextInner {
    entries: BTreeMap<String, serde_json::Value>,
    entry_sizes: BTreeMap<String, usize>,
    total_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct ContextManager {
    config: ContextConfig,
    inner: Arc<RwLock<ContextInner>>,
}

impl Default for ContextManager {
    fn default() -> Self {
        Self::new(ContextConfig::default())
    }
}

#[derive(Serialize)]
struct NodeOutputRecord<'a> {
    output: &'a str,
    finish_reason: FinishReason,
    usage: Option<TokenUsage>,
    tool_calls: &'a [RecordedToolCall],
    metadata: &'a BTreeMap<String, serde_json::Value>,
}

fn validate_key(key: &str) -> Result<(), ContextError> {
    if key.is_empty()
        || !key
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '-'))
    {
        return Err(ContextError::InvalidKey(key.to_owned()));
    }
    Ok(())
}

fn entry_bytes(key: &str, value: &serde_json::Value) -> Result<usize, ContextError> {
    let encoded = serde_json::to_vec(value)?;
    Ok(key.len().saturating_add(encoded.len()))
}

fn check_entry_limit(
    config: &ContextConfig,
    key: &str,
    actual_bytes: usize,
) -> Result<(), ContextError> {
    if actual_bytes > config.max_entry_bytes {
        return Err(ContextError::SizeLimitExceeded {
            key: key.to_owned(),
            actual_bytes,
            limit_bytes: config.max_entry_bytes,
        });
    }
    Ok(())
}

fn build_context_inner(
    config: &ContextConfig,
    pairs: impl IntoIterator<Item = (String, serde_json::Value)>,
) -> Result<ContextInner, ContextError> {
    let mut inner = ContextInner::default();
    for (key, value) in pairs {
        validate_key(&key)?;
        let bytes = entry_bytes(&key, &value)?;
        check_entry_limit(config, &key, bytes)?;
        let prev_bytes = inner.entry_sizes.get(&key).copied().unwrap_or(0);
        let new_total = (inner.total_bytes - prev_bytes).saturating_add(bytes);
        if new_total > config.max_total_bytes {
            return Err(ContextError::SizeLimitExceeded {
                key,
                actual_bytes: new_total,
                limit_bytes: config.max_total_bytes,
            });
        }
        inner.entries.insert(key.clone(), value);
        inner.entry_sizes.insert(key, bytes);
        inner.total_bytes = new_total;
    }
    Ok(inner)
}

impl ContextManager {
    pub fn new(config: ContextConfig) -> Self {
        Self {
            config,
            inner: Arc::new(RwLock::new(ContextInner::default())),
        }
    }

    pub fn from_initial(
        config: ContextConfig,
        initial: BTreeMap<String, serde_json::Value>,
    ) -> Result<Self, ContextError> {
        let inner = build_context_inner(&config, initial)?;
        Ok(Self {
            config,
            inner: Arc::new(RwLock::new(inner)),
        })
    }

    pub fn set(
        &self,
        key: impl Into<String>,
        value: serde_json::Value,
    ) -> Result<(), ContextError> {
        let key = key.into();
        validate_key(&key)?;
        let new_bytes = entry_bytes(&key, &value)?;
        check_entry_limit(&self.config, &key, new_bytes)?;

        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let prev_bytes = guard.entry_sizes.get(&key).copied().unwrap_or(0);
        let new_total = (guard.total_bytes - prev_bytes).saturating_add(new_bytes);
        if new_total > self.config.max_total_bytes {
            return Err(ContextError::SizeLimitExceeded {
                key,
                actual_bytes: new_total,
                limit_bytes: self.config.max_total_bytes,
            });
        }

        guard.entries.insert(key.clone(), value);
        guard.entry_sizes.insert(key, new_bytes);
        guard.total_bytes = new_total;
        Ok(())
    }

    pub fn get(&self, key: &str) -> Option<serde_json::Value> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        guard.entries.get(key).cloned()
    }

    pub fn merge_node_output(
        &self,
        node_id: &str,
        output_key: Option<&str>,
        response: &AgentResponse,
    ) -> Result<(), ContextError> {
        validate_key(node_id)?;
        let node_key = format!("nodes.{node_id}");
        validate_key(&node_key)?;

        if let Some(out_key) = output_key {
            validate_key(out_key)?;
            if out_key.starts_with("nodes.") || out_key == node_key {
                return Err(ContextError::InvalidKey(out_key.to_owned()));
            }
        }

        let node_value = serde_json::to_value(NodeOutputRecord {
            output: &response.output,
            finish_reason: response.finish_reason,
            usage: response.usage,
            tool_calls: &response.tool_calls,
            metadata: &response.metadata,
        })?;
        let node_bytes = entry_bytes(&node_key, &node_value)?;
        check_entry_limit(&self.config, &node_key, node_bytes)?;

        let out_entry = match output_key {
            Some(out_key) => {
                let out_value = serde_json::Value::String(response.output.clone());
                let out_bytes = entry_bytes(out_key, &out_value)?;
                check_entry_limit(&self.config, out_key, out_bytes)?;
                Some((out_key.to_owned(), out_value, out_bytes))
            }
            None => None,
        };

        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let prev_node_bytes = guard.entry_sizes.get(&node_key).copied().unwrap_or(0);
        let prev_out_bytes = out_entry
            .as_ref()
            .and_then(|(k, _, _)| guard.entry_sizes.get(k).copied())
            .unwrap_or(0);
        let base_total = guard.total_bytes - prev_node_bytes - prev_out_bytes;
        let after_node_total = base_total.saturating_add(node_bytes);
        if after_node_total > self.config.max_total_bytes {
            return Err(ContextError::SizeLimitExceeded {
                key: node_key,
                actual_bytes: after_node_total,
                limit_bytes: self.config.max_total_bytes,
            });
        }

        let final_total = match &out_entry {
            Some((out_key, _, out_bytes)) => {
                let total = after_node_total.saturating_add(*out_bytes);
                if total > self.config.max_total_bytes {
                    return Err(ContextError::SizeLimitExceeded {
                        key: out_key.clone(),
                        actual_bytes: total,
                        limit_bytes: self.config.max_total_bytes,
                    });
                }
                total
            }
            None => after_node_total,
        };

        guard.entries.insert(node_key.clone(), node_value);
        guard.entry_sizes.insert(node_key, node_bytes);
        if let Some((out_key, out_value, out_bytes)) = out_entry {
            guard.entries.insert(out_key.clone(), out_value);
            guard.entry_sizes.insert(out_key, out_bytes);
        }
        guard.total_bytes = final_total;
        Ok(())
    }

    pub fn resolve_inputs(
        &self,
        keys: &[String],
    ) -> Result<BTreeMap<String, serde_json::Value>, ContextError> {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut resolved = BTreeMap::new();
        for key in keys {
            let value = guard
                .entries
                .get(key)
                .ok_or_else(|| ContextError::MissingKey(key.clone()))?;
            resolved.insert(key.clone(), value.clone());
        }
        Ok(resolved)
    }

    pub fn render_prompt(
        template: &str,
        inputs: &BTreeMap<String, serde_json::Value>,
    ) -> Result<String, ContextError> {
        render_prompt(template, inputs)
    }

    pub fn extract_placeholders(template: &str) -> Result<Vec<String>, ContextError> {
        extract_placeholders(template)
    }

    pub fn snapshot(&self) -> serde_json::Value {
        let guard = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let map: serde_json::Map<String, serde_json::Value> = guard
            .entries
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        serde_json::Value::Object(map)
    }

    pub fn restore(&self, snapshot: serde_json::Value) -> Result<(), ContextError> {
        let obj = match snapshot {
            serde_json::Value::Object(map) => map,
            _ => {
                return Err(ContextError::Serialization(
                    "context snapshot must be a JSON object".to_owned(),
                ));
            }
        };
        let next_inner = build_context_inner(&self.config, obj)?;
        let mut guard = self.inner.write().unwrap_or_else(|e| e.into_inner());
        *guard = next_inner;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use agent_core::{ExecutionId, FinishReason, RecordedToolCall, TokenUsage};
    use serde_json::json;

    use super::*;

    fn sample_response(output: &str) -> AgentResponse {
        let mut metadata = BTreeMap::new();
        metadata.insert("model".to_owned(), json!("mock-v1"));
        AgentResponse {
            execution_id: ExecutionId::from("exec-1"),
            output: output.to_owned(),
            finish_reason: FinishReason::Completed,
            usage: Some(TokenUsage {
                input_tokens: 12,
                output_tokens: 34,
            }),
            tool_calls: vec![RecordedToolCall {
                name: "search".to_owned(),
                arguments: json!({"q": "rust"}),
            }],
            metadata,
        }
    }

    #[test]
    fn default_config_uses_spec_limits() {
        let cfg = ContextConfig::default();
        assert_eq!(cfg.max_entry_bytes, 1024 * 1024);
        assert_eq!(cfg.max_total_bytes, 16 * 1024 * 1024);
    }

    #[test]
    fn validates_keys_on_set_and_from_initial() {
        let ctx = ContextManager::default();
        for valid in ["a", "step_1", "nodes.fetch-1", "αβγ_1.2-3"] {
            assert!(
                ctx.set(valid, json!(1)).is_ok(),
                "expected valid key {valid}"
            );
        }
        for invalid in [
            "",
            "has space",
            "has\ttab",
            "has\nnewline",
            "bad{key",
            "bad}key",
            "bad/key",
            "bad:key",
        ] {
            let err = ctx.set(invalid, json!(1)).unwrap_err();
            assert_eq!(err, ContextError::InvalidKey(invalid.to_owned()));
        }

        let mut initial = BTreeMap::new();
        initial.insert("good_key".to_owned(), json!("ok"));
        initial.insert("bad key".to_owned(), json!("nope"));
        let err = ContextManager::from_initial(ContextConfig::default(), initial).unwrap_err();
        assert_eq!(err, ContextError::InvalidKey("bad key".to_owned()));
    }

    #[test]
    fn enforces_entry_and_total_byte_caps_with_replacement_math() {
        let cfg = ContextConfig {
            max_entry_bytes: 20,
            max_total_bytes: 25,
        };
        let ctx = ContextManager::new(cfg);

        // "k" (1) + "\"1234567890\"" (12) = 13 bytes
        ctx.set("k", json!("1234567890")).unwrap();
        // "m" (1) + "\"1234567\"" (9) = 10 bytes -> total 23
        ctx.set("m", json!("1234567")).unwrap();

        // Replacing "k" with 15-byte entry: 23 - 13 + 15 = 25 <= 25 (must succeed)
        ctx.set("k", json!("123456789012")).unwrap();
        assert_eq!(ctx.get("k"), Some(json!("123456789012")));

        // Replacing "k" with 16-byte entry: 25 - 15 + 16 = 26 > 25 (must fail, keeping old value)
        let err = ctx.set("k", json!("1234567890123")).unwrap_err();
        assert_eq!(
            err,
            ContextError::SizeLimitExceeded {
                key: "k".to_owned(),
                actual_bytes: 26,
                limit_bytes: 25,
            }
        );
        assert_eq!(ctx.get("k"), Some(json!("123456789012")));

        // Entry exceeding max_entry_bytes (20): "x" (1) + 20-byte string literal = 21
        let err = ctx.set("x", json!("123456789012345678")).unwrap_err();
        assert_eq!(
            err,
            ContextError::SizeLimitExceeded {
                key: "x".to_owned(),
                actual_bytes: 21,
                limit_bytes: 20,
            }
        );
        assert_eq!(ctx.get("x"), None);
    }

    #[test]
    fn from_initial_enforces_byte_caps() {
        let mut initial = BTreeMap::new();
        initial.insert("a".to_owned(), json!("12345678"));
        initial.insert("b".to_owned(), json!("12345678"));

        let err = ContextManager::from_initial(
            ContextConfig {
                max_entry_bytes: 20,
                max_total_bytes: 15,
            },
            initial,
        )
        .unwrap_err();
        assert!(matches!(err, ContextError::SizeLimitExceeded { .. }));
    }

    #[test]
    fn merge_node_output_stores_structured_record_and_output_key() {
        let ctx = ContextManager::default();
        let resp = sample_response("summary text");

        ctx.merge_node_output("fetch", Some("fetched"), &resp)
            .unwrap();
        assert_eq!(ctx.get("fetched"), Some(json!("summary text")));

        let node_val = ctx.get("nodes.fetch").unwrap();
        assert_eq!(node_val["output"], json!("summary text"));
        assert_eq!(node_val["finish_reason"], json!("Completed"));
        assert_eq!(
            node_val["usage"],
            json!({"input_tokens": 12, "output_tokens": 34})
        );
        assert_eq!(
            node_val["tool_calls"],
            json!([{"name": "search", "arguments": {"q": "rust"}}])
        );
        assert_eq!(node_val["metadata"], json!({"model": "mock-v1"}));

        ctx.merge_node_output("summarize", None, &resp).unwrap();
        assert!(ctx.get("nodes.summarize").is_some());
    }

    #[test]
    fn merge_node_output_is_atomic_on_invalid_or_reserved_output_key() {
        let ctx = ContextManager::default();
        let resp = sample_response("hello");

        let err = ctx
            .merge_node_output("fetch", Some("nodes.other"), &resp)
            .unwrap_err();
        assert_eq!(err, ContextError::InvalidKey("nodes.other".to_owned()));
        assert_eq!(ctx.get("nodes.fetch"), None);
        assert_eq!(ctx.get("nodes.other"), None);

        let err = ctx
            .merge_node_output("fetch", Some("nodes.fetch"), &resp)
            .unwrap_err();
        assert_eq!(err, ContextError::InvalidKey("nodes.fetch".to_owned()));
        assert_eq!(ctx.get("nodes.fetch"), None);

        let err = ctx
            .merge_node_output("fetch", Some("bad key"), &resp)
            .unwrap_err();
        assert_eq!(err, ContextError::InvalidKey("bad key".to_owned()));
        assert_eq!(ctx.get("nodes.fetch"), None);

        let err = ctx.merge_node_output("", Some("ok"), &resp).unwrap_err();
        assert_eq!(err, ContextError::InvalidKey(String::new()));
        assert_eq!(ctx.get("ok"), None);
    }

    #[test]
    fn merge_node_output_is_atomic_on_size_limit_exceeded() {
        let resp = sample_response("ok");
        let probe = ContextManager::default();
        probe.merge_node_output("fetch", None, &resp).unwrap();
        let node_entry_bytes = "nodes.fetch".len()
            + serde_json::to_vec(&probe.get("nodes.fetch").unwrap())
                .unwrap()
                .len();

        // Case 1: output_key alone exceeds max_entry_bytes while nodes.fetch fits.
        let long_key = "a_very_long_output_key_name";
        let out_entry_bytes = long_key.len() + serde_json::to_vec(&json!("ok")).unwrap().len();
        assert!(node_entry_bytes > out_entry_bytes || out_entry_bytes <= node_entry_bytes + 32);
        let ctx1 = ContextManager::new(ContextConfig {
            max_entry_bytes: node_entry_bytes,
            max_total_bytes: node_entry_bytes * 4,
        });
        let huge_output_key = "k".repeat(node_entry_bytes);
        let err = ctx1
            .merge_node_output("fetch", Some(&huge_output_key), &resp)
            .unwrap_err();
        assert!(matches!(err, ContextError::SizeLimitExceeded { .. }));
        assert_eq!(ctx1.get("nodes.fetch"), None);
        assert_eq!(ctx1.get(&huge_output_key), None);

        // Case 2: nodes.fetch fits alone and output_key fits alone, but together exceed max_total_bytes.
        let ctx2 = ContextManager::new(ContextConfig {
            max_entry_bytes: node_entry_bytes + 64,
            max_total_bytes: node_entry_bytes + 2,
        });
        ctx2.set("nodes.fetch", json!("prev_node")).unwrap();
        ctx2.set("out", json!("prev_out")).unwrap();

        let err = ctx2
            .merge_node_output("fetch", Some("out"), &resp)
            .unwrap_err();
        assert!(matches!(err, ContextError::SizeLimitExceeded { .. }));
        assert_eq!(ctx2.get("nodes.fetch"), Some(json!("prev_node")));
        assert_eq!(ctx2.get("out"), Some(json!("prev_out")));

        // Case 3: replacing both nodes.fetch and out succeeds when combined new total fits max_total_bytes
        // even if old_out + new_node temporarily exceeds max_total_bytes.
        let out_bytes = "out".len() + serde_json::to_vec(&json!("ok")).unwrap().len();
        let combined_bytes = node_entry_bytes + out_bytes;
        let ctx3 = ContextManager::new(ContextConfig {
            max_entry_bytes: node_entry_bytes + 64,
            max_total_bytes: combined_bytes,
        });
        ctx3.set("nodes.fetch", json!("x")).unwrap();
        ctx3.set("out", json!("y".repeat(node_entry_bytes - 25)))
            .unwrap();
        ctx3.merge_node_output("fetch", Some("out"), &resp).unwrap();
        assert_eq!(ctx3.get("out"), Some(json!("ok")));
        assert_eq!(ctx3.get("nodes.fetch").unwrap()["output"], json!("ok"));
    }

    #[test]
    fn resolve_inputs_returns_requested_keys_or_missing_error() {
        let ctx = ContextManager::default();
        ctx.set("a", json!(1)).unwrap();
        ctx.set("b", json!("two")).unwrap();
        ctx.set("c", json!(true)).unwrap();

        let resolved = ctx
            .resolve_inputs(&["a".to_owned(), "c".to_owned()])
            .unwrap();
        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved.get("a"), Some(&json!(1)));
        assert_eq!(resolved.get("c"), Some(&json!(true)));
        assert!(!resolved.contains_key("b"));

        let err = ctx
            .resolve_inputs(&["a".to_owned(), "missing".to_owned()])
            .unwrap_err();
        assert_eq!(err, ContextError::MissingKey("missing".to_owned()));
    }

    #[test]
    fn render_prompt_handles_json_literals_escapes_and_single_pass_substitution() {
        let mut inputs = BTreeMap::new();
        inputs.insert("name".to_owned(), json!("Alice"));
        inputs.insert("empty".to_owned(), serde_json::Value::Null);
        inputs.insert("count".to_owned(), json!(42));
        inputs.insert("flag".to_owned(), json!(true));
        inputs.insert("items".to_owned(), json!([1, 2]));
        inputs.insert("obj".to_owned(), json!({"nested": "v"}));
        inputs.insert("injected".to_owned(), json!("{{secret}} \\{{esc}}"));
        inputs.insert("secret".to_owned(), json!("DO_NOT_LEAK"));

        let tpl = r#"{"a":{"b":1},"user":"{{name}}","nil":"{{empty}}","n":{{count}},"ok":{{flag}},"arr":{{items}},"obj":{{obj}},"raw":"\{{literal\}}","inj":"{{injected}}"}"#;
        let rendered = ContextManager::render_prompt(tpl, &inputs).unwrap();
        assert_eq!(
            rendered,
            r#"{"a":{"b":1},"user":"Alice","nil":"","n":42,"ok":true,"arr":[1,2],"obj":{"nested":"v"},"raw":"{{literal}}","inj":"{{secret}} \{{esc}}"}"#
        );

        let escaped = ContextManager::render_prompt(r"\{{not_a_var\}} }} { }", &inputs).unwrap();
        assert_eq!(escaped, "{{not_a_var}} }} { }");

        let tight_brace = ContextManager::render_prompt(r#"{"k":{{count}}}"#, &inputs).unwrap();
        assert_eq!(tight_brace, r#"{"k":42}"#);
    }

    #[test]
    fn extract_placeholders_and_template_validation_errors() {
        let keys = ContextManager::extract_placeholders(
            r#"{"a":{"b":1}} \{{ignored\}} {{first}} and {{second.key}} and {{first}}"#,
        )
        .unwrap();
        assert_eq!(keys, vec!["first", "second.key", "first"]);

        for bad in [
            "unclosed {{foo",
            "single close {{foo}",
            "empty {{}}",
            "space {{foo bar}}",
            "leading space {{ foo}}",
            "newline {{foo\nbar}}",
            "nested open {{{foo}}}",
            "open inside {{a{b}}",
            "close inside {{a}b}}",
        ] {
            let err_extract = ContextManager::extract_placeholders(bad).unwrap_err();
            assert!(
                matches!(err_extract, ContextError::InvalidTemplate(_)),
                "expected InvalidTemplate for {bad:?}, got {err_extract:?}"
            );
            let err_render = ContextManager::render_prompt(bad, &BTreeMap::new()).unwrap_err();
            assert!(
                matches!(err_render, ContextError::InvalidTemplate(_)),
                "expected InvalidTemplate for {bad:?}, got {err_render:?}"
            );
        }

        let err = ContextManager::render_prompt("hello {{missing}}", &BTreeMap::new()).unwrap_err();
        assert_eq!(err, ContextError::MissingKey("missing".to_owned()));
    }

    #[test]
    fn snapshot_and_restore_round_trip_and_atomic_failures() {
        let ctx = ContextManager::new(ContextConfig {
            max_entry_bytes: 32,
            max_total_bytes: 64,
        });
        ctx.set("alpha", json!("one")).unwrap();
        ctx.set("beta", json!(2)).unwrap();

        let snap = ctx.snapshot();
        let restored = ContextManager::new(ContextConfig {
            max_entry_bytes: 32,
            max_total_bytes: 64,
        });
        restored.restore(snap.clone()).unwrap();
        assert_eq!(restored.snapshot(), snap);

        // Non-object snapshot rejected atomically
        for non_obj in [json!(null), json!(42), json!("str"), json!([1, 2])] {
            let err = restored.restore(non_obj).unwrap_err();
            assert!(matches!(err, ContextError::Serialization(_)));
            assert_eq!(restored.snapshot(), snap);
        }

        // Invalid key in snapshot rejected atomically
        let err = restored
            .restore(json!({"valid": 1, "bad key": 2}))
            .unwrap_err();
        assert_eq!(err, ContextError::InvalidKey("bad key".to_owned()));
        assert_eq!(restored.snapshot(), snap);

        // Oversized entry in snapshot rejected atomically
        let err = restored
            .restore(json!({"valid": 1, "big": "012345678901234567890123456789"}))
            .unwrap_err();
        assert!(matches!(err, ContextError::SizeLimitExceeded { .. }));
        assert_eq!(restored.snapshot(), snap);

        // Cumulative total exceeded in snapshot rejected atomically
        let err = restored
            .restore(json!({
                "k1": "12345678901234567890",
                "k2": "12345678901234567890",
                "k3": "12345678901234567890"
            }))
            .unwrap_err();
        assert!(matches!(err, ContextError::SizeLimitExceeded { .. }));
        assert_eq!(restored.snapshot(), snap);
    }

    #[test]
    fn recovers_from_poisoned_rwlock() {
        let ctx = ContextManager::default();
        ctx.set("survived", json!("yes")).unwrap();

        let poisoned = Arc::clone(&ctx.inner);
        let _ = std::thread::spawn(move || {
            let _guard = poisoned.write().unwrap();
            panic!("poison lock intentionally");
        })
        .join();

        assert!(ctx.inner.is_poisoned());
        assert_eq!(ctx.get("survived"), Some(json!("yes")));
        ctx.set("after", json!(true)).unwrap();
        assert_eq!(ctx.get("after"), Some(json!(true)));
    }
}

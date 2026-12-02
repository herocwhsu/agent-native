use serde::de::DeserializeOwned;
use serde::Serialize;

pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 512 * 1024;

pub fn to_prompt_safe_json<T: Serialize>(value: &T) -> Result<String, serde_json::Error> {
    let raw = serde_json::to_string(value)?;
    let mut escaped = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '<' => escaped.push_str("\\u003c"),
            '>' => escaped.push_str("\\u003e"),
            '&' => escaped.push_str("\\u0026"),
            _ => escaped.push(ch),
        }
    }
    Ok(escaped)
}

pub fn escape_prompt_delimiters(s: &str) -> String {
    let mut escaped = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

pub fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn opening_fence_kind(line: &str) -> Option<bool> {
    let trimmed = line.trim();
    if !trimmed.starts_with("```") {
        return None;
    }
    let rest = &trimmed[3..];
    if rest.contains("```") {
        return None;
    }
    Some(trimmed == "```" || trimmed.eq_ignore_ascii_case("```json"))
}

pub fn extract_json<T: DeserializeOwned>(raw: &str, max_bytes: usize) -> Result<T, String> {
    if max_bytes == 0 {
        return Err("max_bytes must be greater than 0".to_owned());
    }
    if raw.len() > max_bytes {
        return Err(format!(
            "payload size {} bytes exceeds limit of {} bytes",
            raw.len(),
            max_bytes
        ));
    }

    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("no valid JSON payload found".to_owned());
    }

    if let Ok(parsed) = serde_json::from_str::<T>(trimmed) {
        return Ok(parsed);
    }

    let mut blocks: Vec<String> = Vec::new();
    let mut in_fence: Option<bool> = None;
    let mut current_lines: Vec<&str> = Vec::new();

    for line in raw.lines() {
        match in_fence {
            None => {
                if let Some(is_json_candidate) = opening_fence_kind(line) {
                    in_fence = Some(is_json_candidate);
                    current_lines.clear();
                }
            }
            Some(is_json_candidate) => {
                if line.trim() == "```" {
                    if is_json_candidate {
                        blocks.push(current_lines.join("\n"));
                    }
                    current_lines.clear();
                    in_fence = None;
                } else if is_json_candidate {
                    current_lines.push(line);
                }
            }
        }
    }

    let mut parsed_matches: Vec<T> = Vec::new();
    for block in blocks {
        if let Ok(val) = serde_json::from_str::<T>(block.trim()) {
            parsed_matches.push(val);
        }
    }

    match parsed_matches.len() {
        0 => Err("no valid JSON payload found".to_owned()),
        1 => Ok(parsed_matches.into_iter().next().unwrap()),
        _ => Err("ambiguous multiple JSON payloads found".to_owned()),
    }
}

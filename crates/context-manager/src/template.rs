use std::collections::BTreeMap;

use crate::ContextError;

enum TemplateSegment<'a> {
    Literal(&'a str),
    Placeholder(&'a str),
}

fn find_placeholder_end(template: &str, key_start: usize) -> Result<usize, ContextError> {
    let mut j = key_start;
    while j < template.len() {
        let rest = &template[j..];
        if rest.starts_with("}}") {
            if j == key_start {
                return Err(ContextError::InvalidTemplate(
                    "empty placeholder '{{}}'".to_owned(),
                ));
            }
            return Ok(j);
        }
        let ch = rest.chars().next().expect("j < template.len()");
        if ch == '{' || ch == '}' || ch.is_whitespace() {
            return Err(ContextError::InvalidTemplate(format!(
                "invalid character {ch:?} inside placeholder at byte {j}"
            )));
        }
        j += ch.len_utf8();
    }
    Err(ContextError::InvalidTemplate(format!(
        "unclosed placeholder starting at byte {}",
        key_start - 2
    )))
}

fn scan_template(
    template: &str,
    mut on_segment: impl FnMut(TemplateSegment<'_>) -> Result<(), ContextError>,
) -> Result<(), ContextError> {
    let mut i = 0;
    let mut lit_start = 0;
    while i < template.len() {
        let rest = &template[i..];
        if rest.starts_with(r"\{{") {
            if lit_start < i {
                on_segment(TemplateSegment::Literal(&template[lit_start..i]))?;
            }
            on_segment(TemplateSegment::Literal("{{"))?;
            i += 3;
            lit_start = i;
        } else if rest.starts_with(r"\}}") {
            if lit_start < i {
                on_segment(TemplateSegment::Literal(&template[lit_start..i]))?;
            }
            on_segment(TemplateSegment::Literal("}}"))?;
            i += 3;
            lit_start = i;
        } else if rest.starts_with("{{") {
            if lit_start < i {
                on_segment(TemplateSegment::Literal(&template[lit_start..i]))?;
            }
            let key_start = i + 2;
            let key_end = find_placeholder_end(template, key_start)?;
            on_segment(TemplateSegment::Placeholder(&template[key_start..key_end]))?;
            i = key_end + 2;
            lit_start = i;
        } else {
            let ch = rest.chars().next().expect("i < template.len()");
            i += ch.len_utf8();
        }
    }
    if lit_start < template.len() {
        on_segment(TemplateSegment::Literal(&template[lit_start..]))?;
    }
    Ok(())
}

pub fn render_prompt(
    template: &str,
    inputs: &BTreeMap<String, serde_json::Value>,
) -> Result<String, ContextError> {
    let mut output = String::with_capacity(template.len());
    scan_template(template, |segment| {
        match segment {
            TemplateSegment::Literal(lit) => output.push_str(lit),
            TemplateSegment::Placeholder(key) => {
                let value = inputs
                    .get(key)
                    .ok_or_else(|| ContextError::MissingKey(key.to_owned()))?;
                match value {
                    serde_json::Value::String(s) => output.push_str(s),
                    serde_json::Value::Null => {}
                    other => output.push_str(&serde_json::to_string(other)?),
                }
            }
        }
        Ok(())
    })?;
    Ok(output)
}

pub fn extract_placeholders(template: &str) -> Result<Vec<String>, ContextError> {
    let mut keys = Vec::new();
    scan_template(template, |segment| {
        if let TemplateSegment::Placeholder(key) = segment {
            keys.push(key.to_owned());
        }
        Ok(())
    })?;
    Ok(keys)
}

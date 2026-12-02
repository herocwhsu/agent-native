use serde_json::Value;

use crate::{CliError, OutputFormat};

pub fn render_output(value: &Value, format: OutputFormat) -> Result<String, CliError> {
    match format {
        OutputFormat::Json => Ok(serde_json::to_string_pretty(value)?),
        OutputFormat::Table => Ok(render_table(value)),
    }
}

fn render_table(value: &Value) -> String {
    match value {
        Value::Array(rows) if rows.is_empty() => "No results.".into(),
        Value::Array(rows) if rows.iter().all(Value::is_object) => render_object_rows(rows),
        Value::Object(_) => render_object_rows(std::slice::from_ref(value)),
        Value::Array(rows) => rows.iter().map(cell).collect::<Vec<_>>().join("\n"),
        _ => cell(value),
    }
}

fn render_object_rows(rows: &[Value]) -> String {
    let mut headers = Vec::new();
    for row in rows {
        if let Some(object) = row.as_object() {
            for key in object.keys() {
                if !headers.contains(key) {
                    headers.push(key.clone());
                }
            }
        }
    }
    let widths = headers
        .iter()
        .map(|header| {
            rows.iter()
                .filter_map(Value::as_object)
                .map(|row| row.get(header).map_or(0, |value| cell(value).len()))
                .fold(header.len(), usize::max)
        })
        .collect::<Vec<_>>();
    let line = |cells: Vec<String>| {
        cells
            .into_iter()
            .zip(&widths)
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect::<Vec<_>>()
            .join("  ")
            .trim_end()
            .to_owned()
    };
    let mut output = vec![
        line(headers.clone()),
        line(widths.iter().map(|width| "-".repeat(*width)).collect()),
    ];
    for row in rows {
        let object = row.as_object().expect("object rows checked");
        output.push(line(
            headers
                .iter()
                .map(|header| object.get(header).map_or_else(String::new, cell))
                .collect(),
        ));
    }
    output.join("\n")
}

fn cell(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(value) => value.clone(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        _ => serde_json::to_string(value).unwrap_or_default(),
    }
}

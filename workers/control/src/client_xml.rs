use serde_json::Value;
use worker::{Response, Result};

pub(crate) async fn encode(mut response: Response, mode: &str) -> Result<Response> {
    let status = response.status_code();
    let headers = response.headers().clone();
    let value: Value = response.json().await?;
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
    match &value {
        Value::Object(fields) if mode == "get_files" && fields.contains_key("files") => {
            element(&mut xml, "files", &fields["files"]);
        }
        Value::Object(fields)
            if fields.len() == 1 && !fields.get("status").is_some_and(Value::is_boolean) =>
        {
            for (name, value) in fields {
                element(&mut xml, name, value);
            }
        }
        _ => element(&mut xml, "result", &value),
    }
    headers.set("content-type", "text/xml; charset=utf-8")?;
    headers.delete("content-length")?;
    Ok(Response::ok(xml)?.with_status(status).with_headers(headers))
}

fn element(xml: &mut String, name: &str, value: &Value) {
    // All compatibility keys are defined in the Worker. Constrain element names
    // here as well in case a future response includes keys from remote data.
    let valid_name = name.bytes().enumerate().all(|(index, byte)| {
        byte.is_ascii_alphabetic()
            || byte == b'_'
            || (index > 0 && (byte.is_ascii_digit() || matches!(byte, b'-' | b'.')))
    });
    let tag = if name.is_empty() || !valid_name {
        "entry"
    } else {
        name
    };
    xml.push('<');
    xml.push_str(tag);
    xml.push('>');
    match value {
        Value::Object(fields) => {
            for (name, value) in fields {
                element(xml, name, value);
            }
        }
        Value::Array(values) => {
            let item = match name {
                "slots" => "slot",
                "nzo_ids" => "nzo_id",
                "nzf_ids" => "nzf_id",
                "files" => "file",
                "categories" => "category",
                "servers" => "server",
                _ => "item",
            };
            for value in values {
                element(xml, item, value);
            }
        }
        Value::String(value) => {
            for ch in value.chars() {
                match ch {
                    '&' => xml.push_str("&amp;"),
                    '<' => xml.push_str("&lt;"),
                    '>' => xml.push_str("&gt;"),
                    '\t'
                    | '\r'
                    | '\n'
                    | '\u{20}'..='\u{d7ff}'
                    | '\u{e000}'..='\u{fffd}'
                    | '\u{10000}'..='\u{10ffff}' => xml.push(ch),
                    _ => xml.push('\u{fffd}'),
                }
            }
        }
        Value::Number(_) => xml.push_str(&value.to_string()),
        Value::Bool(value) => xml.push_str(if *value { "True" } else { "False" }),
        Value::Null => {}
    }
    xml.push_str("</");
    xml.push_str(tag);
    xml.push('>');
}

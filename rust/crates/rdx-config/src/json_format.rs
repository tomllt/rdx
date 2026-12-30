//! `fastjson2`-compatible JSON pre-normalization and exact Addax `toJSON()` / `beautify()`
//! serialization.

use serde_json::Value;

/// Pre-normalizes `fastjson2`-flavored JSON into strict RFC 8259 JSON:
/// - Strips `// ...` single-line comments outside string literals
/// - Converts single-quoted `'...'` strings/keys into double-quoted `"..."` strings
/// - Strips trailing commas before `}` or `]` outside string literals
///
/// Block comments (`/* ... */`) and unquoted object keys are intentionally NOT rewritten,
/// matching `fastjson2` 2.0.67 default `JSON.parse` rejection behavior.
#[must_use]
pub fn normalize_fastjson(input: &str) -> String {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0;

    while i < len {
        let b = bytes[i];
        match b {
            b'"' => {
                // Double-quoted string: copy verbatim including escapes.
                out.push('"');
                i += 1;
                while i < len {
                    let ch = input[i..].chars().next();
                    let Some(c) = ch else {
                        break;
                    };
                    out.push(c);
                    i += c.len_utf8();
                    if c == '\\' {
                        if let Some(next) = input[i..].chars().next() {
                            out.push(next);
                            i += next.len_utf8();
                        }
                    } else if c == '"' {
                        break;
                    }
                }
            }
            b'\'' => {
                // Single-quoted string: convert to valid JSON double-quoted string.
                out.push('"');
                i += 1;
                while i < len {
                    let ch = input[i..].chars().next();
                    let Some(c) = ch else {
                        break;
                    };
                    i += c.len_utf8();
                    if c == '\\' {
                        if let Some(next) = input[i..].chars().next() {
                            i += next.len_utf8();
                            if next == '\'' {
                                out.push('\'');
                            } else {
                                out.push('\\');
                                out.push(next);
                            }
                        } else {
                            out.push('\\');
                        }
                    } else if c == '\'' {
                        out.push('"');
                        break;
                    } else if c == '"' {
                        out.push('\\');
                        out.push('"');
                    } else {
                        out.push(c);
                    }
                }
            }
            b'/' if i + 1 < len && bytes[i + 1] == b'/' => {
                // Single-line comment: skip until newline (keep newline).
                i += 2;
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b',' => {
                // Check if this comma is a trailing comma before `}` or `]`.
                let mut look = i + 1;
                loop {
                    while look < len && bytes[look].is_ascii_whitespace() {
                        look += 1;
                    }
                    if look + 1 < len && bytes[look] == b'/' && bytes[look + 1] == b'/' {
                        look += 2;
                        while look < len && bytes[look] != b'\n' {
                            look += 1;
                        }
                    } else {
                        break;
                    }
                }
                if look < len && (bytes[look] == b'}' || bytes[look] == b']') {
                    // Drop trailing comma.
                    i += 1;
                } else {
                    out.push(',');
                    i += 1;
                }
            }
            _ => {
                if let Some(c) = input[i..].chars().next() {
                    out.push(c);
                    i += c.len_utf8();
                } else {
                    break;
                }
            }
        }
    }

    out
}

/// Serializes `value` as compact JSON matching `fastjson2` `JSON.toJSONString`:
/// map entries whose value is `null` are omitted, while `null` array elements are kept.
#[must_use]
pub fn serialize_compact(value: &Value) -> String {
    let mut out = String::new();
    write_compact(value, &mut out);
    out
}

fn write_compact(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(_) => {
            // INFALLIBLE: serializing a `serde_json::Value::String` never fails.
            let encoded = serde_json::to_string(value).expect("string serialization is infallible");
            out.push_str(&encoded);
        }
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_compact(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            let mut first = true;
            for (key, val) in map {
                if val.is_null() {
                    continue;
                }
                if !first {
                    out.push(',');
                }
                first = false;
                // INFALLIBLE: serializing a `&str` to JSON never fails.
                let encoded_key =
                    serde_json::to_string(key).expect("key serialization is infallible");
                out.push_str(&encoded_key);
                out.push(':');
                write_compact(val, out);
            }
            out.push('}');
        }
    }
}

/// Serializes `value` in Addax's exact `beautify()` format (`JSONWriter.Feature.PrettyFormat`):
/// - `\t` indentation per nesting level
/// - `"key":value` with no space after `:`
/// - Key insertion order preserved
/// - `null` object entries omitted; `null` array elements preserved
#[must_use]
pub fn serialize_beautify(value: &Value) -> String {
    let mut out = String::new();
    write_pretty(value, 0, &mut out);
    out
}

fn push_indent(out: &mut String, depth: usize) {
    for _ in 0..depth {
        out.push('\t');
    }
}

fn write_pretty(value: &Value, depth: usize, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => out.push_str(&n.to_string()),
        Value::String(_) => {
            // INFALLIBLE: serializing a `serde_json::Value::String` never fails.
            let encoded = serde_json::to_string(value).expect("string serialization is infallible");
            out.push_str(&encoded);
        }
        Value::Array(items) => {
            if items.is_empty() {
                out.push_str("[]");
                return;
            }
            out.push_str("[\n");
            let last = items.len() - 1;
            for (idx, item) in items.iter().enumerate() {
                push_indent(out, depth + 1);
                write_pretty(item, depth + 1, out);
                if idx < last {
                    out.push(',');
                }
                out.push('\n');
            }
            push_indent(out, depth);
            out.push(']');
        }
        Value::Object(map) => {
            let entries: Vec<(&String, &Value)> =
                map.iter().filter(|(_, v)| !v.is_null()).collect();
            if entries.is_empty() {
                out.push_str("{}");
                return;
            }
            out.push_str("{\n");
            let last = entries.len() - 1;
            for (idx, (key, val)) in entries.into_iter().enumerate() {
                push_indent(out, depth + 1);
                // INFALLIBLE: serializing a `&str` to JSON never fails.
                let encoded_key =
                    serde_json::to_string(key).expect("key serialization is infallible");
                out.push_str(&encoded_key);
                out.push(':');
                write_pretty(val, depth + 1, out);
                if idx < last {
                    out.push(',');
                }
                out.push('\n');
            }
            push_indent(out, depth);
            out.push('}');
        }
    }
}

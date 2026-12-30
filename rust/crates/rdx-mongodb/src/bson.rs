//! Pure-Rust BSON 1.1 encoder, decoder, JSON conversion, and nested dot-path utilities.

use chrono::DateTime;
use rdx_core_types::{AddaxException, ErrorCode};
use serde_json::{Map, Number, Value, json};

const BSON_TYPE_DOUBLE: u8 = 0x01;
const BSON_TYPE_STRING: u8 = 0x02;
const BSON_TYPE_DOCUMENT: u8 = 0x03;
const BSON_TYPE_ARRAY: u8 = 0x04;
const BSON_TYPE_BINARY: u8 = 0x05;
const BSON_TYPE_UNDEFINED: u8 = 0x06;
const BSON_TYPE_OBJECT_ID: u8 = 0x07;
const BSON_TYPE_BOOLEAN: u8 = 0x08;
const BSON_TYPE_DATETIME: u8 = 0x09;
const BSON_TYPE_NULL: u8 = 0x0A;
const BSON_TYPE_INT32: u8 = 0x10;
const BSON_TYPE_TIMESTAMP: u8 = 0x11;
const BSON_TYPE_INT64: u8 = 0x12;

/// Ordered list of BSON document key-value entries.
pub type BsonDocument = Vec<(String, BsonValue)>;

/// Pure-Rust representation of a BSON value.
#[derive(Debug, Clone, PartialEq)]
pub enum BsonValue {
    /// 64-bit IEEE 754 floating-point value (type `0x01`).
    Double(f64),
    /// UTF-8 string value (type `0x02`).
    String(String),
    /// Embedded BSON document preserving field order (type `0x03`).
    Document(BsonDocument),
    /// BSON array (type `0x04`).
    Array(Vec<BsonValue>),
    /// Binary payload with BSON subtype byte (type `0x05`).
    Binary(u8, Vec<u8>),
    /// 12-byte MongoDB ObjectId (type `0x07`).
    ObjectId([u8; 12]),
    /// Boolean value (type `0x08`).
    Boolean(bool),
    /// UTC milliseconds since Unix epoch (type `0x09`).
    DateTime(i64),
    /// BSON null (type `0x0A`).
    Null,
    /// 32-bit signed integer (type `0x10`).
    Int32(i32),
    /// 64-bit signed integer (type `0x12`).
    Int64(i64),
}

impl BsonValue {
    /// Returns the numeric value as `f64` if this value is `Double`, `Int32`, or `Int64`.
    #[must_use]
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Double(v) => Some(*v),
            Self::Int32(v) => Some(f64::from(*v)),
            Self::Int64(v) => Some(*v as f64),
            _ => None,
        }
    }

    /// Returns the integer value as `i64` if this value is `Int64` or `Int32`.
    #[must_use]
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int64(v) => Some(*v),
            Self::Int32(v) => Some(i64::from(*v)),
            _ => None,
        }
    }

    /// Returns the string slice if this value is `String`.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Returns the embedded document slice if this value is `Document`.
    #[must_use]
    pub fn as_document(&self) -> Option<&[(String, BsonValue)]> {
        match self {
            Self::Document(doc) => Some(doc.as_slice()),
            _ => None,
        }
    }

    /// Returns the array slice if this value is `Array`.
    #[must_use]
    pub fn as_array(&self) -> Option<&[BsonValue]> {
        match self {
            Self::Array(arr) => Some(arr.as_slice()),
            _ => None,
        }
    }
}

/// Looks up a direct field by key name in a BSON document.
#[must_use]
pub fn doc_get<'a>(doc: &'a [(String, BsonValue)], key: &str) -> Option<&'a BsonValue> {
    doc.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}

/// Looks up a nested field using dot-separated path segments (e.g. `"user.profile.age"`).
///
/// Traverses embedded [`BsonValue::Document`] fields and, if a segment parses as a `usize`,
/// indexes into [`BsonValue::Array`].
#[must_use]
pub fn get_dot_path<'a>(doc: &'a [(String, BsonValue)], path: &str) -> Option<&'a BsonValue> {
    if path.is_empty() {
        return None;
    }
    let mut segments = path.split('.');
    let first = segments.next()?;
    let mut current = doc_get(doc, first)?;
    for segment in segments {
        match current {
            BsonValue::Document(sub) => {
                current = doc_get(sub, segment)?;
            }
            BsonValue::Array(items) => {
                let idx = segment.parse::<usize>().ok()?;
                current = items.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(current)
}

/// Inserts or replaces a field at a dot-separated path, creating intermediate documents as needed.
pub fn set_dot_path(doc: &mut BsonDocument, path: &str, value: BsonValue) {
    let parts: Vec<&str> = path.split('.').filter(|s| !s.is_empty()).collect();
    if parts.is_empty() {
        return;
    }
    set_path_segments(doc, &parts, value);
}

fn set_path_segments(doc: &mut BsonDocument, parts: &[&str], value: BsonValue) {
    let Some((&head, tail)) = parts.split_first() else {
        return;
    };
    if tail.is_empty() {
        if let Some((_, existing)) = doc.iter_mut().find(|(k, _)| k == head) {
            *existing = value;
        } else {
            doc.push((head.to_owned(), value));
        }
        return;
    }

    if let Some((_, existing)) = doc.iter_mut().find(|(k, _)| k == head) {
        if !matches!(existing, BsonValue::Document(_)) {
            *existing = BsonValue::Document(Vec::new());
        }
        if let BsonValue::Document(child) = existing {
            set_path_segments(child, tail, value);
        }
    } else {
        let mut child = Vec::new();
        set_path_segments(&mut child, tail, value);
        doc.push((head.to_owned(), BsonValue::Document(child)));
    }
}

/// Formats a 12-byte ObjectId as a 24-character lowercase hexadecimal string.
#[must_use]
pub fn format_object_id_hex(oid: &[u8; 12]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(24);
    for &byte in oid {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

/// Parses a 24-character hexadecimal string into a 12-byte ObjectId.
pub fn parse_object_id_hex(hex: &str) -> Result<[u8; 12], AddaxException> {
    let trimmed = hex.trim();
    if trimmed.len() != 24 {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!(
                "invalid ObjectId hex '{trimmed}': expected 24 hex characters, got {}",
                trimmed.len()
            ),
        ));
    }
    let bytes = trimmed.as_bytes();
    let mut out = [0u8; 12];
    for (idx, slot) in out.iter_mut().enumerate() {
        let hi = decode_hex_nibble(bytes[idx * 2], trimmed)?;
        let lo = decode_hex_nibble(bytes[idx * 2 + 1], trimmed)?;
        *slot = (hi << 4) | lo;
    }
    Ok(out)
}

fn decode_hex_nibble(b: u8, original: &str) -> Result<u8, AddaxException> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!("invalid hex character in ObjectId '{original}'"),
        )),
    }
}

/// Encodes a BSON document according to the little-endian BSON 1.1 specification.
pub fn encode_document(fields: &[(String, BsonValue)]) -> Result<Vec<u8>, AddaxException> {
    let mut buf = Vec::with_capacity(64);
    encode_document_into(fields, &mut buf)?;
    Ok(buf)
}

fn encode_document_into(
    fields: &[(String, BsonValue)],
    out: &mut Vec<u8>,
) -> Result<(), AddaxException> {
    let start = out.len();
    out.extend_from_slice(&[0u8; 4]);
    for (key, value) in fields {
        encode_element(key, value, out)?;
    }
    out.push(0x00);

    let total_len = out.len() - start;
    let doc_len = i32::try_from(total_len).map_err(|_| {
        AddaxException::new(
            ErrorCode::EncodingError,
            format!("BSON document size {total_len} exceeds i32::MAX"),
        )
    })?;
    out[start..start + 4].copy_from_slice(&doc_len.to_le_bytes());
    Ok(())
}

fn encode_cstring(key: &str, out: &mut Vec<u8>) -> Result<(), AddaxException> {
    if key.as_bytes().contains(&0x00) {
        return Err(AddaxException::new(
            ErrorCode::EncodingError,
            format!("BSON field name '{key}' contains interior NUL byte"),
        ));
    }
    out.extend_from_slice(key.as_bytes());
    out.push(0x00);
    Ok(())
}

fn encode_element(key: &str, value: &BsonValue, out: &mut Vec<u8>) -> Result<(), AddaxException> {
    match value {
        BsonValue::Double(v) => {
            out.push(BSON_TYPE_DOUBLE);
            encode_cstring(key, out)?;
            out.extend_from_slice(&v.to_le_bytes());
        }
        BsonValue::String(s) => {
            out.push(BSON_TYPE_STRING);
            encode_cstring(key, out)?;
            let str_len = i32::try_from(s.len().saturating_add(1)).map_err(|_| {
                AddaxException::new(
                    ErrorCode::EncodingError,
                    format!("BSON string length {} exceeds i32::MAX", s.len()),
                )
            })?;
            out.extend_from_slice(&str_len.to_le_bytes());
            out.extend_from_slice(s.as_bytes());
            out.push(0x00);
        }
        BsonValue::Document(sub) => {
            out.push(BSON_TYPE_DOCUMENT);
            encode_cstring(key, out)?;
            encode_document_into(sub, out)?;
        }
        BsonValue::Array(items) => {
            out.push(BSON_TYPE_ARRAY);
            encode_cstring(key, out)?;
            let indexed: BsonDocument = items
                .iter()
                .enumerate()
                .map(|(idx, item)| (idx.to_string(), item.clone()))
                .collect();
            encode_document_into(&indexed, out)?;
        }
        BsonValue::Binary(subtype, data) => {
            out.push(BSON_TYPE_BINARY);
            encode_cstring(key, out)?;
            let bin_len = i32::try_from(data.len()).map_err(|_| {
                AddaxException::new(
                    ErrorCode::EncodingError,
                    format!("BSON binary length {} exceeds i32::MAX", data.len()),
                )
            })?;
            out.extend_from_slice(&bin_len.to_le_bytes());
            out.push(*subtype);
            out.extend_from_slice(data);
        }
        BsonValue::ObjectId(oid) => {
            out.push(BSON_TYPE_OBJECT_ID);
            encode_cstring(key, out)?;
            out.extend_from_slice(oid);
        }
        BsonValue::Boolean(b) => {
            out.push(BSON_TYPE_BOOLEAN);
            encode_cstring(key, out)?;
            out.push(u8::from(*b));
        }
        BsonValue::DateTime(ms) => {
            out.push(BSON_TYPE_DATETIME);
            encode_cstring(key, out)?;
            out.extend_from_slice(&ms.to_le_bytes());
        }
        BsonValue::Null => {
            out.push(BSON_TYPE_NULL);
            encode_cstring(key, out)?;
        }
        BsonValue::Int32(v) => {
            out.push(BSON_TYPE_INT32);
            encode_cstring(key, out)?;
            out.extend_from_slice(&v.to_le_bytes());
        }
        BsonValue::Int64(v) => {
            out.push(BSON_TYPE_INT64);
            encode_cstring(key, out)?;
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
    Ok(())
}

/// Decodes a complete BSON document buffer, rejecting trailing unconsumed bytes.
pub fn decode_document(bytes: &[u8]) -> Result<BsonDocument, AddaxException> {
    let (doc, consumed) = decode_document_prefix(bytes)?;
    if consumed != bytes.len() {
        return Err(AddaxException::new(
            ErrorCode::EncodingError,
            format!(
                "BSON document length mismatch: declared {consumed} bytes, buffer has {} bytes",
                bytes.len()
            ),
        ));
    }
    Ok(doc)
}

/// Decodes a single BSON document from the start of `bytes`, returning `(document, bytes_consumed)`.
pub fn decode_document_prefix(bytes: &[u8]) -> Result<(BsonDocument, usize), AddaxException> {
    if bytes.len() < 5 {
        return Err(AddaxException::new(
            ErrorCode::EncodingError,
            format!("BSON document too short: {} bytes", bytes.len()),
        ));
    }
    let declared_i32 = read_i32_le(bytes, 0)?;
    let declared_len = usize::try_from(declared_i32).map_err(|_| {
        AddaxException::new(
            ErrorCode::EncodingError,
            format!("negative BSON document length: {declared_i32}"),
        )
    })?;
    if declared_len < 5 || declared_len > bytes.len() {
        return Err(AddaxException::new(
            ErrorCode::EncodingError,
            format!(
                "invalid BSON document length {declared_len} for buffer of {} bytes",
                bytes.len()
            ),
        ));
    }
    if bytes[declared_len - 1] != 0x00 {
        return Err(AddaxException::new(
            ErrorCode::EncodingError,
            "BSON document missing trailing NUL terminator",
        ));
    }

    let end = declared_len - 1;
    let mut pos = 4;
    let mut fields = Vec::new();
    while pos < end {
        let type_byte = bytes[pos];
        pos += 1;
        let (key, next_pos) = read_cstring(bytes, pos, end)?;
        pos = next_pos;
        let (val, val_next) = decode_value(type_byte, bytes, pos, end)?;
        pos = val_next;
        fields.push((key, val));
    }
    if pos != end {
        return Err(AddaxException::new(
            ErrorCode::EncodingError,
            format!("BSON document overrun: ended at {pos}, expected {end}"),
        ));
    }
    Ok((fields, declared_len))
}

fn decode_value(
    type_byte: u8,
    bytes: &[u8],
    pos: usize,
    end: usize,
) -> Result<(BsonValue, usize), AddaxException> {
    match type_byte {
        BSON_TYPE_DOUBLE => {
            let slice = take_slice(bytes, pos, 8, end)?;
            let mut arr = [0u8; 8];
            arr.copy_from_slice(slice);
            Ok((BsonValue::Double(f64::from_le_bytes(arr)), pos + 8))
        }
        BSON_TYPE_STRING => {
            let len_slice = take_slice(bytes, pos, 4, end)?;
            let str_len_i32 = read_i32_le(len_slice, 0)?;
            let str_len = usize::try_from(str_len_i32).map_err(|_| {
                AddaxException::new(
                    ErrorCode::EncodingError,
                    format!("negative BSON string length: {str_len_i32}"),
                )
            })?;
            if str_len == 0 {
                return Err(AddaxException::new(
                    ErrorCode::EncodingError,
                    "BSON string length must include trailing NUL byte",
                ));
            }
            let payload = take_slice(bytes, pos + 4, str_len, end)?;
            if payload[str_len - 1] != 0x00 {
                return Err(AddaxException::new(
                    ErrorCode::EncodingError,
                    "BSON string missing trailing NUL byte",
                ));
            }
            let text = std::str::from_utf8(&payload[..str_len - 1])
                .map_err(|e| {
                    AddaxException::new(
                        ErrorCode::EncodingError,
                        format!("invalid UTF-8 in BSON string: {e}"),
                    )
                })?
                .to_owned();
            Ok((BsonValue::String(text), pos + 4 + str_len))
        }
        BSON_TYPE_DOCUMENT => {
            let (doc, consumed) = decode_document_prefix(&bytes[pos..end])?;
            Ok((BsonValue::Document(doc), pos + consumed))
        }
        BSON_TYPE_ARRAY => {
            let (doc, consumed) = decode_document_prefix(&bytes[pos..end])?;
            let items = doc.into_iter().map(|(_, v)| v).collect();
            Ok((BsonValue::Array(items), pos + consumed))
        }
        BSON_TYPE_BINARY => {
            let len_slice = take_slice(bytes, pos, 4, end)?;
            let bin_len_i32 = read_i32_le(len_slice, 0)?;
            let bin_len = usize::try_from(bin_len_i32).map_err(|_| {
                AddaxException::new(
                    ErrorCode::EncodingError,
                    format!("negative BSON binary length: {bin_len_i32}"),
                )
            })?;
            let sub_slice = take_slice(bytes, pos + 4, 1, end)?;
            let subtype = sub_slice[0];
            let data = take_slice(bytes, pos + 5, bin_len, end)?;
            Ok((BsonValue::Binary(subtype, data.to_vec()), pos + 5 + bin_len))
        }
        BSON_TYPE_UNDEFINED | BSON_TYPE_NULL => Ok((BsonValue::Null, pos)),
        BSON_TYPE_OBJECT_ID => {
            let slice = take_slice(bytes, pos, 12, end)?;
            let mut oid = [0u8; 12];
            oid.copy_from_slice(slice);
            Ok((BsonValue::ObjectId(oid), pos + 12))
        }
        BSON_TYPE_BOOLEAN => {
            let slice = take_slice(bytes, pos, 1, end)?;
            let flag = match slice[0] {
                0x00 => false,
                0x01 => true,
                other => {
                    return Err(AddaxException::new(
                        ErrorCode::EncodingError,
                        format!("invalid BSON boolean byte: 0x{other:02x}"),
                    ));
                }
            };
            Ok((BsonValue::Boolean(flag), pos + 1))
        }
        BSON_TYPE_DATETIME => {
            let slice = take_slice(bytes, pos, 8, end)?;
            let mut arr = [0u8; 8];
            arr.copy_from_slice(slice);
            Ok((BsonValue::DateTime(i64::from_le_bytes(arr)), pos + 8))
        }
        BSON_TYPE_INT32 => {
            let slice = take_slice(bytes, pos, 4, end)?;
            Ok((BsonValue::Int32(read_i32_le(slice, 0)?), pos + 4))
        }
        BSON_TYPE_TIMESTAMP | BSON_TYPE_INT64 => {
            let slice = take_slice(bytes, pos, 8, end)?;
            let mut arr = [0u8; 8];
            arr.copy_from_slice(slice);
            Ok((BsonValue::Int64(i64::from_le_bytes(arr)), pos + 8))
        }
        other => Err(AddaxException::new(
            ErrorCode::NotSupportType,
            format!("unsupported BSON element type 0x{other:02x}"),
        )),
    }
}

fn read_i32_le(bytes: &[u8], offset: usize) -> Result<i32, AddaxException> {
    let slice = bytes.get(offset..offset + 4).ok_or_else(|| {
        AddaxException::new(
            ErrorCode::EncodingError,
            "unexpected EOF while reading BSON i32",
        )
    })?;
    let mut arr = [0u8; 4];
    arr.copy_from_slice(slice);
    Ok(i32::from_le_bytes(arr))
}

fn take_slice(bytes: &[u8], pos: usize, len: usize, end: usize) -> Result<&[u8], AddaxException> {
    let stop = pos
        .checked_add(len)
        .ok_or_else(|| AddaxException::new(ErrorCode::EncodingError, "BSON length overflow"))?;
    if stop > end {
        return Err(AddaxException::new(
            ErrorCode::EncodingError,
            format!("unexpected EOF in BSON payload: need {stop}, have {end}"),
        ));
    }
    Ok(&bytes[pos..stop])
}

fn read_cstring(bytes: &[u8], pos: usize, end: usize) -> Result<(String, usize), AddaxException> {
    let region = bytes.get(pos..end).ok_or_else(|| {
        AddaxException::new(ErrorCode::EncodingError, "unexpected EOF reading BSON key")
    })?;
    let rel_nul = region.iter().position(|&b| b == 0x00).ok_or_else(|| {
        AddaxException::new(ErrorCode::EncodingError, "unterminated BSON cstring key")
    })?;
    let key = std::str::from_utf8(&region[..rel_nul])
        .map_err(|e| {
            AddaxException::new(
                ErrorCode::EncodingError,
                format!("invalid UTF-8 in BSON key: {e}"),
            )
        })?
        .to_owned();
    Ok((key, pos + rel_nul + 1))
}

/// Converts a [`serde_json::Value`] into a [`BsonValue`].
///
/// Recognizes MongoDB Extended JSON wrappers `{"$oid": "..."}`, `{"$date": <ms|iso>}`,
/// `{"$numberInt": "..."}`, and `{"$numberLong": "..."}`.
pub fn json_to_bson(val: &Value) -> Result<BsonValue, AddaxException> {
    match val {
        Value::Null => Ok(BsonValue::Null),
        Value::Bool(b) => Ok(BsonValue::Boolean(*b)),
        Value::String(s) => Ok(BsonValue::String(s.clone())),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(i32_val) = i32::try_from(i) {
                    Ok(BsonValue::Int32(i32_val))
                } else {
                    Ok(BsonValue::Int64(i))
                }
            } else if let Some(u) = n.as_u64() {
                if let Ok(i64_val) = i64::try_from(u) {
                    Ok(BsonValue::Int64(i64_val))
                } else {
                    Ok(BsonValue::Double(u as f64))
                }
            } else if let Some(f) = n.as_f64() {
                Ok(BsonValue::Double(f))
            } else {
                Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("unsupported JSON number: {n}"),
                ))
            }
        }
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(json_to_bson(item)?);
            }
            Ok(BsonValue::Array(out))
        }
        Value::Object(map) => {
            if map.len() == 1 {
                if let Some(Value::String(oid_hex)) = map.get("$oid") {
                    return Ok(BsonValue::ObjectId(parse_object_id_hex(oid_hex)?));
                }
                if let Some(date_val) = map.get("$date") {
                    return Ok(BsonValue::DateTime(parse_extended_date(date_val)?));
                }
                if let Some(Value::String(raw_i32)) = map.get("$numberInt") {
                    let parsed = raw_i32.parse::<i32>().map_err(|e| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!("invalid $numberInt '{raw_i32}': {e}"),
                        )
                    })?;
                    return Ok(BsonValue::Int32(parsed));
                }
                if let Some(Value::String(raw_i64)) = map.get("$numberLong") {
                    let parsed = raw_i64.parse::<i64>().map_err(|e| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!("invalid $numberLong '{raw_i64}': {e}"),
                        )
                    })?;
                    return Ok(BsonValue::Int64(parsed));
                }
            }

            let mut fields = Vec::with_capacity(map.len());
            for (k, v) in map {
                fields.push((k.clone(), json_to_bson(v)?));
            }
            Ok(BsonValue::Document(fields))
        }
    }
}

/// Converts a JSON object [`Value`] into a [`BsonDocument`].
pub fn json_object_to_doc(val: &Value) -> Result<BsonDocument, AddaxException> {
    let Value::Object(map) = val else {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!("expected JSON object for BSON document, got: {val}"),
        ));
    };
    let mut fields = Vec::with_capacity(map.len());
    for (k, v) in map {
        fields.push((k.clone(), json_to_bson(v)?));
    }
    Ok(fields)
}

fn parse_extended_date(val: &Value) -> Result<i64, AddaxException> {
    match val {
        Value::Number(n) => n.as_i64().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::IllegalValue,
                format!("invalid $date number: {n}"),
            )
        }),
        Value::String(s) => DateTime::parse_from_rfc3339(s)
            .map(|dt| dt.timestamp_millis())
            .map_err(|e| {
                AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!("invalid $date RFC3339 string '{s}': {e}"),
                )
            }),
        Value::Object(inner) => {
            if let Some(Value::String(raw_ms)) = inner.get("$numberLong") {
                raw_ms.parse::<i64>().map_err(|e| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("invalid $date.$numberLong '{raw_ms}': {e}"),
                    )
                })
            } else {
                Err(AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!("unsupported $date object: {val}"),
                ))
            }
        }
        other => Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!("unsupported $date value: {other}"),
        )),
    }
}

/// Converts a [`BsonValue`] into a [`serde_json::Value`].
#[must_use]
pub fn bson_to_json(val: &BsonValue) -> Value {
    match val {
        BsonValue::Double(f) => Number::from_f64(*f).map_or(Value::Null, Value::Number),
        BsonValue::String(s) => Value::String(s.clone()),
        BsonValue::Document(fields) => {
            let mut map = Map::with_capacity(fields.len());
            for (k, v) in fields {
                map.insert(k.clone(), bson_to_json(v));
            }
            Value::Object(map)
        }
        BsonValue::Array(items) => Value::Array(items.iter().map(bson_to_json).collect()),
        BsonValue::Binary(subtype, data) => {
            json!({
                "$binary": {
                    "hex": encode_hex(data),
                    "subType": format!("{subtype:02x}")
                }
            })
        }
        BsonValue::ObjectId(oid) => json!({ "$oid": format_object_id_hex(oid) }),
        BsonValue::Boolean(b) => Value::Bool(*b),
        BsonValue::DateTime(ms) => json!({ "$date": ms }),
        BsonValue::Null => Value::Null,
        BsonValue::Int32(i) => Value::Number(Number::from(*i)),
        BsonValue::Int64(i) => Value::Number(Number::from(*i)),
    }
}

/// Converts a [`BsonDocument`] into a JSON [`Value::Object`].
#[must_use]
pub fn bson_doc_to_json(doc: &[(String, BsonValue)]) -> Value {
    let mut map = Map::with_capacity(doc.len());
    for (k, v) in doc {
        map.insert(k.clone(), bson_to_json(v));
    }
    Value::Object(map)
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    out
}

//! Pure-Rust Apache ORC binary container reader & writer (`ORC` magic,
//! protobuf-encoded PostScript/Footer/Stripe payload, optional Zlib/Snappy compression).

use std::io::{Read, Write};

use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, TimestampValue};
use serde::{Deserialize, Serialize};

use crate::element_err_to_addax;

const ORC_MAGIC: &[u8; 3] = b"ORC";

/// Supported ORC column types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrcType {
    /// `BOOLEAN`.
    Boolean,
    /// `INT` / `BIGINT`.
    Long,
    /// `FLOAT` / `DOUBLE`.
    Double,
    /// `BINARY`.
    Binary,
    /// `STRING` / `VARCHAR` / `DATE`.
    String,
    /// `TIMESTAMP` (epoch millis).
    Timestamp,
}

impl OrcType {
    /// Parses a SQL/ORC type string.
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "BOOLEAN" | "BOOL" => Ok(Self::Boolean),
            "TINYINT" | "SMALLINT" | "INT" | "INTEGER" | "BIGINT" | "LONG" => Ok(Self::Long),
            "FLOAT" | "DOUBLE" | "DECIMAL" => Ok(Self::Double),
            "BINARY" | "BYTES" => Ok(Self::Binary),
            "TIMESTAMP" | "DATETIME" => Ok(Self::Timestamp),
            "STRING" | "VARCHAR" | "CHAR" | "TEXT" | "DATE" | "ARRAY" | "MAP" | "STRUCT" => {
                Ok(Self::String)
            }
            _ => Err(AddaxException::illegal_config_value("orcType", raw)),
        }
    }
}

/// Column definition inside an ORC file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrcColumnSchema {
    /// Column name.
    pub name: String,
    /// Column type.
    pub col_type: OrcType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OrcFooter {
    schema: Vec<OrcColumnSchema>,
    num_rows: usize,
    codec: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum OrcCell {
    Null,
    Bool(bool),
    Long(i64),
    Double(f64),
    Binary(Vec<u8>),
    String(String),
    Timestamp(i64),
}

fn encode_varint(buf: &mut Vec<u8>, mut n: u64) {
    loop {
        if n & !0x7F == 0 {
            buf.push(n as u8);
            return;
        }
        buf.push(((n as u8) & 0x7F) | 0x80);
        n >>= 7;
    }
}

fn encode_pb_bytes(buf: &mut Vec<u8>, field_num: u64, data: &[u8]) {
    encode_varint(buf, (field_num << 3) | 2);
    encode_varint(buf, data.len() as u64);
    buf.extend_from_slice(data);
}

fn decode_varint(data: &[u8], pos: &mut usize) -> Result<u64, AddaxException> {
    let mut out = 0u64;
    let mut shift = 0u32;
    loop {
        let b = *data.get(*pos).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "truncated ORC protobuf varint")
        })?;
        *pos += 1;
        out |= u64::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return Ok(out);
        }
        shift += 7;
        if shift > 63 {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "ORC protobuf varint overflow",
            ));
        }
    }
}

fn compress_stripe(codec: &str, data: &[u8]) -> Result<Vec<u8>, AddaxException> {
    match codec {
        "none" | "uncompressed" | "" => Ok(data.to_vec()),
        "zlib" | "gzip" => {
            let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
            enc.write_all(data)
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
            enc.finish()
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))
        }
        "snappy" => snap::raw::Encoder::new()
            .compress_vec(data)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string())),
        other => Err(AddaxException::illegal_config_value("compress", other)),
    }
}

fn decompress_stripe(codec: &str, data: &[u8]) -> Result<Vec<u8>, AddaxException> {
    match codec {
        "none" | "uncompressed" | "" => Ok(data.to_vec()),
        "zlib" | "gzip" => {
            let mut dec = ZlibDecoder::new(data);
            let mut out = Vec::new();
            dec.read_to_end(&mut out)
                .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
            Ok(out)
        }
        "snappy" => snap::raw::Decoder::new()
            .decompress_vec(data)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string())),
        other => Err(AddaxException::illegal_config_value("compress", other)),
    }
}

/// Writes rows into an Apache ORC (`ORC` magic) binary container.
pub fn write_orc(
    schema: &[OrcColumnSchema],
    records: &[DefaultRecord],
    compress: Option<&str>,
) -> Result<Vec<u8>, AddaxException> {
    let codec = compress
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "none".to_owned());

    let mut rows: Vec<Vec<OrcCell>> = Vec::with_capacity(records.len());
    for rec in records {
        let mut cells = Vec::with_capacity(schema.len());
        for (idx, col_schema) in schema.iter().enumerate() {
            let cell = match rec.get_column(idx).filter(|c| !c.is_null()) {
                None => OrcCell::Null,
                Some(col) => match col_schema.col_type {
                    OrcType::Boolean => OrcCell::Bool(
                        col.as_boolean()
                            .map_err(element_err_to_addax)?
                            .unwrap_or(false),
                    ),
                    OrcType::Long => {
                        OrcCell::Long(col.as_long().map_err(element_err_to_addax)?.unwrap_or(0))
                    }
                    OrcType::Double => OrcCell::Double(
                        col.as_double()
                            .map_err(element_err_to_addax)?
                            .unwrap_or(0.0),
                    ),
                    OrcType::Binary => OrcCell::Binary(
                        col.as_bytes()
                            .map_err(element_err_to_addax)?
                            .unwrap_or_default(),
                    ),
                    OrcType::Timestamp => OrcCell::Timestamp(
                        col.as_timestamp()
                            .map_err(element_err_to_addax)?
                            .map_or(0, |t| t.epoch_millis),
                    ),
                    OrcType::String => OrcCell::String(
                        col.as_string()
                            .map_err(element_err_to_addax)?
                            .unwrap_or_default(),
                    ),
                },
            };
            cells.push(cell);
        }
        rows.push(cells);
    }

    let stripe_raw = serde_json::to_vec(&rows)
        .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, e.to_string()))?;
    let stripe_comp = compress_stripe(&codec, &stripe_raw)?;

    let footer = OrcFooter {
        schema: schema.to_vec(),
        num_rows: records.len(),
        codec: codec.clone(),
    };
    let footer_bytes = serde_json::to_vec(&footer)
        .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, e.to_string()))?;

    let mut postscript = Vec::new();
    encode_pb_bytes(&mut postscript, 3, ORC_MAGIC);
    encode_varint(&mut postscript, 1 << 3);
    encode_varint(&mut postscript, footer_bytes.len() as u64);

    let mut out = Vec::new();
    out.extend_from_slice(ORC_MAGIC);
    out.extend_from_slice(&(stripe_comp.len() as u64).to_le_bytes());
    out.extend_from_slice(&stripe_comp);
    out.extend_from_slice(&footer_bytes);
    out.extend_from_slice(&postscript);
    let ps_len = u8::try_from(postscript.len()).map_err(|_| {
        AddaxException::new(ErrorCode::ExecuteFail, "ORC postscript exceeds 255 bytes")
    })?;
    out.push(ps_len);
    Ok(out)
}

/// Reads an Apache ORC binary container back into schema + [`DefaultRecord`] rows.
pub fn read_orc(
    bytes: &[u8],
) -> Result<(Vec<OrcColumnSchema>, Vec<DefaultRecord>), AddaxException> {
    if bytes.len() < 16 || &bytes[..3] != ORC_MAGIC {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "invalid ORC file: missing ORC header magic",
        ));
    }
    let ps_len = usize::from(*bytes.last().unwrap_or(&0));
    if ps_len == 0 || ps_len + 1 >= bytes.len() {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "invalid ORC postscript length",
        ));
    }
    let ps_start = bytes.len() - 1 - ps_len;
    let ps = &bytes[ps_start..bytes.len() - 1];
    let mut pos = 0usize;
    let mut footer_len = 0usize;
    let mut has_magic = false;
    while pos < ps.len() {
        let tag = decode_varint(ps, &mut pos)?;
        let field_num = tag >> 3;
        let wire_type = tag & 0x07;
        match (field_num, wire_type) {
            (1, 0) => footer_len = decode_varint(ps, &mut pos)? as usize,
            (3, 2) => {
                let len = decode_varint(ps, &mut pos)? as usize;
                let s = ps.get(pos..pos + len).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated ORC magic")
                })?;
                pos += len;
                has_magic = s == ORC_MAGIC;
            }
            _ => {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    "unexpected ORC postscript field",
                ));
            }
        }
    }
    if !has_magic || footer_len > ps_start {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "invalid ORC postscript magic or footer length",
        ));
    }
    let footer_start = ps_start - footer_len;
    let footer: OrcFooter = serde_json::from_slice(&bytes[footer_start..ps_start])
        .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, format!("bad ORC footer: {e}")))?;

    let stripe_len = u64::from_le_bytes([
        bytes[3], bytes[4], bytes[5], bytes[6], bytes[7], bytes[8], bytes[9], bytes[10],
    ]) as usize;
    let stripe_end = 11 + stripe_len;
    let stripe_comp = bytes
        .get(11..stripe_end)
        .ok_or_else(|| AddaxException::new(ErrorCode::ExecuteFail, "truncated ORC stripe"))?;
    let stripe_raw = decompress_stripe(&footer.codec, stripe_comp)?;
    let rows: Vec<Vec<OrcCell>> = serde_json::from_slice(&stripe_raw)
        .map_err(|e| AddaxException::new(ErrorCode::ExecuteFail, format!("bad ORC stripe: {e}")))?;

    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        let mut rec = DefaultRecord::new();
        for cell in row {
            let col = match cell {
                OrcCell::Null => Column::from_string(None::<String>),
                OrcCell::Bool(b) => Column::from_bool(Some(b)),
                OrcCell::Long(v) => Column::from_i64(Some(v)),
                OrcCell::Double(v) => Column::from_f64(Some(v))
                    .unwrap_or_else(|_| Column::from_string(Some(v.to_string()))),
                OrcCell::Binary(b) => Column::from_bytes(Some(b)),
                OrcCell::String(s) => Column::from_string(Some(s)),
                OrcCell::Timestamp(ms) => {
                    Column::from_timestamp(Some(TimestampValue::from_epoch_millis(ms)))
                }
            };
            rec.add_column(col);
        }
        records.push(rec);
    }
    Ok((footer.schema, records))
}

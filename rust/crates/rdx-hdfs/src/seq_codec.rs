//! Pure-Rust Hadoop SequenceFile (`SEQ\x06`) reader & writer for delimited text values.

use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};

use crate::element_err_to_addax;

const SEQ_MAGIC: &[u8; 4] = b"SEQ\x06";

/// Encodes records as a Hadoop SequenceFile (`SEQ\x06`) of `(LongWritable key, Text value)`.
pub fn write_sequence_file(
    records: &[DefaultRecord],
    delimiter: &str,
) -> Result<Vec<u8>, AddaxException> {
    let mut out = Vec::new();
    out.extend_from_slice(SEQ_MAGIC);
    let key_class = b"org.apache.hadoop.io.LongWritable";
    let val_class = b"org.apache.hadoop.io.Text";
    out.push(key_class.len() as u8);
    out.extend_from_slice(key_class);
    out.push(val_class.len() as u8);
    out.extend_from_slice(val_class);
    out.push(0); // value_compressed = false
    out.push(0); // block_compressed = false
    out.extend_from_slice(&0u32.to_be_bytes()); // metadata pairs = 0
    let sync: [u8; 16] = *b"RDX_SEQ_SYNC_001";
    out.extend_from_slice(&sync);

    for (idx, rec) in records.iter().enumerate() {
        let mut parts = Vec::with_capacity(rec.column_number());
        for c in 0..rec.column_number() {
            let s = match rec.get_column(c).filter(|col| !col.is_null()) {
                None => String::new(),
                Some(col) => col
                    .as_string()
                    .map_err(element_err_to_addax)?
                    .unwrap_or_default(),
            };
            parts.push(s);
        }
        let line = parts.join(delimiter);
        let key_bytes = (idx as i64).to_be_bytes();
        let val_bytes = line.as_bytes();
        let rec_len = (key_bytes.len() + val_bytes.len()) as u32;
        out.extend_from_slice(&rec_len.to_be_bytes());
        out.extend_from_slice(&(key_bytes.len() as u32).to_be_bytes());
        out.extend_from_slice(&key_bytes);
        out.extend_from_slice(val_bytes);
    }
    Ok(out)
}

/// Decodes a Hadoop SequenceFile (`SEQ\x06`) back into [`DefaultRecord`] rows.
pub fn read_sequence_file(
    bytes: &[u8],
    delimiter: &str,
) -> Result<Vec<DefaultRecord>, AddaxException> {
    if bytes.len() < 4 || &bytes[..4] != SEQ_MAGIC {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "invalid SequenceFile: missing SEQ\\x06 magic",
        ));
    }
    let mut pos = 4usize;
    let kl = usize::from(*bytes.get(pos).ok_or_else(|| {
        AddaxException::new(ErrorCode::ExecuteFail, "truncated SequenceFile key class")
    })?);
    pos += 1 + kl;
    let vl = usize::from(*bytes.get(pos).ok_or_else(|| {
        AddaxException::new(ErrorCode::ExecuteFail, "truncated SequenceFile val class")
    })?);
    pos += 1 + vl;
    pos += 2; // compression flags
    let meta_count_slice = bytes.get(pos..pos + 4).ok_or_else(|| {
        AddaxException::new(ErrorCode::ExecuteFail, "truncated SequenceFile metadata")
    })?;
    let meta_count = u32::from_be_bytes([
        meta_count_slice[0],
        meta_count_slice[1],
        meta_count_slice[2],
        meta_count_slice[3],
    ]) as usize;
    pos += 4;
    for _ in 0..meta_count {
        let mk_len = usize::from(*bytes.get(pos).unwrap_or(&0));
        pos += 1 + mk_len;
        let mv_len = usize::from(*bytes.get(pos).unwrap_or(&0));
        pos += 1 + mv_len;
    }
    pos += 16; // sync marker

    let mut records = Vec::new();
    while pos < bytes.len() {
        let rl_slice = bytes.get(pos..pos + 4).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "truncated SequenceFile record len")
        })?;
        let rl = u32::from_be_bytes([rl_slice[0], rl_slice[1], rl_slice[2], rl_slice[3]]);
        pos += 4;
        if rl == 0xFFFF_FFFF {
            pos += 16; // sync marker
            continue;
        }
        let rec_len = rl as usize;
        let kl_slice = bytes.get(pos..pos + 4).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "truncated SequenceFile key len")
        })?;
        let key_len =
            u32::from_be_bytes([kl_slice[0], kl_slice[1], kl_slice[2], kl_slice[3]]) as usize;
        pos += 4;
        let rec_end = pos.checked_add(rec_len).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "SequenceFile record overflow")
        })?;
        let val_start = pos + key_len;
        let val_bytes = bytes.get(val_start..rec_end).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "truncated SequenceFile value")
        })?;
        pos = rec_end;
        let line = String::from_utf8(val_bytes.to_vec()).map_err(|err| {
            AddaxException::new(ErrorCode::EncodingError, format!("invalid UTF-8: {err}"))
        })?;
        let mut rec = DefaultRecord::new();
        for field in line.split(delimiter) {
            rec.add_column(Column::from_string(Some(field.to_owned())));
        }
        records.push(rec);
    }
    Ok(records)
}

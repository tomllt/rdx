//! Pure-Rust Apache Parquet binary reader & writer (`PAR1` header/footer,
//! Thrift Compact Protocol `FileMetaData`/`SchemaElement`/`RowGroup`/`ColumnChunk`/`PageHeader`,
//! `PLAIN` encoding with null bitmap, and `UNCOMPRESSED`/`SNAPPY`/`GZIP`/`ZSTD` compression).

use std::io::{Read, Write};

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord, TimestampValue};

use crate::element_err_to_addax;

const PARQUET_MAGIC: &[u8; 4] = b"PAR1";

/// Supported Parquet physical/logical column types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParquetType {
    /// Boolean (`BOOLEAN` = 0).
    Boolean,
    /// 32-bit signed integer (`INT32` = 1).
    Int32,
    /// 64-bit signed integer (`INT64` = 2).
    Int64,
    /// 64-bit IEEE float (`DOUBLE` = 5).
    Double,
    /// Arbitrary byte array (`BYTE_ARRAY` = 6).
    ByteArray,
    /// UTF-8 string (`BYTE_ARRAY` + UTF8 converted type).
    Utf8,
    /// Timestamp millis (`INT64` + TIMESTAMP_MILLIS).
    TimestampMillis,
}

impl ParquetType {
    /// Parses a SQL/Addax/Parquet type name.
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        let up = raw.trim().to_ascii_uppercase();
        match up.as_str() {
            "BOOLEAN" | "BOOL" => Ok(Self::Boolean),
            "INT" | "INT32" | "INTEGER" | "SMALLINT" | "TINYINT" => Ok(Self::Int32),
            "LONG" | "INT64" | "BIGINT" => Ok(Self::Int64),
            "DOUBLE" | "FLOAT" | "DECIMAL" | "NUMBER" => Ok(Self::Double),
            "BYTES" | "BINARY" | "BYTE_ARRAY" | "VARBINARY" => Ok(Self::ByteArray),
            "TIMESTAMP" | "DATETIME" => Ok(Self::TimestampMillis),
            "STRING" | "VARCHAR" | "CHAR" | "TEXT" | "DATE" | "UTF8" | "ARRAY" | "MAP"
            | "STRUCT" => Ok(Self::Utf8),
            _ => Err(AddaxException::illegal_config_value("parquetType", raw)),
        }
    }

    fn physical_id(self) -> i32 {
        match self {
            Self::Boolean => 0,
            Self::Int32 => 1,
            Self::Int64 | Self::TimestampMillis => 2,
            Self::Double => 5,
            Self::ByteArray | Self::Utf8 => 6,
        }
    }

    fn converted_id(self) -> Option<i32> {
        match self {
            Self::Utf8 => Some(0),
            Self::TimestampMillis => Some(9),
            _ => None,
        }
    }

    fn from_ids(physical: i32, converted: Option<i32>) -> Self {
        match (physical, converted) {
            (0, _) => Self::Boolean,
            (1, _) => Self::Int32,
            (2, Some(9)) => Self::TimestampMillis,
            (2, _) => Self::Int64,
            (5, _) => Self::Double,
            (6, Some(0)) => Self::Utf8,
            (6, _) => Self::ByteArray,
            _ => Self::Utf8,
        }
    }
}

/// Supported Parquet page compression codecs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ParquetCompression {
    /// No compression (codec id `0`).
    #[default]
    Uncompressed,
    /// Raw Snappy block compression (codec id `1`).
    Snappy,
    /// Gzip compression (codec id `2`).
    Gzip,
    /// Zstandard compression (codec id `6`).
    Zstd,
}

impl ParquetCompression {
    /// Parses a compression codec name.
    pub fn parse(raw: Option<&str>) -> Result<Self, AddaxException> {
        let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::Uncompressed);
        };
        match s.to_ascii_lowercase().as_str() {
            "none" | "uncompressed" => Ok(Self::Uncompressed),
            "snappy" => Ok(Self::Snappy),
            "gzip" | "gz" => Ok(Self::Gzip),
            "zstd" | "zst" => Ok(Self::Zstd),
            other => Err(AddaxException::illegal_config_value("compress", other)),
        }
    }

    fn codec_id(self) -> i32 {
        match self {
            Self::Uncompressed => 0,
            Self::Snappy => 1,
            Self::Gzip => 2,
            Self::Zstd => 6,
        }
    }

    fn from_id(id: i32) -> Result<Self, AddaxException> {
        match id {
            0 => Ok(Self::Uncompressed),
            1 => Ok(Self::Snappy),
            2 => Ok(Self::Gzip),
            6 => Ok(Self::Zstd),
            other => Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("unsupported Parquet compression codec id {other}"),
            )),
        }
    }

    fn compress(self, data: &[u8]) -> Result<Vec<u8>, AddaxException> {
        match self {
            Self::Uncompressed => Ok(data.to_vec()),
            Self::Snappy => snap::raw::Encoder::new().compress_vec(data).map_err(|err| {
                AddaxException::new(ErrorCode::IoError, format!("snappy compress failed: {err}"))
            }),
            Self::Gzip => {
                let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                enc.write_all(data).map_err(|err| {
                    AddaxException::new(ErrorCode::IoError, format!("gzip compress failed: {err}"))
                })?;
                enc.finish().map_err(|err| {
                    AddaxException::new(ErrorCode::IoError, format!("gzip finish failed: {err}"))
                })
            }
            Self::Zstd => zstd::stream::encode_all(data, 3).map_err(|err| {
                AddaxException::new(ErrorCode::IoError, format!("zstd compress failed: {err}"))
            }),
        }
    }

    fn decompress(self, data: &[u8]) -> Result<Vec<u8>, AddaxException> {
        match self {
            Self::Uncompressed => Ok(data.to_vec()),
            Self::Snappy => snap::raw::Decoder::new()
                .decompress_vec(data)
                .map_err(|err| {
                    AddaxException::new(
                        ErrorCode::IoError,
                        format!("snappy decompress failed: {err}"),
                    )
                }),
            Self::Gzip => {
                let mut dec = GzDecoder::new(data);
                let mut out = Vec::new();
                dec.read_to_end(&mut out).map_err(|err| {
                    AddaxException::new(
                        ErrorCode::IoError,
                        format!("gzip decompress failed: {err}"),
                    )
                })?;
                Ok(out)
            }
            Self::Zstd => zstd::stream::decode_all(data).map_err(|err| {
                AddaxException::new(ErrorCode::IoError, format!("zstd decompress failed: {err}"))
            }),
        }
    }
}

/// Column schema entry for [`write_parquet`] / [`read_parquet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetColumnSchema {
    /// Column name.
    pub name: String,
    /// Column type.
    pub col_type: ParquetType,
    /// Whether the column may contain NULL values.
    pub nullable: bool,
}

// =========================================================================
// Minimal Thrift Compact Protocol Encoder / Decoder
// =========================================================================

struct ThriftWriter {
    buf: Vec<u8>,
    last_field_id: i16,
    stack: Vec<i16>,
}

impl ThriftWriter {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            last_field_id: 0,
            stack: Vec::new(),
        }
    }

    fn begin_struct(&mut self) {
        self.stack.push(self.last_field_id);
        self.last_field_id = 0;
    }

    fn end_struct(&mut self) {
        self.buf.push(0); // STOP
        self.last_field_id = self.stack.pop().unwrap_or(0);
    }

    fn write_field_header(&mut self, field_id: i16, type_id: u8) {
        let delta = field_id - self.last_field_id;
        if (1..=15).contains(&delta) {
            self.buf.push(((delta as u8) << 4) | (type_id & 0x0F));
        } else {
            self.buf.push(type_id & 0x0F);
            self.write_zigzag_i32(i32::from(field_id));
        }
        self.last_field_id = field_id;
    }

    fn write_varint_u64(&mut self, mut n: u64) {
        loop {
            if n & !0x7F == 0 {
                self.buf.push(n as u8);
                return;
            }
            self.buf.push(((n as u8) & 0x7F) | 0x80);
            n >>= 7;
        }
    }

    fn write_zigzag_i32(&mut self, n: i32) {
        let zz = ((n << 1) ^ (n >> 31)) as u32;
        self.write_varint_u64(u64::from(zz));
    }

    fn write_zigzag_i64(&mut self, n: i64) {
        let zz = ((n << 1) ^ (n >> 63)) as u64;
        self.write_varint_u64(zz);
    }

    fn write_i32(&mut self, field_id: i16, val: i32) {
        self.write_field_header(field_id, 5);
        self.write_zigzag_i32(val);
    }

    fn write_i64(&mut self, field_id: i16, val: i64) {
        self.write_field_header(field_id, 6);
        self.write_zigzag_i64(val);
    }

    fn write_string(&mut self, field_id: i16, s: &str) {
        self.write_field_header(field_id, 8);
        self.write_varint_u64(s.len() as u64);
        self.buf.extend_from_slice(s.as_bytes());
    }

    fn write_list_header(&mut self, field_id: i16, elem_type: u8, len: usize) {
        self.write_field_header(field_id, 9);
        if len < 15 {
            self.buf.push(((len as u8) << 4) | (elem_type & 0x0F));
        } else {
            self.buf.push(0xF0 | (elem_type & 0x0F));
            self.write_varint_u64(len as u64);
        }
    }

    fn finish(self) -> Vec<u8> {
        self.buf
    }
}

struct ThriftReader<'a> {
    data: &'a [u8],
    pos: usize,
    last_field_id: i16,
    stack: Vec<i16>,
}

impl<'a> ThriftReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            data,
            pos: 0,
            last_field_id: 0,
            stack: Vec::new(),
        }
    }

    fn read_u8(&mut self) -> Result<u8, AddaxException> {
        let b = *self.data.get(self.pos).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "truncated Thrift compact payload")
        })?;
        self.pos += 1;
        Ok(b)
    }

    fn read_varint_u64(&mut self) -> Result<u64, AddaxException> {
        let mut res = 0u64;
        let mut shift = 0u32;
        loop {
            let b = self.read_u8()?;
            res |= u64::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                return Ok(res);
            }
            shift += 7;
            if shift > 63 {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    "Thrift varint overflow",
                ));
            }
        }
    }

    fn read_zigzag_i32(&mut self) -> Result<i32, AddaxException> {
        let zz = self.read_varint_u64()? as u32;
        Ok(((zz >> 1) as i32) ^ -((zz & 1) as i32))
    }

    fn read_zigzag_i64(&mut self) -> Result<i64, AddaxException> {
        let zz = self.read_varint_u64()?;
        Ok(((zz >> 1) as i64) ^ -((zz & 1) as i64))
    }

    fn begin_struct(&mut self) {
        self.stack.push(self.last_field_id);
        self.last_field_id = 0;
    }

    fn end_struct(&mut self) {
        self.last_field_id = self.stack.pop().unwrap_or(0);
    }

    fn read_field_header(&mut self) -> Result<Option<(i16, u8)>, AddaxException> {
        let b = self.read_u8()?;
        if b == 0 {
            return Ok(None);
        }
        let type_id = b & 0x0F;
        let delta = i16::from(b >> 4);
        let field_id = if delta == 0 {
            self.read_zigzag_i32()? as i16
        } else {
            self.last_field_id + delta
        };
        self.last_field_id = field_id;
        Ok(Some((field_id, type_id)))
    }

    fn read_string(&mut self) -> Result<String, AddaxException> {
        let len = usize::try_from(self.read_varint_u64()?)
            .map_err(|_| AddaxException::new(ErrorCode::ExecuteFail, "Thrift string too large"))?;
        let end = self.pos.checked_add(len).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "Thrift string bounds overflow")
        })?;
        let slice = self.data.get(self.pos..end).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "truncated Thrift string")
        })?;
        self.pos = end;
        String::from_utf8(slice.to_vec()).map_err(|err| {
            AddaxException::new(ErrorCode::EncodingError, format!("invalid UTF-8: {err}"))
        })
    }

    fn read_list_header(&mut self) -> Result<(u8, usize), AddaxException> {
        let b = self.read_u8()?;
        let elem_type = b & 0x0F;
        let mut size = usize::from(b >> 4);
        if size == 15 {
            size = usize::try_from(self.read_varint_u64()?).map_err(|_| {
                AddaxException::new(ErrorCode::ExecuteFail, "Thrift list too large")
            })?;
        }
        Ok((elem_type, size))
    }

    fn skip(&mut self, type_id: u8) -> Result<(), AddaxException> {
        match type_id {
            1 | 2 => Ok(()),
            3 => {
                let _ = self.read_u8()?;
                Ok(())
            }
            4..=6 => {
                let _ = self.read_varint_u64()?;
                Ok(())
            }
            7 => {
                self.pos = self.pos.checked_add(8).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "Thrift skip overflow")
                })?;
                Ok(())
            }
            8 => {
                let len = usize::try_from(self.read_varint_u64()?).unwrap_or(usize::MAX);
                self.pos = self.pos.checked_add(len).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "Thrift skip overflow")
                })?;
                Ok(())
            }
            9 | 10 => {
                let (et, n) = self.read_list_header()?;
                for _ in 0..n {
                    self.skip(et)?;
                }
                Ok(())
            }
            11 => {
                let n = self.read_varint_u64()?;
                if n > 0 {
                    let kv = self.read_u8()?;
                    let kt = kv >> 4;
                    let vt = kv & 0x0F;
                    for _ in 0..n {
                        self.skip(kt)?;
                        self.skip(vt)?;
                    }
                }
                Ok(())
            }
            12 => {
                self.begin_struct();
                while let Some((_, ft)) = self.read_field_header()? {
                    self.skip(ft)?;
                }
                self.end_struct();
                Ok(())
            }
            other => Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("unknown Thrift compact type id {other}"),
            )),
        }
    }
}

// =========================================================================
// Writer
// =========================================================================

struct ColumnChunkMeta {
    col_type: ParquetType,
    path: String,
    codec: ParquetCompression,
    num_values: i64,
    total_uncompressed_size: i64,
    total_compressed_size: i64,
    data_page_offset: i64,
}

/// Encodes rows into a standards-structured Apache Parquet (`PAR1`) binary byte buffer.
pub fn write_parquet(
    schema: &[ParquetColumnSchema],
    records: &[DefaultRecord],
    compression: ParquetCompression,
) -> Result<Vec<u8>, AddaxException> {
    if schema.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Parquet schema must contain at least one column",
        ));
    }

    let mut out = Vec::new();
    out.extend_from_slice(PARQUET_MAGIC);

    let mut chunk_metas = Vec::with_capacity(schema.len());
    for (col_idx, col_schema) in schema.iter().enumerate() {
        let data_page_offset = out.len() as i64;
        let raw_page = encode_column_page(col_schema, col_idx, records)?;
        let uncompressed_size = raw_page.len() as i32;
        let compressed = compression.compress(&raw_page)?;
        let compressed_size = compressed.len() as i32;

        // Thrift PageHeader (DATA_PAGE = 0)
        let mut ph = ThriftWriter::new();
        ph.begin_struct();
        ph.write_i32(1, 0); // type = DATA_PAGE
        ph.write_i32(2, uncompressed_size);
        ph.write_i32(3, compressed_size);
        ph.write_field_header(5, 12); // data_page_header
        ph.begin_struct();
        ph.write_i32(1, records.len() as i32); // num_values
        ph.write_i32(2, 0); // encoding = PLAIN
        ph.write_i32(3, 3); // definition_level_encoding = RLE
        ph.write_i32(4, 3); // repetition_level_encoding = RLE
        ph.end_struct();
        ph.end_struct();
        let ph_bytes = ph.finish();

        out.extend_from_slice(&ph_bytes);
        out.extend_from_slice(&compressed);

        chunk_metas.push(ColumnChunkMeta {
            col_type: col_schema.col_type,
            path: col_schema.name.clone(),
            codec: compression,
            num_values: records.len() as i64,
            total_uncompressed_size: (ph_bytes.len() + raw_page.len()) as i64,
            total_compressed_size: (ph_bytes.len() + compressed.len()) as i64,
            data_page_offset,
        });
    }

    // Thrift FileMetaData
    let total_byte_size: i64 = chunk_metas.iter().map(|c| c.total_uncompressed_size).sum();
    let mut fm = ThriftWriter::new();
    fm.begin_struct();
    fm.write_i32(1, 2); // version = 2
    // schema: root element + N leaf elements
    fm.write_list_header(2, 12, schema.len() + 1);
    fm.begin_struct();
    fm.write_string(4, "schema");
    fm.write_i32(5, schema.len() as i32);
    fm.end_struct();
    for col in schema {
        fm.begin_struct();
        fm.write_i32(1, col.col_type.physical_id());
        fm.write_i32(3, if col.nullable { 1 } else { 0 }); // OPTIONAL=1, REQUIRED=0
        fm.write_string(4, &col.name);
        if let Some(conv) = col.col_type.converted_id() {
            fm.write_i32(6, conv);
        }
        fm.end_struct();
    }
    fm.write_i64(3, records.len() as i64); // num_rows
    // row_groups (1 row group)
    fm.write_list_header(4, 12, 1);
    fm.begin_struct();
    fm.write_list_header(1, 12, chunk_metas.len());
    for cm in &chunk_metas {
        fm.begin_struct();
        fm.write_i64(2, cm.data_page_offset); // file_offset
        fm.write_field_header(3, 12); // meta_data
        fm.begin_struct();
        fm.write_i32(1, cm.col_type.physical_id());
        fm.write_list_header(2, 5, 1); // encodings = [PLAIN]
        fm.write_zigzag_i32(0);
        fm.write_list_header(3, 8, 1); // path_in_schema
        fm.write_varint_u64(cm.path.len() as u64);
        fm.buf.extend_from_slice(cm.path.as_bytes());
        fm.write_i32(4, cm.codec.codec_id());
        fm.write_i64(5, cm.num_values);
        fm.write_i64(6, cm.total_uncompressed_size);
        fm.write_i64(7, cm.total_compressed_size);
        fm.write_i64(9, cm.data_page_offset);
        fm.end_struct();
        fm.end_struct();
    }
    fm.write_i64(2, total_byte_size);
    fm.write_i64(3, records.len() as i64);
    fm.end_struct();
    fm.write_string(6, "rdx-hdfs-parquet"); // created_by
    fm.end_struct();

    let fm_bytes = fm.finish();
    let fm_len = u32::try_from(fm_bytes.len()).map_err(|_| {
        AddaxException::new(ErrorCode::ExecuteFail, "Parquet footer exceeds u32 max")
    })?;
    out.extend_from_slice(&fm_bytes);
    out.extend_from_slice(&fm_len.to_le_bytes());
    out.extend_from_slice(PARQUET_MAGIC);
    Ok(out)
}

fn encode_column_page(
    schema: &ParquetColumnSchema,
    col_idx: usize,
    records: &[DefaultRecord],
) -> Result<Vec<u8>, AddaxException> {
    let mut page = Vec::new();
    // Definition-level bitmap: 1 byte per row? No, compact bit-packed with LE u32 length prefix.
    let bitmap_len = records.len().div_ceil(8);
    let mut bitmap = vec![0u8; bitmap_len];
    let mut values = Vec::new();

    for (row_idx, rec) in records.iter().enumerate() {
        let col_opt = rec.get_column(col_idx).filter(|c| !c.is_null());
        if let Some(col) = col_opt {
            bitmap[row_idx / 8] |= 1 << (row_idx % 8);
            match schema.col_type {
                ParquetType::Boolean => {
                    let b = col
                        .as_boolean()
                        .map_err(element_err_to_addax)?
                        .unwrap_or(false);
                    values.push(u8::from(b));
                }
                ParquetType::Int32 => {
                    let v = col.as_long().map_err(element_err_to_addax)?.unwrap_or(0) as i32;
                    values.extend_from_slice(&v.to_le_bytes());
                }
                ParquetType::Int64 => {
                    let v = col.as_long().map_err(element_err_to_addax)?.unwrap_or(0);
                    values.extend_from_slice(&v.to_le_bytes());
                }
                ParquetType::TimestampMillis => {
                    let ms = match col.column_type() {
                        ColumnType::Timestamp => col
                            .as_timestamp()
                            .map_err(element_err_to_addax)?
                            .map_or(0, |t| t.epoch_millis),
                        _ => col.as_long().map_err(element_err_to_addax)?.unwrap_or(0),
                    };
                    values.extend_from_slice(&ms.to_le_bytes());
                }
                ParquetType::Double => {
                    let v = col
                        .as_double()
                        .map_err(element_err_to_addax)?
                        .unwrap_or(0.0);
                    values.extend_from_slice(&v.to_le_bytes());
                }
                ParquetType::ByteArray => {
                    let b = col
                        .as_bytes()
                        .map_err(element_err_to_addax)?
                        .unwrap_or_default();
                    values.extend_from_slice(&(b.len() as u32).to_le_bytes());
                    values.extend_from_slice(&b);
                }
                ParquetType::Utf8 => {
                    let s = match col.column_type() {
                        ColumnType::Null | ColumnType::Bad => String::new(),
                        ColumnType::Int
                        | ColumnType::Long
                        | ColumnType::Double
                        | ColumnType::Bool
                        | ColumnType::Bytes
                        | ColumnType::String
                        | ColumnType::Date
                        | ColumnType::Timestamp
                        | ColumnType::Array
                        | ColumnType::JavaObject => col
                            .as_string()
                            .map_err(element_err_to_addax)?
                            .unwrap_or_default(),
                    };
                    let b = s.as_bytes();
                    values.extend_from_slice(&(b.len() as u32).to_le_bytes());
                    values.extend_from_slice(b);
                }
            }
        }
    }

    page.extend_from_slice(&(bitmap.len() as u32).to_le_bytes());
    page.extend_from_slice(&bitmap);
    page.extend_from_slice(&values);
    Ok(page)
}

// =========================================================================
// Reader
// =========================================================================

/// Reads an Apache Parquet (`PAR1`) binary byte buffer into schema + [`DefaultRecord`] rows.
pub fn read_parquet(
    bytes: &[u8],
) -> Result<(Vec<ParquetColumnSchema>, Vec<DefaultRecord>), AddaxException> {
    if bytes.len() < 12
        || &bytes[..4] != PARQUET_MAGIC
        || &bytes[bytes.len() - 4..] != PARQUET_MAGIC
    {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "invalid Parquet file: missing PAR1 header/footer magic",
        ));
    }
    let fm_len_offset = bytes.len() - 8;
    let fm_len = u32::from_le_bytes([
        bytes[fm_len_offset],
        bytes[fm_len_offset + 1],
        bytes[fm_len_offset + 2],
        bytes[fm_len_offset + 3],
    ]) as usize;
    if fm_len > fm_len_offset - 4 {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "invalid Parquet footer length",
        ));
    }
    let fm_bytes = &bytes[fm_len_offset - fm_len..fm_len_offset];
    let (schema, chunks) = parse_file_metadata(fm_bytes)?;
    let num_rows = chunks.first().map_or(0, |c| c.num_values as usize);

    let mut cols_data: Vec<Vec<Column>> = Vec::with_capacity(schema.len());
    for (idx, chunk) in chunks.iter().enumerate() {
        let col_schema = schema.get(idx).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "Parquet chunk/schema mismatch")
        })?;
        let offset = chunk.data_page_offset as usize;
        let page_slice = bytes.get(offset..).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "invalid Parquet page offset")
        })?;
        let mut pr = ThriftReader::new(page_slice);
        let mut uncompressed_size = 0usize;
        let mut compressed_size = 0usize;
        pr.begin_struct();
        while let Some((fid, ftype)) = pr.read_field_header()? {
            match (fid, ftype) {
                (2, 5) => uncompressed_size = pr.read_zigzag_i32()? as usize,
                (3, 5) => compressed_size = pr.read_zigzag_i32()? as usize,
                _ => pr.skip(ftype)?,
            }
        }
        pr.end_struct();
        let data_start = offset + pr.pos;
        let data_end = data_start.checked_add(compressed_size).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "Parquet page size overflow")
        })?;
        let comp_bytes = bytes.get(data_start..data_end).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet page data")
        })?;
        let raw = chunk.codec.decompress(comp_bytes)?;
        if uncompressed_size > 0 && raw.len() != uncompressed_size {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "Parquet decompressed page size mismatch",
            ));
        }
        cols_data.push(decode_column_page(
            col_schema.col_type,
            chunk.num_values as usize,
            &raw,
        )?);
    }

    let mut records = Vec::with_capacity(num_rows);
    for r in 0..num_rows {
        let mut rec = DefaultRecord::new();
        for col_vec in &cols_data {
            rec.add_column(
                col_vec
                    .get(r)
                    .cloned()
                    .unwrap_or_else(|| Column::from_string(None::<String>)),
            );
        }
        records.push(rec);
    }
    Ok((schema, records))
}

fn parse_file_metadata(
    data: &[u8],
) -> Result<(Vec<ParquetColumnSchema>, Vec<ColumnChunkMeta>), AddaxException> {
    let mut r = ThriftReader::new(data);
    let mut schema = Vec::new();
    let mut chunks = Vec::new();
    r.begin_struct();
    while let Some((fid, ftype)) = r.read_field_header()? {
        match (fid, ftype) {
            (2, 9) => {
                let (_, n) = r.read_list_header()?;
                for i in 0..n {
                    let mut phys = 6i32;
                    let mut rep = 1i32;
                    let mut name = String::new();
                    let mut conv: Option<i32> = None;
                    r.begin_struct();
                    while let Some((sf, st)) = r.read_field_header()? {
                        match (sf, st) {
                            (1, 5) => phys = r.read_zigzag_i32()?,
                            (3, 5) => rep = r.read_zigzag_i32()?,
                            (4, 8) => name = r.read_string()?,
                            (6, 5) => conv = Some(r.read_zigzag_i32()?),
                            _ => r.skip(st)?,
                        }
                    }
                    r.end_struct();
                    if i > 0 {
                        schema.push(ParquetColumnSchema {
                            name,
                            col_type: ParquetType::from_ids(phys, conv),
                            nullable: rep != 0,
                        });
                    }
                }
            }
            (4, 9) => {
                let (_, rg_count) = r.read_list_header()?;
                for _ in 0..rg_count {
                    r.begin_struct();
                    while let Some((rf, rt)) = r.read_field_header()? {
                        if rf == 1 && rt == 9 {
                            let (_, cc_count) = r.read_list_header()?;
                            for _ in 0..cc_count {
                                let mut offset = 0i64;
                                let mut codec_id = 0i32;
                                let mut num_values = 0i64;
                                let mut path = String::new();
                                r.begin_struct();
                                while let Some((cf, ct)) = r.read_field_header()? {
                                    match (cf, ct) {
                                        (2, 6) => offset = r.read_zigzag_i64()?,
                                        (3, 12) => {
                                            r.begin_struct();
                                            while let Some((mf, mt)) = r.read_field_header()? {
                                                match (mf, mt) {
                                                    (3, 9) => {
                                                        let (_, pl) = r.read_list_header()?;
                                                        for _ in 0..pl {
                                                            path = r.read_string()?;
                                                        }
                                                    }
                                                    (4, 5) => codec_id = r.read_zigzag_i32()?,
                                                    (5, 6) => num_values = r.read_zigzag_i64()?,
                                                    (9, 6) => offset = r.read_zigzag_i64()?,
                                                    _ => r.skip(mt)?,
                                                }
                                            }
                                            r.end_struct();
                                        }
                                        _ => r.skip(ct)?,
                                    }
                                }
                                r.end_struct();
                                chunks.push(ColumnChunkMeta {
                                    col_type: ParquetType::Utf8,
                                    path,
                                    codec: ParquetCompression::from_id(codec_id)?,
                                    num_values,
                                    total_uncompressed_size: 0,
                                    total_compressed_size: 0,
                                    data_page_offset: offset,
                                });
                            }
                        } else {
                            r.skip(rt)?;
                        }
                    }
                    r.end_struct();
                }
            }
            _ => r.skip(ftype)?,
        }
    }
    r.end_struct();
    Ok((schema, chunks))
}

fn decode_column_page(
    col_type: ParquetType,
    num_rows: usize,
    raw: &[u8],
) -> Result<Vec<Column>, AddaxException> {
    if raw.len() < 4 {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "truncated Parquet page bitmap length",
        ));
    }
    let bitmap_len = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
    let mut pos = 4 + bitmap_len;
    let bitmap = raw.get(4..pos).ok_or_else(|| {
        AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet null bitmap")
    })?;
    let mut out = Vec::with_capacity(num_rows);
    for row_idx in 0..num_rows {
        let present = (bitmap.get(row_idx / 8).copied().unwrap_or(0) & (1 << (row_idx % 8))) != 0;
        if !present {
            out.push(null_col(col_type));
            continue;
        }
        match col_type {
            ParquetType::Boolean => {
                let b = *raw.get(pos).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet bool")
                })?;
                pos += 1;
                out.push(Column::from_bool(Some(b != 0)));
            }
            ParquetType::Int32 => {
                let s = raw.get(pos..pos + 4).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet i32")
                })?;
                pos += 4;
                let v = i32::from_le_bytes([s[0], s[1], s[2], s[3]]);
                out.push(Column::from_i64(Some(i64::from(v))));
            }
            ParquetType::Int64 => {
                let s = raw.get(pos..pos + 8).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet i64")
                })?;
                pos += 8;
                let v = i64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
                out.push(Column::from_i64(Some(v)));
            }
            ParquetType::TimestampMillis => {
                let s = raw.get(pos..pos + 8).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet timestamp")
                })?;
                pos += 8;
                let ms = i64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
                out.push(Column::from_timestamp(Some(
                    TimestampValue::from_epoch_millis(ms),
                )));
            }
            ParquetType::Double => {
                let s = raw.get(pos..pos + 8).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet double")
                })?;
                pos += 8;
                let v = f64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
                let col = Column::from_f64(Some(v))
                    .unwrap_or_else(|_| Column::from_string(Some(v.to_string())));
                out.push(col);
            }
            ParquetType::ByteArray => {
                let ls = raw.get(pos..pos + 4).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet byte len")
                })?;
                pos += 4;
                let len = u32::from_le_bytes([ls[0], ls[1], ls[2], ls[3]]) as usize;
                let s = raw.get(pos..pos + len).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet bytes")
                })?;
                pos += len;
                out.push(Column::from_bytes(Some(s.to_vec())));
            }
            ParquetType::Utf8 => {
                let ls = raw.get(pos..pos + 4).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet str len")
                })?;
                pos += 4;
                let len = u32::from_le_bytes([ls[0], ls[1], ls[2], ls[3]]) as usize;
                let s = raw.get(pos..pos + len).ok_or_else(|| {
                    AddaxException::new(ErrorCode::ExecuteFail, "truncated Parquet str")
                })?;
                pos += len;
                let text = String::from_utf8(s.to_vec()).map_err(|err| {
                    AddaxException::new(ErrorCode::EncodingError, format!("invalid UTF-8: {err}"))
                })?;
                out.push(Column::from_string(Some(text)));
            }
        }
    }
    Ok(out)
}

fn null_col(col_type: ParquetType) -> Column {
    match col_type {
        ParquetType::Boolean => Column::from_bool(None),
        ParquetType::Int32 | ParquetType::Int64 => Column::from_i64(None),
        ParquetType::TimestampMillis => Column::from_timestamp(None),
        ParquetType::Double => Column::from_f64(None).unwrap_or_else(|_| Column::from_i64(None)),
        ParquetType::ByteArray => Column::from_bytes(None),
        ParquetType::Utf8 => Column::from_string(None::<String>),
    }
}

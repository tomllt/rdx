//! Pure-Rust dBASE III/IV binary codec (`DbfReader` and `DbfWriter`).
//!
//! Implements the fixed-width dBASE III/IV `.dbf` format:
//! - 32-byte file header (version, last-update date, `num_records` u32 LE,
//!   `header_len` u16 LE, `record_len` u16 LE).
//! - Sequence of 32-byte field descriptors terminated by `0x0D`.
//! - Fixed-width records prefixed by `0x20` (active) or `0x2A` (deleted).
//! - Trailing `0x1A` end-of-file marker.

use std::io::{self, Read, Seek, SeekFrom, Write};

use chrono::{Datelike, Local, NaiveDate};
use encoding_rs::{EncoderResult, Encoding};
use rdx_core_types::{AddaxException, ErrorCode};

const HEADER_SIZE: usize = 32;
const DESCRIPTOR_SIZE: usize = 32;
const HEADER_TERMINATOR: u8 = 0x0D;
const RECORD_ACTIVE: u8 = 0x20;
const RECORD_DELETED: u8 = 0x2A;
const FILE_EOF_MARKER: u8 = 0x1A;
const DEFAULT_DBASE_VERSION: u8 = 0x03;
const MAX_FIELD_NAME_LEN: usize = 11;

/// Supported dBASE III/IV field type tags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DbfFieldType {
    /// `'C'` — Fixed-width character string.
    Character,
    /// `'N'` — ASCII decimal numeric (integer when `decimal_count == 0`, float otherwise).
    Numeric,
    /// `'F'` — ASCII floating-point number.
    Float,
    /// `'L'` — Single-byte logical (`T`/`F`/`?`).
    Logical,
    /// `'D'` — 8-byte ASCII civil date (`YYYYMMDD`).
    Date,
    /// `'I'` — 4-byte little-endian signed 32-bit integer.
    Integer,
    /// `'B'` — 8-byte little-endian IEEE 754 `f64`.
    Double,
}

impl DbfFieldType {
    /// Returns the single ASCII tag byte written in the dBASE field descriptor.
    #[must_use]
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::Character => b'C',
            Self::Numeric => b'N',
            Self::Float => b'F',
            Self::Logical => b'L',
            Self::Date => b'D',
            Self::Integer => b'I',
            Self::Double => b'B',
        }
    }

    /// Parses a dBASE field descriptor type byte.
    #[must_use]
    pub const fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            b'C' | b'c' => Some(Self::Character),
            b'N' | b'n' => Some(Self::Numeric),
            b'F' | b'f' => Some(Self::Float),
            b'L' | b'l' => Some(Self::Logical),
            b'D' | b'd' => Some(Self::Date),
            b'I' | b'i' => Some(Self::Integer),
            b'B' | b'b' => Some(Self::Double),
            _ => None,
        }
    }

    /// Returns the canonical default byte width for this field type.
    #[must_use]
    pub const fn default_length(self) -> u8 {
        match self {
            Self::Character => 64,
            Self::Numeric => 10,
            Self::Float => 20,
            Self::Logical => 1,
            Self::Date => 8,
            Self::Integer => 4,
            Self::Double => 8,
        }
    }
}

/// Field descriptor specification (name, type, byte width, and decimal scale).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbfFieldSpec {
    /// Field name (up to 11 ASCII bytes).
    pub name: String,
    /// dBASE field type.
    pub field_type: DbfFieldType,
    /// Field width in bytes (`1..=255`).
    pub length: u8,
    /// Number of decimal places (used for `Numeric` and `Float`).
    pub decimal_count: u8,
}

impl DbfFieldSpec {
    /// Creates and validates a [`DbfFieldSpec`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `name` is empty or exceeds 11 ASCII bytes, or if
    /// `length` / `decimal_count` violates dBASE III/IV constraints for `field_type`.
    pub fn new(
        name: impl Into<String>,
        field_type: DbfFieldType,
        length: u8,
        decimal_count: u8,
    ) -> Result<Self, AddaxException> {
        let name = name.into();
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "DBF field name must not be empty",
            ));
        }
        if !trimmed.is_ascii() || trimmed.len() > MAX_FIELD_NAME_LEN {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "DBF field name '{trimmed}' must be ASCII and at most {MAX_FIELD_NAME_LEN} bytes"
                ),
            ));
        }

        match field_type {
            DbfFieldType::Character => {
                if length == 0 {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("DBF Character field '{trimmed}' length must be at least 1"),
                    ));
                }
            }
            DbfFieldType::Numeric | DbfFieldType::Float => {
                if length == 0 {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("DBF numeric field '{trimmed}' length must be at least 1"),
                    ));
                }
                if decimal_count > 0 && decimal_count >= length {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "DBF numeric field '{trimmed}' decimal_count ({decimal_count}) must be less than length ({length})"
                        ),
                    ));
                }
            }
            DbfFieldType::Logical => {
                if length != 1 {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("DBF Logical field '{trimmed}' length must be 1, got {length}"),
                    ));
                }
            }
            DbfFieldType::Date => {
                if length != 8 {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("DBF Date field '{trimmed}' length must be 8, got {length}"),
                    ));
                }
            }
            DbfFieldType::Integer => {
                if length != 4 {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("DBF Integer field '{trimmed}' length must be 4, got {length}"),
                    ));
                }
            }
            DbfFieldType::Double => {
                if length != 8 {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("DBF Double field '{trimmed}' length must be 8, got {length}"),
                    ));
                }
            }
        }

        Ok(Self {
            name: trimmed.to_owned(),
            field_type,
            length,
            decimal_count,
        })
    }
}

/// Decoded 32-byte dBASE file header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbfHeader {
    /// dBASE version byte (e.g. `0x03` for dBASE III+).
    pub version: u8,
    /// Last-update year (`1900 + raw_yy`).
    pub last_update_year: u16,
    /// Last-update month (`1..=12`).
    pub last_update_month: u8,
    /// Last-update day (`1..=31`).
    pub last_update_day: u8,
    /// Total record count recorded in the header (active + deleted).
    pub num_records: u32,
    /// Total header length in bytes (32 + descriptors + `0x0D` + optional padding).
    pub header_len: u16,
    /// Fixed byte length of each record (including the 1-byte deletion flag).
    pub record_len: u16,
}

/// Typed field value read from or written to a dBASE record.
#[derive(Debug, Clone, PartialEq)]
pub enum DbfValue {
    /// Empty / NULL field value.
    Null,
    /// Decoded character string (`'C'`).
    Character(String),
    /// Signed 64-bit integer (`'N'` with `decimal_count == 0`, or `'I'`).
    Integer(i64),
    /// 64-bit floating-point number (`'N'` with `decimal_count > 0`, `'F'`, or `'B'`).
    Float(f64),
    /// Boolean value (`'L'`).
    Logical(bool),
    /// Civil calendar date (`'D'`).
    Date(NaiveDate),
}

/// Resolves a character encoding label via `encoding_rs` (supporting UTF-8, GBK, Windows-1252,
/// ASCII, etc.).
///
/// # Errors
///
/// Returns [`AddaxException`] with `ErrorCode::NotSupportType` if the encoding is unknown.
pub fn resolve_encoding(name: &str) -> Result<&'static Encoding, AddaxException> {
    let trimmed = name.trim();
    if let Some(enc) = Encoding::for_label(trimmed.as_bytes()) {
        return Ok(enc);
    }
    if trimmed.eq_ignore_ascii_case("US-ASCII") || trimmed.eq_ignore_ascii_case("ASCII") {
        return Ok(encoding_rs::WINDOWS_1252);
    }
    Err(AddaxException::new(
        ErrorCode::NotSupportType,
        format!("The encoding [{trimmed}] is unsupported yet."),
    ))
}

/// Encodes `text` using `encoding`, replacing unmappable characters with `'?'` (`0x3F`).
#[must_use]
pub fn encode_text(text: &str, encoding: &'static Encoding) -> Vec<u8> {
    if std::ptr::eq(encoding, encoding_rs::UTF_8) {
        return text.as_bytes().to_vec();
    }

    let mut encoder = encoding.new_encoder();
    let mut out = Vec::with_capacity(text.len());
    let mut buf = [0u8; 256];
    let mut remaining = text;

    loop {
        let (result, read, written) =
            encoder.encode_from_utf8_without_replacement(remaining, &mut buf, true);
        out.extend_from_slice(&buf[..written]);
        remaining = &remaining[read..];
        match result {
            EncoderResult::InputEmpty => break,
            EncoderResult::OutputFull => {}
            EncoderResult::Unmappable(_) => {
                out.push(b'?');
            }
        }
    }
    out
}

/// Decodes raw bytes into a UTF-8 `String` using `encoding`.
#[must_use]
pub fn decode_text(bytes: &[u8], encoding: &'static Encoding) -> String {
    let (decoded, _) = encoding.decode_without_bom_handling(bytes);
    decoded.into_owned()
}

/// Streaming pure-Rust dBASE III/IV binary reader.
pub struct DbfReader<R: Read> {
    reader: R,
    encoding: &'static Encoding,
    header: DbfHeader,
    fields: Vec<DbfFieldSpec>,
    records_read: u32,
    record_buf: Vec<u8>,
}

impl<R: Read> DbfReader<R> {
    /// Parses the 32-byte dBASE header and field descriptors from `reader`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with `ErrorCode::IoError` if the header is truncated,
    /// corrupt, has an unrecognized version/field type, or has inconsistent lengths.
    pub fn new(mut reader: R, encoding: &'static Encoding) -> Result<Self, AddaxException> {
        let mut header_buf = [0u8; HEADER_SIZE];
        reader.read_exact(&mut header_buf).map_err(|err| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("Failed to read 32-byte DBF header: {err}"),
            )
        })?;

        let version = header_buf[0];
        if !is_known_dbf_version(version) {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!("Unsupported or corrupt DBF version byte: 0x{version:02X}"),
            ));
        }

        let last_update_year = 1900u16.saturating_add(u16::from(header_buf[1]));
        let last_update_month = header_buf[2];
        let last_update_day = header_buf[3];
        let num_records =
            u32::from_le_bytes([header_buf[4], header_buf[5], header_buf[6], header_buf[7]]);
        let header_len = u16::from_le_bytes([header_buf[8], header_buf[9]]);
        let record_len = u16::from_le_bytes([header_buf[10], header_buf[11]]);

        let header_len_usize = usize::from(header_len);
        let record_len_usize = usize::from(record_len);

        if header_len_usize < HEADER_SIZE + 1 {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!("Invalid DBF header length: {header_len}"),
            ));
        }
        if record_len_usize < 2 {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!("Invalid DBF record length: {record_len}"),
            ));
        }

        let mut fields = Vec::new();
        let mut bytes_consumed = HEADER_SIZE;
        let mut found_terminator = false;

        while bytes_consumed < header_len_usize {
            let mut first_byte = [0u8; 1];
            reader.read_exact(&mut first_byte).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("Unexpected EOF while reading DBF field descriptors: {err}"),
                )
            })?;
            bytes_consumed += 1;

            if first_byte[0] == HEADER_TERMINATOR {
                found_terminator = true;
                break;
            }

            if bytes_consumed + (DESCRIPTOR_SIZE - 1) > header_len_usize {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    "DBF field descriptor extends past declared header_len",
                ));
            }

            let mut desc = [0u8; DESCRIPTOR_SIZE];
            desc[0] = first_byte[0];
            reader.read_exact(&mut desc[1..]).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("Unexpected EOF in DBF field descriptor: {err}"),
                )
            })?;
            bytes_consumed += DESCRIPTOR_SIZE - 1;

            let name_end = desc[..MAX_FIELD_NAME_LEN]
                .iter()
                .position(|&b| b == 0)
                .unwrap_or(MAX_FIELD_NAME_LEN);
            let raw_name = decode_text(&desc[..name_end], encoding);
            let field_name = raw_name.trim().to_owned();
            if field_name.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    "Encountered DBF field descriptor with empty name",
                ));
            }

            let field_type = DbfFieldType::from_byte(desc[11]).ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Unsupported DBF field type byte 0x{:02X} for field '{field_name}'",
                        desc[11]
                    ),
                )
            })?;
            let length = desc[16];
            let decimal_count = desc[17];

            let spec = DbfFieldSpec::new(field_name, field_type, length, decimal_count).map_err(
                |err| {
                    AddaxException::new(
                        ErrorCode::IoError,
                        format!("Invalid DBF field descriptor: {err}"),
                    )
                },
            )?;
            fields.push(spec);
        }

        if !found_terminator {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                "Missing 0x0D header terminator in DBF file",
            ));
        }
        if fields.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                "DBF header contains zero field descriptors",
            ));
        }

        // Skip any remaining header padding bytes (e.g. Visual FoxPro backlink).
        let remaining_header = header_len_usize.saturating_sub(bytes_consumed);
        if remaining_header > 0 {
            let mut pad = vec![0u8; remaining_header];
            reader.read_exact(&mut pad).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("Unexpected EOF skipping DBF header padding: {err}"),
                )
            })?;
        }

        let expected_record_len: usize =
            1 + fields.iter().map(|f| usize::from(f.length)).sum::<usize>();
        if expected_record_len != record_len_usize {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "DBF record_len mismatch: header declares {record_len_usize}, fields require {expected_record_len}"
                ),
            ));
        }

        let header = DbfHeader {
            version,
            last_update_year,
            last_update_month,
            last_update_day,
            num_records,
            header_len,
            record_len,
        };

        Ok(Self {
            reader,
            encoding,
            header,
            fields,
            records_read: 0,
            record_buf: vec![0u8; record_len_usize - 1],
        })
    }

    /// Returns the parsed 32-byte DBF header.
    #[must_use]
    pub const fn header(&self) -> &DbfHeader {
        &self.header
    }

    /// Returns the field descriptors parsed from the DBF header.
    #[must_use]
    pub fn fields(&self) -> &[DbfFieldSpec] {
        &self.fields
    }

    /// Reads the next active (non-deleted) record, skipping records marked with `0x2A`
    /// and stopping cleanly on `0x1A` EOF or once `header.num_records` have been consumed.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with `ErrorCode::IoError` on unexpected mid-record EOF,
    /// corrupt deletion flags, or malformed field bytes.
    pub fn next_record(&mut self) -> Result<Option<Vec<DbfValue>>, AddaxException> {
        while self.records_read < self.header.num_records {
            let Some(flag) = read_single_byte(&mut self.reader)? else {
                return Ok(None);
            };
            if flag == FILE_EOF_MARKER {
                return Ok(None);
            }
            if flag != RECORD_ACTIVE && flag != RECORD_DELETED {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Corrupt DBF record deletion flag 0x{flag:02X} at record {}",
                        self.records_read
                    ),
                ));
            }

            self.reader
                .read_exact(&mut self.record_buf)
                .map_err(|err| {
                    AddaxException::new(
                        ErrorCode::IoError,
                        format!("Truncated DBF record {} payload: {err}", self.records_read),
                    )
                })?;
            self.records_read += 1;

            if flag == RECORD_DELETED {
                continue;
            }

            let mut values = Vec::with_capacity(self.fields.len());
            let mut offset = 0usize;
            for field in &self.fields {
                let len = usize::from(field.length);
                let slice = &self.record_buf[offset..offset + len];
                offset += len;
                values.push(decode_field_value(slice, field, self.encoding)?);
            }
            return Ok(Some(values));
        }

        Ok(None)
    }
}

/// Streaming pure-Rust dBASE III/IV binary writer.
pub struct DbfWriter<W: Write + Seek> {
    writer: W,
    encoding: &'static Encoding,
    fields: Vec<DbfFieldSpec>,
    record_len: usize,
    num_records: u32,
}

impl<W: Write + Seek> DbfWriter<W> {
    /// Writes the 32-byte dBASE header, field descriptors, and `0x0D` terminator to `writer`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `fields` is empty, header/record size overflows `u16`,
    /// or writing to `writer` fails.
    pub fn new(
        mut writer: W,
        fields: Vec<DbfFieldSpec>,
        encoding: &'static Encoding,
    ) -> Result<Self, AddaxException> {
        if fields.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "DBF writer requires at least one field descriptor",
            ));
        }

        let header_len_usize = HEADER_SIZE
            .checked_add(fields.len().checked_mul(DESCRIPTOR_SIZE).ok_or_else(|| {
                AddaxException::new(ErrorCode::OverLimitError, "DBF header size overflow")
            })?)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(|| {
                AddaxException::new(ErrorCode::OverLimitError, "DBF header size overflow")
            })?;
        let header_len = u16::try_from(header_len_usize).map_err(|_| {
            AddaxException::new(
                ErrorCode::OverLimitError,
                format!("DBF header length {header_len_usize} exceeds u16 maximum"),
            )
        })?;

        let record_len_usize: usize =
            1 + fields.iter().map(|f| usize::from(f.length)).sum::<usize>();
        let record_len = u16::try_from(record_len_usize).map_err(|_| {
            AddaxException::new(
                ErrorCode::OverLimitError,
                format!("DBF record length {record_len_usize} exceeds u16 maximum"),
            )
        })?;

        let today = Local::now().date_naive();
        let yy = u8::try_from((today.year() - 1900).clamp(0, 255)).unwrap_or(0);
        let mm = u8::try_from(today.month()).unwrap_or(1);
        let dd = u8::try_from(today.day()).unwrap_or(1);

        let mut header = [0u8; HEADER_SIZE];
        header[0] = DEFAULT_DBASE_VERSION;
        header[1] = yy;
        header[2] = mm;
        header[3] = dd;
        // Bytes 4..8: num_records = 0 placeholder, patched in finish().
        header[8..10].copy_from_slice(&header_len.to_le_bytes());
        header[10..12].copy_from_slice(&record_len.to_le_bytes());

        writer.write_all(&header).map_err(io_write_err)?;

        for field in &fields {
            let mut desc = [0u8; DESCRIPTOR_SIZE];
            let name_bytes = field.name.as_bytes();
            let copy_len = name_bytes.len().min(MAX_FIELD_NAME_LEN);
            desc[..copy_len].copy_from_slice(&name_bytes[..copy_len]);
            desc[11] = field.field_type.to_byte();
            desc[16] = field.length;
            desc[17] = field.decimal_count;
            writer.write_all(&desc).map_err(io_write_err)?;
        }

        writer
            .write_all(&[HEADER_TERMINATOR])
            .map_err(io_write_err)?;

        Ok(Self {
            writer,
            encoding,
            fields,
            record_len: record_len_usize,
            num_records: 0,
        })
    }

    /// Writes a single active (`0x20`) fixed-width record matching the configured fields.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on column count mismatch, numeric width overflow,
    /// record count overflow, or I/O failure.
    pub fn write_record(&mut self, values: &[DbfValue]) -> Result<(), AddaxException> {
        if values.len() != self.fields.len() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "DBF record has {} value(s), expected {} field(s)",
                    values.len(),
                    self.fields.len()
                ),
            ));
        }

        let mut buf = Vec::with_capacity(self.record_len);
        buf.push(RECORD_ACTIVE);

        for (field, value) in self.fields.iter().zip(values.iter()) {
            encode_field_value(&mut buf, field, value, self.encoding)?;
        }

        self.writer.write_all(&buf).map_err(io_write_err)?;
        self.num_records = self.num_records.checked_add(1).ok_or_else(|| {
            AddaxException::new(
                ErrorCode::OverLimitError,
                "DBF record count exceeds u32::MAX",
            )
        })?;
        Ok(())
    }

    /// Returns the number of records written so far.
    #[must_use]
    pub const fn records_written(&self) -> u32 {
        self.num_records
    }

    /// Writes the `0x1A` EOF marker, seeks back to byte offset 4 to patch the exact
    /// `num_records` u32 LE count, and flushes the underlying writer.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on write, seek, or flush failure.
    pub fn finish(mut self) -> Result<u32, AddaxException> {
        self.writer
            .write_all(&[FILE_EOF_MARKER])
            .map_err(io_write_err)?;
        self.writer.seek(SeekFrom::Start(4)).map_err(io_write_err)?;
        self.writer
            .write_all(&self.num_records.to_le_bytes())
            .map_err(io_write_err)?;
        self.writer.flush().map_err(io_write_err)?;
        Ok(self.num_records)
    }
}

const fn is_known_dbf_version(version: u8) -> bool {
    matches!(
        version,
        0x02 | 0x03
            | 0x04
            | 0x05
            | 0x30
            | 0x31
            | 0x32
            | 0x43
            | 0x63
            | 0x83
            | 0x8B
            | 0xCB
            | 0xE5
            | 0xF5
            | 0xFB
    )
}

fn read_single_byte<R: Read>(reader: &mut R) -> Result<Option<u8>, AddaxException> {
    let mut buf = [0u8; 1];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => return Ok(None),
            Ok(_) => return Ok(Some(buf[0])),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!("Failed to read DBF record flag: {err}"),
                ));
            }
        }
    }
}

fn decode_field_value(
    raw: &[u8],
    field: &DbfFieldSpec,
    encoding: &'static Encoding,
) -> Result<DbfValue, AddaxException> {
    match field.field_type {
        DbfFieldType::Character => {
            let trimmed = trim_right_space_or_nul(raw);
            if trimmed.is_empty() {
                Ok(DbfValue::Null)
            } else {
                Ok(DbfValue::Character(decode_text(trimmed, encoding)))
            }
        }
        DbfFieldType::Numeric | DbfFieldType::Float => {
            let text = std::str::from_utf8(raw).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Non-ASCII bytes in DBF numeric field '{}': {err}",
                        field.name
                    ),
                )
            })?;
            let trimmed = text.trim_matches(|c: char| c == ' ' || c == '\0');
            if trimmed.is_empty() || trimmed.bytes().all(|b| b == b'*') {
                return Ok(DbfValue::Null);
            }
            if field.field_type == DbfFieldType::Numeric
                && field.decimal_count == 0
                && let Ok(v) = trimmed.parse::<i64>()
            {
                return Ok(DbfValue::Integer(v));
            }
            let f = trimmed.parse::<f64>().map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Invalid numeric value '{trimmed}' in DBF field '{}': {err}",
                        field.name
                    ),
                )
            })?;
            Ok(DbfValue::Float(f))
        }
        DbfFieldType::Logical => {
            let b = raw.first().copied().unwrap_or(b'?');
            match b {
                b'T' | b't' | b'Y' | b'y' => Ok(DbfValue::Logical(true)),
                b'F' | b'f' | b'N' | b'n' => Ok(DbfValue::Logical(false)),
                b'?' | b' ' | 0x00 => Ok(DbfValue::Null),
                other => Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Invalid DBF logical byte 0x{other:02X} in field '{}'",
                        field.name
                    ),
                )),
            }
        }
        DbfFieldType::Date => {
            let trimmed = trim_right_space_or_nul(raw);
            if trimmed.is_empty() || trimmed == b"00000000" {
                return Ok(DbfValue::Null);
            }
            let text = std::str::from_utf8(raw).map_err(|err| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("Non-ASCII bytes in DBF date field '{}': {err}", field.name),
                )
            })?;
            let clean = text.trim_matches(|c: char| c == ' ' || c == '\0');
            if clean.is_empty() || clean == "00000000" {
                return Ok(DbfValue::Null);
            }
            if clean.len() != 8 {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Invalid DBF date '{clean}' in field '{}' (expected YYYYMMDD)",
                        field.name
                    ),
                ));
            }
            let year: i32 = clean[0..4].parse().map_err(|_| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Invalid DBF date year in '{clean}' for field '{}'",
                        field.name
                    ),
                )
            })?;
            let month: u32 = clean[4..6].parse().map_err(|_| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Invalid DBF date month in '{clean}' for field '{}'",
                        field.name
                    ),
                )
            })?;
            let day: u32 = clean[6..8].parse().map_err(|_| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Invalid DBF date day in '{clean}' for field '{}'",
                        field.name
                    ),
                )
            })?;
            let date = NaiveDate::from_ymd_opt(year, month, day).ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::IoError,
                    format!("Out-of-range DBF date '{clean}' in field '{}'", field.name),
                )
            })?;
            Ok(DbfValue::Date(date))
        }
        DbfFieldType::Integer => {
            if raw.len() != 4 {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "DBF Integer field '{}' expected 4 bytes, got {}",
                        field.name,
                        raw.len()
                    ),
                ));
            }
            let v = i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
            Ok(DbfValue::Integer(i64::from(v)))
        }
        DbfFieldType::Double => {
            if raw.len() != 8 {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "DBF Double field '{}' expected 8 bytes, got {}",
                        field.name,
                        raw.len()
                    ),
                ));
            }
            let v = f64::from_le_bytes([
                raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
            ]);
            if v.is_nan() {
                Ok(DbfValue::Null)
            } else {
                Ok(DbfValue::Float(v))
            }
        }
    }
}

fn encode_field_value(
    out: &mut Vec<u8>,
    field: &DbfFieldSpec,
    value: &DbfValue,
    encoding: &'static Encoding,
) -> Result<(), AddaxException> {
    let width = usize::from(field.length);
    match field.field_type {
        DbfFieldType::Character => {
            let text_opt = match value {
                DbfValue::Null => None,
                DbfValue::Character(s) => Some(s.clone()),
                DbfValue::Integer(v) => Some(v.to_string()),
                DbfValue::Float(v) => Some(v.to_string()),
                DbfValue::Logical(b) => Some(if *b { "true" } else { "false" }.to_owned()),
                DbfValue::Date(d) => Some(d.format("%Y-%m-%d").to_string()),
            };
            match text_opt {
                None => out.extend(std::iter::repeat_n(b' ', width)),
                Some(text) => {
                    let encoded = encode_text_bounded(&text, encoding, width);
                    out.extend_from_slice(&encoded);
                    if encoded.len() < width {
                        out.extend(std::iter::repeat_n(b' ', width - encoded.len()));
                    }
                }
            }
        }
        DbfFieldType::Numeric | DbfFieldType::Float => {
            let formatted = match value {
                DbfValue::Null => {
                    out.extend(std::iter::repeat_n(b' ', width));
                    return Ok(());
                }
                DbfValue::Integer(v) => {
                    if field.decimal_count == 0 {
                        v.to_string()
                    } else {
                        let prec = usize::from(field.decimal_count);
                        format!("{:.prec$}", *v as f64)
                    }
                }
                DbfValue::Float(v) => {
                    if !v.is_finite() {
                        return Err(AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!(
                                "Non-finite float [{v}] cannot be written to DBF field '{}'",
                                field.name
                            ),
                        ));
                    }
                    let prec = usize::from(field.decimal_count);
                    format!("{v:.prec$}")
                }
                DbfValue::Character(s) => {
                    let parsed: f64 = s.trim().parse().map_err(|_| {
                        AddaxException::new(
                            ErrorCode::ConvertNotSupport,
                            format!(
                                "Cannot format string '{s}' as DBF numeric field '{}'",
                                field.name
                            ),
                        )
                    })?;
                    let prec = usize::from(field.decimal_count);
                    format!("{parsed:.prec$}")
                }
                DbfValue::Logical(b) => {
                    let n = if *b { 1i64 } else { 0i64 };
                    if field.decimal_count == 0 {
                        n.to_string()
                    } else {
                        let prec = usize::from(field.decimal_count);
                        format!("{:.prec$}", n as f64)
                    }
                }
                DbfValue::Date(_) => {
                    return Err(AddaxException::new(
                        ErrorCode::ConvertNotSupport,
                        format!("Cannot write Date into DBF numeric field '{}'", field.name),
                    ));
                }
            };

            if formatted.len() > width {
                return Err(AddaxException::new(
                    ErrorCode::ConvertOverFlow,
                    format!(
                        "Formatted numeric value '{formatted}' exceeds width {width} of DBF field '{}'",
                        field.name
                    ),
                ));
            }
            out.extend(std::iter::repeat_n(b' ', width - formatted.len()));
            out.extend_from_slice(formatted.as_bytes());
        }
        DbfFieldType::Logical => {
            let b = match value {
                DbfValue::Null => b'?',
                DbfValue::Logical(true) => b'T',
                DbfValue::Logical(false) => b'F',
                DbfValue::Integer(v) => {
                    if *v != 0 {
                        b'T'
                    } else {
                        b'F'
                    }
                }
                DbfValue::Character(s) => {
                    let t = s.trim();
                    if t.eq_ignore_ascii_case("true")
                        || t.eq_ignore_ascii_case("t")
                        || t.eq_ignore_ascii_case("yes")
                        || t.eq_ignore_ascii_case("y")
                        || t == "1"
                    {
                        b'T'
                    } else if t.eq_ignore_ascii_case("false")
                        || t.eq_ignore_ascii_case("f")
                        || t.eq_ignore_ascii_case("no")
                        || t.eq_ignore_ascii_case("n")
                        || t == "0"
                    {
                        b'F'
                    } else {
                        return Err(AddaxException::new(
                            ErrorCode::ConvertNotSupport,
                            format!("Cannot convert '{s}' to DBF Logical field '{}'", field.name),
                        ));
                    }
                }
                DbfValue::Float(_) | DbfValue::Date(_) => {
                    return Err(AddaxException::new(
                        ErrorCode::ConvertNotSupport,
                        format!("Unsupported value for DBF Logical field '{}'", field.name),
                    ));
                }
            };
            out.push(b);
        }
        DbfFieldType::Date => match value {
            DbfValue::Null => out.extend_from_slice(b"        "),
            DbfValue::Date(d) => {
                let formatted = format!("{:04}{:02}{:02}", d.year(), d.month(), d.day());
                if formatted.len() != 8 {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "DBF Date year out of 4-digit range in field '{}'",
                            field.name
                        ),
                    ));
                }
                out.extend_from_slice(formatted.as_bytes());
            }
            other => {
                return Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!(
                        "Cannot write {other:?} into DBF Date field '{}'",
                        field.name
                    ),
                ));
            }
        },
        DbfFieldType::Integer => match value {
            DbfValue::Null => out.extend_from_slice(&0i32.to_le_bytes()),
            DbfValue::Integer(v) => {
                let narrowed = i32::try_from(*v).map_err(|_| {
                    AddaxException::new(
                        ErrorCode::ConvertOverFlow,
                        format!(
                            "Integer {v} overflows 32-bit DBF Integer field '{}'",
                            field.name
                        ),
                    )
                })?;
                out.extend_from_slice(&narrowed.to_le_bytes());
            }
            DbfValue::Float(v) => {
                if !v.is_finite() || *v < f64::from(i32::MIN) || *v > f64::from(i32::MAX) {
                    return Err(AddaxException::new(
                        ErrorCode::ConvertOverFlow,
                        format!(
                            "Float {v} overflows 32-bit DBF Integer field '{}'",
                            field.name
                        ),
                    ));
                }
                let narrowed = v.trunc() as i32;
                out.extend_from_slice(&narrowed.to_le_bytes());
            }
            other => {
                return Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!(
                        "Cannot write {other:?} into DBF Integer field '{}'",
                        field.name
                    ),
                ));
            }
        },
        DbfFieldType::Double => match value {
            DbfValue::Null => out.extend_from_slice(&f64::NAN.to_le_bytes()),
            DbfValue::Float(v) => out.extend_from_slice(&v.to_le_bytes()),
            DbfValue::Integer(v) => out.extend_from_slice(&(*v as f64).to_le_bytes()),
            other => {
                return Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!(
                        "Cannot write {other:?} into DBF Double field '{}'",
                        field.name
                    ),
                ));
            }
        },
    }
    Ok(())
}

/// Encodes `text` into at most `max_bytes` without splitting a multi-byte character.
fn encode_text_bounded(text: &str, encoding: &'static Encoding, max_bytes: usize) -> Vec<u8> {
    let full = encode_text(text, encoding);
    if full.len() <= max_bytes {
        return full;
    }

    let mut out = Vec::with_capacity(max_bytes);
    let mut char_buf = [0u8; 4];
    for ch in text.chars() {
        let s = ch.encode_utf8(&mut char_buf);
        let encoded_ch = encode_text(s, encoding);
        if out.len() + encoded_ch.len() > max_bytes {
            break;
        }
        out.extend_from_slice(&encoded_ch);
    }
    out
}

fn trim_right_space_or_nul(raw: &[u8]) -> &[u8] {
    let mut end = raw.len();
    while end > 0 && (raw[end - 1] == b' ' || raw[end - 1] == 0x00) {
        end -= 1;
    }
    &raw[..end]
}

fn io_write_err(err: io::Error) -> AddaxException {
    AddaxException::new(ErrorCode::IoError, format!("DBF write I/O error: {err}"))
}

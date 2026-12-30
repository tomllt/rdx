//! Pure-Rust Cassandra CQL Binary Native Protocol v4 frame codec and blocking TCP client.

use std::fmt;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use rdx_config::ConfigError;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::Column;

/// Request protocol version byte for CQL Native Protocol v4.
pub const VERSION_REQUEST_V4: u8 = 0x04;
/// Response protocol version byte for CQL Native Protocol v4.
pub const VERSION_RESPONSE_V4: u8 = 0x84;

/// CQL v4 frame header length in bytes.
pub const FRAME_HEADER_LEN: usize = 9;
/// Maximum allowed CQL frame body length (64 MiB) to guard against malformed frames.
pub const MAX_FRAME_BODY_LEN: usize = 64 * 1024 * 1024;

/// CQL v4 opcodes.
pub const OPCODE_ERROR: u8 = 0x00;
/// `STARTUP` request opcode.
pub const OPCODE_STARTUP: u8 = 0x01;
/// `READY` response opcode.
pub const OPCODE_READY: u8 = 0x02;
/// `AUTHENTICATE` response opcode.
pub const OPCODE_AUTHENTICATE: u8 = 0x03;
/// `QUERY` request opcode.
pub const OPCODE_QUERY: u8 = 0x07;
/// `RESULT` response opcode.
pub const OPCODE_RESULT: u8 = 0x08;
/// `AUTH_RESPONSE` request opcode.
pub const OPCODE_AUTH_RESPONSE: u8 = 0x0F;
/// `AUTH_SUCCESS` response opcode.
pub const OPCODE_AUTH_SUCCESS: u8 = 0x10;

/// CQL v4 authentication error code (`0x0100`).
pub const CQL_ERR_BAD_CREDENTIALS: i32 = 0x0100;

/// `RESULT` kind: `Void`.
pub const RESULT_KIND_VOID: i32 = 0x0001;
/// `RESULT` kind: `Rows`.
pub const RESULT_KIND_ROWS: i32 = 0x0002;
/// `RESULT` kind: `Set_keyspace`.
pub const RESULT_KIND_SET_KEYSPACE: i32 = 0x0003;

/// `QUERY` flag: page size present (`[int]`).
pub const QUERY_FLAG_PAGE_SIZE: u8 = 0x04;
/// `QUERY` flag: paging state present (`[bytes]`).
pub const QUERY_FLAG_PAGING_STATE: u8 = 0x08;

/// `ROWS` metadata flag: global table spec (`keyspace`, `table`) precedes column specs.
pub const ROWS_FLAG_GLOBAL_TABLES_SPEC: i32 = 0x0001;
/// `ROWS` metadata flag: `paging_state` (`[bytes]`) is present.
pub const ROWS_FLAG_HAS_MORE_PAGES: i32 = 0x0002;
/// `ROWS` metadata flag: no column metadata in this frame.
pub const ROWS_FLAG_NO_METADATA: i32 = 0x0004;

const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);

/// CQL consistency levels defined by Native Protocol v4.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsistencyLevel {
    /// `0x0000`
    Any,
    /// `0x0001`
    One,
    /// `0x0002`
    Two,
    /// `0x0003`
    Three,
    /// `0x0004`
    Quorum,
    /// `0x0005`
    All,
    /// `0x0006`
    LocalQuorum,
    /// `0x0007`
    EachQuorum,
    /// `0x0008`
    Serial,
    /// `0x0009`
    LocalSerial,
    /// `0x000A`
    LocalOne,
}

impl ConsistencyLevel {
    /// Parses a consistency level name (case-insensitive, e.g. `"LOCAL_QUORUM"` or `"ONE"`).
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ANY" => Ok(Self::Any),
            "ONE" => Ok(Self::One),
            "TWO" => Ok(Self::Two),
            "THREE" => Ok(Self::Three),
            "QUORUM" => Ok(Self::Quorum),
            "ALL" => Ok(Self::All),
            "LOCAL_QUORUM" => Ok(Self::LocalQuorum),
            "EACH_QUORUM" => Ok(Self::EachQuorum),
            "SERIAL" => Ok(Self::Serial),
            "LOCAL_SERIAL" => Ok(Self::LocalSerial),
            "LOCAL_ONE" => Ok(Self::LocalOne),
            _ => Err(AddaxException::illegal_config_value(
                "consistencyLevel",
                raw,
            )),
        }
    }

    /// Encodes this consistency level as its CQL v4 16-bit wire value.
    #[must_use]
    pub const fn wire_code(self) -> i16 {
        match self {
            Self::Any => 0x0000,
            Self::One => 0x0001,
            Self::Two => 0x0002,
            Self::Three => 0x0003,
            Self::Quorum => 0x0004,
            Self::All => 0x0005,
            Self::LocalQuorum => 0x0006,
            Self::EachQuorum => 0x0007,
            Self::Serial => 0x0008,
            Self::LocalSerial => 0x0009,
            Self::LocalOne => 0x000A,
        }
    }
}

/// Raw CQL Binary Native Protocol v4 frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CqlFrame {
    /// Protocol version (`0x04` request, `0x84` response).
    pub version: u8,
    /// Frame flags byte.
    pub flags: u8,
    /// Signed 16-bit stream identifier.
    pub stream: i16,
    /// CQL opcode byte.
    pub opcode: u8,
    /// Frame body payload.
    pub body: Vec<u8>,
}

impl CqlFrame {
    /// Creates a CQL v4 request frame.
    #[must_use]
    pub fn request(stream: i16, opcode: u8, body: Vec<u8>) -> Self {
        Self {
            version: VERSION_REQUEST_V4,
            flags: 0,
            stream,
            opcode,
            body,
        }
    }

    /// Creates a CQL v4 response frame.
    #[must_use]
    pub fn response(stream: i16, opcode: u8, body: Vec<u8>) -> Self {
        Self {
            version: VERSION_RESPONSE_V4,
            flags: 0,
            stream,
            opcode,
            body,
        }
    }
}

/// Encodes a [`CqlFrame`] into its 9-byte header + body wire representation.
pub fn encode_frame(frame: &CqlFrame) -> Result<Vec<u8>, AddaxException> {
    let body_len = u32::try_from(frame.body.len()).map_err(|_| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!(
                "CQL frame body length exceeds u32::MAX: {}",
                frame.body.len()
            ),
        )
    })?;
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + frame.body.len());
    out.push(frame.version);
    out.push(frame.flags);
    out.extend_from_slice(&frame.stream.to_be_bytes());
    out.push(frame.opcode);
    out.extend_from_slice(&body_len.to_be_bytes());
    out.extend_from_slice(&frame.body);
    Ok(out)
}

/// Decodes a single [`CqlFrame`] from `buf`, returning `(frame, bytes_consumed)`.
pub fn decode_frame(buf: &[u8]) -> Result<(CqlFrame, usize), AddaxException> {
    if buf.len() < FRAME_HEADER_LEN {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!(
                "truncated CQL frame header: expected {FRAME_HEADER_LEN} bytes, got {}",
                buf.len()
            ),
        ));
    }
    let version = buf[0];
    let flags = buf[1];
    let stream = i16::from_be_bytes([buf[2], buf[3]]);
    let opcode = buf[4];
    let body_len = u32::from_be_bytes([buf[5], buf[6], buf[7], buf[8]]) as usize;
    if body_len > MAX_FRAME_BODY_LEN {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("CQL frame body too large: {body_len} bytes"),
        ));
    }
    let total_len = FRAME_HEADER_LEN + body_len;
    if buf.len() < total_len {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!(
                "truncated CQL frame body: expected {total_len} total bytes, got {}",
                buf.len()
            ),
        ));
    }
    let body = buf[FRAME_HEADER_LEN..total_len].to_vec();
    Ok((
        CqlFrame {
            version,
            flags,
            stream,
            opcode,
            body,
        },
        total_len,
    ))
}

/// Writes a [`CqlFrame`] to a blocking writer and flushes it.
pub fn write_frame<W: Write>(writer: &mut W, frame: &CqlFrame) -> Result<(), AddaxException> {
    let encoded = encode_frame(frame)?;
    writer.write_all(&encoded).map_err(|e| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("failed to write CQL frame: {e}"),
        )
    })?;
    writer.flush().map_err(|e| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("failed to flush CQL frame: {e}"),
        )
    })
}

/// Reads a single [`CqlFrame`] from a blocking reader.
pub fn read_frame<R: Read>(reader: &mut R) -> Result<CqlFrame, AddaxException> {
    let mut header = [0u8; FRAME_HEADER_LEN];
    reader.read_exact(&mut header).map_err(|e| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("failed to read CQL frame header: {e}"),
        )
    })?;
    let version = header[0];
    let flags = header[1];
    let stream = i16::from_be_bytes([header[2], header[3]]);
    let opcode = header[4];
    let body_len = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) as usize;
    if body_len > MAX_FRAME_BODY_LEN {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("CQL frame body too large: {body_len} bytes"),
        ));
    }
    let mut body = vec![0u8; body_len];
    if body_len > 0 {
        reader.read_exact(&mut body).map_err(|e| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("failed to read CQL frame body: {e}"),
            )
        })?;
    }
    Ok(CqlFrame {
        version,
        flags,
        stream,
        opcode,
        body,
    })
}

/// CQL column data types supported by the v4 result cell decoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CqlDataType {
    /// `0x0001` ASCII string.
    Ascii,
    /// `0x0002` 64-bit signed integer.
    Bigint,
    /// `0x0003` arbitrary bytes.
    Blob,
    /// `0x0004` boolean.
    Boolean,
    /// `0x0005` 64-bit counter.
    Counter,
    /// `0x0007` 64-bit IEEE-754 float.
    Double,
    /// `0x0008` 32-bit IEEE-754 float.
    Float,
    /// `0x0009` 32-bit signed integer.
    Int,
    /// `0x000B` 64-bit epoch milliseconds timestamp.
    Timestamp,
    /// `0x000C` 16-byte UUID.
    Uuid,
    /// `0x000D` (or `0x000A` text) UTF-8 string.
    Varchar,
    /// `0x000F` 16-byte time-based UUID.
    Timeuuid,
    /// `0x0013` 16-bit signed integer.
    Smallint,
    /// `0x0014` 8-bit signed integer.
    Tinyint,
    /// Unrecognized CQL type ID.
    Unknown(u16),
}

impl CqlDataType {
    /// Returns the CQL v4 16-bit type option ID.
    #[must_use]
    pub const fn wire_id(self) -> u16 {
        match self {
            Self::Ascii => 0x0001,
            Self::Bigint => 0x0002,
            Self::Blob => 0x0003,
            Self::Boolean => 0x0004,
            Self::Counter => 0x0005,
            Self::Double => 0x0007,
            Self::Float => 0x0008,
            Self::Int => 0x0009,
            Self::Timestamp => 0x000B,
            Self::Uuid => 0x000C,
            Self::Varchar => 0x000D,
            Self::Timeuuid => 0x000F,
            Self::Smallint => 0x0013,
            Self::Tinyint => 0x0014,
            Self::Unknown(id) => id,
        }
    }

    /// Maps a CQL v4 16-bit type option ID into [`CqlDataType`].
    #[must_use]
    pub const fn from_wire_id(id: u16) -> Self {
        match id {
            0x0001 => Self::Ascii,
            0x0002 => Self::Bigint,
            0x0003 => Self::Blob,
            0x0004 => Self::Boolean,
            0x0005 => Self::Counter,
            0x0007 => Self::Double,
            0x0008 => Self::Float,
            0x0009 => Self::Int,
            0x000A | 0x000D => Self::Varchar,
            0x000B => Self::Timestamp,
            0x000C => Self::Uuid,
            0x000F => Self::Timeuuid,
            0x0013 => Self::Smallint,
            0x0014 => Self::Tinyint,
            other => Self::Unknown(other),
        }
    }
}

/// Column specification in a CQL `RESULT::Rows` frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CqlColumnSpec {
    /// Keyspace name.
    pub keyspace: String,
    /// Table name.
    pub table: String,
    /// Column name.
    pub name: String,
    /// Column CQL data type.
    pub data_type: CqlDataType,
}

/// Decoded CQL `RESULT::Rows` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CqlRows {
    /// Column specifications from result metadata.
    pub columns: Vec<CqlColumnSpec>,
    /// Optional server paging state for fetching the next page.
    pub paging_state: Option<Vec<u8>>,
    /// Raw nullable cell payloads per row.
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
}

/// Decoded CQL `RESULT` (`0x08`) response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CqlResult {
    /// `0x0001` Void result (e.g. `INSERT`, `BATCH`, `DELETE`).
    Void,
    /// `0x0002` Rows result (e.g. `SELECT`).
    Rows(CqlRows),
    /// `0x0003` Set keyspace result.
    SetKeyspace(String),
    /// Any other result kind code.
    Other(i32),
}

/// Decoded CQL `ERROR` (`0x00`) response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CqlError {
    /// CQL protocol error code.
    pub code: i32,
    /// Human-readable error message from server.
    pub message: String,
}

impl CqlError {
    /// Converts a CQL server error into an [`AddaxException`], mapping `0x0100` to `LoginError`.
    #[must_use]
    pub fn into_addax_exception(self) -> AddaxException {
        let error_code = if self.code == CQL_ERR_BAD_CREDENTIALS {
            ErrorCode::LoginError
        } else {
            ErrorCode::ExecuteFail
        };
        AddaxException::new(
            error_code,
            format!(
                "Cassandra CQL error (0x{:04X}): {}",
                self.code, self.message
            ),
        )
    }
}

/// Encodes a `STARTUP` (`0x01`) request body with `CQL_VERSION=3.0.0`.
#[must_use]
pub fn encode_startup_body() -> Vec<u8> {
    let mut body = Vec::new();
    // [string map] with 1 entry: "CQL_VERSION" => "3.0.0"
    write_short(&mut body, 1);
    write_string(&mut body, "CQL_VERSION");
    write_string(&mut body, "3.0.0");
    body
}

/// Encodes an `AUTH_RESPONSE` (`0x0F`) request body using SASL PLAIN (`\0user\0pass`).
#[must_use]
pub fn encode_auth_response_body(username: &str, password: &str) -> Vec<u8> {
    let mut token = Vec::with_capacity(2 + username.len() + password.len());
    token.push(0);
    token.extend_from_slice(username.as_bytes());
    token.push(0);
    token.extend_from_slice(password.as_bytes());

    let mut body = Vec::with_capacity(4 + token.len());
    write_bytes(&mut body, Some(&token));
    body
}

/// Encodes a `QUERY` (`0x07`) request body.
pub fn encode_query_body(
    cql: &str,
    consistency: ConsistencyLevel,
    page_size: Option<i32>,
    paging_state: Option<&[u8]>,
) -> Result<Vec<u8>, AddaxException> {
    let mut body = Vec::with_capacity(cql.len() + 32);
    write_long_string(&mut body, cql)?;
    body.extend_from_slice(&consistency.wire_code().to_be_bytes());

    let mut flags: u8 = 0;
    if page_size.is_some() {
        flags |= QUERY_FLAG_PAGE_SIZE;
    }
    if paging_state.is_some() {
        flags |= QUERY_FLAG_PAGING_STATE;
    }
    body.push(flags);

    if let Some(sz) = page_size {
        body.extend_from_slice(&sz.to_be_bytes());
    }
    if let Some(state) = paging_state {
        write_bytes(&mut body, Some(state));
    }

    Ok(body)
}

/// Decodes a CQL `ERROR` (`0x00`) frame body.
pub fn decode_error_body(body: &[u8]) -> Result<CqlError, AddaxException> {
    let mut cursor = ByteCursor::new(body);
    let code = cursor.read_i32()?;
    let message = cursor.read_string()?;
    Ok(CqlError { code, message })
}

/// Decodes a CQL `RESULT` (`0x08`) frame body.
pub fn decode_result_body(body: &[u8]) -> Result<CqlResult, AddaxException> {
    let mut cursor = ByteCursor::new(body);
    let kind = cursor.read_i32()?;
    match kind {
        RESULT_KIND_VOID => Ok(CqlResult::Void),
        RESULT_KIND_SET_KEYSPACE => {
            let ks = cursor.read_string()?;
            Ok(CqlResult::SetKeyspace(ks))
        }
        RESULT_KIND_ROWS => {
            let flags = cursor.read_i32()?;
            let col_count_raw = cursor.read_i32()?;
            let col_count = usize::try_from(col_count_raw).map_err(|_| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("negative CQL column count: {col_count_raw}"),
                )
            })?;

            let paging_state = if (flags & ROWS_FLAG_HAS_MORE_PAGES) != 0 {
                cursor.read_bytes()?
            } else {
                None
            };

            let mut columns = Vec::with_capacity(col_count);
            if (flags & ROWS_FLAG_NO_METADATA) == 0 {
                let global_spec = if (flags & ROWS_FLAG_GLOBAL_TABLES_SPEC) != 0 {
                    let ks = cursor.read_string()?;
                    let tbl = cursor.read_string()?;
                    Some((ks, tbl))
                } else {
                    None
                };

                for _ in 0..col_count {
                    let (ks, tbl) = if let Some((ref gks, ref gtbl)) = global_spec {
                        (gks.clone(), gtbl.clone())
                    } else {
                        let ks = cursor.read_string()?;
                        let tbl = cursor.read_string()?;
                        (ks, tbl)
                    };
                    let name = cursor.read_string()?;
                    let data_type = decode_type_option(&mut cursor)?;
                    columns.push(CqlColumnSpec {
                        keyspace: ks,
                        table: tbl,
                        name,
                        data_type,
                    });
                }
            }

            let rows_count_raw = cursor.read_i32()?;
            let rows_count = usize::try_from(rows_count_raw).map_err(|_| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("negative CQL row count: {rows_count_raw}"),
                )
            })?;

            let mut rows = Vec::with_capacity(rows_count);
            for _ in 0..rows_count {
                let mut row = Vec::with_capacity(col_count);
                for _ in 0..col_count {
                    row.push(cursor.read_bytes()?);
                }
                rows.push(row);
            }

            Ok(CqlResult::Rows(CqlRows {
                columns,
                paging_state,
                rows,
            }))
        }
        other => Ok(CqlResult::Other(other)),
    }
}

/// Decodes a single CQL cell payload into an Addax [`Column`].
pub fn decode_cell_to_column(
    data_type: CqlDataType,
    raw: Option<&[u8]>,
) -> Result<Column, AddaxException> {
    let Some(bytes) = raw else {
        return Ok(null_column_for_type(data_type));
    };

    match data_type {
        CqlDataType::Ascii | CqlDataType::Varchar => {
            let text = String::from_utf8(bytes.to_vec()).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("invalid UTF-8 in CQL text cell: {e}"),
                )
            })?;
            Ok(Column::from_string(Some(text)))
        }
        CqlDataType::Int => {
            let arr: [u8; 4] = bytes.try_into().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 4 bytes for CQL int, got {}", bytes.len()),
                )
            })?;
            Ok(Column::from_i32(Some(i32::from_be_bytes(arr))))
        }
        CqlDataType::Bigint | CqlDataType::Counter => {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 8 bytes for CQL bigint, got {}", bytes.len()),
                )
            })?;
            Ok(Column::from_i64(Some(i64::from_be_bytes(arr))))
        }
        CqlDataType::Smallint => {
            let arr: [u8; 2] = bytes.try_into().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 2 bytes for CQL smallint, got {}", bytes.len()),
                )
            })?;
            Ok(Column::from_i64(Some(i64::from(i16::from_be_bytes(arr)))))
        }
        CqlDataType::Tinyint => {
            let arr: [u8; 1] = bytes.try_into().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 1 byte for CQL tinyint, got {}", bytes.len()),
                )
            })?;
            Ok(Column::from_i64(Some(i64::from(i8::from_be_bytes(arr)))))
        }
        CqlDataType::Float => {
            let arr: [u8; 4] = bytes.try_into().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 4 bytes for CQL float, got {}", bytes.len()),
                )
            })?;
            let val = f32::from_be_bytes(arr);
            Column::from_f32(Some(val))
                .map_err(|e| AddaxException::new(ErrorCode::ConvertNotSupport, e.to_string()))
        }
        CqlDataType::Double => {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 8 bytes for CQL double, got {}", bytes.len()),
                )
            })?;
            let val = f64::from_be_bytes(arr);
            Column::from_f64(Some(val))
                .map_err(|e| AddaxException::new(ErrorCode::ConvertNotSupport, e.to_string()))
        }
        CqlDataType::Boolean => {
            if bytes.len() != 1 {
                return Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 1 byte for CQL boolean, got {}", bytes.len()),
                ));
            }
            Ok(Column::from_bool(Some(bytes[0] != 0)))
        }
        CqlDataType::Blob => Ok(Column::from_bytes(Some(bytes.to_vec()))),
        CqlDataType::Timestamp => {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 8 bytes for CQL timestamp, got {}", bytes.len()),
                )
            })?;
            let millis = i64::from_be_bytes(arr);
            Ok(Column::from_timestamp_millis(millis))
        }
        CqlDataType::Uuid | CqlDataType::Timeuuid => {
            let arr: [u8; 16] = bytes.try_into().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("expected 16 bytes for CQL uuid, got {}", bytes.len()),
                )
            })?;
            Ok(Column::from_string(Some(format_uuid(&arr))))
        }
        CqlDataType::Unknown(_) => Ok(Column::from_bytes(Some(bytes.to_vec()))),
    }
}

/// Formats 16 raw UUID bytes into lowercase hyphenated canonical form.
#[must_use]
pub fn format_uuid(bytes: &[u8; 16]) -> String {
    let mut out = String::with_capacity(36);
    for (idx, b) in bytes.iter().enumerate() {
        if matches!(idx, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        let hi = HEX_LOWER[usize::from(b >> 4)];
        let lo = HEX_LOWER[usize::from(b & 0x0F)];
        out.push(char::from(hi));
        out.push(char::from(lo));
    }
    out
}

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

fn null_column_for_type(data_type: CqlDataType) -> Column {
    match data_type {
        CqlDataType::Ascii | CqlDataType::Varchar | CqlDataType::Uuid | CqlDataType::Timeuuid => {
            Column::null_string()
        }
        CqlDataType::Int
        | CqlDataType::Bigint
        | CqlDataType::Counter
        | CqlDataType::Smallint
        | CqlDataType::Tinyint => Column::null_long(),
        CqlDataType::Float | CqlDataType::Double => Column::null_double(),
        CqlDataType::Boolean => Column::null_bool(),
        CqlDataType::Blob | CqlDataType::Unknown(_) => Column::null_bytes(),
        CqlDataType::Timestamp => Column::null_timestamp(),
    }
}

fn decode_type_option(cursor: &mut ByteCursor<'_>) -> Result<CqlDataType, AddaxException> {
    let id = cursor.read_u16()?;
    match id {
        // Custom type: [string] class name
        0x0000 => {
            let _ = cursor.read_string()?;
            Ok(CqlDataType::Unknown(id))
        }
        // List (0x0020) / Set (0x0022): single nested option
        0x0020 | 0x0022 => {
            let _ = decode_type_option(cursor)?;
            Ok(CqlDataType::Unknown(id))
        }
        // Map (0x0021): key option + value option
        0x0021 => {
            let _ = decode_type_option(cursor)?;
            let _ = decode_type_option(cursor)?;
            Ok(CqlDataType::Unknown(id))
        }
        // UDT (0x0030): keyspace, name, short n, n * (field_name, option)
        0x0030 => {
            let _ = cursor.read_string()?;
            let _ = cursor.read_string()?;
            let count = usize::from(cursor.read_u16()?);
            for _ in 0..count {
                let _ = cursor.read_string()?;
                let _ = decode_type_option(cursor)?;
            }
            Ok(CqlDataType::Unknown(id))
        }
        // Tuple (0x0031): short n, n * option
        0x0031 => {
            let count = usize::from(cursor.read_u16()?);
            for _ in 0..count {
                let _ = decode_type_option(cursor)?;
            }
            Ok(CqlDataType::Unknown(id))
        }
        _ => Ok(CqlDataType::from_wire_id(id)),
    }
}

/// Blocking pure-Rust Cassandra CQL v4 client over `std::net::TcpStream`.
pub struct CqlClient {
    stream: TcpStream,
    next_stream_id: i16,
}

impl fmt::Debug for CqlClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CqlClient")
            .field("next_stream_id", &self.next_stream_id)
            .finish_non_exhaustive()
    }
}

impl CqlClient {
    /// Connects to a Cassandra node over TCP.
    pub fn connect(host: &str, port: u16) -> Result<Self, AddaxException> {
        let addr = format!("{host}:{port}");
        let stream = TcpStream::connect(&addr).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("failed to connect to Cassandra node {addr}: {e}"),
            )
        })?;
        let _ = stream.set_read_timeout(Some(DEFAULT_IO_TIMEOUT));
        let _ = stream.set_write_timeout(Some(DEFAULT_IO_TIMEOUT));
        Ok(Self {
            stream,
            next_stream_id: 1,
        })
    }

    /// Performs the CQL v4 `STARTUP` handshake and optional SASL PLAIN authentication.
    pub fn startup(
        &mut self,
        username: Option<&str>,
        password: Option<&str>,
    ) -> Result<(), AddaxException> {
        let stream_id = self.allocate_stream_id();
        let req = CqlFrame::request(stream_id, OPCODE_STARTUP, encode_startup_body());
        write_frame(&mut self.stream, &req)?;

        let resp = read_frame(&mut self.stream)?;
        match resp.opcode {
            OPCODE_READY => Ok(()),
            OPCODE_AUTHENTICATE => {
                let user = username.unwrap_or("");
                let pass = password.unwrap_or("");
                let auth_stream_id = self.allocate_stream_id();
                let auth_req = CqlFrame::request(
                    auth_stream_id,
                    OPCODE_AUTH_RESPONSE,
                    encode_auth_response_body(user, pass),
                );
                write_frame(&mut self.stream, &auth_req)?;

                let auth_resp = read_frame(&mut self.stream)?;
                match auth_resp.opcode {
                    OPCODE_AUTH_SUCCESS => Ok(()),
                    OPCODE_ERROR => {
                        let err = decode_error_body(&auth_resp.body)?;
                        Err(err.into_addax_exception())
                    }
                    other => Err(AddaxException::new(
                        ErrorCode::LoginError,
                        format!("unexpected opcode 0x{other:02X} after AUTH_RESPONSE"),
                    )),
                }
            }
            OPCODE_ERROR => {
                let err = decode_error_body(&resp.body)?;
                Err(err.into_addax_exception())
            }
            other => Err(AddaxException::new(
                ErrorCode::ConnectError,
                format!("unexpected opcode 0x{other:02X} after STARTUP"),
            )),
        }
    }

    /// Executes an unpaged CQL query at the given consistency level.
    pub fn query(
        &mut self,
        cql: &str,
        consistency: ConsistencyLevel,
    ) -> Result<CqlResult, AddaxException> {
        self.query_paged(cql, consistency, None, None)
    }

    /// Executes a CQL query with optional `page_size` and `paging_state`.
    pub fn query_paged(
        &mut self,
        cql: &str,
        consistency: ConsistencyLevel,
        page_size: Option<i32>,
        paging_state: Option<&[u8]>,
    ) -> Result<CqlResult, AddaxException> {
        let stream_id = self.allocate_stream_id();
        let body = encode_query_body(cql, consistency, page_size, paging_state)?;
        let req = CqlFrame::request(stream_id, OPCODE_QUERY, body);
        write_frame(&mut self.stream, &req)?;

        let resp = read_frame(&mut self.stream)?;
        match resp.opcode {
            OPCODE_RESULT => decode_result_body(&resp.body),
            OPCODE_ERROR => {
                let err = decode_error_body(&resp.body)?;
                Err(err.into_addax_exception())
            }
            other => Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("unexpected opcode 0x{other:02X} in response to QUERY"),
            )),
        }
    }

    fn allocate_stream_id(&mut self) -> i16 {
        let id = self.next_stream_id;
        self.next_stream_id = if id == i16::MAX { 1 } else { id + 1 };
        id
    }
}

/// Connects to the first reachable contact point and runs CQL v4 `STARTUP` (+ auth).
pub(crate) fn connect_and_startup(
    hosts: &[String],
    port: u16,
    username: Option<&str>,
    password: Option<&str>,
) -> Result<CqlClient, AddaxException> {
    let mut last_connect_err: Option<AddaxException> = None;
    for host in hosts {
        match CqlClient::connect(host, port) {
            Ok(mut client) => {
                client.startup(username, password)?;
                return Ok(client);
            }
            Err(err) => {
                last_connect_err = Some(err);
            }
        }
    }
    Err(last_connect_err.unwrap_or_else(|| {
        AddaxException::new(
            ErrorCode::ConnectError,
            "no Cassandra contact points configured",
        )
    }))
}

/// Parses a comma-separated `host` string into trimmed contact points.
pub(crate) fn parse_hosts(raw: &str) -> Result<Vec<String>, AddaxException> {
    let hosts: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    if hosts.is_empty() {
        return Err(AddaxException::illegal_config_value(
            "host",
            "must contain at least one host",
        ));
    }
    Ok(hosts)
}

/// Parses and validates a TCP port number (`1..=65535`).
pub(crate) fn parse_port(raw: i32) -> Result<u16, AddaxException> {
    if !(1..=65_535).contains(&raw) {
        return Err(AddaxException::illegal_config_value("port", raw));
    }
    u16::try_from(raw).map_err(|_| AddaxException::illegal_config_value("port", raw))
}

/// Maps `rdx-config`'s [`ConfigError`] into [`AddaxException`].
pub(crate) fn map_config_err(err: ConfigError) -> AddaxException {
    AddaxException::new(ErrorCode::ConfigError, err.message())
}

// -----------------------------------------------------------------------------
// Low-level CQL v4 wire helpers
// -----------------------------------------------------------------------------

fn write_short(buf: &mut Vec<u8>, v: u16) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn write_string(buf: &mut Vec<u8>, s: &str) {
    let len = u16::try_from(s.len()).unwrap_or(u16::MAX);
    write_short(buf, len);
    buf.extend_from_slice(&s.as_bytes()[..usize::from(len)]);
}

fn write_long_string(buf: &mut Vec<u8>, s: &str) -> Result<(), AddaxException> {
    let len = i32::try_from(s.len()).map_err(|_| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("CQL query length exceeds i32::MAX: {}", s.len()),
        )
    })?;
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}

fn write_bytes(buf: &mut Vec<u8>, data: Option<&[u8]>) {
    match data {
        None => buf.extend_from_slice(&(-1_i32).to_be_bytes()),
        Some(bytes) => {
            let len = i32::try_from(bytes.len()).unwrap_or(i32::MAX);
            buf.extend_from_slice(&len.to_be_bytes());
            buf.extend_from_slice(&bytes[..usize::try_from(len).unwrap_or(0)]);
        }
    }
}

struct ByteCursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn read_exact(&mut self, n: usize) -> Result<&'a [u8], AddaxException> {
        let end = self.pos.checked_add(n).ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "CQL buffer offset overflow")
        })?;
        if end > self.data.len() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "unexpected EOF in CQL payload: needed {n} bytes at offset {}, total {}",
                    self.pos,
                    self.data.len()
                ),
            ));
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u16(&mut self) -> Result<u16, AddaxException> {
        let b = self.read_exact(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn read_i32(&mut self) -> Result<i32, AddaxException> {
        let b = self.read_exact(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_string(&mut self) -> Result<String, AddaxException> {
        let len = usize::from(self.read_u16()?);
        let bytes = self.read_exact(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("invalid UTF-8 in CQL string: {e}"),
            )
        })
    }

    fn read_bytes(&mut self) -> Result<Option<Vec<u8>>, AddaxException> {
        let len = self.read_i32()?;
        if len < 0 {
            return Ok(None);
        }
        let ulen = usize::try_from(len).map_err(|_| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("invalid CQL bytes length: {len}"),
            )
        })?;
        let slice = self.read_exact(ulen)?;
        Ok(Some(slice.to_vec()))
    }
}

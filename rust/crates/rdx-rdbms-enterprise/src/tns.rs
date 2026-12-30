//! Pure-Rust Oracle TNS packet wire protocol over `std::net::TcpStream`,
//! JDBC URL parser (EZConnect + SID + TNS `DESCRIPTION`), and Oracle SQL dialect helpers.

use std::io::{Read, Write};
use std::net::TcpStream;

use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, TimestampValue};
use serde_json::Value;

use crate::sql_common::{SqlDialect, build_select_sql, connect_tcp, map_element_err};

/// TNS packet header size (8 bytes).
pub const TNS_HEADER_LEN: usize = 8;

/// Oracle TNS packet type constants.
pub mod tns_type {
    /// TNS Connect request (1).
    pub const CONNECT: u8 = 1;
    /// TNS Accept response (2).
    pub const ACCEPT: u8 = 2;
    /// TNS Refuse response (4).
    pub const REFUSE: u8 = 4;
    /// TNS Data packet (6).
    pub const DATA: u8 = 6;
}

/// TNS `DATA` sub-frame command/response tags.
pub mod data_tag {
    /// Client -> Server: execute UTF-8 SQL statement.
    pub const EXEC_SQL: u8 = 0x03;
    /// Server -> Client: JSON-encoded result set (`[[...], ...]`).
    pub const RESULT_JSON: u8 = 0x01;
    /// Server -> Client: DML/DDL OK with affected row count (`u32` BE).
    pub const OK: u8 = 0x02;
    /// Server -> Client: SQL execution error (`u32` BE len + UTF-8 message).
    pub const ERROR: u8 = 0x03;
    /// Server -> Client: binary TLV typed result set.
    pub const RESULT_TLV: u8 = 0x04;
}

/// Parsed Oracle JDBC endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OracleEndpoint {
    /// Target host.
    pub host: String,
    /// Target port (default `1521`).
    pub port: u16,
    /// Oracle Service Name (if specified via `//host:port/service` or `SERVICE_NAME=`).
    pub service_name: Option<String>,
    /// Oracle SID (if specified via `host:port:sid` or `SID=`).
    pub sid: Option<String>,
}

impl OracleEndpoint {
    /// Returns the effective target identifier (`service_name` or `sid`).
    #[must_use]
    pub fn target_name(&self) -> &str {
        self.service_name
            .as_deref()
            .or(self.sid.as_deref())
            .unwrap_or("ORCL")
    }
}

/// Parses Oracle thin JDBC URLs in all three standard formats:
/// - `jdbc:oracle:thin:@//host[:port]/service`
/// - `jdbc:oracle:thin:@host[:port]:sid`
/// - `jdbc:oracle:thin:@(DESCRIPTION=...(HOST=...)(PORT=...)(SERVICE_NAME=.../SID=...))`
pub fn parse_oracle_jdbc_url(url: &str) -> Result<OracleEndpoint, AddaxException> {
    let trimmed = url.trim();
    let prefix = "jdbc:oracle:thin:@";
    if trimmed.len() < prefix.len() || !trimmed[..prefix.len()].eq_ignore_ascii_case(prefix) {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }
    let rest = trimmed[prefix.len()..].trim();
    if rest.is_empty() {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }

    if rest.starts_with('(') {
        return parse_oracle_tns_description(rest, url);
    }

    if let Some(ez) = rest.strip_prefix("//") {
        let (host_port, service) = ez
            .split_once('/')
            .ok_or_else(|| AddaxException::illegal_config_value("jdbcUrl", url))?;
        let service = service.split('?').next().unwrap_or("").trim();
        if service.is_empty() {
            return Err(AddaxException::illegal_config_value("jdbcUrl", url));
        }
        let (host, port) = parse_host_port(host_port.trim(), 1521, url)?;
        return Ok(OracleEndpoint {
            host,
            port,
            service_name: Some(service.to_owned()),
            sid: None,
        });
    }

    // Legacy SID syntax: host[:port]:sid
    let parts: Vec<&str> = rest.split(':').collect();
    match parts.as_slice() {
        [host, port_str, sid] if !host.trim().is_empty() && !sid.trim().is_empty() => {
            let port = port_str
                .trim()
                .parse::<u16>()
                .map_err(|_| AddaxException::illegal_config_value("jdbcUrl", url))?;
            Ok(OracleEndpoint {
                host: host.trim().to_owned(),
                port,
                service_name: None,
                sid: Some(sid.trim().to_owned()),
            })
        }
        [host, sid] if !host.trim().is_empty() && !sid.trim().is_empty() => Ok(OracleEndpoint {
            host: host.trim().to_owned(),
            port: 1521,
            service_name: None,
            sid: Some(sid.trim().to_owned()),
        }),
        _ => Err(AddaxException::illegal_config_value("jdbcUrl", url)),
    }
}

fn parse_oracle_tns_description(
    desc: &str,
    full_url: &str,
) -> Result<OracleEndpoint, AddaxException> {
    let host = extract_tns_kv(desc, "HOST")
        .ok_or_else(|| AddaxException::illegal_config_value("jdbcUrl", full_url))?;
    let port = match extract_tns_kv(desc, "PORT") {
        Some(p) => p
            .parse::<u16>()
            .map_err(|_| AddaxException::illegal_config_value("jdbcUrl", full_url))?,
        None => 1521,
    };
    let service_name = extract_tns_kv(desc, "SERVICE_NAME");
    let sid = extract_tns_kv(desc, "SID");
    if service_name.is_none() && sid.is_none() {
        return Err(AddaxException::illegal_config_value("jdbcUrl", full_url));
    }
    Ok(OracleEndpoint {
        host,
        port,
        service_name,
        sid,
    })
}

fn extract_tns_kv(desc: &str, target_key: &str) -> Option<String> {
    let upper = desc.to_ascii_uppercase();
    let needle = format!("({target_key}=");
    let start_idx = upper.find(&needle)? + needle.len();
    let rest = &desc[start_idx..];
    let end_idx = rest.find(')')?;
    let value = rest[..end_idx].trim();
    (!value.is_empty()).then(|| value.to_owned())
}

fn parse_host_port(
    authority: &str,
    default_port: u16,
    full_url: &str,
) -> Result<(String, u16), AddaxException> {
    if authority.is_empty() {
        return Err(AddaxException::illegal_config_value("jdbcUrl", full_url));
    }
    if let Some((host, port_str)) = authority.rsplit_once(':') {
        let port = port_str
            .parse::<u16>()
            .map_err(|_| AddaxException::illegal_config_value("jdbcUrl", full_url))?;
        if host.is_empty() {
            return Err(AddaxException::illegal_config_value("jdbcUrl", full_url));
        }
        Ok((host.to_owned(), port))
    } else {
        Ok((authority.to_owned(), default_port))
    }
}

/// Quotes an Oracle SQL identifier using `"ident"`.
#[must_use]
pub fn oracle_quote_ident(ident: &str) -> String {
    SqlDialect::Oracle.quote_ident(ident)
}

/// Wraps a `SELECT` query with Oracle `WHERE ROWNUM <= limit`.
#[must_use]
pub fn oracle_rownum_select(
    table: &str,
    columns: &[String],
    limit: usize,
    where_clause: Option<&str>,
) -> String {
    let inner = build_select_sql(SqlDialect::Oracle, table, columns, where_clause);
    format!("SELECT * FROM ({inner}) WHERE ROWNUM <= {limit}")
}

/// Writes an 8-byte-framed Oracle TNS packet.
pub fn write_tns_packet(
    stream: &mut impl Write,
    packet_type: u8,
    payload: &[u8],
) -> Result<(), AddaxException> {
    let total_len = u16::try_from(TNS_HEADER_LEN + payload.len()).map_err(|_| {
        AddaxException::new(
            ErrorCode::RuntimeError,
            "TNS packet length exceeds u16::MAX",
        )
    })?;
    let len_bytes = total_len.to_be_bytes();
    let header = [
        len_bytes[0],
        len_bytes[1],
        0x00,
        0x00, // packet checksum
        packet_type,
        0x00, // reserved
        0x00,
        0x00, // header checksum
    ];
    stream.write_all(&header).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to write TNS header: {err}"),
            err,
        )
    })?;
    if !payload.is_empty() {
        stream.write_all(payload).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to write TNS payload: {err}"),
                err,
            )
        })?;
    }
    stream.flush().map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to flush TNS stream: {err}"),
            err,
        )
    })
}

/// Reads an 8-byte-framed Oracle TNS packet, returning `(packet_type, payload)`.
pub fn read_tns_packet(stream: &mut impl Read) -> Result<(u8, Vec<u8>), AddaxException> {
    let mut header = [0u8; TNS_HEADER_LEN];
    stream.read_exact(&mut header).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to read TNS packet header: {err}"),
            err,
        )
    })?;
    let total_len = usize::from(u16::from_be_bytes([header[0], header[1]]));
    let packet_type = header[4];
    if total_len < TNS_HEADER_LEN {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Invalid TNS packet length {total_len} (< {TNS_HEADER_LEN})"),
        ));
    }
    let body_len = total_len - TNS_HEADER_LEN;
    let mut body = vec![0u8; body_len];
    if body_len > 0 {
        stream.read_exact(&mut body).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to read TNS packet payload: {err}"),
                err,
            )
        })?;
    }
    Ok((packet_type, body))
}

/// Blocking Oracle TNS wire client.
#[derive(Debug)]
pub struct TnsClient {
    stream: TcpStream,
}

impl TnsClient {
    /// Connects to an Oracle TNS endpoint and performs the `CONNECT` -> `ACCEPT`/`REFUSE` handshake.
    pub fn connect(
        endpoint: &OracleEndpoint,
        username: &str,
        password: &str,
        timeout_ms: u64,
    ) -> Result<Self, AddaxException> {
        let mut stream = connect_tcp(&endpoint.host, endpoint.port, timeout_ms)?;

        let connect_data = format!(
            "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST={})(PORT={}))(CONNECT_DATA=(SERVICE_NAME={})(USER={})(AUTH={})))",
            endpoint.host,
            endpoint.port,
            endpoint.target_name(),
            username,
            if password.is_empty() { "NONE" } else { "PWD" }
        );
        let connect_payload = build_tns_connect_payload(&connect_data);
        write_tns_packet(&mut stream, tns_type::CONNECT, &connect_payload)?;

        let (resp_type, resp_body) = read_tns_packet(&mut stream)?;
        match resp_type {
            tns_type::ACCEPT => Ok(Self { stream }),
            tns_type::REFUSE => {
                let reason = parse_tns_refuse_reason(&resp_body);
                Err(AddaxException::new(
                    ErrorCode::LoginError,
                    format!("Oracle TNS connection refused: {reason}"),
                ))
            }
            other => Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("Unexpected Oracle TNS handshake packet type {other}"),
            )),
        }
    }

    /// Executes a SQL statement over a TNS `DATA` packet and decodes the response frame.
    pub fn execute_sql(&mut self, sql: &str) -> Result<Vec<DefaultRecord>, AddaxException> {
        let sql_bytes = sql.as_bytes();
        let sql_len = u32::try_from(sql_bytes.len()).map_err(|_| {
            AddaxException::new(ErrorCode::RuntimeError, "SQL statement length overflow")
        })?;
        let mut payload = Vec::with_capacity(2 + 1 + 4 + sql_bytes.len());
        payload.extend_from_slice(&[0x00, 0x00]); // TNS data flags
        payload.push(data_tag::EXEC_SQL);
        payload.extend_from_slice(&sql_len.to_be_bytes());
        payload.extend_from_slice(sql_bytes);

        write_tns_packet(&mut self.stream, tns_type::DATA, &payload)?;
        let (resp_type, resp_body) = read_tns_packet(&mut self.stream)?;
        if resp_type == tns_type::REFUSE {
            let reason = parse_tns_refuse_reason(&resp_body);
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Oracle TNS refused request: {reason}"),
            ));
        }
        if resp_type != tns_type::DATA {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Unexpected Oracle TNS response packet type {resp_type}"),
            ));
        }
        if resp_body.len() < 3 {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                "Truncated Oracle TNS DATA response",
            ));
        }

        let tag = resp_body[2];
        let body = &resp_body[3..];
        match tag {
            data_tag::OK => Ok(Vec::new()),
            data_tag::ERROR => {
                let msg = decode_len_prefixed_utf8(body)?;
                Err(AddaxException::new(ErrorCode::ExecuteFail, msg))
            }
            data_tag::RESULT_JSON => {
                let json_str = decode_len_prefixed_utf8(body)?;
                decode_json_rows(&json_str)
            }
            data_tag::RESULT_TLV => decode_tlv_rows(body),
            other => Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Unsupported Oracle TNS DATA response tag 0x{other:02X}"),
            )),
        }
    }
}

fn build_tns_connect_payload(connect_data: &str) -> Vec<u8> {
    let data_bytes = connect_data.as_bytes();
    let header_len: u16 = 50; // 58 total minus 8-byte TNS packet header
    let data_len = u16::try_from(data_bytes.len()).unwrap_or(u16::MAX);

    let mut buf = vec![0u8; usize::from(header_len)];
    buf[0..2].copy_from_slice(&314_u16.to_be_bytes()); // TNS version 3.14
    buf[2..4].copy_from_slice(&300_u16.to_be_bytes()); // compat version
    buf[6..8].copy_from_slice(&8192_u16.to_be_bytes()); // SDU
    buf[8..10].copy_from_slice(&65535_u16.to_be_bytes()); // TDU
    buf[16..18].copy_from_slice(&data_len.to_be_bytes()); // connect data length
    buf[18..20].copy_from_slice(&(TNS_HEADER_LEN as u16 + header_len).to_be_bytes()); // connect data offset
    buf.extend_from_slice(&data_bytes[..usize::from(data_len)]);
    buf
}

fn parse_tns_refuse_reason(body: &[u8]) -> String {
    if body.len() >= 4 {
        let data_len = usize::from(u16::from_be_bytes([body[2], body[3]]));
        if data_len > 0 && body.len() >= 4 + data_len {
            return String::from_utf8_lossy(&body[4..4 + data_len]).into_owned();
        }
    }
    if body.is_empty() {
        "connection refused".to_owned()
    } else {
        String::from_utf8_lossy(body).into_owned()
    }
}

fn decode_len_prefixed_utf8(bytes: &[u8]) -> Result<String, AddaxException> {
    if bytes.len() < 4 {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            "Truncated length-prefixed payload in TNS DATA frame",
        ));
    }
    let len = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    if bytes.len() < 4 + len {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Truncated TNS payload: expected {len} bytes"),
        ));
    }
    Ok(String::from_utf8_lossy(&bytes[4..4 + len]).into_owned())
}

fn decode_json_rows(json_str: &str) -> Result<Vec<DefaultRecord>, AddaxException> {
    let val: Value = serde_json::from_str(json_str).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ExecuteFail,
            format!("Invalid JSON payload in TNS result set: {err}"),
            err,
        )
    })?;
    let arr = match &val {
        Value::Array(rows) => rows,
        Value::Object(map) => match map.get("rows") {
            Some(Value::Array(rows)) => rows,
            _ => {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    "Expected JSON array of rows in TNS result set",
                ));
            }
        },
        _ => {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "Expected JSON array of rows in TNS result set",
            ));
        }
    };

    let mut records = Vec::with_capacity(arr.len());
    for row_val in arr {
        let Some(cells) = row_val.as_array() else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "Each TNS result row must be a JSON array",
            ));
        };
        let mut record = DefaultRecord::new();
        for cell in cells {
            record.add_column(json_cell_to_column(cell)?);
        }
        records.push(record);
    }
    Ok(records)
}

fn json_cell_to_column(cell: &Value) -> Result<Column, AddaxException> {
    match cell {
        Value::Null => Ok(Column::null_string()),
        Value::Bool(b) => Ok(Column::from_bool(Some(*b))),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Column::from_i64(Some(i)))
            } else if let Some(f) = n.as_f64() {
                Column::from_f64(Some(f)).map_err(map_element_err)
            } else {
                Ok(Column::from_string(Some(n.to_string())))
            }
        }
        Value::String(s) => Ok(Column::from_string(Some(s.clone()))),
        Value::Object(map) => {
            if let Some(Value::Array(bytes_arr)) = map.get("bytes") {
                let mut raw = Vec::with_capacity(bytes_arr.len());
                for b in bytes_arr {
                    let byte = b
                        .as_u64()
                        .and_then(|v| u8::try_from(v).ok())
                        .ok_or_else(|| {
                            AddaxException::new(
                                ErrorCode::ExecuteFail,
                                "Invalid byte value in TNS row",
                            )
                        })?;
                    raw.push(byte);
                }
                return Ok(Column::from_bytes(Some(raw)));
            }
            if let Some(ms) = map.get("timestamp").and_then(Value::as_i64) {
                return Ok(Column::from_timestamp(Some(
                    TimestampValue::from_epoch_millis(ms),
                )));
            }
            Ok(Column::from_string(Some(cell.to_string())))
        }
        Value::Array(_) => Ok(Column::from_string(Some(cell.to_string()))),
    }
}

fn decode_tlv_rows(bytes: &[u8]) -> Result<Vec<DefaultRecord>, AddaxException> {
    if bytes.len() < 6 {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            "Truncated TNS TLV result header",
        ));
    }
    let col_count = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
    let row_count = u32::from_be_bytes([bytes[2], bytes[3], bytes[4], bytes[5]]) as usize;
    let mut pos = 6usize;

    let mut records = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let mut record = DefaultRecord::new();
        for _ in 0..col_count {
            if pos >= bytes.len() {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    "Unexpected EOF in TNS TLV cell",
                ));
            }
            let tag = bytes[pos];
            pos += 1;
            let col = match tag {
                0 => Column::null_string(),
                1 => {
                    let slice = take_slice(bytes, &mut pos, 8)?;
                    let v = i64::from_be_bytes([
                        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6],
                        slice[7],
                    ]);
                    Column::from_i64(Some(v))
                }
                2 => {
                    let slice = take_slice(bytes, &mut pos, 8)?;
                    let v = f64::from_be_bytes([
                        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6],
                        slice[7],
                    ]);
                    Column::from_f64(Some(v)).map_err(map_element_err)?
                }
                3 => {
                    let slice = take_slice(bytes, &mut pos, 1)?;
                    Column::from_bool(Some(slice[0] != 0))
                }
                4 => {
                    let len_slice = take_slice(bytes, &mut pos, 4)?;
                    let len = u32::from_be_bytes([
                        len_slice[0],
                        len_slice[1],
                        len_slice[2],
                        len_slice[3],
                    ]) as usize;
                    let raw = take_slice(bytes, &mut pos, len)?;
                    Column::from_string(Some(String::from_utf8_lossy(raw).into_owned()))
                }
                5 => {
                    let len_slice = take_slice(bytes, &mut pos, 4)?;
                    let len = u32::from_be_bytes([
                        len_slice[0],
                        len_slice[1],
                        len_slice[2],
                        len_slice[3],
                    ]) as usize;
                    let raw = take_slice(bytes, &mut pos, len)?;
                    Column::from_bytes(Some(raw.to_vec()))
                }
                6 => {
                    let slice = take_slice(bytes, &mut pos, 8)?;
                    let ms = i64::from_be_bytes([
                        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6],
                        slice[7],
                    ]);
                    Column::from_timestamp(Some(TimestampValue::from_epoch_millis(ms)))
                }
                other => {
                    return Err(AddaxException::new(
                        ErrorCode::NotSupportType,
                        format!("Unsupported TNS TLV cell tag {other}"),
                    ));
                }
            };
            record.add_column(col);
        }
        records.push(record);
    }
    Ok(records)
}

fn take_slice<'a>(bytes: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8], AddaxException> {
    let end = pos
        .checked_add(n)
        .ok_or_else(|| AddaxException::new(ErrorCode::IoError, "TNS TLV offset overflow"))?;
    if end > bytes.len() {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            "Unexpected EOF in TNS TLV payload",
        ));
    }
    let slice = &bytes[*pos..end];
    *pos = end;
    Ok(slice)
}

//! Pure-Rust SAP HANA SQL Command Network Protocol over `std::net::TcpStream`,
//! JDBC URL parser, and HANA SQL dialect helpers.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;

use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, TimestampValue};

use crate::sql_common::{SqlDialect, WriteMode, build_upsert_sql, connect_tcp, map_element_err};

/// SAP HANA session packet header length (32 bytes).
pub const HANA_SESSION_HEADER_LEN: usize = 32;
/// SAP HANA segment header length (24 bytes).
pub const HANA_SEGMENT_HEADER_LEN: usize = 24;
/// SAP HANA part header length (16 bytes).
pub const HANA_PART_HEADER_LEN: usize = 16;

/// SAP HANA segment kind constants.
pub mod segment_kind {
    /// Client request segment.
    pub const REQUEST: i8 = 1;
    /// Server reply segment.
    pub const REPLY: i8 = 2;
    /// Server error segment.
    pub const ERROR: i8 = 5;
}

/// SAP HANA message type constants.
pub mod message_type {
    /// `EXECUTE_DIRECT` (0x02).
    pub const EXECUTE_DIRECT: u8 = 0x02;
    /// `PREPARE` (0x03).
    pub const PREPARE: u8 = 0x03;
    /// `AUTHENTICATE` (0x41).
    pub const AUTHENTICATE: u8 = 0x41;
    /// `CONNECT` (0x42).
    pub const CONNECT: u8 = 0x42;
}

/// SAP HANA part kind constants.
pub mod part_kind {
    /// SQL command text (`COMMAND`, 0x03).
    pub const COMMAND: u8 = 0x03;
    /// Result set rows (`RESULTSET`, 0x05).
    pub const RESULTSET: u8 = 0x05;
    /// Error payload (`ERROR`, 0x06).
    pub const ERROR: u8 = 0x06;
    /// Authentication credentials (`AUTHENTICATION`, 0x21).
    pub const AUTHENTICATION: u8 = 0x21;
    /// Connect options (`CONNECT_OPTIONS`, 0x23).
    pub const CONNECT_OPTIONS: u8 = 0x23;
}

/// Typed cell tags inside a HANA `RESULTSET` part.
pub mod cell_tag {
    /// SQL NULL.
    pub const NULL: u8 = 0;
    /// 32-bit signed integer (LE).
    pub const INT: u8 = 1;
    /// 64-bit signed integer (LE).
    pub const BIGINT: u8 = 2;
    /// 64-bit IEEE-754 float (LE).
    pub const DOUBLE: u8 = 3;
    /// Boolean (1 byte).
    pub const BOOL: u8 = 4;
    /// UTF-8 string (`u32` LE len + bytes).
    pub const STRING: u8 = 5;
    /// Raw bytes (`u32` LE len + bytes).
    pub const BYTES: u8 = 6;
    /// Timestamp (`i64` LE epoch millis).
    pub const TIMESTAMP: u8 = 7;
}

/// Parsed SAP HANA JDBC endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HanaEndpoint {
    /// Target host.
    pub host: String,
    /// Target port (default `30015`).
    pub port: u16,
    /// Optional tenant database name.
    pub database: Option<String>,
    /// Additional query properties.
    pub properties: BTreeMap<String, String>,
}

/// Parses `jdbc:sap://host[:port][/?databaseName=db&...]`.
pub fn parse_hana_jdbc_url(url: &str) -> Result<HanaEndpoint, AddaxException> {
    let trimmed = url.trim();
    let prefix = "jdbc:sap://";
    if trimmed.len() < prefix.len() || !trimmed[..prefix.len()].eq_ignore_ascii_case(prefix) {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }
    let rest = &trimmed[prefix.len()..];
    let (before_query, query) = match rest.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (rest, None),
    };
    let (authority, path_db) = match before_query.split_once('/') {
        Some((a, p)) => {
            let db = p.trim();
            (a.trim(), (!db.is_empty()).then(|| db.to_owned()))
        }
        None => (before_query.trim(), None),
    };
    if authority.is_empty() {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }
    let (host, port) = if let Some((h, p_str)) = authority.rsplit_once(':') {
        let port = p_str
            .parse::<u16>()
            .map_err(|_| AddaxException::illegal_config_value("jdbcUrl", url))?;
        if h.is_empty() {
            return Err(AddaxException::illegal_config_value("jdbcUrl", url));
        }
        (h.to_owned(), port)
    } else {
        (authority.to_owned(), 30015)
    };

    let mut properties = BTreeMap::new();
    let mut database = path_db;
    if let Some(q) = query {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                let key = k.trim().to_owned();
                let val = v.trim().to_owned();
                if key.eq_ignore_ascii_case("databaseName") {
                    database = Some(val.clone());
                }
                properties.insert(key, val);
            }
        }
    }

    Ok(HanaEndpoint {
        host,
        port,
        database,
        properties,
    })
}

/// Quotes a SAP HANA identifier using `"ident"`.
#[must_use]
pub fn hana_quote_ident(ident: &str) -> String {
    SqlDialect::Hana.quote_ident(ident)
}

/// Builds a SAP HANA `UPSERT ... WITH PRIMARY KEY` statement.
pub fn hana_upsert_sql(
    table: &str,
    columns: &[String],
    row: &DefaultRecord,
) -> Result<String, AddaxException> {
    build_upsert_sql(SqlDialect::Hana, table, columns, row, WriteMode::Update)
}

/// Decoded SAP HANA wire packet (single-segment representation).
#[derive(Debug, Clone)]
pub struct HanaPacket {
    /// Session ID assigned by the HANA server.
    pub session_id: i64,
    /// Monotonic packet counter.
    pub packet_count: u32,
    /// Segment kind (`REQUEST`, `REPLY`, or `ERROR`).
    pub segment_kind: i8,
    /// Message type / function code.
    pub message_type: u8,
    /// Decoded typed parts `(part_kind, payload)`.
    pub parts: Vec<(u8, Vec<u8>)>,
}

/// Writes a framed SAP HANA SQL Command Network Protocol packet (32-byte session header +
/// 24-byte segment header + 16-byte part headers).
pub fn write_hana_packet(
    stream: &mut impl Write,
    session_id: i64,
    packet_count: u32,
    seg_kind: i8,
    msg_type: u8,
    parts: &[(u8, &[u8])],
) -> Result<(), AddaxException> {
    let mut parts_buf = Vec::new();
    for &(kind, payload) in parts {
        let len_i32 = i32::try_from(payload.len()).map_err(|_| {
            AddaxException::new(ErrorCode::RuntimeError, "HANA part payload overflow")
        })?;
        let mut p_hdr = [0u8; HANA_PART_HEADER_LEN];
        p_hdr[0] = kind;
        p_hdr[1] = 0; // attributes
        p_hdr[2..4].copy_from_slice(&1_i16.to_le_bytes()); // argument_count
        p_hdr[8..12].copy_from_slice(&len_i32.to_le_bytes()); // buffer_length
        p_hdr[12..16].copy_from_slice(&len_i32.to_le_bytes()); // buffer_size
        parts_buf.extend_from_slice(&p_hdr);
        parts_buf.extend_from_slice(payload);
    }

    let seg_len = i32::try_from(HANA_SEGMENT_HEADER_LEN + parts_buf.len()).map_err(|_| {
        AddaxException::new(ErrorCode::RuntimeError, "HANA segment length overflow")
    })?;
    let num_parts = i16::try_from(parts.len())
        .map_err(|_| AddaxException::new(ErrorCode::RuntimeError, "HANA part count overflow"))?;

    let mut seg_hdr = [0u8; HANA_SEGMENT_HEADER_LEN];
    seg_hdr[0..4].copy_from_slice(&seg_len.to_le_bytes());
    seg_hdr[4..8].copy_from_slice(&0_i32.to_le_bytes()); // segment_offset
    seg_hdr[8..10].copy_from_slice(&num_parts.to_le_bytes());
    seg_hdr[10..12].copy_from_slice(&1_i16.to_le_bytes()); // segment_number
    seg_hdr[12] = seg_kind as u8;
    seg_hdr[13] = msg_type;

    let var_part_len = u32::try_from(seg_len)
        .map_err(|_| AddaxException::new(ErrorCode::RuntimeError, "HANA var_part_len overflow"))?;
    let mut sess_hdr = [0u8; HANA_SESSION_HEADER_LEN];
    sess_hdr[0..8].copy_from_slice(&session_id.to_le_bytes());
    sess_hdr[8..12].copy_from_slice(&packet_count.to_le_bytes());
    sess_hdr[12..16].copy_from_slice(&var_part_len.to_le_bytes());
    sess_hdr[16..20].copy_from_slice(&var_part_len.to_le_bytes());
    sess_hdr[20..22].copy_from_slice(&1_i16.to_le_bytes()); // num_segments = 1

    stream.write_all(&sess_hdr).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to write HANA session header: {err}"),
            err,
        )
    })?;
    stream.write_all(&seg_hdr).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to write HANA segment header: {err}"),
            err,
        )
    })?;
    stream.write_all(&parts_buf).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to write HANA parts: {err}"),
            err,
        )
    })?;
    stream.flush().map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to flush HANA stream: {err}"),
            err,
        )
    })
}

/// Reads and decodes a framed SAP HANA packet.
pub fn read_hana_packet(stream: &mut impl Read) -> Result<HanaPacket, AddaxException> {
    let mut sess_hdr = [0u8; HANA_SESSION_HEADER_LEN];
    stream.read_exact(&mut sess_hdr).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to read HANA session header: {err}"),
            err,
        )
    })?;
    let session_id = i64::from_le_bytes([
        sess_hdr[0],
        sess_hdr[1],
        sess_hdr[2],
        sess_hdr[3],
        sess_hdr[4],
        sess_hdr[5],
        sess_hdr[6],
        sess_hdr[7],
    ]);
    let packet_count = u32::from_le_bytes([sess_hdr[8], sess_hdr[9], sess_hdr[10], sess_hdr[11]]);
    let var_part_len =
        u32::from_le_bytes([sess_hdr[12], sess_hdr[13], sess_hdr[14], sess_hdr[15]]) as usize;
    if var_part_len < HANA_SEGMENT_HEADER_LEN {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Invalid HANA var_part_len {var_part_len} (< {HANA_SEGMENT_HEADER_LEN})"),
        ));
    }

    let mut var_buf = vec![0u8; var_part_len];
    stream.read_exact(&mut var_buf).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to read HANA variable part: {err}"),
            err,
        )
    })?;

    let num_parts = usize::try_from(i16::from_le_bytes([var_buf[8], var_buf[9]])).unwrap_or(0);
    let seg_kind = var_buf[12] as i8;
    let msg_type = var_buf[13];

    let mut pos = HANA_SEGMENT_HEADER_LEN;
    let mut parts = Vec::with_capacity(num_parts);
    for _ in 0..num_parts {
        if pos + HANA_PART_HEADER_LEN > var_buf.len() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                "Truncated HANA part header",
            ));
        }
        let kind = var_buf[pos];
        let buf_len = usize::try_from(i32::from_le_bytes([
            var_buf[pos + 8],
            var_buf[pos + 9],
            var_buf[pos + 10],
            var_buf[pos + 11],
        ]))
        .map_err(|_| AddaxException::new(ErrorCode::IoError, "Negative HANA part length"))?;
        pos += HANA_PART_HEADER_LEN;
        if pos + buf_len > var_buf.len() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                "Truncated HANA part payload",
            ));
        }
        parts.push((kind, var_buf[pos..pos + buf_len].to_vec()));
        pos += buf_len;
    }

    Ok(HanaPacket {
        session_id,
        packet_count,
        segment_kind: seg_kind,
        message_type: msg_type,
        parts,
    })
}

/// Blocking SAP HANA SQL Command Network Protocol client.
#[derive(Debug)]
pub struct HanaClient {
    stream: TcpStream,
    session_id: i64,
    packet_count: u32,
}

impl HanaClient {
    /// Connects to a SAP HANA endpoint and performs the `AUTHENTICATE` / `CONNECT` handshake.
    pub fn connect(
        endpoint: &HanaEndpoint,
        username: &str,
        password: &str,
        timeout_ms: u64,
    ) -> Result<Self, AddaxException> {
        let mut stream = connect_tcp(&endpoint.host, endpoint.port, timeout_ms)?;

        let mut auth_payload = Vec::new();
        write_len_prefixed(&mut auth_payload, username.as_bytes())?;
        write_len_prefixed(&mut auth_payload, password.as_bytes())?;
        write_len_prefixed(
            &mut auth_payload,
            endpoint.database.as_deref().unwrap_or("").as_bytes(),
        )?;

        write_hana_packet(
            &mut stream,
            -1,
            1,
            segment_kind::REQUEST,
            message_type::AUTHENTICATE,
            &[(part_kind::AUTHENTICATION, &auth_payload)],
        )?;

        let reply = read_hana_packet(&mut stream)?;
        if reply.segment_kind == segment_kind::ERROR {
            let msg = extract_hana_error(&reply.parts);
            return Err(AddaxException::new(ErrorCode::LoginError, msg));
        }
        for (kind, payload) in &reply.parts {
            if *kind == part_kind::ERROR {
                return Err(AddaxException::new(
                    ErrorCode::LoginError,
                    parse_hana_error_payload(payload),
                ));
            }
        }

        Ok(Self {
            stream,
            session_id: reply.session_id,
            packet_count: reply.packet_count.saturating_add(1),
        })
    }

    /// Executes a SQL statement via `EXECUTE_DIRECT` (`0x02`) and decodes any returned rows.
    pub fn execute_direct(&mut self, sql: &str) -> Result<Vec<DefaultRecord>, AddaxException> {
        let pkt_num = self.packet_count;
        self.packet_count = self.packet_count.saturating_add(1);

        write_hana_packet(
            &mut self.stream,
            self.session_id,
            pkt_num,
            segment_kind::REQUEST,
            message_type::EXECUTE_DIRECT,
            &[(part_kind::COMMAND, sql.as_bytes())],
        )?;

        let reply = read_hana_packet(&mut self.stream)?;
        if reply.segment_kind == segment_kind::ERROR {
            let msg = extract_hana_error(&reply.parts);
            return Err(AddaxException::new(ErrorCode::ExecuteFail, msg));
        }

        let mut rows = Vec::new();
        for (kind, payload) in &reply.parts {
            match *kind {
                part_kind::ERROR => {
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        parse_hana_error_payload(payload),
                    ));
                }
                part_kind::RESULTSET => {
                    rows.extend(decode_hana_resultset(payload)?);
                }
                _ => {}
            }
        }
        Ok(rows)
    }
}

fn write_len_prefixed(buf: &mut Vec<u8>, data: &[u8]) -> Result<(), AddaxException> {
    let len = u32::try_from(data.len())
        .map_err(|_| AddaxException::new(ErrorCode::RuntimeError, "HANA field length overflow"))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(data);
    Ok(())
}

fn extract_hana_error(parts: &[(u8, Vec<u8>)]) -> String {
    for (kind, payload) in parts {
        if *kind == part_kind::ERROR {
            return parse_hana_error_payload(payload);
        }
    }
    "SAP HANA returned an error segment".to_owned()
}

fn parse_hana_error_payload(payload: &[u8]) -> String {
    if payload.len() >= 8 {
        let err_code = i32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
        let msg_len = u32::from_le_bytes([payload[4], payload[5], payload[6], payload[7]]) as usize;
        if payload.len() >= 8 + msg_len {
            let msg = String::from_utf8_lossy(&payload[8..8 + msg_len]);
            return format!("SAP HANA error {err_code}: {msg}");
        }
    }
    String::from_utf8_lossy(payload).into_owned()
}

fn decode_hana_resultset(payload: &[u8]) -> Result<Vec<DefaultRecord>, AddaxException> {
    if payload.len() < 6 {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            "Truncated HANA RESULTSET header",
        ));
    }
    let col_count = usize::from(u16::from_le_bytes([payload[0], payload[1]]));
    let row_count = u32::from_le_bytes([payload[2], payload[3], payload[4], payload[5]]) as usize;
    let mut pos = 6usize;

    let mut records = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let mut record = DefaultRecord::new();
        for _ in 0..col_count {
            let tag = take_bytes(payload, &mut pos, 1)?[0];
            let col = match tag {
                cell_tag::NULL => Column::null_string(),
                cell_tag::INT => {
                    let b = take_bytes(payload, &mut pos, 4)?;
                    Column::from_i64(Some(i64::from(i32::from_le_bytes([
                        b[0], b[1], b[2], b[3],
                    ]))))
                }
                cell_tag::BIGINT => {
                    let b = take_bytes(payload, &mut pos, 8)?;
                    Column::from_i64(Some(i64::from_le_bytes([
                        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
                    ])))
                }
                cell_tag::DOUBLE => {
                    let b = take_bytes(payload, &mut pos, 8)?;
                    let v = f64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
                    Column::from_f64(Some(v)).map_err(map_element_err)?
                }
                cell_tag::BOOL => {
                    let b = take_bytes(payload, &mut pos, 1)?;
                    Column::from_bool(Some(b[0] != 0))
                }
                cell_tag::STRING => {
                    let len_b = take_bytes(payload, &mut pos, 4)?;
                    let len = u32::from_le_bytes([len_b[0], len_b[1], len_b[2], len_b[3]]) as usize;
                    let raw = take_bytes(payload, &mut pos, len)?;
                    Column::from_string(Some(String::from_utf8_lossy(raw).into_owned()))
                }
                cell_tag::BYTES => {
                    let len_b = take_bytes(payload, &mut pos, 4)?;
                    let len = u32::from_le_bytes([len_b[0], len_b[1], len_b[2], len_b[3]]) as usize;
                    let raw = take_bytes(payload, &mut pos, len)?;
                    Column::from_bytes(Some(raw.to_vec()))
                }
                cell_tag::TIMESTAMP => {
                    let b = take_bytes(payload, &mut pos, 8)?;
                    let ms = i64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
                    Column::from_timestamp(Some(TimestampValue::from_epoch_millis(ms)))
                }
                other => {
                    return Err(AddaxException::new(
                        ErrorCode::NotSupportType,
                        format!("Unsupported HANA RESULTSET cell tag {other}"),
                    ));
                }
            };
            record.add_column(col);
        }
        records.push(record);
    }
    Ok(records)
}

fn take_bytes<'a>(buf: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8], AddaxException> {
    let end = pos
        .checked_add(n)
        .ok_or_else(|| AddaxException::new(ErrorCode::IoError, "HANA buffer offset overflow"))?;
    if end > buf.len() {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            "Unexpected EOF in HANA RESULTSET payload",
        ));
    }
    let slice = &buf[*pos..end];
    *pos = end;
    Ok(slice)
}

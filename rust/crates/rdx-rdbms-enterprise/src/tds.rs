//! Pure-Rust TDS 7.4 (Microsoft SQL Server) and TDS 5.0 (Sybase ASE) wire protocols
//! over `std::net::TcpStream`, plus JDBC URL parsers and dialect helpers.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;

use chrono::{Duration as ChronoDuration, NaiveDate};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, TimestampValue};

use crate::sql_common::{SqlDialect, build_select_sql, connect_tcp, map_element_err};

/// TDS packet header length (8 bytes).
pub const TDS_HEADER_LEN: usize = 8;
/// Default TDS packet payload chunk size.
pub const TDS_MAX_PAYLOAD: usize = 4088;

/// TDS packet type constants.
pub mod packet_type {
    /// TDS 7.4 SQL batch request.
    pub const SQL_BATCH: u8 = 0x01;
    /// TDS 5.0 login packet.
    pub const TDS5_LOGIN: u8 = 0x02;
    /// Tabular result response from server (TDS 5.0 & 7.4).
    pub const TABULAR_RESULT: u8 = 0x04;
    /// TDS 5.0 language (SQL text) packet.
    pub const TDS5_LANGUAGE: u8 = 0x0F;
    /// TDS 7.4 LOGIN7 packet.
    pub const LOGIN7: u8 = 0x10;
    /// TDS 7.4 PRELOGIN packet.
    pub const PRELOGIN: u8 = 0x12;
}

/// TDS token type constants.
pub mod token {
    /// TDS 7.4 column metadata.
    pub const COLMETADATA: u8 = 0x81;
    /// TDS 7.4 error token.
    pub const ERROR: u8 = 0xAA;
    /// TDS 7.4 info token.
    pub const INFO: u8 = 0xAB;
    /// TDS 7.4 login acknowledgement.
    pub const LOGINACK: u8 = 0xAD;
    /// TDS row data (5.0 & 7.4).
    pub const ROW: u8 = 0xD1;
    /// TDS envchange token.
    pub const ENVCHANGE: u8 = 0xE3;
    /// TDS 5.0 extended error data (EED).
    pub const TDS5_EED: u8 = 0xE5;
    /// TDS 5.0 row format metadata.
    pub const TDS5_ROWFMT: u8 = 0xEE;
    /// Done token.
    pub const DONE: u8 = 0xFD;
    /// Done-proc token.
    pub const DONEPROC: u8 = 0xFE;
    /// Done-in-proc token.
    pub const DONEINPROC: u8 = 0xFF;
}

/// TDS column data type identifiers.
pub mod col_type {
    /// Nullable integer (`INTN`, 1/2/4/8 bytes).
    pub const INTN: u8 = 0x26;
    /// Fixed 4-byte signed integer (`INT4`).
    pub const INT4: u8 = 0x38;
    /// Fixed 8-byte signed integer (`INT8`).
    pub const INT8: u8 = 0x7F;
    /// Fixed 1-byte bit (`BIT`).
    pub const BIT: u8 = 0x32;
    /// Nullable bit (`BITN`).
    pub const BITN: u8 = 0x68;
    /// Fixed 8-byte float (`FLT8`).
    pub const FLT8: u8 = 0x3E;
    /// Nullable float (`FLTN`, 4/8 bytes).
    pub const FLTN: u8 = 0x6D;
    /// Nullable datetime (`DATETIMEN`, 4/8 bytes).
    pub const DATETIMEN: u8 = 0x6F;
    /// TDS 5.0 varchar (`VARCHAR`, 1-byte len).
    pub const SYBASE_VARCHAR: u8 = 0x27;
    /// TDS 5.0 varbinary (`VARBINARY`, 1-byte len).
    pub const SYBASE_VARBINARY: u8 = 0x25;
    /// TDS 7.4 `VARBINARY` (2-byte LE len, `0xFFFF` = NULL).
    pub const BIGVARBINARY: u8 = 0xA5;
    /// TDS 7.4 `VARCHAR` (2-byte LE len, `0xFFFF` = NULL).
    pub const BIGVARCHAR: u8 = 0xA7;
    /// TDS 7.4 `NVARCHAR` (2-byte LE len, `0xFFFF` = NULL).
    pub const NVARCHAR: u8 = 0xE7;
}

/// Parsed Microsoft SQL Server JDBC endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlServerEndpoint {
    /// Server hostname or IP.
    pub host: String,
    /// TCP port (default `1433`).
    pub port: u16,
    /// Optional database name.
    pub database: Option<String>,
    /// Additional semicolon-delimited JDBC properties.
    pub properties: BTreeMap<String, String>,
}

/// Parsed Sybase ASE JDBC endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SybaseEndpoint {
    /// Server hostname or IP.
    pub host: String,
    /// TCP port (default `5000`).
    pub port: u16,
    /// Optional database name.
    pub database: Option<String>,
    /// Additional query parameters.
    pub properties: BTreeMap<String, String>,
}

/// Parses `jdbc:sqlserver://host[:port][;databaseName=db;key=val...]`.
pub fn parse_sqlserver_jdbc_url(url: &str) -> Result<SqlServerEndpoint, AddaxException> {
    let trimmed = url.trim();
    let prefix = "jdbc:sqlserver://";
    if trimmed.len() < prefix.len() || !trimmed[..prefix.len()].eq_ignore_ascii_case(prefix) {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }
    let rest = &trimmed[prefix.len()..];
    let mut parts = rest.split(';');
    let authority = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AddaxException::illegal_config_value("jdbcUrl", url))?;

    let (host, port) = split_host_port(authority, 1433, url)?;
    let mut properties = BTreeMap::new();
    let mut database = None;
    for prop in parts {
        let p = prop.trim();
        if p.is_empty() {
            continue;
        }
        if let Some((k, v)) = p.split_once('=') {
            let key = k.trim().to_owned();
            let val = v.trim().to_owned();
            if key.eq_ignore_ascii_case("databaseName") || key.eq_ignore_ascii_case("database") {
                database = Some(val.clone());
            }
            properties.insert(key, val);
        }
    }

    Ok(SqlServerEndpoint {
        host,
        port,
        database,
        properties,
    })
}

/// Parses `jdbc:sybase:Tds:host[:port][/db][?key=val...]`.
pub fn parse_sybase_jdbc_url(url: &str) -> Result<SybaseEndpoint, AddaxException> {
    let trimmed = url.trim();
    let prefix = "jdbc:sybase:tds:";
    if trimmed.len() < prefix.len() || !trimmed[..prefix.len()].eq_ignore_ascii_case(prefix) {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }
    let rest = &trimmed[prefix.len()..];
    let (main_part, query_part) = match rest.split_once('?') {
        Some((m, q)) => (m, Some(q)),
        None => (rest, None),
    };
    let (authority, database) = match main_part.split_once('/') {
        Some((a, db)) => {
            let d = db.trim();
            (a.trim(), (!d.is_empty()).then(|| d.to_owned()))
        }
        None => (main_part.trim(), None),
    };
    if authority.is_empty() {
        return Err(AddaxException::illegal_config_value("jdbcUrl", url));
    }
    let (host, port) = split_host_port(authority, 5000, url)?;

    let mut properties = BTreeMap::new();
    if let Some(q) = query_part {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                properties.insert(k.trim().to_owned(), v.trim().to_owned());
            }
        }
    }

    Ok(SybaseEndpoint {
        host,
        port,
        database,
        properties,
    })
}

/// Quotes a SQL Server identifier using `[ident]`.
#[must_use]
pub fn sqlserver_quote_ident(ident: &str) -> String {
    SqlDialect::SqlServer.quote_ident(ident)
}

/// Builds a SQL Server `SELECT TOP (n)` query.
#[must_use]
pub fn sqlserver_top_select(
    table: &str,
    columns: &[String],
    limit: usize,
    where_clause: Option<&str>,
) -> String {
    let base = build_select_sql(SqlDialect::SqlServer, table, columns, where_clause);
    if let Some(rest) = base.strip_prefix("SELECT ") {
        format!("SELECT TOP ({limit}) {rest}")
    } else {
        base
    }
}

/// Quotes a Sybase ASE identifier using `"ident"`.
#[must_use]
pub fn sybase_quote_ident(ident: &str) -> String {
    SqlDialect::Sybase.quote_ident(ident)
}

/// Writes a TDS message (automatically chunked into packets with `EOM = 0x01` on the final packet).
pub fn write_tds_packet(
    stream: &mut impl Write,
    pkt_type: u8,
    payload: &[u8],
) -> Result<(), AddaxException> {
    let mut packet_id: u8 = 1;
    if payload.is_empty() {
        let header = [
            pkt_type,
            0x01,
            0x00,
            TDS_HEADER_LEN as u8,
            0x00,
            0x00,
            packet_id,
            0x00,
        ];
        stream.write_all(&header).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to write empty TDS packet: {err}"),
                err,
            )
        })?;
        return stream.flush().map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to flush TDS stream: {err}"),
                err,
            )
        });
    }

    let chunks: Vec<&[u8]> = payload.chunks(TDS_MAX_PAYLOAD).collect();
    let total_chunks = chunks.len();
    for (idx, chunk) in chunks.into_iter().enumerate() {
        let is_last = idx + 1 == total_chunks;
        let status: u8 = if is_last { 0x01 } else { 0x00 };
        let total_len = u16::try_from(TDS_HEADER_LEN + chunk.len()).map_err(|_| {
            AddaxException::new(ErrorCode::RuntimeError, "TDS packet length overflow")
        })?;
        let len_bytes = total_len.to_be_bytes();
        let header = [
            pkt_type,
            status,
            len_bytes[0],
            len_bytes[1],
            0x00,
            0x00,
            packet_id,
            0x00,
        ];
        stream.write_all(&header).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to write TDS header: {err}"),
                err,
            )
        })?;
        stream.write_all(chunk).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to write TDS payload: {err}"),
                err,
            )
        })?;
        packet_id = packet_id.wrapping_add(1);
    }

    stream.flush().map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::IoError,
            format!("Failed to flush TDS stream: {err}"),
            err,
        )
    })
}

/// Reads a complete TDS message (one or more packets until `status & 0x01 != 0`).
pub fn read_tds_message(stream: &mut impl Read) -> Result<(u8, Vec<u8>), AddaxException> {
    let mut out = Vec::new();
    loop {
        let mut header = [0u8; TDS_HEADER_LEN];
        stream.read_exact(&mut header).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to read TDS packet header: {err}"),
                err,
            )
        })?;
        let pkt_type = header[0];
        let status = header[1];
        let total_len = usize::from(u16::from_be_bytes([header[2], header[3]]));
        if total_len < TDS_HEADER_LEN {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!("Invalid TDS packet length {total_len} (< {TDS_HEADER_LEN})"),
            ));
        }
        let body_len = total_len - TDS_HEADER_LEN;
        if body_len > 0 {
            let start = out.len();
            out.resize(start + body_len, 0);
            stream.read_exact(&mut out[start..]).map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::IoError,
                    format!("Failed to read TDS packet body: {err}"),
                    err,
                )
            })?;
        }
        if (status & 0x01) != 0 {
            return Ok((pkt_type, out));
        }
    }
}

/// Blocking TDS 7.4 client for Microsoft SQL Server.
#[derive(Debug)]
pub struct Tds74Client {
    stream: TcpStream,
}

impl Tds74Client {
    /// Connects to a SQL Server endpoint and performs the TDS 7.4 `PRELOGIN` + `LOGIN7` handshake.
    pub fn connect(
        endpoint: &SqlServerEndpoint,
        username: &str,
        password: &str,
        timeout_ms: u64,
    ) -> Result<Self, AddaxException> {
        let mut stream = connect_tcp(&endpoint.host, endpoint.port, timeout_ms)?;

        // 1. PRELOGIN (0x12)
        let prelogin = build_prelogin_payload();
        write_tds_packet(&mut stream, packet_type::PRELOGIN, &prelogin)?;
        let (resp_type, _resp_body) = read_tds_message(&mut stream)?;
        if resp_type != packet_type::TABULAR_RESULT {
            return Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("Unexpected TDS PRELOGIN response packet type 0x{resp_type:02X}"),
            ));
        }

        // 2. LOGIN7 (0x10)
        let login7 = build_login7_payload(
            username,
            password,
            &endpoint.host,
            endpoint.database.as_deref().unwrap_or(""),
        );
        write_tds_packet(&mut stream, packet_type::LOGIN7, &login7)?;
        let (login_resp_type, login_resp_body) = read_tds_message(&mut stream)?;
        if login_resp_type != packet_type::TABULAR_RESULT {
            return Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("Unexpected TDS LOGIN7 response packet type 0x{login_resp_type:02X}"),
            ));
        }
        parse_tds74_tokens(&login_resp_body, ErrorCode::LoginError)?;

        Ok(Self { stream })
    }

    /// Sends a `SQL_BATCH` (`0x01`) packet and decodes returned rows from `TABULAR_RESULT`.
    pub fn execute_batch(&mut self, sql: &str) -> Result<Vec<DefaultRecord>, AddaxException> {
        let payload = encode_utf16le(sql);
        write_tds_packet(&mut self.stream, packet_type::SQL_BATCH, &payload)?;
        let (resp_type, resp_body) = read_tds_message(&mut self.stream)?;
        if resp_type != packet_type::TABULAR_RESULT {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Unexpected TDS SQL_BATCH response packet type 0x{resp_type:02X}"),
            ));
        }
        parse_tds74_tokens(&resp_body, ErrorCode::ExecuteFail)
    }
}

/// Blocking TDS 5.0 client for Sybase ASE.
#[derive(Debug)]
pub struct Tds50Client {
    stream: TcpStream,
}

impl Tds50Client {
    /// Connects to a Sybase ASE endpoint and performs the TDS 5.0 `LOGIN` handshake.
    pub fn connect(
        endpoint: &SybaseEndpoint,
        username: &str,
        password: &str,
        timeout_ms: u64,
    ) -> Result<Self, AddaxException> {
        let mut stream = connect_tcp(&endpoint.host, endpoint.port, timeout_ms)?;
        let login = build_tds50_login_payload(
            username,
            password,
            &endpoint.host,
            endpoint.database.as_deref().unwrap_or(""),
        );
        write_tds_packet(&mut stream, packet_type::TDS5_LOGIN, &login)?;
        let (resp_type, resp_body) = read_tds_message(&mut stream)?;
        if resp_type != packet_type::TABULAR_RESULT {
            return Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("Unexpected TDS 5.0 LOGIN response packet type 0x{resp_type:02X}"),
            ));
        }
        parse_tds50_tokens(&resp_body, ErrorCode::LoginError)?;
        Ok(Self { stream })
    }

    /// Sends a TDS 5.0 `LANGUAGE` (`0x0F`) packet and decodes returned rows.
    pub fn execute_language(&mut self, sql: &str) -> Result<Vec<DefaultRecord>, AddaxException> {
        let mut payload = Vec::with_capacity(1 + sql.len());
        payload.push(0x00); // status byte
        payload.extend_from_slice(sql.as_bytes());
        write_tds_packet(&mut self.stream, packet_type::TDS5_LANGUAGE, &payload)?;
        let (resp_type, resp_body) = read_tds_message(&mut self.stream)?;
        if resp_type != packet_type::TABULAR_RESULT {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Unexpected TDS 5.0 LANGUAGE response packet type 0x{resp_type:02X}"),
            ));
        }
        parse_tds50_tokens(&resp_body, ErrorCode::ExecuteFail)
    }
}

#[derive(Debug, Clone)]
struct TdsColumnMeta {
    type_id: u8,
}

fn build_prelogin_payload() -> Vec<u8> {
    // Two option headers (5 bytes each) + 1 terminator (0xFF) = 11 bytes before data.
    // Option 0: VERSION (offset 11, len 6)
    // Option 1: ENCRYPTION (offset 17, len 1) = 0x02 (ENCRYPT_NOT_SUP)
    vec![
        0x00, 0x00, 0x0B, 0x00, 0x06, // VERSION
        0x01, 0x00, 0x11, 0x00, 0x01, // ENCRYPTION
        0xFF, // TERMINATOR
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // version bytes
        0x02, // ENCRYPT_NOT_SUP
    ]
}

fn build_login7_payload(username: &str, password: &str, server: &str, database: &str) -> Vec<u8> {
    let host_u16 = encode_utf16le("rdx-client");
    let user_u16 = encode_utf16le(username);
    let pass_u16 = obfuscate_tds_password(password);
    let app_u16 = encode_utf16le("rdx");
    let srv_u16 = encode_utf16le(server);
    let lib_u16 = encode_utf16le("rdx-tds");
    let db_u16 = encode_utf16le(database);

    let fixed_len: usize = 94;
    let total_len = fixed_len
        + host_u16.len()
        + user_u16.len()
        + pass_u16.len()
        + app_u16.len()
        + srv_u16.len()
        + lib_u16.len()
        + db_u16.len();

    let mut buf = vec![0u8; fixed_len];
    buf[0..4].copy_from_slice(&(total_len as u32).to_le_bytes());
    buf[4..8].copy_from_slice(&0x7400_0004_u32.to_le_bytes()); // TDS 7.4
    buf[8..12].copy_from_slice(&4096_u32.to_le_bytes()); // packet size

    let mut offset = fixed_len;
    write_offset_len(&mut buf, 36, offset, host_u16.len() / 2);
    offset += host_u16.len();
    write_offset_len(&mut buf, 40, offset, user_u16.len() / 2);
    offset += user_u16.len();
    write_offset_len(&mut buf, 44, offset, pass_u16.len() / 2);
    offset += pass_u16.len();
    write_offset_len(&mut buf, 48, offset, app_u16.len() / 2);
    offset += app_u16.len();
    write_offset_len(&mut buf, 52, offset, srv_u16.len() / 2);
    offset += srv_u16.len();
    write_offset_len(&mut buf, 60, offset, lib_u16.len() / 2);
    offset += lib_u16.len();
    write_offset_len(&mut buf, 68, offset, db_u16.len() / 2);

    buf.extend_from_slice(&host_u16);
    buf.extend_from_slice(&user_u16);
    buf.extend_from_slice(&pass_u16);
    buf.extend_from_slice(&app_u16);
    buf.extend_from_slice(&srv_u16);
    buf.extend_from_slice(&lib_u16);
    buf.extend_from_slice(&db_u16);
    buf
}

fn write_offset_len(buf: &mut [u8], pos: usize, offset: usize, char_len: usize) {
    let off_bytes = (offset as u16).to_le_bytes();
    let len_bytes = (char_len as u16).to_le_bytes();
    buf[pos..pos + 2].copy_from_slice(&off_bytes);
    buf[pos + 2..pos + 4].copy_from_slice(&len_bytes);
}

fn obfuscate_tds_password(password: &str) -> Vec<u8> {
    encode_utf16le(password)
        .into_iter()
        .map(|b| b.rotate_left(4) ^ 0xA5)
        .collect()
}

fn build_tds50_login_payload(
    username: &str,
    password: &str,
    server: &str,
    database: &str,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(160);
    write_tds5_fixed_field(&mut buf, "rdx-client", 30);
    write_tds5_fixed_field(&mut buf, username, 30);
    write_tds5_fixed_field(&mut buf, password, 30);
    write_tds5_fixed_field(&mut buf, server, 30);
    write_tds5_fixed_field(&mut buf, database, 30);
    buf.extend_from_slice(&[5, 0, 0, 0]); // TDS 5.0 version marker
    buf
}

fn write_tds5_fixed_field(buf: &mut Vec<u8>, value: &str, width: usize) {
    let raw = value.as_bytes();
    let copy_len = raw.len().min(width);
    buf.extend_from_slice(&raw[..copy_len]);
    buf.resize(buf.len() + (width - copy_len), 0);
    buf.push(copy_len as u8);
}

fn parse_tds74_tokens(
    data: &[u8],
    error_code: ErrorCode,
) -> Result<Vec<DefaultRecord>, AddaxException> {
    let mut cur = ByteCursor::new(data);
    let mut cols: Vec<TdsColumnMeta> = Vec::new();
    let mut records: Vec<DefaultRecord> = Vec::new();

    while cur.remaining() > 0 {
        let tok = cur.read_u8()?;
        match tok {
            token::COLMETADATA => {
                let count = cur.read_u16_le()?;
                cols.clear();
                if count != 0xFFFF {
                    for _ in 0..count {
                        let _user_type = cur.read_u32_le()?;
                        let _flags = cur.read_u16_le()?;
                        let type_id = cur.read_u8()?;
                        skip_tds74_type_meta(&mut cur, type_id)?;
                        let name_chars = usize::from(cur.read_u8()?);
                        let _ = cur.read_bytes(name_chars * 2)?;
                        cols.push(TdsColumnMeta { type_id });
                    }
                }
            }
            token::ROW => {
                let mut record = DefaultRecord::new();
                for col in &cols {
                    let c = read_tds74_column(&mut cur, col.type_id)?;
                    record.add_column(c);
                }
                records.push(record);
            }
            token::ERROR => {
                let tok_len = usize::from(cur.read_u16_le()?);
                let tok_bytes = cur.read_bytes(tok_len)?;
                let msg = parse_tds74_error_message(tok_bytes);
                return Err(AddaxException::new(error_code, msg));
            }
            token::INFO | token::ENVCHANGE | token::LOGINACK => {
                let tok_len = usize::from(cur.read_u16_le()?);
                let _ = cur.read_bytes(tok_len)?;
            }
            token::DONE | token::DONEPROC | token::DONEINPROC => {
                let _status = cur.read_u16_le()?;
                let _cur_cmd = cur.read_u16_le()?;
                let _row_count = cur.read_u64_le()?;
            }
            other => {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Unsupported TDS 7.4 token 0x{other:02X}"),
                ));
            }
        }
    }

    Ok(records)
}

fn skip_tds74_type_meta(cur: &mut ByteCursor<'_>, type_id: u8) -> Result<(), AddaxException> {
    match type_id {
        col_type::INTN | col_type::FLTN | col_type::BITN | col_type::DATETIMEN => {
            let _max_len = cur.read_u8()?;
            Ok(())
        }
        col_type::NVARCHAR | col_type::BIGVARCHAR => {
            let _max_len = cur.read_u16_le()?;
            let _collation = cur.read_bytes(5)?;
            Ok(())
        }
        col_type::BIGVARBINARY => {
            let _max_len = cur.read_u16_le()?;
            Ok(())
        }
        col_type::INT4 | col_type::INT8 | col_type::FLT8 | col_type::BIT => Ok(()),
        other => Err(AddaxException::new(
            ErrorCode::NotSupportType,
            format!("Unsupported TDS 7.4 column type 0x{other:02X}"),
        )),
    }
}

fn read_tds74_column(cur: &mut ByteCursor<'_>, type_id: u8) -> Result<Column, AddaxException> {
    match type_id {
        col_type::INTN => {
            let len = cur.read_u8()?;
            match len {
                0 => Ok(Column::null_long()),
                1 => Ok(Column::from_i64(Some(i64::from(cur.read_u8()?)))),
                2 => Ok(Column::from_i64(Some(i64::from(cur.read_i16_le()?)))),
                4 => Ok(Column::from_i64(Some(i64::from(cur.read_i32_le()?)))),
                8 => Ok(Column::from_i64(Some(cur.read_i64_le()?))),
                _ => Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!("Invalid INTN byte length {len}"),
                )),
            }
        }
        col_type::INT4 => Ok(Column::from_i64(Some(i64::from(cur.read_i32_le()?)))),
        col_type::INT8 => Ok(Column::from_i64(Some(cur.read_i64_le()?))),
        col_type::FLTN => {
            let len = cur.read_u8()?;
            match len {
                0 => Ok(Column::null_double()),
                4 => {
                    let v = f64::from(cur.read_f32_le()?);
                    Column::from_f64(Some(v)).map_err(map_element_err)
                }
                8 => {
                    let v = cur.read_f64_le()?;
                    Column::from_f64(Some(v)).map_err(map_element_err)
                }
                _ => Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!("Invalid FLTN byte length {len}"),
                )),
            }
        }
        col_type::FLT8 => Column::from_f64(Some(cur.read_f64_le()?)).map_err(map_element_err),
        col_type::BITN => {
            let len = cur.read_u8()?;
            match len {
                0 => Ok(Column::null_bool()),
                1 => Ok(Column::from_bool(Some(cur.read_u8()? != 0))),
                _ => Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!("Invalid BITN byte length {len}"),
                )),
            }
        }
        col_type::BIT => Ok(Column::from_bool(Some(cur.read_u8()? != 0))),
        col_type::NVARCHAR => {
            let len = cur.read_u16_le()?;
            if len == 0xFFFF {
                Ok(Column::null_string())
            } else {
                let raw = cur.read_bytes(usize::from(len))?;
                Ok(Column::from_string(Some(decode_utf16le(raw))))
            }
        }
        col_type::BIGVARCHAR => {
            let len = cur.read_u16_le()?;
            if len == 0xFFFF {
                Ok(Column::null_string())
            } else {
                let raw = cur.read_bytes(usize::from(len))?;
                Ok(Column::from_string(Some(
                    String::from_utf8_lossy(raw).into_owned(),
                )))
            }
        }
        col_type::BIGVARBINARY => {
            let len = cur.read_u16_le()?;
            if len == 0xFFFF {
                Ok(Column::null_bytes())
            } else {
                let raw = cur.read_bytes(usize::from(len))?;
                Ok(Column::from_bytes(Some(raw.to_vec())))
            }
        }
        col_type::DATETIMEN => {
            let len = cur.read_u8()?;
            match len {
                0 => Ok(Column::null_timestamp()),
                8 => {
                    let days = cur.read_i32_le()?;
                    let ticks = cur.read_u32_le()?;
                    Ok(tds_datetime_to_column(days, ticks))
                }
                4 => {
                    let days = i32::from(cur.read_u16_le()?);
                    let mins = i64::from(cur.read_u16_le()?);
                    Ok(tds_smalldatetime_to_column(days, mins))
                }
                _ => Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!("Invalid DATETIMEN byte length {len}"),
                )),
            }
        }
        other => Err(AddaxException::new(
            ErrorCode::NotSupportType,
            format!("Unsupported TDS 7.4 column type 0x{other:02X}"),
        )),
    }
}

fn parse_tds74_error_message(tok_bytes: &[u8]) -> String {
    let mut cur = ByteCursor::new(tok_bytes);
    let err_num = cur.read_i32_le().unwrap_or(0);
    let _state = cur.read_u8().unwrap_or(0);
    let _class = cur.read_u8().unwrap_or(0);
    let msg_chars = usize::from(cur.read_u16_le().unwrap_or(0));
    let msg = cur
        .read_bytes(msg_chars * 2)
        .map(decode_utf16le)
        .unwrap_or_else(|_| "TDS error".to_owned());
    format!("SQL Server error {err_num}: {msg}")
}

fn parse_tds50_tokens(
    data: &[u8],
    error_code: ErrorCode,
) -> Result<Vec<DefaultRecord>, AddaxException> {
    let mut cur = ByteCursor::new(data);
    let mut cols: Vec<TdsColumnMeta> = Vec::new();
    let mut records: Vec<DefaultRecord> = Vec::new();

    while cur.remaining() > 0 {
        let tok = cur.read_u8()?;
        match tok {
            token::TDS5_ROWFMT => {
                let total_len = usize::from(cur.read_u16_le()?);
                let fmt_bytes = cur.read_bytes(total_len)?;
                cols = parse_tds50_rowfmt(fmt_bytes)?;
            }
            token::ROW => {
                let mut record = DefaultRecord::new();
                for col in &cols {
                    let c = read_tds50_column(&mut cur, col.type_id)?;
                    record.add_column(c);
                }
                records.push(record);
            }
            token::TDS5_EED => {
                let tok_len = usize::from(cur.read_u16_le()?);
                let eed_bytes = cur.read_bytes(tok_len)?;
                if let Some(msg) = parse_tds50_eed_error(eed_bytes) {
                    return Err(AddaxException::new(error_code, msg));
                }
            }
            token::ENVCHANGE | token::LOGINACK => {
                let tok_len = usize::from(cur.read_u16_le()?);
                let _ = cur.read_bytes(tok_len)?;
            }
            token::DONE | token::DONEPROC | token::DONEINPROC => {
                let _status = cur.read_u16_le()?;
                let _tran_state = cur.read_u16_le()?;
                let _row_count = cur.read_u32_le()?;
            }
            other => {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Unsupported TDS 5.0 token 0x{other:02X}"),
                ));
            }
        }
    }

    Ok(records)
}

fn parse_tds50_rowfmt(fmt_bytes: &[u8]) -> Result<Vec<TdsColumnMeta>, AddaxException> {
    let mut cur = ByteCursor::new(fmt_bytes);
    let count = cur.read_u16_le()?;
    let mut cols = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let name_len = usize::from(cur.read_u8()?);
        let _name = cur.read_bytes(name_len)?;
        let _status = cur.read_u8()?;
        let _user_type = cur.read_u32_le()?;
        let type_id = cur.read_u8()?;
        match type_id {
            col_type::INTN
            | col_type::FLTN
            | col_type::BITN
            | col_type::DATETIMEN
            | col_type::SYBASE_VARCHAR
            | col_type::SYBASE_VARBINARY => {
                let _max_len = cur.read_u8()?;
            }
            col_type::INT4 | col_type::INT8 | col_type::FLT8 | col_type::BIT => {}
            other => {
                return Err(AddaxException::new(
                    ErrorCode::NotSupportType,
                    format!("Unsupported TDS 5.0 column type 0x{other:02X}"),
                ));
            }
        }
        let locale_len = usize::from(cur.read_u8()?);
        let _locale = cur.read_bytes(locale_len)?;
        cols.push(TdsColumnMeta { type_id });
    }
    Ok(cols)
}

fn read_tds50_column(cur: &mut ByteCursor<'_>, type_id: u8) -> Result<Column, AddaxException> {
    match type_id {
        col_type::SYBASE_VARCHAR => {
            let len = cur.read_u8()?;
            if len == 0 {
                Ok(Column::null_string())
            } else {
                let raw = cur.read_bytes(usize::from(len))?;
                Ok(Column::from_string(Some(
                    String::from_utf8_lossy(raw).into_owned(),
                )))
            }
        }
        col_type::SYBASE_VARBINARY => {
            let len = cur.read_u8()?;
            if len == 0 {
                Ok(Column::null_bytes())
            } else {
                let raw = cur.read_bytes(usize::from(len))?;
                Ok(Column::from_bytes(Some(raw.to_vec())))
            }
        }
        other => read_tds74_column(cur, other),
    }
}

fn parse_tds50_eed_error(eed_bytes: &[u8]) -> Option<String> {
    let mut cur = ByteCursor::new(eed_bytes);
    let msg_num = cur.read_i32_le().ok()?;
    let _state = cur.read_u8().ok()?;
    let severity = cur.read_u8().ok()?;
    let sqlstate_len = usize::from(cur.read_u8().ok()?);
    let _sqlstate = cur.read_bytes(sqlstate_len).ok()?;
    let _status = cur.read_u8().ok()?;
    let _tran_state = cur.read_u16_le().ok()?;
    let msg_len = usize::from(cur.read_u16_le().ok()?);
    let msg = cur
        .read_bytes(msg_len)
        .ok()
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .unwrap_or_else(|| "Sybase EED error".to_owned());
    if severity > 10 {
        Some(format!("Sybase error {msg_num} (class {severity}): {msg}"))
    } else {
        None
    }
}

fn tds_datetime_to_column(days_since_1900: i32, ticks_300: u32) -> Column {
    let Some(base) = NaiveDate::from_ymd_opt(1900, 1, 1) else {
        return Column::null_timestamp();
    };
    let Some(date) = base.checked_add_signed(ChronoDuration::days(i64::from(days_since_1900)))
    else {
        return Column::null_timestamp();
    };
    let millis = (i64::from(ticks_300) * 10) / 3;
    let Some(dt) = date
        .and_hms_opt(0, 0, 0)
        .and_then(|d| d.checked_add_signed(ChronoDuration::milliseconds(millis)))
    else {
        return Column::null_timestamp();
    };
    let epoch_ms = dt.and_utc().timestamp_millis();
    Column::from_timestamp(Some(TimestampValue::from_epoch_millis(epoch_ms)))
}

fn tds_smalldatetime_to_column(days_since_1900: i32, minutes: i64) -> Column {
    let Some(base) = NaiveDate::from_ymd_opt(1900, 1, 1) else {
        return Column::null_timestamp();
    };
    let Some(dt) = base
        .checked_add_signed(ChronoDuration::days(i64::from(days_since_1900)))
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .and_then(|d| d.checked_add_signed(ChronoDuration::minutes(minutes)))
    else {
        return Column::null_timestamp();
    };
    Column::from_timestamp(Some(TimestampValue::from_epoch_millis(
        dt.and_utc().timestamp_millis(),
    )))
}

/// Encodes a UTF-8 string into UTF-16LE bytes.
#[must_use]
pub fn encode_utf16le(s: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(s.len() * 2);
    for unit in s.encode_utf16() {
        out.extend_from_slice(&unit.to_le_bytes());
    }
    out
}

/// Decodes UTF-16LE bytes into a UTF-8 `String`.
#[must_use]
pub fn decode_utf16le(bytes: &[u8]) -> String {
    let units: Vec<u16> = bytes
        .chunks_exact(2)
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect();
    String::from_utf16_lossy(&units)
}

fn split_host_port(
    authority: &str,
    default_port: u16,
    full_url: &str,
) -> Result<(String, u16), AddaxException> {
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

struct ByteCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    const fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    const fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_bytes(&mut self, n: usize) -> Result<&'a [u8], AddaxException> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| AddaxException::new(ErrorCode::IoError, "TDS buffer index overflow"))?;
        if end > self.buf.len() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "Unexpected EOF reading {n} bytes from TDS stream (remaining {})",
                    self.remaining()
                ),
            ));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8, AddaxException> {
        Ok(self.read_bytes(1)?[0])
    }

    fn read_u16_le(&mut self) -> Result<u16, AddaxException> {
        let b = self.read_bytes(2)?;
        Ok(u16::from_le_bytes([b[0], b[1]]))
    }

    fn read_i16_le(&mut self) -> Result<i16, AddaxException> {
        let b = self.read_bytes(2)?;
        Ok(i16::from_le_bytes([b[0], b[1]]))
    }

    fn read_u32_le(&mut self) -> Result<u32, AddaxException> {
        let b = self.read_bytes(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_i32_le(&mut self) -> Result<i32, AddaxException> {
        let b = self.read_bytes(4)?;
        Ok(i32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64_le(&mut self) -> Result<u64, AddaxException> {
        let b = self.read_bytes(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_i64_le(&mut self) -> Result<i64, AddaxException> {
        let b = self.read_bytes(8)?;
        Ok(i64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_f32_le(&mut self) -> Result<f32, AddaxException> {
        let b = self.read_bytes(4)?;
        Ok(f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_f64_le(&mut self) -> Result<f64, AddaxException> {
        let b = self.read_bytes(8)?;
        Ok(f64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
}

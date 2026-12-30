//! Pure-Rust MongoDB wire protocol `OP_MSG` (opcode `2013`) framing and blocking [`MongoClient`].

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use rdx_config::{ConfigError, Configuration, ErrorCode as ConfigErrorCode};
use rdx_core_types::{AddaxException, ErrorCode};
use serde_json::Value;

use crate::bson::{BsonDocument, BsonValue, decode_document_prefix, doc_get, encode_document};

/// MongoDB `OP_MSG` wire protocol opcode (`2013`).
pub const OP_MSG_OPCODE: i32 = 2013;

/// Default MongoDB TCP port (`27017`).
pub const DEFAULT_MONGO_PORT: u16 = 27017;

/// Default TCP connect timeout.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Default socket read/write timeout.
pub const DEFAULT_SOCKET_TIMEOUT: Duration = Duration::from_secs(30);

const MAX_MESSAGE_BYTES: usize = 48 * 1024 * 1024;
const FLAG_CHECKSUM_PRESENT: u32 = 1 << 0;

/// Decoded MongoDB `OP_MSG` wire frame.
#[derive(Debug, Clone, PartialEq)]
pub struct OpMsgFrame {
    /// Request identifier from the 16-byte wire header.
    pub request_id: i32,
    /// Request identifier this message responds to (`0` for client requests).
    pub response_to: i32,
    /// `OP_MSG` flag bits.
    pub flag_bits: u32,
    /// Section kind `0` command/reply body document.
    pub body: BsonDocument,
}

/// Resolved MongoDB host/port endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MongoEndpoint {
    /// Hostname or IP address.
    pub host: String,
    /// TCP port.
    pub port: u16,
}

/// Batch of documents returned by `find` or `getMore`.
#[derive(Debug, Clone, PartialEq)]
pub struct CursorBatch {
    /// Server cursor ID (`0` when the cursor is exhausted).
    pub cursor_id: i64,
    /// Documents returned in this batch.
    pub documents: Vec<BsonDocument>,
}

/// Single update/replace specification for MongoDB `update` command.
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateSpec {
    /// Query filter document (`q`).
    pub filter: BsonDocument,
    /// Update or replacement document (`u`).
    pub update: BsonDocument,
    /// Whether to insert when no document matches (`upsert`).
    pub upsert: bool,
    /// Whether to update multiple matching documents (`multi`).
    pub multi: bool,
}

/// Summary counters returned by [`MongoClient::update_many`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpdateResult {
    /// Matched document count (`n`).
    pub matched: i64,
    /// Modified document count (`nModified`).
    pub modified: i64,
    /// Upserted document count (`upserted.len()`).
    pub upserted: i64,
}

/// Encodes a BSON body document into a MongoDB `OP_MSG` (opcode `2013`, section kind `0`) frame.
pub fn encode_op_msg(
    request_id: i32,
    response_to: i32,
    body: &[(String, BsonValue)],
) -> Result<Vec<u8>, AddaxException> {
    let body_bytes = encode_document(body)?;
    let total_len = 16usize
        .checked_add(4)
        .and_then(|v| v.checked_add(1))
        .and_then(|v| v.checked_add(body_bytes.len()))
        .ok_or_else(|| {
            AddaxException::new(ErrorCode::EncodingError, "OP_MSG frame size overflow")
        })?;
    if total_len > MAX_MESSAGE_BYTES {
        return Err(AddaxException::new(
            ErrorCode::EncodingError,
            format!("OP_MSG frame size {total_len} exceeds maximum {MAX_MESSAGE_BYTES}"),
        ));
    }
    let msg_len_i32 = i32::try_from(total_len).map_err(|_| {
        AddaxException::new(
            ErrorCode::EncodingError,
            format!("OP_MSG frame size {total_len} exceeds i32::MAX"),
        )
    })?;

    let mut frame = Vec::with_capacity(total_len);
    frame.extend_from_slice(&msg_len_i32.to_le_bytes());
    frame.extend_from_slice(&request_id.to_le_bytes());
    frame.extend_from_slice(&response_to.to_le_bytes());
    frame.extend_from_slice(&OP_MSG_OPCODE.to_le_bytes());
    frame.extend_from_slice(&0u32.to_le_bytes());
    frame.push(0u8);
    frame.extend_from_slice(&body_bytes);
    Ok(frame)
}

/// Reads and decodes a single MongoDB `OP_MSG` (opcode `2013`) frame from `reader`.
pub fn read_op_msg<R: Read>(reader: &mut R) -> Result<OpMsgFrame, AddaxException> {
    let mut header = [0u8; 16];
    reader.read_exact(&mut header).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("failed to read OP_MSG header: {e}"),
        )
    })?;

    let msg_len_i32 = i32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let request_id = i32::from_le_bytes([header[4], header[5], header[6], header[7]]);
    let response_to = i32::from_le_bytes([header[8], header[9], header[10], header[11]]);
    let op_code = i32::from_le_bytes([header[12], header[13], header[14], header[15]]);

    if op_code != OP_MSG_OPCODE {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("unexpected MongoDB wire opcode {op_code}, expected {OP_MSG_OPCODE} (OP_MSG)"),
        ));
    }

    let msg_len = usize::try_from(msg_len_i32).map_err(|_| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("invalid negative OP_MSG length: {msg_len_i32}"),
        )
    })?;
    if !(21..=MAX_MESSAGE_BYTES).contains(&msg_len) {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("invalid OP_MSG length {msg_len} (must be in 21..={MAX_MESSAGE_BYTES})"),
        ));
    }

    let payload_len = msg_len - 16;
    let mut payload = vec![0u8; payload_len];
    reader.read_exact(&mut payload).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("failed to read OP_MSG payload ({payload_len} bytes): {e}"),
        )
    })?;

    let flag_bits = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let checksum_len = if (flag_bits & FLAG_CHECKSUM_PRESENT) != 0 {
        4usize
    } else {
        0usize
    };
    if payload_len < 4 + checksum_len + 1 {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "OP_MSG payload truncated before section header",
        ));
    }

    let sections_end = payload_len - checksum_len;
    let mut pos = 4usize;
    let mut body: Option<BsonDocument> = None;

    while pos < sections_end {
        let kind = payload[pos];
        pos += 1;
        match kind {
            0 => {
                let (doc, consumed) = decode_document_prefix(&payload[pos..sections_end])?;
                pos += consumed;
                body = Some(doc);
            }
            1 => {
                if pos + 4 > sections_end {
                    return Err(AddaxException::new(
                        ErrorCode::EncodingError,
                        "truncated OP_MSG section kind 1 size",
                    ));
                }
                let seq_size_i32 = i32::from_le_bytes([
                    payload[pos],
                    payload[pos + 1],
                    payload[pos + 2],
                    payload[pos + 3],
                ]);
                let seq_size = usize::try_from(seq_size_i32).map_err(|_| {
                    AddaxException::new(
                        ErrorCode::EncodingError,
                        format!("negative OP_MSG section kind 1 size: {seq_size_i32}"),
                    )
                })?;
                if seq_size < 5 || pos + seq_size > sections_end {
                    return Err(AddaxException::new(
                        ErrorCode::EncodingError,
                        format!("invalid OP_MSG section kind 1 size {seq_size}"),
                    ));
                }
                pos += seq_size;
            }
            other => {
                return Err(AddaxException::new(
                    ErrorCode::EncodingError,
                    format!("unsupported OP_MSG section kind {other}"),
                ));
            }
        }
    }

    let body_doc = body.ok_or_else(|| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            "OP_MSG response contained no section kind 0 body document",
        )
    })?;

    Ok(OpMsgFrame {
        request_id,
        response_to,
        flag_bits,
        body: body_doc,
    })
}

/// Blocking pure-Rust MongoDB client speaking `OP_MSG` (opcode `2013`) over `TcpStream`.
#[derive(Debug)]
pub struct MongoClient {
    stream: TcpStream,
    next_request_id: i32,
}

impl MongoClient {
    /// Connects to a MongoDB server using default connect/read/write timeouts.
    pub fn connect(host: &str, port: u16) -> Result<Self, AddaxException> {
        Self::connect_with_timeouts(
            host,
            port,
            DEFAULT_CONNECT_TIMEOUT,
            Some(DEFAULT_SOCKET_TIMEOUT),
            Some(DEFAULT_SOCKET_TIMEOUT),
        )
    }

    /// Connects to a MongoDB server with explicit connect, read, and write timeouts.
    pub fn connect_with_timeouts(
        host: &str,
        port: u16,
        connect_timeout: Duration,
        read_timeout: Option<Duration>,
        write_timeout: Option<Duration>,
    ) -> Result<Self, AddaxException> {
        let addr_iter = (host, port).to_socket_addrs().map_err(|e| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("failed to resolve MongoDB host '{host}:{port}': {e}"),
            )
        })?;

        let addrs: Vec<_> = addr_iter.collect();
        if addrs.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConnectError,
                format!("no socket addresses resolved for MongoDB host '{host}:{port}'"),
            ));
        }

        let mut last_err = None;
        let mut connected = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, connect_timeout) {
                Ok(stream) => {
                    connected = Some(stream);
                    break;
                }
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }

        let stream = connected.ok_or_else(|| {
            let detail = last_err.map_or_else(|| "connection failed".to_owned(), |e| e.to_string());
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("failed to connect to MongoDB '{host}:{port}': {detail}"),
            )
        })?;

        stream.set_read_timeout(read_timeout).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("failed to set MongoDB read timeout: {e}"),
            )
        })?;
        stream.set_write_timeout(write_timeout).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("failed to set MongoDB write timeout: {e}"),
            )
        })?;
        let _ = stream.set_nodelay(true);

        Ok(Self {
            stream,
            next_request_id: 1,
        })
    }

    /// Executes a MongoDB database command via `OP_MSG` and validates that `ok == 1.0`.
    pub fn run_command(
        &mut self,
        db: &str,
        mut doc: BsonDocument,
    ) -> Result<BsonDocument, AddaxException> {
        if doc_get(&doc, "$db").is_none() {
            doc.push(("$db".to_owned(), BsonValue::String(db.to_owned())));
        }

        let req_id = self.next_request_id;
        self.next_request_id = self.next_request_id.wrapping_add(1).max(1);

        let frame = encode_op_msg(req_id, 0, &doc)?;
        self.stream.write_all(&frame).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("failed to write MongoDB OP_MSG command: {e}"),
            )
        })?;
        self.stream.flush().map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("failed to flush MongoDB OP_MSG command: {e}"),
            )
        })?;

        let reply = read_op_msg(&mut self.stream)?;
        validate_ok_reply(&reply.body)?;
        Ok(reply.body)
    }

    /// Executes a `find` command against `db.collection` and returns the first cursor batch.
    pub fn find(
        &mut self,
        db: &str,
        collection: &str,
        filter: BsonDocument,
        projection: Option<BsonDocument>,
        batch_size: Option<i32>,
    ) -> Result<CursorBatch, AddaxException> {
        let mut cmd = vec![
            ("find".to_owned(), BsonValue::String(collection.to_owned())),
            ("filter".to_owned(), BsonValue::Document(filter)),
        ];
        if let Some(proj) = projection {
            cmd.push(("projection".to_owned(), BsonValue::Document(proj)));
        }
        if let Some(size) = batch_size {
            cmd.push(("batchSize".to_owned(), BsonValue::Int32(size)));
        }
        let reply = self.run_command(db, cmd)?;
        extract_cursor_batch(&reply, "firstBatch")
    }

    /// Fetches the next batch from an open cursor via `getMore`.
    pub fn get_more(
        &mut self,
        db: &str,
        collection: &str,
        cursor_id: i64,
        batch_size: Option<i32>,
    ) -> Result<CursorBatch, AddaxException> {
        let mut cmd = vec![
            ("getMore".to_owned(), BsonValue::Int64(cursor_id)),
            (
                "collection".to_owned(),
                BsonValue::String(collection.to_owned()),
            ),
        ];
        if let Some(size) = batch_size {
            cmd.push(("batchSize".to_owned(), BsonValue::Int32(size)));
        }
        let reply = self.run_command(db, cmd)?;
        extract_cursor_batch(&reply, "nextBatch")
    }

    /// Inserts a batch of documents into `db.collection` via the `insert` command.
    pub fn insert_many(
        &mut self,
        db: &str,
        collection: &str,
        documents: Vec<BsonDocument>,
        ordered: bool,
    ) -> Result<i64, AddaxException> {
        if documents.is_empty() {
            return Ok(0);
        }
        let docs_array = documents.into_iter().map(BsonValue::Document).collect();
        let cmd = vec![
            (
                "insert".to_owned(),
                BsonValue::String(collection.to_owned()),
            ),
            ("documents".to_owned(), BsonValue::Array(docs_array)),
            ("ordered".to_owned(), BsonValue::Boolean(ordered)),
        ];
        let reply = self.run_command(db, cmd)?;
        check_write_errors(&reply)?;
        Ok(doc_get(&reply, "n")
            .and_then(BsonValue::as_i64)
            .unwrap_or(0))
    }

    /// Executes a batch of update or replace operations against `db.collection`.
    pub fn update_many(
        &mut self,
        db: &str,
        collection: &str,
        updates: Vec<UpdateSpec>,
        ordered: bool,
    ) -> Result<UpdateResult, AddaxException> {
        if updates.is_empty() {
            return Ok(UpdateResult {
                matched: 0,
                modified: 0,
                upserted: 0,
            });
        }
        let update_docs = updates
            .into_iter()
            .map(|spec| {
                BsonValue::Document(vec![
                    ("q".to_owned(), BsonValue::Document(spec.filter)),
                    ("u".to_owned(), BsonValue::Document(spec.update)),
                    ("upsert".to_owned(), BsonValue::Boolean(spec.upsert)),
                    ("multi".to_owned(), BsonValue::Boolean(spec.multi)),
                ])
            })
            .collect();
        let cmd = vec![
            (
                "update".to_owned(),
                BsonValue::String(collection.to_owned()),
            ),
            ("updates".to_owned(), BsonValue::Array(update_docs)),
            ("ordered".to_owned(), BsonValue::Boolean(ordered)),
        ];
        let reply = self.run_command(db, cmd)?;
        check_write_errors(&reply)?;
        let matched = doc_get(&reply, "n")
            .and_then(BsonValue::as_i64)
            .unwrap_or(0);
        let modified = doc_get(&reply, "nModified")
            .and_then(BsonValue::as_i64)
            .unwrap_or(0);
        let upserted = doc_get(&reply, "upserted")
            .and_then(BsonValue::as_array)
            .map_or(0, |arr| i64::try_from(arr.len()).unwrap_or(i64::MAX));
        Ok(UpdateResult {
            matched,
            modified,
            upserted,
        })
    }

    /// Drops `db.collection` via the `drop` command.
    pub fn drop_collection(&mut self, db: &str, collection: &str) -> Result<(), AddaxException> {
        let cmd = vec![("drop".to_owned(), BsonValue::String(collection.to_owned()))];
        let _ = self.run_command(db, cmd)?;
        Ok(())
    }
}

fn validate_ok_reply(reply: &[(String, BsonValue)]) -> Result<(), AddaxException> {
    let ok_val = doc_get(reply, "ok").and_then(BsonValue::as_f64);
    let is_ok = ok_val.is_some_and(|v| (v - 1.0).abs() < f64::EPSILON);
    if is_ok {
        return Ok(());
    }
    let errmsg = doc_get(reply, "errmsg")
        .and_then(BsonValue::as_str)
        .unwrap_or("MongoDB command returned ok != 1.0");
    let code = doc_get(reply, "code").and_then(BsonValue::as_i64);
    let msg = match code {
        Some(c) => format!("MongoDB command failed (code={c}): {errmsg}"),
        None => format!("MongoDB command failed: {errmsg}"),
    };
    Err(AddaxException::new(ErrorCode::ExecuteFail, msg))
}

fn check_write_errors(reply: &[(String, BsonValue)]) -> Result<(), AddaxException> {
    let Some(errors) = doc_get(reply, "writeErrors").and_then(BsonValue::as_array) else {
        return Ok(());
    };
    if errors.is_empty() {
        return Ok(());
    }
    let first_msg = errors
        .first()
        .and_then(BsonValue::as_document)
        .and_then(|doc| doc_get(doc, "errmsg"))
        .and_then(BsonValue::as_str)
        .unwrap_or("write error");
    Err(AddaxException::new(
        ErrorCode::ExecuteFail,
        format!(
            "MongoDB write returned {} writeErrors (first: {first_msg})",
            errors.len()
        ),
    ))
}

fn extract_cursor_batch(
    reply: &[(String, BsonValue)],
    batch_field: &str,
) -> Result<CursorBatch, AddaxException> {
    let cursor_doc = doc_get(reply, "cursor")
        .and_then(BsonValue::as_document)
        .ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                "MongoDB cursor reply missing 'cursor' document",
            )
        })?;
    let cursor_id = doc_get(cursor_doc, "id")
        .and_then(BsonValue::as_i64)
        .unwrap_or(0);
    let raw_batch = doc_get(cursor_doc, batch_field)
        .and_then(BsonValue::as_array)
        .ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("MongoDB cursor reply missing '{batch_field}' array"),
            )
        })?;

    let mut documents = Vec::with_capacity(raw_batch.len());
    for item in raw_batch {
        let Some(doc) = item.as_document() else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("MongoDB '{batch_field}' element is not a BSON document"),
            ));
        };
        documents.push(doc.to_vec());
    }

    Ok(CursorBatch {
        cursor_id,
        documents,
    })
}

/// Maps a [`ConfigError`] from `rdx-config` into [`AddaxException`].
#[must_use]
pub(crate) fn map_config_err(err: ConfigError) -> AddaxException {
    let code = match err.code() {
        ConfigErrorCode::RequiredValue => ErrorCode::RequiredValue,
        ConfigErrorCode::IllegalValue => ErrorCode::IllegalValue,
        ConfigErrorCode::ConfigError => ErrorCode::ConfigError,
        ConfigErrorCode::PermissionError => ErrorCode::PermissionError,
        ConfigErrorCode::ConnectError => ErrorCode::ConnectError,
        ConfigErrorCode::LoginError => ErrorCode::LoginError,
        ConfigErrorCode::ConvertNotSupport => ErrorCode::ConvertNotSupport,
        ConfigErrorCode::NotSupportType => ErrorCode::NotSupportType,
        ConfigErrorCode::ConvertOverFlow => ErrorCode::ConvertOverFlow,
        ConfigErrorCode::EncodingError => ErrorCode::EncodingError,
        ConfigErrorCode::ExecuteFail => ErrorCode::ExecuteFail,
        ConfigErrorCode::IoError => ErrorCode::IoError,
        ConfigErrorCode::RuntimeError => ErrorCode::RuntimeError,
        ConfigErrorCode::ShutDownTask => ErrorCode::ShutDownTask,
        ConfigErrorCode::WaitTimeExceed => ErrorCode::WaitTimeExceed,
        ConfigErrorCode::TaskHungExpired => ErrorCode::TaskHungExpired,
        ConfigErrorCode::PluginInstallError => ErrorCode::PluginInstallError,
        ConfigErrorCode::PluginInitError => ErrorCode::PluginInitError,
        ConfigErrorCode::OverLimitError => ErrorCode::OverLimitError,
    };
    AddaxException::new(code, err.message())
}

/// Parses one or more MongoDB endpoints from `address` (or `connection.address`).
pub(crate) fn parse_mongo_endpoints(
    cfg: &Configuration,
) -> Result<Vec<MongoEndpoint>, AddaxException> {
    let raw = if let Some(val) = cfg.get("address").map_err(map_config_err)? {
        val
    } else if let Some(val) = cfg.get("connection.address").map_err(map_config_err)? {
        val
    } else {
        return Err(AddaxException::missing_config("address"));
    };

    let raw_entries: Vec<String> = match raw {
        Value::String(s) => vec![s.clone()],
        Value::Array(arr) => {
            let mut list = Vec::with_capacity(arr.len());
            for item in arr {
                let Some(s) = item.as_str() else {
                    return Err(AddaxException::illegal_config_value("address", item));
                };
                list.push(s.to_owned());
            }
            list
        }
        other => return Err(AddaxException::illegal_config_value("address", other)),
    };

    if raw_entries.is_empty() {
        return Err(AddaxException::illegal_config_value(
            "address",
            "[] (must not be empty)",
        ));
    }

    let mut endpoints = Vec::with_capacity(raw_entries.len());
    for entry in raw_entries {
        endpoints.push(parse_single_address(&entry)?);
    }
    Ok(endpoints)
}

fn parse_single_address(raw: &str) -> Result<MongoEndpoint, AddaxException> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::illegal_config_value("address", raw));
    }
    let without_scheme = trimmed.strip_prefix("mongodb://").unwrap_or(trimmed);
    let authority = without_scheme.split('/').next().unwrap_or(without_scheme);
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, right)| right);

    if let Some(bracketed) = host_port.strip_prefix('[') {
        let Some((host, rest)) = bracketed.split_once(']') else {
            return Err(AddaxException::illegal_config_value("address", raw));
        };
        let port = if let Some(port_str) = rest.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| AddaxException::illegal_config_value("address", raw))?
        } else if rest.is_empty() {
            DEFAULT_MONGO_PORT
        } else {
            return Err(AddaxException::illegal_config_value("address", raw));
        };
        return Ok(MongoEndpoint {
            host: host.to_owned(),
            port,
        });
    }

    if let Some((host, port_str)) = host_port.rsplit_once(':') {
        if host.trim().is_empty() {
            return Err(AddaxException::illegal_config_value("address", raw));
        }
        let port = port_str
            .parse::<u16>()
            .map_err(|_| AddaxException::illegal_config_value("address", raw))?;
        Ok(MongoEndpoint {
            host: host.trim().to_owned(),
            port,
        })
    } else {
        Ok(MongoEndpoint {
            host: host_port.trim().to_owned(),
            port: DEFAULT_MONGO_PORT,
        })
    }
}

/// Extracts required database name (`dbName` / `database`) and collection name
/// (`collectionName` / `collection`), checking both top-level and `connection.*`.
pub(crate) fn parse_db_and_collection(
    cfg: &Configuration,
) -> Result<(String, String), AddaxException> {
    let db = first_non_blank_string(
        cfg,
        &[
            "dbName",
            "database",
            "connection.dbName",
            "connection.database",
        ],
    )?
    .ok_or_else(|| AddaxException::missing_config("dbName"))?;

    let collection = first_non_blank_string(
        cfg,
        &[
            "collectionName",
            "collection",
            "connection.collectionName",
            "connection.collection",
        ],
    )?
    .ok_or_else(|| AddaxException::missing_config("collectionName"))?;

    Ok((db, collection))
}

/// Extracts optional `(userName, userPassword)` credentials from Addax config.
pub(crate) fn parse_credentials(
    cfg: &Configuration,
) -> Result<(Option<String>, Option<String>), AddaxException> {
    let user = first_non_blank_string(cfg, &["userName", "username"])?;
    let pass = first_non_blank_string(cfg, &["userPassword", "password"])?;
    Ok((user, pass))
}

/// Extracts optional connect and socket timeouts in milliseconds.
pub(crate) fn parse_timeouts(
    cfg: &Configuration,
) -> Result<(Duration, Option<Duration>, Option<Duration>), AddaxException> {
    let connect_ms = cfg.get_long("connectTimeoutMs").map_err(map_config_err)?;
    let connect_timeout = match connect_ms {
        Some(ms) if ms <= 0 => {
            return Err(AddaxException::illegal_config_value("connectTimeoutMs", ms));
        }
        Some(ms) => Duration::from_millis(u64::try_from(ms).unwrap_or(10_000)),
        None => DEFAULT_CONNECT_TIMEOUT,
    };

    let socket_ms = cfg.get_long("socketTimeoutMs").map_err(map_config_err)?;
    let socket_timeout = match socket_ms {
        Some(ms) if ms <= 0 => {
            return Err(AddaxException::illegal_config_value("socketTimeoutMs", ms));
        }
        Some(ms) => Some(Duration::from_millis(u64::try_from(ms).unwrap_or(30_000))),
        None => Some(DEFAULT_SOCKET_TIMEOUT),
    };

    Ok((connect_timeout, socket_timeout, socket_timeout))
}

fn first_non_blank_string(
    cfg: &Configuration,
    keys: &[&str],
) -> Result<Option<String>, AddaxException> {
    for key in keys {
        if let Some(val) = cfg.get_string(key).map_err(map_config_err)? {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_owned()));
            }
        }
    }
    Ok(None)
}

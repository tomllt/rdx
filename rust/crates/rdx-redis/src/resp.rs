//! Pure-Rust RESP2 protocol codec and blocking [`RedisClient`] over [`std::net::TcpStream`].

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use serde_json::Value;

const DEFAULT_REDIS_PORT: u16 = 6379;
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESP_NESTING_DEPTH: usize = 64;

/// A RESP2 protocol value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespValue {
    /// Simple string (`+<text>\r\n`).
    SimpleString(String),
    /// Server error (`-<message>\r\n`).
    Error(String),
    /// Signed 64-bit integer (`:<value>\r\n`).
    Integer(i64),
    /// Binary-safe bulk string (`$<len>\r\n<bytes>\r\n`).
    BulkString(Vec<u8>),
    /// Null bulk string (`$-1\r\n`) or null array (`*-1\r\n`).
    Null,
    /// Array of RESP2 values (`*<count>\r\n...`).
    Array(Vec<RespValue>),
}

impl RespValue {
    /// Returns the payload as a UTF-8 string slice if this is a `SimpleString`
    /// or valid UTF-8 `BulkString`.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::SimpleString(s) => Some(s.as_str()),
            Self::BulkString(bytes) => std::str::from_utf8(bytes).ok(),
            _ => None,
        }
    }

    /// Returns the raw byte slice if this is a `BulkString` or `SimpleString`.
    #[must_use]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::BulkString(bytes) => Some(bytes.as_slice()),
            Self::SimpleString(s) => Some(s.as_bytes()),
            _ => None,
        }
    }

    /// Returns the integer value if this is an `Integer`.
    #[must_use]
    pub const fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Integer(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns the element slice if this is an `Array`.
    #[must_use]
    pub fn as_array(&self) -> Option<&[RespValue]> {
        match self {
            Self::Array(items) => Some(items.as_slice()),
            _ => None,
        }
    }

    /// Returns `true` if this value is [`RespValue::Null`].
    #[must_use]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Converts a `SimpleString` or `BulkString` into an owned `String` (lossy for non-UTF-8 bytes).
    pub fn into_string_lossy(self) -> Result<String, AddaxException> {
        match self {
            Self::SimpleString(s) => Ok(s),
            Self::BulkString(bytes) => Ok(String::from_utf8_lossy(&bytes).into_owned()),
            Self::Integer(v) => Ok(v.to_string()),
            Self::Error(msg) => Err(AddaxException::new(ErrorCode::ExecuteFail, msg)),
            other => Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("unexpected RESP2 value where string was expected: {other:?}"),
            )),
        }
    }

    /// Converts a `BulkString` or `SimpleString` into raw bytes.
    pub fn into_bytes(self) -> Result<Vec<u8>, AddaxException> {
        match self {
            Self::BulkString(bytes) => Ok(bytes),
            Self::SimpleString(s) => Ok(s.into_bytes()),
            Self::Error(msg) => Err(AddaxException::new(ErrorCode::ExecuteFail, msg)),
            other => Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("unexpected RESP2 value where bulk string was expected: {other:?}"),
            )),
        }
    }
}

/// Encodes a Redis command as a RESP2 array of bulk strings.
#[must_use]
pub fn encode_command(args: &[&[u8]]) -> Vec<u8> {
    let estimated: usize = 16 + args.iter().map(|a| a.len() + 16).sum::<usize>();
    let mut buf = Vec::with_capacity(estimated);
    buf.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        buf.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        buf.extend_from_slice(arg);
        buf.extend_from_slice(b"\r\n");
    }
    buf
}

/// Decodes a single RESP2 value from a buffered stream.
pub fn decode_value<R: BufRead>(reader: &mut R) -> Result<RespValue, AddaxException> {
    decode_value_depth(reader, 0)
}

fn decode_value_depth<R: BufRead>(
    reader: &mut R,
    depth: usize,
) -> Result<RespValue, AddaxException> {
    if depth > MAX_RESP_NESTING_DEPTH {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "RESP2 array nesting depth exceeded limit",
        ));
    }

    let line = read_crlf_line(reader)?;
    let (&prefix, payload) = line
        .split_first()
        .ok_or_else(|| AddaxException::new(ErrorCode::ExecuteFail, "empty RESP2 frame line"))?;

    match prefix {
        b'+' => {
            let text = String::from_utf8(payload.to_vec()).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid UTF-8 in RESP2 simple string: {e}"),
                )
            })?;
            Ok(RespValue::SimpleString(text))
        }
        b'-' => {
            let msg = String::from_utf8_lossy(payload).into_owned();
            Ok(RespValue::Error(msg))
        }
        b':' => {
            let text = std::str::from_utf8(payload).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid UTF-8 in RESP2 integer: {e}"),
                )
            })?;
            let value = text.parse::<i64>().map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid RESP2 integer '{text}': {e}"),
                )
            })?;
            Ok(RespValue::Integer(value))
        }
        b'$' => {
            let text = std::str::from_utf8(payload).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid UTF-8 in RESP2 bulk length: {e}"),
                )
            })?;
            let len = text.parse::<i64>().map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid RESP2 bulk length '{text}': {e}"),
                )
            })?;
            if len == -1 {
                return Ok(RespValue::Null);
            }
            let byte_len = usize::try_from(len).map_err(|_| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("negative RESP2 bulk length: {len}"),
                )
            })?;
            let mut data = vec![0u8; byte_len];
            reader.read_exact(&mut data).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("failed to read RESP2 bulk payload: {e}"),
                )
            })?;
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("failed to read RESP2 bulk CRLF terminator: {e}"),
                )
            })?;
            if crlf != *b"\r\n" {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    "malformed RESP2 bulk string terminator (expected CRLF)",
                ));
            }
            Ok(RespValue::BulkString(data))
        }
        b'*' => {
            let text = std::str::from_utf8(payload).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid UTF-8 in RESP2 array length: {e}"),
                )
            })?;
            let count = text.parse::<i64>().map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid RESP2 array length '{text}': {e}"),
                )
            })?;
            if count == -1 {
                return Ok(RespValue::Null);
            }
            let item_count = usize::try_from(count).map_err(|_| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("negative RESP2 array length: {count}"),
                )
            })?;
            let mut items = Vec::with_capacity(item_count.min(1024));
            for _ in 0..item_count {
                items.push(decode_value_depth(reader, depth + 1)?);
            }
            Ok(RespValue::Array(items))
        }
        other => Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("unknown RESP2 type prefix byte: 0x{other:02x}"),
        )),
    }
}

fn read_crlf_line<R: BufRead>(reader: &mut R) -> Result<Vec<u8>, AddaxException> {
    let mut line = Vec::new();
    let n = reader.read_until(b'\n', &mut line).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("failed to read RESP2 frame line: {e}"),
        )
    })?;
    if n == 0 {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "unexpected EOF while reading RESP2 response",
        ));
    }
    if line.len() < 2 || line[line.len() - 2] != b'\r' || line[line.len() - 1] != b'\n' {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "malformed RESP2 line terminator (expected CRLF)",
        ));
    }
    line.truncate(line.len() - 2);
    Ok(line)
}

/// Resolved Redis connection endpoint parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisEndpoint {
    /// Redis server hostname or IP address.
    pub host: String,
    /// Redis server TCP port (default `6379`).
    pub port: u16,
    /// Optional ACL username (Redis 6+ `AUTH username password`).
    pub username: Option<String>,
    /// Optional authentication password.
    pub password: Option<String>,
    /// Logical Redis database index (default `0`).
    pub db_index: u32,
    /// Optional TCP connect timeout.
    pub connect_timeout: Option<Duration>,
    /// Optional socket read timeout.
    pub read_timeout: Option<Duration>,
    /// Optional socket write timeout.
    pub write_timeout: Option<Duration>,
}

impl RedisEndpoint {
    /// Creates an endpoint with default port (`6379`), DB `0`, and default timeouts.
    #[must_use]
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            username: None,
            password: None,
            db_index: 0,
            connect_timeout: Some(DEFAULT_CONNECT_TIMEOUT),
            read_timeout: Some(DEFAULT_IO_TIMEOUT),
            write_timeout: Some(DEFAULT_IO_TIMEOUT),
        }
    }

    /// Connects a [`RedisClient`], authenticates if configured, and selects `db_index` if non-zero.
    pub fn connect_client(&self) -> Result<RedisClient, AddaxException> {
        let mut client = RedisClient::connect_with_timeouts(
            &self.host,
            self.port,
            self.connect_timeout,
            self.read_timeout,
            self.write_timeout,
        )?;
        if let Some(password) = &self.password {
            if let Some(username) = &self.username {
                client.auth_user(username, password)?;
            } else {
                client.auth(password)?;
            }
        }
        if self.db_index != 0 {
            client.select(self.db_index)?;
        }
        Ok(client)
    }
}

/// Blocking pure-Rust RESP2 Redis client backed by [`TcpStream`].
#[derive(Debug)]
pub struct RedisClient {
    reader: BufReader<TcpStream>,
}

impl RedisClient {
    /// Connects to a Redis server at `host:port` using default timeouts.
    pub fn connect(host: &str, port: u16) -> Result<Self, AddaxException> {
        Self::connect_with_timeouts(
            host,
            port,
            Some(DEFAULT_CONNECT_TIMEOUT),
            Some(DEFAULT_IO_TIMEOUT),
            Some(DEFAULT_IO_TIMEOUT),
        )
    }

    /// Connects to a Redis server at `host:port` with explicit connect/read/write timeouts.
    pub fn connect_with_timeouts(
        host: &str,
        port: u16,
        connect_timeout: Option<Duration>,
        read_timeout: Option<Duration>,
        write_timeout: Option<Duration>,
    ) -> Result<Self, AddaxException> {
        let addrs: Vec<_> = (host, port)
            .to_socket_addrs()
            .map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("failed to resolve Redis address '{host}:{port}': {e}"),
                )
            })?
            .collect();

        if addrs.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConnectError,
                format!("no socket addresses resolved for Redis host '{host}:{port}'"),
            ));
        }

        let mut last_err = None;
        let mut connected = None;
        for addr in addrs {
            let attempt = match connect_timeout {
                Some(timeout) => TcpStream::connect_timeout(&addr, timeout),
                None => TcpStream::connect(addr),
            };
            match attempt {
                Ok(stream) => {
                    connected = Some(stream);
                    break;
                }
                Err(e) => {
                    last_err = Some(e);
                }
            }
        }

        let stream = connected.ok_or_else(|| {
            let detail = last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "unknown connection failure".to_owned());
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("failed to connect to Redis at '{host}:{port}': {detail}"),
            )
        })?;

        stream.set_read_timeout(read_timeout).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("failed to set Redis read timeout: {e}"),
            )
        })?;
        stream.set_write_timeout(write_timeout).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("failed to set Redis write timeout: {e}"),
            )
        })?;
        let _ = stream.set_nodelay(true);

        Ok(Self {
            reader: BufReader::new(stream),
        })
    }

    /// Updates the socket read timeout.
    pub fn set_read_timeout(&mut self, timeout: Option<Duration>) -> Result<(), AddaxException> {
        self.reader
            .get_ref()
            .set_read_timeout(timeout)
            .map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("failed to set Redis read timeout: {e}"),
                )
            })
    }

    /// Updates the socket write timeout.
    pub fn set_write_timeout(&mut self, timeout: Option<Duration>) -> Result<(), AddaxException> {
        self.reader
            .get_ref()
            .set_write_timeout(timeout)
            .map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("failed to set Redis write timeout: {e}"),
                )
            })
    }

    /// Sends a raw RESP2 command and returns the decoded response without mapping `RespValue::Error`.
    pub fn send_raw(&mut self, args: &[&[u8]]) -> Result<RespValue, AddaxException> {
        let frame = encode_command(args);
        self.reader.get_mut().write_all(&frame).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("failed to write Redis command: {e}"),
            )
        })?;
        self.reader.get_mut().flush().map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("failed to flush Redis command: {e}"),
            )
        })?;
        decode_value(&mut self.reader)
    }

    /// Executes a command, converting any RESP2 `Error` reply into [`ErrorCode::ExecuteFail`].
    pub fn execute(&mut self, args: &[&[u8]]) -> Result<RespValue, AddaxException> {
        let value = self.send_raw(args)?;
        if let RespValue::Error(msg) = value {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Redis server error: {msg}"),
            ));
        }
        Ok(value)
    }

    /// Executes a batch of commands in a single pipelined network round-trip.
    ///
    /// Fails closed with [`ErrorCode::ExecuteFail`] if any command in the pipeline returns a
    /// RESP2 error.
    pub fn execute_pipeline(
        &mut self,
        commands: &[Vec<Vec<u8>>],
    ) -> Result<Vec<RespValue>, AddaxException> {
        if commands.is_empty() {
            return Ok(Vec::new());
        }

        let mut payload = Vec::new();
        for cmd in commands {
            let refs: Vec<&[u8]> = cmd.iter().map(Vec::as_slice).collect();
            payload.extend_from_slice(&encode_command(&refs));
        }

        self.reader.get_mut().write_all(&payload).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("failed to write Redis pipeline: {e}"),
            )
        })?;
        self.reader.get_mut().flush().map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("failed to flush Redis pipeline: {e}"),
            )
        })?;

        let mut results = Vec::with_capacity(commands.len());
        let mut first_error: Option<String> = None;
        for _ in 0..commands.len() {
            let resp = decode_value(&mut self.reader)?;
            if let RespValue::Error(msg) = &resp
                && first_error.is_none()
            {
                first_error = Some(msg.clone());
            }
            results.push(resp);
        }

        if let Some(msg) = first_error {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Redis pipeline error: {msg}"),
            ));
        }

        Ok(results)
    }

    /// Authenticates with `AUTH <password>`, returning [`ErrorCode::LoginError`] on failure.
    pub fn auth(&mut self, password: &str) -> Result<(), AddaxException> {
        match self.send_raw(&[b"AUTH", password.as_bytes()])? {
            RespValue::SimpleString(_) => Ok(()),
            RespValue::Error(msg) => Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("Redis AUTH failed: {msg}"),
            )),
            other => Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("unexpected Redis AUTH response: {other:?}"),
            )),
        }
    }

    /// Authenticates with Redis 6+ ACL `AUTH <username> <password>`, returning
    /// [`ErrorCode::LoginError`] on failure.
    pub fn auth_user(&mut self, username: &str, password: &str) -> Result<(), AddaxException> {
        match self.send_raw(&[b"AUTH", username.as_bytes(), password.as_bytes()])? {
            RespValue::SimpleString(_) => Ok(()),
            RespValue::Error(msg) => Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("Redis AUTH failed: {msg}"),
            )),
            other => Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("unexpected Redis AUTH response: {other:?}"),
            )),
        }
    }

    /// Selects a logical Redis database (`SELECT <db>`).
    pub fn select(&mut self, db: u32) -> Result<(), AddaxException> {
        let db_str = db.to_string();
        let _ = self.execute(&[b"SELECT", db_str.as_bytes()])?;
        Ok(())
    }

    /// Sends `PING` and returns the server reply (typically `"PONG"`).
    pub fn ping(&mut self) -> Result<String, AddaxException> {
        self.execute(&[b"PING"])?.into_string_lossy()
    }

    /// Executes `SCAN <cursor> [MATCH <pattern>] [COUNT <count>]` and returns
    /// `(next_cursor, keys)`.
    pub fn scan(
        &mut self,
        cursor: u64,
        pattern: Option<&str>,
        count: Option<usize>,
    ) -> Result<(u64, Vec<String>), AddaxException> {
        let cursor_str = cursor.to_string();
        let count_str = count.map(|c| c.to_string());

        let mut args: Vec<&[u8]> = vec![b"SCAN", cursor_str.as_bytes()];
        if let Some(pat) = pattern {
            args.push(b"MATCH");
            args.push(pat.as_bytes());
        }
        if let Some(cnt) = &count_str {
            args.push(b"COUNT");
            args.push(cnt.as_bytes());
        }

        let resp = self.execute(&args)?;
        let RespValue::Array(mut parts) = resp else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "unexpected SCAN response (expected 2-element array)",
            ));
        };
        if parts.len() != 2 {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("unexpected SCAN response length: {}", parts.len()),
            ));
        }

        let keys_val = parts
            .pop()
            .ok_or_else(|| AddaxException::new(ErrorCode::ExecuteFail, "missing SCAN key list"))?;
        let cursor_val = parts
            .pop()
            .ok_or_else(|| AddaxException::new(ErrorCode::ExecuteFail, "missing SCAN cursor"))?;

        let next_cursor_str = cursor_val.into_string_lossy()?;
        let next_cursor = next_cursor_str.parse::<u64>().map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("invalid SCAN cursor '{next_cursor_str}': {e}"),
            )
        })?;

        let RespValue::Array(raw_keys) = keys_val else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "unexpected SCAN keys payload (expected array)",
            ));
        };
        let mut keys = Vec::with_capacity(raw_keys.len());
        for item in raw_keys {
            keys.push(item.into_string_lossy()?);
        }

        Ok((next_cursor, keys))
    }

    /// Executes `TYPE <key>` and returns the Redis type name (`string`, `hash`, `list`, `set`,
    /// `zset`, `none`, etc.).
    pub fn key_type(&mut self, key: &str) -> Result<String, AddaxException> {
        self.execute(&[b"TYPE", key.as_bytes()])?
            .into_string_lossy()
    }

    /// Executes `GET <key>`.
    pub fn get(&mut self, key: &str) -> Result<Option<Vec<u8>>, AddaxException> {
        match self.execute(&[b"GET", key.as_bytes()])? {
            RespValue::Null => Ok(None),
            other => other.into_bytes().map(Some),
        }
    }

    /// Executes `HGETALL <key>` and returns ordered `(field, value)` pairs.
    pub fn hgetall(&mut self, key: &str) -> Result<Vec<(String, Vec<u8>)>, AddaxException> {
        let RespValue::Array(items) = self.execute(&[b"HGETALL", key.as_bytes()])? else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "unexpected HGETALL response (expected array)",
            ));
        };
        if !items.len().is_multiple_of(2) {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "odd number of elements in HGETALL response: {}",
                    items.len()
                ),
            ));
        }

        let mut pairs = Vec::with_capacity(items.len() / 2);
        let mut iter = items.into_iter();
        while let (Some(field), Some(val)) = (iter.next(), iter.next()) {
            pairs.push((field.into_string_lossy()?, val.into_bytes()?));
        }
        Ok(pairs)
    }

    /// Executes `LRANGE <key> <start> <stop>`.
    pub fn lrange(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<Vec<u8>>, AddaxException> {
        let start_s = start.to_string();
        let stop_s = stop.to_string();
        let RespValue::Array(items) = self.execute(&[
            b"LRANGE",
            key.as_bytes(),
            start_s.as_bytes(),
            stop_s.as_bytes(),
        ])?
        else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "unexpected LRANGE response (expected array)",
            ));
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(item.into_bytes()?);
        }
        Ok(out)
    }

    /// Executes `SMEMBERS <key>`.
    pub fn smembers(&mut self, key: &str) -> Result<Vec<Vec<u8>>, AddaxException> {
        let RespValue::Array(items) = self.execute(&[b"SMEMBERS", key.as_bytes()])? else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "unexpected SMEMBERS response (expected array)",
            ));
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(item.into_bytes()?);
        }
        Ok(out)
    }

    /// Executes `ZRANGE <key> <start> <stop> WITHSCORES`.
    pub fn zrange_withscores(
        &mut self,
        key: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<(Vec<u8>, f64)>, AddaxException> {
        let start_s = start.to_string();
        let stop_s = stop.to_string();
        let RespValue::Array(items) = self.execute(&[
            b"ZRANGE",
            key.as_bytes(),
            start_s.as_bytes(),
            stop_s.as_bytes(),
            b"WITHSCORES",
        ])?
        else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "unexpected ZRANGE WITHSCORES response (expected array)",
            ));
        };
        if !items.len().is_multiple_of(2) {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "odd number of elements in ZRANGE WITHSCORES response: {}",
                    items.len()
                ),
            ));
        }

        let mut out = Vec::with_capacity(items.len() / 2);
        let mut iter = items.into_iter();
        while let (Some(member), Some(score_val)) = (iter.next(), iter.next()) {
            let member_bytes = member.into_bytes()?;
            let score_str = score_val.into_string_lossy()?;
            let score = score_str.parse::<f64>().map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("invalid ZRANGE score '{score_str}': {e}"),
                )
            })?;
            out.push((member_bytes, score));
        }
        Ok(out)
    }

    /// Executes `SET <key> <value>`.
    pub fn set(&mut self, key: &str, value: &[u8]) -> Result<(), AddaxException> {
        let _ = self.execute(&[b"SET", key.as_bytes(), value])?;
        Ok(())
    }

    /// Executes `HSET <key> <field> <value> ...`.
    pub fn hset(&mut self, key: &str, fields: &[(&[u8], &[u8])]) -> Result<i64, AddaxException> {
        if fields.is_empty() {
            return Ok(0);
        }
        let mut args: Vec<&[u8]> = Vec::with_capacity(2 + fields.len() * 2);
        args.push(b"HSET");
        args.push(key.as_bytes());
        for (field, value) in fields {
            args.push(field);
            args.push(value);
        }
        expect_integer(self.execute(&args)?, "HSET")
    }

    /// Executes `RPUSH <key> <value> ...`.
    pub fn rpush(&mut self, key: &str, values: &[&[u8]]) -> Result<i64, AddaxException> {
        if values.is_empty() {
            return Ok(0);
        }
        let mut args: Vec<&[u8]> = Vec::with_capacity(2 + values.len());
        args.push(b"RPUSH");
        args.push(key.as_bytes());
        args.extend_from_slice(values);
        expect_integer(self.execute(&args)?, "RPUSH")
    }

    /// Executes `LPUSH <key> <value> ...`.
    pub fn lpush(&mut self, key: &str, values: &[&[u8]]) -> Result<i64, AddaxException> {
        if values.is_empty() {
            return Ok(0);
        }
        let mut args: Vec<&[u8]> = Vec::with_capacity(2 + values.len());
        args.push(b"LPUSH");
        args.push(key.as_bytes());
        args.extend_from_slice(values);
        expect_integer(self.execute(&args)?, "LPUSH")
    }

    /// Executes `SADD <key> <member> ...`.
    pub fn sadd(&mut self, key: &str, members: &[&[u8]]) -> Result<i64, AddaxException> {
        if members.is_empty() {
            return Ok(0);
        }
        let mut args: Vec<&[u8]> = Vec::with_capacity(2 + members.len());
        args.push(b"SADD");
        args.push(key.as_bytes());
        args.extend_from_slice(members);
        expect_integer(self.execute(&args)?, "SADD")
    }

    /// Executes `ZADD <key> <score> <member> ...`.
    pub fn zadd(&mut self, key: &str, members: &[(f64, &[u8])]) -> Result<i64, AddaxException> {
        if members.is_empty() {
            return Ok(0);
        }
        let score_strings: Vec<String> = members.iter().map(|(s, _)| s.to_string()).collect();
        let mut args: Vec<&[u8]> = Vec::with_capacity(2 + members.len() * 2);
        args.push(b"ZADD");
        args.push(key.as_bytes());
        for (score_s, (_, member)) in score_strings.iter().zip(members.iter()) {
            args.push(score_s.as_bytes());
            args.push(member);
        }
        expect_integer(self.execute(&args)?, "ZADD")
    }

    /// Executes `EXPIRE <key> <seconds>`.
    pub fn expire(&mut self, key: &str, seconds: i64) -> Result<bool, AddaxException> {
        let secs = seconds.to_string();
        let n = expect_integer(
            self.execute(&[b"EXPIRE", key.as_bytes(), secs.as_bytes()])?,
            "EXPIRE",
        )?;
        Ok(n == 1)
    }

    /// Executes `DEL <key> ...`.
    pub fn del(&mut self, keys: &[&str]) -> Result<i64, AddaxException> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut args: Vec<&[u8]> = Vec::with_capacity(1 + keys.len());
        args.push(b"DEL");
        for key in keys {
            args.push(key.as_bytes());
        }
        expect_integer(self.execute(&args)?, "DEL")
    }

    /// Executes `FLUSHDB`.
    pub fn flushdb(&mut self) -> Result<(), AddaxException> {
        let _ = self.execute(&[b"FLUSHDB"])?;
        Ok(())
    }
}

fn expect_integer(resp: RespValue, cmd: &str) -> Result<i64, AddaxException> {
    match resp {
        RespValue::Integer(n) => Ok(n),
        other => Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("unexpected {cmd} response (expected integer): {other:?}"),
        )),
    }
}

pub(crate) fn map_config_err(err: rdx_config::ConfigError) -> AddaxException {
    AddaxException::new(ErrorCode::ConfigError, err.to_string())
}

/// Parses a Redis URI such as `redis://[user:pass@]host[:port][/db]`,
/// `tcp://host[:port]`, or `host[:port]`.
pub(crate) fn parse_redis_uri(raw: &str) -> Result<RedisEndpoint, AddaxException> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            "Redis URI must not be empty",
        ));
    }

    let without_scheme = if let Some(rest) = trimmed.strip_prefix("redis://") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("tcp://") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("rediss://") {
        return Err(AddaxException::new(
            ErrorCode::NotSupportType,
            format!("TLS scheme 'rediss://' is not supported by pure-Rust RESP2 client: {rest}"),
        ));
    } else {
        trimmed
    };

    // Strip optional query string and extract optional `/db` path.
    let no_query = without_scheme.split('?').next().unwrap_or(without_scheme);
    let (authority, db_part) = match no_query.split_once('/') {
        Some((auth, path)) => (auth, Some(path)),
        None => (no_query, None),
    };

    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, hp)) => (Some(u), hp),
        None => (None, authority),
    };

    let (host, port) = parse_host_port(hostport)?;
    let mut endpoint = RedisEndpoint::new(host, port);

    if let Some(uinfo) = userinfo
        && !uinfo.is_empty()
    {
        let (user, pass) = split_auth_credentials(uinfo);
        endpoint.username = user;
        endpoint.password = pass;
    }

    if let Some(path) = db_part {
        let db_trimmed = path.trim().trim_matches('/');
        if !db_trimmed.is_empty() {
            endpoint.db_index = db_trimmed.parse::<u32>().map_err(|e| {
                AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!("invalid Redis db index '{db_trimmed}' in URI '{raw}': {e}"),
                )
            })?;
        }
    }

    Ok(endpoint)
}

fn parse_host_port(hostport: &str) -> Result<(String, u16), AddaxException> {
    let trimmed = hostport.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            "Redis host must not be empty",
        ));
    }

    // Handle bracketed IPv6 like `[::1]:6379` or `[::1]`.
    if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((host, after)) = rest.split_once(']') else {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!("unclosed IPv6 bracket in Redis address '{trimmed}'"),
            ));
        };
        if after.is_empty() {
            return Ok((host.to_owned(), DEFAULT_REDIS_PORT));
        }
        let Some(port_str) = after.strip_prefix(':') else {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!("invalid port suffix in Redis address '{trimmed}'"),
            ));
        };
        let port = port_str.parse::<u16>().map_err(|e| {
            AddaxException::new(
                ErrorCode::IllegalValue,
                format!("invalid Redis port '{port_str}': {e}"),
            )
        })?;
        return Ok((host.to_owned(), port));
    }

    match trimmed.rsplit_once(':') {
        Some((host, port_str)) if !host.is_empty() => {
            let port = port_str.parse::<u16>().map_err(|e| {
                AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!("invalid Redis port '{port_str}': {e}"),
                )
            })?;
            Ok((host.to_owned(), port))
        }
        _ => Ok((trimmed.to_owned(), DEFAULT_REDIS_PORT)),
    }
}

pub(crate) fn split_auth_credentials(raw: &str) -> (Option<String>, Option<String>) {
    if raw.is_empty() {
        return (None, None);
    }
    if let Some((user, pass)) = raw.split_once(':') {
        if user.is_empty() {
            (None, Some(pass.to_owned()))
        } else {
            (Some(user.to_owned()), Some(pass.to_owned()))
        }
    } else {
        (None, Some(raw.to_owned()))
    }
}

/// Extracts one or more [`RedisEndpoint`] entries from an Addax reader/writer [`Configuration`].
///
/// Supports `connection` (object or array), `uri` (string or array), or `host` + `port`,
/// together with `password` / `auth`, `dbIndex` / `db`, and timeout overrides.
pub(crate) fn parse_endpoints(cfg: &Configuration) -> Result<Vec<RedisEndpoint>, AddaxException> {
    let top_password = get_non_empty_string(cfg, "password")?;
    let top_auth = get_non_empty_string(cfg, "auth")?;
    let top_db = parse_optional_db_index(cfg)?;
    let (connect_timeout, read_timeout, write_timeout) = parse_timeouts(cfg)?;

    let mut endpoints = Vec::new();

    if let Some(conn_val) = cfg.get("connection").map_err(map_config_err)? {
        match conn_val {
            Value::Array(items) => {
                for item in items {
                    let sub = Configuration::from_value(item.clone());
                    let mut parsed = parse_single_connection(&sub)?;
                    endpoints.append(&mut parsed);
                }
            }
            Value::Object(_) => {
                let sub = Configuration::from_value(conn_val.clone());
                let mut parsed = parse_single_connection(&sub)?;
                endpoints.append(&mut parsed);
            }
            _ => {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "'connection' must be a JSON object or array of objects",
                ));
            }
        }
    } else {
        let mut parsed = parse_single_connection(cfg)?;
        endpoints.append(&mut parsed);
    }

    if endpoints.is_empty() {
        return Err(AddaxException::missing_config("connection / uri / host"));
    }

    for ep in &mut endpoints {
        if ep.password.is_none() {
            if let Some(pass) = &top_password {
                ep.password = Some(pass.clone());
            } else if let Some(auth) = &top_auth {
                let (u, p) = split_auth_credentials(auth);
                ep.username = u;
                ep.password = p;
            }
        }
        if ep.db_index == 0
            && let Some(db) = top_db
        {
            ep.db_index = db;
        }
        if let Some(ct) = connect_timeout {
            ep.connect_timeout = Some(ct);
        }
        if let Some(rt) = read_timeout {
            ep.read_timeout = Some(rt);
        }
        if let Some(wt) = write_timeout {
            ep.write_timeout = Some(wt);
        }
    }

    Ok(endpoints)
}

fn parse_single_connection(cfg: &Configuration) -> Result<Vec<RedisEndpoint>, AddaxException> {
    let local_password = get_non_empty_string(cfg, "password")?;
    let local_auth = get_non_empty_string(cfg, "auth")?;
    let local_db = parse_optional_db_index(cfg)?;
    let (ct, rt, wt) = parse_timeouts(cfg)?;

    let mut endpoints = Vec::new();

    if let Some(uri_val) = cfg.get("uri").map_err(map_config_err)? {
        match uri_val {
            Value::String(s) => {
                for piece in s.split(',') {
                    let trimmed = piece.trim();
                    if !trimmed.is_empty() {
                        endpoints.push(parse_redis_uri(trimmed)?);
                    }
                }
            }
            Value::Array(arr) => {
                for item in arr {
                    let Some(s) = item.as_str() else {
                        return Err(AddaxException::new(
                            ErrorCode::ConfigError,
                            "'uri' array elements must be strings",
                        ));
                    };
                    endpoints.push(parse_redis_uri(s)?);
                }
            }
            _ => {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "'uri' must be a string or array of strings",
                ));
            }
        }
    } else if let Some(host) = get_non_empty_string(cfg, "host")? {
        let port = match cfg.get_int("port").map_err(map_config_err)? {
            Some(p) => {
                u16::try_from(p).map_err(|_| AddaxException::illegal_config_value("port", p))?
            }
            None => DEFAULT_REDIS_PORT,
        };
        endpoints.push(RedisEndpoint::new(host, port));
    }

    for ep in &mut endpoints {
        if let Some(pass) = &local_password {
            ep.password = Some(pass.clone());
        } else if let Some(auth) = &local_auth {
            let (u, p) = split_auth_credentials(auth);
            ep.username = u;
            ep.password = p;
        }
        if let Some(db) = local_db {
            ep.db_index = db;
        }
        if let Some(t) = ct {
            ep.connect_timeout = Some(t);
        }
        if let Some(t) = rt {
            ep.read_timeout = Some(t);
        }
        if let Some(t) = wt {
            ep.write_timeout = Some(t);
        }
    }

    Ok(endpoints)
}

fn get_non_empty_string(cfg: &Configuration, key: &str) -> Result<Option<String>, AddaxException> {
    let val = cfg.get_string(key).map_err(map_config_err)?;
    Ok(val.filter(|s| !s.is_empty()))
}

fn parse_optional_db_index(cfg: &Configuration) -> Result<Option<u32>, AddaxException> {
    let raw = if let Some(v) = cfg.get_int("dbIndex").map_err(map_config_err)? {
        Some(v)
    } else {
        cfg.get_int("db").map_err(map_config_err)?
    };
    match raw {
        Some(v) => u32::try_from(v)
            .map(Some)
            .map_err(|_| AddaxException::illegal_config_value("dbIndex", v)),
        None => Ok(None),
    }
}

type TimeoutTriple = (Option<Duration>, Option<Duration>, Option<Duration>);

fn parse_timeouts(cfg: &Configuration) -> Result<TimeoutTriple, AddaxException> {
    let base_ms = cfg.get_long("timeout").map_err(map_config_err)?;
    let connect_ms = cfg
        .get_long("connectTimeoutMs")
        .map_err(map_config_err)?
        .or(base_ms);
    let read_ms = cfg
        .get_long("readTimeoutMs")
        .map_err(map_config_err)?
        .or(base_ms);
    let write_ms = cfg
        .get_long("writeTimeoutMs")
        .map_err(map_config_err)?
        .or(base_ms);

    let to_dur = |name: &str, v: Option<i64>| -> Result<Option<Duration>, AddaxException> {
        match v {
            None => Ok(None),
            Some(ms) if ms > 0 => Ok(Some(Duration::from_millis(ms as u64))),
            Some(ms) => Err(AddaxException::illegal_config_value(name, ms)),
        }
    };

    Ok((
        to_dur("connectTimeoutMs", connect_ms)?,
        to_dur("readTimeoutMs", read_ms)?,
        to_dur("writeTimeoutMs", write_ms)?,
    ))
}

/// Pure-Rust wildcard matcher supporting `*` (zero or more chars) and `?` (single char).
pub(crate) fn wildcard_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }

    pi == p.len()
}

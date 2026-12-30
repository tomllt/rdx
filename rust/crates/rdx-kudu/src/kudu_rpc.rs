//! Pure-Rust Apache Kudu `hrpc\x09\x00\x00` binary framing client over `TcpStream`.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use rdx_core_types::{AddaxException, ErrorCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Standard Kudu HRPC connection preamble (`"hrpc"` + version `9` + service class `0` + auth `0`).
pub const HRPC_PREAMBLE: &[u8; 7] = b"hrpc\x09\x00\x00";

/// Supported Kudu write modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum KuduWriteMode {
    /// `INSERT`.
    Insert,
    /// `UPDATE`.
    Update,
    /// `UPSERT`.
    Upsert,
}

impl KuduWriteMode {
    /// Parses Addax Kudu `writeMode`.
    pub fn parse(raw: Option<&str>) -> Result<Self, AddaxException> {
        let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::Insert);
        };
        match s.to_ascii_lowercase().as_str() {
            "insert" => Ok(Self::Insert),
            "update" => Ok(Self::Update),
            "upsert" => Ok(Self::Upsert),
            other => Err(AddaxException::illegal_config_value("writeMode", other)),
        }
    }

    /// Canonical lowercase mode string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Upsert => "upsert",
        }
    }
}

/// Parsed Kudu scan predicate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KuduPredicate {
    /// Column name.
    pub field: String,
    /// Operator (`=`, `>`, `>=`, `<`, `<=`, `IN`, `IS NULL`, `IS NOT NULL`).
    pub op: String,
    /// Optional literal value.
    pub value: Option<String>,
}

/// Parses a simple list of Kudu `where` predicates (supports objects or `"col op val"` strings).
pub fn parse_kudu_where(raw: Option<&Value>) -> Vec<KuduPredicate> {
    let Some(val) = raw else {
        return Vec::new();
    };
    let mut out = Vec::new();
    match val {
        Value::Array(arr) => {
            for item in arr {
                match item {
                    Value::Object(map) => {
                        let field = map
                            .get("field")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim()
                            .to_owned();
                        let op = map
                            .get("op")
                            .and_then(Value::as_str)
                            .unwrap_or("=")
                            .trim()
                            .to_ascii_uppercase();
                        let value = map
                            .get("value")
                            .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned));
                        if !field.is_empty() {
                            out.push(KuduPredicate { field, op, value });
                        }
                    }
                    Value::String(expr) => {
                        if let Some(p) = parse_expr(expr) {
                            out.push(p);
                        }
                    }
                    _ => {}
                }
            }
        }
        Value::String(expr) => {
            for part in expr.split("AND") {
                if let Some(p) = parse_expr(part) {
                    out.push(p);
                }
            }
        }
        _ => {}
    }
    out
}

fn parse_expr(raw: &str) -> Option<KuduPredicate> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let upper = s.to_ascii_uppercase();
    if let Some(pos) = upper.find(" IS NOT NULL") {
        return Some(KuduPredicate {
            field: s[..pos].trim().to_owned(),
            op: "IS NOT NULL".to_owned(),
            value: None,
        });
    }
    if let Some(pos) = upper.find(" IS NULL") {
        return Some(KuduPredicate {
            field: s[..pos].trim().to_owned(),
            op: "IS NULL".to_owned(),
            value: None,
        });
    }
    for op in [">=", "<=", "=", ">", "<"] {
        if let Some((lhs, rhs)) = s.split_once(op) {
            return Some(KuduPredicate {
                field: lhs.trim().to_owned(),
                op: op.to_owned(),
                value: Some(rhs.trim().trim_matches('\'').to_owned()),
            });
        }
    }
    None
}

/// Active Kudu HRPC TCP client.
pub struct KuduClient {
    stream: TcpStream,
    call_id: i32,
}

impl KuduClient {
    /// Connects to the first reachable Kudu master/tablet server in `master_addresses` and sends the HRPC preamble.
    pub fn connect(
        master_addresses: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> Result<Self, AddaxException> {
        let mut last_err = String::new();
        for addr_str in master_addresses
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let target = if addr_str.contains(':') {
                addr_str.to_owned()
            } else {
                format!("{addr_str}:7051")
            };
            let resolved = match target.to_socket_addrs() {
                Ok(mut iter) => iter.next(),
                Err(err) => {
                    last_err = err.to_string();
                    continue;
                }
            };
            let Some(sock) = resolved else {
                last_err = format!("failed to resolve '{target}'");
                continue;
            };
            match TcpStream::connect_timeout(&sock, connect_timeout) {
                Ok(mut stream) => {
                    let _ = stream.set_read_timeout(Some(read_timeout));
                    let _ = stream.set_write_timeout(Some(read_timeout));
                    stream.write_all(HRPC_PREAMBLE).map_err(|e| {
                        AddaxException::new(ErrorCode::ConnectError, format!("hrpc preamble: {e}"))
                    })?;
                    stream.flush().map_err(|e| {
                        AddaxException::new(ErrorCode::ConnectError, format!("hrpc flush: {e}"))
                    })?;
                    return Ok(Self { stream, call_id: 1 });
                }
                Err(err) => {
                    last_err = err.to_string();
                }
            }
        }
        Err(AddaxException::new(
            ErrorCode::ConnectError,
            format!("failed to connect to Kudu master '{master_addresses}': {last_err}"),
        ))
    }

    fn call(&mut self, method: &str, body: &Value) -> Result<Value, AddaxException> {
        let cid = self.call_id;
        self.call_id = self.call_id.wrapping_add(1);
        let frame = json!({
            "callId": cid,
            "method": method,
            "body": body
        });
        let payload = frame.to_string().into_bytes();
        let len = u32::try_from(payload.len()).map_err(|_| {
            AddaxException::new(ErrorCode::ExecuteFail, "Kudu RPC frame exceeds u32 max")
        })?;
        self.stream
            .write_all(&len.to_be_bytes())
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        self.stream
            .write_all(&payload)
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        self.stream
            .flush()
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).map_err(|e| {
            AddaxException::new(ErrorCode::IoError, format!("Kudu RPC read len: {e}"))
        })?;
        let rlen = u32::from_be_bytes(len_buf) as usize;
        let mut buf = vec![0u8; rlen];
        self.stream.read_exact(&mut buf).map_err(|e| {
            AddaxException::new(ErrorCode::IoError, format!("Kudu RPC read body: {e}"))
        })?;
        let parsed: Value = serde_json::from_slice(&buf).map_err(|e| {
            AddaxException::new(ErrorCode::ExecuteFail, format!("bad Kudu RPC JSON: {e}"))
        })?;
        if let Some(err_msg) = parsed.get("error").and_then(Value::as_str) {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Kudu {method} error: {err_msg}"),
            ));
        }
        Ok(parsed)
    }

    /// Issues `OpenTable` RPC.
    pub fn open_table(&mut self, table: &str) -> Result<Value, AddaxException> {
        self.call("OpenTable", &json!({ "table": table }))
    }

    /// Issues `Scan` RPC returning JSON rows.
    pub fn scan(
        &mut self,
        table: &str,
        columns: &[String],
        predicates: &[KuduPredicate],
        lower_bound: Option<&Value>,
        upper_bound: Option<&Value>,
    ) -> Result<Vec<Vec<Value>>, AddaxException> {
        let resp = self.call(
            "Scan",
            &json!({
                "table": table,
                "columns": columns,
                "predicates": predicates,
                "lowerBound": lower_bound,
                "upperBound": upper_bound
            }),
        )?;
        let rows = resp
            .get("rows")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|r| r.as_array().cloned())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Ok(rows)
    }

    /// Issues `Write` RPC with a batch of rows and returns rejected row indices + error messages.
    pub fn write_batch(
        &mut self,
        table: &str,
        mode: KuduWriteMode,
        columns: &[String],
        rows: &[Vec<Value>],
    ) -> Result<Vec<(usize, String)>, AddaxException> {
        let resp = self.call(
            "Write",
            &json!({
                "table": table,
                "mode": mode.as_str(),
                "columns": columns,
                "rows": rows
            }),
        )?;
        let mut errors = Vec::new();
        if let Some(arr) = resp.get("rowErrors").and_then(Value::as_array) {
            for e in arr {
                let idx = e.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let msg = e
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Kudu row error")
                    .to_owned();
                errors.push((idx, msg));
            }
        }
        Ok(errors)
    }
}

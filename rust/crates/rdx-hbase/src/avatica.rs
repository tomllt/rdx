//! Pure-Rust Apache Phoenix Query Server (Calcite Avatica JSON-over-HTTP) client.

use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use reqwest::blocking::Client;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::{Value, json};
use uuid_fallback::next_conn_id;

use crate::config_err_to_addax;

mod uuid_fallback {
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(1);

    pub fn next_conn_id() -> String {
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        format!("rdx-avatica-{id}")
    }
}

/// Decoded Avatica result frame.
#[derive(Debug, Clone)]
pub struct AvaticaFrame {
    /// Row values (each row is a JSON array of cell values).
    pub rows: Vec<Vec<Value>>,
    /// Whether this frame is the final batch.
    pub done: bool,
    /// Current row offset.
    pub offset: usize,
}

/// Resolves Phoenix Query Server HTTP endpoint from `queryServerAddress` or `jdbcUrl`.
pub fn resolve_phoenix_endpoint(config: &Configuration) -> Result<String, AddaxException> {
    if let Some(addr) = config
        .get_string("queryServerAddress")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().trim_end_matches('/').to_owned())
        .filter(|s| !s.is_empty())
    {
        if addr.starts_with("http://") || addr.starts_with("https://") {
            return Ok(addr);
        }
        return Ok(format!("http://{addr}"));
    }
    if let Some(jdbc) = config
        .get_string("jdbcUrl")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
    {
        if let Some(pos) = jdbc.find("url=") {
            let rest = &jdbc[pos + 4..];
            let end = rest.find(';').unwrap_or(rest.len());
            let ep = rest[..end].trim().trim_end_matches('/');
            if !ep.is_empty() {
                return Ok(ep.to_owned());
            }
        }
        if jdbc.starts_with("http://") || jdbc.starts_with("https://") {
            return Ok(jdbc.trim_end_matches('/').to_owned());
        }
    }
    Err(AddaxException::new(
        ErrorCode::RequiredValue,
        "Phoenix plugin requires 'queryServerAddress' or 'jdbcUrl'",
    ))
}

/// Blocking HTTP client speaking Calcite Avatica JSON protocol.
#[derive(Debug, Clone)]
pub struct AvaticaClient {
    endpoint: String,
    http: Client,
    connection_id: String,
}

impl AvaticaClient {
    /// Creates a new [`AvaticaClient`] targeting `endpoint`.
    pub fn new(endpoint: &str) -> Result<Self, AddaxException> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let http = Client::builder()
            .timeout(Duration::from_secs(60))
            .default_headers(headers)
            .build()
            .map_err(|e| AddaxException::new(ErrorCode::PluginInitError, e.to_string()))?;
        Ok(Self {
            endpoint: endpoint.trim().trim_end_matches('/').to_owned(),
            http,
            connection_id: next_conn_id(),
        })
    }

    fn post_rpc(&self, body: &Value) -> Result<Value, AddaxException> {
        let resp = self
            .http
            .post(&self.endpoint)
            .body(body.to_string())
            .send()
            .map_err(|e| AddaxException::new(ErrorCode::ConnectError, e.to_string()))?;
        let status = resp.status();
        let text = resp
            .text()
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        if status.as_u16() == 401 || status.as_u16() == 403 {
            return Err(AddaxException::new(ErrorCode::LoginError, text));
        }
        if !status.is_success() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Avatica HTTP {}: {text}", status.as_u16()),
            ));
        }
        let parsed: Value = serde_json::from_str(&text).map_err(|e| {
            AddaxException::new(ErrorCode::ExecuteFail, format!("bad Avatica JSON: {e}"))
        })?;
        if parsed.get("response").and_then(Value::as_str) == Some("error") {
            let msg = parsed
                .get("errorMessage")
                .and_then(Value::as_str)
                .unwrap_or("Avatica error");
            return Err(AddaxException::new(ErrorCode::ExecuteFail, msg));
        }
        Ok(parsed)
    }

    /// Sends `openConnection`.
    pub fn open_connection(&self) -> Result<(), AddaxException> {
        let _ = self.post_rpc(&json!({
            "request": "openConnection",
            "connectionId": self.connection_id
        }))?;
        Ok(())
    }

    /// Sends `createStatement` and returns `statementId`.
    pub fn create_statement(&self) -> Result<i64, AddaxException> {
        let resp = self.post_rpc(&json!({
            "request": "createStatement",
            "connectionId": self.connection_id
        }))?;
        resp.get("statementId")
            .and_then(Value::as_i64)
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    "Avatica createStatement missing statementId",
                )
            })
    }

    /// Sends `prepareAndExecute` and returns the first [`AvaticaFrame`] (if any).
    pub fn prepare_and_execute(
        &self,
        statement_id: i64,
        sql: &str,
        max_rows: usize,
    ) -> Result<Option<AvaticaFrame>, AddaxException> {
        let resp = self.post_rpc(&json!({
            "request": "prepareAndExecute",
            "connectionId": self.connection_id,
            "statementId": statement_id,
            "sql": sql,
            "maxRowsTotal": -1,
            "maxRowCount": max_rows
        }))?;
        let first_frame = resp
            .get("results")
            .and_then(Value::as_array)
            .and_then(|arr| arr.first())
            .and_then(|rs| rs.get("firstFrame"));
        Ok(first_frame.map(decode_frame))
    }

    /// Sends `fetch` to pull subsequent rows from an open statement.
    pub fn fetch(
        &self,
        statement_id: i64,
        offset: usize,
        frame_max_size: usize,
    ) -> Result<AvaticaFrame, AddaxException> {
        let resp = self.post_rpc(&json!({
            "request": "fetch",
            "connectionId": self.connection_id,
            "statementId": statement_id,
            "offset": offset,
            "fetchMaxRowCount": frame_max_size
        }))?;
        let frame = resp.get("frame").ok_or_else(|| {
            AddaxException::new(ErrorCode::ExecuteFail, "Avatica fetch missing frame")
        })?;
        Ok(decode_frame(frame))
    }

    /// Closes an open statement (best-effort).
    pub fn close_statement(&self, statement_id: i64) {
        let _ = self.post_rpc(&json!({
            "request": "closeStatement",
            "connectionId": self.connection_id,
            "statementId": statement_id
        }));
    }

    /// Closes the connection (best-effort).
    pub fn close_connection(&self) {
        let _ = self.post_rpc(&json!({
            "request": "closeConnection",
            "connectionId": self.connection_id
        }));
    }
}

fn decode_frame(val: &Value) -> AvaticaFrame {
    let offset = val.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
    let done = val.get("done").and_then(Value::as_bool).unwrap_or(true);
    let rows = val
        .get("rows")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|r| r.as_array().cloned())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    AvaticaFrame { rows, done, offset }
}

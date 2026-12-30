//! Pure-Rust HBase REST API (Stargate) scanner client.

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use rdx_core_types::{AddaxException, ErrorCode};
use reqwest::blocking::Client;
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::{Value, json};

/// Decoded HBase cell returned by Stargate REST JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StargateCell {
    /// Column name (`family:qualifier`).
    pub column: String,
    /// Optional cell timestamp in milliseconds.
    pub timestamp: Option<i64>,
    /// Raw cell value bytes.
    pub value: Vec<u8>,
}

/// Decoded HBase row returned by Stargate REST JSON.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StargateRow {
    /// Raw row key bytes.
    pub key: Vec<u8>,
    /// Cells belonging to this row.
    pub cells: Vec<StargateCell>,
}

/// Blocking HTTP client for HBase Stargate REST API.
#[derive(Debug, Clone)]
pub struct StargateClient {
    endpoint: String,
    http: Client,
}

impl StargateClient {
    /// Builds a new [`StargateClient`] pointing at `endpoint` (e.g. `http://127.0.0.1:8080`).
    pub fn new(endpoint: &str) -> Result<Self, AddaxException> {
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let http = Client::builder()
            .timeout(Duration::from_secs(60))
            .default_headers(headers)
            .build()
            .map_err(|e| AddaxException::new(ErrorCode::PluginInitError, e.to_string()))?;
        Ok(Self {
            endpoint: endpoint.trim().trim_end_matches('/').to_owned(),
            http,
        })
    }

    /// Creates a scanner via `PUT /<table>/scanner` and returns its Location URL.
    pub fn create_scanner(
        &self,
        table: &str,
        start_row: Option<&[u8]>,
        end_row: Option<&[u8]>,
        batch: i32,
        max_versions: Option<i32>,
    ) -> Result<String, AddaxException> {
        let mut body = json!({ "batch": batch.max(1) });
        if let Some(obj) = body.as_object_mut() {
            if let Some(sr) = start_row {
                obj.insert("startRow".to_owned(), Value::String(BASE64_STD.encode(sr)));
            }
            if let Some(er) = end_row {
                obj.insert("endRow".to_owned(), Value::String(BASE64_STD.encode(er)));
            }
            if let Some(mv) = max_versions {
                obj.insert("maxVersions".to_owned(), json!(mv.max(1)));
            }
        }
        let url = format!("{}/{table}/scanner", self.endpoint);
        let resp = self
            .http
            .put(&url)
            .body(body.to_string())
            .send()
            .map_err(|e| AddaxException::new(ErrorCode::ConnectError, e.to_string()))?;
        let status = resp.status();
        if !status.is_success() {
            let txt = resp.text().unwrap_or_default();
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "HBase Stargate create scanner HTTP {}: {txt}",
                    status.as_u16()
                ),
            ));
        }
        let loc = resp
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    "HBase Stargate create scanner response missing Location header",
                )
            })?;
        Ok(loc)
    }

    /// Fetches the next batch of rows from `scanner_url` (`GET`), returning empty vec on HTTP 204.
    pub fn next_batch(&self, scanner_url: &str) -> Result<Vec<StargateRow>, AddaxException> {
        let resp = self
            .http
            .get(scanner_url)
            .send()
            .map_err(|e| AddaxException::new(ErrorCode::ConnectError, e.to_string()))?;
        let status = resp.status();
        if status.as_u16() == 204 {
            return Ok(Vec::new());
        }
        let text = resp
            .text()
            .map_err(|e| AddaxException::new(ErrorCode::IoError, e.to_string()))?;
        if !status.is_success() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("HBase Stargate scan HTTP {}: {text}", status.as_u16()),
            ));
        }
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }
        parse_stargate_rows(&text)
    }

    /// Deletes a scanner (`DELETE`). Best-effort on error.
    pub fn delete_scanner(&self, scanner_url: &str) {
        let _ = self.http.delete(scanner_url).send();
    }
}

fn parse_stargate_rows(text: &str) -> Result<Vec<StargateRow>, AddaxException> {
    let val: Value = serde_json::from_str(text).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("invalid HBase Stargate JSON: {e}"),
        )
    })?;
    let mut rows = Vec::new();
    let Some(arr) = val.get("Row").and_then(Value::as_array) else {
        return Ok(rows);
    };
    for r in arr {
        let key_b64 = r.get("key").and_then(Value::as_str).unwrap_or("");
        let key = BASE64_STD.decode(key_b64).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("invalid base64 rowkey: {e}"),
            )
        })?;
        let mut cells = Vec::new();
        if let Some(cell_arr) = r.get("Cell").and_then(Value::as_array) {
            for c in cell_arr {
                let col_b64 = c.get("column").and_then(Value::as_str).unwrap_or("");
                let col_bytes = BASE64_STD.decode(col_b64).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("invalid base64 column: {e}"),
                    )
                })?;
                let column = String::from_utf8_lossy(&col_bytes).into_owned();
                let timestamp = c.get("timestamp").and_then(Value::as_i64);
                let val_b64 = c.get("$").and_then(Value::as_str).unwrap_or("");
                let value = BASE64_STD.decode(val_b64).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("invalid base64 cell value: {e}"),
                    )
                })?;
                cells.push(StargateCell {
                    column,
                    timestamp,
                    value,
                });
            }
        }
        rows.push(StargateRow { key, cells });
    }
    Ok(rows)
}

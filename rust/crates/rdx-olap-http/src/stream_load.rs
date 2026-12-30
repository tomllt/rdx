//! Shared HTTP Stream Load client, delimiter parser, and row serializers
//! for Apache Doris and StarRocks writers.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::Utc;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::StorageLogger;
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};
use url::Url;

use crate::element_err_to_addax;

const LOGGER_NAME: &str = "StreamLoadClient";

/// Supported Doris / StarRocks Stream Load payload formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StreamLoadFormat {
    /// Delimiter-separated text lines (`\N` for null).
    #[default]
    Csv,
    /// JSON array of objects (`strip_outer_array: true`).
    Json,
}

impl StreamLoadFormat {
    /// Parses a format string (`"csv"` or `"json"`, case-insensitive).
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConfigError`] if the format is not `"csv"` or `"json"`.
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        if raw.eq_ignore_ascii_case("csv") {
            Ok(Self::Csv)
        } else if raw.eq_ignore_ascii_case("json") {
            Ok(Self::Json)
        } else {
            Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("Unsupported Stream Load format '{raw}'; expected 'csv' or 'json'"),
            ))
        }
    }

    /// Returns the HTTP `format` header value (`"csv"` or `"json"`).
    #[must_use]
    pub const fn as_header_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Json => "json",
        }
    }
}

/// Parses a Doris/StarRocks delimiter specification into its actual runtime string.
///
/// Supports:
/// - Full hex escape strings such as `\x01`, `\X09`, `\x0102` (matching Java `DelimiterParser`)
/// - Standard escape sequences `\t`, `\n`, `\r`, `\\`
/// - Inline `\xNN` / `\XNN` hex escapes
/// - Plain single- or multi-character strings (e.g. `,`, `|`, `||`)
#[must_use]
pub fn parse_delimiter(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }

    // Fast path for pure hex-prefixed strings matching Java DelimiterParser (e.g. "\x01", "\x0102").
    if raw.len() >= 4
        && (raw.starts_with("\\x") || raw.starts_with("\\X"))
        && raw[2..].len().is_multiple_of(2)
        && raw[2..].bytes().all(|b| b.is_ascii_hexdigit())
    {
        let hex_part = &raw[2..];
        let mut out = String::with_capacity(hex_part.len() / 2);
        let mut idx = 0;
        while idx < hex_part.len() {
            if let Ok(byte) = u8::from_str_radix(&hex_part[idx..idx + 2], 16) {
                out.push(char::from(byte));
            }
            idx += 2;
        }
        return out;
    }

    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('\\') => out.push('\\'),
            Some(prefix @ ('x' | 'X')) => {
                let first = chars.peek().copied();
                if let Some(h1) = first
                    && h1.is_ascii_hexdigit()
                {
                    let _ = chars.next();
                    if let Some(h2) = chars.peek().copied()
                        && h2.is_ascii_hexdigit()
                    {
                        let _ = chars.next();
                        let hex = format!("{h1}{h2}");
                        if let Ok(byte) = u8::from_str_radix(&hex, 16) {
                            out.push(char::from(byte));
                            continue;
                        }
                    }
                    out.push('\\');
                    out.push(prefix);
                    out.push(h1);
                } else {
                    out.push('\\');
                    out.push(prefix);
                }
            }
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

/// Escapes ASCII control characters so a delimiter string is always a valid HTTP header value.
#[must_use]
pub(crate) fn escape_header_value(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || (c as u32) == 0x7F => {
                out.push_str(&format!("\\x{:02x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

/// Configuration for [`StreamLoadClient`].
#[derive(Debug, Clone)]
pub struct StreamLoadConfig {
    /// Frontend HTTP endpoints (`host:port` or `http(s)://host:port`).
    pub endpoints: Vec<String>,
    /// Target database name.
    pub database: String,
    /// Target table name.
    pub table: String,
    /// Basic auth username.
    pub username: String,
    /// Basic auth password.
    pub password: String,
    /// Payload serialization format (`Csv` or `Json`).
    pub format: StreamLoadFormat,
    /// Target column names (empty means omit `columns` header in CSV mode).
    pub columns: Vec<String>,
    /// Raw column separator specification (e.g. `"\t"`, `","`, `"\x01"`).
    pub column_separator: String,
    /// Raw line delimiter specification (e.g. `"\n"`, `"\r\n"`).
    pub line_delimiter: String,
    /// Whether to set `strip_outer_array: true` for JSON array payloads.
    pub strip_outer_array: bool,
    /// Prefix used to generate unique Stream Load labels.
    pub label_prefix: String,
    /// Extra `loadProps` headers forwarded on every Stream Load request.
    pub load_props: Vec<(String, String)>,
    /// Maximum retries on transient network errors (`ConnectError`).
    pub max_retries: usize,
    /// HTTP request timeout in seconds.
    pub timeout_secs: u64,
}

/// Parsed JSON response returned by Doris / StarRocks `/_stream_load`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct StreamLoadResponse {
    /// Transaction ID assigned by the FE.
    #[serde(rename = "TxnId", default)]
    pub txn_id: Option<i64>,
    /// Unique load label echoed back by the FE.
    #[serde(rename = "Label", default)]
    pub label: Option<String>,
    /// Load status (`"Success"`, `"Publish Timeout"`, `"Fail"`, etc.).
    #[serde(rename = "Status", default)]
    pub status: String,
    /// Diagnostic message from the FE/BE.
    #[serde(rename = "Message", default)]
    pub message: Option<String>,
    /// Total rows received.
    #[serde(rename = "NumberTotalRows", default)]
    pub number_total_rows: Option<u64>,
    /// Rows successfully loaded.
    #[serde(rename = "NumberLoadedRows", default)]
    pub number_loaded_rows: Option<u64>,
    /// Rows filtered out due to quality checks.
    #[serde(rename = "NumberFilteredRows", default)]
    pub number_filtered_rows: Option<u64>,
    /// Optional URL to inspect filtered-row errors.
    #[serde(rename = "ErrorURL", default)]
    pub error_url: Option<String>,
}

/// Blocking HTTP Stream Load client shared by Doris and StarRocks writers.
#[derive(Debug)]
pub struct StreamLoadClient {
    config: StreamLoadConfig,
    normalized_endpoints: Vec<String>,
    basic_auth_header: String,
    http: Client,
    endpoint_cursor: AtomicUsize,
    label_seq: AtomicU64,
}

impl StreamLoadClient {
    /// Validates `config` and constructs a reusable blocking HTTP client.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConfigError`] if endpoints, database, or table are invalid,
    /// or [`ErrorCode::ConnectError`] if the HTTP client cannot be initialized.
    pub fn new(config: StreamLoadConfig) -> Result<Self, AddaxException> {
        if config.endpoints.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "At least one Stream Load endpoint (loadUrl/endpoint) is required",
            ));
        }
        if config.database.trim().is_empty() {
            return Err(AddaxException::missing_config("database"));
        }
        if config.table.trim().is_empty() {
            return Err(AddaxException::missing_config("table"));
        }

        let mut normalized_endpoints = Vec::with_capacity(config.endpoints.len());
        for raw in &config.endpoints {
            normalized_endpoints.push(normalize_http_endpoint(raw)?);
        }

        let credentials = format!("{}:{}", config.username, config.password);
        let basic_auth_header = format!("Basic {}", BASE64_STANDARD.encode(credentials.as_bytes()));

        let timeout = Duration::from_secs(config.timeout_secs.max(1));
        let http = Client::builder().timeout(timeout).build().map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConnectError,
                format!("Failed to initialize Stream Load HTTP client: {err}"),
                err,
            )
        })?;

        Ok(Self {
            config,
            normalized_endpoints,
            basic_auth_header,
            http,
            endpoint_cursor: AtomicUsize::new(0),
            label_seq: AtomicU64::new(1),
        })
    }

    /// Returns the underlying [`StreamLoadConfig`].
    #[must_use]
    pub const fn config(&self) -> &StreamLoadConfig {
        &self.config
    }

    /// Generates a unique label for a Stream Load batch.
    #[must_use]
    pub fn next_label(&self) -> String {
        let ts = Utc::now().timestamp_millis();
        let seq = self.label_seq.fetch_add(1, Ordering::Relaxed);
        format!("{}{ts}_{seq}", self.config.label_prefix)
    }

    /// Joins serialized row strings into the final HTTP request body bytes.
    #[must_use]
    pub fn build_payload(&self, rows: &[String]) -> Vec<u8> {
        match self.config.format {
            StreamLoadFormat::Csv => {
                let line_delim = parse_delimiter(&self.config.line_delimiter);
                let total_len: usize = rows.iter().map(|r| r.len() + line_delim.len()).sum();
                let mut buf = Vec::with_capacity(total_len);
                for row in rows {
                    buf.extend_from_slice(row.as_bytes());
                    buf.extend_from_slice(line_delim.as_bytes());
                }
                buf
            }
            StreamLoadFormat::Json => {
                let total_len: usize = rows.iter().map(|r| r.len() + 1).sum::<usize>() + 2;
                let mut buf = Vec::with_capacity(total_len);
                buf.push(b'[');
                for (idx, row) in rows.iter().enumerate() {
                    if idx > 0 {
                        buf.push(b',');
                    }
                    buf.extend_from_slice(row.as_bytes());
                }
                buf.push(b']');
                buf
            }
        }
    }

    /// Sends a batch of serialized rows via `PUT /api/{db}/{table}/_stream_load`.
    ///
    /// Retries up to `max_retries` times on transient [`ErrorCode::ConnectError`],
    /// and fails closed immediately on [`ErrorCode::PermissionError`] (`401`/`403`)
    /// or [`ErrorCode::ExecuteFail`] (`Status == "Fail"` or non-2xx status).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on network, authentication, HTTP, or Stream Load failure.
    pub fn stream_load(
        &self,
        rows: &[String],
        logger: &dyn StorageLogger,
    ) -> Result<StreamLoadResponse, AddaxException> {
        if rows.is_empty() {
            return Ok(StreamLoadResponse {
                txn_id: None,
                label: None,
                status: "Success".to_owned(),
                message: Some("No rows to load".to_owned()),
                number_total_rows: Some(0),
                number_loaded_rows: Some(0),
                number_filtered_rows: Some(0),
                error_url: None,
            });
        }

        let payload = self.build_payload(rows);
        let label = self.next_label();
        let total_endpoints = self.normalized_endpoints.len();

        for attempt in 0..=self.config.max_retries {
            let idx = self.endpoint_cursor.fetch_add(1, Ordering::Relaxed) % total_endpoints;
            let endpoint = &self.normalized_endpoints[idx];
            match self.send_put(endpoint, &label, &payload) {
                Ok(resp) => {
                    logger.info(
                        LOGGER_NAME,
                        &format!(
                            "Stream Load succeeded for {}.{} label={} status={} rows={}",
                            self.config.database,
                            self.config.table,
                            label,
                            resp.status,
                            rows.len()
                        ),
                    );
                    return Ok(resp);
                }
                Err(err) => {
                    if err.error_code() == ErrorCode::ConnectError
                        && attempt < self.config.max_retries
                    {
                        logger.warn(
                            LOGGER_NAME,
                            &format!(
                                "Stream Load connection error on {endpoint} (attempt {}): {}",
                                attempt + 1,
                                err.message()
                            ),
                        );
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(AddaxException::new(
            ErrorCode::ConnectError,
            "Stream Load exhausted all retry attempts",
        ))
    }

    fn send_put(
        &self,
        endpoint: &str,
        label: &str,
        payload: &[u8],
    ) -> Result<StreamLoadResponse, AddaxException> {
        let target_url_str = format!(
            "{endpoint}/api/{}/{}/_stream_load",
            self.config.database, self.config.table
        );
        let target_url = Url::parse(&target_url_str).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConfigError,
                format!("Invalid Stream Load URL '{target_url_str}': {err}"),
                err,
            )
        })?;

        let headers = self.build_headers(label)?;
        let response = self
            .http
            .put(target_url)
            .headers(headers)
            .body(payload.to_vec())
            .send()
            .map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConnectError,
                    format!("Stream Load HTTP request failed for {endpoint}: {err}"),
                    err,
                )
            })?;

        let status = response.status();
        let body = response.text().map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConnectError,
                format!("Failed to read Stream Load response body: {err}"),
                err,
            )
        })?;

        if status.as_u16() == 401 || status.as_u16() == 403 {
            return Err(AddaxException::new(
                ErrorCode::PermissionError,
                format!("Stream Load authentication/authorization failed (HTTP {status}): {body}"),
            ));
        }

        if !status.is_success() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Stream Load failed with HTTP {status}: {body}"),
            ));
        }

        let parsed: StreamLoadResponse = serde_json::from_str(&body).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ExecuteFail,
                format!("Invalid Stream Load JSON response: {err}; raw body: {body}"),
                err,
            )
        })?;

        match parsed.status.as_str() {
            "Success" | "Publish Timeout" => Ok(parsed),
            other => {
                let msg = parsed.message.as_deref().unwrap_or("unknown error");
                let detail = parsed
                    .error_url
                    .as_deref()
                    .map_or_else(String::new, |u| format!(" (ErrorURL: {u})"));
                Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!(
                        "Stream Load failed with Status='{other}' for label '{label}': {msg}{detail}"
                    ),
                ))
            }
        }
    }

    fn build_headers(&self, label: &str) -> Result<HeaderMap, AddaxException> {
        let mut headers = HeaderMap::new();

        insert_header(&mut headers, "label", label)?;
        insert_header(&mut headers, "format", self.config.format.as_header_str())?;
        insert_header(&mut headers, "two_phase_commit", "false")?;

        match self.config.format {
            StreamLoadFormat::Csv => {
                let sep_hdr = escape_header_value(&self.config.column_separator);
                let line_hdr = escape_header_value(&self.config.line_delimiter);
                insert_header(&mut headers, "column_separator", &sep_hdr)?;
                insert_header(&mut headers, "line_delimiter", &line_hdr)?;
            }
            StreamLoadFormat::Json => {
                let strip = if self.config.strip_outer_array {
                    "true"
                } else {
                    "false"
                };
                insert_header(&mut headers, "strip_outer_array", strip)?;
            }
        }

        if !self.config.columns.is_empty() {
            let cols_header = self
                .config
                .columns
                .iter()
                .map(|c| {
                    let trimmed = c.trim().trim_matches('`');
                    format!("`{trimmed}`")
                })
                .collect::<Vec<_>>()
                .join(",");
            insert_header(&mut headers, "columns", &cols_header)?;
        }

        // Apply custom loadProps headers (explicit user props override defaults).
        for (key, value) in &self.config.load_props {
            if key.eq_ignore_ascii_case("expect") {
                // Intentionally omit `Expect: 100-continue` for HTTP/1.1 mock compatibility.
                continue;
            }
            let escaped = escape_header_value(value);
            insert_header(&mut headers, key, &escaped)?;
        }

        let auth_val = HeaderValue::from_str(&self.basic_auth_header).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConfigError,
                format!("Invalid Basic Authorization header: {err}"),
                err,
            )
        })?;
        headers.insert(AUTHORIZATION, auth_val);

        Ok(headers)
    }
}

fn insert_header(headers: &mut HeaderMap, key: &str, value: &str) -> Result<(), AddaxException> {
    let header_name = HeaderName::from_bytes(key.as_bytes()).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ConfigError,
            format!("Invalid Stream Load header name '{key}': {err}"),
            err,
        )
    })?;
    let header_val = HeaderValue::from_str(value).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ConfigError,
            format!("Invalid Stream Load header value for '{key}': {err}"),
            err,
        )
    })?;
    headers.insert(header_name, header_val);
    Ok(())
}

/// Normalizes a host endpoint string (accepting `host:port`, `http://host:port`, or `https://host:port`).
pub(crate) fn normalize_http_endpoint(raw: &str) -> Result<String, AddaxException> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Endpoint URL must not be empty",
        ));
    }
    let with_scheme = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_owned()
    } else {
        if !trimmed.contains(':') {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("Invalid endpoint '{raw}': expected 'host:port' or 'http(s)://host:port'"),
            ));
        }
        format!("http://{trimmed}")
    };

    let parsed = Url::parse(&with_scheme).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ConfigError,
            format!("Invalid endpoint URL '{raw}': {err}"),
            err,
        )
    })?;

    if parsed.host_str().is_none() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("Endpoint URL '{raw}' is missing a host"),
        ));
    }
    Ok(with_scheme)
}

/// Serializes a [`DefaultRecord`] into a Doris/StarRocks CSV row using `column_separator`.
///
/// Null cells are encoded as `\N` matching Addax `DorisCsvCodec` / `StarRocksCsvSerializer`.
/// Handles all 12 [`ColumnType`] variants exhaustively.
///
/// # Errors
///
/// Returns [`AddaxException`] if any column conversion fails.
pub fn serialize_csv_row(
    record: &DefaultRecord,
    column_separator: &str,
) -> Result<String, AddaxException> {
    let sep = parse_delimiter(column_separator);
    let col_count = record.column_number();
    let mut out = String::new();
    for idx in 0..col_count {
        if idx > 0 {
            out.push_str(&sep);
        }
        match record.get_column(idx) {
            None => out.push_str("\\N"),
            Some(col) => out.push_str(&column_to_csv_field(col)?),
        }
    }
    Ok(out)
}

/// Serializes a [`DefaultRecord`] into a Doris/StarRocks JSON object string keyed by `columns`.
///
/// Handles all 12 [`ColumnType`] variants exhaustively.
///
/// # Errors
///
/// Returns [`AddaxException`] if `columns` is empty, if the record column count does not match
/// `columns.len()`, or if any column conversion fails.
pub fn serialize_json_row(
    record: &DefaultRecord,
    columns: &[String],
) -> Result<String, AddaxException> {
    if columns.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "JSON Stream Load serialization requires explicit column names",
        ));
    }
    if record.column_number() != columns.len() {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "Record column count ({}) does not match configured column count ({})",
                record.column_number(),
                columns.len()
            ),
        ));
    }

    let mut map = Map::with_capacity(columns.len());
    for (idx, name) in columns.iter().enumerate() {
        let key = name.trim().trim_matches('`').to_owned();
        let val = match record.get_column(idx) {
            None => Value::Null,
            Some(col) => column_to_json_value(col)?,
        };
        map.insert(key, val);
    }

    serde_json::to_string(&Value::Object(map)).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ExecuteFail,
            format!("Failed to serialize record to JSON: {err}"),
            err,
        )
    })
}

fn column_to_csv_field(col: &Column) -> Result<String, AddaxException> {
    if col.is_null() {
        return Ok("\\N".to_owned());
    }
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok("\\N".to_owned()),
        ColumnType::Bool => match col.as_boolean().map_err(element_err_to_addax)? {
            Some(true) => Ok("1".to_owned()),
            Some(false) => Ok("0".to_owned()),
            None => Ok("\\N".to_owned()),
        },
        ColumnType::Int | ColumnType::Long => Ok(col
            .as_string()
            .map_err(element_err_to_addax)?
            .unwrap_or_else(|| "\\N".to_owned())),
        ColumnType::Double => Ok(col
            .as_string()
            .map_err(element_err_to_addax)?
            .unwrap_or_else(|| "\\N".to_owned())),
        ColumnType::Bytes => {
            let bytes = col
                .as_bytes()
                .map_err(element_err_to_addax)?
                .unwrap_or_default();
            Ok(BASE64_STANDARD.encode(bytes))
        }
        ColumnType::String
        | ColumnType::Date
        | ColumnType::Timestamp
        | ColumnType::Array
        | ColumnType::JavaObject => Ok(col
            .as_string()
            .map_err(element_err_to_addax)?
            .unwrap_or_else(|| "\\N".to_owned())),
    }
}

fn column_to_json_value(col: &Column) -> Result<Value, AddaxException> {
    if col.is_null() {
        return Ok(Value::Null);
    }
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok(Value::Null),
        ColumnType::Bool => Ok(col
            .as_boolean()
            .map_err(element_err_to_addax)?
            .map_or(Value::Null, Value::Bool)),
        ColumnType::Int | ColumnType::Long => match col.as_long() {
            Ok(Some(v)) => Ok(Value::Number(Number::from(v))),
            Ok(None) => Ok(Value::Null),
            Err(_) => Ok(col
                .as_string()
                .map_err(element_err_to_addax)?
                .map_or(Value::Null, Value::String)),
        },
        ColumnType::Double => {
            let raw_str = col.as_string().map_err(element_err_to_addax)?;
            match col.as_double() {
                Ok(Some(v)) => Ok(Number::from_f64(v)
                    .map_or_else(|| raw_str.map_or(Value::Null, Value::String), Value::Number)),
                Ok(None) => Ok(Value::Null),
                Err(_) => Ok(raw_str.map_or(Value::Null, Value::String)),
            }
        }
        ColumnType::Bytes => {
            let bytes = col
                .as_bytes()
                .map_err(element_err_to_addax)?
                .unwrap_or_default();
            Ok(Value::String(BASE64_STANDARD.encode(bytes)))
        }
        ColumnType::String
        | ColumnType::Date
        | ColumnType::Timestamp
        | ColumnType::Array
        | ColumnType::JavaObject => Ok(col
            .as_string()
            .map_err(element_err_to_addax)?
            .map_or(Value::Null, Value::String)),
    }
}

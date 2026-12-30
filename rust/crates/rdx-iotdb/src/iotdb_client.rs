//! Pure-Rust Apache IoTDB REST API v2 HTTP client (`reqwest` + `rustls-tls`).

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use chrono::{DateTime, NaiveDateTime};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use url::Url;

use crate::{config_err_to_addax, extract_conn_string_list, extract_connection_value};

/// Default Apache IoTDB REST API v2 HTTP port.
pub const DEFAULT_IOTDB_REST_PORT: u16 = 18080;

/// Supported Apache IoTDB SQL dialects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IotdbDialect {
    /// Tree model (`root.sg.device`).
    Tree,
    /// Table model (IoTDB 2.x relational tables).
    Table,
}

impl IotdbDialect {
    /// Parses `sqlDialect` (defaulting to `tree`).
    pub fn parse(raw: Option<&str>) -> Result<Self, AddaxException> {
        let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::Tree);
        };
        match s.to_ascii_lowercase().as_str() {
            "tree" => Ok(Self::Tree),
            "table" => Ok(Self::Table),
            other => Err(AddaxException::illegal_config_value("sqlDialect", other)),
        }
    }

    /// Canonical lowercase dialect string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tree => "tree",
            Self::Table => "table",
        }
    }
}

/// Connection configuration for [`IotdbClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IotdbConfig {
    /// Base HTTP endpoint, e.g. `http://127.0.0.1:18080`.
    pub endpoint: String,
    /// Optional Basic Auth username.
    pub username: Option<String>,
    /// Optional Basic Auth password.
    pub password: String,
    /// Request timeout in milliseconds.
    pub timeout_ms: u64,
}

impl IotdbConfig {
    /// Resolves IoTDB REST configuration from plugin [`Configuration`].
    pub fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let endpoint = resolve_endpoint(config)?;
        let username = config
            .get_string("username")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let password = config
            .get_string("password")
            .map_err(config_err_to_addax)?
            .unwrap_or_default();
        let timeout_ms = match config.get_long("timeoutMs").map_err(config_err_to_addax)? {
            Some(v) if v <= 0 => return Err(AddaxException::illegal_config_value("timeoutMs", v)),
            Some(v) => u64::try_from(v).unwrap_or(60_000),
            None => 60_000,
        };
        Ok(Self {
            endpoint,
            username,
            password,
            timeout_ms,
        })
    }
}

/// Resolves the IoTDB REST base URL from `endpoint`, `host`/`port`, or `jdbcUrl`.
pub fn resolve_endpoint(config: &Configuration) -> Result<String, AddaxException> {
    if let Some(ep) = config
        .get_string("endpoint")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().trim_end_matches('/').to_owned())
        .filter(|s| !s.is_empty())
    {
        return Ok(ep);
    }

    let conn = extract_connection_value(config)?;
    let jdbc = extract_conn_string_list(conn, "jdbcUrl")
        .into_iter()
        .next()
        .or_else(|| {
            config
                .get_string("jdbcUrl")
                .ok()
                .flatten()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        });

    if let Some(jdbc_url) = jdbc {
        let stripped = jdbc_url
            .strip_prefix("jdbc:iotdb://")
            .or_else(|| jdbc_url.strip_prefix("JDBC:IOTDB://"))
            .unwrap_or(&jdbc_url);
        let candidate = if stripped.starts_with("http://") || stripped.starts_with("https://") {
            stripped.to_owned()
        } else {
            format!("http://{stripped}")
        };
        let parsed = Url::parse(&candidate).map_err(|err| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("invalid IoTDB jdbcUrl '{jdbc_url}': {err}"),
            )
        })?;
        let host = parsed.host_str().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("IoTDB jdbcUrl '{jdbc_url}' is missing host"),
            )
        })?;
        let port = match parsed.port() {
            Some(6667) | None => DEFAULT_IOTDB_REST_PORT,
            Some(p) => p,
        };
        let scheme = if parsed.scheme() == "https" {
            "https"
        } else {
            "http"
        };
        return Ok(format!("{scheme}://{host}:{port}"));
    }

    if let Some(host) = config
        .get_string("host")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
    {
        let port = config
            .get_int_or("port", i32::from(DEFAULT_IOTDB_REST_PORT))
            .map_err(config_err_to_addax)?;
        if !(1..=65535).contains(&port) {
            return Err(AddaxException::illegal_config_value("port", port));
        }
        return Ok(format!("http://{host}:{port}"));
    }

    Err(AddaxException::new(
        ErrorCode::RequiredValue,
        "IoTDB requires 'endpoint', 'connection.jdbcUrl', or 'host'",
    ))
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Decoded IoTDB REST v2 query result.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IotdbQueryResult {
    /// Column expressions (tree mode) or names.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub expressions: Vec<String>,
    /// Column names (table mode).
    #[serde(
        rename = "column_names",
        alias = "columnNames",
        default,
        deserialize_with = "deserialize_null_default"
    )]
    pub column_names: Vec<String>,
    /// Optional timestamps array (tree mode).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub timestamps: Vec<i64>,
    /// Columnar values (`values[col_idx][row_idx]`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub values: Vec<Vec<Value>>,
    /// Optional IoTDB status code.
    #[serde(default)]
    pub code: Option<i64>,
    /// Optional IoTDB message.
    #[serde(default)]
    pub message: Option<String>,
}

/// Payload for `POST /rest/v2/insertTablet`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IotdbTabletPayload {
    /// Target device path (e.g. `root.sg.d1`).
    pub device: String,
    /// Timestamps in milliseconds.
    pub timestamps: Vec<i64>,
    /// Measurement names.
    pub measurements: Vec<String>,
    /// TSDataType names (`BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `TEXT`, `STRING`, `TIMESTAMP`).
    #[serde(rename = "data_types")]
    pub data_types: Vec<String>,
    /// Columnar values (`values[col_idx][row_idx]`).
    pub values: Vec<Vec<Value>>,
    /// Whether the tablet targets an aligned timeseries.
    #[serde(rename = "is_aligned")]
    pub is_aligned: bool,
}

/// Blocking HTTP client for IoTDB REST API v2.
#[derive(Debug, Clone)]
pub struct IotdbClient {
    config: IotdbConfig,
    http: Client,
}

impl IotdbClient {
    /// Creates a new [`IotdbClient`] from [`IotdbConfig`].
    pub fn new(config: IotdbConfig) -> Result<Self, AddaxException> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        if let Some(ref user) = config.username {
            let token = BASE64_STD.encode(format!("{user}:{}", config.password));
            let val = HeaderValue::from_str(&format!("Basic {token}")).map_err(|err| {
                AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("invalid auth header: {err}"),
                )
            })?;
            headers.insert(AUTHORIZATION, val);
        }
        let http = Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms))
            .default_headers(headers)
            .build()
            .map_err(|err| {
                AddaxException::new(
                    ErrorCode::PluginInitError,
                    format!("failed to build IoTDB HTTP client: {err}"),
                )
            })?;
        Ok(Self { config, http })
    }

    fn post_json(&self, path: &str, body: &Value) -> Result<Value, AddaxException> {
        let url = format!("{}{path}", self.config.endpoint);
        let payload = serde_json::to_string(body).map_err(|err| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("failed to serialize IoTDB request: {err}"),
            )
        })?;
        let resp = self.http.post(&url).body(payload).send().map_err(|err| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("IoTDB request to {url} failed: {err}"),
            )
        })?;
        let status = resp.status();
        let text = resp.text().map_err(|err| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("failed to read IoTDB response from {url}: {err}"),
            )
        })?;
        if status.as_u16() == 401 || status.as_u16() == 403 {
            return Err(AddaxException::new(
                ErrorCode::LoginError,
                format!("IoTDB auth failed (HTTP {}): {text}", status.as_u16()),
            ));
        }
        if !status.is_success() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("IoTDB HTTP error {}: {text}", status.as_u16()),
            ));
        }
        if text.trim().is_empty() {
            return Ok(json!({"code": 200}));
        }
        let parsed: Value = serde_json::from_str(&text).map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("invalid JSON from IoTDB {url}: {err} (body: {text})"),
            )
        })?;
        if let Some(code) = parsed.get("code").and_then(Value::as_i64)
            && code >= 300
        {
            let msg = parsed
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown IoTDB error");
            let err_code = if code == 401 || code == 403 {
                ErrorCode::LoginError
            } else {
                ErrorCode::ExecuteFail
            };
            return Err(AddaxException::new(
                err_code,
                format!("IoTDB error code {code}: {msg}"),
            ));
        }
        Ok(parsed)
    }

    /// Executes `POST /rest/v2/query`.
    pub fn query(&self, sql: &str) -> Result<IotdbQueryResult, AddaxException> {
        let val = self.post_json("/rest/v2/query", &json!({ "sql": sql }))?;
        serde_json::from_value(val).map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("failed to decode IoTDB query result: {err}"),
            )
        })
    }

    /// Executes `POST /rest/v2/nonQuery`.
    pub fn non_query(&self, sql: &str) -> Result<(), AddaxException> {
        let _ = self.post_json("/rest/v2/nonQuery", &json!({ "sql": sql }))?;
        Ok(())
    }

    /// Executes `POST /rest/v2/insertTablet`.
    pub fn insert_tablet(&self, tablet: &IotdbTabletPayload) -> Result<(), AddaxException> {
        let body = serde_json::to_value(tablet).map_err(|err| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("failed to serialize IoTDB tablet: {err}"),
            )
        })?;
        let _ = self.post_json("/rest/v2/insertTablet", &body)?;
        Ok(())
    }
}

/// Parses a split interval like `1d`, `6h`, `30m`, `10s`, or `500ms` into milliseconds.
pub fn parse_split_interval_ms(raw: &str) -> Result<i64, AddaxException> {
    let s = raw.trim().to_ascii_lowercase();
    if s.is_empty() {
        return Err(AddaxException::illegal_config_value("splitInterval", raw));
    }
    let (num_str, unit_ms): (&str, i64) = if let Some(v) = s.strip_suffix("ms") {
        (v, 1)
    } else if let Some(v) = s.strip_suffix('s') {
        (v, 1_000)
    } else if let Some(v) = s.strip_suffix('m') {
        (v, 60_000)
    } else if let Some(v) = s.strip_suffix('h') {
        (v, 3_600_000)
    } else if let Some(v) = s.strip_suffix('d') {
        (v, 86_400_000)
    } else {
        return Err(AddaxException::illegal_config_value("splitInterval", raw));
    };
    let num: i64 = num_str
        .trim()
        .parse()
        .map_err(|_| AddaxException::illegal_config_value("splitInterval", raw))?;
    if num <= 0 {
        return Err(AddaxException::illegal_config_value("splitInterval", raw));
    }
    num.checked_mul(unit_ms)
        .ok_or_else(|| AddaxException::illegal_config_value("splitInterval", raw))
}

/// Parses an IoTDB datetime string or epoch millis into Unix epoch milliseconds.
pub fn parse_datetime_ms(raw: &str) -> Result<i64, AddaxException> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(AddaxException::illegal_config_value("datetime", raw));
    }
    if let Ok(ms) = s.parse::<i64>() {
        return Ok(ms);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp_millis());
    }
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(ndt.and_utc().timestamp_millis());
        }
    }
    if let Ok(nd) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        && let Some(ndt) = nd.and_hms_opt(0, 0, 0)
    {
        return Ok(ndt.and_utc().timestamp_millis());
    }
    Err(AddaxException::illegal_config_value("datetime", raw))
}

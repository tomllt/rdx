//! Explicit DuckDB execution transports (HTTP SQL endpoint and local `duckdb` CLI bridge).

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use chrono::DateTime;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::{Map, Value};

use crate::{
    config_err_to_addax, element_err_to_addax, extract_conn_string_list, extract_connection_value,
};

/// Resolved DuckDB connection target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DuckDbTarget {
    /// DuckDB HTTP SQL endpoint (`http://...` or `https://...`).
    Http {
        /// Full HTTP endpoint URL.
        endpoint: String,
    },
    /// Local DuckDB database file path or `:memory:`.
    LocalFile {
        /// Database file path or `:memory:`.
        path: String,
    },
}

/// Resolves a [`DuckDbTarget`] from `endpoint`, `connection[0].jdbcUrl`, `connection.jdbcUrl`, or `jdbcUrl`.
pub fn parse_duckdb_target(config: &Configuration) -> Result<DuckDbTarget, AddaxException> {
    if let Some(ep) = config
        .get_string("endpoint")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
    {
        if ep.starts_with("http://") || ep.starts_with("https://") {
            return Ok(DuckDbTarget::Http { endpoint: ep });
        }
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("DuckDB endpoint must start with http:// or https://, got '{ep}'"),
        ));
    }

    let conn = extract_connection_value(config)?;
    let raw_url = extract_conn_string_list(conn, "jdbcUrl")
        .into_iter()
        .next()
        .or_else(|| {
            config
                .get_string("jdbcUrl")
                .ok()
                .flatten()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        })
        .ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RequiredValue,
                "DuckDB requires 'endpoint' or 'connection.jdbcUrl'",
            )
        })?;

    let lower = raw_url.to_ascii_lowercase();
    if let Some(rest) = lower
        .strip_prefix("jdbc:duckdb:")
        .map(|_| &raw_url["jdbc:duckdb:".len()..])
    {
        let trimmed = rest.trim();
        if trimmed.is_empty() || trimmed == ":memory:" {
            return Ok(DuckDbTarget::LocalFile {
                path: ":memory:".to_owned(),
            });
        }
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            return Ok(DuckDbTarget::Http {
                endpoint: trimmed.to_owned(),
            });
        }
        return Ok(DuckDbTarget::LocalFile {
            path: trimmed.to_owned(),
        });
    }

    if lower.starts_with("http://") || lower.starts_with("https://") {
        return Ok(DuckDbTarget::Http { endpoint: raw_url });
    }

    Err(AddaxException::new(
        ErrorCode::ConfigError,
        format!(
            "unsupported DuckDB jdbcUrl '{raw_url}'; expected jdbc:duckdb:<path> or http(s)://"
        ),
    ))
}

/// Resolves the `duckdb` CLI executable path without silent fallback.
pub fn find_duckdb_bin(config: &Configuration) -> Result<PathBuf, AddaxException> {
    if let Some(explicit) = config
        .get_string("duckdbBin")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
    {
        let p = PathBuf::from(&explicit);
        if p.is_file() {
            return Ok(p);
        }
        return Err(AddaxException::new(
            ErrorCode::PluginInitError,
            format!("configured duckdbBin '{explicit}' does not exist or is not a file"),
        ));
    }

    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join("duckdb");
            if candidate.is_file() {
                return Ok(candidate);
            }
            #[cfg(windows)]
            {
                let exe = dir.join("duckdb.exe");
                if exe.is_file() {
                    return Ok(exe);
                }
            }
        }
    }

    Err(AddaxException::new(
        ErrorCode::PluginInitError,
        "duckdb CLI binary not found on PATH (configure 'duckdbBin' or use an HTTP SQL 'endpoint')",
    ))
}

/// Active DuckDB execution session backed by either HTTP SQL or local `duckdb` CLI.
#[derive(Debug, Clone)]
pub struct DuckDbSession {
    transport: SessionTransport,
}

#[derive(Debug, Clone)]
enum SessionTransport {
    Http { endpoint: String, client: Client },
    Cli { bin: PathBuf, db_path: String },
}

impl DuckDbSession {
    /// Opens a [`DuckDbSession`] from plugin [`Configuration`].
    pub fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let target = parse_duckdb_target(config)?;
        match target {
            DuckDbTarget::Http { endpoint } => {
                let timeout_ms = match config.get_long("timeoutMs").map_err(config_err_to_addax)? {
                    Some(v) if v <= 0 => {
                        return Err(AddaxException::illegal_config_value("timeoutMs", v));
                    }
                    Some(v) => u64::try_from(v).unwrap_or(60_000),
                    None => 60_000,
                };
                let mut headers = HeaderMap::new();
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));
                let token = config
                    .get_string("token")
                    .map_err(config_err_to_addax)?
                    .or_else(|| config.get_string("accessToken").ok().flatten())
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty());
                if let Some(tok) = token {
                    let val = HeaderValue::from_str(&format!("Bearer {tok}")).map_err(|err| {
                        AddaxException::new(
                            ErrorCode::ConfigError,
                            format!("invalid Bearer token header: {err}"),
                        )
                    })?;
                    headers.insert(AUTHORIZATION, val);
                } else if let Some(user) = config
                    .get_string("username")
                    .map_err(config_err_to_addax)?
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
                {
                    let pass = config
                        .get_string("password")
                        .map_err(config_err_to_addax)?
                        .unwrap_or_default();
                    let encoded = BASE64_STD.encode(format!("{user}:{pass}"));
                    let val =
                        HeaderValue::from_str(&format!("Basic {encoded}")).map_err(|err| {
                            AddaxException::new(
                                ErrorCode::ConfigError,
                                format!("invalid Basic auth header: {err}"),
                            )
                        })?;
                    headers.insert(AUTHORIZATION, val);
                }
                let client = Client::builder()
                    .timeout(Duration::from_millis(timeout_ms))
                    .default_headers(headers)
                    .build()
                    .map_err(|err| {
                        AddaxException::new(
                            ErrorCode::PluginInitError,
                            format!("failed to build DuckDB HTTP client: {err}"),
                        )
                    })?;
                Ok(Self {
                    transport: SessionTransport::Http { endpoint, client },
                })
            }
            DuckDbTarget::LocalFile { path } => {
                let bin = find_duckdb_bin(config)?;
                Ok(Self {
                    transport: SessionTransport::Cli { bin, db_path: path },
                })
            }
        }
    }

    /// Executes a non-query SQL statement (`CREATE`, `INSERT`, `DELETE`, etc.).
    pub fn execute_non_query(&self, sql: &str) -> Result<(), AddaxException> {
        match &self.transport {
            SessionTransport::Http { endpoint, client } => {
                let _ = http_post_sql(client, endpoint, sql)?;
                Ok(())
            }
            SessionTransport::Cli { bin, db_path } => {
                let _ = run_duckdb_cli(bin, db_path, false, sql)?;
                Ok(())
            }
        }
    }

    /// Executes a query and decodes returned rows into [`DefaultRecord`]s.
    pub fn execute_query(
        &self,
        sql: &str,
        expected_columns: &[String],
    ) -> Result<Vec<DefaultRecord>, AddaxException> {
        let raw = match &self.transport {
            SessionTransport::Http { endpoint, client } => http_post_sql(client, endpoint, sql)?,
            SessionTransport::Cli { bin, db_path } => run_duckdb_cli(bin, db_path, true, sql)?,
        };
        if raw.trim().is_empty() {
            return Ok(Vec::new());
        }
        decode_json_rows(&raw, expected_columns)
    }
}

fn http_post_sql(client: &Client, endpoint: &str, sql: &str) -> Result<String, AddaxException> {
    let resp = client
        .post(endpoint)
        .body(sql.to_owned())
        .send()
        .map_err(|err| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("DuckDB HTTP request to {endpoint} failed: {err}"),
            )
        })?;
    let status = resp.status();
    let text = resp.text().map_err(|err| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("failed to read DuckDB HTTP response: {err}"),
        )
    })?;
    if status.as_u16() == 401 || status.as_u16() == 403 {
        return Err(AddaxException::new(
            ErrorCode::LoginError,
            format!("DuckDB auth failed (HTTP {}): {text}", status.as_u16()),
        ));
    }
    if !status.is_success() {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("DuckDB HTTP error {}: {text}", status.as_u16()),
        ));
    }
    Ok(text)
}

fn run_duckdb_cli(
    bin: &Path,
    db_path: &str,
    json_output: bool,
    sql: &str,
) -> Result<String, AddaxException> {
    let mut cmd = Command::new(bin);
    cmd.arg(db_path);
    if json_output {
        cmd.arg("-json");
    }
    cmd.arg("-c").arg(sql);
    let output = cmd.output().map_err(|err| {
        let code = if err.kind() == ErrorKind::NotFound {
            ErrorCode::PluginInitError
        } else {
            ErrorCode::ExecuteFail
        };
        AddaxException::new(
            code,
            format!("failed to execute duckdb CLI '{}': {err}", bin.display()),
        )
    })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("duckdb CLI exited with {}: {stderr}", output.status),
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn decode_json_rows(
    raw: &str,
    expected_columns: &[String],
) -> Result<Vec<DefaultRecord>, AddaxException> {
    let parsed: Value = serde_json::from_str(raw).map_err(|err| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("failed to parse DuckDB JSON output: {err}"),
        )
    })?;
    let mut records = Vec::new();
    match parsed {
        Value::Array(rows) => {
            for row in rows {
                if let Value::Object(map) = row {
                    records.push(object_row_to_record(&map, expected_columns));
                }
            }
        }
        Value::Object(obj) => {
            if let Some(Value::Array(data)) = obj.get("data") {
                for row in data {
                    match row {
                        Value::Object(map) => {
                            records.push(object_row_to_record(map, expected_columns));
                        }
                        Value::Array(arr) => {
                            let mut rec = DefaultRecord::new();
                            for v in arr {
                                rec.add_column(json_value_to_column(v));
                            }
                            records.push(rec);
                        }
                        _ => {}
                    }
                }
            } else if let Some(Value::Array(rows)) = obj.get("rows") {
                for row in rows {
                    if let Value::Array(arr) = row {
                        let mut rec = DefaultRecord::new();
                        for v in arr {
                            rec.add_column(json_value_to_column(v));
                        }
                        records.push(rec);
                    } else if let Value::Object(map) = row {
                        records.push(object_row_to_record(map, expected_columns));
                    }
                }
            }
        }
        _ => {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "unexpected DuckDB JSON response shape (expected array or object with data/rows)",
            ));
        }
    }
    Ok(records)
}

fn object_row_to_record(map: &Map<String, Value>, expected_columns: &[String]) -> DefaultRecord {
    let mut rec = DefaultRecord::new();
    let wildcard =
        expected_columns.is_empty() || (expected_columns.len() == 1 && expected_columns[0] == "*");
    if wildcard {
        for v in map.values() {
            rec.add_column(json_value_to_column(v));
        }
    } else {
        for col in expected_columns {
            let v = map.get(col).unwrap_or(&Value::Null);
            rec.add_column(json_value_to_column(v));
        }
    }
    rec
}

/// Converts a JSON value from DuckDB into an Addax [`Column`].
#[must_use]
pub fn json_value_to_column(val: &Value) -> Column {
    match val {
        Value::Null => Column::from_string(None::<String>),
        Value::Bool(b) => Column::from_bool(Some(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Column::from_i64(Some(i))
            } else if let Some(f) = n.as_f64() {
                Column::from_f64(Some(f))
                    .unwrap_or_else(|_| Column::from_string(Some(f.to_string())))
            } else {
                Column::from_string(Some(n.to_string()))
            }
        }
        Value::String(s) => Column::from_string(Some(s.clone())),
        other => Column::from_string(Some(other.to_string())),
    }
}

/// Quotes a DuckDB SQL identifier using double quotes (preserving `*` and qualified `a.b`).
#[must_use]
pub fn quote_duckdb_ident(ident: &str) -> String {
    let trimmed = ident.trim();
    if trimmed == "*" {
        return "*".to_owned();
    }
    trimmed
        .split('.')
        .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(".")
}

/// Formats an Addax [`Column`] as a DuckDB SQL literal (all 12 `ColumnType` variants).
pub fn format_duckdb_literal(col: &Column) -> Result<String, AddaxException> {
    if col.is_null() {
        return Ok("NULL".to_owned());
    }
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok("NULL".to_owned()),
        ColumnType::Int | ColumnType::Long => match col.as_long().map_err(element_err_to_addax)? {
            Some(v) => Ok(v.to_string()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Double => match col.as_double().map_err(element_err_to_addax)? {
            Some(v) if v.is_finite() => Ok(v.to_string()),
            Some(_) | None => Ok("NULL".to_owned()),
        },
        ColumnType::Bool => match col.as_boolean().map_err(element_err_to_addax)? {
            Some(b) => Ok(if b { "TRUE" } else { "FALSE" }.to_owned()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Bytes => match col.as_bytes().map_err(element_err_to_addax)? {
            Some(b) => {
                let escaped: String = b.iter().map(|byte| format!("\\x{byte:02X}")).collect();
                Ok(format!("'{escaped}'::BLOB"))
            }
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Timestamp => match col.as_timestamp().map_err(element_err_to_addax)? {
            Some(ts) => {
                let secs = ts.epoch_millis.div_euclid(1000);
                let text = DateTime::from_timestamp(secs, ts.nanos)
                    .map_or_else(|| ts.to_java_string(), |dt| dt.to_rfc3339());
                Ok(format!("TIMESTAMP '{}'", text.replace('\'', "''")))
            }
            None => Ok("NULL".to_owned()),
        },
        ColumnType::String | ColumnType::Date | ColumnType::Array | ColumnType::JavaObject => {
            match col.as_string().map_err(element_err_to_addax)? {
                Some(s) => Ok(format!("'{}'", s.replace('\'', "''"))),
                None => Ok("NULL".to_owned()),
            }
        }
    }
}

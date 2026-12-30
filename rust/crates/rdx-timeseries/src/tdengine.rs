//! Pure-Rust TDengine REST SQL client, Reader, and Writer.
//!
//! Ports Addax's `tdenginereader` and `tdenginewriter` plugins using TDengine's
//! HTTP REST API (`/rest/sql` and `/rest/sql/{db}`) over `reqwest` with `rustls-tls`.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::DateTime;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord, TimestampValue};
use rdx_storage::{RecordEmitter, RecordStream, StorageLogger, split_configs};
use reqwest::StatusCode;
use reqwest::blocking::Client;
use serde_json::Value;
use url::Url;

use crate::{config_err_to_addax, element_err_to_addax};

const DEFAULT_BATCH_SIZE: usize = 1000;
const READER_JOB_LOGGER: &str = "TDengineReader$Job";
const READER_TASK_LOGGER: &str = "TDengineReader$Task";
const WRITER_JOB_LOGGER: &str = "TDengineWriter$Job";
const WRITER_TASK_LOGGER: &str = "TDengineWriter$Task";

/// Column metadata returned by TDengine `/rest/sql`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TdengineColumnMeta {
    /// Column name.
    pub name: String,
    /// Normalized uppercase TDengine type name (e.g. `"TIMESTAMP"`, `"INT"`, `"DOUBLE"`, `"NCHAR"`).
    pub col_type: String,
    /// Optional byte/character length.
    pub length: Option<i64>,
}

/// Parsed response from TDengine `/rest/sql`.
#[derive(Debug, Clone, PartialEq)]
pub struct TdengineQueryResult {
    /// Column metadata for result rows.
    pub column_meta: Vec<TdengineColumnMeta>,
    /// Data rows in JSON representation.
    pub rows: Vec<Vec<Value>>,
    /// Reported row count / affected rows.
    pub rows_affected: usize,
}

/// Blocking HTTP client for TDengine's REST SQL interface (`/rest/sql` and `/rest/sql/{db}`).
#[derive(Debug, Clone)]
pub struct TdengineHttpClient {
    base_url: String,
    auth_header: String,
    database: Option<String>,
    client: Client,
}

impl TdengineHttpClient {
    /// Creates a new [`TdengineHttpClient`].
    ///
    /// Accepts either a direct HTTP endpoint (`http://host:6041`) or a TDengine JDBC URL
    /// (`jdbc:TAOS-RS://host:6041/db`, `jdbc:TAOS://host:6041/db`). When `database` is `None`
    /// and a JDBC URL includes a database path segment, that database name is extracted automatically.
    pub fn new(
        endpoint: impl Into<String>,
        username: impl Into<String>,
        password: impl Into<String>,
        database: Option<String>,
    ) -> Result<Self, AddaxException> {
        let raw_endpoint = endpoint.into();
        let (base_url, parsed_db) = parse_tdengine_endpoint(&raw_endpoint)?;
        let effective_db = database.filter(|db| !db.trim().is_empty()).or(parsed_db);

        let user = username.into();
        let pass = password.into();
        let token = BASE64_STANDARD.encode(format!("{user}:{pass}"));
        let auth_header = format!("Basic {token}");

        let client = Client::builder().no_proxy().build().map_err(|e| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("Failed to initialize HTTP client for TDengine: {e}"),
            )
        })?;

        Ok(Self {
            base_url,
            auth_header,
            database: effective_db,
            client,
        })
    }

    /// Returns the normalized HTTP base URL (without trailing slash).
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.base_url
    }

    /// Returns the configured target database, if any.
    #[must_use]
    pub fn database(&self) -> Option<&str> {
        self.database.as_deref()
    }

    /// Executes a SQL statement against TDengine `/rest/sql` (or `/rest/sql/{db}`).
    pub fn execute_sql(&self, sql: &str) -> Result<TdengineQueryResult, AddaxException> {
        let url_str = match self.database.as_deref() {
            Some(db) if !db.trim().is_empty() => {
                format!("{}/rest/sql/{}", self.base_url, db.trim())
            }
            _ => format!("{}/rest/sql", self.base_url),
        };
        let url = Url::parse(&url_str).map_err(|e| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Invalid TDengine REST URL [{url_str}]: {e}"),
            )
        })?;

        let response = self
            .client
            .post(url)
            .header("Authorization", &self.auth_header)
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(sql.to_owned())
            .send()
            .map_err(|e| {
                AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("Failed to connect to TDengine REST endpoint: {e}"),
                )
            })?;

        let status = response.status();
        let body = response.text().map_err(|e| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("Failed to read TDengine REST response body: {e}"),
            )
        })?;

        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(AddaxException::new(
                ErrorCode::PermissionError,
                format!("TDengine authentication/authorization failed ({status}): {body}"),
            ));
        }

        if !status.is_success() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("TDengine REST SQL failed with HTTP {status}: {body}"),
            ));
        }

        parse_tdengine_response(&body)
    }
}

/// Parses either an HTTP endpoint or a `jdbc:TAOS[-RS]://host:port[/db]` URL into
/// `(http_base_url, optional_database)`.
pub fn parse_tdengine_endpoint(raw: &str) -> Result<(String, Option<String>), AddaxException> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::missing_config("endpoint"));
    }

    let normalized = if let Some(rest) = trimmed
        .strip_prefix("jdbc:TAOS-RS://")
        .or_else(|| trimmed.strip_prefix("jdbc:taos-rs://"))
        .or_else(|| trimmed.strip_prefix("jdbc:TAOS://"))
        .or_else(|| trimmed.strip_prefix("jdbc:taos://"))
    {
        format!("http://{rest}")
    } else if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_owned()
    } else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "Unsupported TDengine endpoint/jdbcUrl [{trimmed}]; expected http(s):// or jdbc:TAOS[-RS]://"
            ),
        ));
    };

    let parsed = Url::parse(&normalized).map_err(|e| {
        AddaxException::new(
            ErrorCode::ConfigError,
            format!("Invalid TDengine URL [{trimmed}]: {e}"),
        )
    })?;

    let host = parsed.host_str().ok_or_else(|| {
        AddaxException::new(
            ErrorCode::ConfigError,
            format!("TDengine URL [{trimmed}] is missing a host"),
        )
    })?;

    let base_url = match parsed.port() {
        Some(port) => format!("{}://{host}:{port}", parsed.scheme()),
        None => format!("{}://{host}", parsed.scheme()),
    };

    let path_db = parsed
        .path()
        .trim_matches('/')
        .split('/')
        .next()
        .filter(|seg| !seg.is_empty() && *seg != "rest")
        .map(ToOwned::to_owned);

    Ok((base_url, path_db))
}

fn tdengine_type_id_to_name(id: i64) -> &'static str {
    match id {
        1 => "BOOL",
        2 => "TINYINT",
        3 => "SMALLINT",
        4 => "INT",
        5 => "BIGINT",
        6 => "FLOAT",
        7 => "DOUBLE",
        8 => "BINARY",
        9 => "TIMESTAMP",
        10 => "NCHAR",
        11 => "TINYINT UNSIGNED",
        12 => "SMALLINT UNSIGNED",
        13 => "INT UNSIGNED",
        14 => "BIGINT UNSIGNED",
        15 => "JSON",
        16 => "VARCHAR",
        _ => "VARCHAR",
    }
}

/// Parses TDengine REST SQL JSON responses in both 3.x (`{"code": 0, ...}`) and
/// 2.x (`{"status": "succ", ...}`) shapes, failing closed on non-zero `code` or error status.
pub fn parse_tdengine_response(body: &str) -> Result<TdengineQueryResult, AddaxException> {
    let json: Value = serde_json::from_str(body).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Invalid JSON response from TDengine REST API: {e}"),
        )
    })?;

    let Value::Object(obj) = json else {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "TDengine REST response must be a JSON object",
        ));
    };

    let desc = obj
        .get("desc")
        .and_then(Value::as_str)
        .unwrap_or("unknown TDengine error");

    let code_opt = obj.get("code").and_then(Value::as_i64);
    let status_opt = obj.get("status").and_then(Value::as_str);

    if let Some(code) = code_opt {
        if code != 0 {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("TDengine SQL error (code={code}): {desc}"),
            ));
        }
    } else if let Some(status) = status_opt {
        if !status.eq_ignore_ascii_case("succ") {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("TDengine SQL error (status={status}): {desc}"),
            ));
        }
    } else {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            "TDengine REST response missing both 'code' and 'status' fields",
        ));
    }

    let mut column_meta = Vec::new();
    if let Some(Value::Array(meta_arr)) = obj.get("column_meta") {
        for item in meta_arr {
            if let Value::Array(entry) = item {
                let name = entry
                    .first()
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let col_type = match entry.get(1) {
                    Some(Value::String(s)) => s.to_ascii_uppercase(),
                    Some(Value::Number(n)) => n
                        .as_i64()
                        .map_or("VARCHAR", tdengine_type_id_to_name)
                        .to_owned(),
                    _ => "VARCHAR".to_owned(),
                };
                let length = entry.get(2).and_then(Value::as_i64);
                column_meta.push(TdengineColumnMeta {
                    name,
                    col_type,
                    length,
                });
            }
        }
    } else if let Some(Value::Array(head_arr)) = obj.get("head") {
        for item in head_arr {
            let name = item.as_str().unwrap_or_default().to_owned();
            column_meta.push(TdengineColumnMeta {
                name,
                col_type: "VARCHAR".to_owned(),
                length: None,
            });
        }
    }

    let mut rows = Vec::new();
    if let Some(Value::Array(data_arr)) = obj.get("data") {
        for row_val in data_arr {
            if let Value::Array(cells) = row_val {
                rows.push(cells.clone());
            }
        }
    }

    let rows_affected = obj
        .get("rows")
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(rows.len());

    Ok(TdengineQueryResult {
        column_meta,
        rows,
        rows_affected,
    })
}

fn json_cell_to_column(
    cell: &Value,
    meta: Option<&TdengineColumnMeta>,
) -> Result<Column, AddaxException> {
    let col_type = meta.map_or("", |m| m.col_type.as_str());

    if cell.is_null() {
        return Ok(match col_type {
            "BOOL" => Column::null_bool(),
            "TINYINT" | "SMALLINT" | "INT" | "BIGINT" | "TINYINT UNSIGNED"
            | "SMALLINT UNSIGNED" | "INT UNSIGNED" | "BIGINT UNSIGNED" => Column::null_long(),
            "FLOAT" | "DOUBLE" => Column::null_double(),
            "TIMESTAMP" => Column::null_timestamp(),
            _ => Column::null_string(),
        });
    }

    match col_type {
        "BOOL" => match cell {
            Value::Bool(b) => Ok(Column::from_bool(Some(*b))),
            Value::Number(n) => Ok(Column::from_bool(Some(n.as_i64().unwrap_or(0) != 0))),
            Value::String(s) => Column::from_bool_str(Some(s)).map_err(element_err_to_addax),
            _ => Ok(Column::from_string(Some(cell.to_string()))),
        },
        "TINYINT" | "SMALLINT" | "INT" | "BIGINT" | "TINYINT UNSIGNED" | "SMALLINT UNSIGNED"
        | "INT UNSIGNED" | "BIGINT UNSIGNED" => match cell {
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Column::from_i64(Some(i)))
                } else {
                    Ok(Column::from_string(Some(n.to_string())))
                }
            }
            Value::String(s) => Column::from_long_str(Some(s)).map_err(element_err_to_addax),
            _ => Ok(Column::from_string(Some(cell.to_string()))),
        },
        "FLOAT" | "DOUBLE" => match cell {
            Value::Number(n) => {
                let f = n.as_f64().ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::ConvertNotSupport,
                        format!("Cannot represent TDengine numeric value [{n}] as f64"),
                    )
                })?;
                Column::from_f64(Some(f)).map_err(element_err_to_addax)
            }
            Value::String(s) => {
                let f = s.parse::<f64>().map_err(|e| {
                    AddaxException::new(
                        ErrorCode::ConvertNotSupport,
                        format!("Cannot parse TDengine float [{s}]: {e}"),
                    )
                })?;
                Column::from_f64(Some(f)).map_err(element_err_to_addax)
            }
            _ => Ok(Column::from_string(Some(cell.to_string()))),
        },
        "TIMESTAMP" => match cell {
            Value::Number(n) => {
                if let Some(ms) = n.as_i64() {
                    Ok(Column::from_timestamp_millis(ms))
                } else {
                    Ok(Column::from_string(Some(n.to_string())))
                }
            }
            Value::String(s) => {
                if let Ok(dt) = DateTime::parse_from_rfc3339(s.trim()) {
                    let ts = TimestampValue::from_seconds_nanos(
                        dt.timestamp(),
                        dt.timestamp_subsec_nanos(),
                    );
                    Ok(Column::from_timestamp(Some(ts)))
                } else if let Ok(ts) = TimestampValue::parse_java_str(s.trim()) {
                    Ok(Column::from_timestamp(Some(ts)))
                } else {
                    Ok(Column::from_string(Some(s.clone())))
                }
            }
            _ => Ok(Column::from_string(Some(cell.to_string()))),
        },
        _ => match cell {
            Value::String(s) => Ok(Column::from_string(Some(s.clone()))),
            Value::Bool(b) => Ok(Column::from_bool(Some(*b))),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Column::from_i64(Some(i)))
                } else if let Some(f) = n.as_f64() {
                    Column::from_f64(Some(f)).map_err(element_err_to_addax)
                } else {
                    Ok(Column::from_string(Some(n.to_string())))
                }
            }
            other => Ok(Column::from_string(Some(other.to_string()))),
        },
    }
}

/// Escapes a string literal for TDengine SQL (`\` -> `\\`, `'` -> `''`).
fn escape_sql_string(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 2);
    out.push('\'');
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("''"),
            '\0' => {}
            _ => out.push(ch),
        }
    }
    out.push('\'');
    out
}

/// Exhaustively formats any of the 12 [`ColumnType`] variants as a TDengine SQL literal.
pub fn format_sql_literal(column: &Column) -> Result<String, AddaxException> {
    if column.is_null() {
        return Ok("NULL".to_owned());
    }
    match column.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok("NULL".to_owned()),
        ColumnType::Int | ColumnType::Long => {
            match column.as_long().map_err(element_err_to_addax)? {
                Some(v) => Ok(v.to_string()),
                None => Ok("NULL".to_owned()),
            }
        }
        ColumnType::Double => match column.as_double().map_err(element_err_to_addax)? {
            Some(v) if v.is_finite() => Ok(v.to_string()),
            _ => Ok("NULL".to_owned()),
        },
        ColumnType::Bool => match column.as_boolean().map_err(element_err_to_addax)? {
            Some(true) => Ok("true".to_owned()),
            Some(false) => Ok("false".to_owned()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::String => match column.as_string().map_err(element_err_to_addax)? {
            Some(s) => Ok(escape_sql_string(&s)),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Date | ColumnType::Timestamp => {
            match column.as_string().map_err(element_err_to_addax)? {
                Some(s) => Ok(escape_sql_string(&s)),
                None => Ok("NULL".to_owned()),
            }
        }
        ColumnType::Bytes => match column.as_bytes().map_err(element_err_to_addax)? {
            Some(bytes) => Ok(escape_sql_string(&BASE64_STANDARD.encode(bytes))),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Array | ColumnType::JavaObject => {
            match column.as_string().map_err(element_err_to_addax)? {
                Some(s) => Ok(escape_sql_string(&s)),
                None => Ok("NULL".to_owned()),
            }
        }
    }
}

fn get_connection_subconfig(
    config: &Configuration,
) -> Result<Option<Configuration>, AddaxException> {
    let Some(raw) = config.get("connection").map_err(config_err_to_addax)? else {
        return Ok(None);
    };
    match raw {
        Value::Object(_) => Ok(Some(Configuration::from_value(raw.clone()))),
        Value::Array(arr) => Ok(arr.first().cloned().map(Configuration::from_value)),
        _ => Err(AddaxException::new(
            ErrorCode::ConfigError,
            "'connection' must be an object or array of objects",
        )),
    }
}

fn read_string_field(
    config: &Configuration,
    conn: Option<&Configuration>,
    key: &str,
) -> Result<Option<String>, AddaxException> {
    if let Some(c) = conn
        && let Some(val) = c.get(key).map_err(config_err_to_addax)?
    {
        match val {
            Value::String(s) if !s.trim().is_empty() => return Ok(Some(s.clone())),
            Value::Array(arr) => {
                if let Some(Value::String(s)) = arr.first()
                    && !s.trim().is_empty()
                {
                    return Ok(Some(s.clone()));
                }
            }
            _ => {}
        }
    }
    if let Some(val) = config.get(key).map_err(config_err_to_addax)? {
        match val {
            Value::String(s) if !s.trim().is_empty() => return Ok(Some(s.clone())),
            Value::Array(arr) => {
                if let Some(Value::String(s)) = arr.first()
                    && !s.trim().is_empty()
                {
                    return Ok(Some(s.clone()));
                }
            }
            _ => {}
        }
    }
    Ok(None)
}

fn read_string_list_field(
    config: &Configuration,
    conn: Option<&Configuration>,
    key: &str,
) -> Result<Vec<String>, AddaxException> {
    let raw = if let Some(c) = conn {
        match c.get(key).map_err(config_err_to_addax)? {
            Some(v) => Some(v),
            None => config.get(key).map_err(config_err_to_addax)?,
        }
    } else {
        config.get(key).map_err(config_err_to_addax)?
    };

    let Some(val) = raw else {
        return Ok(Vec::new());
    };
    match val {
        Value::String(s) => {
            if s.trim().is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![s.clone()])
            }
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                if let Value::String(s) = item
                    && !s.trim().is_empty()
                {
                    out.push(s.clone());
                } else {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        format!("Every item of '{key}' must be a non-blank string"),
                    ));
                }
            }
            Ok(out)
        }
        _ => Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("'{key}' must be a string or list of strings"),
        )),
    }
}

fn resolve_endpoint(
    config: &Configuration,
    conn: Option<&Configuration>,
) -> Result<String, AddaxException> {
    if let Some(ep) = read_string_field(config, conn, "endpoint")? {
        return Ok(ep);
    }
    if let Some(jdbc) = read_string_field(config, conn, "jdbcUrl")? {
        return Ok(jdbc);
    }
    Err(AddaxException::missing_config("endpoint / jdbcUrl"))
}

#[derive(Debug, Clone)]
struct TdengineReaderConfig {
    endpoint: String,
    username: String,
    password: String,
    database: Option<String>,
    tables: Vec<String>,
    columns: Vec<String>,
    where_clause: Option<String>,
    query_sqls: Vec<String>,
}

impl TdengineReaderConfig {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let conn = get_connection_subconfig(config)?;
        let endpoint = resolve_endpoint(config, conn.as_ref())?;
        // Validate URL format eagerly.
        let _ = parse_tdengine_endpoint(&endpoint)?;

        let username = read_string_field(config, conn.as_ref(), "username")?
            .unwrap_or_else(|| "root".to_owned());
        let password = read_string_field(config, conn.as_ref(), "password")?.unwrap_or_default();
        let database = read_string_field(config, conn.as_ref(), "database")?;
        let tables = read_string_list_field(config, conn.as_ref(), "table")?;
        let columns = read_string_list_field(config, conn.as_ref(), "column")?;
        let where_clause = read_string_field(config, conn.as_ref(), "where")?;
        let query_sqls = read_string_list_field(config, conn.as_ref(), "querySql")?;

        if query_sqls.is_empty() && tables.is_empty() {
            return Err(AddaxException::missing_config("table or querySql"));
        }

        Ok(Self {
            endpoint,
            username,
            password,
            database,
            tables,
            columns,
            where_clause,
            query_sqls,
        })
    }

    fn build_queries(&self) -> Vec<String> {
        if !self.query_sqls.is_empty() {
            return self.query_sqls.clone();
        }

        let projection = if self.columns.is_empty() || self.columns.iter().any(|c| c == "*") {
            "*".to_owned()
        } else {
            self.columns.join(", ")
        };

        self.tables
            .iter()
            .map(|table| {
                let mut sql = format!("SELECT {projection} FROM {table}");
                if let Some(ref pred) = self.where_clause {
                    sql.push_str(" WHERE ");
                    sql.push_str(pred);
                }
                sql
            })
            .collect()
    }
}

/// Job coordinator for `tdenginereader`.
#[derive(Debug, Clone)]
pub struct TdengineReaderJob {
    config: Configuration,
}

impl TdengineReaderJob {
    /// Creates a new `TdengineReaderJob` from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self { config }
    }

    /// Initializes the reader job.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Validates TDengine reader configuration before splitting.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let parsed = TdengineReaderConfig::from_config(&self.config)?;
        logger.info(
            READER_JOB_LOGGER,
            &format!(
                "Prepared TDengine reader for endpoint [{}]",
                parsed.endpoint
            ),
        );
        Ok(())
    }

    /// Splits the job across configured `querySql` entries or tables.
    pub fn split(&self, _advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let parsed = TdengineReaderConfig::from_config(&self.config)?;
        if !parsed.query_sqls.is_empty() {
            let mut slices = Vec::with_capacity(parsed.query_sqls.len());
            for sql in &parsed.query_sqls {
                let mut slice = self.config.clone();
                let _ = slice
                    .set("querySql", Value::Array(vec![Value::String(sql.clone())]))
                    .map_err(config_err_to_addax)?;
                slices.push(slice);
            }
            return Ok(slices);
        }

        if parsed.tables.len() > 1 {
            let mut slices = Vec::with_capacity(parsed.tables.len());
            for table in &parsed.tables {
                let mut slice = self.config.clone();
                let _ = slice
                    .set("table", Value::Array(vec![Value::String(table.clone())]))
                    .map_err(config_err_to_addax)?;
                if slice
                    .get("connection.table")
                    .map_err(config_err_to_addax)?
                    .is_some()
                {
                    let _ = slice
                        .set(
                            "connection.table",
                            Value::Array(vec![Value::String(table.clone())]),
                        )
                        .map_err(config_err_to_addax)?;
                }
                slices.push(slice);
            }
            return Ok(slices);
        }

        Ok(split_configs(&self.config, 1))
    }

    /// Post-execution hook for `tdenginereader`.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(READER_JOB_LOGGER, "TDengine reader job completed");
        Ok(())
    }
}

/// Task executor for `tdenginereader`.
#[derive(Debug, Clone)]
pub struct TdengineReaderTask {
    config: TdengineReaderConfig,
    client: TdengineHttpClient,
}

impl TdengineReaderTask {
    /// Creates and validates a `TdengineReaderTask` from a task slice configuration.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let parsed = TdengineReaderConfig::from_config(&config)?;
        let client = TdengineHttpClient::new(
            parsed.endpoint.clone(),
            parsed.username.clone(),
            parsed.password.clone(),
            parsed.database.clone(),
        )?;
        Ok(Self {
            config: parsed,
            client,
        })
    }

    /// Executes configured SQL queries over TDengine REST API and emits typed records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        for sql in self.config.build_queries() {
            logger.info(
                READER_TASK_LOGGER,
                &format!("Executing TDengine query: {sql}"),
            );
            let result = self.client.execute_sql(&sql)?;
            for row in &result.rows {
                let mut record = DefaultRecord::new();
                for (idx, cell) in row.iter().enumerate() {
                    let meta = result.column_meta.get(idx);
                    record.add_column(json_cell_to_column(cell, meta)?);
                }
                emitter.send(record)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct TdengineWriterConfig {
    endpoint: String,
    username: String,
    password: String,
    database: Option<String>,
    table: String,
    columns: Vec<String>,
    batch_size: usize,
    pre_sql: Vec<String>,
    post_sql: Vec<String>,
}

impl TdengineWriterConfig {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let conn = get_connection_subconfig(config)?;
        let endpoint = resolve_endpoint(config, conn.as_ref())?;
        let _ = parse_tdengine_endpoint(&endpoint)?;

        let username = read_string_field(config, conn.as_ref(), "username")?
            .unwrap_or_else(|| "root".to_owned());
        let password = read_string_field(config, conn.as_ref(), "password")?.unwrap_or_default();
        let database = read_string_field(config, conn.as_ref(), "database")?;
        let table = read_string_field(config, conn.as_ref(), "table")?
            .ok_or_else(|| AddaxException::missing_config("table"))?;
        let columns: Vec<String> = read_string_list_field(config, conn.as_ref(), "column")?
            .into_iter()
            .filter(|c| c != "*")
            .collect();

        let batch_size_i32 = config
            .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
            .map_err(config_err_to_addax)?;
        if batch_size_i32 <= 0 {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!("'batchSize' must be a positive integer, but got {batch_size_i32}"),
            ));
        }
        let batch_size = usize::try_from(batch_size_i32).map_err(|_| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("'batchSize' is out of range: {batch_size_i32}"),
            )
        })?;

        let pre_sql = read_string_list_field(config, conn.as_ref(), "preSql")?;
        let post_sql = read_string_list_field(config, conn.as_ref(), "postSql")?;

        Ok(Self {
            endpoint,
            username,
            password,
            database,
            table,
            columns,
            batch_size,
            pre_sql,
            post_sql,
        })
    }
}

/// Job coordinator for `tdenginewriter`.
#[derive(Debug, Clone)]
pub struct TdengineWriterJob {
    config: Configuration,
}

impl TdengineWriterJob {
    /// Creates a new `TdengineWriterJob` from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self { config }
    }

    /// Initializes the writer job.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Validates TDengine writer configuration before splitting.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let parsed = TdengineWriterConfig::from_config(&self.config)?;
        logger.info(
            WRITER_JOB_LOGGER,
            &format!(
                "Prepared TDengine writer for endpoint [{}] table [{}]",
                parsed.endpoint, parsed.table
            ),
        );
        Ok(())
    }

    /// Splits the writer job into `advice_number` (at least 1) task slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        Ok(split_configs(&self.config, advice_number.max(1)))
    }

    /// Post-execution hook for `tdenginewriter`.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(WRITER_JOB_LOGGER, "TDengine writer job completed");
        Ok(())
    }
}

/// Task executor for `tdenginewriter`.
#[derive(Debug, Clone)]
pub struct TdengineWriterTask {
    config: TdengineWriterConfig,
    client: TdengineHttpClient,
}

impl TdengineWriterTask {
    /// Creates and validates a `TdengineWriterTask` from a task slice configuration.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let parsed = TdengineWriterConfig::from_config(&config)?;
        let client = TdengineHttpClient::new(
            parsed.endpoint.clone(),
            parsed.username.clone(),
            parsed.password.clone(),
            parsed.database.clone(),
        )?;
        Ok(Self {
            config: parsed,
            client,
        })
    }

    /// Executes any configured `preSql` statements before writing rows.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        for sql in &self.config.pre_sql {
            logger.info(WRITER_TASK_LOGGER, &format!("Executing preSql: {sql}"));
            let _ = self.client.execute_sql(sql)?;
        }
        Ok(())
    }

    /// Reads records from `stream` and executes batched `INSERT INTO ... VALUES ...` statements.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        let mut batch: Vec<String> = Vec::with_capacity(self.config.batch_size);
        let mut total_written = 0usize;

        while let Some(record) = stream.next_record()? {
            let tuple = self.format_record_tuple(&record)?;
            batch.push(tuple);
            if batch.len() >= self.config.batch_size {
                self.flush_batch(&batch, logger)?;
                total_written += batch.len();
                batch.clear();
            }
        }

        if !batch.is_empty() {
            self.flush_batch(&batch, logger)?;
            total_written += batch.len();
            batch.clear();
        }

        Ok(total_written)
    }

    /// Executes any configured `postSql` statements after writing completes.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        for sql in &self.config.post_sql {
            logger.info(WRITER_TASK_LOGGER, &format!("Executing postSql: {sql}"));
            let _ = self.client.execute_sql(sql)?;
        }
        Ok(())
    }

    fn format_record_tuple(&self, record: &DefaultRecord) -> Result<String, AddaxException> {
        let expected = if self.config.columns.is_empty() {
            record.column_number()
        } else {
            if record.column_number() != self.config.columns.len() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "Record has {} column(s) but TDengine writer expects {}",
                        record.column_number(),
                        self.config.columns.len()
                    ),
                ));
            }
            self.config.columns.len()
        };

        let mut literals = Vec::with_capacity(expected);
        for i in 0..expected {
            let lit = match record.get_column(i) {
                Some(col) => format_sql_literal(col)?,
                None => "NULL".to_owned(),
            };
            literals.push(lit);
        }

        Ok(format!("({})", literals.join(", ")))
    }

    fn flush_batch(
        &self,
        tuples: &[String],
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let header = if self.config.columns.is_empty() {
            format!("INSERT INTO {} VALUES ", self.config.table)
        } else {
            format!(
                "INSERT INTO {} ({}) VALUES ",
                self.config.table,
                self.config.columns.join(", ")
            )
        };
        let sql = format!("{header}{}", tuples.join(", "));
        logger.info(
            WRITER_TASK_LOGGER,
            &format!(
                "Flushing {} row(s) to TDengine table [{}]",
                tuples.len(),
                self.config.table
            ),
        );
        let _ = self.client.execute_sql(&sql)?;
        Ok(())
    }
}

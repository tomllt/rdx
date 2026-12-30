//! Shared RDBMS configuration parsing, SQL literal formatting, dialect SQL builders,
//! and TCP connection helpers for `rdx-rdbms-enterprise`.

use std::fmt::Write as _;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use rdx_config::{ConfigError, Configuration};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{AddaxError as ElementError, Column, ColumnType, DefaultRecord};
use rdx_storage::split_configs;
use serde_json::Value;

/// Supported enterprise RDBMS SQL dialects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlDialect {
    /// Microsoft SQL Server (`[ident]`, `MERGE INTO`, `TOP`).
    SqlServer,
    /// Sybase ASE (`"ident"`).
    Sybase,
    /// Oracle Database (`"ident"`, `MERGE INTO`, `ROWNUM`).
    Oracle,
    /// SAP HANA (`"ident"`, `UPSERT ... WITH PRIMARY KEY`).
    Hana,
    /// Microsoft Access Jet 4 (`[ident]`).
    Access,
}

impl SqlDialect {
    /// Quotes a SQL identifier (including dotted `schema.table` paths) for this dialect.
    #[must_use]
    pub fn quote_ident(self, ident: &str) -> String {
        let trimmed = ident.trim();
        if trimmed == "*" {
            return "*".to_owned();
        }
        trimmed
            .split('.')
            .map(|part| self.quote_single_ident(part.trim()))
            .collect::<Vec<_>>()
            .join(".")
    }

    fn quote_single_ident(self, part: &str) -> String {
        match self {
            Self::SqlServer | Self::Access => {
                if part.starts_with('[') && part.ends_with(']') && part.len() >= 2 {
                    part.to_owned()
                } else {
                    let escaped = part.replace(']', "]]");
                    format!("[{escaped}]")
                }
            }
            Self::Sybase | Self::Oracle | Self::Hana => {
                if part.starts_with('"') && part.ends_with('"') && part.len() >= 2 {
                    part.to_owned()
                } else {
                    let escaped = part.replace('"', "\"\"");
                    format!("\"{escaped}\"")
                }
            }
        }
    }

    /// Formats a binary byte slice as a dialect-appropriate SQL hex literal.
    #[must_use]
    pub fn format_bytes_literal(self, bytes: &[u8]) -> String {
        let hex = encode_hex_upper(bytes);
        match self {
            Self::SqlServer | Self::Sybase | Self::Access => format!("0x{hex}"),
            Self::Oracle => format!("HEXTORAW('{hex}')"),
            Self::Hana => format!("X'{hex}'"),
        }
    }

    /// Formats a boolean value as a dialect-appropriate SQL literal.
    #[must_use]
    pub const fn format_bool_literal(self, value: bool) -> &'static str {
        match self {
            Self::SqlServer | Self::Sybase | Self::Oracle => {
                if value {
                    "1"
                } else {
                    "0"
                }
            }
            Self::Hana | Self::Access => {
                if value {
                    "TRUE"
                } else {
                    "FALSE"
                }
            }
        }
    }
}

/// Write mode parsed from `writeMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    /// Standard `INSERT INTO`.
    Insert,
    /// Upsert / update mode.
    Update,
    /// Replace / merge mode.
    Replace,
    /// Overwrite table contents before inserting.
    Overwrite,
    /// Truncate table contents before inserting.
    Truncate,
}

impl WriteMode {
    /// Parses a write mode string case-insensitively.
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "insert" => Ok(Self::Insert),
            "update" => Ok(Self::Update),
            "replace" => Ok(Self::Replace),
            "overwrite" => Ok(Self::Overwrite),
            "truncate" => Ok(Self::Truncate),
            other => Err(AddaxException::illegal_config_value("writeMode", other)),
        }
    }
}

/// Shared parsed configuration for enterprise RDBMS reader/writer plugins.
#[derive(Debug, Clone)]
pub struct RdbmsConfig {
    /// Target JDBC URLs (or file paths for Access).
    pub jdbc_urls: Vec<String>,
    /// Target table names.
    pub tables: Vec<String>,
    /// Selected or target column names (`["*"]` or empty means wildcard).
    pub columns: Vec<String>,
    /// Optional `WHERE` predicate (without the `WHERE` keyword).
    pub where_clause: Option<String>,
    /// Optional explicit SQL queries (`querySql`) overriding `table`/`column`/`where`.
    pub query_sqls: Vec<String>,
    /// Pre-execution SQL statements.
    pub pre_sql: Vec<String>,
    /// Post-execution SQL statements.
    pub post_sql: Vec<String>,
    /// Optional database username.
    pub username: Option<String>,
    /// Optional database password.
    pub password: Option<String>,
    /// Configured write mode.
    pub write_mode: WriteMode,
    /// Batch size for writers.
    pub batch_size: usize,
    /// Fetch size for readers.
    pub fetch_size: usize,
    /// TCP connect/IO timeout in milliseconds.
    pub connect_timeout_ms: u64,
}

impl RdbmsConfig {
    /// Parses an Addax RDBMS plugin [`Configuration`] supporting `connection[0].jdbcUrl`,
    /// `connection.jdbcUrl`, or top-level `jdbcUrl`.
    pub fn parse(conf: &Configuration, is_writer: bool) -> Result<Self, AddaxException> {
        let mut jdbc_urls = Vec::new();
        let mut tables = Vec::new();
        let mut query_sqls = Vec::new();

        if let Some(conn_val) = conf.get("connection").map_err(map_config_err)? {
            match conn_val {
                Value::Array(arr) => {
                    for elem in arr {
                        if let Some(obj) = elem.as_object() {
                            collect_string_or_array(obj.get("jdbcUrl"), &mut jdbc_urls);
                            collect_string_or_array(obj.get("table"), &mut tables);
                            collect_string_or_array(obj.get("querySql"), &mut query_sqls);
                        }
                    }
                }
                Value::Object(obj) => {
                    collect_string_or_array(obj.get("jdbcUrl"), &mut jdbc_urls);
                    collect_string_or_array(obj.get("table"), &mut tables);
                    collect_string_or_array(obj.get("querySql"), &mut query_sqls);
                }
                _ => {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        "The 'connection' parameter must be an object or array of objects",
                    ));
                }
            }
        }

        if jdbc_urls.is_empty() {
            collect_string_or_array(conf.get("jdbcUrl").map_err(map_config_err)?, &mut jdbc_urls);
        }
        if tables.is_empty() {
            collect_string_or_array(conf.get("table").map_err(map_config_err)?, &mut tables);
        }
        if query_sqls.is_empty() {
            collect_string_or_array(
                conf.get("querySql").map_err(map_config_err)?,
                &mut query_sqls,
            );
        }

        if jdbc_urls.is_empty() {
            return Err(AddaxException::missing_config("jdbcUrl"));
        }
        if is_writer && tables.is_empty() {
            return Err(AddaxException::missing_config("table"));
        }
        if !is_writer && tables.is_empty() && query_sqls.is_empty() {
            return Err(AddaxException::missing_config("table or querySql"));
        }

        let mut columns = Vec::new();
        collect_string_or_array(conf.get("column").map_err(map_config_err)?, &mut columns);
        if columns.is_empty() {
            columns.push("*".to_owned());
        }

        let where_clause = conf
            .get_string("where")
            .map_err(map_config_err)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        let mut pre_sql = Vec::new();
        collect_string_or_array(conf.get("preSql").map_err(map_config_err)?, &mut pre_sql);

        let mut post_sql = Vec::new();
        collect_string_or_array(conf.get("postSql").map_err(map_config_err)?, &mut post_sql);

        let username = conf.get_string("username").map_err(map_config_err)?;
        let password = conf.get_string("password").map_err(map_config_err)?;

        let write_mode_raw = conf
            .get_string_or("writeMode", "insert")
            .map_err(map_config_err)?;
        let write_mode = WriteMode::parse(&write_mode_raw)?;

        let batch_size_i64 = conf
            .get_long_or("batchSize", 1024)
            .map_err(map_config_err)?;
        if batch_size_i64 <= 0 {
            return Err(AddaxException::illegal_config_value(
                "batchSize",
                batch_size_i64,
            ));
        }
        let batch_size = usize::try_from(batch_size_i64).unwrap_or(1024);

        let fetch_size_i64 = conf
            .get_long_or("fetchSize", 1024)
            .map_err(map_config_err)?;
        if fetch_size_i64 <= 0 {
            return Err(AddaxException::illegal_config_value(
                "fetchSize",
                fetch_size_i64,
            ));
        }
        let fetch_size = usize::try_from(fetch_size_i64).unwrap_or(1024);

        let timeout_i64 = conf
            .get_long_or("connectTimeoutMs", 5000)
            .map_err(map_config_err)?;
        if timeout_i64 <= 0 {
            return Err(AddaxException::illegal_config_value(
                "connectTimeoutMs",
                timeout_i64,
            ));
        }
        let connect_timeout_ms = u64::try_from(timeout_i64).unwrap_or(5000);

        Ok(Self {
            jdbc_urls,
            tables,
            columns,
            where_clause,
            query_sqls,
            pre_sql,
            post_sql,
            username,
            password,
            write_mode,
            batch_size,
            fetch_size,
            connect_timeout_ms,
        })
    }

    /// Returns the primary JDBC URL.
    pub fn primary_jdbc_url(&self) -> Result<&str, AddaxException> {
        self.jdbc_urls
            .first()
            .map(String::as_str)
            .ok_or_else(|| AddaxException::missing_config("jdbcUrl"))
    }

    /// Returns the primary table name.
    pub fn primary_table(&self) -> Result<&str, AddaxException> {
        self.tables
            .first()
            .map(String::as_str)
            .ok_or_else(|| AddaxException::missing_config("table"))
    }

    /// Builds the list of SELECT statements to execute for a reader task.
    pub fn build_read_queries(&self, dialect: SqlDialect) -> Vec<String> {
        if !self.query_sqls.is_empty() {
            return self.query_sqls.clone();
        }
        self.tables
            .iter()
            .map(|table| {
                build_select_sql(dialect, table, &self.columns, self.where_clause.as_deref())
            })
            .collect()
    }
}

/// Splits a base RDBMS configuration into `advice_number` independent task slices while
/// preserving `connection`, `jdbcUrl`, `table`, and `querySql`.
pub fn split_rdbms_configs(
    base: &Configuration,
    advice_number: usize,
) -> Result<Vec<Configuration>, AddaxException> {
    let count = advice_number.max(1);
    Ok(split_configs(base, count))
}

/// Formats a single [`Column`] into a SQL literal for `dialect`, exhaustively covering
/// all 12 [`ColumnType`] variants.
pub fn format_sql_literal(col: &Column, dialect: SqlDialect) -> Result<String, AddaxException> {
    if col.is_null() {
        return Ok("NULL".to_owned());
    }

    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok("NULL".to_owned()),
        ColumnType::Int | ColumnType::Long => match col.as_long().map_err(map_element_err)? {
            Some(v) => Ok(v.to_string()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Double => match col.as_double().map_err(map_element_err)? {
            Some(v) => {
                if v.is_finite() {
                    Ok(v.to_string())
                } else {
                    Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "Non-finite floating point value [{v}] cannot be serialized to SQL"
                        ),
                    ))
                }
            }
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Bool => match col.as_boolean().map_err(map_element_err)? {
            Some(b) => Ok(dialect.format_bool_literal(b).to_owned()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Bytes => match col.as_bytes().map_err(map_element_err)? {
            Some(bytes) => Ok(dialect.format_bytes_literal(&bytes)),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::String
        | ColumnType::Date
        | ColumnType::Timestamp
        | ColumnType::Array
        | ColumnType::JavaObject => match col.as_string().map_err(map_element_err)? {
            Some(s) => Ok(quote_sql_string(&s)),
            None => Ok("NULL".to_owned()),
        },
    }
}

/// Escapes single quotes and wraps `value` in SQL single quotes.
#[must_use]
pub fn quote_sql_string(value: &str) -> String {
    let escaped = value.replace('\'', "''");
    format!("'{escaped}'")
}

/// Builds a `SELECT` statement for the given dialect, table, columns, and optional `WHERE` clause.
#[must_use]
pub fn build_select_sql(
    dialect: SqlDialect,
    table: &str,
    columns: &[String],
    where_clause: Option<&str>,
) -> String {
    let col_list = if columns.is_empty() || (columns.len() == 1 && columns[0].trim() == "*") {
        "*".to_owned()
    } else {
        columns
            .iter()
            .map(|c| dialect.quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ")
    };

    let quoted_table = dialect.quote_ident(table);
    match where_clause.map(str::trim).filter(|w| !w.is_empty()) {
        Some(cond) => format!("SELECT {col_list} FROM {quoted_table} WHERE {cond}"),
        None => format!("SELECT {col_list} FROM {quoted_table}"),
    }
}

/// Builds an `INSERT INTO` statement for a single [`DefaultRecord`].
pub fn build_insert_sql(
    dialect: SqlDialect,
    table: &str,
    columns: &[String],
    row: &DefaultRecord,
) -> Result<String, AddaxException> {
    let quoted_table = dialect.quote_ident(table);
    let mut values = Vec::with_capacity(row.column_number());
    for idx in 0..row.column_number() {
        let lit = match row.get_column(idx) {
            Some(col) => format_sql_literal(col, dialect)?,
            None => "NULL".to_owned(),
        };
        values.push(lit);
    }

    let is_wildcard = columns.is_empty() || (columns.len() == 1 && columns[0].trim() == "*");
    if is_wildcard {
        Ok(format!(
            "INSERT INTO {quoted_table} VALUES ({})",
            values.join(", ")
        ))
    } else {
        let col_list = columns
            .iter()
            .map(|c| dialect.quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        Ok(format!(
            "INSERT INTO {quoted_table} ({col_list}) VALUES ({})",
            values.join(", ")
        ))
    }
}

/// Builds an upsert/merge/insert statement according to `dialect` and `mode`.
pub fn build_upsert_sql(
    dialect: SqlDialect,
    table: &str,
    columns: &[String],
    row: &DefaultRecord,
    mode: WriteMode,
) -> Result<String, AddaxException> {
    let is_wildcard = columns.is_empty() || (columns.len() == 1 && columns[0].trim() == "*");
    if !matches!(mode, WriteMode::Update | WriteMode::Replace) || is_wildcard {
        return build_insert_sql(dialect, table, columns, row);
    }

    let quoted_table = dialect.quote_ident(table);
    let mut values = Vec::with_capacity(columns.len());
    for idx in 0..columns.len() {
        let lit = match row.get_column(idx) {
            Some(col) => format_sql_literal(col, dialect)?,
            None => "NULL".to_owned(),
        };
        values.push(lit);
    }
    let quoted_cols: Vec<String> = columns.iter().map(|c| dialect.quote_ident(c)).collect();

    match dialect {
        SqlDialect::Hana => Ok(format!(
            "UPSERT {quoted_table} ({}) VALUES ({}) WITH PRIMARY KEY",
            quoted_cols.join(", "),
            values.join(", ")
        )),
        SqlDialect::SqlServer => {
            let select_items: Vec<String> = quoted_cols
                .iter()
                .zip(values.iter())
                .map(|(c, v)| format!("{v} AS {c}"))
                .collect();
            let key_col = &quoted_cols[0];
            let update_set = if quoted_cols.len() > 1 {
                quoted_cols[1..]
                    .iter()
                    .map(|c| format!("target.{c} = source.{c}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            } else {
                format!("target.{key_col} = source.{key_col}")
            };
            let source_vals: Vec<String> =
                quoted_cols.iter().map(|c| format!("source.{c}")).collect();
            Ok(format!(
                "MERGE INTO {quoted_table} AS target USING (SELECT {}) AS source ON target.{key_col} = source.{key_col} WHEN MATCHED THEN UPDATE SET {update_set} WHEN NOT MATCHED THEN INSERT ({}) VALUES ({});",
                select_items.join(", "),
                quoted_cols.join(", "),
                source_vals.join(", ")
            ))
        }
        SqlDialect::Oracle => {
            let select_items: Vec<String> = quoted_cols
                .iter()
                .zip(values.iter())
                .map(|(c, v)| format!("{v} AS {c}"))
                .collect();
            let key_col = &quoted_cols[0];
            let update_set = if quoted_cols.len() > 1 {
                quoted_cols[1..]
                    .iter()
                    .map(|c| format!("target.{c} = source.{c}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            } else {
                format!("target.{key_col} = source.{key_col}")
            };
            let source_vals: Vec<String> =
                quoted_cols.iter().map(|c| format!("source.{c}")).collect();
            Ok(format!(
                "MERGE INTO {quoted_table} target USING (SELECT {} FROM DUAL) source ON (target.{key_col} = source.{key_col}) WHEN MATCHED THEN UPDATE SET {update_set} WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})",
                select_items.join(", "),
                quoted_cols.join(", "),
                source_vals.join(", ")
            ))
        }
        SqlDialect::Sybase | SqlDialect::Access => build_insert_sql(dialect, table, columns, row),
    }
}

/// Opens a [`TcpStream`] with connect, read, and write timeouts, mapping failures to
/// [`ErrorCode::ConnectError`].
pub fn connect_tcp(host: &str, port: u16, timeout_ms: u64) -> Result<TcpStream, AddaxException> {
    let timeout = Duration::from_millis(timeout_ms.max(1));
    let mut addrs = (host, port).to_socket_addrs().map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ConnectError,
            format!("Failed to resolve {host}:{port}: {err}"),
            err,
        )
    })?;

    let mut last_err: Option<std::io::Error> = None;
    for addr in &mut addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => {
                let _ = stream.set_read_timeout(Some(timeout));
                let _ = stream.set_write_timeout(Some(timeout));
                let _ = stream.set_nodelay(true);
                return Ok(stream);
            }
            Err(err) => {
                last_err = Some(err);
            }
        }
    }

    match last_err {
        Some(err) => Err(AddaxException::with_cause(
            ErrorCode::ConnectError,
            format!("Failed to connect to {host}:{port}: {err}"),
            err,
        )),
        None => Err(AddaxException::new(
            ErrorCode::ConnectError,
            format!("No socket addresses resolved for {host}:{port}"),
        )),
    }
}

/// Encodes a byte slice as uppercase hexadecimal characters.
#[must_use]
pub fn encode_hex_upper(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let _ = write!(out, "{b:02X}");
    }
    out
}

/// Maps a [`ConfigError`] from `rdx-config` into [`AddaxException`].
#[must_use]
pub fn map_config_err(err: ConfigError) -> AddaxException {
    let code = ErrorCode::from_code(err.code().code()).unwrap_or(ErrorCode::ConfigError);
    AddaxException::new(code, err.message())
}

/// Maps an [`ElementError`] from `rdx-element` into [`AddaxException`].
#[must_use]
pub fn map_element_err(err: ElementError) -> AddaxException {
    let code = ErrorCode::from_code(err.code().code()).unwrap_or(ErrorCode::ConvertNotSupport);
    AddaxException::new(code, err.message())
}

fn collect_string_or_array(val: Option<&Value>, out: &mut Vec<String>) {
    let Some(v) = val else {
        return;
    };
    match v {
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                out.push(trimmed.to_owned());
            }
        }
        Value::Array(arr) => {
            for item in arr {
                if let Some(s) = item.as_str() {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        out.push(trimmed.to_owned());
                    }
                }
            }
        }
        _ => {}
    }
}

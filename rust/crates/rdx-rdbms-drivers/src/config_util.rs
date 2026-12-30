//! Shared configuration extraction and validation helpers for RDBMS reader/writer plugins.

use rdx_config::{Configuration, EncryptUtil};
use rdx_core_types::{AddaxException, ErrorCode};
use serde_json::Value;

use crate::dialect::SqlDialect;
use crate::jdbc_url::{JdbcEndpoint, parse_jdbc_url};
use crate::traits::config_err_to_addax;

/// Default batch size for RDBMS writers (`CommonRdbmsWriter`).
pub(crate) const DEFAULT_BATCH_SIZE: usize = 1024;

/// Default fetch size for RDBMS readers (`Constant.DEFAULT_FETCH_SIZE`).
pub(crate) const DEFAULT_FETCH_SIZE: i32 = 1024;

/// Validated reader parameters shared by MySQL, PostgreSQL, and ClickHouse readers.
#[derive(Debug, Clone)]
pub(crate) struct ReaderParams {
    pub(crate) endpoint: JdbcEndpoint,
    pub(crate) username: String,
    pub(crate) password: String,
    pub(crate) table: Option<String>,
    pub(crate) columns: Vec<String>,
    pub(crate) where_clause: Option<String>,
    pub(crate) query_sql: Option<String>,
    pub(crate) pre_sql: Vec<String>,
    pub(crate) post_sql: Vec<String>,
    pub(crate) fetch_size: i32,
}

/// Validated writer parameters shared by MySQL, PostgreSQL, and ClickHouse writers.
#[derive(Debug, Clone)]
pub(crate) struct WriterParams {
    pub(crate) endpoint: JdbcEndpoint,
    pub(crate) username: String,
    pub(crate) password: String,
    pub(crate) table: String,
    pub(crate) columns: Vec<String>,
    pub(crate) pre_sql: Vec<String>,
    pub(crate) post_sql: Vec<String>,
    pub(crate) batch_size: usize,
    pub(crate) write_mode: String,
}

/// Extracts and validates common reader configuration for `expected_dialect`.
pub(crate) fn parse_reader_params(
    config: &Configuration,
    expected_dialect: SqlDialect,
) -> Result<ReaderParams, AddaxException> {
    let conn = extract_connection(config)?;
    let jdbc_url = extract_first_string(&conn, "jdbcUrl")?.ok_or_else(|| {
        AddaxException::new(
            ErrorCode::RequiredValue,
            "The required item connection.jdbcUrl is not found",
        )
    })?;
    let endpoint = parse_jdbc_url(&jdbc_url)?;
    if endpoint.dialect != expected_dialect {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "JDBC URL dialect mismatch: expected {:?}, got {:?}",
                expected_dialect, endpoint.dialect
            ),
        ));
    }

    let query_sql = extract_first_string(&conn, "querySql")?;
    let table = extract_first_string(&conn, "table")?;
    let columns = extract_string_list(config, "column")?;

    if query_sql.is_none() {
        if table.as_deref().is_none_or(|t| t.trim().is_empty()) {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "Either connection.table or connection.querySql must be configured",
            ));
        }
        if columns.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "The required item column is not found",
            ));
        }
    }

    let username = config
        .get_string("username")
        .map_err(config_err_to_addax)?
        .unwrap_or_default();
    let raw_password = config
        .get_string("password")
        .map_err(config_err_to_addax)?
        .unwrap_or_default();
    let password = EncryptUtil::decrypt_if_wrapped(&raw_password).map_err(config_err_to_addax)?;

    let where_clause = config
        .get_string("where")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let pre_sql = extract_string_list(config, "preSql")?;
    let post_sql = extract_string_list(config, "postSql")?;
    let fetch_size = config
        .get_int("fetchSize")
        .map_err(config_err_to_addax)?
        .unwrap_or(DEFAULT_FETCH_SIZE);

    Ok(ReaderParams {
        endpoint,
        username,
        password,
        table,
        columns,
        where_clause,
        query_sql,
        pre_sql,
        post_sql,
        fetch_size,
    })
}

/// Extracts and validates common writer configuration for `expected_dialect`.
pub(crate) fn parse_writer_params(
    config: &Configuration,
    expected_dialect: SqlDialect,
) -> Result<WriterParams, AddaxException> {
    let conn = extract_connection(config)?;
    let jdbc_url = extract_first_string(&conn, "jdbcUrl")?.ok_or_else(|| {
        AddaxException::new(
            ErrorCode::RequiredValue,
            "The required item connection.jdbcUrl is not found",
        )
    })?;
    let endpoint = parse_jdbc_url(&jdbc_url)?;
    if endpoint.dialect != expected_dialect {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!(
                "JDBC URL dialect mismatch: expected {:?}, got {:?}",
                expected_dialect, endpoint.dialect
            ),
        ));
    }

    let table = extract_first_string(&conn, "table")?
        .filter(|t| !t.trim().is_empty())
        .ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RequiredValue,
                "The required item connection.table is not found",
            )
        })?;

    let columns = extract_string_list(config, "column")?;
    if columns.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::RequiredValue,
            "The required item column is not found",
        ));
    }

    let username = config
        .get_string("username")
        .map_err(config_err_to_addax)?
        .unwrap_or_default();
    let raw_password = config
        .get_string("password")
        .map_err(config_err_to_addax)?
        .unwrap_or_default();
    let password = EncryptUtil::decrypt_if_wrapped(&raw_password).map_err(config_err_to_addax)?;

    let pre_sql = extract_string_list(config, "preSql")?;
    let post_sql = extract_string_list(config, "postSql")?;

    let batch_size_raw = config
        .get_int("batchSize")
        .map_err(config_err_to_addax)?
        .unwrap_or(DEFAULT_BATCH_SIZE as i32);
    if batch_size_raw < 1 {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!("batchSize must be >= 1, got [{batch_size_raw}]"),
        ));
    }
    let batch_size = usize::try_from(batch_size_raw).map_err(|_| {
        AddaxException::new(
            ErrorCode::IllegalValue,
            format!("batchSize out of range: [{batch_size_raw}]"),
        )
    })?;

    let write_mode = config
        .get_string("writeMode")
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "insert".to_string());

    Ok(WriterParams {
        endpoint,
        username,
        password,
        table,
        columns,
        pre_sql,
        post_sql,
        batch_size,
        write_mode,
    })
}

fn extract_connection(config: &Configuration) -> Result<Configuration, AddaxException> {
    let val = config.get("connection").map_err(config_err_to_addax)?;
    match val {
        Some(Value::Object(_)) => config
            .get_configuration("connection")
            .map_err(config_err_to_addax)?
            .ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::RequiredValue,
                    "The required item connection is not found",
                )
            }),
        Some(Value::Array(items)) => {
            let first = items.first().ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::ConfigError,
                    "The configuration item 'connection' cannot be an empty list.",
                )
            })?;
            Ok(Configuration::from_value(first.clone()))
        }
        Some(_) => Err(AddaxException::new(
            ErrorCode::ConfigError,
            "The configuration item 'connection' must be an object or array of objects",
        )),
        None => Err(AddaxException::new(
            ErrorCode::RequiredValue,
            "The required item connection is not found",
        )),
    }
}

fn extract_first_string(
    config: &Configuration,
    key: &str,
) -> Result<Option<String>, AddaxException> {
    match config.get(key).map_err(config_err_to_addax)? {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Some(Value::Array(arr)) => {
            let Some(first) = arr.first() else {
                return Ok(None);
            };
            match first {
                Value::String(s) => {
                    let trimmed = s.trim();
                    if trimmed.is_empty() {
                        Ok(None)
                    } else {
                        Ok(Some(trimmed.to_string()))
                    }
                }
                other => Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("Expected string in '{key}[0]', got [{other}]"),
                )),
            }
        }
        Some(other) => Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("Expected string or array of strings for '{key}', got [{other}]"),
        )),
    }
}

fn extract_string_list(config: &Configuration, key: &str) -> Result<Vec<String>, AddaxException> {
    match config.get(key).map_err(config_err_to_addax)? {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![trimmed.to_string()])
            }
        }
        Some(Value::Array(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                match item {
                    Value::String(s) => {
                        let trimmed = s.trim();
                        if !trimmed.is_empty() {
                            out.push(trimmed.to_string());
                        }
                    }
                    other => {
                        return Err(AddaxException::new(
                            ErrorCode::ConfigError,
                            format!("Expected string element in '{key}', got [{other}]"),
                        ));
                    }
                }
            }
            Ok(out)
        }
        Some(other) => Err(AddaxException::new(
            ErrorCode::ConfigError,
            format!("Expected string or list of strings for '{key}', got [{other}]"),
        )),
    }
}

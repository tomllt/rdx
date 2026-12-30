//! SQLite Reader plugin (`SqliteReaderJob` and `SqliteReaderTask`) ported from
//! `sqlitereader` (`SqliteReader.java`, `SqliteReaderTask.java`) and `CommonRdbmsReader`.

use std::path::Path;

use rdx_config::Configuration;
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};

use crate::db_type::DataBaseType;
use crate::sql_builder::{build_min_max_sql, build_select_sql, build_split_ranges};
use crate::table_expand::TableExpandUtil;
use crate::traits::{RdbmsLogger, RecordEmitter, config_err_to_addax, element_err_to_addax};

const LOGGER: &str = "SqliteReader";

/// Parses a SQLite JDBC URL (`jdbc:sqlite:/path/to/file.db` or `jdbc:sqlite::memory:`)
/// or raw filesystem path into a path suitable for `rusqlite::Connection`.
///
/// # Errors
///
/// Returns [`AddaxException`] (`IllegalValue`) if the input is blank or carries a
/// non-SQLite `jdbc:` scheme.
pub fn parse_sqlite_path(jdbc_url_or_path: &str) -> Result<String, AddaxException> {
    let trimmed = jdbc_url_or_path.trim();
    if trimmed.is_empty() {
        return Err(AddaxException::illegal_config_value(key::JDBC_URL, trimmed));
    }

    let raw_path = if trimmed.len() >= 12 && trimmed[..12].eq_ignore_ascii_case("jdbc:sqlite:") {
        &trimmed[12..]
    } else if trimmed.len() >= 5 && trimmed[..5].eq_ignore_ascii_case("jdbc:") {
        return Err(AddaxException::illegal_config_value_with_message(
            key::JDBC_URL,
            trimmed,
            "expected 'jdbc:sqlite:' URL or SQLite file path",
        ));
    } else {
        trimmed
    };

    let clean = if raw_path.eq_ignore_ascii_case(":memory:") {
        ":memory:"
    } else if let Some((before_query, _)) = raw_path.split_once('?') {
        before_query
    } else {
        raw_path
    };

    let clean = clean.trim();
    if clean.is_empty() {
        return Err(AddaxException::illegal_config_value(key::JDBC_URL, trimmed));
    }
    Ok(clean.to_owned())
}

/// Opens a SQLite connection in read-only mode (or in-memory for `:memory:`).
pub(crate) fn open_sqlite_readonly(db_path: &str) -> Result<Connection, AddaxException> {
    if db_path == ":memory:" {
        return Connection::open_in_memory().map_err(|err| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("Failed to open in-memory SQLite database: {err}"),
            )
        });
    }

    if !Path::new(db_path).exists() {
        return Err(AddaxException::new(
            ErrorCode::ConnectError,
            format!("SQLite database file does not exist: '{db_path}'"),
        ));
    }

    Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|err| {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!("Failed to open SQLite database '{db_path}': {err}"),
        )
    })
}

/// Job-level coordinator for reading from SQLite (`SqliteReader.Job`).
#[derive(Debug, Clone)]
pub struct SqliteReaderJob {
    config: Configuration,
    jdbc_url: String,
    db_path: String,
    is_table_mode: bool,
    tables: Vec<String>,
    query_sqls: Vec<String>,
    columns: Vec<String>,
    where_clause: Option<String>,
    split_pk: Option<String>,
    fetch_size: usize,
}

impl SqliteReaderJob {
    /// Creates a new [`SqliteReaderJob`] from its plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            jdbc_url: String::new(),
            db_path: String::new(),
            is_table_mode: true,
            tables: Vec::new(),
            query_sqls: Vec::new(),
            columns: Vec::new(),
            where_clause: None,
            split_pk: None,
            fetch_size: constant::DEFAULT_FETCH_SIZE,
        }
    }

    /// Validates configuration, resolves `connection`/`table`/`querySql`/`column`/`splitPk`,
    /// and normalizes defaults.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing required parameters, mutually exclusive
    /// `table` + `querySql`, invalid `fetchSize`, or invalid SQLite path.
    pub fn init(&mut self, logger: &dyn RdbmsLogger) -> Result<(), AddaxException> {
        let fetch_size = self
            .config
            .get_int_or(key::FETCH_SIZE, constant::DEFAULT_FETCH_SIZE as i32)
            .map_err(config_err_to_addax)?;
        if fetch_size < 1 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "The value of fetchSize [{fetch_size}] in SqliteReader can not be less than 1."
                ),
            ));
        }
        self.fetch_size = usize::try_from(fetch_size).unwrap_or(constant::DEFAULT_FETCH_SIZE);

        let conn_conf = extract_connection_conf(&self.config)?;
        let jdbc_url = extract_jdbc_url(&self.config, conn_conf.as_ref())?;
        let db_path = parse_sqlite_path(&jdbc_url)?;

        let raw_tables = extract_string_list(&self.config, conn_conf.as_ref(), key::TABLE)?;
        let raw_query_sqls = extract_string_list(&self.config, conn_conf.as_ref(), key::QUERY_SQL)?;

        let has_tables = !raw_tables.is_empty();
        let has_query_sql = !raw_query_sqls.is_empty();

        if has_tables && has_query_sql {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Configuration items 'table' and 'querySql' are mutually exclusive in SqliteReader",
            ));
        }
        if !has_tables && !has_query_sql {
            return Err(AddaxException::missing_config(key::TABLE));
        }

        self.jdbc_url = jdbc_url;
        self.db_path = db_path;
        self.where_clause = self
            .config
            .get_string(key::WHERE)
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        self.split_pk = self
            .config
            .get_string(key::SPLIT_PK)
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        if has_tables {
            self.is_table_mode = true;
            self.tables = TableExpandUtil::expand_table_conf(DataBaseType::SQLite, &raw_tables);
            let cols = self
                .config
                .get_string_list(key::COLUMN)
                .map_err(config_err_to_addax)?;
            if cols.is_empty() {
                return Err(AddaxException::missing_config(key::COLUMN));
            }
            self.columns = cols
                .into_iter()
                .map(|c| DataBaseType::SQLite.quote_identifier(c.trim(), false))
                .collect();
        } else {
            self.is_table_mode = false;
            self.query_sqls = raw_query_sqls;
        }

        logger.info(
            LOGGER,
            &format!(
                "Initialized SqliteReaderJob (path={}, table_mode={}, fetch_size={})",
                self.db_path, self.is_table_mode, self.fetch_size
            ),
        );
        Ok(())
    }

    /// Verifies that the target SQLite database can be opened in read-only mode.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] (`ConnectError`) if the database file is missing or unreadable.
    pub fn prepare(&mut self, _logger: &dyn RdbmsLogger) -> Result<(), AddaxException> {
        let _conn = open_sqlite_readonly(&self.db_path)?;
        Ok(())
    }

    /// Splits the reader job into slice [`Configuration`]s for parallel [`SqliteReaderTask`]s.
    ///
    /// Supports both `querySql` mode and `table` mode (including integer `splitPk` range
    /// partitioning with automatic `IS NULL` slice handling).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `advice_num == 0` or if `splitPk` range probing fails.
    pub fn split(
        &self,
        advice_num: usize,
        logger: &dyn RdbmsLogger,
    ) -> Result<Vec<Configuration>, AddaxException> {
        if advice_num == 0 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "The number of splits must be greater than or equal to 1",
            ));
        }

        let mut slices = Vec::new();
        if !self.is_table_mode {
            for sql in &self.query_sqls {
                slices.push(self.make_slice_config(None, sql)?);
            }
            return Ok(slices);
        }

        let per_table_splits = advice_num.div_ceil(self.tables.len().max(1));

        for table in &self.tables {
            match (&self.split_pk, per_table_splits > 1) {
                (Some(split_pk), true) => {
                    let range_sqls =
                        self.build_pk_split_queries(table, split_pk, per_table_splits)?;
                    for sql in range_sqls {
                        slices.push(self.make_slice_config(Some(table), &sql)?);
                    }
                }
                _ => {
                    let sql =
                        build_select_sql(&self.columns, table, self.where_clause.as_deref(), None)?;
                    slices.push(self.make_slice_config(Some(table), &sql)?);
                }
            }
        }

        logger.info(
            LOGGER,
            &format!("Split SqliteReaderJob into {} slice(s)", slices.len()),
        );
        Ok(slices)
    }

    /// Post-job hook (no-op for SQLite reader).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self, _logger: &dyn RdbmsLogger) -> Result<(), AddaxException> {
        Ok(())
    }

    fn make_slice_config(
        &self,
        table: Option<&str>,
        query_sql: &str,
    ) -> Result<Configuration, AddaxException> {
        let mut slice = Configuration::new_default();
        slice
            .set(key::JDBC_URL, json!(self.jdbc_url))
            .map_err(config_err_to_addax)?;
        slice
            .set(key::QUERY_SQL, json!(query_sql))
            .map_err(config_err_to_addax)?;
        slice
            .set(key::FETCH_SIZE, json!(self.fetch_size))
            .map_err(config_err_to_addax)?;
        if let Some(tbl) = table {
            slice
                .set(key::TABLE, json!(tbl))
                .map_err(config_err_to_addax)?;
        }
        Ok(slice)
    }

    fn build_pk_split_queries(
        &self,
        table: &str,
        split_pk: &str,
        splits: usize,
    ) -> Result<Vec<String>, AddaxException> {
        let conn = open_sqlite_readonly(&self.db_path)?;
        let quoted_pk = DataBaseType::SQLite.quote_identifier(split_pk, false);
        let min_max_sql = build_min_max_sql(&quoted_pk, table, self.where_clause.as_deref());

        let mut stmt = conn.prepare(&min_max_sql).map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to prepare splitPk range query '{min_max_sql}': {err}"),
            )
        })?;
        let mut rows = stmt.query([]).map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to execute splitPk range query '{min_max_sql}': {err}"),
            )
        })?;

        let (min_opt, max_opt) = match rows.next().map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to fetch splitPk range row: {err}"),
            )
        })? {
            Some(row) => {
                let min_v = match row.get_ref(0) {
                    Ok(ValueRef::Integer(i)) => Some(i),
                    _ => None,
                };
                let max_v = match row.get_ref(1) {
                    Ok(ValueRef::Integer(i)) => Some(i),
                    _ => None,
                };
                (min_v, max_v)
            }
            None => (None, None),
        };

        let (Some(min_val), Some(max_val)) = (min_opt, max_opt) else {
            return Ok(vec![build_select_sql(
                &self.columns,
                table,
                self.where_clause.as_deref(),
                None,
            )?]);
        };

        if min_val >= max_val {
            return Ok(vec![build_select_sql(
                &self.columns,
                table,
                self.where_clause.as_deref(),
                None,
            )?]);
        }

        let ranges = build_split_ranges(min_val, max_val, splits);
        let cols = self.columns.join(",");
        let (prefix, sep) = match self.where_clause.as_deref() {
            Some(w) => (format!("SELECT {cols} FROM {table} WHERE (({w}))"), " AND "),
            None => (format!("SELECT {cols} FROM {table} "), " WHERE "),
        };

        let mut queries = Vec::with_capacity(ranges.len() + 1);
        for range in ranges {
            queries.push(format!(
                "{prefix}{sep}{}",
                range.to_where_clause(&quoted_pk)
            ));
        }

        // Check whether splitPk contains NULL rows so they are never silently dropped.
        let null_sql = match self.where_clause.as_deref() {
            Some(w) => format!("SELECT COUNT(*) FROM {table} WHERE ({w}) AND {quoted_pk} IS NULL"),
            None => format!("SELECT COUNT(*) FROM {table} WHERE {quoted_pk} IS NULL"),
        };
        let null_count: i64 = conn
            .query_row(&null_sql, [], |row| row.get(0))
            .map_err(|err| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Failed to check NULL splitPk rows '{null_sql}': {err}"),
                )
            })?;
        if null_count > 0 {
            queries.push(format!("{prefix}{sep}{quoted_pk} IS NULL"));
        }

        Ok(queries)
    }
}

/// Task-level SQLite reader executing a single slice query (`SqliteReader.Task`).
#[derive(Debug, Clone)]
pub struct SqliteReaderTask {
    db_path: String,
    query_sql: String,
}

impl SqliteReaderTask {
    /// Constructs a [`SqliteReaderTask`] from a split slice [`Configuration`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `jdbcUrl` or `querySql` is missing or invalid.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let jdbc_url = slice_config
            .get_necessary_value(key::JDBC_URL)
            .map_err(config_err_to_addax)?;
        let db_path = parse_sqlite_path(&jdbc_url)?;
        let query_sql = slice_config
            .get_necessary_value(key::QUERY_SQL)
            .map_err(config_err_to_addax)?;
        Ok(Self { db_path, query_sql })
    }

    /// Executes the slice SQL query and emits each row as a [`DefaultRecord`] to `emitter`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on connection errors, SQL errors (e.g., missing table),
    /// or downstream transport errors.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn RdbmsLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            LOGGER,
            &format!("Begin reading SQLite query: [{}]", self.query_sql),
        );

        let conn = open_sqlite_readonly(&self.db_path)?;
        let mut stmt = conn.prepare(&self.query_sql).map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to prepare SQLite query '{}': {err}", self.query_sql),
            )
        })?;

        let col_count = stmt.column_count();
        let decl_hints: Vec<DeclHint> = stmt
            .columns()
            .iter()
            .map(|c| DeclHint::from_decl_type(c.decl_type()))
            .collect();

        let mut rows = stmt.query([]).map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to execute SQLite query '{}': {err}", self.query_sql),
            )
        })?;

        let mut emitted: usize = 0;
        while let Some(row) = rows.next().map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to read next SQLite row: {err}"),
            )
        })? {
            let mut record = DefaultRecord::new();
            for idx in 0..col_count {
                let value_ref = row.get_ref(idx).map_err(|err| {
                    AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("Failed to read SQLite column {idx}: {err}"),
                    )
                })?;
                let hint = decl_hints.get(idx).copied().unwrap_or(DeclHint::Other);
                let column = sqlite_value_to_column(value_ref, hint)?;
                record.add_column(column);
            }
            emitter.send(record)?;
            emitted += 1;
        }

        logger.info(
            LOGGER,
            &format!("Finished reading SQLite query: emitted {emitted} record(s)"),
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeclHint {
    Boolean,
    Decimal,
    Integer,
    Real,
    Blob,
    Other,
}

impl DeclHint {
    fn from_decl_type(decl: Option<&str>) -> Self {
        let Some(raw) = decl else {
            return Self::Other;
        };
        let base = raw
            .split('(')
            .next()
            .unwrap_or(raw)
            .trim()
            .to_ascii_uppercase();
        match base.as_str() {
            "BOOL" | "BOOLEAN" => Self::Boolean,
            "DECIMAL" | "NUMERIC" => Self::Decimal,
            "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT" => Self::Integer,
            "REAL" | "FLOAT" | "DOUBLE" | "DOUBLE PRECISION" => Self::Real,
            "BLOB" | "BINARY" | "VARBINARY" => Self::Blob,
            _ => Self::Other,
        }
    }
}

fn sqlite_value_to_column(value: ValueRef<'_>, hint: DeclHint) -> Result<Column, AddaxException> {
    match value {
        ValueRef::Null => Ok(match hint {
            DeclHint::Boolean => Column::null_bool(),
            DeclHint::Decimal | DeclHint::Real => Column::null_double(),
            DeclHint::Integer => Column::null_long(),
            DeclHint::Blob => Column::null_bytes(),
            DeclHint::Other => Column::null_string(),
        }),
        ValueRef::Integer(i) => Ok(match hint {
            DeclHint::Boolean => Column::from_bool(Some(i != 0)),
            DeclHint::Decimal => Column::from_double_i64(Some(i)),
            _ => Column::from_i64(Some(i)),
        }),
        ValueRef::Real(f) => {
            if f.is_finite() {
                Column::from_f64(Some(f)).map_err(element_err_to_addax)
            } else {
                Ok(Column::from_double_str(Some(f.to_string())))
            }
        }
        ValueRef::Text(bytes) => {
            let text = String::from_utf8_lossy(bytes).into_owned();
            if hint == DeclHint::Decimal {
                Ok(Column::from_double_str(Some(text)))
            } else {
                Ok(Column::from_string(Some(text)))
            }
        }
        ValueRef::Blob(bytes) => Ok(Column::from_bytes(Some(bytes.to_vec()))),
    }
}

pub(crate) fn extract_connection_conf(
    config: &Configuration,
) -> Result<Option<Configuration>, AddaxException> {
    let Some(val) = config.get(key::CONNECTION).map_err(config_err_to_addax)? else {
        return Ok(None);
    };
    match val {
        Value::Object(_) => config
            .get_configuration(key::CONNECTION)
            .map_err(config_err_to_addax),
        Value::Array(arr) => {
            if arr.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "Configuration item 'connection' cannot be an empty list",
                ));
            }
            config
                .get_configuration("connection[0]")
                .map_err(config_err_to_addax)
        }
        _ => Err(AddaxException::new(
            ErrorCode::ConfigError,
            "Configuration item 'connection' must be an object or array",
        )),
    }
}

pub(crate) fn extract_jdbc_url(
    config: &Configuration,
    conn_conf: Option<&Configuration>,
) -> Result<String, AddaxException> {
    if let Some(url) = conn_conf.and_then(|conn| extract_jdbc_url_from_conf(conn).transpose()) {
        return url;
    }

    let top_level = config
        .get_string(key::JDBC_URL)
        .map_err(config_err_to_addax)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    top_level.ok_or_else(|| AddaxException::missing_config(key::JDBC_URL))
}

fn extract_jdbc_url_from_conf(conf: &Configuration) -> Result<Option<String>, AddaxException> {
    let Some(val) = conf.get(key::JDBC_URL).map_err(config_err_to_addax)? else {
        return Ok(None);
    };
    match val {
        Value::String(s) if !s.trim().is_empty() => Ok(Some(s.trim().to_owned())),
        Value::Array(arr) => {
            let first = arr
                .first()
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            match first {
                Some(url) => Ok(Some(url)),
                None => Err(AddaxException::missing_config(key::JDBC_URL)),
            }
        }
        _ => Ok(None),
    }
}

pub(crate) fn extract_string_list(
    config: &Configuration,
    conn_conf: Option<&Configuration>,
    field: &str,
) -> Result<Vec<String>, AddaxException> {
    if let Some(conn) = conn_conf {
        let from_conn = extract_field_as_strings(conn, field)?;
        if !from_conn.is_empty() {
            return Ok(from_conn);
        }
    }
    extract_field_as_strings(config, field)
}

fn extract_field_as_strings(
    conf: &Configuration,
    field: &str,
) -> Result<Vec<String>, AddaxException> {
    let Some(val) = conf.get(field).map_err(config_err_to_addax)? else {
        return Ok(Vec::new());
    };
    match val {
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                if let Some(s) = item.as_str() {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        out.push(trimmed.to_owned());
                    }
                }
            }
            Ok(out)
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![trimmed.to_owned()])
            }
        }
        _ => Err(AddaxException::illegal_config_value(field, val)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_sqlite_path_handles_jdbc_raw_and_errors() {
        assert_eq!(
            parse_sqlite_path("jdbc:sqlite:/tmp/sample.db")
                .ok()
                .as_deref(),
            Some("/tmp/sample.db")
        );
        assert_eq!(
            parse_sqlite_path("JDBC:SQLITE:/tmp/a.db?mode=ro")
                .ok()
                .as_deref(),
            Some("/tmp/a.db")
        );
        assert_eq!(
            parse_sqlite_path("jdbc:sqlite::memory:").ok().as_deref(),
            Some(":memory:")
        );
        assert_eq!(
            parse_sqlite_path("/var/data/app.sqlite").ok().as_deref(),
            Some("/var/data/app.sqlite")
        );
        assert!(parse_sqlite_path("").is_err());
        assert!(parse_sqlite_path("jdbc:sqlite:").is_err());
        assert!(parse_sqlite_path("jdbc:mysql://localhost:3306/db").is_err());
    }
}

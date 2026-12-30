//! SQLite Writer plugin (`SqliteWriterJob` and `SqliteWriterTask`) ported from
//! `sqlitewriter` (`SqliteWriter.java`), `CommonRdbmsWriter`, and `WriterUtil`.

use rdx_config::Configuration;
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, params_from_iter};
use serde_json::json;

use crate::db_type::DataBaseType;
use crate::sql_builder::{build_write_sql, render_pre_or_post_sqls};
use crate::sqlite_reader::{
    extract_connection_conf, extract_jdbc_url, extract_string_list, parse_sqlite_path,
};
use crate::table_expand::TableExpandUtil;
use crate::traits::{RdbmsLogger, RecordStream, config_err_to_addax, element_err_to_addax};

const LOGGER: &str = "SqliteWriter";

fn open_sqlite_readwrite(db_path: &str) -> Result<Connection, AddaxException> {
    if db_path == ":memory:" {
        return Connection::open_in_memory().map_err(|err| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("Failed to open in-memory SQLite database: {err}"),
            )
        });
    }
    Connection::open(db_path).map_err(|err| {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!("Failed to open SQLite database '{db_path}': {err}"),
        )
    })
}

fn execute_sql_list(conn: &Connection, sqls: &[String]) -> Result<(), AddaxException> {
    for sql in sqls {
        if sql.trim().is_empty() {
            continue;
        }
        conn.execute_batch(sql).map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to execute SQLite statement '{sql}': {err}"),
            )
        })?;
    }
    Ok(())
}

/// Job-level coordinator for writing to SQLite (`SqliteWriter.Job`).
#[derive(Debug, Clone)]
pub struct SqliteWriterJob {
    config: Configuration,
    jdbc_url: String,
    db_path: String,
    tables: Vec<String>,
    columns: Vec<String>,
    pre_sqls: Vec<String>,
    post_sqls: Vec<String>,
    batch_size: usize,
    write_mode: String,
}

impl SqliteWriterJob {
    /// Creates a new [`SqliteWriterJob`] from its plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            jdbc_url: String::new(),
            db_path: String::new(),
            tables: Vec::new(),
            columns: Vec::new(),
            pre_sqls: Vec::new(),
            post_sqls: Vec::new(),
            batch_size: constant::DEFAULT_BATCH_SIZE,
            write_mode: "insert".to_owned(),
        }
    }

    /// Validates configuration (`connection`/`jdbcUrl`, `table`, `column`, `writeMode`,
    /// `batchSize`, `preSql`, `postSql`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing required keys or invalid parameter values.
    pub fn init(&mut self, logger: &dyn RdbmsLogger) -> Result<(), AddaxException> {
        let conn_conf = extract_connection_conf(&self.config)?;
        let jdbc_url = extract_jdbc_url(&self.config, conn_conf.as_ref())?;
        let db_path = parse_sqlite_path(&jdbc_url)?;

        let raw_tables = extract_string_list(&self.config, conn_conf.as_ref(), key::TABLE)?;
        if raw_tables.is_empty() {
            return Err(AddaxException::missing_config(key::TABLE));
        }
        let tables = TableExpandUtil::expand_table_conf(DataBaseType::SQLite, &raw_tables);

        let columns = self
            .config
            .get_string_list(key::COLUMN)
            .map_err(config_err_to_addax)?;
        if columns.is_empty() {
            return Err(AddaxException::missing_config(key::COLUMN));
        }

        let batch_size = self
            .config
            .get_int_or(key::BATCH_SIZE, constant::DEFAULT_BATCH_SIZE as i32)
            .map_err(config_err_to_addax)?;
        if batch_size < 1 {
            return Err(AddaxException::illegal_config_value(
                key::BATCH_SIZE,
                batch_size,
            ));
        }

        let write_mode = self
            .config
            .get_unnecessary_value(key::WRITE_MODE, "insert")
            .map_err(config_err_to_addax)?;
        validate_sqlite_write_mode(&write_mode)?;

        self.jdbc_url = jdbc_url;
        self.db_path = db_path;
        self.tables = tables;
        self.columns = columns;
        self.batch_size = usize::try_from(batch_size).unwrap_or(constant::DEFAULT_BATCH_SIZE);
        self.write_mode = write_mode.trim().to_owned();
        self.pre_sqls = self
            .config
            .get_string_list(key::PRE_SQL)
            .map_err(config_err_to_addax)?;
        self.post_sqls = self
            .config
            .get_string_list(key::POST_SQL)
            .map_err(config_err_to_addax)?;

        logger.info(
            LOGGER,
            &format!(
                "Initialized SqliteWriterJob (path={}, tables={}, writeMode={}, batchSize={})",
                self.db_path,
                self.tables.len(),
                self.write_mode,
                self.batch_size
            ),
        );
        Ok(())
    }

    /// Executes job-level `preSql` for single-table writes (matching Addax `CommonRdbmsWriter.Job`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if connecting or executing `preSql` fails.
    pub fn prepare(&mut self, logger: &dyn RdbmsLogger) -> Result<(), AddaxException> {
        if self.tables.len() == 1 && !self.pre_sqls.is_empty() {
            let rendered = render_pre_or_post_sqls(&self.pre_sqls, &self.tables[0]);
            logger.info(
                LOGGER,
                &format!("Executing {} job-level preSql statement(s)", rendered.len()),
            );
            let conn = open_sqlite_readwrite(&self.db_path)?;
            execute_sql_list(&conn, &rendered)?;
        }
        Ok(())
    }

    /// Splits the writer job into `mandatory_number` slice [`Configuration`]s matching
    /// `WriterUtil.doSplit`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `mandatory_number == 0` or if multi-table count
    /// does not match `mandatory_number`.
    pub fn split(
        &self,
        mandatory_number: usize,
        _logger: &dyn RdbmsLogger,
    ) -> Result<Vec<Configuration>, AddaxException> {
        if mandatory_number == 0 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "mandatory_number must be greater than or equal to 1",
            ));
        }

        let mut slices = Vec::with_capacity(mandatory_number);
        if self.tables.len() == 1 {
            for _ in 0..mandatory_number {
                slices.push(self.build_slice_config(&self.tables[0], &[], &[])?);
            }
            return Ok(slices);
        }

        if self.tables.len() != mandatory_number {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "The number of writing tables({}) is NOT equal to the number of channels({}).",
                    self.tables.len(),
                    mandatory_number
                ),
            ));
        }

        for table in &self.tables {
            let pre = render_pre_or_post_sqls(&self.pre_sqls, table);
            let post = render_pre_or_post_sqls(&self.post_sqls, table);
            slices.push(self.build_slice_config(table, &pre, &post)?);
        }
        Ok(slices)
    }

    /// Executes job-level `postSql` for single-table writes.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if connecting or executing `postSql` fails.
    pub fn post(&mut self, logger: &dyn RdbmsLogger) -> Result<(), AddaxException> {
        if self.tables.len() == 1 && !self.post_sqls.is_empty() {
            let rendered = render_pre_or_post_sqls(&self.post_sqls, &self.tables[0]);
            logger.info(
                LOGGER,
                &format!(
                    "Executing {} job-level postSql statement(s)",
                    rendered.len()
                ),
            );
            let conn = open_sqlite_readwrite(&self.db_path)?;
            execute_sql_list(&conn, &rendered)?;
        }
        Ok(())
    }

    fn build_slice_config(
        &self,
        table: &str,
        pre_sqls: &[String],
        post_sqls: &[String],
    ) -> Result<Configuration, AddaxException> {
        let mut slice = Configuration::new_default();
        slice
            .set(key::JDBC_URL, json!(self.jdbc_url))
            .map_err(config_err_to_addax)?;
        slice
            .set(key::TABLE, json!(table))
            .map_err(config_err_to_addax)?;
        slice
            .set(key::COLUMN, json!(self.columns))
            .map_err(config_err_to_addax)?;
        slice
            .set(key::BATCH_SIZE, json!(self.batch_size))
            .map_err(config_err_to_addax)?;
        slice
            .set(key::WRITE_MODE, json!(self.write_mode))
            .map_err(config_err_to_addax)?;
        slice
            .set(key::PRE_SQL, json!(pre_sqls))
            .map_err(config_err_to_addax)?;
        slice
            .set(key::POST_SQL, json!(post_sqls))
            .map_err(config_err_to_addax)?;
        Ok(slice)
    }
}

/// Task-level SQLite writer executing batched transactional writes (`SqliteWriter.Task`).
#[derive(Debug, Clone)]
pub struct SqliteWriterTask {
    db_path: String,
    table: String,
    columns: Vec<String>,
    pre_sqls: Vec<String>,
    post_sqls: Vec<String>,
    batch_size: usize,
    write_mode: String,
}

impl SqliteWriterTask {
    /// Creates a [`SqliteWriterTask`] from a slice [`Configuration`].
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if required keys (`jdbcUrl`, `table`, `column`) are missing
    /// or `writeMode`/`batchSize` are invalid.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let jdbc_url = slice_config
            .get_necessary_value(key::JDBC_URL)
            .map_err(config_err_to_addax)?;
        let db_path = parse_sqlite_path(&jdbc_url)?;
        let table = slice_config
            .get_necessary_value(key::TABLE)
            .map_err(config_err_to_addax)?;
        let columns = slice_config
            .get_string_list(key::COLUMN)
            .map_err(config_err_to_addax)?;
        if columns.is_empty() {
            return Err(AddaxException::missing_config(key::COLUMN));
        }

        let batch_size = slice_config
            .get_int_or(key::BATCH_SIZE, constant::DEFAULT_BATCH_SIZE as i32)
            .map_err(config_err_to_addax)?;
        if batch_size < 1 {
            return Err(AddaxException::illegal_config_value(
                key::BATCH_SIZE,
                batch_size,
            ));
        }

        let write_mode = slice_config
            .get_unnecessary_value(key::WRITE_MODE, "insert")
            .map_err(config_err_to_addax)?;
        validate_sqlite_write_mode(&write_mode)?;

        let pre_sqls = slice_config
            .get_string_list(key::PRE_SQL)
            .map_err(config_err_to_addax)?;
        let post_sqls = slice_config
            .get_string_list(key::POST_SQL)
            .map_err(config_err_to_addax)?;

        Ok(Self {
            db_path,
            table,
            columns,
            pre_sqls,
            post_sqls,
            batch_size: usize::try_from(batch_size).unwrap_or(constant::DEFAULT_BATCH_SIZE),
            write_mode: write_mode.trim().to_owned(),
        })
    }

    /// Executes task-level `preSql` statements, if any.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if execution fails.
    pub fn prepare(&self, logger: &dyn RdbmsLogger) -> Result<(), AddaxException> {
        if !self.pre_sqls.is_empty() {
            let rendered = render_pre_or_post_sqls(&self.pre_sqls, &self.table);
            logger.info(
                LOGGER,
                &format!(
                    "Executing {} task-level preSql statement(s)",
                    rendered.len()
                ),
            );
            let conn = open_sqlite_readwrite(&self.db_path)?;
            execute_sql_list(&conn, &rendered)?;
        }
        Ok(())
    }

    /// Consumes records from `stream` and writes them into SQLite in transactional batches.
    ///
    /// When a batch transaction fails (for example due to a constraint violation on one row),
    /// the batch is rolled back and retried one row at a time, routing offending rows to
    /// `stream.dirty(...)` while committing valid rows.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on connection failure, missing target table, or upstream
    /// stream errors.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn RdbmsLogger,
    ) -> Result<(), AddaxException> {
        let mut conn = open_sqlite_readwrite(&self.db_path)?;
        let table_info = inspect_table_info(&conn, &self.table)?;
        if table_info.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Target SQLite table '{}' does not exist", self.table),
            ));
        }

        let resolved_cols = resolve_target_columns(&self.columns, &table_info)?;
        let effective_write_mode = resolve_sqlite_write_mode(&self.write_mode, &table_info);
        let write_sql = build_write_sql(
            &effective_write_mode,
            DataBaseType::SQLite,
            &self.table,
            &resolved_cols,
        )?;

        logger.info(
            LOGGER,
            &format!("Writing to SQLite with SQL: [{write_sql}]"),
        );

        let mut buffer: Vec<DefaultRecord> = Vec::with_capacity(self.batch_size);
        let mut total_written: usize = 0;

        while let Some(record) = stream.next_record()? {
            buffer.push(record);
            if buffer.len() >= self.batch_size {
                total_written += flush_batch(
                    &mut conn,
                    &write_sql,
                    resolved_cols.len(),
                    &mut buffer,
                    stream,
                );
            }
        }

        if !buffer.is_empty() {
            total_written += flush_batch(
                &mut conn,
                &write_sql,
                resolved_cols.len(),
                &mut buffer,
                stream,
            );
        }

        logger.info(
            LOGGER,
            &format!("Finished writing to SQLite: committed {total_written} record(s)"),
        );
        Ok(())
    }

    /// Executes task-level `postSql` statements, if any.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if execution fails.
    pub fn post(&self, logger: &dyn RdbmsLogger) -> Result<(), AddaxException> {
        if !self.post_sqls.is_empty() {
            let rendered = render_pre_or_post_sqls(&self.post_sqls, &self.table);
            logger.info(
                LOGGER,
                &format!(
                    "Executing {} task-level postSql statement(s)",
                    rendered.len()
                ),
            );
            let conn = open_sqlite_readwrite(&self.db_path)?;
            execute_sql_list(&conn, &rendered)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct TableColumnInfo {
    name: String,
    pk_order: i32,
}

fn inspect_table_info(
    conn: &Connection,
    table: &str,
) -> Result<Vec<TableColumnInfo>, AddaxException> {
    let unquoted = table
        .trim()
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .map(|s| s.replace("\"\"", "\""))
        .unwrap_or_else(|| table.trim().to_owned());
    let escaped = unquoted.replace('"', "\"\"");
    let pragma = format!("PRAGMA table_info(\"{escaped}\")");
    let mut stmt = conn.prepare(&pragma).map_err(|err| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Failed to inspect SQLite table '{table}': {err}"),
        )
    })?;
    let mut rows = stmt.query([]).map_err(|err| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Failed to query PRAGMA table_info for '{table}': {err}"),
        )
    })?;

    let mut cols = Vec::new();
    while let Some(row) = rows.next().map_err(|err| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Failed to read PRAGMA table_info row for '{table}': {err}"),
        )
    })? {
        let name: String = row.get(1).map_err(|err| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("Failed to read column name from table_info: {err}"),
            )
        })?;
        let pk_order: i32 = row.get(5).unwrap_or(0);
        cols.push(TableColumnInfo { name, pk_order });
    }
    Ok(cols)
}

fn resolve_target_columns(
    configured: &[String],
    table_info: &[TableColumnInfo],
) -> Result<Vec<String>, AddaxException> {
    if configured.len() == 1 && configured[0].trim() == "*" {
        return Ok(table_info
            .iter()
            .map(|c| DataBaseType::SQLite.quote_identifier(&c.name, false))
            .collect());
    }
    if configured.is_empty() {
        return Err(AddaxException::missing_config(key::COLUMN));
    }
    Ok(configured
        .iter()
        .map(|c| DataBaseType::SQLite.quote_identifier(c.trim(), false))
        .collect())
}

fn validate_sqlite_write_mode(write_mode: &str) -> Result<(), AddaxException> {
    let lower = write_mode.trim().to_ascii_lowercase();
    if lower == "insert"
        || lower == "replace"
        || lower == "ignore"
        || lower == "insert or ignore"
        || lower == "update"
        || lower == "upsert"
        || lower.starts_with("update(")
        || lower.starts_with("upsert(")
        || lower.starts_with("update ")
        || lower.starts_with("upsert ")
    {
        Ok(())
    } else {
        Err(AddaxException::illegal_config_value(
            key::WRITE_MODE,
            write_mode,
        ))
    }
}

fn resolve_sqlite_write_mode(write_mode: &str, table_info: &[TableColumnInfo]) -> String {
    let trimmed = write_mode.trim();
    let lower = trimmed.to_ascii_lowercase();

    if lower == "ignore" {
        return "insert or ignore".to_owned();
    }

    if lower == "update" || lower == "upsert" {
        let mut pks: Vec<&TableColumnInfo> = table_info.iter().filter(|c| c.pk_order > 0).collect();
        pks.sort_by_key(|c| c.pk_order);
        if !pks.is_empty() {
            let pk_cols: Vec<String> = pks
                .iter()
                .map(|c| DataBaseType::SQLite.quote_identifier(&c.name, false))
                .collect();
            return format!("update({})", pk_cols.join(","));
        }
        return "replace".to_owned();
    }

    trimmed.to_owned()
}

fn flush_batch(
    conn: &mut Connection,
    write_sql: &str,
    expected_cols: usize,
    buffer: &mut Vec<DefaultRecord>,
    stream: &mut dyn RecordStream,
) -> usize {
    let records = std::mem::take(buffer);
    let batch_len = records.len();

    let batch_result: Result<(), String> = (|| {
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        {
            let mut stmt = tx.prepare_cached(write_sql).map_err(|e| e.to_string())?;
            for rec in &records {
                let params = record_to_sql_values(rec, expected_cols).map_err(|e| e.to_string())?;
                stmt.execute(params_from_iter(params.iter()))
                    .map_err(|e| e.to_string())?;
            }
        }
        tx.commit().map_err(|e| e.to_string())?;
        Ok(())
    })();

    if batch_result.is_ok() {
        return batch_len;
    }

    // Batch failed: retry row-by-row and route offending rows to dirty collector.
    let mut committed: usize = 0;
    for rec in records {
        let row_res: Result<(), String> = (|| {
            let params = record_to_sql_values(&rec, expected_cols).map_err(|e| e.to_string())?;
            let tx = conn.transaction().map_err(|e| e.to_string())?;
            {
                let mut stmt = tx.prepare_cached(write_sql).map_err(|e| e.to_string())?;
                stmt.execute(params_from_iter(params.iter()))
                    .map_err(|e| e.to_string())?;
            }
            tx.commit().map_err(|e| e.to_string())?;
            Ok(())
        })();

        match row_res {
            Ok(()) => committed += 1,
            Err(msg) => stream.dirty(rec, &msg),
        }
    }

    committed
}

fn record_to_sql_values(
    record: &DefaultRecord,
    expected_cols: usize,
) -> Result<Vec<SqlValue>, AddaxException> {
    if record.column_number() != expected_cols {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!(
                "Record column count ({}) does not match target column count ({expected_cols})",
                record.column_number()
            ),
        ));
    }

    let mut values = Vec::with_capacity(expected_cols);
    for idx in 0..expected_cols {
        let val = match record.get_column(idx) {
            None => SqlValue::Null,
            Some(col) if col.is_null() => SqlValue::Null,
            Some(col) => column_to_sql_value(col)?,
        };
        values.push(val);
    }
    Ok(values)
}

fn column_to_sql_value(col: &Column) -> Result<SqlValue, AddaxException> {
    match col {
        Column::Bool { value, .. } => Ok(match value {
            Some(b) => SqlValue::Integer(i64::from(*b)),
            None => SqlValue::Null,
        }),
        Column::Long { .. } => match col.as_long() {
            Ok(Some(v)) => Ok(SqlValue::Integer(v)),
            Ok(None) => Ok(SqlValue::Null),
            Err(_) => {
                let s = col.as_string().map_err(element_err_to_addax)?;
                Ok(s.map_or(SqlValue::Null, SqlValue::Text))
            }
        },
        Column::Double { .. } => match col.as_double().map_err(element_err_to_addax)? {
            Some(v) => Ok(SqlValue::Real(v)),
            None => Ok(SqlValue::Null),
        },
        Column::String { value, .. } => Ok(match value {
            Some(s) => SqlValue::Text(s.clone()),
            None => SqlValue::Null,
        }),
        Column::Bytes { value } => Ok(match value {
            Some(b) => SqlValue::Blob(b.clone()),
            None => SqlValue::Null,
        }),
        Column::Date { .. } => {
            let formatted = col.as_string().map_err(element_err_to_addax)?;
            Ok(formatted.map_or(SqlValue::Null, SqlValue::Text))
        }
        Column::Timestamp { value } => Ok(match value {
            Some(ts) => SqlValue::Text(ts.to_java_string()),
            None => SqlValue::Null,
        }),
    }
}

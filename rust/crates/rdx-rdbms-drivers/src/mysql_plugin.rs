//! MySQL reader and writer plugins (`mysqlreader`, `mysqlwriter`) backed by the pure-Rust
//! `mysql` crate (`minimal-rust`, no OpenSSL).

use std::time::Duration;

use mysql::prelude::Queryable;
use mysql::{OptsBuilder, Pool, PooledConn, Value as MysqlValue};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use serde_json::json;

use crate::config_util::{ReaderParams, WriterParams, parse_reader_params, parse_writer_params};
use crate::dialect::SqlDialect;
use crate::jdbc_url::JdbcEndpoint;
use crate::traits::{
    DriverLogger, RecordEmitter, RecordStream, config_err_to_addax, element_err_to_addax,
    split_configs,
};

const READER_LOGGER: &str = "MysqlReader";
const WRITER_LOGGER: &str = "MysqlWriter";

/// Addax `mysqlreader` Job coordinator.
#[derive(Debug, Clone)]
pub struct MysqlReaderJob {
    config: Configuration,
    params: Option<ReaderParams>,
}

impl MysqlReaderJob {
    /// Creates a new [`MysqlReaderJob`] from plugin job configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Validates configuration and applies Addax MySQL `fetchSize` semantics.
    ///
    /// Note: MySQL JDBC uses `fetchSize = Integer.MIN_VALUE` (streaming cursor) or
    /// `useCursorFetch=true`; matching `MysqlReader.java`, any user-configured `fetchSize`
    /// logs a warning and is forced to `-1` (ignored / streaming).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if required keys are missing or the JDBC URL is invalid.
    pub fn init(&mut self, logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        if self
            .config
            .get_int("fetchSize")
            .map_err(config_err_to_addax)?
            .is_some()
        {
            logger.warn(
                READER_LOGGER,
                "The plugin not support fetchSize config, fetchSize will be forced to -1(ignore).",
            );
        }
        let _ = self
            .config
            .set("fetchSize", json!(-1))
            .map_err(config_err_to_addax)?;

        let params = parse_reader_params(&self.config, SqlDialect::MySql)?;
        self.params = Some(params);
        Ok(())
    }

    /// Builds the `SELECT` query that will be executed by reader tasks.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] has not been called or SQL construction fails.
    pub fn build_query_sql(&self) -> Result<String, AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlReaderJob not initialized")
        })?;
        build_reader_sql(params)
    }

    /// Splits the reader job into `advice_number` slice configurations.
    #[must_use]
    pub fn split(&self, advice_number: usize) -> Vec<Configuration> {
        split_configs(&self.config, advice_number)
    }

    /// Post-execution hook.
    pub fn post(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Cleanup hook.
    pub fn destroy(&mut self) {}
}

/// Addax `mysqlreader` Task executor.
#[derive(Debug, Clone)]
pub struct MysqlReaderTask {
    config: Configuration,
    params: Option<ReaderParams>,
}

impl MysqlReaderTask {
    /// Creates a new [`MysqlReaderTask`] from a task slice configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Initializes and validates the task configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration.
    pub fn init(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = parse_reader_params(&self.config, SqlDialect::MySql)?;
        self.params = Some(params);
        Ok(())
    }

    /// Connects to MySQL, executes `preSql`, streams query rows into `emitter`, and runs `postSql`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] when the MySQL server is unreachable or authentication
    /// fails, and [`ErrorCode::ExecuteFail`] on SQL execution errors.
    pub fn start_read(
        &mut self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn DriverLogger,
    ) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlReaderTask not initialized")
        })?;
        let query_sql = build_reader_sql(params)?;

        let mut conn = connect_mysql(&params.endpoint, &params.username, &params.password)?;
        for sql in &params.pre_sql {
            conn.query_drop(sql).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("MySQL preSql failed [{sql}]: {e}"),
                )
            })?;
        }

        logger.info(READER_LOGGER, &format!("Executing query: {query_sql}"));
        let result = conn.query_iter(&query_sql).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("MySQL query failed [{query_sql}]: {e}"),
            )
        })?;

        for row_res in result {
            let row = row_res.map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("MySQL row fetch error: {e}"),
                )
            })?;
            let mut record = DefaultRecord::new();
            for idx in 0..row.len() {
                let col = match row.as_ref(idx) {
                    Some(val) => mysql_value_to_column(val),
                    None => Column::null_string(),
                };
                record.add_column(col);
            }
            emitter.send(record)?;
        }

        for sql in &params.post_sql {
            conn.query_drop(sql).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("MySQL postSql failed [{sql}]: {e}"),
                )
            })?;
        }

        Ok(())
    }

    /// Post-execution hook.
    pub fn post(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Cleanup hook.
    pub fn destroy(&mut self) {}
}

/// Addax `mysqlwriter` Job coordinator.
#[derive(Debug, Clone)]
pub struct MysqlWriterJob {
    config: Configuration,
    params: Option<WriterParams>,
}

impl MysqlWriterJob {
    /// Creates a new [`MysqlWriterJob`] from plugin job configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Validates writer configuration including `writeMode` (`insert` / `replace` / `update`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration or unsupported `writeMode`.
    pub fn init(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = parse_writer_params(&self.config, SqlDialect::MySql)?;
        let _ = SqlDialect::MySql.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        self.params = Some(params);
        Ok(())
    }

    /// Builds the parameterized `INSERT`/`REPLACE`/`ON DUPLICATE KEY UPDATE` SQL statement.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if not initialized or SQL construction fails.
    pub fn build_write_sql(&self) -> Result<String, AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterJob not initialized")
        })?;
        SqlDialect::MySql.build_write_sql(&params.table, &params.columns, &params.write_mode)
    }

    /// Executes job-level `preSql` statements against MySQL.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::ExecuteFail`] on failure.
    pub fn prepare(&mut self, logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterJob not initialized")
        })?;
        if params.pre_sql.is_empty() {
            return Ok(());
        }
        let mut conn = connect_mysql(&params.endpoint, &params.username, &params.password)?;
        for sql in &params.pre_sql {
            logger.info(WRITER_LOGGER, &format!("Executing preSql: {sql}"));
            conn.query_drop(sql).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("MySQL preSql failed [{sql}]: {e}"),
                )
            })?;
        }
        Ok(())
    }

    /// Splits the writer job into `mandatory_number` slice configurations.
    #[must_use]
    pub fn split(&self, mandatory_number: usize) -> Vec<Configuration> {
        split_configs(&self.config, mandatory_number)
    }

    /// Executes job-level `postSql` statements against MySQL.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::ExecuteFail`] on failure.
    pub fn post(&mut self, logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterJob not initialized")
        })?;
        if params.post_sql.is_empty() {
            return Ok(());
        }
        let mut conn = connect_mysql(&params.endpoint, &params.username, &params.password)?;
        for sql in &params.post_sql {
            logger.info(WRITER_LOGGER, &format!("Executing postSql: {sql}"));
            conn.query_drop(sql).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("MySQL postSql failed [{sql}]: {e}"),
                )
            })?;
        }
        Ok(())
    }

    /// Cleanup hook.
    pub fn destroy(&mut self) {}
}

/// Addax `mysqlwriter` Task executor.
#[derive(Debug, Clone)]
pub struct MysqlWriterTask {
    config: Configuration,
    params: Option<WriterParams>,
}

impl MysqlWriterTask {
    /// Creates a new [`MysqlWriterTask`] from a task slice configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Initializes and validates the writer task configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration.
    pub fn init(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = parse_writer_params(&self.config, SqlDialect::MySql)?;
        let _ = SqlDialect::MySql.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        self.params = Some(params);
        Ok(())
    }

    /// Returns `true` when `writeMode` is `"replace"` (matching `MysqlWriter.Task.supportFailOver`).
    #[must_use]
    pub fn support_fail_over(&self) -> bool {
        self.params
            .as_ref()
            .is_some_and(|p| p.write_mode.eq_ignore_ascii_case("replace"))
    }

    /// Pulls records from `stream` and writes them to MySQL in batches of `batchSize`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] when unreachable and [`ErrorCode::ExecuteFail`]
    /// on batch execution failure.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn DriverLogger,
    ) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(ErrorCode::RuntimeError, "MysqlWriterTask not initialized")
        })?;
        let write_sql = SqlDialect::MySql.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        let mut conn = connect_mysql(&params.endpoint, &params.username, &params.password)?;

        logger.info(WRITER_LOGGER, &format!("Writing with SQL: {write_sql}"));
        let mut batch: Vec<Vec<MysqlValue>> = Vec::with_capacity(params.batch_size);

        while let Some(record) = stream.next_record()? {
            match record_to_mysql_params(&record, params.columns.len()) {
                Ok(row_params) => {
                    batch.push(row_params);
                    if batch.len() >= params.batch_size {
                        flush_mysql_batch(&mut conn, &write_sql, &mut batch)?;
                    }
                }
                Err(err) => {
                    stream.dirty(record, err.message());
                }
            }
        }

        if !batch.is_empty() {
            flush_mysql_batch(&mut conn, &write_sql, &mut batch)?;
        }

        Ok(())
    }

    /// Post-execution hook.
    pub fn post(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Cleanup hook.
    pub fn destroy(&mut self) {}
}

fn build_reader_sql(params: &ReaderParams) -> Result<String, AddaxException> {
    if let Some(ref query) = params.query_sql {
        return Ok(query.clone());
    }
    let table = params.table.as_deref().unwrap_or_default();
    SqlDialect::MySql.build_select_sql(table, &params.columns, params.where_clause.as_deref())
}

fn connect_mysql(
    endpoint: &JdbcEndpoint,
    username: &str,
    password: &str,
) -> Result<PooledConn, AddaxException> {
    let mut builder = OptsBuilder::new()
        .ip_or_hostname(Some(endpoint.host.clone()))
        .tcp_port(endpoint.port)
        .tcp_connect_timeout(Some(Duration::from_secs(5)));

    if !endpoint.database.is_empty() {
        builder = builder.db_name(Some(endpoint.database.clone()));
    }
    if !username.is_empty() {
        builder = builder.user(Some(username.to_string()));
    }
    if !password.is_empty() {
        builder = builder.pass(Some(password.to_string()));
    }

    let pool = Pool::new(builder).map_err(|e| {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!(
                "Failed to create MySQL pool for {}:{}: {e}",
                endpoint.host, endpoint.port
            ),
        )
    })?;
    pool.get_conn().map_err(|e| {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!(
                "Failed to connect to MySQL {}:{}: {e}",
                endpoint.host, endpoint.port
            ),
        )
    })
}

fn flush_mysql_batch(
    conn: &mut PooledConn,
    write_sql: &str,
    batch: &mut Vec<Vec<MysqlValue>>,
) -> Result<(), AddaxException> {
    let rows = std::mem::take(batch);
    conn.exec_batch(write_sql, rows).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("MySQL batch write failed: {e}"),
        )
    })
}

fn mysql_value_to_column(value: &MysqlValue) -> Column {
    match value {
        MysqlValue::NULL => Column::null_string(),
        MysqlValue::Bytes(bytes) => match String::from_utf8(bytes.clone()) {
            Ok(s) => Column::from_string(Some(s)),
            Err(_) => Column::from_bytes(Some(bytes.clone())),
        },
        MysqlValue::Int(v) => Column::from_i64(Some(*v)),
        MysqlValue::UInt(v) => match i64::try_from(*v) {
            Ok(i) => Column::from_i64(Some(i)),
            Err(_) => Column::from_string(Some(v.to_string())),
        },
        MysqlValue::Float(v) => Column::from_f64(Some(f64::from(*v)))
            .unwrap_or_else(|_| Column::from_double_str(Some(v.to_string()))),
        MysqlValue::Double(v) => Column::from_f64(Some(*v))
            .unwrap_or_else(|_| Column::from_double_str(Some(v.to_string()))),
        MysqlValue::Date(year, month, day, hour, min, sec, micros) => {
            let formatted = if *hour == 0 && *min == 0 && *sec == 0 && *micros == 0 {
                format!("{year:04}-{month:02}-{day:02}")
            } else if *micros == 0 {
                format!("{year:04}-{month:02}-{day:02} {hour:02}:{min:02}:{sec:02}")
            } else {
                format!("{year:04}-{month:02}-{day:02} {hour:02}:{min:02}:{sec:02}.{micros:06}")
            };
            Column::from_string(Some(formatted))
        }
        MysqlValue::Time(is_neg, days, hours, mins, secs, micros) => {
            let total_hours = u64::from(*days) * 24 + u64::from(*hours);
            let sign = if *is_neg { "-" } else { "" };
            let formatted = if *micros == 0 {
                format!("{sign}{total_hours:02}:{mins:02}:{secs:02}")
            } else {
                format!("{sign}{total_hours:02}:{mins:02}:{secs:02}.{micros:06}")
            };
            Column::from_string(Some(formatted))
        }
    }
}

fn record_to_mysql_params(
    record: &DefaultRecord,
    expected_cols: usize,
) -> Result<Vec<MysqlValue>, AddaxException> {
    if record.column_number() != expected_cols {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!(
                "Column count mismatch: expected {expected_cols}, got {}",
                record.column_number()
            ),
        ));
    }

    let mut params = Vec::with_capacity(expected_cols);
    for idx in 0..expected_cols {
        let Some(col) = record.get_column(idx) else {
            params.push(MysqlValue::NULL);
            continue;
        };
        let val = match col.column_type() {
            ColumnType::Null | ColumnType::Bad => MysqlValue::NULL,
            ColumnType::Long | ColumnType::Int => {
                match col.as_long().map_err(element_err_to_addax)? {
                    Some(v) => MysqlValue::Int(v),
                    None => MysqlValue::NULL,
                }
            }
            ColumnType::Double => match col.as_double().map_err(element_err_to_addax)? {
                Some(v) => MysqlValue::Double(v),
                None => MysqlValue::NULL,
            },
            ColumnType::Bool => match col.as_boolean().map_err(element_err_to_addax)? {
                Some(v) => MysqlValue::Int(i64::from(v)),
                None => MysqlValue::NULL,
            },
            ColumnType::Bytes => match col.as_bytes().map_err(element_err_to_addax)? {
                Some(v) => MysqlValue::Bytes(v),
                None => MysqlValue::NULL,
            },
            ColumnType::String
            | ColumnType::Date
            | ColumnType::Timestamp
            | ColumnType::Array
            | ColumnType::JavaObject => match col.as_string().map_err(element_err_to_addax)? {
                Some(s) => MysqlValue::Bytes(s.into_bytes()),
                None => MysqlValue::NULL,
            },
        };
        params.push(val);
    }
    Ok(params)
}

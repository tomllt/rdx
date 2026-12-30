//! PostgreSQL reader and writer plugins (`postgresqlreader`, `postgresqlwriter`) backed by
//! the pure-Rust `postgres` crate (`NoTls`).

use std::time::Duration;

use postgres::types::{ToSql, Type as PgType};
use postgres::{Client, Config as PgConfig, NoTls, Row};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};

use crate::config_util::{ReaderParams, WriterParams, parse_reader_params, parse_writer_params};
use crate::dialect::SqlDialect;
use crate::jdbc_url::JdbcEndpoint;
use crate::traits::{
    DriverLogger, RecordEmitter, RecordStream, element_err_to_addax, split_configs,
};

const READER_LOGGER: &str = "PostgresqlReader";
const WRITER_LOGGER: &str = "PostgresqlWriter";

/// Addax `postgresqlreader` Job coordinator.
#[derive(Debug, Clone)]
pub struct PostgresqlReaderJob {
    config: Configuration,
    params: Option<ReaderParams>,
}

impl PostgresqlReaderJob {
    /// Creates a new [`PostgresqlReaderJob`] from plugin job configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Validates configuration including `fetchSize >= 1` (matching `PostgresqlReader.java`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration or `fetchSize < 1`.
    pub fn init(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = parse_reader_params(&self.config, SqlDialect::PostgreSql)?;
        if params.fetch_size < 1 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "the fetchSize can not be less than 1.",
            ));
        }
        self.params = Some(params);
        Ok(())
    }

    /// Builds the `SELECT` query for PostgreSQL.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if not initialized or SQL construction fails.
    pub fn build_query_sql(&self) -> Result<String, AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlReaderJob not initialized",
            )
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

/// Addax `postgresqlreader` Task executor.
#[derive(Debug, Clone)]
pub struct PostgresqlReaderTask {
    config: Configuration,
    params: Option<ReaderParams>,
}

impl PostgresqlReaderTask {
    /// Creates a new [`PostgresqlReaderTask`] from a task slice configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Initializes and validates the reader task configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration.
    pub fn init(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = parse_reader_params(&self.config, SqlDialect::PostgreSql)?;
        if params.fetch_size < 1 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "the fetchSize can not be less than 1.",
            ));
        }
        self.params = Some(params);
        Ok(())
    }

    /// Connects to PostgreSQL, executes `preSql`, queries rows into `emitter`, and runs `postSql`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] when PostgreSQL is unreachable and
    /// [`ErrorCode::ExecuteFail`] on SQL errors.
    pub fn start_read(
        &mut self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn DriverLogger,
    ) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlReaderTask not initialized",
            )
        })?;
        let query_sql = build_reader_sql(params)?;

        let mut client = connect_postgres(&params.endpoint, &params.username, &params.password)?;
        for sql in &params.pre_sql {
            client.batch_execute(sql).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("PostgreSQL preSql failed [{sql}]: {e}"),
                )
            })?;
        }

        logger.info(READER_LOGGER, &format!("Executing query: {query_sql}"));
        let rows = client.query(&query_sql, &[]).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("PostgreSQL query failed [{query_sql}]: {e}"),
            )
        })?;

        for row in rows {
            match pg_row_to_record(&row) {
                Ok(record) => emitter.send(record)?,
                Err(err) => emitter.dirty(None, err.message()),
            }
        }

        for sql in &params.post_sql {
            client.batch_execute(sql).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("PostgreSQL postSql failed [{sql}]: {e}"),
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

/// Addax `postgresqlwriter` Job coordinator.
#[derive(Debug, Clone)]
pub struct PostgresqlWriterJob {
    config: Configuration,
    params: Option<WriterParams>,
}

impl PostgresqlWriterJob {
    /// Creates a new [`PostgresqlWriterJob`] from plugin job configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Validates configuration and `writeMode` (`insert` or `update(...)`, matching
    /// `PostgresqlWriter.java`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration or unsupported `writeMode`.
    pub fn init(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = parse_writer_params(&self.config, SqlDialect::PostgreSql)?;
        let _ = SqlDialect::PostgreSql.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        self.params = Some(params);
        Ok(())
    }

    /// Builds the `$1, $2, ...` parameterized `INSERT` or `ON CONFLICT` SQL statement.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if not initialized or SQL construction fails.
    pub fn build_write_sql(&self) -> Result<String, AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterJob not initialized",
            )
        })?;
        SqlDialect::PostgreSql.build_write_sql(&params.table, &params.columns, &params.write_mode)
    }

    /// Executes job-level `preSql` statements against PostgreSQL.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::ExecuteFail`] on failure.
    pub fn prepare(&mut self, logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterJob not initialized",
            )
        })?;
        if params.pre_sql.is_empty() {
            return Ok(());
        }
        let mut client = connect_postgres(&params.endpoint, &params.username, &params.password)?;
        for sql in &params.pre_sql {
            logger.info(WRITER_LOGGER, &format!("Executing preSql: {sql}"));
            client.batch_execute(sql).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("PostgreSQL preSql failed [{sql}]: {e}"),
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

    /// Executes job-level `postSql` statements against PostgreSQL.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::ExecuteFail`] on failure.
    pub fn post(&mut self, logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterJob not initialized",
            )
        })?;
        if params.post_sql.is_empty() {
            return Ok(());
        }
        let mut client = connect_postgres(&params.endpoint, &params.username, &params.password)?;
        for sql in &params.post_sql {
            logger.info(WRITER_LOGGER, &format!("Executing postSql: {sql}"));
            client.batch_execute(sql).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("PostgreSQL postSql failed [{sql}]: {e}"),
                )
            })?;
        }
        Ok(())
    }

    /// Cleanup hook.
    pub fn destroy(&mut self) {}
}

/// Addax `postgresqlwriter` Task executor.
#[derive(Debug, Clone)]
pub struct PostgresqlWriterTask {
    config: Configuration,
    params: Option<WriterParams>,
}

impl PostgresqlWriterTask {
    /// Creates a new [`PostgresqlWriterTask`] from a task slice configuration.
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
        let params = parse_writer_params(&self.config, SqlDialect::PostgreSql)?;
        let _ = SqlDialect::PostgreSql.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        self.params = Some(params);
        Ok(())
    }

    /// Pulls records from `stream` and writes them to PostgreSQL in transactional batches.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] when unreachable and [`ErrorCode::ExecuteFail`]
    /// on SQL/transaction failures.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn DriverLogger,
    ) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "PostgresqlWriterTask not initialized",
            )
        })?;
        let write_sql = SqlDialect::PostgreSql.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        let mut client = connect_postgres(&params.endpoint, &params.username, &params.password)?;

        logger.info(WRITER_LOGGER, &format!("Writing with SQL: {write_sql}"));
        let mut batch: Vec<DefaultRecord> = Vec::with_capacity(params.batch_size);

        while let Some(record) = stream.next_record()? {
            batch.push(record);
            if batch.len() >= params.batch_size {
                flush_pg_batch(
                    &mut client,
                    &write_sql,
                    params.columns.len(),
                    &mut batch,
                    stream,
                )?;
            }
        }

        if !batch.is_empty() {
            flush_pg_batch(
                &mut client,
                &write_sql,
                params.columns.len(),
                &mut batch,
                stream,
            )?;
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
    SqlDialect::PostgreSql.build_select_sql(table, &params.columns, params.where_clause.as_deref())
}

fn connect_postgres(
    endpoint: &JdbcEndpoint,
    username: &str,
    password: &str,
) -> Result<Client, AddaxException> {
    let mut cfg = PgConfig::new();
    cfg.host(&endpoint.host)
        .port(endpoint.port)
        .connect_timeout(Duration::from_secs(5));

    if !endpoint.database.is_empty() {
        cfg.dbname(&endpoint.database);
    }
    if !username.is_empty() {
        cfg.user(username);
    }
    if !password.is_empty() {
        cfg.password(password);
    }

    cfg.connect(NoTls).map_err(|e| {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!(
                "Failed to connect to PostgreSQL {}:{}: {e}",
                endpoint.host, endpoint.port
            ),
        )
    })
}

fn flush_pg_batch(
    client: &mut Client,
    write_sql: &str,
    expected_cols: usize,
    batch: &mut Vec<DefaultRecord>,
    stream: &mut dyn RecordStream,
) -> Result<(), AddaxException> {
    let records = std::mem::take(batch);
    let stmt = client.prepare(write_sql).map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("PostgreSQL prepare failed [{write_sql}]: {e}"),
        )
    })?;
    let mut tx = client.transaction().map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("PostgreSQL transaction begin failed: {e}"),
        )
    })?;

    for record in records {
        let owned_params = match record_to_pg_params(&record, expected_cols) {
            Ok(p) => p,
            Err(err) => {
                stream.dirty(record, err.message());
                continue;
            }
        };
        let param_refs: Vec<&(dyn ToSql + Sync)> = owned_params.iter().map(AsRef::as_ref).collect();
        tx.execute(&stmt, &param_refs).map_err(|e| {
            AddaxException::new(
                ErrorCode::ExecuteFail,
                format!("PostgreSQL batch execute failed: {e}"),
            )
        })?;
    }

    tx.commit().map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("PostgreSQL transaction commit failed: {e}"),
        )
    })
}

fn pg_row_to_record(row: &Row) -> Result<DefaultRecord, AddaxException> {
    let mut record = DefaultRecord::new();
    for (idx, col_info) in row.columns().iter().enumerate() {
        let col = match *col_info.type_() {
            PgType::BOOL => {
                let v: Option<bool> = row.try_get(idx).map_err(|e| {
                    AddaxException::new(ErrorCode::ConvertNotSupport, format!("PG bool error: {e}"))
                })?;
                Column::from_bool(v)
            }
            PgType::INT2 => {
                let v: Option<i16> = row.try_get(idx).map_err(|e| {
                    AddaxException::new(ErrorCode::ConvertNotSupport, format!("PG int2 error: {e}"))
                })?;
                Column::from_i64(v.map(i64::from))
            }
            PgType::INT4 => {
                let v: Option<i32> = row.try_get(idx).map_err(|e| {
                    AddaxException::new(ErrorCode::ConvertNotSupport, format!("PG int4 error: {e}"))
                })?;
                Column::from_i64(v.map(i64::from))
            }
            PgType::INT8 => {
                let v: Option<i64> = row.try_get(idx).map_err(|e| {
                    AddaxException::new(ErrorCode::ConvertNotSupport, format!("PG int8 error: {e}"))
                })?;
                Column::from_i64(v)
            }
            PgType::FLOAT4 => {
                let v: Option<f32> = row.try_get(idx).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::ConvertNotSupport,
                        format!("PG float4 error: {e}"),
                    )
                })?;
                Column::from_f64(v.map(f64::from))
                    .unwrap_or_else(|_| Column::from_double_str(v.map(|f| f.to_string())))
            }
            PgType::FLOAT8 => {
                let v: Option<f64> = row.try_get(idx).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::ConvertNotSupport,
                        format!("PG float8 error: {e}"),
                    )
                })?;
                Column::from_f64(v)
                    .unwrap_or_else(|_| Column::from_double_str(v.map(|f| f.to_string())))
            }
            PgType::BYTEA => {
                let v: Option<Vec<u8>> = row.try_get(idx).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::ConvertNotSupport,
                        format!("PG bytea error: {e}"),
                    )
                })?;
                Column::from_bytes(v)
            }
            _ => {
                let v: Option<String> = row.try_get(idx).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::ConvertNotSupport,
                        format!("PG column [{idx}] decode error: {e}"),
                    )
                })?;
                Column::from_string(v)
            }
        };
        record.add_column(col);
    }
    Ok(record)
}

fn record_to_pg_params(
    record: &DefaultRecord,
    expected_cols: usize,
) -> Result<Vec<Box<dyn ToSql + Sync>>, AddaxException> {
    if record.column_number() != expected_cols {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!(
                "Column count mismatch: expected {expected_cols}, got {}",
                record.column_number()
            ),
        ));
    }

    let mut params: Vec<Box<dyn ToSql + Sync>> = Vec::with_capacity(expected_cols);
    for idx in 0..expected_cols {
        let Some(col) = record.get_column(idx) else {
            params.push(Box::new(Option::<String>::None));
            continue;
        };
        let boxed: Box<dyn ToSql + Sync> = match col.column_type() {
            ColumnType::Null | ColumnType::Bad => Box::new(Option::<String>::None),
            ColumnType::Long | ColumnType::Int => {
                Box::new(col.as_long().map_err(element_err_to_addax)?)
            }
            ColumnType::Double => Box::new(col.as_double().map_err(element_err_to_addax)?),
            ColumnType::Bool => Box::new(col.as_boolean().map_err(element_err_to_addax)?),
            ColumnType::Bytes => Box::new(col.as_bytes().map_err(element_err_to_addax)?),
            ColumnType::String
            | ColumnType::Date
            | ColumnType::Timestamp
            | ColumnType::Array
            | ColumnType::JavaObject => Box::new(col.as_string().map_err(element_err_to_addax)?),
        };
        params.push(boxed);
    }
    Ok(params)
}

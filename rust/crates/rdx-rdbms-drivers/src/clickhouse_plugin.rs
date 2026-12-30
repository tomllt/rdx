//! ClickHouse reader and writer plugins (`clickhousereader`, `clickhousewriter`) using
//! ClickHouse's native HTTP protocol (`FORMAT JSONEachRow`) over `reqwest::blocking` with
//! `rustls-tls`.

use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use reqwest::blocking::Client;
use serde_json::{Map, Number, Value};
use url::Url;

use crate::config_util::{ReaderParams, WriterParams, parse_reader_params, parse_writer_params};
use crate::dialect::SqlDialect;
use crate::jdbc_url::JdbcEndpoint;
use crate::traits::{
    DriverLogger, RecordEmitter, RecordStream, element_err_to_addax, split_configs,
};

const READER_LOGGER: &str = "ClickHouseReader";
const WRITER_LOGGER: &str = "ClickHouseWriter";

/// Addax `clickhousereader` Job coordinator.
#[derive(Debug, Clone)]
pub struct ClickHouseReaderJob {
    config: Configuration,
    params: Option<ReaderParams>,
}

impl ClickHouseReaderJob {
    /// Creates a new [`ClickHouseReaderJob`] from plugin job configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Validates configuration including `fetchSize >= 1` (matching `ClickHouseReader.java`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration or `fetchSize < 1`.
    pub fn init(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = parse_reader_params(&self.config, SqlDialect::ClickHouse)?;
        if params.fetch_size < 1 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "The configured fetchSize [{}] must be greater than or equal to 1",
                    params.fetch_size
                ),
            ));
        }
        self.params = Some(params);
        Ok(())
    }

    /// Builds the `SELECT ... FORMAT JSONEachRow` query for ClickHouse HTTP transport.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if not initialized or SQL construction fails.
    pub fn build_query_sql(&self) -> Result<String, AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseReaderJob not initialized",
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

/// Addax `clickhousereader` Task executor.
#[derive(Debug, Clone)]
pub struct ClickHouseReaderTask {
    config: Configuration,
    params: Option<ReaderParams>,
}

impl ClickHouseReaderTask {
    /// Creates a new [`ClickHouseReaderTask`] from a task slice configuration.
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
        let params = parse_reader_params(&self.config, SqlDialect::ClickHouse)?;
        if params.fetch_size < 1 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "The configured fetchSize [{}] must be greater than or equal to 1",
                    params.fetch_size
                ),
            ));
        }
        self.params = Some(params);
        Ok(())
    }

    /// Executes `preSql`, fetches `FORMAT JSONEachRow` rows over HTTP, emits [`DefaultRecord`]s,
    /// and executes `postSql`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] on network failure and [`ErrorCode::ExecuteFail`] on
    /// non-2xx HTTP responses or malformed JSON lines.
    pub fn start_read(
        &mut self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn DriverLogger,
    ) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseReaderTask not initialized",
            )
        })?;
        let client = build_http_client()?;

        for sql in &params.pre_sql {
            let _ = execute_http_sql(
                &client,
                &params.endpoint,
                &params.username,
                &params.password,
                sql.clone(),
            )?;
        }

        let query_sql = build_reader_sql(params)?;
        logger.info(READER_LOGGER, &format!("Executing query: {query_sql}"));
        let body = execute_http_sql(
            &client,
            &params.endpoint,
            &params.username,
            &params.password,
            query_sql,
        )?;

        let explicit_cols = if params.query_sql.is_none()
            && !params.columns.is_empty()
            && !(params.columns.len() == 1 && params.columns[0].trim() == "*")
        {
            Some(params.columns.as_slice())
        } else {
            None
        };

        for line in body.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let obj: Map<String, Value> = serde_json::from_str(trimmed).map_err(|e| {
                AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!("Invalid ClickHouse JSONEachRow line [{trimmed}]: {e}"),
                )
            })?;
            let record = json_row_to_record(&obj, explicit_cols);
            emitter.send(record)?;
        }

        for sql in &params.post_sql {
            let _ = execute_http_sql(
                &client,
                &params.endpoint,
                &params.username,
                &params.password,
                sql.clone(),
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

/// Addax `clickhousewriter` Job coordinator.
#[derive(Debug, Clone)]
pub struct ClickHouseWriterJob {
    config: Configuration,
    params: Option<WriterParams>,
}

impl ClickHouseWriterJob {
    /// Creates a new [`ClickHouseWriterJob`] from plugin job configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            params: None,
        }
    }

    /// Validates writer configuration and ClickHouse `writeMode`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration.
    pub fn init(&mut self, _logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = parse_writer_params(&self.config, SqlDialect::ClickHouse)?;
        let _ = SqlDialect::ClickHouse.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        self.params = Some(params);
        Ok(())
    }

    /// Builds the `INSERT INTO <table> (<cols>) FORMAT JSONEachRow` statement header.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if not initialized or SQL construction fails.
    pub fn build_write_sql(&self) -> Result<String, AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterJob not initialized",
            )
        })?;
        SqlDialect::ClickHouse.build_write_sql(&params.table, &params.columns, &params.write_mode)
    }

    /// Executes job-level `preSql` statements over ClickHouse HTTP.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::ExecuteFail`] on failure.
    pub fn prepare(&mut self, logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterJob not initialized",
            )
        })?;
        if params.pre_sql.is_empty() {
            return Ok(());
        }
        let client = build_http_client()?;
        for sql in &params.pre_sql {
            logger.info(WRITER_LOGGER, &format!("Executing preSql: {sql}"));
            let _ = execute_http_sql(
                &client,
                &params.endpoint,
                &params.username,
                &params.password,
                sql.clone(),
            )?;
        }
        Ok(())
    }

    /// Splits the writer job into `mandatory_number` slice configurations.
    #[must_use]
    pub fn split(&self, mandatory_number: usize) -> Vec<Configuration> {
        split_configs(&self.config, mandatory_number)
    }

    /// Executes job-level `postSql` statements over ClickHouse HTTP.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::ExecuteFail`] on failure.
    pub fn post(&mut self, logger: &dyn DriverLogger) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterJob not initialized",
            )
        })?;
        if params.post_sql.is_empty() {
            return Ok(());
        }
        let client = build_http_client()?;
        for sql in &params.post_sql {
            logger.info(WRITER_LOGGER, &format!("Executing postSql: {sql}"));
            let _ = execute_http_sql(
                &client,
                &params.endpoint,
                &params.username,
                &params.password,
                sql.clone(),
            )?;
        }
        Ok(())
    }

    /// Cleanup hook.
    pub fn destroy(&mut self) {}
}

/// Addax `clickhousewriter` Task executor.
#[derive(Debug, Clone)]
pub struct ClickHouseWriterTask {
    config: Configuration,
    params: Option<WriterParams>,
}

impl ClickHouseWriterTask {
    /// Creates a new [`ClickHouseWriterTask`] from a task slice configuration.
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
        let params = parse_writer_params(&self.config, SqlDialect::ClickHouse)?;
        let _ = SqlDialect::ClickHouse.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        self.params = Some(params);
        Ok(())
    }

    /// Pulls records from `stream`, serializes them as `JSONEachRow` batches, and POSTs them to
    /// ClickHouse over HTTP.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] on network failure and [`ErrorCode::ExecuteFail`] on
    /// non-2xx HTTP status.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn DriverLogger,
    ) -> Result<(), AddaxException> {
        let params = self.params.as_ref().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                "ClickHouseWriterTask not initialized",
            )
        })?;
        let insert_header = SqlDialect::ClickHouse.build_write_sql(
            &params.table,
            &params.columns,
            &params.write_mode,
        )?;
        let client = build_http_client()?;

        logger.info(WRITER_LOGGER, &format!("Writing with SQL: {insert_header}"));
        let mut lines: Vec<String> = Vec::with_capacity(params.batch_size);

        while let Some(record) = stream.next_record()? {
            match record_to_json_line(&record, &params.columns) {
                Ok(line) => {
                    lines.push(line);
                    if lines.len() >= params.batch_size {
                        flush_clickhouse_batch(
                            &client,
                            &params.endpoint,
                            &params.username,
                            &params.password,
                            &insert_header,
                            &mut lines,
                        )?;
                    }
                }
                Err(err) => {
                    stream.dirty(record, err.message());
                }
            }
        }

        if !lines.is_empty() {
            flush_clickhouse_batch(
                &client,
                &params.endpoint,
                &params.username,
                &params.password,
                &insert_header,
                &mut lines,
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
    let base_sql = if let Some(ref query) = params.query_sql {
        query.trim().trim_end_matches(';').to_string()
    } else {
        let table = params.table.as_deref().unwrap_or_default();
        SqlDialect::ClickHouse.build_select_sql(
            table,
            &params.columns,
            params.where_clause.as_deref(),
        )?
    };

    if base_sql
        .to_ascii_lowercase()
        .ends_with("format jsoneachrow")
    {
        Ok(base_sql)
    } else {
        Ok(format!("{base_sql} FORMAT JSONEachRow"))
    }
}

fn build_http_client() -> Result<Client, AddaxException> {
    Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                format!("Failed to construct ClickHouse HTTP client: {e}"),
            )
        })
}

fn build_request_url(endpoint: &JdbcEndpoint) -> Result<Url, AddaxException> {
    let base = format!("{}/", endpoint.clickhouse_http_base_url());
    let mut url = Url::parse(&base).map_err(|e| {
        AddaxException::new(
            ErrorCode::ConfigError,
            format!("Invalid ClickHouse HTTP URL [{base}]: {e}"),
        )
    })?;
    if !endpoint.database.is_empty() {
        url.query_pairs_mut()
            .append_pair("database", &endpoint.database);
    }
    Ok(url)
}

fn execute_http_sql(
    client: &Client,
    endpoint: &JdbcEndpoint,
    username: &str,
    password: &str,
    body: String,
) -> Result<String, AddaxException> {
    let url = build_request_url(endpoint)?;
    let mut req = client.post(url).body(body);
    if !username.is_empty() {
        req = req.header("X-ClickHouse-User", username);
        let pass_opt = (!password.is_empty()).then_some(password);
        req = req.basic_auth(username, pass_opt);
    }
    if !password.is_empty() {
        req = req.header("X-ClickHouse-Key", password);
    }

    let resp = req.send().map_err(|e| {
        AddaxException::new(
            ErrorCode::ConnectError,
            format!(
                "Failed to connect to ClickHouse {}:{}: {e}",
                endpoint.host, endpoint.port
            ),
        )
    })?;

    let status = resp.status();
    let text = resp.text().map_err(|e| {
        AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Failed to read ClickHouse HTTP response body: {e}"),
        )
    })?;

    if !status.is_success() {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("ClickHouse HTTP error {}: {}", status.as_u16(), text.trim()),
        ));
    }

    Ok(text)
}

fn flush_clickhouse_batch(
    client: &Client,
    endpoint: &JdbcEndpoint,
    username: &str,
    password: &str,
    insert_header: &str,
    lines: &mut Vec<String>,
) -> Result<(), AddaxException> {
    let batch = std::mem::take(lines);
    let mut payload = String::with_capacity(insert_header.len() + batch.len() * 64 + 2);
    payload.push_str(insert_header);
    payload.push('\n');
    for line in batch {
        payload.push_str(&line);
        payload.push('\n');
    }
    let _ = execute_http_sql(client, endpoint, username, password, payload)?;
    Ok(())
}

fn json_row_to_record(obj: &Map<String, Value>, explicit_cols: Option<&[String]>) -> DefaultRecord {
    let mut record = DefaultRecord::new();
    if let Some(cols) = explicit_cols {
        for col_name in cols {
            let key = col_name.trim().trim_matches('`');
            let val = obj.get(key).unwrap_or(&Value::Null);
            record.add_column(json_value_to_column(val));
        }
    } else {
        for val in obj.values() {
            record.add_column(json_value_to_column(val));
        }
    }
    record
}

fn json_value_to_column(value: &Value) -> Column {
    match value {
        Value::Null => Column::null_string(),
        Value::Bool(b) => Column::from_bool(Some(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Column::from_i64(Some(i))
            } else if let Some(u) = n.as_u64() {
                Column::from_string(Some(u.to_string()))
            } else if let Some(f) = n.as_f64() {
                Column::from_f64(Some(f))
                    .unwrap_or_else(|_| Column::from_double_str(Some(n.to_string())))
            } else {
                Column::from_string(Some(n.to_string()))
            }
        }
        Value::String(s) => Column::from_string(Some(s.clone())),
        Value::Array(_) | Value::Object(_) => Column::from_string(Some(value.to_string())),
    }
}

fn record_to_json_line(
    record: &DefaultRecord,
    columns: &[String],
) -> Result<String, AddaxException> {
    if record.column_number() != columns.len() {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!(
                "Column count mismatch: expected {}, got {}",
                columns.len(),
                record.column_number()
            ),
        ));
    }

    let mut map = Map::with_capacity(columns.len());
    for (idx, col_name) in columns.iter().enumerate() {
        let key = col_name.trim().trim_matches('`').to_string();
        let val = match record.get_column(idx) {
            None => Value::Null,
            Some(col) => column_to_json_value(col)?,
        };
        map.insert(key, val);
    }

    serde_json::to_string(&Value::Object(map)).map_err(|e| {
        AddaxException::new(
            ErrorCode::RuntimeError,
            format!("Failed to serialize ClickHouse JSONEachRow record: {e}"),
        )
    })
}

fn column_to_json_value(col: &Column) -> Result<Value, AddaxException> {
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok(Value::Null),
        ColumnType::Long | ColumnType::Int => match col.as_long().map_err(element_err_to_addax)? {
            Some(v) => Ok(Value::Number(Number::from(v))),
            None => Ok(Value::Null),
        },
        ColumnType::Double => match col.as_double().map_err(element_err_to_addax)? {
            Some(v) => match Number::from_f64(v) {
                Some(n) => Ok(Value::Number(n)),
                None => Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("Non-finite float [{v}] cannot be encoded in JSONEachRow"),
                )),
            },
            None => Ok(Value::Null),
        },
        ColumnType::Bool => match col.as_boolean().map_err(element_err_to_addax)? {
            Some(v) => Ok(Value::Bool(v)),
            None => Ok(Value::Null),
        },
        ColumnType::Bytes
        | ColumnType::String
        | ColumnType::Date
        | ColumnType::Timestamp
        | ColumnType::Array
        | ColumnType::JavaObject => match col.as_string().map_err(element_err_to_addax)? {
            Some(s) => Ok(Value::String(s)),
            None => Ok(Value::Null),
        },
    }
}

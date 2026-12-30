//! Databend HTTP SQL API reader (`databendreader`) and writer (`databendwriter`).

use std::fmt::Write as _;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordEmitter, RecordStream, StorageLogger, split_configs};
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;

use crate::doris_writer::{
    extract_string_from_sources, extract_table_from_sources, parse_columns, parse_positive_u64,
    parse_positive_usize,
};
use crate::stream_load::normalize_http_endpoint;
use crate::{config_err_to_addax, element_err_to_addax};

const READER_JOB_LOGGER: &str = "DatabendReader$Job";
const READER_TASK_LOGGER: &str = "DatabendReader$Task";
const WRITER_JOB_LOGGER: &str = "DatabendWriter$Job";
const WRITER_TASK_LOGGER: &str = "DatabendWriter$Task";
const DEFAULT_BATCH_SIZE: usize = 1024;
const DEFAULT_TIMEOUT_SECS: u64 = 60;

/// Column schema entry returned by Databend `/v1/query`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct DatabendSchemaField {
    /// Column name.
    pub name: String,
    /// Databend SQL type name (e.g. `"Int64"`, `"String"`, `"Boolean"`).
    #[serde(rename = "type", default)]
    pub data_type: String,
}

/// Error payload returned inside a Databend `/v1/query` JSON response.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct DatabendQueryError {
    /// Databend numeric error code.
    #[serde(default)]
    pub code: i64,
    /// Human-readable error message.
    #[serde(default)]
    pub message: String,
}

/// Single-page JSON response returned by Databend HTTP SQL API (`/v1/query`).
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct DatabendQueryResponse {
    /// Server-assigned query identifier.
    #[serde(default)]
    pub id: Option<String>,
    /// Result schema metadata.
    #[serde(default)]
    pub schema: Vec<DatabendSchemaField>,
    /// Result rows for this page.
    #[serde(default)]
    pub data: Vec<Vec<Value>>,
    /// Relative or absolute URI for fetching the next page, if any.
    #[serde(default)]
    pub next_uri: Option<String>,
    /// Execution state string (`"Running"`, `"Succeeded"`, `"Failed"`, etc.).
    #[serde(default)]
    pub state: Option<String>,
    /// Optional server-side error detail.
    #[serde(default)]
    pub error: Option<DatabendQueryError>,
}

/// Aggregated result collected across all pages of a Databend `/v1/query` execution.
#[derive(Debug, Clone, PartialEq)]
pub struct DatabendQueryResult {
    /// Result schema metadata.
    pub schema: Vec<DatabendSchemaField>,
    /// All rows concatenated across all `next_uri` pages.
    pub rows: Vec<Vec<Value>>,
}

/// Blocking HTTP client for Databend's `/v1/query` SQL API.
#[derive(Debug)]
pub struct DatabendHttpClient {
    endpoint: String,
    database: Option<String>,
    basic_auth_header: String,
    http: Client,
}

impl DatabendHttpClient {
    /// Creates a new [`DatabendHttpClient`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConfigError`] for an invalid endpoint or [`ErrorCode::ConnectError`]
    /// if the HTTP client cannot be constructed.
    pub fn new(
        endpoint: &str,
        database: Option<String>,
        username: &str,
        password: &str,
        timeout_secs: u64,
    ) -> Result<Self, AddaxException> {
        let normalized = normalize_http_endpoint(endpoint)?;
        let creds = format!("{username}:{password}");
        let basic_auth_header = format!("Basic {}", BASE64_STANDARD.encode(creds.as_bytes()));
        let http = Client::builder()
            .timeout(Duration::from_secs(timeout_secs.max(1)))
            .build()
            .map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConnectError,
                    format!("Failed to initialize Databend HTTP client: {err}"),
                    err,
                )
            })?;
        Ok(Self {
            endpoint: normalized,
            database,
            basic_auth_header,
            http,
        })
    }

    /// Executes a SQL statement via `POST /v1/query` and follows `next_uri` pagination until complete.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] on network failure, [`ErrorCode::PermissionError`] on
    /// HTTP `401`/`403`, or [`ErrorCode::ExecuteFail`] on non-2xx HTTP status or Databend query error.
    pub fn execute_query(&self, sql: &str) -> Result<DatabendQueryResult, AddaxException> {
        let query_url_str = format!("{}/v1/query", self.endpoint);
        let query_url = Url::parse(&query_url_str).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConfigError,
                format!("Invalid Databend query URL '{query_url_str}': {err}"),
                err,
            )
        })?;

        let headers = self.build_headers(true)?;
        let payload = json!({ "sql": sql });
        let response = self
            .http
            .post(query_url)
            .headers(headers)
            .json(&payload)
            .send()
            .map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConnectError,
                    format!("Databend POST /v1/query failed: {err}"),
                    err,
                )
            })?;

        let mut page = parse_databend_response(response)?;
        let mut schema = page.schema;
        let mut rows = page.data;

        while let Some(next_uri) = page.next_uri.filter(|u| !u.trim().is_empty()) {
            let next_url = resolve_next_uri(&self.endpoint, &next_uri)?;
            let next_headers = self.build_headers(false)?;
            let next_resp = self
                .http
                .get(next_url)
                .headers(next_headers)
                .send()
                .map_err(|err| {
                    AddaxException::with_cause(
                        ErrorCode::ConnectError,
                        format!("Databend pagination GET '{next_uri}' failed: {err}"),
                        err,
                    )
                })?;

            page = parse_databend_response(next_resp)?;
            if schema.is_empty() && !page.schema.is_empty() {
                schema = page.schema;
            }
            rows.extend(page.data);
        }

        Ok(DatabendQueryResult { schema, rows })
    }

    /// Executes a DDL/DML SQL statement via `/v1/query` and discards returned rows.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on network, auth, or SQL execution errors.
    pub fn execute_non_query(&self, sql: &str) -> Result<(), AddaxException> {
        let _ = self.execute_query(sql)?;
        Ok(())
    }

    fn build_headers(&self, include_json_content_type: bool) -> Result<HeaderMap, AddaxException> {
        let mut headers = HeaderMap::new();
        let auth_val = HeaderValue::from_str(&self.basic_auth_header).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConfigError,
                format!("Invalid Databend Authorization header: {err}"),
                err,
            )
        })?;
        headers.insert(AUTHORIZATION, auth_val);

        if include_json_content_type {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        }

        if let Some(db) = &self.database
            && !db.trim().is_empty()
        {
            let name = HeaderName::from_static("x-databend-database");
            let val = HeaderValue::from_str(db.trim()).map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConfigError,
                    format!("Invalid Databend database header '{db}': {err}"),
                    err,
                )
            })?;
            headers.insert(name, val);
        }

        Ok(headers)
    }
}

fn parse_databend_response(
    response: reqwest::blocking::Response,
) -> Result<DatabendQueryResponse, AddaxException> {
    let status = response.status();
    let body = response.text().map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ConnectError,
            format!("Failed to read Databend HTTP response body: {err}"),
            err,
        )
    })?;

    if status.as_u16() == 401 || status.as_u16() == 403 {
        return Err(AddaxException::new(
            ErrorCode::PermissionError,
            format!("Databend authentication/authorization failed (HTTP {status}): {body}"),
        ));
    }

    if !status.is_success() {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!("Databend HTTP SQL request failed (HTTP {status}): {body}"),
        ));
    }

    let parsed: DatabendQueryResponse = serde_json::from_str(&body).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ExecuteFail,
            format!("Invalid Databend JSON response: {err}; raw body: {body}"),
            err,
        )
    })?;

    if let Some(qerr) = parsed.error {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!(
                "Databend query failed (code={}): {}",
                qerr.code, qerr.message
            ),
        ));
    }

    Ok(parsed)
}

fn resolve_next_uri(endpoint: &str, next_uri: &str) -> Result<Url, AddaxException> {
    let trimmed = next_uri.trim();
    let full = if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_owned()
    } else if trimmed.starts_with('/') {
        format!("{endpoint}{trimmed}")
    } else {
        format!("{endpoint}/{trimmed}")
    };
    Url::parse(&full).map_err(|err| {
        AddaxException::with_cause(
            ErrorCode::ExecuteFail,
            format!("Invalid Databend next_uri '{next_uri}': {err}"),
            err,
        )
    })
}

#[derive(Debug, Clone)]
struct DatabendConnectionOptions {
    endpoint: String,
    database: Option<String>,
    username: String,
    password: String,
    timeout_secs: u64,
}

impl DatabendConnectionOptions {
    fn from_config(
        config: &Configuration,
    ) -> Result<(Self, Option<Configuration>), AddaxException> {
        let conn_val = config.get("connection").map_err(config_err_to_addax)?;
        let conn_cfg = match conn_val {
            Some(Value::Object(_)) => Some(Configuration::from_value(
                conn_val.cloned().unwrap_or(Value::Null),
            )),
            Some(Value::Array(arr)) if !arr.is_empty() => {
                Some(Configuration::from_value(arr[0].clone()))
            }
            _ => None,
        };

        let raw_endpoint = extract_string_from_sources(
            conn_cfg.as_ref(),
            config,
            &["endpoint", "httpUrl", "jdbcUrl"],
        )?
        .ok_or_else(|| AddaxException::missing_config("endpoint"))?;

        let (endpoint, jdbc_db) = parse_databend_endpoint(&raw_endpoint)?;

        let explicit_db = extract_string_from_sources(
            conn_cfg.as_ref(),
            config,
            &["database", "selectedDatabase"],
        )?;
        let database = explicit_db.or(jdbc_db);

        let username = config
            .get_string_or("username", "root")
            .map_err(config_err_to_addax)?;
        let password = config
            .get_string_or("password", "")
            .map_err(config_err_to_addax)?;
        let timeout_secs = parse_positive_u64(config, "timeoutSecs", DEFAULT_TIMEOUT_SECS)?;

        Ok((
            Self {
                endpoint,
                database,
                username,
                password,
                timeout_secs,
            },
            conn_cfg,
        ))
    }

    fn build_client(&self) -> Result<DatabendHttpClient, AddaxException> {
        DatabendHttpClient::new(
            &self.endpoint,
            self.database.clone(),
            &self.username,
            &self.password,
            self.timeout_secs,
        )
    }
}

fn parse_databend_endpoint(raw: &str) -> Result<(String, Option<String>), AddaxException> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("jdbc:databend://") {
        let use_https = rest.contains("ssl=true") || rest.contains("ssl=1");
        let scheme = if use_https { "https" } else { "http" };
        let parsed = Url::parse(&format!("{scheme}://{rest}")).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConfigError,
                format!("Invalid Databend JDBC URL '{raw}': {err}"),
                err,
            )
        })?;
        let host = parsed.host_str().ok_or_else(|| {
            AddaxException::new(
                ErrorCode::ConfigError,
                format!("Databend JDBC URL '{raw}' is missing a host"),
            )
        })?;
        let endpoint = match parsed.port() {
            Some(port) => format!("{scheme}://{host}:{port}"),
            None => format!("{scheme}://{host}"),
        };
        let db = parsed.path().trim_matches('/');
        let db_opt = if db.is_empty() {
            None
        } else {
            Some(db.to_owned())
        };
        return Ok((endpoint, db_opt));
    }

    let endpoint = normalize_http_endpoint(trimmed)?;
    Ok((endpoint, None))
}

#[derive(Debug, Clone)]
struct DatabendReaderOptions {
    conn: DatabendConnectionOptions,
    queries: Vec<String>,
}

impl DatabendReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let (conn, conn_cfg) = DatabendConnectionOptions::from_config(config)?;
        let query_sqls = extract_string_or_list(conn_cfg.as_ref(), config, "querySql")?;
        if !query_sqls.is_empty() {
            return Ok(Self {
                conn,
                queries: query_sqls,
            });
        }

        let table = extract_table_from_sources(conn_cfg.as_ref(), config)?
            .ok_or_else(|| AddaxException::missing_config("table"))?;
        let (columns, is_wildcard) = parse_columns(config)?;
        let col_expr = if is_wildcard || columns.is_empty() {
            "*".to_owned()
        } else {
            columns.join(", ")
        };

        let where_clause = config.get_string("where").map_err(config_err_to_addax)?;
        let sql = match where_clause.as_deref().map(str::trim) {
            Some(cond) if !cond.is_empty() => {
                format!("SELECT {col_expr} FROM {table} WHERE {cond}")
            }
            _ => format!("SELECT {col_expr} FROM {table}"),
        };

        Ok(Self {
            conn,
            queries: vec![sql],
        })
    }
}

/// Job-level lifecycle controller for `databendreader`.
#[derive(Debug, Clone)]
pub struct DatabendReaderJob {
    config: Configuration,
    options: Option<DatabendReaderOptions>,
}

impl DatabendReaderJob {
    /// Creates a new [`DatabendReaderJob`] from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters and builds query definitions.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if required parameters are missing or invalid.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let options = DatabendReaderOptions::from_config(&self.config)?;
        self.options = Some(options);
        Ok(())
    }

    /// Prepares the reader job.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] was not called.
    pub fn prepare(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DatabendReaderJob::init must be called before prepare",
            ));
        };
        logger.info(
            READER_JOB_LOGGER,
            &format!(
                "Prepared Databend reader with {} query statement(s)",
                opts.queries.len()
            ),
        );
        Ok(())
    }

    /// Splits the reader job into `advice_number` task slices.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `advice_number` is zero or [`Self::init`] was not called.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DatabendReaderJob::init must be called before split",
            ));
        }
        if advice_number == 0 {
            return Err(AddaxException::illegal_config_value("adviceNumber", 0));
        }
        Ok(split_configs(&self.config, advice_number))
    }

    /// Finalizes the reader job.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] was not called.
    pub fn post(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DatabendReaderJob::init must be called before post",
            ));
        }
        logger.info(READER_JOB_LOGGER, "Completed Databend reader job");
        Ok(())
    }
}

/// Task-level reader for `databendreader` executing SQL over Databend's HTTP `/v1/query` API.
#[derive(Debug)]
pub struct DatabendReaderTask {
    options: DatabendReaderOptions,
    client: DatabendHttpClient,
}

impl DatabendReaderTask {
    /// Creates a new [`DatabendReaderTask`] from a task slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if configuration or HTTP client initialization fails.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = DatabendReaderOptions::from_config(&config)?;
        let client = options.conn.build_client()?;
        Ok(Self { options, client })
    }

    /// Prepares the reader task.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `Ok(())`.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Executes configured SQL queries, paginates `next_uri`, and emits [`DefaultRecord`]s.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on network, auth, SQL, or record emission errors.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        for sql in &self.options.queries {
            logger.info(
                READER_TASK_LOGGER,
                &format!("Executing Databend SQL: {sql}"),
            );
            let result = self.client.execute_query(sql)?;
            for row in result.rows {
                let mut record = DefaultRecord::new();
                for (col_idx, cell) in row.into_iter().enumerate() {
                    let type_hint = result
                        .schema
                        .get(col_idx)
                        .map(|f| f.data_type.as_str())
                        .unwrap_or("");
                    let col = json_cell_to_column(cell, type_hint)?;
                    record.add_column(col);
                }
                emitter.send(record)?;
            }
        }
        Ok(())
    }

    /// Finalizes the reader task.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `Ok(())`.
    pub fn post(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(READER_TASK_LOGGER, "Completed Databend reader task");
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct DatabendWriterOptions {
    conn: DatabendConnectionOptions,
    table: String,
    columns: Vec<String>,
    is_wildcard_columns: bool,
    batch_size: usize,
    pre_sql: Vec<String>,
    post_sql: Vec<String>,
}

impl DatabendWriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let (conn, conn_cfg) = DatabendConnectionOptions::from_config(config)?;
        let table = extract_table_from_sources(conn_cfg.as_ref(), config)?
            .ok_or_else(|| AddaxException::missing_config("table"))?;
        let (columns, is_wildcard_columns) = parse_columns(config)?;
        let batch_size = parse_positive_usize(config, &["batchSize"], DEFAULT_BATCH_SIZE)?;
        let pre_sql = extract_string_or_list(conn_cfg.as_ref(), config, "preSql")?;
        let post_sql = extract_string_or_list(conn_cfg.as_ref(), config, "postSql")?;

        Ok(Self {
            conn,
            table,
            columns,
            is_wildcard_columns,
            batch_size,
            pre_sql,
            post_sql,
        })
    }
}

/// Job-level lifecycle controller for `databendwriter`.
#[derive(Debug, Clone)]
pub struct DatabendWriterJob {
    config: Configuration,
    options: Option<DatabendWriterOptions>,
}

impl DatabendWriterJob {
    /// Creates a new [`DatabendWriterJob`] from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters for `databendwriter`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if required parameters are missing or invalid.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let options = DatabendWriterOptions::from_config(&self.config)?;
        self.options = Some(options);
        Ok(())
    }

    /// Executes configured `preSql` statements via Databend `/v1/query`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] was not called or any `preSql` fails.
    pub fn prepare(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DatabendWriterJob::init must be called before prepare",
            ));
        };
        if !opts.pre_sql.is_empty() {
            let client = opts.conn.build_client()?;
            for raw_sql in &opts.pre_sql {
                let sql = raw_sql.replace("@table", &opts.table);
                logger.info(WRITER_JOB_LOGGER, &format!("Executing preSql: {sql}"));
                client.execute_non_query(&sql)?;
            }
        }
        Ok(())
    }

    /// Splits the writer job into `mandatory_number` task configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `mandatory_number` is zero or [`Self::init`] was not called.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DatabendWriterJob::init must be called before split",
            ));
        }
        if mandatory_number == 0 {
            return Err(AddaxException::illegal_config_value("mandatoryNumber", 0));
        }
        Ok(split_configs(&self.config, mandatory_number))
    }

    /// Executes configured `postSql` statements via Databend `/v1/query`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] was not called or any `postSql` fails.
    pub fn post(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DatabendWriterJob::init must be called before post",
            ));
        };
        if !opts.post_sql.is_empty() {
            let client = opts.conn.build_client()?;
            for raw_sql in &opts.post_sql {
                let sql = raw_sql.replace("@table", &opts.table);
                logger.info(WRITER_JOB_LOGGER, &format!("Executing postSql: {sql}"));
                client.execute_non_query(&sql)?;
            }
        }
        Ok(())
    }
}

/// Task-level writer for `databendwriter` issuing batched SQL `INSERT` statements over `/v1/query`.
#[derive(Debug)]
pub struct DatabendWriterTask {
    options: DatabendWriterOptions,
    client: DatabendHttpClient,
    batch_rows: Vec<String>,
    flushed_batches: usize,
    written_rows: usize,
}

impl DatabendWriterTask {
    /// Creates a new [`DatabendWriterTask`] from a task slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if configuration or HTTP client initialization fails.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = DatabendWriterOptions::from_config(&config)?;
        let client = options.conn.build_client()?;
        Ok(Self {
            options,
            client,
            batch_rows: Vec::new(),
            flushed_batches: 0,
            written_rows: 0,
        })
    }

    /// Prepares the task buffer before streaming records.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `Ok(())`.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        self.batch_rows.clear();
        Ok(())
    }

    /// Consumes all records from `stream` and executes batched `INSERT INTO` statements.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on column mismatch, SQL literal formatting failure, or HTTP/SQL error.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(WRITER_TASK_LOGGER, "Begin writing records to Databend");
        while let Some(record) = stream.next_record()? {
            if !self.options.is_wildcard_columns
                && !self.options.columns.is_empty()
                && record.column_number() != self.options.columns.len()
            {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "Record column count ({}) does not match configured column count ({})",
                        record.column_number(),
                        self.options.columns.len()
                    ),
                ));
            }

            let tuple = format_record_values_tuple(&record)?;
            self.batch_rows.push(tuple);

            if self.batch_rows.len() >= self.options.batch_size {
                self.flush(logger)?;
            }
        }

        if !self.batch_rows.is_empty() {
            self.flush(logger)?;
        }
        Ok(())
    }

    /// Flushes any remaining buffered rows and logs completion.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if flushing fails.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if !self.batch_rows.is_empty() {
            self.flush(logger)?;
        }
        logger.info(
            WRITER_TASK_LOGGER,
            &format!(
                "Finished Databend writer task: rows={} batches={}",
                self.written_rows, self.flushed_batches
            ),
        );
        Ok(())
    }

    /// Returns the number of `INSERT` batches flushed by this task.
    #[must_use]
    pub const fn flushed_batches(&self) -> usize {
        self.flushed_batches
    }

    /// Returns the total number of rows written by this task.
    #[must_use]
    pub const fn written_rows(&self) -> usize {
        self.written_rows
    }

    fn flush(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.batch_rows.is_empty() {
            return Ok(());
        }
        let row_count = self.batch_rows.len();
        let values_list = self.batch_rows.join(", ");
        let sql = if self.options.is_wildcard_columns || self.options.columns.is_empty() {
            format!("INSERT INTO {} VALUES {}", self.options.table, values_list)
        } else {
            let cols = self.options.columns.join(", ");
            format!(
                "INSERT INTO {} ({cols}) VALUES {}",
                self.options.table, values_list
            )
        };

        logger.info(
            WRITER_TASK_LOGGER,
            &format!(
                "Flushing {row_count} row(s) to Databend table {}",
                self.options.table
            ),
        );
        self.client.execute_non_query(&sql)?;
        self.batch_rows.clear();
        self.flushed_batches += 1;
        self.written_rows += row_count;
        Ok(())
    }
}

fn extract_string_or_list(
    primary: Option<&Configuration>,
    fallback: &Configuration,
    key: &str,
) -> Result<Vec<String>, AddaxException> {
    for source in [primary, Some(fallback)].into_iter().flatten() {
        let Some(val) = source.get(key).map_err(config_err_to_addax)? else {
            continue;
        };
        match val {
            Value::String(s) => {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return Ok(vec![trimmed.to_owned()]);
                }
            }
            Value::Array(arr) => {
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    let Some(s) = item.as_str() else {
                        return Err(AddaxException::new(
                            ErrorCode::ConfigError,
                            format!("All entries in '{key}' must be strings"),
                        ));
                    };
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        out.push(trimmed.to_owned());
                    }
                }
                if !out.is_empty() {
                    return Ok(out);
                }
            }
            _ => {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("'{key}' must be a string or list of strings"),
                ));
            }
        }
    }
    Ok(Vec::new())
}

fn json_cell_to_column(cell: Value, type_hint: &str) -> Result<Column, AddaxException> {
    let hint_lower = type_hint.to_ascii_lowercase();
    match cell {
        Value::Null => {
            if hint_lower.contains("int") {
                Ok(Column::null_long())
            } else if hint_lower.contains("float")
                || hint_lower.contains("double")
                || hint_lower.contains("decimal")
            {
                Ok(Column::null_double())
            } else if hint_lower.contains("bool") {
                Ok(Column::null_bool())
            } else {
                Ok(Column::null_string())
            }
        }
        Value::Bool(b) => Ok(Column::from_bool(Some(b))),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Column::from_i64(Some(i)))
            } else {
                Ok(Column::from_double_str(Some(n.to_string())))
            }
        }
        Value::String(s) => {
            if hint_lower.contains("int") && !hint_lower.contains("point") {
                if let Ok(i) = s.parse::<i64>() {
                    return Ok(Column::from_i64(Some(i)));
                }
            } else if hint_lower.contains("float")
                || hint_lower.contains("double")
                || hint_lower.contains("decimal")
            {
                return Ok(Column::from_double_str(Some(s)));
            } else if hint_lower.contains("bool") {
                return match s.trim() {
                    "1" => Ok(Column::from_bool(Some(true))),
                    "0" => Ok(Column::from_bool(Some(false))),
                    other => Column::from_bool_str(Some(other)).map_err(element_err_to_addax),
                };
            }
            Ok(Column::from_string(Some(s)))
        }
        other => Ok(Column::from_string(Some(other.to_string()))),
    }
}

fn format_record_values_tuple(record: &DefaultRecord) -> Result<String, AddaxException> {
    let col_count = record.column_number();
    let mut parts = Vec::with_capacity(col_count);
    for idx in 0..col_count {
        let literal = match record.get_column(idx) {
            None => "NULL".to_owned(),
            Some(col) => format_sql_literal(col)?,
        };
        parts.push(literal);
    }
    Ok(format!("({})", parts.join(", ")))
}

fn format_sql_literal(col: &Column) -> Result<String, AddaxException> {
    if col.is_null() {
        return Ok("NULL".to_owned());
    }
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok("NULL".to_owned()),
        ColumnType::Bool => match col.as_boolean().map_err(element_err_to_addax)? {
            Some(true) => Ok("true".to_owned()),
            Some(false) => Ok("false".to_owned()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Int | ColumnType::Long => Ok(col
            .as_string()
            .map_err(element_err_to_addax)?
            .unwrap_or_else(|| "NULL".to_owned())),
        ColumnType::Double => {
            let Some(raw) = col.as_string().map_err(element_err_to_addax)? else {
                return Ok("NULL".to_owned());
            };
            if raw.eq_ignore_ascii_case("nan")
                || raw.eq_ignore_ascii_case("infinity")
                || raw.eq_ignore_ascii_case("+infinity")
                || raw.eq_ignore_ascii_case("-infinity")
            {
                Ok(quote_sql_string(&raw))
            } else {
                Ok(raw)
            }
        }
        ColumnType::Bytes => {
            let bytes = col
                .as_bytes()
                .map_err(element_err_to_addax)?
                .unwrap_or_default();
            let mut hex = String::with_capacity(bytes.len() * 2);
            for b in bytes {
                let _ = write!(&mut hex, "{b:02x}");
            }
            Ok(quote_sql_string(&hex))
        }
        ColumnType::String
        | ColumnType::Date
        | ColumnType::Timestamp
        | ColumnType::Array
        | ColumnType::JavaObject => match col.as_string().map_err(element_err_to_addax)? {
            Some(s) => Ok(quote_sql_string(&s)),
            None => Ok("NULL".to_owned()),
        },
    }
}

fn quote_sql_string(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('\'');
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("''"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\0' => out.push_str("\\0"),
            other => out.push(other),
        }
    }
    out.push('\'');
    out
}

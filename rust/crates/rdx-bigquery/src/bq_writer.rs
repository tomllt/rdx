//! Google BigQuery REST API v2 streaming writer (`bigquerywriter`).

use std::collections::HashSet;

use chrono::DateTime;
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::{Map, Number, Value};

use crate::bq_client::{
    BigQueryClient, BigQueryConfig, BigQueryDatasetReference, BigQueryErrorProto,
    BigQueryInsertAllRequest, BigQueryInsertRow, BigQueryQueryRequest, base64_encode,
};
use crate::{config_err_to_addax, element_err_to_addax, get_first_non_blank, parse_positive_usize};

const WRITER_JOB_LOGGER: &str = "BigQueryWriter$Job";
const WRITER_TASK_LOGGER: &str = "BigQueryWriter$Task";
const DEFAULT_BATCH_SIZE: usize = 500;

/// Target table write disposition mirroring BigQuery `WriteDisposition` and Addax `writeMode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteDisposition {
    /// Append rows to the target table (`WRITE_APPEND` / `append`).
    WriteAppend,
    /// Truncate the target table before loading (`WRITE_TRUNCATE` / `truncate` / `overwrite`).
    WriteTruncate,
    /// Fail if the target table is non-empty (`WRITE_EMPTY` / `empty`).
    WriteEmpty,
}

impl WriteDisposition {
    /// Parses a write disposition string (case-insensitive).
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IllegalValue`] if `raw` is not a recognized disposition.
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        let normalized = raw.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "" | "append" | "write_append" => Ok(Self::WriteAppend),
            "truncate" | "overwrite" | "write_truncate" => Ok(Self::WriteTruncate),
            "empty" | "write_empty" => Ok(Self::WriteEmpty),
            _ => Err(AddaxException::illegal_config_value(
                "writeDisposition",
                raw,
            )),
        }
    }

    /// Returns the canonical BigQuery REST API disposition string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WriteAppend => "WRITE_APPEND",
            Self::WriteTruncate => "WRITE_TRUNCATE",
            Self::WriteEmpty => "WRITE_EMPTY",
        }
    }
}

#[derive(Debug, Clone)]
struct BigQueryWriterOptions {
    client_config: BigQueryConfig,
    dataset: String,
    table: String,
    columns: Vec<String>,
    batch_size: usize,
    write_disposition: WriteDisposition,
    skip_invalid_rows: Option<bool>,
    ignore_unknown_values: Option<bool>,
}

impl BigQueryWriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let client_config = BigQueryConfig::from_config(config)?;
        let dataset = get_first_non_blank(config, &["dataset"])?
            .ok_or_else(|| AddaxException::missing_config("dataset"))?;
        let table = get_first_non_blank(config, &["table"])?
            .ok_or_else(|| AddaxException::missing_config("table"))?;
        let columns = parse_writer_columns(config)?;
        let batch_size = parse_positive_usize(config, "batchSize", DEFAULT_BATCH_SIZE)?;

        let raw_disp = get_first_non_blank(config, &["writeDisposition", "writeMode"])?;
        let write_disposition = match raw_disp.as_deref() {
            Some(s) => WriteDisposition::parse(s)?,
            None => WriteDisposition::WriteAppend,
        };

        let skip_invalid_rows = config
            .get_bool("skipInvalidRows")
            .map_err(config_err_to_addax)?;
        let ignore_unknown_values = config
            .get_bool("ignoreUnknownValues")
            .map_err(config_err_to_addax)?;

        Ok(Self {
            client_config,
            dataset,
            table,
            columns,
            batch_size,
            write_disposition,
            skip_invalid_rows,
            ignore_unknown_values,
        })
    }
}

/// Job-level lifecycle controller for `bigquerywriter`.
#[derive(Debug, Clone)]
pub struct BigQueryWriterJob {
    config: Configuration,
    options: Option<BigQueryWriterOptions>,
}

impl BigQueryWriterJob {
    /// Creates a new [`BigQueryWriterJob`] from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters for `bigquerywriter`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if required parameters are missing or invalid.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let options = BigQueryWriterOptions::from_config(&self.config)?;
        self.options = Some(options);
        Ok(())
    }

    /// Enforces `writeDisposition` preconditions (`WRITE_TRUNCATE` / `WRITE_EMPTY`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] has not been called or precondition SQL fails.
    pub fn prepare(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "BigQueryWriterJob::init must be called before prepare",
            ));
        };

        match opts.write_disposition {
            WriteDisposition::WriteAppend => {
                logger.info(
                    WRITER_JOB_LOGGER,
                    &format!(
                        "Prepared BigQueryWriter for `{}.{}.{}` (writeDisposition=WRITE_APPEND)",
                        opts.client_config.project, opts.dataset, opts.table
                    ),
                );
            }
            WriteDisposition::WriteTruncate => {
                let client = BigQueryClient::new(opts.client_config.clone())?;
                let sql = format!(
                    "TRUNCATE TABLE `{}.{}.{}`",
                    opts.client_config.project, opts.dataset, opts.table
                );
                logger.info(WRITER_JOB_LOGGER, &format!("Executing: {sql}"));
                let req = BigQueryQueryRequest {
                    query: sql,
                    use_legacy_sql: false,
                    max_results: None,
                    default_dataset: Some(BigQueryDatasetReference {
                        project_id: opts.client_config.project.clone(),
                        dataset_id: opts.dataset.clone(),
                    }),
                    timeout_ms: Some(opts.client_config.timeout_ms),
                };
                let _ = client.run_query(&req)?;
            }
            WriteDisposition::WriteEmpty => {
                let client = BigQueryClient::new(opts.client_config.clone())?;
                let sql = format!(
                    "SELECT 1 FROM `{}.{}.{}` LIMIT 1",
                    opts.client_config.project, opts.dataset, opts.table
                );
                logger.info(
                    WRITER_JOB_LOGGER,
                    &format!("Verifying table is empty: {sql}"),
                );
                let req = BigQueryQueryRequest {
                    query: sql,
                    use_legacy_sql: false,
                    max_results: Some(1),
                    default_dataset: Some(BigQueryDatasetReference {
                        project_id: opts.client_config.project.clone(),
                        dataset_id: opts.dataset.clone(),
                    }),
                    timeout_ms: Some(opts.client_config.timeout_ms),
                };
                let resp = client.run_query(&req)?;
                if !resp.rows.is_empty() {
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!(
                            "writeDisposition=WRITE_EMPTY requires target table `{}.{}.{}` to be empty",
                            opts.client_config.project, opts.dataset, opts.table
                        ),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Splits the writer job into `mandatory_number` task slice configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] has not been called or `mandatory_number == 0`.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "BigQueryWriterJob::init must be called before split",
            ));
        }
        if mandatory_number == 0 {
            return Err(AddaxException::illegal_config_value("mandatoryNumber", 0));
        }
        Ok(split_configs(&self.config, mandatory_number))
    }

    /// Finalizes the writer job.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] has not been called.
    pub fn post(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "BigQueryWriterJob::init must be called before post",
            ));
        }
        logger.info(WRITER_JOB_LOGGER, "Completed BigQueryWriter job");
        Ok(())
    }
}

/// Task-level writer streaming batched rows via BigQuery REST API v2 `insertAll`.
#[derive(Debug)]
pub struct BigQueryWriterTask {
    options: BigQueryWriterOptions,
    client: BigQueryClient,
    pending_records: Vec<DefaultRecord>,
    pending_rows: Vec<BigQueryInsertRow>,
    written_rows: usize,
    dirty_rows: usize,
    flushed_batches: usize,
}

impl BigQueryWriterTask {
    /// Creates a new [`BigQueryWriterTask`] from a task slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if configuration or HTTP client initialization fails.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = BigQueryWriterOptions::from_config(&config)?;
        let client = BigQueryClient::new(options.client_config.clone())?;
        Ok(Self {
            options,
            client,
            pending_records: Vec::new(),
            pending_rows: Vec::new(),
            written_rows: 0,
            dirty_rows: 0,
            flushed_batches: 0,
        })
    }

    /// Prepares internal batch buffers before writing.
    ///
    /// # Errors
    ///
    /// Currently infallible; returns `Ok(())`.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        self.pending_records.clear();
        self.pending_rows.clear();
        Ok(())
    }

    /// Streams records from `stream`, sending `insertAll` batches and routing partial
    /// `insertErrors` entries to `stream.dirty(...)` without silent drops.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on column-count mismatch or fatal HTTP/auth/API errors.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            WRITER_TASK_LOGGER,
            &format!(
                "Begin streaming rows into `{}.{}.{}` (batchSize={})",
                self.options.client_config.project,
                self.options.dataset,
                self.options.table,
                self.options.batch_size
            ),
        );

        while let Some(record) = stream.next_record()? {
            if record.column_number() != self.options.columns.len() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "Record column count ({}) does not match configured column count ({})",
                        record.column_number(),
                        self.options.columns.len()
                    ),
                ));
            }

            match record_to_insert_row(&record, &self.options.columns) {
                Ok(insert_row) => {
                    self.pending_records.push(record);
                    self.pending_rows.push(insert_row);
                    if self.pending_rows.len() >= self.options.batch_size {
                        self.flush_batch(stream, logger)?;
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    logger.warn(
                        WRITER_TASK_LOGGER,
                        &format!("Routing unconvertible record to dirty collector: {msg}"),
                    );
                    stream.dirty(record, &msg);
                    self.dirty_rows += 1;
                }
            }
        }

        if !self.pending_rows.is_empty() {
            self.flush_batch(stream, logger)?;
        }
        Ok(())
    }

    /// Finalizes the writer task and logs summary counters.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if un-flushed records remain unexpectedly.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(
            WRITER_TASK_LOGGER,
            &format!(
                "Finished BigQueryWriter task: written_rows={} dirty_rows={} batches={}",
                self.written_rows, self.dirty_rows, self.flushed_batches
            ),
        );
        Ok(())
    }

    /// Returns the total number of rows accepted by BigQuery `insertAll`.
    #[must_use]
    pub const fn written_rows(&self) -> usize {
        self.written_rows
    }

    /// Returns the total number of rows routed to `stream.dirty(...)`.
    #[must_use]
    pub const fn dirty_rows(&self) -> usize {
        self.dirty_rows
    }

    /// Returns the total number of `insertAll` HTTP batches flushed.
    #[must_use]
    pub const fn flushed_batches(&self) -> usize {
        self.flushed_batches
    }

    fn flush_batch(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        if self.pending_rows.is_empty() {
            return Ok(());
        }

        let records = std::mem::take(&mut self.pending_records);
        let rows = std::mem::take(&mut self.pending_rows);
        let batch_len = rows.len();

        let request = BigQueryInsertAllRequest {
            skip_invalid_rows: self.options.skip_invalid_rows,
            ignore_unknown_values: self.options.ignore_unknown_values,
            rows,
        };

        let response =
            self.client
                .insert_all(&self.options.dataset, &self.options.table, &request)?;

        let mut failed_indices = HashSet::new();
        for insert_err in response.insert_errors {
            let reason = format_insert_error_messages(&insert_err.errors);
            logger.warn(
                WRITER_TASK_LOGGER,
                &format!(
                    "BigQuery insertAll rejected row index {}: {}",
                    insert_err.index, reason
                ),
            );
            let dirty_record = records.get(insert_err.index).cloned().unwrap_or_else(|| {
                let mut fallback = DefaultRecord::new();
                fallback.add_column(Column::from_string(Some(reason.clone())));
                fallback
            });
            stream.dirty(dirty_record, &reason);
            self.dirty_rows += 1;
            failed_indices.insert(insert_err.index);
        }

        let accepted = batch_len.saturating_sub(failed_indices.len());
        self.written_rows += accepted;
        self.flushed_batches += 1;
        Ok(())
    }
}

fn record_to_insert_row(
    record: &DefaultRecord,
    columns: &[String],
) -> Result<BigQueryInsertRow, AddaxException> {
    let mut map = Map::with_capacity(columns.len());
    for (idx, col_name) in columns.iter().enumerate() {
        let value = match record.get_column(idx) {
            None => Value::Null,
            Some(col) => column_to_bq_json(col)?,
        };
        map.insert(col_name.clone(), value);
    }
    Ok(BigQueryInsertRow {
        insert_id: None,
        json: map,
    })
}

/// Converts an Addax [`Column`] to a BigQuery `insertAll` JSON [`Value`],
/// exhaustively covering all 12 [`ColumnType`] variants.
///
/// # Errors
///
/// Returns [`AddaxException`] if the column payload fails Addax type conversion.
pub fn column_to_bq_json(col: &Column) -> Result<Value, AddaxException> {
    if col.is_null() {
        return Ok(Value::Null);
    }

    match col.column_type() {
        ColumnType::Null => Ok(Value::Null),
        ColumnType::Bad => Ok(Value::Null),
        ColumnType::Int => match col.as_long().map_err(element_err_to_addax)? {
            Some(v) => Ok(Value::Number(Number::from(v))),
            None => Ok(Value::Null),
        },
        ColumnType::Long => match col.as_long() {
            Ok(Some(v)) => Ok(Value::Number(Number::from(v))),
            Ok(None) => Ok(Value::Null),
            Err(_) => match col.as_string().map_err(element_err_to_addax)? {
                Some(s) => Ok(Value::String(s)),
                None => Ok(Value::Null),
            },
        },
        ColumnType::Double => match col.as_double().map_err(element_err_to_addax)? {
            Some(v) => match Number::from_f64(v) {
                Some(n) => Ok(Value::Number(n)),
                None => Ok(Value::String(v.to_string())),
            },
            None => Ok(Value::Null),
        },
        ColumnType::Bool => match col.as_boolean().map_err(element_err_to_addax)? {
            Some(b) => Ok(Value::Bool(b)),
            None => Ok(Value::Null),
        },
        ColumnType::Bytes => {
            let bytes = col
                .as_bytes()
                .map_err(element_err_to_addax)?
                .unwrap_or_default();
            Ok(Value::String(base64_encode(&bytes)))
        }
        ColumnType::String => match col.as_string().map_err(element_err_to_addax)? {
            Some(s) => Ok(Value::String(s)),
            None => Ok(Value::Null),
        },
        ColumnType::Date => match col.as_string().map_err(element_err_to_addax)? {
            Some(s) => Ok(Value::String(s)),
            None => Ok(Value::Null),
        },
        ColumnType::Timestamp => match col.as_timestamp().map_err(element_err_to_addax)? {
            Some(ts) => {
                let secs = ts.epoch_millis.div_euclid(1000);
                let formatted = DateTime::from_timestamp(secs, ts.nanos)
                    .map_or_else(|| ts.to_java_string(), |dt| dt.to_rfc3339());
                Ok(Value::String(formatted))
            }
            None => Ok(Value::Null),
        },
        ColumnType::Array => match col.as_string().map_err(element_err_to_addax)? {
            Some(raw) => Ok(serde_json::from_str(&raw).unwrap_or(Value::String(raw))),
            None => Ok(Value::Null),
        },
        ColumnType::JavaObject => match col.as_string().map_err(element_err_to_addax)? {
            Some(raw) => Ok(serde_json::from_str(&raw).unwrap_or(Value::String(raw))),
            None => Ok(Value::Null),
        },
    }
}

fn parse_writer_columns(config: &Configuration) -> Result<Vec<String>, AddaxException> {
    let raw = config
        .get("column")
        .map_err(config_err_to_addax)?
        .ok_or_else(|| AddaxException::missing_config("column"))?;
    let Value::Array(arr) = raw else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "'column' must be a non-empty array of column names",
        ));
    };
    if arr.is_empty() {
        return Err(AddaxException::missing_config("column"));
    }
    let mut cols = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(name) = item.as_str() else {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "All entries in 'column' must be strings",
            ));
        };
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Column names in 'column' must not be empty",
            ));
        }
        cols.push(trimmed.to_owned());
    }
    Ok(cols)
}

fn format_insert_error_messages(errors: &[BigQueryErrorProto]) -> String {
    if errors.is_empty() {
        return "BigQuery insertAll rejected row without detailed error message".to_owned();
    }
    errors
        .iter()
        .map(BigQueryErrorProto::format_message)
        .collect::<Vec<_>>()
        .join("; ")
}

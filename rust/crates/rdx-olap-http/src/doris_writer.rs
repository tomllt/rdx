//! Apache Doris Stream Load writer plugin (`doriswriter`).

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::Value;

use crate::config_err_to_addax;
use crate::stream_load::{
    StreamLoadClient, StreamLoadConfig, StreamLoadFormat, normalize_http_endpoint,
    serialize_csv_row, serialize_json_row,
};

const JOB_LOGGER: &str = "DorisWriter$Job";
const TASK_LOGGER: &str = "DorisWriter$Task";
const DEFAULT_LABEL_PREFIX: &str = "addax_doris_writer_";
const DEFAULT_BATCH_ROWS: usize = 1024;
const DEFAULT_BATCH_BYTE_SIZE: usize = 32 * 1024 * 1024;
const DEFAULT_MAX_RETRIES: usize = 3;
const DEFAULT_TIMEOUT_SECS: u64 = 60;

#[derive(Debug, Clone)]
struct DorisOptions {
    stream_load: StreamLoadConfig,
    max_batch_rows: usize,
    max_batch_byte_size: usize,
    is_wildcard_columns: bool,
}

impl DorisOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let endpoints = parse_endpoints(config, &["loadUrl", "endpoint"])?;
        let username = config
            .get_necessary_value("username")
            .map_err(config_err_to_addax)?;
        let password = config
            .get_string_or("password", "")
            .map_err(config_err_to_addax)?;

        let (database, table) = parse_database_and_table(config)?;
        let (columns, is_wildcard_columns) = parse_columns(config)?;
        let load_props = parse_load_props(config)?;

        let format_raw = find_prop(&load_props, "format").unwrap_or("csv");
        let format = StreamLoadFormat::parse(format_raw)?;
        if format == StreamLoadFormat::Json && columns.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "Doris JSON Stream Load requires explicit non-wildcard 'column' names",
            ));
        }

        let top_col_sep = config
            .get_string("columnSeparator")
            .map_err(config_err_to_addax)?;
        let column_separator = find_prop(&load_props, "column_separator")
            .map(ToOwned::to_owned)
            .or(top_col_sep)
            .unwrap_or_else(|| "\t".to_owned());

        let top_line_delim = config
            .get_string("lineDelimiter")
            .map_err(config_err_to_addax)?;
        let line_delimiter = find_prop(&load_props, "line_delimiter")
            .map(ToOwned::to_owned)
            .or(top_line_delim)
            .unwrap_or_else(|| "\n".to_owned());

        let strip_outer_array = find_prop(&load_props, "strip_outer_array")
            .is_none_or(|v| !v.eq_ignore_ascii_case("false"));

        let max_batch_rows =
            parse_positive_usize(config, &["maxBatchRows", "batchSize"], DEFAULT_BATCH_ROWS)?;
        let max_batch_byte_size = parse_positive_usize(
            config,
            &["maxBatchByteSize", "batchByteSize"],
            DEFAULT_BATCH_BYTE_SIZE,
        )?;
        let max_retries = parse_non_negative_usize(config, "maxRetries", DEFAULT_MAX_RETRIES)?;
        let timeout_secs = parse_positive_u64(config, "timeoutSecs", DEFAULT_TIMEOUT_SECS)?;

        let stream_load = StreamLoadConfig {
            endpoints,
            database,
            table,
            username,
            password,
            format,
            columns,
            column_separator,
            line_delimiter,
            strip_outer_array,
            label_prefix: DEFAULT_LABEL_PREFIX.to_owned(),
            load_props,
            max_retries,
            timeout_secs,
        };

        Ok(Self {
            stream_load,
            max_batch_rows,
            max_batch_byte_size,
            is_wildcard_columns,
        })
    }
}

/// Job-level lifecycle controller for `doriswriter`.
#[derive(Debug, Clone)]
pub struct DorisWriterJob {
    config: Configuration,
    options: Option<DorisOptions>,
}

impl DorisWriterJob {
    /// Creates a new [`DorisWriterJob`] from plugin configuration.
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters and Stream Load endpoints.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if required parameters are missing or invalid.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let options = DorisOptions::from_config(&self.config)?;
        self.options = Some(options);
        Ok(())
    }

    /// Prepares the job prior to task execution.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] has not succeeded.
    pub fn prepare(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DorisWriterJob::init must be called before prepare",
            ));
        };
        logger.info(
            JOB_LOGGER,
            &format!(
                "Prepared Doris writer for {}.{} (format={})",
                opts.stream_load.database,
                opts.stream_load.table,
                opts.stream_load.format.as_header_str()
            ),
        );
        Ok(())
    }

    /// Splits the job configuration into `mandatory_number` task configurations.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `mandatory_number` is zero or [`Self::init`] was not called.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DorisWriterJob::init must be called before split",
            ));
        }
        if mandatory_number == 0 {
            return Err(AddaxException::illegal_config_value("mandatoryNumber", 0));
        }
        Ok(split_configs(&self.config, mandatory_number))
    }

    /// Finalizes job-level resources after all tasks complete.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if [`Self::init`] was not called.
    pub fn post(&self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DorisWriterJob::init must be called before post",
            ));
        };
        logger.info(
            JOB_LOGGER,
            &format!(
                "Completed Doris writer job for {}.{}",
                opts.stream_load.database, opts.stream_load.table
            ),
        );
        Ok(())
    }
}

/// Task-level writer for `doriswriter` that batches records and executes HTTP Stream Load.
#[derive(Debug)]
pub struct DorisWriterTask {
    options: DorisOptions,
    client: StreamLoadClient,
    buffer: Vec<String>,
    buffer_bytes: usize,
    flushed_batches: usize,
    written_rows: usize,
}

impl DorisWriterTask {
    /// Creates a new [`DorisWriterTask`] from a task slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if configuration or HTTP client initialization fails.
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = DorisOptions::from_config(&config)?;
        let client = StreamLoadClient::new(options.stream_load.clone())?;
        Ok(Self {
            options,
            client,
            buffer: Vec::new(),
            buffer_bytes: 0,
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
        self.buffer.clear();
        self.buffer_bytes = 0;
        Ok(())
    }

    /// Consumes all records from `stream`, batching and flushing via Doris Stream Load.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on column mismatch, serialization error, or Stream Load failure.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            TASK_LOGGER,
            "Begin writing records to Doris via Stream Load",
        );
        while let Some(record) = stream.next_record()? {
            if !self.options.is_wildcard_columns
                && !self.options.stream_load.columns.is_empty()
                && record.column_number() != self.options.stream_load.columns.len()
            {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "The number of columns({}) in the record does not match the number of columns({}) in the configuration",
                        record.column_number(),
                        self.options.stream_load.columns.len()
                    ),
                ));
            }

            let encoded = match self.options.stream_load.format {
                StreamLoadFormat::Csv => {
                    serialize_csv_row(&record, &self.options.stream_load.column_separator)?
                }
                StreamLoadFormat::Json => {
                    serialize_json_row(&record, &self.options.stream_load.columns)?
                }
            };

            self.buffer_bytes = self.buffer_bytes.saturating_add(encoded.len());
            self.buffer.push(encoded);

            if self.buffer.len() >= self.options.max_batch_rows
                || self.buffer_bytes >= self.options.max_batch_byte_size
            {
                self.flush(logger)?;
            }
        }

        if !self.buffer.is_empty() {
            self.flush(logger)?;
        }
        Ok(())
    }

    /// Flushes any remaining buffered records and logs completion.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if flushing fails.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if !self.buffer.is_empty() {
            self.flush(logger)?;
        }
        logger.info(
            TASK_LOGGER,
            &format!(
                "Finished Doris writer task: rows={} batches={}",
                self.written_rows, self.flushed_batches
            ),
        );
        Ok(())
    }

    /// Returns the number of Stream Load batches flushed by this task.
    #[must_use]
    pub const fn flushed_batches(&self) -> usize {
        self.flushed_batches
    }

    /// Returns the total number of rows successfully loaded by this task.
    #[must_use]
    pub const fn written_rows(&self) -> usize {
        self.written_rows
    }

    fn flush(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let batch_len = self.buffer.len();
        let _ = self.client.stream_load(&self.buffer, logger)?;
        self.buffer.clear();
        self.buffer_bytes = 0;
        self.flushed_batches += 1;
        self.written_rows += batch_len;
        Ok(())
    }
}

pub(crate) fn parse_endpoints(
    config: &Configuration,
    keys: &[&str],
) -> Result<Vec<String>, AddaxException> {
    let mut raw_endpoints = Vec::new();
    for key in keys {
        let Some(val) = config.get(key).map_err(config_err_to_addax)? else {
            continue;
        };
        match val {
            Value::Array(items) => {
                for item in items {
                    let Some(s) = item.as_str() else {
                        return Err(AddaxException::new(
                            ErrorCode::ConfigError,
                            format!("All entries in '{key}' must be strings"),
                        ));
                    };
                    for part in s.split([';', ',']) {
                        let trimmed = part.trim();
                        if !trimmed.is_empty() {
                            raw_endpoints.push(trimmed.to_owned());
                        }
                    }
                }
            }
            Value::String(s) => {
                for part in s.split([';', ',']) {
                    let trimmed = part.trim();
                    if !trimmed.is_empty() {
                        raw_endpoints.push(trimmed.to_owned());
                    }
                }
            }
            _ => {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("'{key}' must be a string or list of strings"),
                ));
            }
        }
        if !raw_endpoints.is_empty() {
            break;
        }
    }

    if raw_endpoints.is_empty() {
        return Err(AddaxException::missing_config(
            keys.first().copied().unwrap_or("loadUrl"),
        ));
    }

    let mut normalized = Vec::with_capacity(raw_endpoints.len());
    for raw in raw_endpoints {
        normalized.push(normalize_http_endpoint(&raw)?);
    }
    Ok(normalized)
}

fn parse_database_and_table(config: &Configuration) -> Result<(String, String), AddaxException> {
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

    let database =
        extract_string_from_sources(conn_cfg.as_ref(), config, &["selectedDatabase", "database"])?
            .ok_or_else(|| AddaxException::missing_config("selectedDatabase"))?;

    let table = extract_table_from_sources(conn_cfg.as_ref(), config)?
        .ok_or_else(|| AddaxException::missing_config("table"))?;

    Ok((database, table))
}

pub(crate) fn extract_string_from_sources(
    primary: Option<&Configuration>,
    fallback: &Configuration,
    keys: &[&str],
) -> Result<Option<String>, AddaxException> {
    for source in [primary, Some(fallback)].into_iter().flatten() {
        for key in keys {
            if let Some(v) = source.get_string(key).map_err(config_err_to_addax)?
                && !v.trim().is_empty()
            {
                return Ok(Some(v.trim().to_owned()));
            }
        }
    }
    Ok(None)
}

pub(crate) fn extract_table_from_sources(
    primary: Option<&Configuration>,
    fallback: &Configuration,
) -> Result<Option<String>, AddaxException> {
    for source in [primary, Some(fallback)].into_iter().flatten() {
        let Some(val) = source.get("table").map_err(config_err_to_addax)? else {
            continue;
        };
        match val {
            Value::String(s) if !s.trim().is_empty() => return Ok(Some(s.trim().to_owned())),
            Value::Array(arr) => {
                if let Some(Value::String(first)) = arr.first()
                    && !first.trim().is_empty()
                {
                    return Ok(Some(first.trim().to_owned()));
                }
            }
            _ => {}
        }
    }
    Ok(None)
}

pub(crate) fn parse_columns(config: &Configuration) -> Result<(Vec<String>, bool), AddaxException> {
    let raw_cols = config
        .get_string_list("column")
        .map_err(config_err_to_addax)?;
    if raw_cols.is_empty() || (raw_cols.len() == 1 && raw_cols[0].trim() == "*") {
        return Ok((Vec::new(), true));
    }
    let cleaned = raw_cols
        .into_iter()
        .map(|c| c.trim().trim_matches('`').to_owned())
        .collect();
    Ok((cleaned, false))
}

pub(crate) fn parse_load_props(
    config: &Configuration,
) -> Result<Vec<(String, String)>, AddaxException> {
    let Some(val) = config.get("loadProps").map_err(config_err_to_addax)? else {
        return Ok(Vec::new());
    };
    let Value::Object(map) = val else {
        return Err(AddaxException::new(
            ErrorCode::ConfigError,
            "The format of 'loadProps' should be a JSON object map",
        ));
    };
    let mut out = Vec::with_capacity(map.len());
    for (k, v) in map {
        let val_str = match v {
            Value::Null => continue,
            Value::String(s) => s.clone(),
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => n.to_string(),
            other => other.to_string(),
        };
        out.push((k.clone(), val_str));
    }
    Ok(out)
}

pub(crate) fn find_prop<'a>(props: &'a [(String, String)], key: &str) -> Option<&'a str> {
    props
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.as_str())
}

pub(crate) fn parse_positive_usize(
    config: &Configuration,
    keys: &[&str],
    default_val: usize,
) -> Result<usize, AddaxException> {
    for key in keys {
        if let Some(raw) = config.get_long(key).map_err(config_err_to_addax)? {
            if raw <= 0 {
                return Err(AddaxException::illegal_config_value(key, raw));
            }
            return usize::try_from(raw)
                .map_err(|_| AddaxException::illegal_config_value(key, raw));
        }
    }
    Ok(default_val)
}

pub(crate) fn parse_non_negative_usize(
    config: &Configuration,
    key: &str,
    default_val: usize,
) -> Result<usize, AddaxException> {
    let Some(raw) = config.get_long(key).map_err(config_err_to_addax)? else {
        return Ok(default_val);
    };
    if raw < 0 {
        return Err(AddaxException::illegal_config_value(key, raw));
    }
    usize::try_from(raw).map_err(|_| AddaxException::illegal_config_value(key, raw))
}

pub(crate) fn parse_positive_u64(
    config: &Configuration,
    key: &str,
    default_val: u64,
) -> Result<u64, AddaxException> {
    let Some(raw) = config.get_long(key).map_err(config_err_to_addax)? else {
        return Ok(default_val);
    };
    if raw <= 0 {
        return Err(AddaxException::illegal_config_value(key, raw));
    }
    u64::try_from(raw).map_err(|_| AddaxException::illegal_config_value(key, raw))
}

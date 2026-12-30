//! Addax-compatible `iotdbwriter` plugin (`IotdbWriterJob` + `IotdbWriterTask`).

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::{Number, Value};

use crate::iotdb_client::{IotdbClient, IotdbConfig, IotdbDialect, IotdbTabletPayload};
use crate::{
    config_err_to_addax, element_err_to_addax, extract_conn_string_list, extract_connection_value,
    extract_string_list,
};

const LOGGER_JOB: &str = "IotdbWriter$Job";
const LOGGER_TASK: &str = "IotdbWriter$Task";
const DEFAULT_BATCH_SIZE: usize = 1000;

#[derive(Debug, Clone)]
struct WriterOptions {
    client_config: IotdbConfig,
    dialect: IotdbDialect,
    device: Option<String>,
    table: Option<String>,
    measurements: Vec<String>,
    columns: Vec<String>,
    column_types: Vec<String>,
    time_column_position: usize,
    is_aligned: bool,
    batch_size: usize,
    pre_sql: Vec<String>,
    post_sql: Vec<String>,
}

impl WriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let client_config = IotdbConfig::from_config(config)?;
        let raw_dialect = config
            .get_string("sqlDialect")
            .map_err(config_err_to_addax)?;
        let dialect = IotdbDialect::parse(raw_dialect.as_deref())?;
        let conn = extract_connection_value(config)?;

        let batch_raw = config
            .get_long_or("batchSize", DEFAULT_BATCH_SIZE as i64)
            .map_err(config_err_to_addax)?;
        if batch_raw <= 0 {
            return Err(AddaxException::illegal_config_value("batchSize", batch_raw));
        }
        let batch_size = usize::try_from(batch_raw)
            .map_err(|_| AddaxException::illegal_config_value("batchSize", batch_raw))?;
        let is_aligned = config
            .get_bool_or("isAligned", false)
            .map_err(config_err_to_addax)?;
        let time_pos_raw = config
            .get_int_or("timeColumnPosition", 0)
            .map_err(config_err_to_addax)?;
        if time_pos_raw < 0 {
            return Err(AddaxException::illegal_config_value(
                "timeColumnPosition",
                time_pos_raw,
            ));
        }
        let time_column_position = usize::try_from(time_pos_raw).map_err(|_| {
            AddaxException::illegal_config_value("timeColumnPosition", time_pos_raw)
        })?;

        let pre_sql = extract_string_list(config, "preSql")?;
        let post_sql = extract_string_list(config, "postSql")?;

        let (device, table, measurements, columns, column_types) = match dialect {
            IotdbDialect::Tree => {
                let device = config
                    .get_string("device")
                    .map_err(config_err_to_addax)?
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| AddaxException::missing_config("device"))?;
                let measurements = extract_string_list(config, "measurements")?;
                if measurements.is_empty() {
                    return Err(AddaxException::missing_config("measurements"));
                }
                if measurements.iter().any(|m| m == "*") {
                    return Err(AddaxException::illegal_config_value("measurements", "*"));
                }
                if time_column_position > measurements.len() {
                    return Err(AddaxException::illegal_config_value(
                        "timeColumnPosition",
                        time_pos_raw,
                    ));
                }
                let raw_types = extract_string_list(config, "columnType")?;
                let column_types = if raw_types.is_empty() {
                    vec!["TEXT".to_owned(); measurements.len()]
                } else if raw_types.len() == measurements.len() {
                    raw_types
                        .into_iter()
                        .map(|t| normalize_ts_data_type(&t))
                        .collect::<Result<Vec<_>, _>>()?
                } else {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        "columnType length must match measurements length",
                    ));
                };
                (Some(device), None, measurements, Vec::new(), column_types)
            }
            IotdbDialect::Table => {
                let database = config
                    .get_string("database")
                    .map_err(config_err_to_addax)?
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty());
                let raw_table = extract_string_list(config, "table")?
                    .into_iter()
                    .next()
                    .or_else(|| extract_conn_string_list(conn, "table").into_iter().next())
                    .ok_or_else(|| AddaxException::missing_config("table"))?;
                let table = match database {
                    Some(db) if !raw_table.contains('.') => format!("{db}.{raw_table}"),
                    _ => raw_table,
                };
                let mut columns = extract_string_list(config, "column")?;
                if columns.is_empty() {
                    columns = extract_conn_string_list(conn, "column");
                }
                if columns.is_empty() {
                    return Err(AddaxException::missing_config("column"));
                }
                if columns.iter().any(|c| c == "*") {
                    return Err(AddaxException::illegal_config_value("column", "*"));
                }
                (None, Some(table), Vec::new(), columns, Vec::new())
            }
        };

        Ok(Self {
            client_config,
            dialect,
            device,
            table,
            measurements,
            columns,
            column_types,
            time_column_position,
            is_aligned,
            batch_size,
            pre_sql,
            post_sql,
        })
    }
}

fn normalize_ts_data_type(raw: &str) -> Result<String, AddaxException> {
    let up = raw.trim().to_ascii_uppercase();
    match up.as_str() {
        "BOOLEAN" | "INT32" | "INT64" | "FLOAT" | "DOUBLE" | "TEXT" | "STRING" | "TIMESTAMP"
        | "BLOB" => Ok(up),
        _ => Err(AddaxException::illegal_config_value("columnType", raw)),
    }
}

/// Job coordinator for `iotdbwriter`.
#[derive(Debug, Clone)]
pub struct IotdbWriterJob {
    config: Configuration,
    options: Option<WriterOptions>,
}

impl IotdbWriterJob {
    /// Creates a new [`IotdbWriterJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = WriterOptions::from_config(&self.config)?;
        self.options = Some(opts);
        Ok(())
    }

    /// Executes job-level `preSql` statements when configured.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options
            && !opts.pre_sql.is_empty()
        {
            let client = IotdbClient::new(opts.client_config.clone())?;
            for sql in &opts.pre_sql {
                logger.info(LOGGER_JOB, &format!("Executing preSql: {sql}"));
                client.non_query(sql)?;
            }
        }
        Ok(())
    }

    /// Splits into `mandatory_number` cloned task configurations.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "IotdbWriterJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, mandatory_number.max(1)))
    }

    /// Executes job-level `postSql` statements when configured.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(opts) = &self.options
            && !opts.post_sql.is_empty()
        {
            let client = IotdbClient::new(opts.client_config.clone())?;
            for sql in &opts.post_sql {
                logger.info(LOGGER_JOB, &format!("Executing postSql: {sql}"));
                client.non_query(sql)?;
            }
        }
        Ok(())
    }
}

/// Task executor for `iotdbwriter`.
#[derive(Debug, Clone)]
pub struct IotdbWriterTask {
    options: WriterOptions,
    client: IotdbClient,
}

impl IotdbWriterTask {
    /// Creates a new [`IotdbWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = WriterOptions::from_config(&config)?;
        let client = IotdbClient::new(options.client_config.clone())?;
        Ok(Self { options, client })
    }

    /// Task-level prepare hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Streams records into IoTDB via `insertTablet` (tree) or `nonQuery` SQL (table).
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut buffer: Vec<DefaultRecord> = Vec::with_capacity(self.options.batch_size);
        let mut written = 0usize;
        while let Some(record) = stream.next_record()? {
            buffer.push(record);
            if buffer.len() >= self.options.batch_size {
                written += self.flush_batch(&mut buffer, stream, logger)?;
            }
        }
        if !buffer.is_empty() {
            written += self.flush_batch(&mut buffer, stream, logger)?;
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished iotdbwriter task (wrote {written} records)"),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    fn flush_batch(
        &self,
        buffer: &mut Vec<DefaultRecord>,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        let batch = std::mem::take(buffer);
        match self.options.dialect {
            IotdbDialect::Tree => self.flush_tree_tablet(&batch, stream, logger),
            IotdbDialect::Table => self.flush_table_sql(&batch, stream, logger),
        }
    }

    fn flush_tree_tablet(
        &self,
        batch: &[DefaultRecord],
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        let device = self.options.device.as_deref().ok_or_else(|| {
            AddaxException::new(ErrorCode::ConfigError, "missing device in tree mode")
        })?;
        let m_count = self.options.measurements.len();
        let mut timestamps: Vec<i64> = Vec::with_capacity(batch.len());
        let mut col_values: Vec<Vec<Value>> = (0..m_count)
            .map(|_| Vec::with_capacity(batch.len()))
            .collect();

        for record in batch {
            let Some(ts_col) = record.get_column(self.options.time_column_position) else {
                let msg = format!(
                    "missing timestamp column at index {}",
                    self.options.time_column_position
                );
                logger.warn(LOGGER_TASK, &msg);
                stream.dirty(record.clone(), &msg);
                continue;
            };
            let ts = match extract_timestamp_ms(ts_col) {
                Ok(v) => v,
                Err(err) => {
                    let msg = err.to_string();
                    logger.warn(LOGGER_TASK, &msg);
                    stream.dirty(record.clone(), &msg);
                    continue;
                }
            };
            let mut row_vals = Vec::with_capacity(m_count);
            let mut ok = true;
            let mut col_idx = 0usize;
            for rec_idx in 0..record.column_number() {
                if rec_idx == self.options.time_column_position {
                    continue;
                }
                if col_idx >= m_count {
                    break;
                }
                match record.get_column(rec_idx) {
                    Some(col) => match column_to_iotdb_json(col) {
                        Ok(v) => row_vals.push(v),
                        Err(err) => {
                            let msg = err.to_string();
                            logger.warn(LOGGER_TASK, &msg);
                            stream.dirty(record.clone(), &msg);
                            ok = false;
                            break;
                        }
                    },
                    None => row_vals.push(Value::Null),
                }
                col_idx += 1;
            }
            if !ok {
                continue;
            }
            while row_vals.len() < m_count {
                row_vals.push(Value::Null);
            }
            timestamps.push(ts);
            for (idx, val) in row_vals.into_iter().enumerate() {
                if let Some(target) = col_values.get_mut(idx) {
                    target.push(val);
                }
            }
        }

        if timestamps.is_empty() {
            return Ok(0);
        }
        let count = timestamps.len();
        let payload = IotdbTabletPayload {
            device: device.to_owned(),
            timestamps,
            measurements: self.options.measurements.clone(),
            data_types: self.options.column_types.clone(),
            values: col_values,
            is_aligned: self.options.is_aligned,
        };
        self.client.insert_tablet(&payload)?;
        Ok(count)
    }

    fn flush_table_sql(
        &self,
        batch: &[DefaultRecord],
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        let table = self.options.table.as_deref().ok_or_else(|| {
            AddaxException::new(ErrorCode::ConfigError, "missing table in table mode")
        })?;
        let mut tuples = Vec::with_capacity(batch.len());
        for record in batch {
            let mut vals = Vec::with_capacity(self.options.columns.len());
            let mut ok = true;
            for idx in 0..self.options.columns.len() {
                match record.get_column(idx) {
                    None => vals.push("NULL".to_owned()),
                    Some(col) => match format_sql_literal(col) {
                        Ok(lit) => vals.push(lit),
                        Err(err) => {
                            let msg = err.to_string();
                            logger.warn(LOGGER_TASK, &msg);
                            stream.dirty(record.clone(), &msg);
                            ok = false;
                            break;
                        }
                    },
                }
            }
            if ok {
                tuples.push(format!("({})", vals.join(", ")));
            }
        }
        if tuples.is_empty() {
            return Ok(0);
        }
        let sql = format!(
            "INSERT INTO {table} ({}) VALUES {}",
            self.options.columns.join(", "),
            tuples.join(", ")
        );
        self.client.non_query(&sql)?;
        Ok(tuples.len())
    }
}

fn extract_timestamp_ms(col: &Column) -> Result<i64, AddaxException> {
    if col.is_null() {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            "timestamp column cannot be null in IoTDB tree mode",
        ));
    }
    match col.column_type() {
        ColumnType::Int | ColumnType::Long => col
            .as_long()
            .map_err(element_err_to_addax)?
            .ok_or_else(|| AddaxException::new(ErrorCode::IllegalValue, "missing timestamp value")),
        ColumnType::Timestamp => col
            .as_timestamp()
            .map_err(element_err_to_addax)?
            .map(|ts| ts.epoch_millis)
            .ok_or_else(|| AddaxException::new(ErrorCode::IllegalValue, "missing timestamp value")),
        ColumnType::Date | ColumnType::String => {
            let s = col
                .as_string()
                .map_err(element_err_to_addax)?
                .ok_or_else(|| {
                    AddaxException::new(ErrorCode::IllegalValue, "missing timestamp value")
                })?;
            crate::iotdb_client::parse_datetime_ms(&s)
        }
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("cannot use {other:?} column as IoTDB timestamp"),
        )),
    }
}

/// Converts an Addax [`Column`] into an IoTDB REST v2 JSON value (all 12 `ColumnType` variants).
pub fn column_to_iotdb_json(col: &Column) -> Result<Value, AddaxException> {
    if col.is_null() {
        return Ok(Value::Null);
    }
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok(Value::Null),
        ColumnType::Int | ColumnType::Long => match col.as_long().map_err(element_err_to_addax)? {
            Some(v) => Ok(Value::Number(Number::from(v))),
            None => Ok(Value::Null),
        },
        ColumnType::Double => match col.as_double().map_err(element_err_to_addax)? {
            Some(v) => Ok(Number::from_f64(v).map_or(Value::Null, Value::Number)),
            None => Ok(Value::Null),
        },
        ColumnType::Bool => match col.as_boolean().map_err(element_err_to_addax)? {
            Some(b) => Ok(Value::Bool(b)),
            None => Ok(Value::Null),
        },
        ColumnType::Bytes => match col.as_bytes().map_err(element_err_to_addax)? {
            Some(b) => Ok(Value::String(
                b.iter().map(|byte| format!("{byte:02x}")).collect(),
            )),
            None => Ok(Value::Null),
        },
        ColumnType::String | ColumnType::Date | ColumnType::Array | ColumnType::JavaObject => {
            match col.as_string().map_err(element_err_to_addax)? {
                Some(s) => Ok(Value::String(s)),
                None => Ok(Value::Null),
            }
        }
        ColumnType::Timestamp => match col.as_timestamp().map_err(element_err_to_addax)? {
            Some(ts) => Ok(Value::Number(Number::from(ts.epoch_millis))),
            None => Ok(Value::Null),
        },
    }
}

/// Formats an Addax [`Column`] as an IoTDB table-model SQL literal (all 12 `ColumnType` variants).
pub fn format_sql_literal(col: &Column) -> Result<String, AddaxException> {
    if col.is_null() {
        return Ok("NULL".to_owned());
    }
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok("NULL".to_owned()),
        ColumnType::Int | ColumnType::Long => match col.as_long().map_err(element_err_to_addax)? {
            Some(v) => Ok(v.to_string()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Double => match col.as_double().map_err(element_err_to_addax)? {
            Some(v) => {
                if v.is_finite() {
                    Ok(v.to_string())
                } else {
                    Ok("NULL".to_owned())
                }
            }
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Bool => match col.as_boolean().map_err(element_err_to_addax)? {
            Some(b) => Ok(if b { "true" } else { "false" }.to_owned()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Bytes => match col.as_bytes().map_err(element_err_to_addax)? {
            Some(b) => {
                let hex: String = b.iter().map(|byte| format!("{byte:02x}")).collect();
                Ok(format!("X'{hex}'"))
            }
            None => Ok("NULL".to_owned()),
        },
        ColumnType::Timestamp => match col.as_timestamp().map_err(element_err_to_addax)? {
            Some(ts) => Ok(ts.epoch_millis.to_string()),
            None => Ok("NULL".to_owned()),
        },
        ColumnType::String | ColumnType::Date | ColumnType::Array | ColumnType::JavaObject => {
            match col.as_string().map_err(element_err_to_addax)? {
                Some(s) => Ok(format!("'{}'", s.replace('\'', "''"))),
                None => Ok("NULL".to_owned()),
            }
        }
    }
}

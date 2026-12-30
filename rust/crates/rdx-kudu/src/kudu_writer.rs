//! Addax-compatible `kuduwriter` plugin (`KuduWriterJob` + `KuduWriterTask`).

use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::{Number, Value};

use crate::kudu_rpc::{KuduClient, KuduWriteMode};
use crate::{
    check_kerberos_supported, config_err_to_addax, element_err_to_addax, extract_string_list,
};

const LOGGER_JOB: &str = "KuduWriter$Job";
const LOGGER_TASK: &str = "KuduWriter$Task";

#[derive(Debug, Clone)]
struct WriterOptions {
    master_address: String,
    table: String,
    columns: Vec<String>,
    write_mode: KuduWriteMode,
    batch_size: usize,
    skip_fail: bool,
    timeout: Duration,
}

impl WriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        check_kerberos_supported(config)?;
        let master_address = config
            .get_string("masterAddress")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("masterAddress"))?;
        let table = config
            .get_string("table")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("table"))?;
        let columns = extract_string_list(config, "column")?;
        if columns.is_empty() {
            return Err(AddaxException::missing_config("column"));
        }
        let raw_mode = config
            .get_string("writeMode")
            .map_err(config_err_to_addax)?;
        let write_mode = KuduWriteMode::parse(raw_mode.as_deref())?;
        let batch_size = config
            .get_int_or("batchSize", 1000)
            .map_err(config_err_to_addax)?
            .max(1) as usize;
        let skip_fail = config
            .get_bool_or("skipFail", false)
            .map_err(config_err_to_addax)?;
        let timeout_ms = config
            .get_long_or("timeout", 30_000)
            .map_err(config_err_to_addax)?
            .max(500) as u64;
        Ok(Self {
            master_address,
            table,
            columns,
            write_mode,
            batch_size,
            skip_fail,
            timeout: Duration::from_millis(timeout_ms),
        })
    }
}

/// Job coordinator for `kuduwriter`.
#[derive(Debug, Clone)]
pub struct KuduWriterJob {
    config: Configuration,
    options: Option<WriterOptions>,
}

impl KuduWriterJob {
    /// Creates a new [`KuduWriterJob`].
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

    /// Logs resolved master and table.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared kuduwriter (master={}, table={}, mode={})",
                    opts.master_address,
                    opts.table,
                    opts.write_mode.as_str()
                ),
            );
        }
        Ok(())
    }

    /// Splits into `mandatory_number` task slices.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "KuduWriterJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, mandatory_number.max(1)))
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed kuduwriter job");
        Ok(())
    }
}

/// Task executor for `kuduwriter`.
#[derive(Debug, Clone)]
pub struct KuduWriterTask {
    options: WriterOptions,
}

impl KuduWriterTask {
    /// Creates a new [`KuduWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = WriterOptions::from_config(&config)?;
        Ok(Self { options })
    }

    /// Task-level prepare hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Streams records into Kudu via HRPC `OpenTable` + batched `Write`.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut client = KuduClient::connect(
            &self.options.master_address,
            self.options.timeout,
            self.options.timeout,
        )?;
        let _ = client.open_table(&self.options.table)?;

        let mut recs: Vec<DefaultRecord> = Vec::with_capacity(self.options.batch_size);
        let mut rows: Vec<Vec<Value>> = Vec::with_capacity(self.options.batch_size);
        let mut written = 0usize;

        while let Some(rec) = stream.next_record()? {
            let mut row = Vec::with_capacity(self.options.columns.len());
            for idx in 0..self.options.columns.len() {
                let val = match rec.get_column(idx) {
                    None => Value::Null,
                    Some(col) => column_to_json(col)?,
                };
                row.push(val);
            }
            recs.push(rec);
            rows.push(row);
            if rows.len() >= self.options.batch_size {
                written += self.flush(&mut client, &mut recs, &mut rows, stream, logger)?;
            }
        }
        if !rows.is_empty() {
            written += self.flush(&mut client, &mut recs, &mut rows, stream, logger)?;
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished kuduwriter task (wrote {written} records)"),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    fn flush(
        &self,
        client: &mut KuduClient,
        recs: &mut Vec<DefaultRecord>,
        rows: &mut Vec<Vec<Value>>,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        let batch_recs = std::mem::take(recs);
        let batch_rows = std::mem::take(rows);
        let total = batch_rows.len();
        let errors = client.write_batch(
            &self.options.table,
            self.options.write_mode,
            &self.options.columns,
            &batch_rows,
        )?;
        if !errors.is_empty() {
            if !self.options.skip_fail {
                let (_, first_msg) = &errors[0];
                return Err(AddaxException::new(ErrorCode::ExecuteFail, first_msg));
            }
            for (idx, msg) in &errors {
                if let Some(rec) = batch_recs.get(*idx) {
                    logger.warn(LOGGER_TASK, msg);
                    stream.dirty(rec.clone(), msg);
                }
            }
        }
        Ok(total.saturating_sub(errors.len()))
    }
}

fn column_to_json(col: &Column) -> Result<Value, AddaxException> {
    if col.is_null() {
        return Ok(Value::Null);
    }
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok(Value::Null),
        ColumnType::Int | ColumnType::Long => Ok(col
            .as_long()
            .map_err(element_err_to_addax)?
            .map_or(Value::Null, |v| Value::Number(Number::from(v)))),
        ColumnType::Double => Ok(col
            .as_double()
            .map_err(element_err_to_addax)?
            .and_then(Number::from_f64)
            .map_or(Value::Null, Value::Number)),
        ColumnType::Bool => Ok(col
            .as_boolean()
            .map_err(element_err_to_addax)?
            .map_or(Value::Null, Value::Bool)),
        ColumnType::Bytes => Ok(col
            .as_bytes()
            .map_err(element_err_to_addax)?
            .map_or(Value::Null, |b| {
                Value::String(b.iter().map(|byte| format!("{byte:02x}")).collect())
            })),
        ColumnType::Timestamp => Ok(col
            .as_timestamp()
            .map_err(element_err_to_addax)?
            .map_or(Value::Null, |ts| {
                Value::Number(Number::from(ts.epoch_millis))
            })),
        ColumnType::String | ColumnType::Date | ColumnType::Array | ColumnType::JavaObject => {
            Ok(col
                .as_string()
                .map_err(element_err_to_addax)?
                .map_or(Value::Null, Value::String))
        }
    }
}

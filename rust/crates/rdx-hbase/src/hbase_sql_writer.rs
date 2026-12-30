//! Addax-compatible `hbase20xsqlwriter` plugin (Apache Phoenix Query Server / Avatica).

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType};
use rdx_storage::{RecordStream, StorageLogger, split_configs};

use crate::avatica::{AvaticaClient, resolve_phoenix_endpoint};
use crate::{config_err_to_addax, element_err_to_addax, extract_string_list};

const LOGGER_JOB: &str = "Hbase20xSqlWriter$Job";
const LOGGER_TASK: &str = "Hbase20xSqlWriter$Task";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NullMode {
    Skip,
    Empty,
}

impl NullMode {
    fn parse(raw: Option<&str>) -> Result<Self, AddaxException> {
        let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::Skip);
        };
        match s.to_ascii_lowercase().as_str() {
            "skip" => Ok(Self::Skip),
            "empty" => Ok(Self::Empty),
            other => Err(AddaxException::illegal_config_value("nullMode", other)),
        }
    }
}

#[derive(Debug, Clone)]
struct WriterOptions {
    endpoint: String,
    target_table: String,
    columns: Vec<String>,
    null_mode: NullMode,
    batch_size: usize,
}

impl WriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let endpoint = resolve_phoenix_endpoint(config)?;
        let table = config
            .get_string("table")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("table"))?;
        let schema = config
            .get_string("schema")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let target_table = match schema {
            Some(sc) => format!("{sc}.{table}"),
            None => table,
        };
        let columns = extract_string_list(config, "column")?;
        if columns.is_empty() {
            return Err(AddaxException::missing_config("column"));
        }
        let raw_null_mode = config.get_string("nullMode").map_err(config_err_to_addax)?;
        let null_mode = NullMode::parse(raw_null_mode.as_deref())?;
        let batch_size = config
            .get_int_or("batchSize", 256)
            .map_err(config_err_to_addax)?
            .max(1) as usize;
        Ok(Self {
            endpoint,
            target_table,
            columns,
            null_mode,
            batch_size,
        })
    }
}

/// Job coordinator for `hbase20xsqlwriter`.
#[derive(Debug, Clone)]
pub struct Hbase20xSqlWriterJob {
    config: Configuration,
    options: Option<WriterOptions>,
}

impl Hbase20xSqlWriterJob {
    /// Creates a new [`Hbase20xSqlWriterJob`].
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

    /// Logs resolved target table.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared hbase20xsqlwriter (table={}, endpoint={})",
                    opts.target_table, opts.endpoint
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
                "Hbase20xSqlWriterJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, mandatory_number.max(1)))
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed hbase20xsqlwriter job");
        Ok(())
    }
}

/// Task executor for `hbase20xsqlwriter`.
#[derive(Debug, Clone)]
pub struct Hbase20xSqlWriterTask {
    options: WriterOptions,
    client: AvaticaClient,
}

impl Hbase20xSqlWriterTask {
    /// Creates a new [`Hbase20xSqlWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = WriterOptions::from_config(&config)?;
        let client = AvaticaClient::new(&options.endpoint)?;
        Ok(Self { options, client })
    }

    /// Task-level prepare hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Streams records into Phoenix via Avatica `UPSERT INTO` statements.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        self.client.open_connection()?;
        let stmt_id = self.client.create_statement()?;
        let mut written = 0usize;
        let result = (|| {
            while let Some(rec) = stream.next_record()? {
                let mut cols = Vec::with_capacity(self.options.columns.len());
                let mut vals = Vec::with_capacity(self.options.columns.len());
                for (idx, name) in self.options.columns.iter().enumerate() {
                    let Some(col) = rec.get_column(idx) else {
                        if self.options.null_mode == NullMode::Empty {
                            cols.push(name.clone());
                            vals.push("''".to_owned());
                        }
                        continue;
                    };
                    if col.is_null() {
                        match self.options.null_mode {
                            NullMode::Skip => continue,
                            NullMode::Empty => {
                                cols.push(name.clone());
                                vals.push("''".to_owned());
                            }
                        }
                    } else {
                        cols.push(name.clone());
                        vals.push(format_phoenix_literal(col)?);
                    }
                }
                if cols.is_empty() {
                    continue;
                }
                let sql = format!(
                    "UPSERT INTO {} ({}) VALUES ({})",
                    self.options.target_table,
                    cols.join(", "),
                    vals.join(", ")
                );
                let _ = self
                    .client
                    .prepare_and_execute(stmt_id, &sql, self.options.batch_size)?;
                written += 1;
            }
            Ok(())
        })();
        self.client.close_statement(stmt_id);
        self.client.close_connection();
        result?;
        logger.info(
            LOGGER_TASK,
            &format!("Finished hbase20xsqlwriter task (upserted {written} records)"),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

fn format_phoenix_literal(col: &Column) -> Result<String, AddaxException> {
    if col.is_null() {
        return Ok("NULL".to_owned());
    }
    match col.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok("NULL".to_owned()),
        ColumnType::Int | ColumnType::Long => Ok(col
            .as_long()
            .map_err(element_err_to_addax)?
            .map_or_else(|| "NULL".to_owned(), |v| v.to_string())),
        ColumnType::Double => Ok(col
            .as_double()
            .map_err(element_err_to_addax)?
            .filter(|v| v.is_finite())
            .map_or_else(|| "NULL".to_owned(), |v| v.to_string())),
        ColumnType::Bool => Ok(col.as_boolean().map_err(element_err_to_addax)?.map_or_else(
            || "NULL".to_owned(),
            |b| if b { "TRUE" } else { "FALSE" }.to_owned(),
        )),
        ColumnType::Bytes => Ok(col.as_bytes().map_err(element_err_to_addax)?.map_or_else(
            || "NULL".to_owned(),
            |b| {
                let hex: String = b.iter().map(|byte| format!("{byte:02x}")).collect();
                format!("X'{hex}'")
            },
        )),
        ColumnType::Timestamp => Ok(col
            .as_timestamp()
            .map_err(element_err_to_addax)?
            .map_or_else(|| "NULL".to_owned(), |ts| ts.epoch_millis.to_string())),
        ColumnType::String | ColumnType::Date | ColumnType::Array | ColumnType::JavaObject => {
            Ok(col.as_string().map_err(element_err_to_addax)?.map_or_else(
                || "NULL".to_owned(),
                |s| format!("'{}'", s.replace('\'', "''")),
            ))
        }
    }
}

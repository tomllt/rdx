//! Addax-compatible `hbase20xsqlreader` plugin (Apache Phoenix Query Server / Avatica).

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::{Value, json};

use crate::avatica::{AvaticaClient, resolve_phoenix_endpoint};
use crate::{config_err_to_addax, extract_string_list};

const LOGGER_JOB: &str = "Hbase20xSqlReader$Job";
const LOGGER_TASK: &str = "Hbase20xSqlReader$Task";

#[derive(Debug, Clone)]
struct ReaderOptions {
    endpoint: String,
    queries: Vec<String>,
    fetch_size: usize,
}

impl ReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let endpoint = resolve_phoenix_endpoint(config)?;
        let fetch_size = config
            .get_int_or("fetchSize", 1000)
            .map_err(config_err_to_addax)?
            .max(1) as usize;
        let mut queries = extract_string_list(config, "querySql")?;
        if queries.is_empty() {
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
            let target = match schema {
                Some(sc) => format!("{sc}.{table}"),
                None => table,
            };
            let columns = extract_string_list(config, "column")?;
            let proj = if columns.is_empty() {
                "*".to_owned()
            } else {
                columns.join(", ")
            };
            let where_clause = config
                .get_string("where")
                .map_err(config_err_to_addax)?
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            let mut sql = format!("SELECT {proj} FROM {target}");
            if let Some(w) = where_clause {
                sql.push_str(" WHERE ");
                sql.push_str(&w);
            }
            queries.push(sql);
        }
        Ok(Self {
            endpoint,
            queries,
            fetch_size,
        })
    }
}

/// Job coordinator for `hbase20xsqlreader`.
#[derive(Debug, Clone)]
pub struct Hbase20xSqlReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
}

impl Hbase20xSqlReaderJob {
    /// Creates a new [`Hbase20xSqlReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = ReaderOptions::from_config(&self.config)?;
        self.options = Some(opts);
        Ok(())
    }

    /// Logs resolved endpoint and query count.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared hbase20xsqlreader (endpoint={}, queries={})",
                    opts.endpoint,
                    opts.queries.len()
                ),
            );
        }
        Ok(())
    }

    /// Splits into one slice per query SQL.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "Hbase20xSqlReaderJob::init must be called before split",
            ));
        };
        if advice_number == 0 {
            return Err(AddaxException::illegal_config_value("adviceNumber", 0));
        }
        let mut out = Vec::with_capacity(opts.queries.len());
        for sql in &opts.queries {
            let mut slice = self.config.clone();
            let _ = slice
                .set("querySql", json!([sql]))
                .map_err(config_err_to_addax)?;
            out.push(slice);
        }
        Ok(out)
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed hbase20xsqlreader job");
        Ok(())
    }
}

/// Task executor for `hbase20xsqlreader`.
#[derive(Debug, Clone)]
pub struct Hbase20xSqlReaderTask {
    options: ReaderOptions,
    client: AvaticaClient,
}

impl Hbase20xSqlReaderTask {
    /// Creates a new [`Hbase20xSqlReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = ReaderOptions::from_config(&config)?;
        let client = AvaticaClient::new(&options.endpoint)?;
        Ok(Self { options, client })
    }

    /// Executes paged Avatica queries and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        self.client.open_connection()?;
        let stmt_id = self.client.create_statement()?;
        let mut emitted = 0usize;
        let result = (|| {
            for sql in &self.options.queries {
                logger.info(LOGGER_TASK, &format!("Executing Phoenix SQL: {sql}"));
                let Some(mut frame) =
                    self.client
                        .prepare_and_execute(stmt_id, sql, self.options.fetch_size)?
                else {
                    continue;
                };
                loop {
                    let count = frame.rows.len();
                    for row in frame.rows {
                        let mut rec = DefaultRecord::new();
                        for cell in &row {
                            rec.add_column(json_to_col(cell));
                        }
                        emitter.send(rec)?;
                        emitted += 1;
                    }
                    if frame.done || count == 0 {
                        break;
                    }
                    let next_offset = frame.offset + count;
                    frame = self
                        .client
                        .fetch(stmt_id, next_offset, self.options.fetch_size)?;
                }
            }
            Ok(())
        })();
        self.client.close_statement(stmt_id);
        self.client.close_connection();
        result?;
        logger.info(
            LOGGER_TASK,
            &format!("Finished hbase20xsqlreader task (emitted {emitted} records)"),
        );
        Ok(())
    }
}

fn json_to_col(val: &Value) -> Column {
    match val {
        Value::Null => Column::from_string(None::<String>),
        Value::Bool(b) => Column::from_bool(Some(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Column::from_i64(Some(i))
            } else if let Some(f) = n.as_f64() {
                Column::from_f64(Some(f))
                    .unwrap_or_else(|_| Column::from_string(Some(f.to_string())))
            } else {
                Column::from_string(Some(n.to_string()))
            }
        }
        Value::String(s) => Column::from_string(Some(s.clone())),
        other => Column::from_string(Some(other.to_string())),
    }
}

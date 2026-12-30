//! Addax-compatible `kudureader` plugin (`KuduReaderJob` + `KuduReaderTask`).

use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger, split_configs};
use serde_json::Value;

use crate::kudu_rpc::{KuduClient, KuduPredicate, parse_kudu_where};
use crate::{check_kerberos_supported, config_err_to_addax, extract_string_list};

const LOGGER_JOB: &str = "KuduReader$Job";
const LOGGER_TASK: &str = "KuduReader$Task";

#[derive(Debug, Clone)]
struct ReaderOptions {
    master_address: String,
    table: String,
    columns: Vec<String>,
    predicates: Vec<KuduPredicate>,
    lower_bound: Option<Value>,
    upper_bound: Option<Value>,
    scan_timeout: Duration,
    read_timeout: Duration,
}

impl ReaderOptions {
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
        let where_val = config.get("where").map_err(config_err_to_addax)?;
        let predicates = parse_kudu_where(where_val);
        let lower_bound = config
            .get("lowerBound")
            .map_err(config_err_to_addax)?
            .cloned();
        let upper_bound = config
            .get("upperBound")
            .map_err(config_err_to_addax)?
            .cloned();
        let scan_ms = config
            .get_long_or("scanTimeout", 30_000)
            .map_err(config_err_to_addax)?
            .max(500) as u64;
        let read_ms = config
            .get_long_or("readTimeout", 30_000)
            .map_err(config_err_to_addax)?
            .max(500) as u64;
        Ok(Self {
            master_address,
            table,
            columns,
            predicates,
            lower_bound,
            upper_bound,
            scan_timeout: Duration::from_millis(scan_ms),
            read_timeout: Duration::from_millis(read_ms),
        })
    }
}

/// Job coordinator for `kudureader`.
#[derive(Debug, Clone)]
pub struct KuduReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
}

impl KuduReaderJob {
    /// Creates a new [`KuduReaderJob`].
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

    /// Logs resolved table and master addresses.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared kudureader (master={}, table={}, predicates={})",
                    opts.master_address,
                    opts.table,
                    opts.predicates.len()
                ),
            );
        }
        Ok(())
    }

    /// Splits into `advice_number` task slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "KuduReaderJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, advice_number.max(1)))
    }

    /// Job-level post hook.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Completed kudureader job");
        Ok(())
    }
}

/// Task executor for `kudureader`.
#[derive(Debug, Clone)]
pub struct KuduReaderTask {
    options: ReaderOptions,
}

impl KuduReaderTask {
    /// Creates a new [`KuduReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = ReaderOptions::from_config(&config)?;
        Ok(Self { options })
    }

    /// Connects via Kudu HRPC, runs `OpenTable` + `Scan`, and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut client = KuduClient::connect(
            &self.options.master_address,
            self.options.scan_timeout,
            self.options.read_timeout,
        )?;
        let _ = client.open_table(&self.options.table)?;
        let rows = client.scan(
            &self.options.table,
            &self.options.columns,
            &self.options.predicates,
            self.options.lower_bound.as_ref(),
            self.options.upper_bound.as_ref(),
        )?;
        let mut emitted = 0usize;
        for row in rows {
            let mut rec = DefaultRecord::new();
            for cell in &row {
                rec.add_column(json_to_col(cell));
            }
            emitter.send(rec)?;
            emitted += 1;
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished kudureader task (emitted {emitted} records)"),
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

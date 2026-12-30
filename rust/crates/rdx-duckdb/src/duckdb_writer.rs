//! Addax-compatible `duckdbwriter` plugin (`DuckDbWriterJob` + `DuckDbWriterTask`).

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::DefaultRecord;
use rdx_storage::{RecordStream, StorageLogger, split_configs};

use crate::transport::{
    DuckDbSession, format_duckdb_literal, parse_duckdb_target, quote_duckdb_ident,
};
use crate::{
    config_err_to_addax, extract_conn_string_list, extract_connection_value, extract_string_list,
};

const LOGGER_JOB: &str = "DuckDbWriter$Job";
const LOGGER_TASK: &str = "DuckDbWriter$Task";
const DEFAULT_BATCH_SIZE: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteMode {
    Insert,
    Replace,
}

impl WriteMode {
    fn parse(raw: Option<&str>) -> Result<Self, AddaxException> {
        let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::Insert);
        };
        match s.to_ascii_lowercase().as_str() {
            "insert" | "append" => Ok(Self::Insert),
            "replace" | "overwrite" => Ok(Self::Replace),
            other => Err(AddaxException::illegal_config_value("writeMode", other)),
        }
    }
}

#[derive(Debug, Clone)]
struct WriterOptions {
    table: String,
    columns: Vec<String>,
    write_mode: WriteMode,
    batch_size: usize,
    pre_sql: Vec<String>,
    post_sql: Vec<String>,
}

impl WriterOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let _ = parse_duckdb_target(config)?;
        let conn = extract_connection_value(config)?;
        let table = extract_string_list(config, "table")?
            .into_iter()
            .next()
            .or_else(|| extract_conn_string_list(conn, "table").into_iter().next())
            .ok_or_else(|| AddaxException::missing_config("table"))?;
        let mut columns = extract_string_list(config, "column")?;
        if columns.is_empty() {
            columns = extract_conn_string_list(conn, "column");
        }
        if columns.is_empty() {
            return Err(AddaxException::missing_config("column"));
        }
        let raw_mode = config
            .get_string("writeMode")
            .map_err(config_err_to_addax)?;
        let write_mode = WriteMode::parse(raw_mode.as_deref())?;
        let batch_raw = config
            .get_long_or("batchSize", DEFAULT_BATCH_SIZE as i64)
            .map_err(config_err_to_addax)?;
        if batch_raw <= 0 {
            return Err(AddaxException::illegal_config_value("batchSize", batch_raw));
        }
        let batch_size = usize::try_from(batch_raw)
            .map_err(|_| AddaxException::illegal_config_value("batchSize", batch_raw))?;
        let pre_sql = extract_string_list(config, "preSql")?;
        let post_sql = extract_string_list(config, "postSql")?;
        Ok(Self {
            table,
            columns,
            write_mode,
            batch_size,
            pre_sql,
            post_sql,
        })
    }
}

/// Job coordinator for `duckdbwriter`.
#[derive(Debug, Clone)]
pub struct DuckDbWriterJob {
    config: Configuration,
    options: Option<WriterOptions>,
}

impl DuckDbWriterJob {
    /// Creates a new [`DuckDbWriterJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters (no username required for DuckDB).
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
            let session = DuckDbSession::from_config(&self.config)?;
            for sql in &opts.pre_sql {
                logger.info(LOGGER_JOB, &format!("Executing preSql: {sql}"));
                session.execute_non_query(sql)?;
            }
        }
        Ok(())
    }

    /// Splits into `mandatory_number` cloned task configurations.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.options.is_none() {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DuckDbWriterJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, mandatory_number.max(1)))
    }

    /// Executes job-level `postSql` statements when configured.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(opts) = &self.options
            && !opts.post_sql.is_empty()
        {
            let session = DuckDbSession::from_config(&self.config)?;
            for sql in &opts.post_sql {
                logger.info(LOGGER_JOB, &format!("Executing postSql: {sql}"));
                session.execute_non_query(sql)?;
            }
        }
        Ok(())
    }
}

/// Task executor for `duckdbwriter`.
#[derive(Debug, Clone)]
pub struct DuckDbWriterTask {
    options: WriterOptions,
    session: DuckDbSession,
}

impl DuckDbWriterTask {
    /// Creates a new [`DuckDbWriterTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = WriterOptions::from_config(&config)?;
        let session = DuckDbSession::from_config(&config)?;
        Ok(Self { options, session })
    }

    /// Task-level prepare hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Streams records into DuckDB in batched `INSERT` / `INSERT OR REPLACE` statements.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut buffer: Vec<DefaultRecord> = Vec::with_capacity(self.options.batch_size);
        let mut written = 0usize;
        while let Some(rec) = stream.next_record()? {
            buffer.push(rec);
            if buffer.len() >= self.options.batch_size {
                written += self.flush_batch(&mut buffer, stream, logger)?;
            }
        }
        if !buffer.is_empty() {
            written += self.flush_batch(&mut buffer, stream, logger)?;
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished duckdbwriter task (wrote {written} records)"),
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
        let mut tuples = Vec::with_capacity(batch.len());
        for rec in batch {
            let mut vals = Vec::with_capacity(self.options.columns.len());
            let mut ok = true;
            for idx in 0..self.options.columns.len() {
                match rec.get_column(idx) {
                    None => vals.push("NULL".to_owned()),
                    Some(col) => match format_duckdb_literal(col) {
                        Ok(lit) => vals.push(lit),
                        Err(err) => {
                            let msg = err.to_string();
                            logger.warn(LOGGER_TASK, &msg);
                            stream.dirty(rec.clone(), &msg);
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
        let verb = match self.options.write_mode {
            WriteMode::Insert => "INSERT INTO",
            WriteMode::Replace => "INSERT OR REPLACE INTO",
        };
        let cols = self
            .options
            .columns
            .iter()
            .map(|c| quote_duckdb_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "{verb} {} ({cols}) VALUES {}",
            quote_duckdb_ident(&self.options.table),
            tuples.join(", ")
        );
        self.session.execute_non_query(&sql)?;
        Ok(tuples.len())
    }
}

//! Addax-compatible `duckdbreader` plugin (`DuckDbReaderJob` + `DuckDbReaderTask`).

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_storage::{RecordEmitter, StorageLogger};
use serde_json::json;

use crate::transport::{DuckDbSession, parse_duckdb_target, quote_duckdb_ident};
use crate::{
    config_err_to_addax, extract_conn_string_list, extract_connection_value, extract_string_list,
};

const LOGGER_JOB: &str = "DuckDbReader$Job";
const LOGGER_TASK: &str = "DuckDbReader$Task";

#[derive(Debug, Clone)]
struct ReaderOptions {
    columns: Vec<String>,
    queries: Vec<String>,
}

impl ReaderOptions {
    fn from_config(config: &Configuration) -> Result<Self, AddaxException> {
        let _ = parse_duckdb_target(config)?;
        let conn = extract_connection_value(config)?;
        let mut columns = extract_string_list(config, "column")?;
        if columns.is_empty() {
            columns = extract_conn_string_list(conn, "column");
        }
        if columns.is_empty() {
            columns.push("*".to_owned());
        }

        let mut queries = extract_conn_string_list(conn, "querySql");
        if queries.is_empty() {
            queries = extract_string_list(config, "querySql")?;
        }
        if queries.is_empty() {
            let mut tables = extract_string_list(config, "table")?;
            if tables.is_empty() {
                tables = extract_conn_string_list(conn, "table");
            }
            if tables.is_empty() {
                return Err(AddaxException::new(
                    ErrorCode::RequiredValue,
                    "DuckDbReader requires 'connection.table' or 'connection.querySql'",
                ));
            }
            let where_clause = config
                .get_string("where")
                .map_err(config_err_to_addax)?
                .map(|s| s.trim().trim_end_matches(';').to_owned())
                .filter(|s| !s.is_empty());
            let proj = if columns.len() == 1 && columns[0] == "*" {
                "*".to_owned()
            } else {
                columns
                    .iter()
                    .map(|c| quote_duckdb_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            for tbl in tables {
                let mut sql = format!("SELECT {proj} FROM {}", quote_duckdb_ident(&tbl));
                if let Some(ref w) = where_clause {
                    sql.push_str(" WHERE ");
                    sql.push_str(w);
                }
                queries.push(sql);
            }
        }
        Ok(Self { columns, queries })
    }
}

/// Job coordinator for `duckdbreader`.
#[derive(Debug, Clone)]
pub struct DuckDbReaderJob {
    config: Configuration,
    options: Option<ReaderOptions>,
}

impl DuckDbReaderJob {
    /// Creates a new [`DuckDbReaderJob`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            options: None,
        }
    }

    /// Validates configuration parameters (no username required for DuckDB).
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let opts = ReaderOptions::from_config(&self.config)?;
        self.options = Some(opts);
        Ok(())
    }

    /// Logs query count before splitting.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.options.is_none() {
            self.init()?;
        }
        if let Some(opts) = &self.options {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared duckdbreader with {} query slice(s)",
                    opts.queries.len()
                ),
            );
        }
        Ok(())
    }

    /// Splits into one slice per table / query SQL.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let Some(opts) = &self.options else {
            return Err(AddaxException::new(
                ErrorCode::PluginInitError,
                "DuckDbReaderJob::init must be called before split",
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
        logger.info(LOGGER_JOB, "Completed duckdbreader job");
        Ok(())
    }
}

/// Task executor for `duckdbreader`.
#[derive(Debug, Clone)]
pub struct DuckDbReaderTask {
    options: ReaderOptions,
    session: DuckDbSession,
}

impl DuckDbReaderTask {
    /// Creates a new [`DuckDbReaderTask`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let options = ReaderOptions::from_config(&config)?;
        let session = DuckDbSession::from_config(&config)?;
        Ok(Self { options, session })
    }

    /// Executes configured SQL queries and emits records.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut total = 0usize;
        for sql in &self.options.queries {
            logger.info(LOGGER_TASK, &format!("Executing DuckDB query: {sql}"));
            let rows = self.session.execute_query(sql, &self.options.columns)?;
            for rec in rows {
                emitter.send(rec)?;
                total += 1;
            }
        }
        logger.info(
            LOGGER_TASK,
            &format!("Finished duckdbreader task (emitted {total} records)"),
        );
        Ok(())
    }
}

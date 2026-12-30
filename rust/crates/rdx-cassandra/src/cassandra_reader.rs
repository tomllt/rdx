//! Addax-compatible `cassandrareader` plugin (`CassandraReaderJob` + `CassandraReaderTask`)
//! backed by pure-Rust CQL Native Protocol v4 paged queries.

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::DefaultRecord;
use rdx_storage::{RecordEmitter, StorageLogger, split_configs};

use crate::cql_proto::{
    ConsistencyLevel, CqlColumnSpec, CqlResult, connect_and_startup, decode_cell_to_column,
    map_config_err, parse_hosts, parse_port,
};

const LOGGER_JOB: &str = "CassandraReader$Job";
const LOGGER_TASK: &str = "CassandraReader$Task";
const DEFAULT_PORT: i32 = 9042;
const DEFAULT_CONSISTENCY: &str = "LOCAL_QUORUM";
const DEFAULT_FETCH_SIZE: i32 = 5000;

#[derive(Debug, Clone)]
struct ReaderSettings {
    hosts: Vec<String>,
    port: u16,
    username: Option<String>,
    password: Option<String>,
    keyspace: String,
    table: String,
    columns: Vec<String>,
    where_clause: Option<String>,
    consistency: ConsistencyLevel,
    allow_filtering: bool,
    fetch_size: i32,
}

impl ReaderSettings {
    fn from_config(cfg: &Configuration) -> Result<Self, AddaxException> {
        let host_raw = cfg
            .get_string("host")
            .map_err(map_config_err)?
            .ok_or_else(|| AddaxException::missing_config("host"))?;
        let hosts = parse_hosts(&host_raw)?;

        let port_raw = cfg
            .get_int_or("port", DEFAULT_PORT)
            .map_err(map_config_err)?;
        let port = parse_port(port_raw)?;

        let username = cfg
            .get_string("username")
            .map_err(map_config_err)?
            .filter(|s| !s.is_empty());
        let password = cfg.get_string("password").map_err(map_config_err)?;

        let keyspace = cfg
            .get_string("keyspace")
            .map_err(map_config_err)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("keyspace"))?;

        let table = cfg
            .get_string("table")
            .map_err(map_config_err)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AddaxException::missing_config("table"))?;

        let columns: Vec<String> = cfg
            .get_string_list("column")
            .map_err(map_config_err)?
            .into_iter()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        if columns.is_empty() {
            return Err(AddaxException::missing_config("column"));
        }

        let where_clause = cfg
            .get_string("where")
            .map_err(map_config_err)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        let cl_raw = cfg
            .get_string_or("consistencyLevel", DEFAULT_CONSISTENCY)
            .map_err(map_config_err)?;
        let consistency = ConsistencyLevel::parse(&cl_raw)?;

        let allow_filtering = cfg
            .get_bool_or("allowFiltering", false)
            .map_err(map_config_err)?;

        let fetch_size = cfg
            .get_int_or("fetchSize", DEFAULT_FETCH_SIZE)
            .map_err(map_config_err)?;
        if fetch_size <= 0 {
            return Err(AddaxException::illegal_config_value(
                "fetchSize",
                fetch_size,
            ));
        }

        Ok(Self {
            hosts,
            port,
            username,
            password,
            keyspace,
            table,
            columns,
            where_clause,
            consistency,
            allow_filtering,
            fetch_size,
        })
    }

    fn build_select_cql(&self) -> String {
        let mut cql = format!(
            "SELECT {} FROM {}.{}",
            self.columns.join(", "),
            self.keyspace,
            self.table
        );
        if let Some(clause) = &self.where_clause {
            cql.push_str(" WHERE ");
            cql.push_str(clause);
        }
        if self.allow_filtering {
            cql.push_str(" ALLOW FILTERING");
        }
        cql
    }
}

/// Job coordinator for `cassandrareader`.
#[derive(Debug, Clone)]
pub struct CassandraReaderJob {
    config: Configuration,
    settings: Option<ReaderSettings>,
}

impl CassandraReaderJob {
    /// Creates a new `CassandraReaderJob` from plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            settings: None,
        }
    }

    /// Validates all `cassandrareader` configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let settings = ReaderSettings::from_config(&self.config)?;
        self.settings = Some(settings);
        Ok(())
    }

    /// Runs job-level preparation.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.settings.is_none() {
            self.init()?;
        }
        if let Some(settings) = &self.settings {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared cassandrareader for {:?}:{} {}.{} (consistency={:?}, fetchSize={})",
                    settings.hosts,
                    settings.port,
                    settings.keyspace,
                    settings.table,
                    settings.consistency,
                    settings.fetch_size
                ),
            );
        }
        Ok(())
    }

    /// Splits reader configuration across `advice_number` task slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.settings.is_none() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "CassandraReaderJob::init must be called before split",
            ));
        }
        let count = advice_number.max(1);
        Ok(split_configs(&self.config, count))
    }

    /// Finalization hook after all reader tasks finish.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Finished cassandrareader job");
        Ok(())
    }
}

/// Task executor for `cassandrareader`.
#[derive(Debug, Clone)]
pub struct CassandraReaderTask {
    settings: ReaderSettings,
}

impl CassandraReaderTask {
    /// Builds a [`CassandraReaderTask`] from a task-level [`Configuration`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let settings = ReaderSettings::from_config(&config)?;
        Ok(Self { settings })
    }

    /// Builds the CQL `SELECT` statement that this task will execute.
    #[must_use]
    pub fn query_string(&self) -> String {
        self.settings.build_select_cql()
    }

    /// Connects to Cassandra, pages through all `RESULT::Rows` pages via `paging_state`,
    /// and emits decoded [`DefaultRecord`]s into `emitter`.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let cql = self.query_string();
        logger.info(LOGGER_TASK, &format!("Executing CQL query: {cql}"));

        let mut client = connect_and_startup(
            &self.settings.hosts,
            self.settings.port,
            self.settings.username.as_deref(),
            self.settings.password.as_deref(),
        )?;

        let mut paging_state: Option<Vec<u8>> = None;
        let mut cached_columns: Vec<CqlColumnSpec> = Vec::new();
        let mut emitted_rows: usize = 0;

        loop {
            let result = client.query_paged(
                &cql,
                self.settings.consistency,
                Some(self.settings.fetch_size),
                paging_state.as_deref(),
            )?;

            match result {
                CqlResult::Rows(page) => {
                    if !page.columns.is_empty() {
                        cached_columns = page.columns;
                    }
                    for raw_row in &page.rows {
                        match build_record_from_row(&cached_columns, raw_row) {
                            Ok(record) => {
                                emitter.send(record)?;
                                emitted_rows += 1;
                            }
                            Err(err) => {
                                let msg = err.to_string();
                                logger.warn(LOGGER_TASK, &msg);
                                emitter.dirty(None, &msg);
                            }
                        }
                    }
                    paging_state = page.paging_state;
                    if paging_state.is_none() {
                        break;
                    }
                }
                CqlResult::Void => break,
                other => {
                    return Err(AddaxException::new(
                        ErrorCode::ExecuteFail,
                        format!("unexpected CQL result for SELECT query: {other:?}"),
                    ));
                }
            }
        }

        logger.info(
            LOGGER_TASK,
            &format!("Finished cassandrareader task (emitted {emitted_rows} records)"),
        );
        Ok(())
    }
}

fn build_record_from_row(
    columns: &[CqlColumnSpec],
    raw_row: &[Option<Vec<u8>>],
) -> Result<DefaultRecord, AddaxException> {
    if columns.len() != raw_row.len() {
        return Err(AddaxException::new(
            ErrorCode::ExecuteFail,
            format!(
                "CQL row cell count ({}) does not match column metadata count ({})",
                raw_row.len(),
                columns.len()
            ),
        ));
    }
    let mut record = DefaultRecord::new();
    for (spec, cell) in columns.iter().zip(raw_row.iter()) {
        let col = decode_cell_to_column(spec.data_type, cell.as_deref())?;
        record.add_column(col);
    }
    Ok(record)
}

//! Addax-compatible `cassandrawriter` plugin (`CassandraWriterJob` + `CassandraWriterTask`)
//! backed by pure-Rust CQL v4 `INSERT` and `BEGIN UNLOGGED BATCH ... APPLY BATCH` execution.

use chrono::{DateTime, Utc};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordStream, StorageLogger, split_configs};

use crate::cql_proto::{
    ConsistencyLevel, connect_and_startup, map_config_err, parse_hosts, parse_port,
};

const LOGGER_JOB: &str = "CassandraWriter$Job";
const LOGGER_TASK: &str = "CassandraWriter$Task";
const DEFAULT_PORT: i32 = 9042;
const DEFAULT_CONSISTENCY: &str = "LOCAL_QUORUM";
const DEFAULT_BATCH_SIZE: i32 = 1;
const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

#[derive(Debug, Clone)]
struct WriterSettings {
    hosts: Vec<String>,
    port: u16,
    username: Option<String>,
    password: Option<String>,
    keyspace: String,
    table: String,
    columns: Vec<String>,
    consistency: ConsistencyLevel,
    batch_size: usize,
    ttl: Option<i64>,
}

impl WriterSettings {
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

        let cl_raw = cfg
            .get_string_or("consistencyLevel", DEFAULT_CONSISTENCY)
            .map_err(map_config_err)?;
        let consistency = ConsistencyLevel::parse(&cl_raw)?;

        let batch_raw = cfg
            .get_int_or("batchSize", DEFAULT_BATCH_SIZE)
            .map_err(map_config_err)?;
        if batch_raw <= 0 {
            return Err(AddaxException::illegal_config_value("batchSize", batch_raw));
        }
        let batch_size = usize::try_from(batch_raw)
            .map_err(|_| AddaxException::illegal_config_value("batchSize", batch_raw))?;

        let ttl = match cfg.get_long("ttl").map_err(map_config_err)? {
            Some(v) if v < 0 => return Err(AddaxException::illegal_config_value("ttl", v)),
            Some(0) | None => None,
            Some(v) => Some(v),
        };

        Ok(Self {
            hosts,
            port,
            username,
            password,
            keyspace,
            table,
            columns,
            consistency,
            batch_size,
            ttl,
        })
    }
}

/// Job coordinator for `cassandrawriter`.
#[derive(Debug, Clone)]
pub struct CassandraWriterJob {
    config: Configuration,
    settings: Option<WriterSettings>,
}

impl CassandraWriterJob {
    /// Creates a new `CassandraWriterJob` from plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            settings: None,
        }
    }

    /// Validates all `cassandrawriter` configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let settings = WriterSettings::from_config(&self.config)?;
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
                    "Prepared cassandrawriter for {:?}:{} {}.{} (consistency={:?}, batchSize={}, ttl={:?})",
                    settings.hosts,
                    settings.port,
                    settings.keyspace,
                    settings.table,
                    settings.consistency,
                    settings.batch_size,
                    settings.ttl
                ),
            );
        }
        Ok(())
    }

    /// Splits writer configuration across `mandatory_number` task slices.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.settings.is_none() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "CassandraWriterJob::init must be called before split",
            ));
        }
        let count = mandatory_number.max(1);
        Ok(split_configs(&self.config, count))
    }

    /// Finalization hook after all writer tasks finish.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Finished cassandrawriter job");
        Ok(())
    }
}

/// Task executor for `cassandrawriter`.
#[derive(Debug, Clone)]
pub struct CassandraWriterTask {
    settings: WriterSettings,
}

impl CassandraWriterTask {
    /// Builds a [`CassandraWriterTask`] from a task-level [`Configuration`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let settings = WriterSettings::from_config(&config)?;
        Ok(Self { settings })
    }

    /// Task-level preparation hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Formats a single [`DefaultRecord`] into a CQL `INSERT INTO ... VALUES (...)` statement.
    pub fn build_insert_cql(&self, record: &DefaultRecord) -> Result<String, AddaxException> {
        let expected = self.settings.columns.len();
        if record.column_number() != expected {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "record column count ({}) does not match configured writer column count ({expected})",
                    record.column_number()
                ),
            ));
        }

        let mut values = Vec::with_capacity(expected);
        for idx in 0..expected {
            let literal = match record.get_column(idx) {
                Some(col) => format_cql_literal(col)?,
                None => "null".to_owned(),
            };
            values.push(literal);
        }

        let mut stmt = format!(
            "INSERT INTO {}.{} ({}) VALUES ({})",
            self.settings.keyspace,
            self.settings.table,
            self.settings.columns.join(", "),
            values.join(", ")
        );
        if let Some(ttl) = self.settings.ttl {
            stmt.push_str(&format!(" USING TTL {ttl}"));
        }
        Ok(stmt)
    }

    /// Wraps multiple CQL `INSERT` statements into a `BEGIN UNLOGGED BATCH ... APPLY BATCH`.
    #[must_use]
    pub fn build_batch_cql(statements: &[String]) -> String {
        let mut out = String::from("BEGIN UNLOGGED BATCH\n");
        for stmt in statements {
            out.push_str(stmt);
            if !stmt.ends_with(';') {
                out.push(';');
            }
            out.push('\n');
        }
        out.push_str("APPLY BATCH");
        out
    }

    /// Consumes records from `stream` and writes them to Cassandra as single `INSERT`s
    /// or `BEGIN UNLOGGED BATCH ... APPLY BATCH` statements.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            LOGGER_TASK,
            &format!(
                "Starting cassandrawriter task for {}.{} (batchSize={})",
                self.settings.keyspace, self.settings.table, self.settings.batch_size
            ),
        );

        let mut client = connect_and_startup(
            &self.settings.hosts,
            self.settings.port,
            self.settings.username.as_deref(),
            self.settings.password.as_deref(),
        )?;

        let mut batch: Vec<String> = Vec::with_capacity(self.settings.batch_size);
        let mut written_records: usize = 0;

        while let Some(record) = stream.next_record()? {
            match self.build_insert_cql(&record) {
                Ok(stmt) => {
                    if self.settings.batch_size <= 1 {
                        let _ = client.query(&stmt, self.settings.consistency)?;
                        written_records += 1;
                    } else {
                        batch.push(stmt);
                        written_records += 1;
                        if batch.len() >= self.settings.batch_size {
                            let cql = Self::build_batch_cql(&batch);
                            let _ = client.query(&cql, self.settings.consistency)?;
                            batch.clear();
                        }
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    logger.warn(LOGGER_TASK, &msg);
                    stream.dirty(record, &msg);
                }
            }
        }

        if !batch.is_empty() {
            let cql = if batch.len() == 1 {
                batch[0].clone()
            } else {
                Self::build_batch_cql(&batch)
            };
            let _ = client.query(&cql, self.settings.consistency)?;
            batch.clear();
        }

        logger.info(
            LOGGER_TASK,
            &format!("Finished cassandrawriter task (wrote {written_records} records)"),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }
}

/// Formats an Addax [`Column`] as a CQL literal, exhaustively covering all 12 [`ColumnType`] variants.
pub fn format_cql_literal(col: &Column) -> Result<String, AddaxException> {
    if col.is_null() {
        return Ok("null".to_owned());
    }

    match col.column_type() {
        ColumnType::Null => Ok("null".to_owned()),
        ColumnType::Bad => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            "cannot write ColumnType::Bad to Cassandra",
        )),
        ColumnType::Int | ColumnType::Long => {
            let val = col.as_long().map_err(map_element_err)?;
            Ok(val.map_or_else(|| "null".to_owned(), |v| v.to_string()))
        }
        ColumnType::Double => {
            let val = col.as_double().map_err(map_element_err)?;
            match val {
                None => Ok("null".to_owned()),
                Some(v) if v.is_finite() => Ok(v.to_string()),
                Some(v) => Err(AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!("non-finite double value cannot be written to CQL: {v}"),
                )),
            }
        }
        ColumnType::Bool => {
            let val = col.as_boolean().map_err(map_element_err)?;
            Ok(val.map_or_else(
                || "null".to_owned(),
                |b| if b { "true" } else { "false" }.to_owned(),
            ))
        }
        ColumnType::Bytes => {
            let bytes = col.as_bytes().map_err(map_element_err)?.unwrap_or_default();
            Ok(format_cql_blob(&bytes))
        }
        ColumnType::String | ColumnType::Array | ColumnType::JavaObject => {
            let val = col.as_string().map_err(map_element_err)?;
            Ok(val.map_or_else(|| "null".to_owned(), |s| escape_cql_string(&s)))
        }
        ColumnType::Date => {
            let millis = col.as_date().map_err(map_element_err)?;
            Ok(millis.map_or_else(|| "null".to_owned(), format_cql_timestamp))
        }
        ColumnType::Timestamp => {
            let ts = col.as_timestamp().map_err(map_element_err)?;
            Ok(ts.map_or_else(
                || "null".to_owned(),
                |v| format_cql_timestamp(v.epoch_millis),
            ))
        }
    }
}

/// Escapes a UTF-8 string as a CQL single-quoted string literal (`'` -> `''`).
#[must_use]
pub fn escape_cql_string(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('\'');
    for ch in raw.chars() {
        if ch == '\'' {
            out.push('\'');
            out.push('\'');
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

/// Encodes raw bytes as a CQL hexadecimal blob literal (`0x...`).
#[must_use]
pub fn format_cql_blob(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 + bytes.len() * 2);
    out.push_str("0x");
    for &b in bytes {
        out.push(char::from(HEX_LOWER[usize::from(b >> 4)]));
        out.push(char::from(HEX_LOWER[usize::from(b & 0x0F)]));
    }
    out
}

fn format_cql_timestamp(epoch_millis: i64) -> String {
    match DateTime::<Utc>::from_timestamp_millis(epoch_millis) {
        Some(dt) => format!("'{}'", dt.format("%Y-%m-%dT%H:%M:%S%.3fZ")),
        None => epoch_millis.to_string(),
    }
}

fn map_element_err(err: impl std::fmt::Display) -> AddaxException {
    AddaxException::new(ErrorCode::ConvertNotSupport, err.to_string())
}

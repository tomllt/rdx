//! Addax-compatible `mongodbwriter` plugin (`MongoWriterJob` + `MongoWriterTask`)
//! supporting `insert`, `update`, and `replace` modes with `upsertInfo`, optional `isDrop`,
//! and exhaustive 12-variant [`ColumnType`] to [`BsonValue`] conversion.

use std::time::Duration;

use chrono::{DateTime, NaiveDateTime};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::Value;

use crate::bson::{
    BsonDocument, BsonValue, get_dot_path, json_object_to_doc, json_to_bson, parse_object_id_hex,
    set_dot_path,
};
use crate::wire::{
    MongoClient, MongoEndpoint, UpdateSpec, map_config_err, parse_credentials,
    parse_db_and_collection, parse_mongo_endpoints, parse_timeouts,
};

const LOGGER_JOB: &str = "MongoDBWriter$Job";
const LOGGER_TASK: &str = "MongoDBWriter$Task";
const DEFAULT_BATCH_SIZE: usize = 1000;

/// Supported MongoDB writer modes (`writeMode`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MongoWriteMode {
    /// Batch document insertion via MongoDB `insert` command.
    Insert,
    /// Document update (`$set`) matched by `upsert_key` via MongoDB `update` command.
    Update {
        /// Field path used in the update query filter.
        upsert_key: String,
        /// Whether to insert when no document matches.
        upsert: bool,
    },
    /// Whole-document replacement matched by `upsert_key` via MongoDB `update` command.
    Replace {
        /// Field path used in the replace query filter.
        upsert_key: String,
        /// Whether to insert when no document matches.
        upsert: bool,
    },
}

#[derive(Debug, Clone)]
struct WriterColumnSpec {
    name: String,
    col_type: Option<String>,
    splitter: Option<String>,
}

#[derive(Debug, Clone)]
enum WriterColumns {
    Wildcard,
    Fields(Vec<WriterColumnSpec>),
}

#[derive(Debug, Clone)]
struct WriterSettings {
    endpoints: Vec<MongoEndpoint>,
    username: Option<String>,
    password: Option<String>,
    db_name: String,
    collection_name: String,
    columns: WriterColumns,
    write_mode: MongoWriteMode,
    batch_size: usize,
    is_drop: bool,
    connect_timeout: Duration,
    read_timeout: Option<Duration>,
    write_timeout: Option<Duration>,
}

impl WriterSettings {
    fn from_config(cfg: &Configuration) -> Result<Self, AddaxException> {
        let endpoints = parse_mongo_endpoints(cfg)?;
        let (username, password) = parse_credentials(cfg)?;
        let (db_name, collection_name) = parse_db_and_collection(cfg)?;
        let columns = parse_writer_columns(cfg)?;
        let write_mode = parse_write_mode(cfg)?;
        let batch_size = parse_writer_batch_size(cfg)?;
        let is_drop = cfg.get_bool_or("isDrop", false).map_err(map_config_err)?;
        let (connect_timeout, read_timeout, write_timeout) = parse_timeouts(cfg)?;

        Ok(Self {
            endpoints,
            username,
            password,
            db_name,
            collection_name,
            columns,
            write_mode,
            batch_size,
            is_drop,
            connect_timeout,
            read_timeout,
            write_timeout,
        })
    }

    fn primary_endpoint(&self) -> Result<&MongoEndpoint, AddaxException> {
        self.endpoints
            .first()
            .ok_or_else(|| AddaxException::missing_config("address"))
    }

    fn has_credentials(&self) -> bool {
        self.username.is_some() && self.password.is_some()
    }
}

/// Job coordinator for `mongodbwriter`.
#[derive(Debug, Clone)]
pub struct MongoWriterJob {
    config: Configuration,
    settings: Option<WriterSettings>,
}

impl MongoWriterJob {
    /// Creates a new [`MongoWriterJob`] from plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            settings: None,
        }
    }

    /// Validates all `mongodbwriter` configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let settings = WriterSettings::from_config(&self.config)?;
        self.settings = Some(settings);
        Ok(())
    }

    /// Runs job-level preparation, dropping the target collection when `isDrop` is `true`.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.settings.is_none() {
            self.init()?;
        }
        if let Some(settings) = &self.settings {
            let ep = settings.primary_endpoint()?;
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared mongodbwriter for {}:{} ns={}.{} (mode={:?}, batchSize={}, isDrop={}, auth={})",
                    ep.host,
                    ep.port,
                    settings.db_name,
                    settings.collection_name,
                    settings.write_mode,
                    settings.batch_size,
                    settings.is_drop,
                    settings.has_credentials()
                ),
            );
            if settings.is_drop {
                let mut client = MongoClient::connect_with_timeouts(
                    &ep.host,
                    ep.port,
                    settings.connect_timeout,
                    settings.read_timeout,
                    settings.write_timeout,
                )?;
                client.drop_collection(&settings.db_name, &settings.collection_name)?;
                logger.info(
                    LOGGER_JOB,
                    &format!(
                        "Dropped target collection {}.{}",
                        settings.db_name, settings.collection_name
                    ),
                );
            }
        }
        Ok(())
    }

    /// Splits writer configuration across `mandatory_number` (at least 1) parallel task slices.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.settings.is_none() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "MongoWriterJob::init must be called before split",
            ));
        }
        let count = mandatory_number.max(1);
        Ok(split_configs(&self.config, count))
    }

    /// Finalization hook after all writer tasks finish.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Finished mongodbwriter job");
        Ok(())
    }
}

/// Task executor for `mongodbwriter`.
#[derive(Debug, Clone)]
pub struct MongoWriterTask {
    settings: WriterSettings,
}

impl MongoWriterTask {
    /// Builds a [`MongoWriterTask`] from a task-level [`Configuration`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let settings = WriterSettings::from_config(&config)?;
        Ok(Self { settings })
    }

    /// Task-level preparation hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Consumes records from `stream` and writes them in batches to MongoDB.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = self.settings.primary_endpoint()?;
        logger.info(
            LOGGER_TASK,
            &format!(
                "Starting mongodbwriter task on {}:{} ns={}.{} (mode={:?}, auth={})",
                endpoint.host,
                endpoint.port,
                self.settings.db_name,
                self.settings.collection_name,
                self.settings.write_mode,
                self.settings.has_credentials()
            ),
        );

        let mut client = MongoClient::connect_with_timeouts(
            &endpoint.host,
            endpoint.port,
            self.settings.connect_timeout,
            self.settings.read_timeout,
            self.settings.write_timeout,
        )?;

        let mut buffer: Vec<BsonDocument> = Vec::with_capacity(self.settings.batch_size);
        let mut written: usize = 0;

        while let Some(record) = stream.next_record()? {
            match self.record_to_doc(&record) {
                Ok(doc) => {
                    buffer.push(doc);
                    written += 1;
                    if buffer.len() >= self.settings.batch_size {
                        self.flush_batch(&mut client, &mut buffer)?;
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    logger.warn(LOGGER_TASK, &msg);
                    stream.dirty(record, &msg);
                }
            }
        }

        if !buffer.is_empty() {
            self.flush_batch(&mut client, &mut buffer)?;
        }

        logger.info(
            LOGGER_TASK,
            &format!("Finished mongodbwriter task (processed {written} records)"),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    fn flush_batch(
        &self,
        client: &mut MongoClient,
        buffer: &mut Vec<BsonDocument>,
    ) -> Result<(), AddaxException> {
        if buffer.is_empty() {
            return Ok(());
        }
        let docs = std::mem::take(buffer);
        match &self.settings.write_mode {
            MongoWriteMode::Insert => {
                let _ = client.insert_many(
                    &self.settings.db_name,
                    &self.settings.collection_name,
                    docs,
                    true,
                )?;
            }
            MongoWriteMode::Update { upsert_key, upsert } => {
                let mut specs = Vec::with_capacity(docs.len());
                for doc in docs {
                    let key_val = get_dot_path(&doc, upsert_key).cloned().ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!("document missing upsertKey '{upsert_key}'"),
                        )
                    })?;
                    specs.push(UpdateSpec {
                        filter: vec![(upsert_key.clone(), key_val)],
                        update: vec![("$set".to_owned(), BsonValue::Document(doc))],
                        upsert: *upsert,
                        multi: false,
                    });
                }
                let _ = client.update_many(
                    &self.settings.db_name,
                    &self.settings.collection_name,
                    specs,
                    true,
                )?;
            }
            MongoWriteMode::Replace { upsert_key, upsert } => {
                let mut specs = Vec::with_capacity(docs.len());
                for doc in docs {
                    let key_val = get_dot_path(&doc, upsert_key).cloned().ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!("document missing upsertKey '{upsert_key}'"),
                        )
                    })?;
                    specs.push(UpdateSpec {
                        filter: vec![(upsert_key.clone(), key_val)],
                        update: doc,
                        upsert: *upsert,
                        multi: false,
                    });
                }
                let _ = client.update_many(
                    &self.settings.db_name,
                    &self.settings.collection_name,
                    specs,
                    true,
                )?;
            }
        }
        Ok(())
    }

    fn record_to_doc(&self, record: &DefaultRecord) -> Result<BsonDocument, AddaxException> {
        let doc = match &self.settings.columns {
            WriterColumns::Wildcard => {
                let col = record.get_column(0).ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        "wildcard mongodbwriter expects at least one column containing JSON",
                    )
                })?;
                let raw = col.as_string().map_err(map_element_err)?.ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        "wildcard mongodbwriter received null JSON document",
                    )
                })?;
                let parsed: Value = serde_json::from_str(&raw).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("invalid JSON document in wildcard mode: {e}"),
                    )
                })?;
                json_object_to_doc(&parsed)?
            }
            WriterColumns::Fields(specs) => {
                let mut out: BsonDocument = Vec::with_capacity(specs.len());
                for (idx, spec) in specs.iter().enumerate() {
                    let value = match record.get_column(idx) {
                        Some(col) => {
                            column_to_bson(col, spec.col_type.as_deref(), spec.splitter.as_deref())?
                        }
                        None => BsonValue::Null,
                    };
                    set_dot_path(&mut out, &spec.name, value);
                }
                out
            }
        };

        match &self.settings.write_mode {
            MongoWriteMode::Update { upsert_key, .. }
            | MongoWriteMode::Replace { upsert_key, .. } => {
                let key_val = get_dot_path(&doc, upsert_key);
                if key_val.is_none() || matches!(key_val, Some(BsonValue::Null)) {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("record has missing or null upsertKey '{upsert_key}'"),
                    ));
                }
            }
            MongoWriteMode::Insert => {}
        }

        Ok(doc)
    }
}

/// Converts any [`Column`] into a [`BsonValue`], exhaustively handling all 12 [`ColumnType`]
/// variants (`Null`, `Bad`, `Int`, `Long`, `Double`, `Bool`, `Bytes`, `String`, `Date`,
/// `Timestamp`, `Array`, `JavaObject`).
pub fn column_to_bson(
    col: &Column,
    target_type: Option<&str>,
    splitter: Option<&str>,
) -> Result<BsonValue, AddaxException> {
    if col.is_null() {
        return Ok(BsonValue::Null);
    }

    if let Some(explicit) = target_type {
        return convert_with_target_type(col, explicit, splitter);
    }

    match col.column_type() {
        ColumnType::Null => Ok(BsonValue::Null),
        ColumnType::Bad => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            "cannot write ColumnType::Bad to MongoDB",
        )),
        ColumnType::Int => match col.as_long().map_err(map_element_err)? {
            Some(v) => match i32::try_from(v) {
                Ok(i32_val) => Ok(BsonValue::Int32(i32_val)),
                Err(_) => Ok(BsonValue::Int64(v)),
            },
            None => Ok(BsonValue::Null),
        },
        ColumnType::Long => match col.as_long().map_err(map_element_err)? {
            Some(v) => Ok(BsonValue::Int64(v)),
            None => Ok(BsonValue::Null),
        },
        ColumnType::Double => match col.as_double().map_err(map_element_err)? {
            Some(v) => Ok(BsonValue::Double(v)),
            None => Ok(BsonValue::Null),
        },
        ColumnType::Bool => match col.as_boolean().map_err(map_element_err)? {
            Some(b) => Ok(BsonValue::Boolean(b)),
            None => Ok(BsonValue::Null),
        },
        ColumnType::Bytes => match col.as_bytes().map_err(map_element_err)? {
            Some(bytes) => Ok(BsonValue::Binary(0x00, bytes)),
            None => Ok(BsonValue::Null),
        },
        ColumnType::String => match col.as_string().map_err(map_element_err)? {
            Some(s) => Ok(BsonValue::String(s)),
            None => Ok(BsonValue::Null),
        },
        ColumnType::Date => match col.as_date().map_err(map_element_err)? {
            Some(ms) => Ok(BsonValue::DateTime(ms)),
            None => Ok(BsonValue::Null),
        },
        ColumnType::Timestamp => match col.as_timestamp().map_err(map_element_err)? {
            Some(ts) => Ok(BsonValue::DateTime(ts.epoch_millis)),
            None => Ok(BsonValue::Null),
        },
        ColumnType::Array => match col.as_string().map_err(map_element_err)? {
            Some(raw) => parse_array_string(&raw, splitter),
            None => Ok(BsonValue::Null),
        },
        ColumnType::JavaObject => match col.as_string().map_err(map_element_err)? {
            Some(raw) => {
                if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                    json_to_bson(&val)
                } else {
                    Ok(BsonValue::String(raw))
                }
            }
            None => Ok(BsonValue::Null),
        },
    }
}

fn convert_with_target_type(
    col: &Column,
    target_type: &str,
    splitter: Option<&str>,
) -> Result<BsonValue, AddaxException> {
    if col.column_type() == ColumnType::Bad {
        return Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            "cannot write ColumnType::Bad to MongoDB",
        ));
    }
    if col.column_type() == ColumnType::Null {
        return Ok(BsonValue::Null);
    }

    match target_type.trim().to_ascii_lowercase().as_str() {
        "int" | "int32" => match col.as_long().map_err(map_element_err)? {
            Some(v) => {
                let i32_val = i32::try_from(v).map_err(|_| {
                    AddaxException::new(
                        ErrorCode::ConvertOverFlow,
                        format!("integer value {v} overflows BSON Int32"),
                    )
                })?;
                Ok(BsonValue::Int32(i32_val))
            }
            None => Ok(BsonValue::Null),
        },
        "long" | "bigint" | "int64" => match col.as_long().map_err(map_element_err)? {
            Some(v) => Ok(BsonValue::Int64(v)),
            None => Ok(BsonValue::Null),
        },
        "double" | "float" => match col.as_double().map_err(map_element_err)? {
            Some(v) => Ok(BsonValue::Double(v)),
            None => Ok(BsonValue::Null),
        },
        "bool" | "boolean" => match col.as_boolean().map_err(map_element_err)? {
            Some(b) => Ok(BsonValue::Boolean(b)),
            None => Ok(BsonValue::Null),
        },
        "bytes" | "binary" => match col.as_bytes().map_err(map_element_err)? {
            Some(b) => Ok(BsonValue::Binary(0x00, b)),
            None => Ok(BsonValue::Null),
        },
        "objectid" => match col.as_string().map_err(map_element_err)? {
            Some(s) => Ok(BsonValue::ObjectId(parse_object_id_hex(&s)?)),
            None => Ok(BsonValue::Null),
        },
        "date" | "datetime" | "timestamp" => match col.column_type() {
            ColumnType::Date | ColumnType::Long | ColumnType::Int => {
                match col.as_date().map_err(map_element_err)? {
                    Some(ms) => Ok(BsonValue::DateTime(ms)),
                    None => Ok(BsonValue::Null),
                }
            }
            ColumnType::Timestamp => match col.as_timestamp().map_err(map_element_err)? {
                Some(ts) => Ok(BsonValue::DateTime(ts.epoch_millis)),
                None => Ok(BsonValue::Null),
            },
            ColumnType::String | ColumnType::Array | ColumnType::JavaObject => {
                match col.as_string().map_err(map_element_err)? {
                    Some(s) => Ok(BsonValue::DateTime(parse_date_string(&s)?)),
                    None => Ok(BsonValue::Null),
                }
            }
            ColumnType::Null => Ok(BsonValue::Null),
            ColumnType::Bad | ColumnType::Double | ColumnType::Bool | ColumnType::Bytes => {
                Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("cannot convert {:?} to MongoDB DateTime", col.column_type()),
                ))
            }
        },
        "array" => match col.as_string().map_err(map_element_err)? {
            Some(raw) => parse_array_string(&raw, splitter),
            None => Ok(BsonValue::Null),
        },
        "json" | "document" | "object" => match col.as_string().map_err(map_element_err)? {
            Some(raw) => {
                let val: Value = serde_json::from_str(&raw).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("invalid JSON column value '{raw}': {e}"),
                    )
                })?;
                json_to_bson(&val)
            }
            None => Ok(BsonValue::Null),
        },
        _ => match col.as_string().map_err(map_element_err)? {
            Some(s) => Ok(BsonValue::String(s)),
            None => Ok(BsonValue::Null),
        },
    }
}

fn parse_array_string(raw: &str, splitter: Option<&str>) -> Result<BsonValue, AddaxException> {
    if let Some(sep) = splitter {
        if raw.is_empty() {
            return Ok(BsonValue::Array(Vec::new()));
        }
        let items = raw
            .split(sep)
            .map(|part| BsonValue::String(part.to_owned()))
            .collect();
        return Ok(BsonValue::Array(items));
    }
    let trimmed = raw.trim();
    if trimmed.starts_with('[') {
        let parsed: Value = serde_json::from_str(trimmed).map_err(|e| {
            AddaxException::new(
                ErrorCode::IllegalValue,
                format!("invalid JSON array string '{trimmed}': {e}"),
            )
        })?;
        return json_to_bson(&parsed);
    }
    if trimmed.is_empty() {
        return Ok(BsonValue::Array(Vec::new()));
    }
    let items = trimmed
        .split(',')
        .map(|part| BsonValue::String(part.to_owned()))
        .collect();
    Ok(BsonValue::Array(items))
}

fn parse_date_string(raw: &str) -> Result<i64, AddaxException> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_millis());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S") {
        return Ok(ndt.and_utc().timestamp_millis());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(ndt.and_utc().timestamp_millis());
    }
    trimmed.parse::<i64>().map_err(|_| {
        AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("cannot parse date string '{trimmed}'"),
        )
    })
}

fn map_element_err(err: impl std::fmt::Display) -> AddaxException {
    AddaxException::new(ErrorCode::ConvertNotSupport, err.to_string())
}

fn parse_writer_columns(cfg: &Configuration) -> Result<WriterColumns, AddaxException> {
    let raw = cfg
        .get("column")
        .map_err(map_config_err)?
        .ok_or_else(|| AddaxException::missing_config("column"))?;
    let Value::Array(items) = raw else {
        return Err(AddaxException::illegal_config_value("column", raw));
    };
    if items.is_empty() {
        return Err(AddaxException::illegal_config_value(
            "column",
            "[] (must not be empty)",
        ));
    }
    if items.len() == 1 && items[0].as_str() == Some("*") {
        return Ok(WriterColumns::Wildcard);
    }

    let mut specs = Vec::with_capacity(items.len());
    for item in items {
        match item {
            Value::String(name) => {
                let trimmed = name.trim();
                if trimmed.is_empty() {
                    return Err(AddaxException::illegal_config_value("column", item));
                }
                specs.push(WriterColumnSpec {
                    name: trimmed.to_owned(),
                    col_type: None,
                    splitter: None,
                });
            }
            Value::Object(map) => {
                let name = map
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| AddaxException::illegal_config_value("column", item))?;
                let col_type = map
                    .get("type")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let splitter = map
                    .get("splitter")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                specs.push(WriterColumnSpec {
                    name: name.to_owned(),
                    col_type,
                    splitter,
                });
            }
            other => return Err(AddaxException::illegal_config_value("column", other)),
        }
    }
    Ok(WriterColumns::Fields(specs))
}

fn parse_write_mode(cfg: &Configuration) -> Result<MongoWriteMode, AddaxException> {
    let Some(raw) = cfg.get("writeMode").map_err(map_config_err)? else {
        return Ok(MongoWriteMode::Insert);
    };

    match raw {
        Value::String(s) => {
            let trimmed = s.trim();
            let lower = trimmed.to_ascii_lowercase();
            if lower == "insert" {
                return Ok(MongoWriteMode::Insert);
            }
            if lower == "update" {
                let (upsert_key, upsert) = parse_upsert_info(cfg)?;
                return Ok(MongoWriteMode::Update { upsert_key, upsert });
            }
            if lower == "replace" {
                let (upsert_key, upsert) = parse_upsert_info(cfg)?;
                return Ok(MongoWriteMode::Replace { upsert_key, upsert });
            }
            if let Some(inner) = strip_mode_paren(trimmed, "update") {
                return Ok(MongoWriteMode::Update {
                    upsert_key: inner,
                    upsert: true,
                });
            }
            if let Some(inner) = strip_mode_paren(trimmed, "replace") {
                return Ok(MongoWriteMode::Replace {
                    upsert_key: inner,
                    upsert: true,
                });
            }
            Err(AddaxException::illegal_config_value("writeMode", s))
        }
        Value::Object(map) => {
            let is_replace = map
                .get("isReplace")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let upsert = map.get("isUpsert").and_then(Value::as_bool).unwrap_or(true);
            let upsert_key = map
                .get("upsertKey")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|k| !k.is_empty())
                .ok_or_else(|| AddaxException::missing_config("writeMode.upsertKey"))?
                .to_owned();
            if is_replace {
                Ok(MongoWriteMode::Replace { upsert_key, upsert })
            } else {
                Ok(MongoWriteMode::Update { upsert_key, upsert })
            }
        }
        other => Err(AddaxException::illegal_config_value("writeMode", other)),
    }
}

fn strip_mode_paren(raw: &str, prefix: &str) -> Option<String> {
    let lower = raw.to_ascii_lowercase();
    let expected = format!("{prefix}(");
    if !lower.starts_with(&expected) || !raw.ends_with(')') {
        return None;
    }
    let inner = raw[expected.len()..raw.len() - 1].trim();
    if inner.is_empty() || inner.contains('(') || inner.contains(')') || inner.contains(',') {
        return None;
    }
    Some(inner.to_owned())
}

fn parse_upsert_info(cfg: &Configuration) -> Result<(String, bool), AddaxException> {
    let upsert_key = cfg
        .get_string("upsertInfo.upsertKey")
        .map_err(map_config_err)?
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AddaxException::missing_config("upsertInfo.upsertKey"))?;
    let is_upsert = cfg
        .get_bool_or("upsertInfo.isUpsert", true)
        .map_err(map_config_err)?;
    Ok((upsert_key, is_upsert))
}

fn parse_writer_batch_size(cfg: &Configuration) -> Result<usize, AddaxException> {
    let raw = cfg
        .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
        .map_err(map_config_err)?;
    if raw <= 0 {
        return Err(AddaxException::illegal_config_value("batchSize", raw));
    }
    usize::try_from(raw).map_err(|_| AddaxException::illegal_config_value("batchSize", raw))
}

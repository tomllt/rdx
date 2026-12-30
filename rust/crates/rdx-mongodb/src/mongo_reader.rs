//! Addax-compatible `mongodbreader` plugin (`MongoReaderJob` + `MongoReaderTask`)
//! backed by pure-Rust MongoDB `OP_MSG` `find` + `getMore` cursor pagination.

use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, Utc};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger, split_configs};
use serde_json::Value;

use crate::bson::{
    BsonDocument, BsonValue, bson_doc_to_json, bson_to_json, format_object_id_hex, get_dot_path,
    json_object_to_doc,
};
use crate::wire::{
    MongoClient, MongoEndpoint, map_config_err, parse_credentials, parse_db_and_collection,
    parse_mongo_endpoints, parse_timeouts,
};

const LOGGER_JOB: &str = "MongoDBReader$Job";
const LOGGER_TASK: &str = "MongoDBReader$Task";
const DEFAULT_BATCH_SIZE: i32 = 1000;

#[derive(Debug, Clone)]
struct ReaderColumnSpec {
    name: String,
    col_type: Option<String>,
    splitter: Option<String>,
}

#[derive(Debug, Clone)]
enum ReaderColumns {
    Wildcard,
    Fields(Vec<ReaderColumnSpec>),
}

#[derive(Debug, Clone)]
struct ReaderSettings {
    endpoints: Vec<MongoEndpoint>,
    username: Option<String>,
    password: Option<String>,
    db_name: String,
    collection_name: String,
    columns: ReaderColumns,
    query: BsonDocument,
    batch_size: i32,
    connect_timeout: Duration,
    read_timeout: Option<Duration>,
    write_timeout: Option<Duration>,
}

impl ReaderSettings {
    fn from_config(cfg: &Configuration) -> Result<Self, AddaxException> {
        let endpoints = parse_mongo_endpoints(cfg)?;
        let (username, password) = parse_credentials(cfg)?;
        let (db_name, collection_name) = parse_db_and_collection(cfg)?;
        let columns = parse_reader_columns(cfg)?;
        let query = parse_query_filter(cfg)?;
        let batch_size = parse_reader_batch_size(cfg)?;
        let (connect_timeout, read_timeout, write_timeout) = parse_timeouts(cfg)?;

        Ok(Self {
            endpoints,
            username,
            password,
            db_name,
            collection_name,
            columns,
            query,
            batch_size,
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

/// Job coordinator for `mongodbreader`.
#[derive(Debug, Clone)]
pub struct MongoReaderJob {
    config: Configuration,
    settings: Option<ReaderSettings>,
}

impl MongoReaderJob {
    /// Creates a new [`MongoReaderJob`] from plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            settings: None,
        }
    }

    /// Validates `mongodbreader` configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let settings = ReaderSettings::from_config(&self.config)?;
        self.settings = Some(settings);
        Ok(())
    }

    /// Logs resolved connection and collection parameters prior to task splitting.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.settings.is_none() {
            self.init()?;
        }
        if let Some(settings) = &self.settings {
            let ep = settings.primary_endpoint()?;
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared mongodbreader for {}:{} ns={}.{} (batchSize={}, auth={})",
                    ep.host,
                    ep.port,
                    settings.db_name,
                    settings.collection_name,
                    settings.batch_size,
                    settings.has_credentials()
                ),
            );
        }
        Ok(())
    }

    /// Splits reader configuration into `advice_number` (at least 1) independent task slices.
    pub fn split(&self, advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.settings.is_none() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "MongoReaderJob::init must be called before split",
            ));
        }
        let count = advice_number.max(1);
        Ok(split_configs(&self.config, count))
    }

    /// Finalization hook after all reader tasks finish.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Finished mongodbreader job");
        Ok(())
    }
}

/// Task executor for `mongodbreader`.
#[derive(Debug, Clone)]
pub struct MongoReaderTask {
    settings: ReaderSettings,
}

impl MongoReaderTask {
    /// Builds a [`MongoReaderTask`] from a task-level [`Configuration`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let settings = ReaderSettings::from_config(&config)?;
        Ok(Self { settings })
    }

    /// Connects to MongoDB, paginates matching documents via `find` + `getMore`, and emits
    /// [`DefaultRecord`] rows into `emitter`.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let endpoint = self.settings.primary_endpoint()?;
        logger.info(
            LOGGER_TASK,
            &format!(
                "Starting mongodbreader task on {}:{} ns={}.{} (batchSize={}, auth={})",
                endpoint.host,
                endpoint.port,
                self.settings.db_name,
                self.settings.collection_name,
                self.settings.batch_size,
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

        let projection = build_projection(&self.settings.columns);
        let mut batch = client.find(
            &self.settings.db_name,
            &self.settings.collection_name,
            self.settings.query.clone(),
            projection,
            Some(self.settings.batch_size),
        )?;

        let mut emitted: usize = 0;
        loop {
            for doc in &batch.documents {
                match self.doc_to_record(doc) {
                    Ok(record) => {
                        emitter.send(record)?;
                        emitted += 1;
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        logger.warn(LOGGER_TASK, &msg);
                        emitter.dirty(None, &msg);
                    }
                }
            }

            if batch.cursor_id == 0 {
                break;
            }
            batch = client.get_more(
                &self.settings.db_name,
                &self.settings.collection_name,
                batch.cursor_id,
                Some(self.settings.batch_size),
            )?;
        }

        logger.info(
            LOGGER_TASK,
            &format!("Finished mongodbreader task (emitted {emitted} records)"),
        );
        Ok(())
    }

    fn doc_to_record(&self, doc: &[(String, BsonValue)]) -> Result<DefaultRecord, AddaxException> {
        let mut record = DefaultRecord::new();
        match &self.settings.columns {
            ReaderColumns::Wildcard => {
                let json_text = bson_doc_to_json(doc).to_string();
                record.add_column(Column::from_string(Some(json_text)));
            }
            ReaderColumns::Fields(specs) => {
                for spec in specs {
                    let val = get_dot_path(doc, &spec.name);
                    let col = bson_to_column(val, spec)?;
                    record.add_column(col);
                }
            }
        }
        Ok(record)
    }
}

fn build_projection(columns: &ReaderColumns) -> Option<BsonDocument> {
    let ReaderColumns::Fields(specs) = columns else {
        return None;
    };
    let mut proj: BsonDocument = Vec::with_capacity(specs.len() + 1);
    let mut includes_id = false;
    for spec in specs {
        if spec.name == "_id" || spec.name.starts_with("_id.") {
            includes_id = true;
        }
        if !proj.iter().any(|(k, _)| k == &spec.name) {
            proj.push((spec.name.clone(), BsonValue::Int32(1)));
        }
    }
    if !includes_id {
        proj.push(("_id".to_owned(), BsonValue::Int32(0)));
    }
    Some(proj)
}

fn bson_to_column(
    val: Option<&BsonValue>,
    spec: &ReaderColumnSpec,
) -> Result<Column, AddaxException> {
    let Some(bson) = val else {
        return Ok(null_column_for_type(spec.col_type.as_deref()));
    };
    if matches!(bson, BsonValue::Null) {
        return Ok(null_column_for_type(spec.col_type.as_deref()));
    }

    let Some(explicit_type) = spec.col_type.as_deref() else {
        return infer_column_from_bson(bson);
    };

    match explicit_type.to_ascii_lowercase().as_str() {
        "int" | "int32" | "long" | "bigint" => {
            let n = bson_to_i64(bson)?;
            Ok(Column::from_i64(Some(n)))
        }
        "double" | "float" => {
            let d = bson_to_f64(bson)?;
            Column::from_f64(Some(d))
                .map_err(|e| AddaxException::new(ErrorCode::ConvertNotSupport, e.to_string()))
        }
        "bool" | "boolean" => {
            let b = bson_to_bool(bson)?;
            Ok(Column::from_bool(Some(b)))
        }
        "date" | "datetime" | "timestamp" => {
            let ms = bson_to_epoch_millis(bson)?;
            Ok(Column::date_from_epoch_millis(Some(ms)))
        }
        "bytes" | "binary" => match bson {
            BsonValue::Binary(_, data) => Ok(Column::from_bytes(Some(data.clone()))),
            BsonValue::String(s) => Ok(Column::from_bytes(Some(s.as_bytes().to_vec()))),
            other => Err(AddaxException::new(
                ErrorCode::ConvertNotSupport,
                format!("cannot convert BSON value {other:?} to bytes"),
            )),
        },
        "array" => match bson {
            BsonValue::Array(items) => {
                if let Some(splitter) = spec.splitter.as_deref() {
                    let joined: Vec<String> = items.iter().map(bson_scalar_string).collect();
                    Ok(Column::from_string(Some(joined.join(splitter))))
                } else {
                    Ok(Column::from_string(Some(bson_to_json(bson).to_string())))
                }
            }
            other => Ok(Column::from_string(Some(bson_scalar_string(other)))),
        },
        "document" | "json" | "object" => {
            Ok(Column::from_string(Some(bson_to_json(bson).to_string())))
        }
        _ => Ok(Column::from_string(Some(bson_scalar_string(bson)))),
    }
}

fn infer_column_from_bson(bson: &BsonValue) -> Result<Column, AddaxException> {
    match bson {
        BsonValue::Double(d) => Column::from_f64(Some(*d))
            .map_err(|e| AddaxException::new(ErrorCode::ConvertNotSupport, e.to_string())),
        BsonValue::Int32(i) => Ok(Column::from_i64(Some(i64::from(*i)))),
        BsonValue::Int64(i) => Ok(Column::from_i64(Some(*i))),
        BsonValue::Boolean(b) => Ok(Column::from_bool(Some(*b))),
        BsonValue::DateTime(ms) => Ok(Column::date_from_epoch_millis(Some(*ms))),
        BsonValue::Binary(_, data) => Ok(Column::from_bytes(Some(data.clone()))),
        BsonValue::ObjectId(oid) => Ok(Column::from_string(Some(format_object_id_hex(oid)))),
        BsonValue::String(s) => Ok(Column::from_string(Some(s.as_str()))),
        BsonValue::Document(_) | BsonValue::Array(_) => {
            Ok(Column::from_string(Some(bson_to_json(bson).to_string())))
        }
        BsonValue::Null => Ok(Column::null_string()),
    }
}

fn null_column_for_type(col_type: Option<&str>) -> Column {
    match col_type.map(str::to_ascii_lowercase).as_deref() {
        Some("int" | "int32" | "long" | "bigint") => Column::null_long(),
        Some("double" | "float") => Column::null_double(),
        Some("bool" | "boolean") => Column::null_bool(),
        Some("date" | "datetime" | "timestamp") => Column::null_date(),
        Some("bytes" | "binary") => Column::null_bytes(),
        _ => Column::null_string(),
    }
}

fn bson_to_i64(bson: &BsonValue) -> Result<i64, AddaxException> {
    match bson {
        BsonValue::Int64(v) => Ok(*v),
        BsonValue::Int32(v) => Ok(i64::from(*v)),
        BsonValue::Double(v) if v.is_finite() => Ok(*v as i64),
        BsonValue::Boolean(b) => Ok(i64::from(*b)),
        BsonValue::DateTime(ms) => Ok(*ms),
        BsonValue::String(s) => s.trim().parse::<i64>().map_err(|e| {
            AddaxException::new(
                ErrorCode::ConvertNotSupport,
                format!("cannot parse '{s}' as i64: {e}"),
            )
        }),
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("cannot convert BSON value {other:?} to long"),
        )),
    }
}

fn bson_to_f64(bson: &BsonValue) -> Result<f64, AddaxException> {
    match bson {
        BsonValue::Double(v) => Ok(*v),
        BsonValue::Int32(v) => Ok(f64::from(*v)),
        BsonValue::Int64(v) => Ok(*v as f64),
        BsonValue::Boolean(b) => Ok(if *b { 1.0 } else { 0.0 }),
        BsonValue::String(s) => s.trim().parse::<f64>().map_err(|e| {
            AddaxException::new(
                ErrorCode::ConvertNotSupport,
                format!("cannot parse '{s}' as f64: {e}"),
            )
        }),
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("cannot convert BSON value {other:?} to double"),
        )),
    }
}

fn bson_to_bool(bson: &BsonValue) -> Result<bool, AddaxException> {
    match bson {
        BsonValue::Boolean(b) => Ok(*b),
        BsonValue::Int32(v) => Ok(*v != 0),
        BsonValue::Int64(v) => Ok(*v != 0),
        BsonValue::String(s) => {
            if s.eq_ignore_ascii_case("true") {
                Ok(true)
            } else if s.eq_ignore_ascii_case("false") {
                Ok(false)
            } else {
                Err(AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("cannot parse '{s}' as bool"),
                ))
            }
        }
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("cannot convert BSON value {other:?} to bool"),
        )),
    }
}

fn bson_to_epoch_millis(bson: &BsonValue) -> Result<i64, AddaxException> {
    match bson {
        BsonValue::DateTime(ms) | BsonValue::Int64(ms) => Ok(*ms),
        BsonValue::Int32(ms) => Ok(i64::from(*ms)),
        BsonValue::String(s) => {
            let trimmed = s.trim();
            if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
                return Ok(dt.timestamp_millis());
            }
            if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S") {
                return Ok(ndt.and_utc().timestamp_millis());
            }
            trimmed.parse::<i64>().map_err(|_| {
                AddaxException::new(
                    ErrorCode::ConvertNotSupport,
                    format!("cannot parse '{trimmed}' as date"),
                )
            })
        }
        other => Err(AddaxException::new(
            ErrorCode::ConvertNotSupport,
            format!("cannot convert BSON value {other:?} to date"),
        )),
    }
}

fn bson_scalar_string(bson: &BsonValue) -> String {
    match bson {
        BsonValue::String(s) => s.clone(),
        BsonValue::ObjectId(oid) => format_object_id_hex(oid),
        BsonValue::Int32(v) => v.to_string(),
        BsonValue::Int64(v) => v.to_string(),
        BsonValue::Double(v) => v.to_string(),
        BsonValue::Boolean(b) => b.to_string(),
        BsonValue::DateTime(ms) => DateTime::<Utc>::from_timestamp_millis(*ms)
            .map_or_else(|| ms.to_string(), |dt| dt.to_rfc3339()),
        BsonValue::Null => String::new(),
        BsonValue::Binary(_, _) | BsonValue::Document(_) | BsonValue::Array(_) => {
            bson_to_json(bson).to_string()
        }
    }
}

fn parse_reader_columns(cfg: &Configuration) -> Result<ReaderColumns, AddaxException> {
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
        return Ok(ReaderColumns::Wildcard);
    }

    let mut specs = Vec::with_capacity(items.len());
    for item in items {
        match item {
            Value::String(name) => {
                let trimmed = name.trim();
                if trimmed.is_empty() {
                    return Err(AddaxException::illegal_config_value("column", item));
                }
                specs.push(ReaderColumnSpec {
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
                specs.push(ReaderColumnSpec {
                    name: name.to_owned(),
                    col_type,
                    splitter,
                });
            }
            other => return Err(AddaxException::illegal_config_value("column", other)),
        }
    }
    Ok(ReaderColumns::Fields(specs))
}

fn parse_query_filter(cfg: &Configuration) -> Result<BsonDocument, AddaxException> {
    let Some(raw) = cfg.get("query").map_err(map_config_err)? else {
        return Ok(Vec::new());
    };
    match raw {
        Value::Null => Ok(Vec::new()),
        Value::Object(_) => json_object_to_doc(raw),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(Vec::new());
            }
            let parsed: Value = serde_json::from_str(trimmed).map_err(|e| {
                AddaxException::illegal_config_value_with_message("query", trimmed, &e.to_string())
            })?;
            json_object_to_doc(&parsed)
        }
        other => Err(AddaxException::illegal_config_value("query", other)),
    }
}

fn parse_reader_batch_size(cfg: &Configuration) -> Result<i32, AddaxException> {
    let raw = if let Some(val) = cfg.get_int("batchSize").map_err(map_config_err)? {
        val
    } else if let Some(val) = cfg.get_int("fetchSize").map_err(map_config_err)? {
        val
    } else {
        DEFAULT_BATCH_SIZE
    };
    if raw <= 0 {
        return Err(AddaxException::illegal_config_value("batchSize", raw));
    }
    Ok(raw)
}

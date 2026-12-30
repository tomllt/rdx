//! Elasticsearch writer plugin ported from
//! `com.wgzhao.addax.plugin.writer.elasticsearchwriter.ESWriter`.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::{DateTime, Local};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordStream, StorageLogger};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::es_client::{EsClient, EsConfig, config_err_to_addax};

const JOB_LOGGER: &str = "ESWriter$Job";
const TASK_LOGGER: &str = "ESWriter$Task";
const PRIMARY_KEY_COLUMN_NAME: &str = "pk";
const DEFAULT_BATCH_SIZE: usize = 1000;
const DEFAULT_SPLITTER: &str = "-,-";

/// Supported Elasticsearch bulk action types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BulkActionType {
    /// Index (insert or replace) document.
    #[default]
    Index,
    /// Create document (fails with 409 if `_id` already exists).
    Create,
    /// Partial document update (`{"doc": ..., "doc_as_upsert": true}`).
    Update,
    /// Delete document by `_id`.
    Delete,
}

impl BulkActionType {
    /// Parses an action type string (`index`, `create`, `update`, `delete`), case-insensitively.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with `ErrorCode::IllegalValue` on unsupported action types.
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "index" => Ok(Self::Index),
            "create" => Ok(Self::Create),
            "update" => Ok(Self::Update),
            "delete" => Ok(Self::Delete),
            _ => Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "Unsupported actionType [{raw}]; expected one of index, create, update, delete"
                ),
            )),
        }
    }

    /// Returns the JSON action key used in Elasticsearch NDJSON bulk headers.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Index => "index",
            Self::Create => "create",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

/// Supported Elasticsearch mapping field types mirroring `ESFieldType.java`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EsFieldType {
    /// Document `_id` field.
    Id,
    /// Legacy string field.
    String,
    /// Analyzed full-text field.
    Text,
    /// Exact keyword field.
    Keyword,
    /// 64-bit signed integer.
    Long,
    /// 32-bit signed integer.
    Integer,
    /// 16-bit signed integer.
    Short,
    /// 8-bit signed integer.
    Byte,
    /// 64-bit IEEE 754 float.
    Double,
    /// 32-bit IEEE 754 float.
    Float,
    /// Date / datetime field.
    Date,
    /// Boolean field.
    Boolean,
    /// Base64-encoded binary field.
    Binary,
    /// IP address field.
    Ip,
    /// Geo-point field.
    GeoPoint,
    /// Geo-shape field.
    GeoShape,
    /// Nested JSON object field.
    Nested,
    /// JSON object field.
    Object,
    /// Flattened JSON object field.
    Flattened,
    /// Array field.
    Array,
}

impl EsFieldType {
    /// Parses an Elasticsearch field type name (case-insensitive).
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "ID" => Some(Self::Id),
            "STRING" => Some(Self::String),
            "TEXT" => Some(Self::Text),
            "KEYWORD" => Some(Self::Keyword),
            "LONG" => Some(Self::Long),
            "INTEGER" | "INT" => Some(Self::Integer),
            "SHORT" => Some(Self::Short),
            "BYTE" => Some(Self::Byte),
            "DOUBLE" => Some(Self::Double),
            "FLOAT" => Some(Self::Float),
            "DATE" => Some(Self::Date),
            "BOOLEAN" | "BOOL" => Some(Self::Boolean),
            "BINARY" => Some(Self::Binary),
            "IP" => Some(Self::Ip),
            "GEO_POINT" => Some(Self::GeoPoint),
            "GEO_SHAPE" => Some(Self::GeoShape),
            "NESTED" => Some(Self::Nested),
            "OBJECT" => Some(Self::Object),
            "FLATTENED" => Some(Self::Flattened),
            "ARRAY" => Some(Self::Array),
            _ => None,
        }
    }
}

/// Column definition parsed from `elasticsearchwriter` configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EsColumnSpec {
    /// Field name in the target Elasticsearch document.
    pub name: String,
    /// Elasticsearch field type name (e.g. `"keyword"`, `"long"`, `"id"`).
    #[serde(rename = "type")]
    pub col_type: String,
    /// When `true`, splits string values into a JSON array using `splitter`.
    #[serde(default)]
    pub array: bool,
    /// Optional per-column array splitter overriding the task-level `splitter`.
    #[serde(default)]
    pub splitter: Option<String>,
}

/// Job-level coordinator mirroring `ESWriter.Job`.
#[derive(Debug, Clone)]
pub struct EsWriterJob {
    conf: Configuration,
    index: String,
    es_config: Option<EsConfig>,
    columns: Vec<EsColumnSpec>,
}

impl EsWriterJob {
    /// Creates a new [`EsWriterJob`] wrapping the writer plugin parameter configuration.
    #[must_use]
    pub fn new(conf: Configuration) -> Self {
        Self {
            conf,
            index: String::new(),
            es_config: None,
            columns: Vec::new(),
        }
    }

    /// Validates `endpoint`, `index`, `column`, `actionType`, and `batchSize`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing or invalid configuration values.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let es_config = EsConfig::from_configuration(&self.conf)?;
        let _ = EsClient::new(es_config.clone())?;

        let index = self
            .conf
            .get_necessary_value("index")
            .map_err(config_err_to_addax)?;
        if index.trim().is_empty() {
            return Err(AddaxException::new(
                ErrorCode::RequiredValue,
                "index must not be empty",
            ));
        }

        let action_raw = self
            .conf
            .get_string_or("actionType", "index")
            .map_err(config_err_to_addax)?;
        let _ = BulkActionType::parse(&action_raw)?;

        let batch_size = self
            .conf
            .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
            .map_err(config_err_to_addax)?;
        if batch_size <= 0 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!("batchSize must be positive, got {batch_size}"),
            ));
        }

        let columns = parse_column_specs(&self.conf)?;
        self.index = index;
        self.es_config = Some(es_config);
        self.columns = columns;
        Ok(())
    }

    /// Prepares the target index: deletes it first when `cleanup` is `true` and the index exists,
    /// then creates the index with generated mappings/settings if absent.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on auth, network, or Elasticsearch API errors.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if let Some(doc_type) = self.conf.get_string("type").map_err(config_err_to_addax)?
            && !doc_type.trim().is_empty()
        {
            logger.warn(
                JOB_LOGGER,
                "parameter [type] is ignored because mapping types were removed in Elasticsearch 7+/OpenSearch",
            );
        }

        let es_config = match self.es_config.clone() {
            Some(cfg) => cfg,
            None => EsConfig::from_configuration(&self.conf)?,
        };
        let index = if self.index.is_empty() {
            self.conf
                .get_necessary_value("index")
                .map_err(config_err_to_addax)?
        } else {
            self.index.clone()
        };
        if self.columns.is_empty() {
            self.columns = parse_column_specs(&self.conf)?;
        }

        let cleanup = self
            .conf
            .get_bool_or("cleanup", false)
            .map_err(config_err_to_addax)?;
        let dynamic = self
            .conf
            .get_bool_or("dynamic", false)
            .map_err(config_err_to_addax)?;

        let client = EsClient::new(es_config)?;
        let mut exists = client.index_exists(&index)?;

        if cleanup && exists {
            logger.info(
                JOB_LOGGER,
                &format!("cleanup enabled: deleting index [{index}]"),
            );
            let _ = client.delete_index(&index)?;
            exists = false;
        }

        if !exists {
            let mut body = Map::new();
            if let Some(Value::Object(settings)) =
                self.conf.get("settings").map_err(config_err_to_addax)?
                && !settings.is_empty()
            {
                body.insert("settings".to_owned(), Value::Object(settings.clone()));
            }
            if !dynamic {
                let mappings = build_mappings(&self.columns);
                body.insert("mappings".to_owned(), mappings);
            }
            let body_val = Value::Object(body);
            logger.info(JOB_LOGGER, &format!("creating index [{index}]"));
            let _ = client.create_index(&index, Some(&body_val))?;
        }

        Ok(())
    }

    /// Splits writer configuration into `mandatory_number.max(1)` identical task slices.
    ///
    /// # Errors
    ///
    /// Always returns `Ok` with cloned task configurations.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        let count = mandatory_number.max(1);
        Ok((0..count).map(|_| self.conf.clone()).collect())
    }

    /// Post-job hook (no-op for `elasticsearchwriter`).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self, _logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        Ok(())
    }
}

/// Task-level executor mirroring `ESWriter.Task`.
#[derive(Debug, Clone)]
pub struct EsWriterTask {
    client: EsClient,
    index: String,
    action_type: BulkActionType,
    id_column: Option<String>,
    columns: Vec<EsColumnSpec>,
    field_types: Vec<EsFieldType>,
    batch_size: usize,
    default_splitter: String,
}

struct PreparedBulkItem {
    record: DefaultRecord,
    action_line: String,
    source_line: Option<String>,
}

impl EsWriterTask {
    /// Initializes an [`EsWriterTask`] from a split slice configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on invalid configuration or HTTP client setup errors.
    pub fn new(slice_config: Configuration) -> Result<Self, AddaxException> {
        let es_config = EsConfig::from_configuration(&slice_config)?;
        let client = EsClient::new(es_config)?;
        let index = slice_config
            .get_necessary_value("index")
            .map_err(config_err_to_addax)?;

        let action_raw = slice_config
            .get_string_or("actionType", "index")
            .map_err(config_err_to_addax)?;
        let action_type = BulkActionType::parse(&action_raw)?;

        let id_column = slice_config
            .get_string("idColumn")
            .map_err(config_err_to_addax)?
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        let columns = parse_column_specs(&slice_config)?;
        let mut field_types = Vec::with_capacity(columns.len());
        for col in &columns {
            let ft = EsFieldType::parse(&col.col_type).ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::NotSupportType,
                    format!(
                        "Unsupported ES column type [{}] for [{}]",
                        col.col_type, col.name
                    ),
                )
            })?;
            field_types.push(ft);
        }

        let batch_size_i32 = slice_config
            .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
            .map_err(config_err_to_addax)?;
        if batch_size_i32 <= 0 {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!("batchSize must be positive, got {batch_size_i32}"),
            ));
        }
        let batch_size = usize::try_from(batch_size_i32).unwrap_or(DEFAULT_BATCH_SIZE);

        let default_splitter = slice_config
            .get_string_or("splitter", DEFAULT_SPLITTER)
            .map_err(config_err_to_addax)?;

        Ok(Self {
            client,
            index,
            action_type,
            id_column,
            columns,
            field_types,
            batch_size,
            default_splitter,
        })
    }

    /// Task preparation hook (validates configuration readiness).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())` since the HTTP client is initialized in [`Self::new`].
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Reads records from `stream`, serializes them into NDJSON `_bulk` batches of `batch_size`,
    /// and reports any per-item bulk errors to `stream.dirty(...)` without silently dropping rows.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on column count mismatch, auth/network errors, or non-2xx HTTP errors.
    pub fn start_write(
        &mut self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut buffer: Vec<DefaultRecord> = Vec::with_capacity(self.batch_size);
        let mut total_written = 0usize;

        while let Some(record) = stream.next_record()? {
            if record.column_number() != self.columns.len() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!(
                        "Writer configured with {} columns but received record with {} columns",
                        self.columns.len(),
                        record.column_number()
                    ),
                ));
            }
            buffer.push(record);
            if buffer.len() >= self.batch_size {
                let batch = std::mem::replace(&mut buffer, Vec::with_capacity(self.batch_size));
                total_written += self.flush_batch(batch, stream, logger)?;
            }
        }

        if !buffer.is_empty() {
            total_written += self.flush_batch(buffer, stream, logger)?;
        }

        logger.info(
            TASK_LOGGER,
            &format!("task end, write size :{total_written}"),
        );
        Ok(())
    }

    /// Post-task hook (no-op for `elasticsearchwriter`).
    ///
    /// # Errors
    ///
    /// Always returns `Ok(())`.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    fn flush_batch(
        &self,
        records: Vec<DefaultRecord>,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<usize, AddaxException> {
        let mut prepared = Vec::with_capacity(records.len());
        for record in records {
            match self.prepare_bulk_item(record) {
                Ok(item) => prepared.push(item),
                Err((bad_record, msg)) => {
                    logger.warn(TASK_LOGGER, &format!("Skipping dirty record: {msg}"));
                    stream.dirty(bad_record, &msg);
                }
            }
        }

        if prepared.is_empty() {
            return Ok(0);
        }

        let mut ndjson = String::with_capacity(prepared.len() * 128);
        for item in &prepared {
            ndjson.push_str(&item.action_line);
            ndjson.push('\n');
            if let Some(ref src) = item.source_line {
                ndjson.push_str(src);
                ndjson.push('\n');
            }
        }

        let resp = self.client.bulk(Some(&self.index), &ndjson)?;
        let has_errors = resp.get("errors").and_then(Value::as_bool).unwrap_or(false);

        if !has_errors {
            return Ok(prepared.len());
        }

        let Some(items) = resp.get("items").and_then(Value::as_array) else {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Elasticsearch bulk response reported errors=true without items array: {resp}"
                ),
            ));
        };

        if items.len() != prepared.len() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Elasticsearch bulk response items count [{}] does not match batch size [{}]",
                    items.len(),
                    prepared.len()
                ),
            ));
        }

        let mut succeeded = 0usize;
        for (item_json, entry) in items.iter().zip(prepared) {
            if let Some(err_msg) = extract_bulk_item_error(item_json) {
                logger.warn(TASK_LOGGER, &format!("Bulk item failed: {err_msg}"));
                stream.dirty(entry.record, &err_msg);
            } else {
                succeeded += 1;
            }
        }

        Ok(succeeded)
    }

    fn prepare_bulk_item(
        &self,
        record: DefaultRecord,
    ) -> Result<PreparedBulkItem, (DefaultRecord, String)> {
        let mut doc = Map::new();
        let mut doc_id: Option<String> = None;

        for (i, (spec, &field_type)) in self.columns.iter().zip(&self.field_types).enumerate() {
            let col = record.get_column(i);
            let is_id_col = field_type == EsFieldType::Id
                || self.id_column.as_deref() == Some(spec.name.as_str());

            if is_id_col {
                match column_to_id_string(col) {
                    Ok(Some(id_str)) => {
                        doc_id = Some(id_str);
                    }
                    Ok(None) => {}
                    Err(msg) => {
                        return Err((record, format!("column [{}] id error: {msg}", spec.name)));
                    }
                }
                if field_type == EsFieldType::Id {
                    continue;
                }
            }

            let val = if spec.array {
                let splitter = spec
                    .splitter
                    .as_deref()
                    .unwrap_or(self.default_splitter.as_str());
                match column_to_array_json(col, splitter) {
                    Ok(v) => v,
                    Err(msg) => return Err((record, format!("column [{}]: {msg}", spec.name))),
                }
            } else {
                match column_to_json(col, field_type) {
                    Ok(v) => v,
                    Err(msg) => return Err((record, format!("column [{}]: {msg}", spec.name))),
                }
            };
            doc.insert(spec.name.clone(), val);
        }

        if matches!(
            self.action_type,
            BulkActionType::Update | BulkActionType::Delete
        ) && doc_id.is_none()
        {
            return Err((
                record,
                format!(
                    "actionType [{}] requires a non-null document _id",
                    self.action_type.as_str()
                ),
            ));
        }

        let mut meta = Map::new();
        if let Some(id_val) = doc_id {
            meta.insert("_id".to_owned(), Value::String(id_val));
        }
        let mut action_wrapper = Map::new();
        action_wrapper.insert(self.action_type.as_str().to_owned(), Value::Object(meta));
        let action_line = Value::Object(action_wrapper).to_string();

        let source_line = match self.action_type {
            BulkActionType::Index | BulkActionType::Create => Some(Value::Object(doc).to_string()),
            BulkActionType::Update => Some(
                json!({
                    "doc": Value::Object(doc),
                    "doc_as_upsert": true
                })
                .to_string(),
            ),
            BulkActionType::Delete => None,
        };

        Ok(PreparedBulkItem {
            record,
            action_line,
            source_line,
        })
    }
}

fn parse_column_specs(conf: &Configuration) -> Result<Vec<EsColumnSpec>, AddaxException> {
    let raw_cols = conf
        .get_list_configuration("column")
        .map_err(config_err_to_addax)?;
    if raw_cols.is_empty() {
        return Err(AddaxException::new(
            ErrorCode::RequiredValue,
            "column must not be empty",
        ));
    }

    let mut specs = Vec::with_capacity(raw_cols.len());
    for col in &raw_cols {
        let name = col
            .get_necessary_value("name")
            .map_err(config_err_to_addax)?;
        let raw_type = col
            .get_necessary_value("type")
            .map_err(config_err_to_addax)?;
        if EsFieldType::parse(&raw_type).is_none() {
            return Err(AddaxException::new(
                ErrorCode::NotSupportType,
                format!("Unsupported ES column type [{raw_type}] for [{name}]"),
            ));
        }
        let col_type = if name == PRIMARY_KEY_COLUMN_NAME {
            "id".to_owned()
        } else {
            raw_type
        };
        let array = col
            .get_bool_or("array", false)
            .map_err(config_err_to_addax)?;
        let splitter = col
            .get_string("splitter")
            .map_err(config_err_to_addax)?
            .filter(|s| !s.is_empty());

        specs.push(EsColumnSpec {
            name,
            col_type,
            array,
            splitter,
        });
    }
    Ok(specs)
}

fn build_mappings(columns: &[EsColumnSpec]) -> Value {
    let mut props = Map::new();
    for col in columns {
        if EsFieldType::parse(&col.col_type) == Some(EsFieldType::Id) {
            continue;
        }
        let mut field = Map::new();
        field.insert("type".to_owned(), Value::String(col.col_type.clone()));
        props.insert(col.name.clone(), Value::Object(field));
    }
    json!({ "properties": props })
}

fn column_to_id_string(col: Option<&Column>) -> Result<Option<String>, String> {
    let Some(c) = col else {
        return Ok(None);
    };
    if c.is_null() {
        return Ok(None);
    }
    c.as_string().map_err(|e| e.message().to_owned())
}

fn column_to_array_json(col: Option<&Column>, splitter: &str) -> Result<Value, String> {
    let Some(c) = col else {
        return Ok(Value::Null);
    };
    if c.is_null() {
        return Ok(Value::Null);
    }
    let Some(raw) = c.as_string().map_err(|e| e.message().to_owned())? else {
        return Ok(Value::Null);
    };
    let parts: Vec<Value> = if splitter.is_empty() {
        vec![Value::String(raw)]
    } else {
        raw.split(splitter)
            .map(|s| Value::String(s.to_owned()))
            .collect()
    };
    Ok(Value::Array(parts))
}

fn column_to_json(col: Option<&Column>, field_type: EsFieldType) -> Result<Value, String> {
    let Some(c) = col else {
        return Ok(Value::Null);
    };
    if c.is_null() {
        return Ok(Value::Null);
    }

    match field_type {
        EsFieldType::Binary => {
            let bytes = c
                .as_bytes()
                .map_err(|e| e.message().to_owned())?
                .unwrap_or_default();
            return Ok(Value::String(BASE64_STANDARD.encode(bytes)));
        }
        EsFieldType::Nested
        | EsFieldType::Object
        | EsFieldType::Flattened
        | EsFieldType::GeoShape => {
            let Some(s) = c.as_string().map_err(|e| e.message().to_owned())? else {
                return Ok(Value::Null);
            };
            return serde_json::from_str(&s)
                .map_err(|err| format!("Invalid JSON for object/nested column: {err}"));
        }
        EsFieldType::Boolean => {
            let b = c.as_boolean().map_err(|e| e.message().to_owned())?;
            return Ok(b.map_or(Value::Null, Value::Bool));
        }
        EsFieldType::Long | EsFieldType::Integer | EsFieldType::Short | EsFieldType::Byte => {
            let i = c.as_long().map_err(|e| e.message().to_owned())?;
            return Ok(i.map_or(Value::Null, Value::from));
        }
        EsFieldType::Double | EsFieldType::Float => {
            let d = c.as_double().map_err(|e| e.message().to_owned())?;
            return match d {
                None => Ok(Value::Null),
                Some(v) => match serde_json::Number::from_f64(v) {
                    Some(num) => Ok(Value::Number(num)),
                    None => Err(format!("Non-finite float value [{v}] is not valid JSON")),
                },
            };
        }
        _ => {}
    }

    // Exhaustive conversion across every rdx_element::ColumnType variant.
    match c.column_type() {
        ColumnType::Null | ColumnType::Bad => Ok(Value::Null),
        ColumnType::Int | ColumnType::Long => {
            let i = c.as_long().map_err(|e| e.message().to_owned())?;
            Ok(i.map_or(Value::Null, Value::from))
        }
        ColumnType::Double => {
            let d = c.as_double().map_err(|e| e.message().to_owned())?;
            match d {
                None => Ok(Value::Null),
                Some(v) => match serde_json::Number::from_f64(v) {
                    Some(num) => Ok(Value::Number(num)),
                    None => Err(format!("Non-finite double value [{v}] is not valid JSON")),
                },
            }
        }
        ColumnType::Bool => {
            let b = c.as_boolean().map_err(|e| e.message().to_owned())?;
            Ok(b.map_or(Value::Null, Value::Bool))
        }
        ColumnType::Bytes => {
            let bytes = c
                .as_bytes()
                .map_err(|e| e.message().to_owned())?
                .unwrap_or_default();
            Ok(Value::String(BASE64_STANDARD.encode(bytes)))
        }
        ColumnType::Date => {
            if let Some(ldt) = c.as_local_date_time() {
                Ok(Value::String(
                    ldt.format("%Y-%m-%dT%H:%M:%S%.3f").to_string(),
                ))
            } else {
                let s = c.as_string().map_err(|e| e.message().to_owned())?;
                Ok(s.map_or(Value::Null, Value::String))
            }
        }
        ColumnType::Timestamp => {
            if let Some(ts) = c.as_timestamp().map_err(|e| e.message().to_owned())?
                && let Some(dt) = DateTime::from_timestamp_millis(ts.epoch_millis)
            {
                let formatted = dt.with_timezone(&Local).to_rfc3339();
                return Ok(Value::String(formatted));
            }
            let s = c.as_string().map_err(|e| e.message().to_owned())?;
            Ok(s.map_or(Value::Null, Value::String))
        }
        ColumnType::String | ColumnType::Array | ColumnType::JavaObject => {
            let s = c.as_string().map_err(|e| e.message().to_owned())?;
            Ok(s.map_or(Value::Null, Value::String))
        }
    }
}

fn extract_bulk_item_error(item: &Value) -> Option<String> {
    let obj = item.as_object()?;
    for (action_name, detail) in obj {
        let Some(detail_obj) = detail.as_object() else {
            continue;
        };
        let status = detail_obj
            .get("status")
            .and_then(Value::as_u64)
            .unwrap_or(200);
        if let Some(err_val) = detail_obj.get("error") {
            return Some(format!(
                "action=[{action_name}] status=[{status}] error={err_val}"
            ));
        }
        if status >= 400 {
            return Some(format!("action=[{action_name}] status=[{status}]"));
        }
    }
    None
}

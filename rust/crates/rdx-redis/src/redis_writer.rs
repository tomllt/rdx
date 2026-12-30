//! Addax-compatible `rediswriter` plugin (`RedisWriterJob` + `RedisWriterTask`)
//! backed by pure-Rust RESP2 pipelined commands.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::Value;

use crate::resp::{RedisEndpoint, map_config_err, parse_endpoints};

const LOGGER_JOB: &str = "RedisWriter$Job";
const LOGGER_TASK: &str = "RedisWriter$Task";
const DEFAULT_BATCH_SIZE: usize = 1000;
const DEFAULT_KEY_DELIMITER: &str = ":";
const DEFAULT_DATE_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

type HashPairs = Vec<(Vec<u8>, Vec<u8>)>;

/// Supported Redis writer modes (`writeMode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedisWriteMode {
    /// Insert or append values without deleting existing container keys first.
    Insert,
    /// Overwrite existing keys (issuing `DEL` before the first write per container key).
    Overwrite,
    /// Delete keys computed from incoming records (`DEL`).
    Delete,
}

impl RedisWriteMode {
    fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "insert" => Ok(Self::Insert),
            "overwrite" => Ok(Self::Overwrite),
            "delete" => Ok(Self::Delete),
            _ => Err(AddaxException::illegal_config_value("writeMode", raw)),
        }
    }
}

/// Supported Redis target data types (`dataType` / `type`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedisDataType {
    /// Redis string (`SET`).
    String,
    /// Redis hash (`HSET`).
    Hash,
    /// Redis list (`RPUSH`).
    List,
    /// Redis set (`SADD`).
    Set,
    /// Redis sorted set (`ZADD`).
    ZSet,
}

impl RedisDataType {
    fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "string" => Ok(Self::String),
            "hash" => Ok(Self::Hash),
            "list" => Ok(Self::List),
            "set" => Ok(Self::Set),
            "zset" => Ok(Self::ZSet),
            _ => Err(AddaxException::illegal_config_value("dataType", raw)),
        }
    }
}

#[derive(Debug, Clone)]
struct WriterSettings {
    endpoint: RedisEndpoint,
    write_mode: RedisWriteMode,
    data_type: RedisDataType,
    key_indexes: Vec<usize>,
    key_delimiter: String,
    key_prefix: String,
    expire: Option<i64>,
    batch_size: usize,
    date_format: String,
    null_format: String,
    flush_db: bool,
}

impl WriterSettings {
    fn from_config(cfg: &Configuration) -> Result<Self, AddaxException> {
        let mut endpoints = parse_endpoints(cfg)?;
        let endpoint = endpoints
            .drain(..)
            .next()
            .ok_or_else(|| AddaxException::missing_config("connection / uri / host"))?;

        let write_mode_raw = cfg
            .get_string_or("writeMode", "insert")
            .map_err(map_config_err)?;
        let write_mode = RedisWriteMode::parse(&write_mode_raw)?;

        let data_type_raw = if let Some(v) = cfg.get_string("dataType").map_err(map_config_err)? {
            v
        } else {
            cfg.get_string_or("type", "string")
                .map_err(map_config_err)?
        };
        let data_type = RedisDataType::parse(&data_type_raw)?;

        let key_indexes = parse_key_indexes(cfg)?;
        let key_delimiter = cfg
            .get_string_or("keyDelimiter", DEFAULT_KEY_DELIMITER)
            .map_err(map_config_err)?;
        let key_prefix = cfg.get_string_or("keyPrefix", "").map_err(map_config_err)?;

        let expire = match cfg.get_long("expire").map_err(map_config_err)? {
            Some(v) if v < 0 => return Err(AddaxException::illegal_config_value("expire", v)),
            Some(0) | None => None,
            Some(v) => Some(v),
        };

        let batch_raw = cfg
            .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
            .map_err(map_config_err)?;
        if batch_raw <= 0 {
            return Err(AddaxException::illegal_config_value("batchSize", batch_raw));
        }
        let batch_size = usize::try_from(batch_raw)
            .map_err(|_| AddaxException::illegal_config_value("batchSize", batch_raw))?;

        let raw_date_format = cfg
            .get_string_or("dateFormat", DEFAULT_DATE_FORMAT)
            .map_err(map_config_err)?;
        let date_format = normalize_date_format(&raw_date_format);

        let null_format = cfg
            .get_string_or("nullFormat", "")
            .map_err(map_config_err)?;

        let flush_db = if let Some(v) = cfg.get_bool("flushDB").map_err(map_config_err)? {
            v
        } else {
            cfg.get_bool_or("flushDb", false).map_err(map_config_err)?
        };

        Ok(Self {
            endpoint,
            write_mode,
            data_type,
            key_indexes,
            key_delimiter,
            key_prefix,
            expire,
            batch_size,
            date_format,
            null_format,
            flush_db,
        })
    }
}

/// Job coordinator for `rediswriter`.
#[derive(Debug, Clone)]
pub struct RedisWriterJob {
    config: Configuration,
    settings: Option<WriterSettings>,
}

impl RedisWriterJob {
    /// Creates a new `RedisWriterJob` from plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            settings: None,
        }
    }

    /// Validates all `rediswriter` configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let settings = WriterSettings::from_config(&self.config)?;
        self.settings = Some(settings);
        Ok(())
    }

    /// Runs job-level preparation (including optional `FLUSHDB`).
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.settings.is_none() {
            self.init()?;
        }
        if let Some(settings) = &self.settings {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared rediswriter for {}:{} db={} (mode={:?}, dataType={:?}, batchSize={})",
                    settings.endpoint.host,
                    settings.endpoint.port,
                    settings.endpoint.db_index,
                    settings.write_mode,
                    settings.data_type,
                    settings.batch_size
                ),
            );
            if settings.flush_db {
                let mut client = settings.endpoint.connect_client()?;
                client.flushdb()?;
                logger.info(LOGGER_JOB, "Executed FLUSHDB on target Redis database");
            }
        }
        Ok(())
    }

    /// Splits writer configuration across `mandatory_number` parallel task slices.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.settings.is_none() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "RedisWriterJob::init must be called before split",
            ));
        }
        let count = mandatory_number.max(1);
        Ok(split_configs(&self.config, count))
    }

    /// Finalization hook after all writer tasks finish.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Finished rediswriter job");
        Ok(())
    }
}

/// Task executor for `rediswriter`.
#[derive(Debug, Clone)]
pub struct RedisWriterTask {
    settings: WriterSettings,
}

impl RedisWriterTask {
    /// Builds a [`RedisWriterTask`] from a task-level [`Configuration`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let settings = WriterSettings::from_config(&config)?;
        Ok(Self { settings })
    }

    /// Task-level preparation hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Consumes records from `stream` and writes them to Redis via pipelined RESP2 commands.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        logger.info(
            LOGGER_TASK,
            &format!(
                "Starting rediswriter task on {}:{} db={} (mode={:?}, dataType={:?})",
                self.settings.endpoint.host,
                self.settings.endpoint.port,
                self.settings.endpoint.db_index,
                self.settings.write_mode,
                self.settings.data_type
            ),
        );

        let mut client = self.settings.endpoint.connect_client()?;
        let mut pipeline: Vec<Vec<Vec<u8>>> = Vec::with_capacity(self.settings.batch_size);
        let mut overwritten_keys: HashSet<String> = HashSet::new();
        let mut written_records: usize = 0;

        while let Some(record) = stream.next_record()? {
            match self.build_commands_for_record(&record, &mut overwritten_keys) {
                Ok(mut cmds) => {
                    pipeline.append(&mut cmds);
                    written_records += 1;
                    if pipeline.len() >= self.settings.batch_size {
                        let _ = client.execute_pipeline(&pipeline)?;
                        pipeline.clear();
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    logger.warn(LOGGER_TASK, &msg);
                    stream.dirty(record, &msg);
                }
            }
        }

        if !pipeline.is_empty() {
            let _ = client.execute_pipeline(&pipeline)?;
            pipeline.clear();
        }

        logger.info(
            LOGGER_TASK,
            &format!("Finished rediswriter task (processed {written_records} records)"),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    fn build_commands_for_record(
        &self,
        record: &DefaultRecord,
        overwritten_keys: &mut HashSet<String>,
    ) -> Result<Vec<Vec<Vec<u8>>>, AddaxException> {
        let col_count = record.column_number();
        let mut key_parts = Vec::with_capacity(self.settings.key_indexes.len());
        for &idx in &self.settings.key_indexes {
            let col = record.get_column(idx).ok_or_else(|| {
                AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!("key index {idx} out of bounds for record with {col_count} columns"),
                )
            })?;
            key_parts.push(self.format_column_string(col)?);
        }

        let key = format!(
            "{}{}",
            self.settings.key_prefix,
            key_parts.join(&self.settings.key_delimiter)
        );
        if key.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "computed Redis key is empty",
            ));
        }

        if self.settings.write_mode == RedisWriteMode::Delete {
            return Ok(vec![vec![b"DEL".to_vec(), key.into_bytes()]]);
        }

        let mut value_cols: Vec<&Column> = Vec::new();
        for idx in 0..col_count {
            if !self.settings.key_indexes.contains(&idx)
                && let Some(col) = record.get_column(idx)
            {
                value_cols.push(col);
            }
        }

        let mut commands: Vec<Vec<Vec<u8>>> = Vec::new();

        if self.settings.write_mode == RedisWriteMode::Overwrite
            && self.settings.data_type != RedisDataType::String
            && overwritten_keys.insert(key.clone())
        {
            commands.push(vec![b"DEL".to_vec(), key.as_bytes().to_vec()]);
        }

        match self.settings.data_type {
            RedisDataType::String => {
                let value_bytes = match value_cols.as_slice() {
                    [] => Vec::new(),
                    [single] => self.format_column_bytes(single)?,
                    many => {
                        let mut arr = Vec::with_capacity(many.len());
                        for col in many {
                            arr.push(Value::String(self.format_column_string(col)?));
                        }
                        serde_json::to_vec(&Value::Array(arr)).map_err(|e| {
                            AddaxException::new(
                                ErrorCode::RuntimeError,
                                format!("failed to encode string payload: {e}"),
                            )
                        })?
                    }
                };
                commands.push(vec![b"SET".to_vec(), key.as_bytes().to_vec(), value_bytes]);
            }
            RedisDataType::Hash => {
                let pairs = self.extract_hash_pairs(&value_cols)?;
                if !pairs.is_empty() {
                    let mut cmd = Vec::with_capacity(2 + pairs.len() * 2);
                    cmd.push(b"HSET".to_vec());
                    cmd.push(key.as_bytes().to_vec());
                    for (field, val) in pairs {
                        cmd.push(field);
                        cmd.push(val);
                    }
                    commands.push(cmd);
                }
            }
            RedisDataType::List => {
                let items = self.extract_sequence_items(&value_cols)?;
                if !items.is_empty() {
                    let mut cmd = Vec::with_capacity(2 + items.len());
                    cmd.push(b"RPUSH".to_vec());
                    cmd.push(key.as_bytes().to_vec());
                    cmd.extend(items);
                    commands.push(cmd);
                }
            }
            RedisDataType::Set => {
                let members = self.extract_sequence_items(&value_cols)?;
                if !members.is_empty() {
                    let mut cmd = Vec::with_capacity(2 + members.len());
                    cmd.push(b"SADD".to_vec());
                    cmd.push(key.as_bytes().to_vec());
                    cmd.extend(members);
                    commands.push(cmd);
                }
            }
            RedisDataType::ZSet => {
                let entries = self.extract_zset_entries(&value_cols)?;
                if !entries.is_empty() {
                    let mut cmd = Vec::with_capacity(2 + entries.len() * 2);
                    cmd.push(b"ZADD".to_vec());
                    cmd.push(key.as_bytes().to_vec());
                    for (score, member) in entries {
                        cmd.push(score.to_string().into_bytes());
                        cmd.push(member);
                    }
                    commands.push(cmd);
                }
            }
        }

        if let Some(ttl) = self.settings.expire {
            commands.push(vec![
                b"EXPIRE".to_vec(),
                key.into_bytes(),
                ttl.to_string().into_bytes(),
            ]);
        }

        Ok(commands)
    }

    fn extract_hash_pairs(&self, value_cols: &[&Column]) -> Result<HashPairs, AddaxException> {
        if value_cols.len() == 1 {
            let text = self.format_column_string(value_cols[0])?;
            let trimmed = text.trim();
            if trimmed.starts_with('{') {
                let parsed: Value = serde_json::from_str(trimmed).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("invalid JSON object for Redis hash value: {e}"),
                    )
                })?;
                let Value::Object(map) = parsed else {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        "expected JSON object for single-column Redis hash value",
                    ));
                };
                let mut pairs = Vec::with_capacity(map.len());
                for (k, v) in map {
                    pairs.push((
                        k.into_bytes(),
                        json_scalar_to_bytes(&v, &self.settings.null_format),
                    ));
                }
                return Ok(pairs);
            }
        }

        if value_cols.len() < 2 || !value_cols.len().is_multiple_of(2) {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "Redis hash write requires a JSON object column or field/value column pairs (got {} value columns)",
                    value_cols.len()
                ),
            ));
        }

        let mut pairs = Vec::with_capacity(value_cols.len() / 2);
        for chunk in value_cols.chunks_exact(2) {
            pairs.push((
                self.format_column_bytes(chunk[0])?,
                self.format_column_bytes(chunk[1])?,
            ));
        }
        Ok(pairs)
    }

    fn extract_sequence_items(
        &self,
        value_cols: &[&Column],
    ) -> Result<Vec<Vec<u8>>, AddaxException> {
        if value_cols.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "Redis list/set write requires at least one value column",
            ));
        }
        if value_cols.len() == 1 {
            let text = self.format_column_string(value_cols[0])?;
            let trimmed = text.trim();
            if trimmed.starts_with('[')
                && let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(trimmed)
            {
                return Ok(arr
                    .iter()
                    .map(|v| json_scalar_to_bytes(v, &self.settings.null_format))
                    .collect());
            }
        }

        let mut items = Vec::with_capacity(value_cols.len());
        for col in value_cols {
            items.push(self.format_column_bytes(col)?);
        }
        Ok(items)
    }

    fn extract_zset_entries(
        &self,
        value_cols: &[&Column],
    ) -> Result<Vec<(f64, Vec<u8>)>, AddaxException> {
        if value_cols.len() == 1 {
            let text = self.format_column_string(value_cols[0])?;
            let trimmed = text.trim();
            if trimmed.starts_with('[') {
                let parsed: Value = serde_json::from_str(trimmed).map_err(|e| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!("invalid JSON array for Redis zset value: {e}"),
                    )
                })?;
                let Value::Array(arr) = parsed else {
                    return Err(AddaxException::new(
                        ErrorCode::IllegalValue,
                        "expected JSON array for single-column Redis zset value",
                    ));
                };
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    let Some(obj) = item.as_object() else {
                        return Err(AddaxException::new(
                            ErrorCode::IllegalValue,
                            "zset JSON array items must be objects with 'member' and 'score'",
                        ));
                    };
                    let member_val = obj.get("member").ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            "zset JSON entry missing 'member' field",
                        )
                    })?;
                    let score_val = obj.get("score").ok_or_else(|| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            "zset JSON entry missing 'score' field",
                        )
                    })?;
                    let score = parse_json_score(score_val)?;
                    let member = json_scalar_to_bytes(member_val, &self.settings.null_format);
                    out.push((score, member));
                }
                return Ok(out);
            }
        }

        if value_cols.len() < 2 || !value_cols.len().is_multiple_of(2) {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!(
                    "Redis zset write requires a JSON array column or score/member column pairs (got {} value columns)",
                    value_cols.len()
                ),
            ));
        }

        let mut out = Vec::with_capacity(value_cols.len() / 2);
        for chunk in value_cols.chunks_exact(2) {
            let left = self.format_column_string(chunk[0])?;
            let right = self.format_column_string(chunk[1])?;
            if let Ok(score) = left.parse::<f64>()
                && score.is_finite()
            {
                out.push((score, right.into_bytes()));
            } else if let Ok(score) = right.parse::<f64>()
                && score.is_finite()
            {
                out.push((score, left.into_bytes()));
            } else {
                return Err(AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!("cannot parse finite zset score from columns ('{left}', '{right}')"),
                ));
            }
        }
        Ok(out)
    }

    /// Formats any [`Column`] into a UTF-8 string, exhaustively matching every [`ColumnType`].
    pub fn format_column_string(&self, col: &Column) -> Result<String, AddaxException> {
        if col.is_null() {
            return Ok(self.settings.null_format.clone());
        }

        match col.column_type() {
            ColumnType::Null => Ok(self.settings.null_format.clone()),
            ColumnType::Bad => Err(AddaxException::new(
                ErrorCode::ConvertNotSupport,
                "cannot write ColumnType::Bad to Redis",
            )),
            ColumnType::Int | ColumnType::Long => {
                let val = col.as_long().map_err(map_element_err)?;
                Ok(val.map_or_else(|| self.settings.null_format.clone(), |v| v.to_string()))
            }
            ColumnType::Double => {
                let val = col.as_string().map_err(map_element_err)?;
                Ok(val.unwrap_or_else(|| self.settings.null_format.clone()))
            }
            ColumnType::Bool => {
                let val = col.as_boolean().map_err(map_element_err)?;
                Ok(val.map_or_else(
                    || self.settings.null_format.clone(),
                    |b| if b { "true" } else { "false" }.to_owned(),
                ))
            }
            ColumnType::Bytes => {
                let bytes = col.as_bytes().map_err(map_element_err)?.unwrap_or_default();
                Ok(String::from_utf8_lossy(&bytes).into_owned())
            }
            ColumnType::String | ColumnType::Array | ColumnType::JavaObject => {
                let val = col.as_string().map_err(map_element_err)?;
                Ok(val.unwrap_or_else(|| self.settings.null_format.clone()))
            }
            ColumnType::Date => {
                let millis = col.as_date().map_err(map_element_err)?;
                match millis {
                    Some(ms) => Ok(format_epoch_millis(ms, &self.settings.date_format)),
                    None => Ok(self.settings.null_format.clone()),
                }
            }
            ColumnType::Timestamp => {
                let ts = col.as_timestamp().map_err(map_element_err)?;
                match ts {
                    Some(v) => Ok(format_epoch_millis(
                        v.epoch_millis,
                        &self.settings.date_format,
                    )),
                    None => Ok(self.settings.null_format.clone()),
                }
            }
        }
    }

    /// Formats any [`Column`] into raw bytes, preserving binary `ColumnType::Bytes` verbatim.
    pub fn format_column_bytes(&self, col: &Column) -> Result<Vec<u8>, AddaxException> {
        if col.is_null() {
            return Ok(self.settings.null_format.as_bytes().to_vec());
        }
        if col.column_type() == ColumnType::Bytes {
            return Ok(col.as_bytes().map_err(map_element_err)?.unwrap_or_default());
        }
        Ok(self.format_column_string(col)?.into_bytes())
    }
}

fn map_element_err(err: impl std::fmt::Display) -> AddaxException {
    AddaxException::new(ErrorCode::ConvertNotSupport, err.to_string())
}

fn parse_key_indexes(cfg: &Configuration) -> Result<Vec<usize>, AddaxException> {
    let Some(val) = cfg.get("keyIndexes").map_err(map_config_err)? else {
        return Ok(vec![0]);
    };
    match val {
        Value::Array(arr) => {
            if arr.is_empty() {
                return Err(AddaxException::illegal_config_value(
                    "keyIndexes",
                    "[] (must not be empty)",
                ));
            }
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let Some(n) = item.as_u64() else {
                    return Err(AddaxException::illegal_config_value("keyIndexes", item));
                };
                let idx = usize::try_from(n)
                    .map_err(|_| AddaxException::illegal_config_value("keyIndexes", n))?;
                out.push(idx);
            }
            Ok(out)
        }
        Value::Number(n) => {
            let Some(u) = n.as_u64() else {
                return Err(AddaxException::illegal_config_value("keyIndexes", n));
            };
            let idx = usize::try_from(u)
                .map_err(|_| AddaxException::illegal_config_value("keyIndexes", u))?;
            Ok(vec![idx])
        }
        other => Err(AddaxException::illegal_config_value("keyIndexes", other)),
    }
}

fn normalize_date_format(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return DEFAULT_DATE_FORMAT.to_owned();
    }
    if trimmed.contains('%') {
        return trimmed.to_owned();
    }
    trimmed
        .replace("yyyy", "%Y")
        .replace("MM", "%m")
        .replace("dd", "%d")
        .replace("HH", "%H")
        .replace("mm", "%M")
        .replace("ss", "%S")
        .replace("SSS", "%3f")
}

fn format_epoch_millis(ms: i64, format: &str) -> String {
    match DateTime::<Utc>::from_timestamp_millis(ms) {
        Some(dt) => dt.format(format).to_string(),
        None => ms.to_string(),
    }
}

fn json_scalar_to_bytes(val: &Value, null_format: &str) -> Vec<u8> {
    match val {
        Value::Null => null_format.as_bytes().to_vec(),
        Value::String(s) => s.as_bytes().to_vec(),
        Value::Bool(b) => if *b { "true" } else { "false" }.as_bytes().to_vec(),
        Value::Number(n) => n.to_string().into_bytes(),
        Value::Array(_) | Value::Object(_) => val.to_string().into_bytes(),
    }
}

fn parse_json_score(val: &Value) -> Result<f64, AddaxException> {
    let score = match val {
        Value::Number(n) => n.as_f64().ok_or_else(|| {
            AddaxException::new(ErrorCode::IllegalValue, format!("invalid zset score: {n}"))
        })?,
        Value::String(s) => s.parse::<f64>().map_err(|e| {
            AddaxException::new(
                ErrorCode::IllegalValue,
                format!("invalid zset score '{s}': {e}"),
            )
        })?,
        other => {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                format!("invalid zset score type: {other}"),
            ));
        }
    };
    if !score.is_finite() {
        return Err(AddaxException::new(
            ErrorCode::IllegalValue,
            format!("non-finite zset score: {score}"),
        ));
    }
    Ok(score)
}

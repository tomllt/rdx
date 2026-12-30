//! Addax-compatible `kafkawriter` plugin (`KafkaWriterJob` + `KafkaWriterTask`)
//! backed by batched pure-Rust Kafka `Produce` v2 requests.

use std::time::Duration;

use chrono::{DateTime, Utc};
use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnType, DefaultRecord};
use rdx_storage::{RecordStream, StorageLogger, split_configs};
use serde_json::{Map, Number, Value};

use crate::kafka_reader::KafkaMessageFormat;
use crate::protocol::{
    DEFAULT_TIMEOUT_MS, KafkaClient, ProduceMessage, extract_bootstrap_servers, map_config_err,
};

const LOGGER_JOB: &str = "KafkaWriter$Job";
const LOGGER_TASK: &str = "KafkaWriter$Task";
const CLIENT_ID: &str = "addax-kafka-writer";
const DEFAULT_BATCH_SIZE: usize = 1000;
const DEFAULT_PARTITION: i32 = 0;
const DEFAULT_ACKS: i16 = 1;
const DEFAULT_FIELD_DELIMITER: &str = ",";
const DEFAULT_DATE_FORMAT: &str = "%Y-%m-%d %H:%M:%S";

#[derive(Debug, Clone)]
struct WriterSettings {
    bootstrap_servers: String,
    topic: String,
    partition: i32,
    batch_size: usize,
    key_index: Option<usize>,
    format: KafkaMessageFormat,
    field_delimiter: String,
    columns: Vec<String>,
    timeout_ms: u64,
    acks: i16,
    date_format: String,
    null_format: String,
}

impl WriterSettings {
    fn from_config(cfg: &Configuration) -> Result<Self, AddaxException> {
        let bootstrap_servers = extract_bootstrap_servers(cfg)?;
        let topic = cfg
            .get_necessary_value("topic")
            .map_err(map_config_err)?
            .trim()
            .to_owned();
        if topic.is_empty() {
            return Err(AddaxException::missing_config("topic"));
        }

        let partition = cfg
            .get_int_or("partition", DEFAULT_PARTITION)
            .map_err(map_config_err)?;
        if partition < 0 {
            return Err(AddaxException::illegal_config_value("partition", partition));
        }

        let batch_raw = cfg
            .get_int_or("batchSize", DEFAULT_BATCH_SIZE as i32)
            .map_err(map_config_err)?;
        if batch_raw <= 0 {
            return Err(AddaxException::illegal_config_value("batchSize", batch_raw));
        }
        let batch_size = usize::try_from(batch_raw)
            .map_err(|_| AddaxException::illegal_config_value("batchSize", batch_raw))?;

        let key_index = match cfg.get_int("keyIndex").map_err(map_config_err)? {
            None => None,
            Some(idx) if idx < 0 => {
                return Err(AddaxException::illegal_config_value("keyIndex", idx));
            }
            Some(idx) => {
                let u = usize::try_from(idx)
                    .map_err(|_| AddaxException::illegal_config_value("keyIndex", idx))?;
                Some(u)
            }
        };

        let format_raw = cfg
            .get_string_or("format", "json")
            .map_err(map_config_err)?;
        let format = KafkaMessageFormat::parse(&format_raw)?;

        let field_delimiter = cfg
            .get_string_or("fieldDelimiter", DEFAULT_FIELD_DELIMITER)
            .map_err(map_config_err)?;
        if field_delimiter.is_empty() {
            return Err(AddaxException::illegal_config_value(
                "fieldDelimiter",
                "(empty)",
            ));
        }

        let columns = parse_writer_columns(cfg)?;
        if format == KafkaMessageFormat::Json
            && (columns.is_empty() || (columns.len() == 1 && columns[0] == "*"))
        {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "The 'column' parameter must be configured and must not be '*' when format is 'json'",
            ));
        }

        let timeout_ms = match cfg.get_long("timeoutMs").map_err(map_config_err)? {
            None => DEFAULT_TIMEOUT_MS,
            Some(raw) if raw <= 0 => {
                return Err(AddaxException::illegal_config_value("timeoutMs", raw));
            }
            Some(raw) => u64::try_from(raw)
                .map_err(|_| AddaxException::illegal_config_value("timeoutMs", raw))?,
        };

        let acks_raw = cfg
            .get_int_or("acks", i32::from(DEFAULT_ACKS))
            .map_err(map_config_err)?;
        let acks = i16::try_from(acks_raw)
            .map_err(|_| AddaxException::illegal_config_value("acks", acks_raw))?;
        if !matches!(acks, -1..=1) {
            return Err(AddaxException::illegal_config_value("acks", acks));
        }

        let raw_date_format = cfg
            .get_string_or("dateFormat", DEFAULT_DATE_FORMAT)
            .map_err(map_config_err)?;
        let date_format = normalize_date_format(&raw_date_format);

        let null_format = cfg
            .get_string_or("nullFormat", "")
            .map_err(map_config_err)?;

        Ok(Self {
            bootstrap_servers,
            topic,
            partition,
            batch_size,
            key_index,
            format,
            field_delimiter,
            columns,
            timeout_ms,
            acks,
            date_format,
            null_format,
        })
    }
}

/// Job coordinator for `kafkawriter`.
#[derive(Debug, Clone)]
pub struct KafkaWriterJob {
    config: Configuration,
    settings: Option<WriterSettings>,
}

impl KafkaWriterJob {
    /// Creates a new `KafkaWriterJob` from plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            settings: None,
        }
    }

    /// Validates all `kafkawriter` configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let settings = WriterSettings::from_config(&self.config)?;
        self.settings = Some(settings);
        Ok(())
    }

    /// Logs resolved target broker, topic, partition, batch size, and format settings.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.settings.is_none() {
            self.init()?;
        }
        if let Some(settings) = &self.settings {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared kafkawriter (servers={}, topic={}, partition={}, batchSize={}, format={:?})",
                    settings.bootstrap_servers,
                    settings.topic,
                    settings.partition,
                    settings.batch_size,
                    settings.format
                ),
            );
        }
        Ok(())
    }

    /// Splits writer configuration across `mandatory_number` parallel task slices.
    pub fn split(&self, mandatory_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.settings.is_none() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "KafkaWriterJob::init must be called before split",
            ));
        }
        let count = mandatory_number.max(1);
        Ok(split_configs(&self.config, count))
    }

    /// Finalization hook after all writer tasks finish.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Finished kafkawriter job");
        Ok(())
    }
}

/// Task executor for `kafkawriter`.
#[derive(Debug, Clone)]
pub struct KafkaWriterTask {
    settings: WriterSettings,
}

impl KafkaWriterTask {
    /// Builds a [`KafkaWriterTask`] from a task-level [`Configuration`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let settings = WriterSettings::from_config(&config)?;
        Ok(Self { settings })
    }

    /// Task-level preparation hook.
    pub fn prepare(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Consumes records from `stream`, serializes them according to `format`, and sends
    /// batched `Produce` v2 requests to Kafka.
    pub fn start_write(
        &self,
        stream: &mut dyn RecordStream,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let timeout = Duration::from_millis(self.settings.timeout_ms);
        let produce_timeout_ms = i32::try_from(self.settings.timeout_ms).unwrap_or(i32::MAX);

        logger.info(
            LOGGER_TASK,
            &format!(
                "Starting kafkawriter task on '{}' topic '{}' partition {} (batchSize={}, format={:?})",
                self.settings.bootstrap_servers,
                self.settings.topic,
                self.settings.partition,
                self.settings.batch_size,
                self.settings.format
            ),
        );

        let mut client =
            KafkaClient::connect(&self.settings.bootstrap_servers, CLIENT_ID, timeout)?;
        ensure_topic_metadata(&mut client, &self.settings.topic, self.settings.partition);
        let mut batch: Vec<ProduceMessage> = Vec::with_capacity(self.settings.batch_size);
        let mut total_written: usize = 0;

        while let Some(record) = stream.next_record()? {
            match self.serialize_record(&record) {
                Ok(msg) => {
                    batch.push(msg);
                    if batch.len() >= self.settings.batch_size {
                        let _ = client.produce(
                            &self.settings.topic,
                            self.settings.partition,
                            &batch,
                            self.settings.acks,
                            produce_timeout_ms,
                        )?;
                        total_written += batch.len();
                        batch.clear();
                    }
                }
                Err(err) if err.error_code() == ErrorCode::ConfigError => {
                    return Err(err);
                }
                Err(err) => {
                    let msg = err.to_string();
                    logger.warn(LOGGER_TASK, &msg);
                    stream.dirty(record, &msg);
                }
            }
        }

        if !batch.is_empty() {
            let _ = client.produce(
                &self.settings.topic,
                self.settings.partition,
                &batch,
                self.settings.acks,
                produce_timeout_ms,
            )?;
            total_written += batch.len();
            batch.clear();
        }

        logger.info(
            LOGGER_TASK,
            &format!("Finished kafkawriter task (produced {total_written} messages)"),
        );
        Ok(())
    }

    /// Task-level post hook.
    pub fn post(&mut self) -> Result<(), AddaxException> {
        Ok(())
    }

    /// Serializes a [`DefaultRecord`] into a [`ProduceMessage`] (optional key + encoded value).
    pub fn serialize_record(
        &self,
        record: &DefaultRecord,
    ) -> Result<ProduceMessage, AddaxException> {
        let key = match self.settings.key_index {
            None => None,
            Some(idx) => {
                let col = record.get_column(idx).ok_or_else(|| {
                    AddaxException::new(
                        ErrorCode::IllegalValue,
                        format!(
                            "keyIndex {idx} out of bounds for record with {} columns",
                            record.column_number()
                        ),
                    )
                })?;
                if col.is_null() {
                    None
                } else {
                    Some(self.format_column_string(col)?.into_bytes())
                }
            }
        };

        let value_bytes = match self.settings.format {
            KafkaMessageFormat::Json => self.serialize_record_json(record)?,
            KafkaMessageFormat::Csv => self.serialize_record_csv(record)?,
            KafkaMessageFormat::Text => self.serialize_record_text(record)?,
        };

        Ok(ProduceMessage {
            key,
            value: Some(value_bytes),
            timestamp_ms: Utc::now().timestamp_millis(),
        })
    }

    fn serialize_record_json(&self, record: &DefaultRecord) -> Result<Vec<u8>, AddaxException> {
        if record.column_number() != self.settings.columns.len() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "Configured column count ({}) does not match record column count ({})",
                    self.settings.columns.len(),
                    record.column_number()
                ),
            ));
        }

        let mut obj = Map::with_capacity(self.settings.columns.len());
        for (idx, col_name) in self.settings.columns.iter().enumerate() {
            let val = match record.get_column(idx) {
                Some(col) => self.column_to_json_value(col)?,
                None => Value::Null,
            };
            obj.insert(col_name.clone(), val);
        }

        serde_json::to_vec(&Value::Object(obj)).map_err(|e| {
            AddaxException::new(
                ErrorCode::RuntimeError,
                format!("Failed to serialize Kafka JSON message: {e}"),
            )
        })
    }

    fn serialize_record_csv(&self, record: &DefaultRecord) -> Result<Vec<u8>, AddaxException> {
        let mut fields = Vec::with_capacity(record.column_number());
        for idx in 0..record.column_number() {
            let raw = match record.get_column(idx) {
                Some(col) => self.format_column_string(col)?,
                None => self.settings.null_format.clone(),
            };
            fields.push(escape_csv_field(&raw, &self.settings.field_delimiter));
        }
        Ok(fields.join(&self.settings.field_delimiter).into_bytes())
    }

    fn serialize_record_text(&self, record: &DefaultRecord) -> Result<Vec<u8>, AddaxException> {
        if record.column_number() == 0 {
            return Ok(Vec::new());
        }
        if record.column_number() == 1 {
            let text = match record.get_column(0) {
                Some(col) => self.format_column_string(col)?,
                None => self.settings.null_format.clone(),
            };
            return Ok(text.into_bytes());
        }
        let mut parts = Vec::with_capacity(record.column_number());
        for idx in 0..record.column_number() {
            let text = match record.get_column(idx) {
                Some(col) => self.format_column_string(col)?,
                None => self.settings.null_format.clone(),
            };
            parts.push(text);
        }
        Ok(parts.join(&self.settings.field_delimiter).into_bytes())
    }

    /// Converts any [`Column`] to a [`serde_json::Value`], exhaustively matching all 12
    /// [`ColumnType`] variants.
    pub fn column_to_json_value(&self, col: &Column) -> Result<Value, AddaxException> {
        if col.is_null() {
            return Ok(Value::Null);
        }

        match col.column_type() {
            ColumnType::Null => Ok(Value::Null),
            ColumnType::Bad => Err(AddaxException::new(
                ErrorCode::ConvertNotSupport,
                "Cannot serialize ColumnType::Bad to Kafka JSON",
            )),
            ColumnType::Int | ColumnType::Long => {
                let val = col.as_long().map_err(map_element_err)?;
                Ok(val.map_or(Value::Null, |v| Value::Number(Number::from(v))))
            }
            ColumnType::Double => {
                let val = col.as_double().map_err(map_element_err)?;
                match val {
                    None => Ok(Value::Null),
                    Some(d) => match Number::from_f64(d) {
                        Some(num) => Ok(Value::Number(num)),
                        None => {
                            let s = col.as_string().map_err(map_element_err)?;
                            Ok(s.map_or(Value::Null, Value::String))
                        }
                    },
                }
            }
            ColumnType::Bool => {
                let val = col.as_boolean().map_err(map_element_err)?;
                Ok(val.map_or(Value::Null, Value::Bool))
            }
            ColumnType::Bytes => {
                let bytes = col.as_bytes().map_err(map_element_err)?.unwrap_or_default();
                Ok(Value::Array(
                    bytes
                        .into_iter()
                        .map(|b| Value::Number(Number::from(b)))
                        .collect(),
                ))
            }
            ColumnType::String | ColumnType::Array | ColumnType::JavaObject => {
                let val = col.as_string().map_err(map_element_err)?;
                Ok(val.map_or(Value::Null, Value::String))
            }
            ColumnType::Date => {
                let millis = col.as_date().map_err(map_element_err)?;
                Ok(millis.map_or(Value::Null, |ms| {
                    Value::String(format_epoch_millis(ms, &self.settings.date_format))
                }))
            }
            ColumnType::Timestamp => {
                let ts = col.as_timestamp().map_err(map_element_err)?;
                Ok(ts.map_or(Value::Null, |v| {
                    Value::String(format_epoch_millis(
                        v.epoch_millis,
                        &self.settings.date_format,
                    ))
                }))
            }
        }
    }

    /// Formats any [`Column`] as a UTF-8 string, exhaustively matching all 12 [`ColumnType`]
    /// variants.
    pub fn format_column_string(&self, col: &Column) -> Result<String, AddaxException> {
        if col.is_null() {
            return Ok(self.settings.null_format.clone());
        }

        match col.column_type() {
            ColumnType::Null => Ok(self.settings.null_format.clone()),
            ColumnType::Bad => Err(AddaxException::new(
                ErrorCode::ConvertNotSupport,
                "Cannot serialize ColumnType::Bad to Kafka string",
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
}

fn map_element_err(err: impl std::fmt::Display) -> AddaxException {
    AddaxException::new(ErrorCode::ConvertNotSupport, err.to_string())
}

fn escape_csv_field(field: &str, delimiter: &str) -> String {
    if field.contains(delimiter)
        || field.contains('"')
        || field.contains('\n')
        || field.contains('\r')
    {
        let escaped = field.replace('"', "\"\"");
        format!("\"{escaped}\"")
    } else {
        field.to_owned()
    }
}

fn ensure_topic_metadata(client: &mut KafkaClient, topic: &str, partition: i32) {
    for attempt in 0..15 {
        match client.metadata(&[topic]) {
            Ok(meta) => {
                let ready = meta.topics.iter().any(|t| {
                    t.name == topic
                        && t.error_code == 0
                        && t.partitions.iter().any(|p| {
                            p.partition_id == partition && p.error_code == 0 && p.leader >= 0
                        })
                });
                if ready || attempt == 14 {
                    return;
                }
            }
            Err(err) => {
                let msg = err.message();
                let retryable = msg.contains("error_code=3") || msg.contains("error_code=5");
                if !retryable || attempt == 14 {
                    return;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn parse_writer_columns(cfg: &Configuration) -> Result<Vec<String>, AddaxException> {
    let Some(list) = cfg.get_list("column").map_err(map_config_err)? else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(list.len());
    for item in list {
        match item {
            Value::String(s) => out.push(s.clone()),
            Value::Object(map) => {
                if let Some(Value::String(name)) = map.get("name") {
                    out.push(name.clone());
                } else {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        "Each object entry in 'column' must contain a string 'name' field",
                    ));
                }
            }
            other => {
                return Err(AddaxException::illegal_config_value("column", other));
            }
        }
    }
    Ok(out)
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

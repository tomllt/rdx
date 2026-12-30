//! Addax-compatible `kafkareader` plugin (`KafkaReaderJob` + `KafkaReaderTask`)
//! backed by the pure-Rust Kafka binary wire protocol client.

use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord};
use rdx_storage::{RecordEmitter, StorageLogger, split_configs};
use serde_json::Value;

use crate::protocol::{
    DEFAULT_TIMEOUT_MS, KafkaClient, OFFSET_EARLIEST, OFFSET_LATEST, extract_bootstrap_servers,
    map_config_err,
};

const LOGGER_JOB: &str = "KafkaReader$Job";
const LOGGER_TASK: &str = "KafkaReader$Task";
const CLIENT_ID: &str = "addax-kafka-reader";
const DEFAULT_FETCH_MAX_BYTES: i32 = 1_048_576;
const DEFAULT_FIELD_DELIMITER: &str = ",";

/// Supported Kafka payload serialization formats (`format`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaMessageFormat {
    /// JSON object messages (`{"col": val, ...}`).
    Json,
    /// Delimiter-separated values (`fieldDelimiter`, default `,`).
    Csv,
    /// Raw UTF-8 text emitted as a single-column record.
    Text,
}

impl KafkaMessageFormat {
    /// Parses a `format` configuration value (`json`, `csv`, or `text`).
    pub fn parse(raw: &str) -> Result<Self, AddaxException> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "json" => Ok(Self::Json),
            "csv" => Ok(Self::Csv),
            "text" => Ok(Self::Text),
            _ => Err(AddaxException::illegal_config_value("format", raw)),
        }
    }
}

/// Starting offset strategy for `kafkareader` (`offset`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaStartOffset {
    /// Start from the earliest available offset (`ListOffsets` with `-2`).
    Earliest,
    /// Start from the latest offset (`ListOffsets` with `-1`).
    Latest,
    /// Start from an explicit non-negative numeric offset.
    Explicit(i64),
}

impl KafkaStartOffset {
    fn parse(cfg: &Configuration) -> Result<Self, AddaxException> {
        let Some(val) = cfg.get("offset").map_err(map_config_err)? else {
            return Ok(Self::Earliest);
        };
        match val {
            Value::Number(n) => {
                let Some(off) = n.as_i64() else {
                    return Err(AddaxException::illegal_config_value("offset", n));
                };
                if off < 0 {
                    return Err(AddaxException::illegal_config_value("offset", off));
                }
                Ok(Self::Explicit(off))
            }
            Value::String(s) => {
                let trimmed = s.trim();
                if trimmed.eq_ignore_ascii_case("earliest") {
                    Ok(Self::Earliest)
                } else if trimmed.eq_ignore_ascii_case("latest") {
                    Ok(Self::Latest)
                } else {
                    let off = trimmed
                        .parse::<i64>()
                        .map_err(|_| AddaxException::illegal_config_value("offset", s))?;
                    if off < 0 {
                        return Err(AddaxException::illegal_config_value("offset", off));
                    }
                    Ok(Self::Explicit(off))
                }
            }
            other => Err(AddaxException::illegal_config_value("offset", other)),
        }
    }
}

#[derive(Debug, Clone)]
struct ReaderSettings {
    bootstrap_servers: String,
    topic: String,
    partition: Option<i32>,
    start_offset: KafkaStartOffset,
    max_messages: Option<usize>,
    timeout_ms: u64,
    format: KafkaMessageFormat,
    field_delimiter: String,
    columns: Vec<String>,
    read_all_columns: bool,
    missing_key_value: Option<String>,
    null_format: String,
}

impl ReaderSettings {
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

        let partition = match cfg.get_int("partition").map_err(map_config_err)? {
            Some(p) if p < 0 => return Err(AddaxException::illegal_config_value("partition", p)),
            other => other,
        };

        let start_offset = KafkaStartOffset::parse(cfg)?;
        let max_messages = parse_max_messages(cfg)?;
        let timeout_ms = parse_timeout_ms(cfg)?;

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

        let columns = parse_column_list(cfg)?;
        let read_all_columns = columns.is_empty() || (columns.len() == 1 && columns[0] == "*");
        let missing_key_value = cfg.get_string("missingKeyValue").map_err(map_config_err)?;
        let null_format = cfg
            .get_string_or("nullFormat", "")
            .map_err(map_config_err)?;

        Ok(Self {
            bootstrap_servers,
            topic,
            partition,
            start_offset,
            max_messages,
            timeout_ms,
            format,
            field_delimiter,
            columns,
            read_all_columns,
            missing_key_value,
            null_format,
        })
    }
}

/// Job coordinator for `kafkareader`.
#[derive(Debug, Clone)]
pub struct KafkaReaderJob {
    config: Configuration,
    settings: Option<ReaderSettings>,
}

impl KafkaReaderJob {
    /// Creates a new `KafkaReaderJob` from plugin parameter [`Configuration`].
    #[must_use]
    pub fn new(config: Configuration) -> Self {
        Self {
            config,
            settings: None,
        }
    }

    /// Validates all `kafkareader` configuration parameters.
    pub fn init(&mut self) -> Result<(), AddaxException> {
        let settings = ReaderSettings::from_config(&self.config)?;
        self.settings = Some(settings);
        Ok(())
    }

    /// Logs resolved topic, partition, offset, and format settings before splitting.
    pub fn prepare(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        if self.settings.is_none() {
            self.init()?;
        }
        if let Some(settings) = &self.settings {
            logger.info(
                LOGGER_JOB,
                &format!(
                    "Prepared kafkareader (servers={}, topic={}, partition={:?}, offset={:?}, format={:?})",
                    settings.bootstrap_servers,
                    settings.topic,
                    settings.partition,
                    settings.start_offset,
                    settings.format
                ),
            );
        }
        Ok(())
    }

    /// Splits the reader job into task [`Configuration`] slices.
    pub fn split(&self, _advice_number: usize) -> Result<Vec<Configuration>, AddaxException> {
        if self.settings.is_none() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                "KafkaReaderJob::init must be called before split",
            ));
        }
        Ok(split_configs(&self.config, 1))
    }

    /// Finalization hook after all reader tasks finish.
    pub fn post(&mut self, logger: &dyn StorageLogger) -> Result<(), AddaxException> {
        logger.info(LOGGER_JOB, "Finished kafkareader job");
        Ok(())
    }
}

/// Task executor for `kafkareader`.
#[derive(Debug, Clone)]
pub struct KafkaReaderTask {
    settings: ReaderSettings,
}

impl KafkaReaderTask {
    /// Builds a [`KafkaReaderTask`] from a task-level [`Configuration`].
    pub fn new(config: Configuration) -> Result<Self, AddaxException> {
        let settings = ReaderSettings::from_config(&config)?;
        Ok(Self { settings })
    }

    /// Connects to Kafka, resolves partitions via `Metadata`, resolves starting offsets via
    /// `ListOffsets`, fetches MessageSet batches via `Fetch`, and emits parsed [`DefaultRecord`]s.
    pub fn start_read(
        &self,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let timeout = Duration::from_millis(self.settings.timeout_ms);
        logger.info(
            LOGGER_TASK,
            &format!(
                "Starting kafkareader task on '{}' topic '{}' (format={:?})",
                self.settings.bootstrap_servers, self.settings.topic, self.settings.format
            ),
        );

        let mut client =
            KafkaClient::connect(&self.settings.bootstrap_servers, CLIENT_ID, timeout)?;
        let metadata = client.metadata(&[self.settings.topic.as_str()])?;
        let partitions = self.resolve_partitions(&metadata)?;

        let max_wait_ms = i32::try_from(self.settings.timeout_ms.min(5_000)).unwrap_or(5_000);
        let mut emitted: usize = 0;

        for partition in partitions {
            if self
                .settings
                .max_messages
                .is_some_and(|limit| emitted >= limit)
            {
                break;
            }

            let start_offset = match self.settings.start_offset {
                KafkaStartOffset::Earliest => {
                    client.list_offsets(&self.settings.topic, partition, OFFSET_EARLIEST)?
                }
                KafkaStartOffset::Latest => {
                    client.list_offsets(&self.settings.topic, partition, OFFSET_LATEST)?
                }
                KafkaStartOffset::Explicit(off) => off,
            };

            let mut next_offset = start_offset;
            loop {
                if self
                    .settings
                    .max_messages
                    .is_some_and(|limit| emitted >= limit)
                {
                    break;
                }

                let fetched = client.fetch(
                    &self.settings.topic,
                    partition,
                    next_offset,
                    max_wait_ms,
                    DEFAULT_FETCH_MAX_BYTES,
                )?;

                if fetched.messages.is_empty() {
                    break;
                }

                let mut progressed = false;
                for msg in fetched.messages {
                    let candidate_next = msg.offset.saturating_add(1);
                    if candidate_next > next_offset {
                        next_offset = candidate_next;
                        progressed = true;
                    }
                    if msg.offset < start_offset {
                        continue;
                    }

                    if self
                        .settings
                        .max_messages
                        .is_some_and(|limit| emitted >= limit)
                    {
                        break;
                    }

                    let Some(raw_bytes) = msg.value else {
                        let note = format!(
                            "Kafka record value is null at partition {partition}, offset {}",
                            msg.offset
                        );
                        logger.warn(LOGGER_TASK, &note);
                        emitter.dirty(None, &note);
                        continue;
                    };

                    let text = match String::from_utf8(raw_bytes) {
                        Ok(s) => s,
                        Err(e) => {
                            let note = format!(
                                "Kafka record value is not valid UTF-8 at partition {partition}, offset {}: {e}",
                                msg.offset
                            );
                            logger.warn(LOGGER_TASK, &note);
                            emitter.dirty(None, &note);
                            continue;
                        }
                    };

                    match self.parse_message_to_record(&text)? {
                        ParsedRecord::Valid(record) => {
                            emitter.send(record)?;
                            emitted += 1;
                        }
                        ParsedRecord::Dirty(reason) => {
                            let note =
                                format!("{reason} at partition {partition}, offset {}", msg.offset);
                            logger.warn(LOGGER_TASK, &note);
                            emitter.dirty(None, &note);
                        }
                    }
                }

                if !progressed
                    || (fetched.high_watermark > 0 && next_offset >= fetched.high_watermark)
                {
                    break;
                }
            }
        }

        logger.info(
            LOGGER_TASK,
            &format!("Finished kafkareader task (emitted {emitted} records)"),
        );
        Ok(())
    }

    fn resolve_partitions(
        &self,
        metadata: &crate::protocol::MetadataResponse,
    ) -> Result<Vec<i32>, AddaxException> {
        let mut discovered: Vec<i32> = metadata
            .topics
            .iter()
            .filter(|t| t.name == self.settings.topic)
            .flat_map(|t| t.partitions.iter().map(|p| p.partition_id))
            .collect();
        discovered.sort_unstable();
        discovered.dedup();

        if let Some(target) = self.settings.partition {
            if !discovered.is_empty() && !discovered.contains(&target) {
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    format!(
                        "Requested partition {target} does not exist for topic '{}'",
                        self.settings.topic
                    ),
                ));
            }
            return Ok(vec![target]);
        }

        if discovered.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                format!(
                    "Kafka topic '{}' returned no partitions in Metadata response",
                    self.settings.topic
                ),
            ));
        }

        Ok(discovered)
    }

    fn parse_message_to_record(&self, text: &str) -> Result<ParsedRecord, AddaxException> {
        match self.settings.format {
            KafkaMessageFormat::Json => self.parse_json_record(text),
            KafkaMessageFormat::Csv => Ok(ParsedRecord::Valid(self.parse_csv_record(text))),
            KafkaMessageFormat::Text => {
                let mut record = DefaultRecord::new();
                record.add_column(Column::from_string(Some(text)));
                Ok(ParsedRecord::Valid(record))
            }
        }
    }

    fn parse_json_record(&self, text: &str) -> Result<ParsedRecord, AddaxException> {
        let parsed: Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(e) => {
                return Ok(ParsedRecord::Dirty(format!(
                    "Failed to parse Kafka record as JSON: {e}"
                )));
            }
        };

        let Value::Object(map) = parsed else {
            return Ok(ParsedRecord::Dirty(
                "Kafka JSON record must be a JSON object".to_owned(),
            ));
        };

        let mut record = DefaultRecord::new();
        if self.settings.read_all_columns {
            for val in map.values() {
                record.add_column(json_value_to_column(val));
            }
        } else {
            for col_name in &self.settings.columns {
                if let Some(val) = map.get(col_name) {
                    record.add_column(json_value_to_column(val));
                } else if let Some(fallback) = &self.settings.missing_key_value {
                    record.add_column(Column::from_string(Some(fallback.clone())));
                } else {
                    return Err(AddaxException::new(
                        ErrorCode::ConfigError,
                        format!("The column {col_name} does not exist in Kafka JSON message"),
                    ));
                }
            }
        }

        Ok(ParsedRecord::Valid(record))
    }

    fn parse_csv_record(&self, text: &str) -> DefaultRecord {
        let line = text.trim_end_matches(['\r', '\n']);
        let fields = split_csv_fields(line, &self.settings.field_delimiter);
        let mut record = DefaultRecord::new();
        for field in fields {
            if !self.settings.null_format.is_empty() && field == self.settings.null_format {
                record.add_column(Column::null_string());
            } else {
                record.add_column(Column::from_string(Some(field)));
            }
        }
        record
    }
}

enum ParsedRecord {
    Valid(DefaultRecord),
    Dirty(String),
}

fn json_value_to_column(val: &Value) -> Column {
    match val {
        Value::Null => Column::null_string(),
        Value::Bool(b) => Column::from_bool(Some(*b)),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Column::from_i64(Some(i))
            } else {
                Column::from_double_str(Some(n.to_string()))
            }
        }
        Value::String(s) => Column::from_string(Some(s.clone())),
        Value::Array(_) | Value::Object(_) => Column::from_string(Some(val.to_string())),
    }
}

fn split_csv_fields(line: &str, delimiter: &str) -> Vec<String> {
    let delim_chars: Vec<char> = delimiter.chars().collect();
    if delim_chars.len() != 1 {
        return line.split(delimiter).map(ToOwned::to_owned).collect();
    }
    let delim = delim_chars[0];

    let mut fields = Vec::new();
    let mut current = String::new();
    let mut chars = line.chars().peekable();
    let mut in_quotes = false;

    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    let _ = chars.next();
                    current.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                current.push(ch);
            }
        } else if ch == '"' && current.is_empty() {
            in_quotes = true;
        } else if ch == delim {
            fields.push(std::mem::take(&mut current));
        } else {
            current.push(ch);
        }
    }
    fields.push(current);
    fields
}

fn parse_max_messages(cfg: &Configuration) -> Result<Option<usize>, AddaxException> {
    for key in ["maxMessages", "maxMessageNumber"] {
        if let Some(raw) = cfg.get_long(key).map_err(map_config_err)? {
            if raw <= 0 {
                return Err(AddaxException::illegal_config_value(key, raw));
            }
            let count =
                usize::try_from(raw).map_err(|_| AddaxException::illegal_config_value(key, raw))?;
            return Ok(Some(count));
        }
    }
    Ok(None)
}

fn parse_timeout_ms(cfg: &Configuration) -> Result<u64, AddaxException> {
    match cfg.get_long("timeoutMs").map_err(map_config_err)? {
        None => Ok(DEFAULT_TIMEOUT_MS),
        Some(raw) if raw <= 0 => Err(AddaxException::illegal_config_value("timeoutMs", raw)),
        Some(raw) => {
            u64::try_from(raw).map_err(|_| AddaxException::illegal_config_value("timeoutMs", raw))
        }
    }
}

fn parse_column_list(cfg: &Configuration) -> Result<Vec<String>, AddaxException> {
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

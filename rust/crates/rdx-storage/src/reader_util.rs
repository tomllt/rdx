//! Storage reader utilities ported from `com.wgzhao.addax.storage.reader.StorageReaderUtil`.
//!
//! Handles stream decompression, charset decoding, CSV / plain-line parsing,
//! `skipHeader`, `nullFormat`, `commentPrefix`, typed column conversion, and dirty-record routing.

use std::io::{Cursor, Read};

use csv::{ReaderBuilder, StringRecord};
use rdx_config::Configuration;
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, ColumnCast, ColumnEntry, DefaultRecord};
use serde_json::Value;

use crate::file_helper::FileHelper;
use crate::traits::{
    RecordEmitter, StorageLogger, config_err_to_addax, element_err_to_addax, resolve_encoding,
};

const LOGGER_NAME: &str = "StorageReaderUtil";
const COMMENT_PREFIX_KEY: &str = "commentPrefix";

/// Utility namespace mirroring `com.wgzhao.addax.storage.reader.StorageReaderUtil`.
pub struct StorageReaderUtil;

impl StorageReaderUtil {
    /// Validates `encoding`, `fieldDelimiter`, and `column` parameters in `conf`,
    /// normalizing trimmed encoding and wildcard `["*"]` column lists in place.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if any required parameter is missing or invalid.
    pub fn validate_parameter(conf: &mut Configuration) -> Result<(), AddaxException> {
        Self::validate_encoding(conf)?;
        Self::validate_field_delimiter(conf)?;
        Self::validate_column(conf)?;
        Ok(())
    }

    fn validate_encoding(conf: &mut Configuration) -> Result<(), AddaxException> {
        let encoding = conf
            .get_string_or(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let trimmed = encoding.trim().to_owned();
        conf.set(key::ENCODING, Value::String(trimmed.clone()))
            .map_err(config_err_to_addax)?;
        let _ = resolve_encoding(&trimmed)?;
        Ok(())
    }

    fn validate_field_delimiter(conf: &Configuration) -> Result<(), AddaxException> {
        let delimiter = conf
            .get_string_or(key::FIELD_DELIMITER, ",")
            .map_err(config_err_to_addax)?;
        if delimiter.chars().count() != 1 {
            return Err(AddaxException::illegal_config_value(
                key::FIELD_DELIMITER,
                delimiter,
            ));
        }
        Ok(())
    }

    fn validate_column(conf: &mut Configuration) -> Result<(), AddaxException> {
        let columns = conf
            .get_list_configuration(key::COLUMN)
            .map_err(config_err_to_addax)?;
        if columns.is_empty() {
            return Err(AddaxException::missing_config(key::COLUMN));
        }

        if Self::normalize_wildcard_column(conf)? {
            return Ok(());
        }

        for each_col in &columns {
            let col_type = each_col
                .get_string(key::TYPE)
                .map_err(config_err_to_addax)?;
            if col_type.as_deref().is_none_or(|s| s.trim().is_empty()) {
                return Err(AddaxException::new(
                    ErrorCode::RequiredValue,
                    format!("The required item {} is not found", key::TYPE),
                ));
            }

            let col_index = each_col.get_int(key::INDEX).map_err(config_err_to_addax)?;
            let col_value = each_col
                .get_string(key::VALUE)
                .map_err(config_err_to_addax)?;

            if col_index.is_none() && col_value.is_none() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "You must configure one of index or name or value",
                ));
            }

            if col_index.is_some() && col_value.is_some() {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    "You both configure index, value, or name, you can ONLY specify one for each column",
                ));
            }

            if let Some(idx) = col_index
                && idx < 0
            {
                return Err(AddaxException::new(
                    ErrorCode::IllegalValue,
                    format!("The value of index must be greater than 0, {idx} is illegal"),
                ));
            }
        }
        Ok(())
    }

    /// Normalizes the `["*"]` wildcard column list into `null` (all columns as `StringColumn`).
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on malformed configuration structure.
    pub fn normalize_wildcard_column(conf: &mut Configuration) -> Result<bool, AddaxException> {
        let Some(raw_list) = conf.get_list(key::COLUMN).map_err(config_err_to_addax)? else {
            return Ok(false);
        };
        if raw_list.len() == 1
            && let Some(s) = raw_list[0].as_str()
            && (s == "*" || s == "'*'")
        {
            conf.set(key::COLUMN, Value::Null)
                .map_err(config_err_to_addax)?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Parses a `column` array from `conf` into typed [`ColumnEntry`] descriptors.
    ///
    /// Returns `Ok(None)` when `column` is absent, `null`, or wildcard `["*"]`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if any entry has an invalid negative index or non-object item.
    pub fn get_list_column_entry(
        conf: &Configuration,
        path: &str,
    ) -> Result<Option<Vec<ColumnEntry>>, AddaxException> {
        let Some(raw_list) = conf.get_list(path).map_err(config_err_to_addax)? else {
            return Ok(None);
        };
        if raw_list.len() == 1
            && let Some(s) = raw_list[0].as_str()
            && (s == "*" || s == "'*'")
        {
            return Ok(None);
        }

        let mut entries = Vec::with_capacity(raw_list.len());
        for item in raw_list {
            let Some(obj) = item.as_object() else {
                return Err(AddaxException::new(
                    ErrorCode::ConfigError,
                    format!("Column entry in [{path}] must be a JSON object"),
                ));
            };
            let index = match obj.get(key::INDEX) {
                None | Some(Value::Null) => None,
                Some(Value::Number(n)) => {
                    let i = n.as_i64().ok_or_else(|| {
                        AddaxException::illegal_config_value(key::INDEX, n.to_string())
                    })?;
                    let u = usize::try_from(i).map_err(|_| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!("The value of index must be greater than 0, {i} is illegal"),
                        )
                    })?;
                    Some(u)
                }
                Some(Value::String(s)) => {
                    let i: i64 = s
                        .parse()
                        .map_err(|_| AddaxException::illegal_config_value(key::INDEX, s.clone()))?;
                    let u = usize::try_from(i).map_err(|_| {
                        AddaxException::new(
                            ErrorCode::IllegalValue,
                            format!("The value of index must be greater than 0, {i} is illegal"),
                        )
                    })?;
                    Some(u)
                }
                Some(other) => {
                    return Err(AddaxException::illegal_config_value(
                        key::INDEX,
                        other.to_string(),
                    ));
                }
            };
            let col_type = obj.get(key::TYPE).and_then(json_scalar_to_string);
            let value = obj.get(key::VALUE).and_then(json_scalar_to_string);
            let format = obj.get(key::FORMAT).and_then(json_scalar_to_string);
            entries.push(ColumnEntry {
                index,
                col_type,
                value,
                format,
            });
        }
        Ok(Some(entries))
    }

    /// Reads, decompresses, decodes, parses, and emits records from `input`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on fatal configuration, decompression, encoding, I/O, or
    /// emitter transport errors. Row-level type conversion or index errors are routed to
    /// `emitter.dirty(...)` without aborting the stream.
    pub fn read_from_stream<R: Read>(
        input: R,
        file_name: &str,
        conf: &Configuration,
        emitter: &mut dyn RecordEmitter,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let compress = conf
            .get_string_or(key::COMPRESS, "")
            .map_err(config_err_to_addax)?;
        let raw_encoding = conf
            .get_string_or(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let encoding = if raw_encoding.trim().is_empty() {
            logger.warn(
                LOGGER_NAME,
                &format!(
                    "The encoding: [{}] is illegal, uses [{}] by default",
                    constant::DEFAULT_ENCODING,
                    constant::DEFAULT_ENCODING
                ),
            );
            constant::DEFAULT_ENCODING.to_owned()
        } else {
            raw_encoding.trim().to_owned()
        };

        let delimiter_str = conf
            .get_string(key::FIELD_DELIMITER)
            .map_err(config_err_to_addax)?;
        let field_delimiter = match delimiter_str.as_deref() {
            None => {
                logger.warn(
                    LOGGER_NAME,
                    &format!(
                        "Uses [{}] as delimiter by default",
                        constant::DEFAULT_FIELD_DELIMITER
                    ),
                );
                constant::DEFAULT_FIELD_DELIMITER
            }
            Some(s) => {
                let mut chars = s.chars();
                match (chars.next(), chars.next()) {
                    (Some(ch), None) => ch,
                    _ => {
                        return Err(AddaxException::illegal_config_value(
                            key::FIELD_DELIMITER,
                            s,
                        ));
                    }
                }
            }
        };

        let null_format = conf
            .get_string(key::NULL_FORMAT)
            .map_err(config_err_to_addax)?;
        let skip_header = conf
            .get_bool_or(key::SKIP_HEADER, constant::DEFAULT_SKIP_HEADER)
            .map_err(config_err_to_addax)?;
        let comment_prefix = conf
            .get_string(COMMENT_PREFIX_KEY)
            .map_err(config_err_to_addax)?
            .filter(|s| !s.is_empty());
        let columns = Self::get_list_column_entry(conf, key::COLUMN)?;

        let text = FileHelper::read_stream_to_string(
            input,
            Some(file_name),
            if compress.trim().is_empty() {
                None
            } else {
                Some(compress.as_str())
            },
            &encoding,
        )?;

        let opts = ReadOptions {
            columns: columns.as_deref(),
            null_format: null_format.as_deref(),
            skip_header,
            comment_prefix: comment_prefix.as_deref(),
        };

        if field_delimiter == '\n' || field_delimiter == '\r' {
            return read_plain_lines(&text, &opts, emitter, logger);
        }

        read_csv_text(&text, file_name, field_delimiter, &opts, emitter, logger)
    }

    /// Splits a single raw line by `field_delimiter` (preserving empty and trailing-empty fields)
    /// and transports it as one record.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on fatal configuration or emitter errors.
    pub fn transport_line(
        emitter: &mut dyn RecordEmitter,
        column_configs: Option<&[ColumnEntry]>,
        line: &str,
        field_delimiter: char,
        null_format: Option<&str>,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let fields: Vec<&str> = line.split(field_delimiter).collect();
        Self::transport_one_record(emitter, column_configs, &fields, null_format, logger)
    }

    /// Converts parsed `source_line` fields into a [`DefaultRecord`] and emits it via `emitter`.
    ///
    /// Conversion failures and out-of-range indices are logged under `"StorageReaderUtil"` and
    /// reported to `emitter.dirty(...)` without aborting the stream.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on fatal configuration errors (missing/conflicting `index` and
    /// `value`) or fatal `emitter.send(...)` errors.
    pub fn transport_one_record(
        emitter: &mut dyn RecordEmitter,
        column_configs: Option<&[ColumnEntry]>,
        source_line: &[&str],
        null_format: Option<&str>,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let mut record = DefaultRecord::new();

        let Some(configs) = column_configs.filter(|c| !c.is_empty()) else {
            for &raw_val in source_line {
                let col = if null_format.is_some_and(|nf| nf == raw_val) {
                    Column::null_string()
                } else {
                    Column::from_string(Some(raw_val))
                };
                record.add_column(col);
            }
            return emitter.send(record);
        };

        for col_cfg in configs {
            let value_str = match resolve_column_value(col_cfg, source_line) {
                Ok(v) => v,
                Err(ColumnValueError::Fatal(err)) => return Err(err),
                Err(ColumnValueError::Dirty(msg)) => {
                    logger.error(LOGGER_NAME, &msg);
                    emitter.dirty(Some(record), &msg);
                    return Ok(());
                }
            };

            let col_type = col_cfg.col_type.as_deref().unwrap_or("string");
            match create_typed_column(value_str, col_type, col_cfg, null_format) {
                Ok(col) => record.add_column(col),
                Err(msg) => {
                    logger.error(LOGGER_NAME, &msg);
                    emitter.dirty(Some(record), &msg);
                    return Ok(());
                }
            }
        }

        emitter.send(record)
    }
}

enum ColumnValueError {
    Fatal(AddaxException),
    Dirty(String),
}

fn resolve_column_value<'a>(
    col_cfg: &'a ColumnEntry,
    source_line: &'a [&'a str],
) -> Result<&'a str, ColumnValueError> {
    match (col_cfg.index, col_cfg.value.as_deref()) {
        (None, None) => Err(ColumnValueError::Fatal(AddaxException::new(
            ErrorCode::ConfigError,
            "The index or constant is required when type is present.",
        ))),
        (Some(_), Some(_)) => Err(ColumnValueError::Fatal(AddaxException::new(
            ErrorCode::ConfigError,
            "The index and value are both present, choose one of them",
        ))),
        (Some(idx), None) => {
            if idx >= source_line.len() {
                return Err(ColumnValueError::Dirty(format!(
                    "The column index [{}] you try to read is out of range[{}]: [{}]",
                    idx + 1,
                    source_line.len(),
                    source_line.join(",")
                )));
            }
            Ok(source_line[idx])
        }
        (None, Some(constant_val)) => Ok(constant_val),
    }
}

#[derive(Debug, Clone, Copy)]
struct ReadOptions<'a> {
    columns: Option<&'a [ColumnEntry]>,
    null_format: Option<&'a str>,
    skip_header: bool,
    comment_prefix: Option<&'a str>,
}

#[derive(Debug, Clone, Copy)]
enum ReaderColumnType {
    String,
    Long,
    Double,
    Boolean,
    Date,
}

impl ReaderColumnType {
    fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "STRING" => Some(Self::String),
            "LONG" => Some(Self::Long),
            "DOUBLE" => Some(Self::Double),
            "BOOLEAN" | "BOOL" => Some(Self::Boolean),
            "DATE" => Some(Self::Date),
            _ => None,
        }
    }

    fn canonical_name(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Long => "LONG",
            Self::Double => "DOUBLE",
            Self::Boolean => "BOOLEAN",
            Self::Date => "DATE",
        }
    }
}

fn create_typed_column(
    column_value: &str,
    column_type: &str,
    col_cfg: &ColumnEntry,
    null_format: Option<&str>,
) -> Result<Column, String> {
    if null_format.is_some_and(|nf| nf == column_value) {
        return Ok(Column::null_string());
    }

    let Some(parsed_type) = ReaderColumnType::parse(column_type) else {
        return Err(format!("Unsupported column type [{column_type}]"));
    };

    let res = match parsed_type {
        ReaderColumnType::String => Ok(Column::from_string(Some(column_value))),
        ReaderColumnType::Long => {
            Column::from_long_str(Some(column_value)).map_err(element_err_to_addax)
        }
        ReaderColumnType::Double => {
            let col = Column::from_double_str(Some(column_value));
            match col.as_double() {
                Ok(_) => Ok(col),
                Err(e) => Err(element_err_to_addax(e)),
            }
        }
        ReaderColumnType::Boolean => {
            Column::from_bool_str(Some(column_value)).map_err(element_err_to_addax)
        }
        ReaderColumnType::Date => {
            let cast_cfg = ColumnCast::current();
            ColumnCast::parse_date_column(Some(column_value), col_cfg.format.as_deref(), &cast_cfg)
                .map_err(element_err_to_addax)
        }
    };

    res.map_err(|_| {
        format!(
            "Cast value [{column_value}] to type [{}] failure",
            parsed_type.canonical_name()
        )
    })
}

fn read_plain_lines(
    text: &str,
    opts: &ReadOptions<'_>,
    emitter: &mut dyn RecordEmitter,
    logger: &dyn StorageLogger,
) -> Result<(), AddaxException> {
    let mut header_pending = opts.skip_header;
    for line in text.lines() {
        if let Some(prefix) = opts.comment_prefix
            && line.starts_with(prefix)
        {
            continue;
        }
        if header_pending {
            header_pending = false;
            continue;
        }
        if line.is_empty() {
            continue;
        }
        StorageReaderUtil::transport_one_record(
            emitter,
            opts.columns,
            &[line],
            opts.null_format,
            logger,
        )?;
    }
    Ok(())
}

fn read_csv_text(
    text: &str,
    file_name: &str,
    field_delimiter: char,
    opts: &ReadOptions<'_>,
    emitter: &mut dyn RecordEmitter,
    logger: &dyn StorageLogger,
) -> Result<(), AddaxException> {
    // Strip multi-character comment lines (outside quoted fields) when commentPrefix is configured.
    let filtered_owned: Option<String> = match opts.comment_prefix {
        Some(prefix) if prefix.len() > 1 || !prefix.is_ascii() => {
            Some(strip_comment_lines(text, prefix))
        }
        _ => None,
    };
    let effective_text = filtered_owned.as_deref().unwrap_or(text);

    if field_delimiter.is_ascii() {
        let mut builder = ReaderBuilder::new();
        builder
            .delimiter(field_delimiter as u8)
            .has_headers(false)
            .flexible(true)
            .quoting(true)
            .quote(b'"')
            .double_quote(true);
        if let Some(prefix) = opts.comment_prefix
            && prefix.len() == 1
            && prefix.is_ascii()
        {
            builder.comment(Some(prefix.as_bytes()[0]));
        }

        let mut reader = builder.from_reader(Cursor::new(effective_text.as_bytes()));
        let mut raw_record = StringRecord::new();
        let mut header_pending = opts.skip_header;

        loop {
            match reader.read_record(&mut raw_record) {
                Ok(false) => break,
                Ok(true) => {
                    if header_pending {
                        header_pending = false;
                        continue;
                    }
                    let fields: Vec<&str> = raw_record.iter().collect();
                    StorageReaderUtil::transport_one_record(
                        emitter,
                        opts.columns,
                        &fields,
                        opts.null_format,
                        logger,
                    )?;
                }
                Err(err) => {
                    return Err(AddaxException::new(
                        ErrorCode::IoError,
                        format!("Failed to read file [{file_name}]: {err}"),
                    ));
                }
            }
        }
        return Ok(());
    }

    // Fallback for non-ASCII single-char field delimiters (e.g. '，').
    let mut header_pending = opts.skip_header;
    for line in effective_text.lines() {
        if line.is_empty() {
            continue;
        }
        if let Some(prefix) = opts.comment_prefix
            && line.starts_with(prefix)
        {
            continue;
        }
        if header_pending {
            header_pending = false;
            continue;
        }
        let parsed = parse_delimited_line(line, field_delimiter);
        let field_refs: Vec<&str> = parsed.iter().map(String::as_str).collect();
        StorageReaderUtil::transport_one_record(
            emitter,
            opts.columns,
            &field_refs,
            opts.null_format,
            logger,
        )?;
    }
    Ok(())
}

fn strip_comment_lines(text: &str, prefix: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut in_quotes = false;
    for segment in text.split_inclusive('\n') {
        if !in_quotes && segment.starts_with(prefix) {
            continue;
        }
        for ch in segment.chars() {
            if ch == '"' {
                in_quotes = !in_quotes;
            }
        }
        out.push_str(segment);
    }
    out
}

/// Parses a single CSV/delimited line with RFC 4180 double-quote handling for any Unicode delimiter.
pub(crate) fn parse_delimited_line(line: &str, delimiter: char) -> Vec<String> {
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
        } else if ch == delimiter {
            fields.push(std::mem::take(&mut current));
        } else {
            current.push(ch);
        }
    }
    fields.push(current);
    fields
}

fn json_scalar_to_string(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::Array(_) | Value::Object(_) => Some(v.to_string()),
    }
}

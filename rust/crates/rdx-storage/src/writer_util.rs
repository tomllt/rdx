//! Storage writer utilities ported from `com.wgzhao.addax.storage.writer.StorageWriterUtil`.
//!
//! Handles writer parameter validation, multi-slice filename splitting, path construction,
//! CSV / text / SQL output formatting, date formatting, Base64 binary encoding, and compression.

use std::collections::HashSet;
use std::io::Write;
use std::path::MAIN_SEPARATOR;

use chrono::{DateTime, Local};
use csv::{Terminator, WriterBuilder};
use rdx_compress_gen::compress::CompressionCodec;
use rdx_config::Configuration;
use rdx_core_types::base::{constant, key};
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::cast::java_pattern_to_chrono;
use rdx_element::{Column, ColumnType, DefaultRecord};
use serde_json::Value;

use crate::file_helper::FileHelper;
use crate::traits::{
    RecordStream, StorageLogger, config_err_to_addax, element_err_to_addax, resolve_encoding,
};

const LOGGER_NAME: &str = "StorageWriterUtil";
const SUPPORTED_WRITE_MODES: [&str; 4] = ["truncate", "append", "nonConflict", "overwrite"];

/// Utility namespace mirroring `com.wgzhao.addax.storage.writer.StorageWriterUtil`.
pub struct StorageWriterUtil;

impl StorageWriterUtil {
    /// Validates `writeMode`, `encoding`, `fieldDelimiter`, and `fileFormat` in `conf`,
    /// canonicalizing `writeMode` and filling default `encoding`/`fieldDelimiter` in place.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on missing or unsupported parameter values.
    pub fn validate_parameter(
        conf: &mut Configuration,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        Self::validate_write_mode(conf)?;
        Self::validate_encoding(conf, logger)?;
        Self::validate_field_delimiter(conf, logger)?;
        Self::validate_file_format(conf)?;
        Ok(())
    }

    fn validate_write_mode(conf: &mut Configuration) -> Result<(), AddaxException> {
        let raw = conf
            .get_necessary_value(key::WRITE_MODE)
            .map_err(config_err_to_addax)?;
        let trimmed = raw.trim();
        let Some(&canonical) = SUPPORTED_WRITE_MODES
            .iter()
            .find(|m| m.eq_ignore_ascii_case(trimmed))
        else {
            return Err(AddaxException::illegal_config_value_with_message(
                key::WRITE_MODE,
                trimmed,
                &format!("valid write modes {}", SUPPORTED_WRITE_MODES.join(",")),
            ));
        };
        conf.set(key::WRITE_MODE, Value::String(canonical.to_owned()))
            .map_err(config_err_to_addax)?;
        Ok(())
    }

    fn validate_encoding(
        conf: &mut Configuration,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let raw = conf
            .get_string(key::ENCODING)
            .map_err(config_err_to_addax)?;
        match raw {
            None => {
                logger.warn(
                    LOGGER_NAME,
                    &format!(
                        "The item encoding is empty, uses [{}] as default.",
                        constant::DEFAULT_ENCODING
                    ),
                );
                conf.set(
                    key::ENCODING,
                    Value::String(constant::DEFAULT_ENCODING.to_owned()),
                )
                .map_err(config_err_to_addax)?;
            }
            Some(enc) if enc.trim().is_empty() => {
                logger.warn(
                    LOGGER_NAME,
                    &format!(
                        "The item encoding is empty, uses [{}] as default.",
                        constant::DEFAULT_ENCODING
                    ),
                );
                conf.set(
                    key::ENCODING,
                    Value::String(constant::DEFAULT_ENCODING.to_owned()),
                )
                .map_err(config_err_to_addax)?;
            }
            Some(enc) => {
                let trimmed = enc.trim().to_owned();
                let _ = resolve_encoding(&trimmed)?;
                conf.set(key::ENCODING, Value::String(trimmed))
                    .map_err(config_err_to_addax)?;
            }
        }
        Ok(())
    }

    fn validate_field_delimiter(
        conf: &mut Configuration,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let raw = conf
            .get_string(key::FIELD_DELIMITER)
            .map_err(config_err_to_addax)?;
        match raw {
            None => {
                logger.warn(
                    LOGGER_NAME,
                    &format!(
                        "The item delimiter is empty, uses {} as default.",
                        constant::DEFAULT_FIELD_DELIMITER
                    ),
                );
                conf.set(
                    key::FIELD_DELIMITER,
                    Value::String(constant::DEFAULT_FIELD_DELIMITER.to_string()),
                )
                .map_err(config_err_to_addax)?;
            }
            Some(delim) => {
                if delim.chars().count() != 1 {
                    return Err(AddaxException::illegal_config_value(
                        key::FIELD_DELIMITER,
                        delim,
                    ));
                }
            }
        }
        Ok(())
    }

    fn validate_file_format(conf: &Configuration) -> Result<(), AddaxException> {
        let file_format = conf
            .get_string_or(key::FILE_FORMAT, constant::DEFAULT_FILE_FORMAT)
            .map_err(config_err_to_addax)?;
        if !constant::is_supported_file_format(&file_format) {
            return Err(AddaxException::illegal_config_value_with_message(
                key::FILE_FORMAT,
                file_format,
                &format!(
                    "valid file formats are [{}]",
                    constant::SUPPORTED_FILE_FORMAT.join(", ")
                ),
            ));
        }
        Ok(())
    }

    /// Validates the `compress` parameter against supported output codecs.
    ///
    /// Blank compression is normalized to `null`. `lzo`/`lzop` explicitly returns
    /// `ErrorCode::ConfigError`; other unrecognized codecs return `ErrorCode::NotSupportType`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on unsupported compression codecs.
    pub fn validate_compression(conf: &mut Configuration) -> Result<(), AddaxException> {
        let raw = conf
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?;
        let Some(compress) = raw.filter(|s| !s.trim().is_empty()) else {
            conf.set(key::COMPRESS, Value::Null)
                .map_err(config_err_to_addax)?;
            return Ok(());
        };

        let codec = CompressionCodec::parse(&compress).map_err(|_| {
            AddaxException::new(
                ErrorCode::NotSupportType,
                format!(
                    "The compress mode [{compress}] is unsupported; supported modes: none, zip, gz, bzip2, xz, zstd, snappy-framed"
                ),
            )
        })?;

        if matches!(codec, CompressionCodec::Lzo | CompressionCodec::Lzop) {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "The compress mode [{compress}] is unsupported in pure-Rust Apache-2.0 build (GPL-licensed LZO/LZOP)"
                ),
            ));
        }

        Ok(())
    }

    /// Splits writer configuration for `mandatory_number` parallel task slices.
    ///
    /// When `mandatory_number <= 1`, returns the base configuration untouched (no middle suffix).
    /// When `mandatory_number > 1`, generates collision-free `<prefix>_<middle><ext>` filenames.
    ///
    /// Logs `"Begin to split writer configuration for {n} instances"` under `"StorageWriterUtil"`.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] if `fileName` is missing when splitting multiple slices.
    pub fn split(
        conf: &Configuration,
        origin_all_file_exists: &HashSet<String>,
        mandatory_number: usize,
        logger: &dyn StorageLogger,
    ) -> Result<Vec<Configuration>, AddaxException> {
        logger.info(
            LOGGER_NAME,
            &format!("Begin to split writer configuration for {mandatory_number} instances"),
        );

        if mandatory_number <= 1 {
            return Ok(vec![conf.clone()]);
        }

        let mut all_file_exists = origin_all_file_exists.clone();
        let file_name = conf
            .get_necessary_value(key::FILE_NAME)
            .map_err(config_err_to_addax)?;

        let (prefix, ext) = match file_name.rfind('.') {
            Some(dot_idx) => (&file_name[..dot_idx], &file_name[dot_idx..]),
            None => (file_name.as_str(), ""),
        };

        let mut splits = Vec::with_capacity(mandatory_number);
        for _ in 0..mandatory_number {
            let mut split_conf = conf.clone();
            let full_file_name = loop {
                let candidate =
                    format!("{prefix}_{}{ext}", FileHelper::generate_file_middle_name());
                if !all_file_exists.contains(&candidate) {
                    break candidate;
                }
            };
            all_file_exists.insert(full_file_name.clone());
            split_conf
                .set(key::FILE_NAME, Value::String(full_file_name.clone()))
                .map_err(config_err_to_addax)?;
            logger.info(
                LOGGER_NAME,
                &format!("split write file name:[{full_file_name}]"),
            );
            splits.push(split_conf);
        }

        logger.info(
            LOGGER_NAME,
            &format!("Finished split into {} configurations", splits.len()),
        );
        Ok(splits)
    }

    /// Joins `path`, `file_name`, and `suffix` into the final target file path.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] with `ErrorCode::IllegalValue` if `path` or `file_name` is blank.
    pub fn build_file_path(
        path: &str,
        file_name: &str,
        suffix: &str,
    ) -> Result<String, AddaxException> {
        if path.trim().is_empty() || file_name.trim().is_empty() {
            return Err(AddaxException::new(
                ErrorCode::IllegalValue,
                "Path and fileName cannot be blank",
            ));
        }

        let needs_sep = !path.ends_with('/') && !path.ends_with(MAIN_SEPARATOR);
        let mut full = String::with_capacity(path.len() + file_name.len() + suffix.len() + 1);
        full.push_str(path);
        if needs_sep {
            full.push(MAIN_SEPARATOR);
        }
        full.push_str(file_name);
        full.push_str(suffix.trim());
        Ok(full)
    }

    /// Writes all records pulled from `stream` into `output` with configured formatting,
    /// character encoding, and optional compression.
    ///
    /// # Errors
    ///
    /// Returns [`AddaxException`] on configuration, encoding, compression, stream, or I/O failure.
    pub fn write_to_stream<W: Write>(
        stream: &mut dyn RecordStream,
        output: W,
        conf: &Configuration,
        file_name: &str,
        logger: &dyn StorageLogger,
    ) -> Result<(), AddaxException> {
        let encoding = conf
            .get_string_or(key::ENCODING, constant::DEFAULT_ENCODING)
            .map_err(config_err_to_addax)?;
        let _ = resolve_encoding(&encoding)?;

        let compress = conf
            .get_string(key::COMPRESS)
            .map_err(config_err_to_addax)?;
        let mut compressed_writer =
            FileHelper::open_compressed_writer(output, compress.as_deref(), Some(file_name))?;

        let file_format = conf
            .get_string_or(key::FILE_FORMAT, constant::DEFAULT_FILE_FORMAT)
            .map_err(config_err_to_addax)?;

        if file_format == constant::SQL_FORMAT {
            write_to_sql(stream, &mut *compressed_writer, conf, &encoding, file_name)?;
        } else {
            write_to_csv(
                stream,
                &mut *compressed_writer,
                conf,
                &encoding,
                file_name,
                logger,
            )?;
        }

        compressed_writer.flush().map_err(|err| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("IO exception occurred when writing: {file_name}: {err}"),
            )
        })?;
        Ok(())
    }
}

fn write_to_csv(
    stream: &mut dyn RecordStream,
    writer: &mut dyn Write,
    conf: &Configuration,
    encoding: &str,
    file_name: &str,
    logger: &dyn StorageLogger,
) -> Result<(), AddaxException> {
    let null_format = conf
        .get_string(key::NULL_FORMAT)
        .map_err(config_err_to_addax)?;
    let date_format = conf
        .get_string(key::DATE_FORMAT)
        .map_err(config_err_to_addax)?
        .filter(|s| !s.trim().is_empty());
    let chrono_date_fmt = date_format.as_deref().map(java_pattern_to_chrono);

    let delim_str = conf
        .get_string_or(
            key::FIELD_DELIMITER,
            &constant::DEFAULT_FIELD_DELIMITER.to_string(),
        )
        .map_err(config_err_to_addax)?;
    let field_delimiter = {
        let mut chars = delim_str.chars();
        match (chars.next(), chars.next()) {
            (Some(ch), None) => ch,
            _ => {
                return Err(AddaxException::illegal_config_value(
                    key::FIELD_DELIMITER,
                    delim_str,
                ));
            }
        }
    };

    if field_delimiter == '\n' || field_delimiter == '\r' {
        let plain_opts = PlainWriteOptions {
            encoding,
            file_name,
            null_format: null_format.as_deref(),
            chrono_date_fmt: chrono_date_fmt.as_deref(),
            field_delimiter,
        };
        return write_plain_records(stream, writer, &plain_opts, logger);
    }

    let headers = conf
        .get_string_list(key::HEADER)
        .map_err(config_err_to_addax)?;

    if field_delimiter.is_ascii() {
        let delim_byte = field_delimiter as u8;
        if !headers.is_empty() {
            let line = format_csv_row_ascii(&headers, delim_byte)?;
            write_encoded(writer, &line, encoding, file_name)?;
        }

        while let Some(record) = stream.next_record()? {
            match record_to_strings(&record, null_format.as_deref(), chrono_date_fmt.as_deref()) {
                Ok(fields) => {
                    let line = format_csv_row_ascii(&fields, delim_byte)?;
                    write_encoded(writer, &line, encoding, file_name)?;
                }
                Err(msg) => {
                    logger.warn(
                        LOGGER_NAME,
                        &format!("Failed to convert record to list: {msg}"),
                    );
                    stream.dirty(record, &msg);
                }
            }
        }
        return Ok(());
    }

    // Fallback for non-ASCII single-char field delimiters.
    if !headers.is_empty() {
        let line = format_csv_row_unicode(&headers, field_delimiter);
        write_encoded(writer, &line, encoding, file_name)?;
    }

    while let Some(record) = stream.next_record()? {
        match record_to_strings(&record, null_format.as_deref(), chrono_date_fmt.as_deref()) {
            Ok(fields) => {
                let line = format_csv_row_unicode(&fields, field_delimiter);
                write_encoded(writer, &line, encoding, file_name)?;
            }
            Err(msg) => {
                logger.warn(
                    LOGGER_NAME,
                    &format!("Failed to convert record to list: {msg}"),
                );
                stream.dirty(record, &msg);
            }
        }
    }
    Ok(())
}

fn format_csv_row_ascii(fields: &[String], delimiter: u8) -> Result<String, AddaxException> {
    let mut buf = Vec::new();
    {
        let mut csv_writer = WriterBuilder::new()
            .delimiter(delimiter)
            .terminator(Terminator::Any(b'\n'))
            .from_writer(&mut buf);
        csv_writer.write_record(fields).map_err(|err| {
            AddaxException::new(ErrorCode::IoError, format!("CSV formatting failed: {err}"))
        })?;
        csv_writer.flush().map_err(|err| {
            AddaxException::new(ErrorCode::IoError, format!("CSV flush failed: {err}"))
        })?;
    }
    String::from_utf8(buf).map_err(|err| {
        AddaxException::new(
            ErrorCode::EncodingError,
            format!("CSV UTF-8 encoding failed: {err}"),
        )
    })
}

fn format_csv_row_unicode(fields: &[String], delimiter: char) -> String {
    let mut out = String::new();
    for (idx, field) in fields.iter().enumerate() {
        if idx > 0 {
            out.push(delimiter);
        }
        if field.contains(delimiter)
            || field.contains('"')
            || field.contains('\n')
            || field.contains('\r')
        {
            out.push('"');
            out.push_str(&field.replace('"', "\"\""));
            out.push('"');
        } else {
            out.push_str(field);
        }
    }
    out.push('\n');
    out
}

#[derive(Debug, Clone, Copy)]
struct PlainWriteOptions<'a> {
    encoding: &'a str,
    file_name: &'a str,
    null_format: Option<&'a str>,
    chrono_date_fmt: Option<&'a str>,
    field_delimiter: char,
}

fn write_plain_records(
    stream: &mut dyn RecordStream,
    writer: &mut dyn Write,
    opts: &PlainWriteOptions<'_>,
    logger: &dyn StorageLogger,
) -> Result<(), AddaxException> {
    let sep = opts.field_delimiter.to_string();
    while let Some(record) = stream.next_record()? {
        match record_to_strings(&record, opts.null_format, opts.chrono_date_fmt) {
            Ok(fields) => {
                let mut line = fields.join(&sep);
                line.push('\n');
                write_encoded(writer, &line, opts.encoding, opts.file_name)?;
            }
            Err(msg) => {
                logger.warn(
                    LOGGER_NAME,
                    &format!("Failed to convert record to list: {msg}"),
                );
                stream.dirty(record, &msg);
            }
        }
    }
    Ok(())
}

fn record_to_strings(
    record: &DefaultRecord,
    null_format: Option<&str>,
    chrono_date_fmt: Option<&str>,
) -> Result<Vec<String>, String> {
    let count = record.column_number();
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let formatted =
            convert_column_to_string(record.get_column(i), null_format, chrono_date_fmt)?;
        out.push(formatted);
    }
    Ok(out)
}

fn convert_column_to_string(
    column: Option<&Column>,
    null_format: Option<&str>,
    chrono_date_fmt: Option<&str>,
) -> Result<String, String> {
    let Some(col) = column else {
        return Ok(null_format.unwrap_or("").to_owned());
    };
    if col.is_null() {
        return Ok(null_format.unwrap_or("").to_owned());
    }

    if col.column_type() == ColumnType::Bytes {
        let bytes = col
            .as_bytes()
            .map_err(|e| element_err_to_addax(e).to_string())?
            .unwrap_or_default();
        return Ok(encode_base64(&bytes));
    }

    if let Some(fmt) = chrono_date_fmt {
        match col.column_type() {
            ColumnType::Date => {
                if let Some(ldt) = col.as_local_date_time() {
                    return Ok(ldt.format(fmt).to_string());
                }
            }
            ColumnType::Timestamp => {
                if let Some(ts) = col
                    .as_timestamp()
                    .map_err(|e| element_err_to_addax(e).to_string())?
                    && let Some(dt) = DateTime::from_timestamp_millis(ts.epoch_millis)
                {
                    let local_dt = dt.with_timezone(&Local);
                    return Ok(local_dt.format(fmt).to_string());
                }
            }
            _ => {}
        }
    }

    let as_str = col
        .as_string()
        .map_err(|e| element_err_to_addax(e).to_string())?;
    match as_str {
        None => Ok(null_format.unwrap_or("").to_owned()),
        Some(s) => {
            if let Some(nf) = null_format
                && s == nf
            {
                return Ok(nf.to_owned());
            }
            Ok(s)
        }
    }
}

fn write_to_sql(
    stream: &mut dyn RecordStream,
    writer: &mut dyn Write,
    conf: &Configuration,
    encoding: &str,
    file_name: &str,
) -> Result<(), AddaxException> {
    let table_name = conf
        .get_necessary_value(key::TABLE)
        .map_err(config_err_to_addax)?;
    let columns = conf
        .get_string_list(key::COLUMN)
        .map_err(config_err_to_addax)?;
    let extended_insert = conf
        .get_bool_or(key::EXTENDED_INSERT, true)
        .map_err(config_err_to_addax)?;
    let batch_size_i32 = conf
        .get_int_or(
            key::BATCH_SIZE,
            i32::try_from(constant::DEFAULT_BATCH_SIZE).unwrap_or(2048),
        )
        .map_err(config_err_to_addax)?;
    let batch_size = usize::try_from(batch_size_i32.max(1)).unwrap_or(constant::DEFAULT_BATCH_SIZE);

    let sql_header = if columns.is_empty() {
        format!("INSERT INTO {table_name}")
    } else {
        format!("INSERT INTO {table_name}({})", columns.join(","))
    };

    let mut sb = format!("{sql_header} VALUES (");
    let mut current_batch = 0usize;

    while let Some(record) = stream.next_record()? {
        if !columns.is_empty() && record.column_number() != columns.len() {
            return Err(AddaxException::new(
                ErrorCode::ConfigError,
                format!(
                    "Column count mismatch: record has {} columns but table has {} columns",
                    record.column_number(),
                    columns.len()
                ),
            ));
        }

        append_sql_record_values(&record, &mut sb)?;

        if !extended_insert {
            sb.push_str(");\n");
            write_encoded(writer, &sb, encoding, file_name)?;
            sb.clear();
            sb.push_str(&sql_header);
            sb.push_str(" VALUES (");
            continue;
        }

        current_batch += 1;
        if current_batch < batch_size {
            sb.push_str("), (");
        } else {
            sb.push_str(");\n");
            write_encoded(writer, &sb, encoding, file_name)?;
            sb.clear();
            sb.push_str(&sql_header);
            sb.push_str(" VALUES (");
            current_batch = 0;
        }
    }

    if current_batch > 0 {
        let new_len = sb.len().saturating_sub(4);
        sb.truncate(new_len);
        sb.push_str(");\n");
        write_encoded(writer, &sb, encoding, file_name)?;
    }

    Ok(())
}

fn append_sql_record_values(record: &DefaultRecord, sb: &mut String) -> Result<(), AddaxException> {
    let count = record.column_number();
    for i in 0..count {
        if i > 0 {
            sb.push(',');
        }
        let Some(col) = record.get_column(i) else {
            sb.push_str("NULL");
            continue;
        };
        if col.is_null() {
            sb.push_str("NULL");
            continue;
        }
        match col.column_type() {
            ColumnType::Long | ColumnType::Bool => {
                if let Some(s) = col.as_string().map_err(element_err_to_addax)? {
                    sb.push_str(&s);
                } else {
                    sb.push_str("NULL");
                }
            }
            ColumnType::Bytes => {
                let bytes = col
                    .as_bytes()
                    .map_err(element_err_to_addax)?
                    .unwrap_or_default();
                sb.push('\'');
                sb.push_str(&encode_base64(&bytes));
                sb.push('\'');
            }
            _ => {
                let s = col
                    .as_string()
                    .map_err(element_err_to_addax)?
                    .unwrap_or_default();
                sb.push('\'');
                sb.push_str(&s.replace('\'', "''"));
                sb.push('\'');
            }
        }
    }
    Ok(())
}

fn write_encoded(
    writer: &mut dyn Write,
    text: &str,
    encoding: &str,
    file_name: &str,
) -> Result<(), AddaxException> {
    let bytes = FileHelper::encode_string(text, encoding)?;
    writer.write_all(&bytes).map_err(|err| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("IO exception occurred when writing: {file_name}: {err}"),
        )
    })
}

/// Pure-Rust RFC 4648 standard Base64 encoder (matching Java `Base64.getEncoder()`).
fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut chunks = input.chunks_exact(3);
    for chunk in &mut chunks {
        let n = (u32::from(chunk[0]) << 16) | (u32::from(chunk[1]) << 8) | u32::from(chunk[2]);
        out.push(char::from(TABLE[((n >> 18) & 0x3F) as usize]));
        out.push(char::from(TABLE[((n >> 12) & 0x3F) as usize]));
        out.push(char::from(TABLE[((n >> 6) & 0x3F) as usize]));
        out.push(char::from(TABLE[(n & 0x3F) as usize]));
    }
    let rem = chunks.remainder();
    match rem.len() {
        1 => {
            let n = u32::from(rem[0]) << 16;
            out.push(char::from(TABLE[((n >> 18) & 0x3F) as usize]));
            out.push(char::from(TABLE[((n >> 12) & 0x3F) as usize]));
            out.push('=');
            out.push('=');
        }
        2 => {
            let n = (u32::from(rem[0]) << 16) | (u32::from(rem[1]) << 8);
            out.push(char::from(TABLE[((n >> 18) & 0x3F) as usize]));
            out.push(char::from(TABLE[((n >> 12) & 0x3F) as usize]));
            out.push(char::from(TABLE[((n >> 6) & 0x3F) as usize]));
            out.push('=');
        }
        _ => {}
    }
    out
}
